//! Federation end to end, in one process: conduit spawns the real harness MCP
//! server (`telos-hook harness-mcp`) as a child, lists its tools, and forwards real
//! `tools/call`s to it — two upstreams, two tasks, one process, no collision.
//!
//! This is the DoD's first bullet ("exposed through `conduit` / `telos-hook`") with
//! nothing stubbed: the declaration under test is the production one
//! ([`conduit::harness::config_json`]), the child is the shipped binary, and the
//! protocol is `conduit_mcp`'s on the server side and this crate's client on ours.
//!
//! ## Why it fails instead of skipping when the binary is absent
//!
//! A federation test that skips proves nothing, and the failure this whole task
//! exists to remove is enforcement that is absent being indistinguishable from
//! enforcement that passed. So a host without `telos-hook` gets a red test that says
//! exactly how to fix it, not a green one that says nothing.
//!
//! ```sh
//! cargo install --path telos-hook --bin telos-hook    # from a webfold-ai/telos checkout
//! # or
//! TELOS_HOOK_BIN=/path/to/telos-hook cargo test -p conduit --test harness_federation_it
//! ```

use std::path::{Path, PathBuf};
use std::process::Command;

use conduit::federation::{build_catalog, call_federated, servers_from_specs, spawn_upstreams};
use conduit::harness::{
    config_json, evaluate_gate, gate_verdict, missing_tools, GateVerdict, HarnessFederationError,
    TOOLS,
};
use conduit::mcp_config::parse_mcp_servers;
use serde_json::{json, Value};

/// The real binary: `$TELOS_HOOK_BIN`, else `telos-hook` on `PATH`.
fn telos_hook() -> PathBuf {
    if let Some(p) = std::env::var_os("TELOS_HOOK_BIN") {
        let p = PathBuf::from(p);
        assert!(p.is_file(), "TELOS_HOOK_BIN points at {} which is not a file", p.display());
        return p;
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    for dir in std::env::split_paths(&path) {
        let candidate = dir.join("telos-hook");
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!(
        "this federation test needs the real harness MCP server and could not find `telos-hook`.\n\
         It fails rather than skips on purpose: a federation test that skips proves nothing, and\n\
         \"enforcement that is absent looks like enforcement that passed\" is the defect this task\n\
         exists to remove.\n\
         Fix: cargo install --path telos-hook --bin telos-hook   (from a webfold-ai/telos checkout)\n\
         or:  TELOS_HOOK_BIN=/path/to/telos-hook cargo test -p conduit --test harness_federation_it"
    );
}

/// A throwaway store, a throwaway `$HOME`, and one repository directory per task.
struct Fixture {
    _root: tempfile::TempDir,
    store: PathBuf,
    home: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("a temp dir");
        let store = root.path().join("store");
        let home = root.path().join("home");
        std::fs::create_dir_all(&store).unwrap();
        std::fs::create_dir_all(home.join(".claude")).unwrap();
        let repo = root.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        // One rule-bearing document so the compiled constraint list is not empty and
        // the task hash has something to hash.
        std::fs::write(repo.join("AGENTS.md"), "# Rules\n\n- Never edit a file whose path contains `.env`.\n- You must run the tests.\n").unwrap();
        Fixture { _root: root, store, home }
    }

    fn repo(&self) -> PathBuf {
        std::fs::canonicalize(self._root.path().join("repo")).unwrap()
    }
}

/// The production declaration, cloned into two upstreams whose only difference is the
/// task they are told they belong to. If conduit leaked one child's environment into
/// the other — or ignored the per-upstream `environment` — the two harnesses would
/// collide, which is exactly what this test must catch.
fn two_task_document(bin: &Path, repo: &Path, store: &Path, home: &Path) -> String {
    let base = config_json(bin);
    let doc: Value = serde_json::from_str(&base).expect("the declaration is JSON");
    let entry = doc["mcp"]["telos"].clone();
    let with = |name: &str, task: &str| {
        let mut e = entry.clone();
        // The child's cwd is the fixture repository, which is how an unqualified
        // `harness_state` resolves the same repo half the generate used.
        e["cwd"] = json!(repo.display().to_string());
        e["environment"] = json!({
            "TELOS_TASK_ID": task,
            "TELOS_HARNESS_DIR": store.display().to_string(),
            "HOME": home.display().to_string(),
        });
        (name.to_string(), e)
    };
    let (a_name, a) = with("telos", "task-a");
    let (b_name, b) = with("telos-b", "task-b");
    json!({ "mcp": { a_name: a, b_name: b } }).to_string()
}

fn text_of(result: Option<Result<String, conduit::client::McpError>>) -> String {
    match result {
        Some(Ok(text)) => text,
        Some(Err(e)) => panic!("the federated call failed: {e:?}"),
        None => panic!("the federated tool was not in the catalog"),
    }
}

#[tokio::test]
async fn conduit_federates_the_harness_server_and_two_tasks_stay_isolated_in_one_process() {
    let bin = telos_hook();
    let fx = Fixture::new();
    let repo = fx.repo();

    // The declaration is parsed by the same code an operator's config goes through.
    let specs = parse_mcp_servers(&two_task_document(&bin, &repo, &fx.store, &fx.home))
        .expect("the two-upstream document parses");
    assert_eq!(specs.len(), 2);
    let (mut upstreams, skipped) = spawn_upstreams(&servers_from_specs(specs)).await;
    assert!(skipped.is_empty(), "nothing may be skipped: {skipped:?}");
    assert_eq!(upstreams.len(), 2, "both harness servers are live children of this process");

    // 1. The server's tools come back in the federated catalog, prefixed per upstream.
    let catalog = build_catalog(&mut upstreams).await;
    let names: Vec<String> = catalog.iter().map(|e| e.prefixed_name.clone()).collect();
    for tool in TOOLS {
        assert!(names.contains(&format!("telos_{tool}")), "missing telos_{tool} in {names:?}");
        assert!(names.contains(&format!("telos-b_{tool}")), "missing telos-b_{tool} in {names:?}");
    }
    assert_eq!(catalog.len(), TOOLS.len() * 2, "two upstreams × five tools: {names:?}");

    // 2. A `tools/call` reaches the child and comes back with the harness state for the
    //    key the caller's task id names — not a default, and not the other task's.
    let a_absent = text_of(call_federated(&catalog, &mut upstreams, "telos_harness_state", json!({})).await);
    let b_absent = text_of(call_federated(&catalog, &mut upstreams, "telos-b_harness_state", json!({})).await);
    assert!(a_absent.contains("telos-harness://") && a_absent.contains("/task-a"), "{a_absent}");
    assert!(b_absent.contains("telos-harness://") && b_absent.contains("/task-b"), "{b_absent}");
    assert!(a_absent.contains("ABSENT"), "a fresh fixture has no harness yet: {a_absent}");
    assert!(b_absent.contains("ABSENT"), "{b_absent}");
    // The first line of every `harness_state` answer is `<key> — <STATUS>`, so the two
    // upstreams resolving the same key is visible without parsing prose.
    let key_line = |text: &str| text.lines().next().unwrap_or("").to_string();
    assert_ne!(
        key_line(&a_absent),
        key_line(&b_absent),
        "the two upstreams resolved the same key:\nA: {a_absent}\nB: {b_absent}"
    );
    assert!(key_line(&a_absent).ends_with("— ABSENT"), "{a_absent}");
    assert!(key_line(&b_absent).ends_with("— ABSENT"), "{b_absent}");

    // 3. Generate through the federation, for task A only, in A's repository.
    let generated = text_of(
        call_federated(
            &catalog,
            &mut upstreams,
            "telos_harness_generate",
            json!({"task": "task A: federate the harness", "repo": repo.display().to_string()}),
        )
        .await,
    );
    assert!(generated.contains("/task-a"), "{generated}");

    let a_state = text_of(call_federated(&catalog, &mut upstreams, "telos_harness_state", json!({})).await);
    let b_state = text_of(call_federated(&catalog, &mut upstreams, "telos-b_harness_state", json!({})).await);
    assert!(a_state.contains("FRESH"), "task A's harness is fresh: {a_state}");
    assert!(!a_state.contains("/task-b"), "task A's answer names task B: {a_state}");
    assert!(b_state.contains("ABSENT"), "task B must not see task A's harness: {b_state}");

    // 4. Task B generates its own; both are fresh and still distinct.
    let generated_b = text_of(
        call_federated(
            &catalog,
            &mut upstreams,
            "telos-b_harness_generate",
            json!({"task": "task B: a different task in the same repository", "repo": repo.display().to_string()}),
        )
        .await,
    );
    assert!(generated_b.contains("/task-b"), "{generated_b}");
    let a_state = text_of(call_federated(&catalog, &mut upstreams, "telos_harness_state", json!({})).await);
    let b_state = text_of(call_federated(&catalog, &mut upstreams, "telos-b_harness_state", json!({})).await);
    assert!(a_state.contains("FRESH") && a_state.contains("task A: federate the harness"), "{a_state}");
    assert!(b_state.contains("FRESH") && b_state.contains("task B: a different task"), "{b_state}");
    assert!(!b_state.contains("task A: federate"), "task B's state leaked task A's task text: {b_state}");
    assert!(!a_state.contains("task B: a different task"), "task A's state leaked task B's: {a_state}");

    // 5. `harness_authorize` through the federation answers for the caller's own key.
    let a_auth = text_of(
        call_federated(
            &catalog,
            &mut upstreams,
            "telos_harness_authorize",
            json!({"kind": "bash", "target": "cargo test"}),
        )
        .await,
    );
    assert!(a_auth.contains("\"allowed\": true"), "a fresh harness authorises a mutation: {a_auth}");

    // 6. Two durable logs on disk, one per key, both outside the repository.
    let logs: Vec<PathBuf> = walk(&fx.store)
        .into_iter()
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("log"))
        .collect();
    assert_eq!(logs.len(), 2, "one durable log per key: {logs:?}");
    assert!(
        logs.iter().any(|p| p.ends_with("task-a.log")) && logs.iter().any(|p| p.ends_with("task-b.log")),
        "{logs:?}"
    );
    for p in &logs {
        assert!(!p.starts_with(&repo), "a log inside the repository: {}", p.display());
    }
    assert!(!repo.join(".harness").exists(), "the harness wrote a repo artifact");
    assert!(!repo.join(".harness.merged").exists(), "the harness wrote a repo artifact");

    // 7. The gate on a federated call refuses for a task with no harness and opens for
    //    a fresh one. `evaluate_gate` resolves its identity from the environment (the
    //    same environment the `PreToolUse` gate sees), so this is the one place the
    //    test sets it — after every spawned child has been told its own task id.
    let previous = std::env::var("TELOS_HARNESS_DIR").ok();
    std::env::set_var("TELOS_HARNESS_DIR", &fx.store);
    std::env::set_var("TELOS_TASK_ID", "task-a");
    assert!(
        evaluate_gate(Some(&bin), &repo, false).await.is_ok(),
        "a fresh harness must open the gate"
    );
    std::env::set_var("TELOS_TASK_ID", "task-with-no-harness");
    match evaluate_gate(Some(&bin), &repo, false).await {
        Err(HarnessFederationError::GateRefused(reason)) => {
            assert!(reason.contains("no harness for"), "{reason}")
        }
        other => panic!("a task with no harness must be refused, got {other:?}"),
    }
    assert!(evaluate_gate(Some(&bin), &repo, true).await.is_ok(), "the human escape hatch opens it");
    match previous {
        Some(p) => std::env::set_var("TELOS_HARNESS_DIR", p),
        None => std::env::remove_var("TELOS_HARNESS_DIR"),
    }
    std::env::remove_var("TELOS_TASK_ID");
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else { return out };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p);
        }
    }
    out
}

#[tokio::test]
async fn the_gate_fails_closed_when_the_engine_is_absent_or_the_harness_is_absent() {
    let dir = tempfile::tempdir().unwrap();
    // No binary at all: an environment without the engine is a refusal, never a pass.
    // This is the behaviour that replaced `operately_gate`'s fail-open.
    match evaluate_gate(Some(Path::new("/nonexistent/telos-hook")), dir.path(), false).await {
        Err(HarnessFederationError::GateUnavailable(msg)) => {
            assert!(msg.contains("cannot run") || msg.contains("/nonexistent/telos-hook"), "{msg}")
        }
        other => panic!("a missing engine must refuse the call, got {other:?}"),
    }
    // The human escape hatch is the only way through without an engine.
    assert!(evaluate_gate(Some(Path::new("/nonexistent/telos-hook")), dir.path(), true).await.is_ok());
    // An answer this code cannot read is a refusal, not permission.
    assert!(matches!(gate_verdict(""), GateVerdict::Refused(_)));
    assert!(matches!(gate_verdict("{\"status\":\"UNKNOWN\"}"), GateVerdict::Refused(_)));
    assert_eq!(gate_verdict("{\"status\":\"FRESH\"}"), GateVerdict::Open);
}

/// The upstream is a hard requirement for a caller that needs the harness: the
/// configuration must be able to produce it, and a server that is not the harness
/// server must be caught by its tool list. Both are pure, so they run everywhere.
#[test]
fn a_configured_upstream_must_actually_advertise_the_harness_tools() {
    let bin = Path::new("/usr/local/bin/telos-hook");
    let specs = parse_mcp_servers(&config_json(bin)).expect("the production declaration parses");
    let spec = conduit::harness::harness_spec(&specs).expect("the telos upstream is declared");
    match &spec.server {
        conduit::mcp_config::RawServer::Local { command, environment, enabled, .. } => {
            assert_eq!(command.last().map(String::as_str), Some("harness-mcp"));
            assert!(*enabled);
            assert!(environment.is_empty(), "the runtime's environment is inherited on purpose");
        }
        other => panic!("the harness upstream must be local, got {other:?}"),
    }
    let full: Vec<String> = TOOLS.iter().map(|t| t.to_string()).collect();
    assert!(missing_tools(&full).is_empty());
    let wrong_server = vec!["read_file".to_string(), "write_file".to_string()];
    assert_eq!(missing_tools(&wrong_server).len(), TOOLS.len());
}

/// The binary the fixture uses must be the real engine, not a shim: `--help` names the
/// harness family, and `harness state` answers with the keyed JSON this test asserts on.
#[test]
fn the_binary_under_test_is_the_harness_engine() {
    let bin = telos_hook();
    let help = Command::new(&bin).arg("--help").output().expect("the binary runs");
    let text = String::from_utf8_lossy(&help.stdout);
    assert!(text.contains("telos-hook harness <command>"), "{text}");
    assert!(text.contains("harness-mcp"), "{text}");
}
