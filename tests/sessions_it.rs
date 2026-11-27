//! The sessions slice against real things: a real git repository carrying `Session-Id` trailers, a
//! real `iotadb-log` file, and the real MCP protocol core. The only synthetic input is the
//! labelled fixture.

use std::path::{Path, PathBuf};
use std::process::Command;

use conduit::sessions::{ingest, mcp::SessionsServer, SessionStore};
use conduit_mcp::handle_line;
use serde_json::{json, Value};

const FIXTURE: &str = include_str!("fixtures/sessions/SYNTHETIC-two-sessions.canonical.jsonl");

fn scratch(tag: &str) -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("sessions-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn git(repo: &Path, args: &[&str]) {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A repo with: a trailer commit for `cc-1` (+3 -1), a trailer commit for `cc-1` from another
/// agent line, a commit with no trailer, and a trailer commit for a session that was never ingested.
fn repo_with_trailers(dir: &Path) {
    git(dir, &["init", "-q", "-b", "main"]);
    std::fs::write(dir.join("f.txt"), "one\ntwo\n").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "plain commit, no trailer"]);
    std::fs::write(dir.join("f.txt"), "one\nTWO\nthree\nfour\n").unwrap();
    git(
        dir,
        &[
            "commit",
            "-q",
            "-am",
            "feat: the flag\n\nSession-Id: cc-1\nAgent: claude-code",
        ],
    );
    std::fs::write(dir.join("g.txt"), "g\n").unwrap();
    git(dir, &["add", "."]);
    git(
        dir,
        &[
            "commit",
            "-q",
            "-m",
            "docs: more\n\nSession-Id: cc-1\nAgent: claude-code",
        ],
    );
    std::fs::write(dir.join("h.txt"), "h\n").unwrap();
    git(dir, &["add", "."]);
    git(
        dir,
        &[
            "commit",
            "-q",
            "-m",
            "elsewhere\n\nSession-Id: never-ingested\nAgent: pi",
        ],
    );
}

#[test]
fn ingest_folds_two_sessions_counts_the_bad_lines_and_is_idempotent() {
    let d = scratch("fold");
    let mut store = SessionStore::open(&d.join("s.log")).unwrap();
    let rep = ingest(&mut store, FIXTURE, None, &Default::default()).unwrap();
    assert_eq!((rep.records, rep.malformed, rep.wrong_schema), (10, 1, 1));
    assert_eq!(
        (rep.sessions, rep.sessions_written, rep.sessions_unchanged),
        (2, 2, 0)
    );

    let cc = &store.state().sessions["claude-code:cc-1"];
    assert_eq!(cc.branch, "feat/flag");
    assert_eq!(cc.models, vec!["model-a", "model-b"]);
    assert_eq!(
        (
            cc.messages.user,
            cc.messages.assistant,
            cc.tool_calls,
            cc.tool_results
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(cc.files_touched, vec!["/work/app/src/flag.rs"]);
    assert_eq!(cc.responses, 2);
    assert_eq!(
        (
            cc.usage.input,
            cc.usage.output,
            cc.usage.cache_read,
            cc.usage.cache_write
        ),
        (14, 46, 100, 5)
    );
    assert_eq!(cc.usage.total(), 165);
    // The session spans midnight: its usage splits across two UTC days.
    assert_eq!(cc.usage_by_day["2026-11-26"].output, 40);
    assert_eq!(cc.usage_by_day["2026-11-27"].output, 6);
    assert_eq!(cc.started_at, "2026-11-26T23:59:50Z");
    assert_eq!(cc.last_activity_at, "2026-11-27T00:00:07Z");

    let pi = &store.state().sessions["pi:pi-1"];
    assert_eq!(pi.files_touched, vec!["/work/other/a.txt"]);
    assert_eq!(pi.usage.cache_write, 6);

    // The same input again writes nothing: the log does not grow on a re-ingest.
    let again = ingest(&mut store, FIXTURE, None, &Default::default()).unwrap();
    assert_eq!((again.sessions_written, again.sessions_unchanged), (0, 2));

    // And a fresh handle on the same file folds to the same state (it is durable, not in memory).
    let reopened = SessionStore::open(&d.join("s.log")).unwrap();
    assert_eq!(reopened.state().sessions, store.state().sessions);
}

#[test]
fn checkpoints_are_exactly_the_commits_whose_trailer_names_the_session() {
    let d = scratch("cp");
    let repo = d.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    repo_with_trailers(&repo);

    let mut store = SessionStore::open(&d.join("s.log")).unwrap();
    let rep = ingest(&mut store, FIXTURE, Some(&repo), &Default::default()).unwrap();
    assert_eq!(
        rep.checkpoints_linked, 2,
        "cc-1 has two trailer commits; pi-1 has none; `never-ingested` is no session here"
    );

    let cps = &store.state().checkpoints["claude-code:cc-1"];
    assert_eq!(cps.len(), 2);
    assert_eq!(cps[0].subject, "feat: the flag");
    assert_eq!(cps[0].agent, "claude-code");
    // f.txt went from "one\ntwo\n" to "one\nTWO\nthree\nfour\n": +3 -1.
    assert_eq!(
        (cps[0].files, cps[0].insertions, cps[0].deletions),
        (1, 3, 1)
    );
    assert_eq!(
        (cps[1].files, cps[1].insertions, cps[1].deletions),
        (1, 1, 0)
    );
    assert!(
        store
            .state()
            .checkpoints
            .get("pi:pi-1")
            .is_none_or(Vec::is_empty),
        "the plain commit is nobody's checkpoint"
    );

    // Linking again changes nothing; a repo with the trailers gone would replace the set.
    let again = ingest(&mut store, FIXTURE, Some(&repo), &Default::default()).unwrap();
    assert_eq!(again.checkpoint_sets_written, 0);
}

fn call(server: &SessionsServer, id: u64, method: &str, params: Value) -> Value {
    let req = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}).to_string();
    serde_json::from_str(&handle_line(server, &req).expect("a request gets a reply")).unwrap()
}

#[test]
fn the_mcp_tools_list_get_and_summarise_over_the_real_protocol() {
    let d = scratch("mcp");
    let repo = d.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    repo_with_trailers(&repo);
    let log = d.join("s.log");
    {
        let mut store = SessionStore::open(&log).unwrap();
        ingest(&mut store, FIXTURE, Some(&repo), &Default::default()).unwrap();
    }
    let server = SessionsServer::new(log);

    let tools = call(&server, 1, "tools/list", json!({}));
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "sessions_list",
            "sessions_timeline",
            "session_get",
            "usage_summary",
            "events_summary",
            "worktrees_list"
        ]
    );

    let list = call(
        &server,
        2,
        "tools/call",
        json!({"name": "sessions_list", "arguments": {}}),
    );
    let s = &list["result"]["structuredContent"];
    assert_eq!(s["total"], 2);
    assert_eq!(s["sessions"][0]["id"], "pi:pi-1", "newest activity first");
    assert_eq!(s["sessions"][1]["checkpoints"], 2);
    assert_eq!(
        (
            s["sessions"][1]["insertions"].as_u64(),
            s["sessions"][1]["deletions"].as_u64()
        ),
        (Some(4), Some(1))
    );

    let filtered = call(
        &server,
        3,
        "tools/call",
        json!({"name": "sessions_list", "arguments": {"project": "/work/app"}}),
    );
    assert_eq!(filtered["result"]["structuredContent"]["total"], 1);

    let got = call(
        &server,
        4,
        "tools/call",
        json!({"name": "session_get", "arguments": {"id": "claude-code:cc-1"}}),
    );
    assert_eq!(
        got["result"]["structuredContent"]["checkpoints"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let missing = call(
        &server,
        5,
        "tools/call",
        json!({"name": "session_get", "arguments": {"id": "nope"}}),
    );
    assert_eq!(
        missing["result"]["isError"], true,
        "a tool that ran and found nothing is a tool error, not a protocol error"
    );

    let by_day = call(
        &server,
        6,
        "tools/call",
        json!({"name": "usage_summary", "arguments": {"group_by": "day"}}),
    );
    let rows = by_day["result"]["structuredContent"]["rows"]
        .as_array()
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["key"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["2026-11-26", "2026-11-27"]
    );
    // The fixture's models are not in the price table: no cost is reported, and the tokens are counted as unpriced.
    assert_eq!(
        by_day["result"]["structuredContent"]["cost"]["usd"],
        Value::Null
    );
    assert_eq!(
        by_day["result"]["structuredContent"]["cost"]["unpriced_tokens"],
        165 + 18
    );
    let rate = by_day["result"]["structuredContent"]["usage"]["cache_hit_rate"]
        .as_f64()
        .unwrap();
    // (100 + 5) cache_read over prompt side (14+3 input, 105+5 cache): 105 / (17 + 105 + 11) hand-checked below.
    assert!((rate - 105.0 / 133.0).abs() < 1e-12, "{rate}");

    let bad = call(
        &server,
        7,
        "tools/call",
        json!({"name": "usage_summary", "arguments": {"group_by": "colour"}}),
    );
    assert!(
        bad.get("error").is_some(),
        "a bad argument is a protocol error: {bad}"
    );
    let unknown = call(
        &server,
        8,
        "tools/call",
        json!({"name": "sessions_delete", "arguments": {}}),
    );
    assert!(
        unknown.get("error").is_some(),
        "there is no write tool to call: {unknown}"
    );
}

#[test]
fn a_secret_in_the_first_prompt_never_reaches_the_store() {
    // Assembled at run time so no key-shaped literal sits in the source. None of these is a real
    // credential: they are the published shapes of an AWS key id, a GitHub token and an email.
    let aws = format!("AKIA{}", "IOSFODNN7EXAMPLE");
    let gh = format!("ghp_{}", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8");
    let mail = format!("{}@{}", "jane.doe", "example.com");
    let prompt =
        format!("deploy with key {aws} and token {gh}, mail {mail}\nsecond line is not the title");
    let line = json!({
        "schema": "telos.session.v1", "seq": 0, "source": "pi", "role": "user", "kind": "text",
        "text": prompt, "ts": "2026-11-27T02:00:00Z", "session": "sec-1", "cwd": "/work/x",
    })
    .to_string();
    let d = scratch("redact");
    let log = d.join("s.log");
    let mut store = SessionStore::open(&log).unwrap();
    ingest(&mut store, &line, None, &Default::default()).unwrap();
    let title = store.state().sessions["pi:sec-1"].title.clone();
    eprintln!("stored title: {title}");
    assert!(
        title.starts_with("deploy with key"),
        "a title that is only a placeholder is over-redaction: {title}"
    );
    for secret in [&aws, &gh, &mail] {
        assert!(
            !title.contains(secret.as_str()),
            "{secret} survived into the title: {title}"
        );
    }
    assert!(
        !title.contains("second line"),
        "title is the first line only"
    );
    // And not in the bytes on disk either: the log is what a backup or a sync would copy.
    let raw = std::fs::read(&log).unwrap();
    let raw = String::from_utf8_lossy(&raw);
    for secret in [&aws, &gh, &mail] {
        assert!(
            !raw.contains(secret.as_str()),
            "{secret} is in the log file"
        );
    }
}

#[test]
fn the_secret_layer_catches_what_the_pii_engine_alone_does_not() {
    // The GitHub-token shape passed straight through `ptyktos-redact` (measured: stored verbatim).
    let gh = format!("ghp_{}", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8");
    let out = conduit::privacy::redact_text(&format!("clone with {gh} now"));
    assert!(!out.contains(&gh), "{out}");
    assert!(
        out.contains("clone with") && out.contains("now"),
        "the rest of the text survives: {out}"
    );
}
