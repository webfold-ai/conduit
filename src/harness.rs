//! `conduit::harness` — federation of the keyed per-task harness.
//!
//! ## Why this module declares an upstream instead of implementing the harness
//!
//! The harness is one policy: which actions are authorised, what the constraint
//! list is, and whether it is FRESH. `telos-harness` (webfold-ai/telos#34) owns
//! it; `conduit`'s job — per its own README — is to *federate*, so an agent
//! runtime (`claude`, `pi`, `codex`, `opencode`) reaches that policy through one
//! place. A second implementation here would be the exact defect being retired:
//! the old gate re-implemented the engine's read-only allowlist in bash and the
//! engine's `authorize_action` went uncalled.
//!
//! ## The dependency direction, and why it is not a new dependency
//!
//! `conduit-mcp` — this repository's MCP protocol core — is consumed **by**
//! telos (`telos-runtime` pins it, telos#32). This repository also consumes
//! telos's policy crate (`telos-policy`, for [`crate::telos_gate`]). So the two
//! repositories already depend on each other at crate granularity. Adding
//! `conduit -> telos-harness` would make that a compile-time edge in both
//! directions for a surface that is *protocol*, not policy, and it would put the
//! harness's durable store inside every conduit build.
//!
//! The chosen direction is federation: telos ships the stdio MCP server
//! (`telos-hook harness-mcp`), conduit declares it as the upstream `telos`, and
//! the runtime sees `telos_harness_state` … `telos_harness_authorize`. One
//! implementation, no new dependency, and the same wiring every other upstream
//! uses ([`crate::mcp_config`], [`crate::federation`]).
//!
//! ## What a runtime gets
//!
//! | federated tool | what it answers |
//! |---|---|
//! | `telos_harness_state` | this task's harness: phase, counts, FRESH / STALE / ABSENT |
//! | `telos_harness_generate` | compile the constraint list for this task and file it under its key |
//! | `telos_harness_phase` | move this task's phase (recorded, not overwritten) |
//! | `telos_harness_verify` | run the verification steps and record a receipt per step |
//! | `telos_harness_authorize` | ask the engine whether one edit or command is authorised |
//!
//! The harness itself is keyed by `(task_id | session_id, repo)` and stored in
//! `iotadb-log` outside every repository, so two tasks in one repository stay
//! isolated and no `generate` writes into a working tree.

use std::path::Path;

/// The upstream name. `federation::prefixed_name` turns it into the tool prefix,
/// so the federated names are `telos_harness_state`, … .
pub const UPSTREAM: &str = "telos";

/// The binary telos ships for this.
pub const BINARY: &str = "telos-hook";

/// The argument that starts the harness MCP server on stdio.
pub const SERVE_ARG: &str = "harness-mcp";

/// The `PreToolUse` subcommand: hook payload on stdin, exit 0 allows, exit 2
/// refuses.
pub const GATE_ARG: &str = "gate";

/// The tools the server exposes, before the upstream prefix.
pub const TOOLS: &[&str] = &[
    "harness_state",
    "harness_generate",
    "harness_phase",
    "harness_verify",
    "harness_authorize",
];

/// The upstream entry as `~/.config/conduit/mcp.json` (or any host using this
/// shape) writes it: a `local` server whose command is the telos binary.
///
/// The entry names no `environment`, so the server inherits the runtime's own
/// environment — which is how it learns *whose* harness to read. The runtime must
/// export `TELOS_TASK_ID` (the Operately task) or a session id; without one the
/// server refuses to key a harness and says so, because an unkeyed harness is the
/// shared repo-root slot this replaces.
#[must_use]
pub fn upstream_document(binary: &Path) -> serde_json::Value {
    serde_json::json!({
        "mcp": {
            UPSTREAM: {
                "type": "local",
                "command": [binary.display().to_string(), SERVE_ARG],
                "enabled": true,
                "timeout": 30000
            }
        }
    })
}

/// [`upstream_document`] as the JSON text an operator pastes into a config file.
#[must_use]
pub fn config_json(binary: &Path) -> String {
    serde_json::to_string_pretty(&upstream_document(binary)).unwrap_or_else(|_| "{}".to_string())
}

/// The tool names a runtime sees once this upstream is federated.
#[must_use]
pub fn federated_tool_names() -> Vec<String> {
    TOOLS.iter().map(|t| crate::federation::prefixed_name(UPSTREAM, t)).collect()
}

/// The `PreToolUse` command line for the harness gate.
///
/// This replaces `~/.claude/hooks/harness-gate.sh`, which re-implemented the
/// engine's decision in bash because `syndesi harness auth` had been deleted. The
/// gate is now the engine itself: `telos-hook gate`.
#[must_use]
pub fn gate_hook_command(binary: &Path) -> String {
    format!("{} {}", binary.display(), GATE_ARG)
}

// ---------------------------------------------------------------------------
// The upstream must be there, or the call fails
// ---------------------------------------------------------------------------

/// Why the harness upstream could not be used.
///
/// Every variant exists so that "the harness is not configured" is a specific,
/// loud failure and not an empty catalog. This is the failure the retired bash
/// gate had for its whole life: absent enforcement that is indistinguishable from
/// enforcement that passed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HarnessFederationError {
    /// No upstream named [`UPSTREAM`] in the configuration at all.
    NotConfigured,
    /// Configured, but `enabled: false`.
    Disabled,
    /// Configured as a remote (HTTP/SSE) server: this repository federates the
    /// harness over stdio only, and a remote entry would be silently skipped by
    /// [`crate::federation::spawn_upstreams`].
    WrongTransport,
    /// Configured, spawn or `initialize` failed (the message is the reason).
    Spawn(String),
    /// Spawned and initialized, but it did not advertise every harness tool. A
    /// server missing `harness_authorize` must not look like a working harness.
    ToolsMissing(Vec<String>),
    /// The gate could not reach the engine (no `telos-hook`, or it could not run).
    GateUnavailable(String),
    /// The engine answered, and the answer was not FRESH.
    GateRefused(String),
}

impl std::fmt::Display for HarnessFederationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotConfigured => write!(
                f,
                "no `{UPSTREAM}` MCP upstream is configured, so there is no per-task harness to call.\
                 A federated harness that is absent must not look like one that allowed: configure\
                 it (conduit::harness::config_json) or fix the configuration."
            ),
            Self::Disabled => write!(f, "the `{UPSTREAM}` upstream is configured but `enabled: false`"),
            Self::WrongTransport => write!(
                f,
                "the `{UPSTREAM}` upstream is a `remote` (HTTP/SSE) entry; the harness is federated over\
                 stdio (`{BINARY} {SERVE_ARG}`), and spawn_upstreams would skip a remote entry silently"
            ),
            Self::Spawn(e) => write!(f, "the `{UPSTREAM}` upstream could not start: {e}"),
            Self::ToolsMissing(tools) => write!(
                f,
                "the `{UPSTREAM}` upstream did not advertise {} — it is not the harness server",
                tools.join(", ")
            ),
            Self::GateUnavailable(e) => write!(
                f,
                "the harness gate cannot run: {e}. Install the engine (cargo install --path telos-hook\
                 --bin telos-hook) or set TELOS_HARNESS_GATE=off in the environment that launches the agent."
            ),
            Self::GateRefused(e) => write!(f, "the harness gate refused the call: {e}"),
        }
    }
}

impl std::error::Error for HarnessFederationError {}

/// The harness upstream's declaration, or a specific error.
///
/// Validates all three ways an entry can be present-but-unusable before anything is
/// spawned, so the caller gets "not configured" / "disabled" / "wrong transport"
/// rather than an empty tool list.
pub fn harness_spec(
    specs: &[crate::mcp_config::ServerSpec],
) -> Result<&crate::mcp_config::ServerSpec, HarnessFederationError> {
    let spec = specs.iter().find(|s| s.name == UPSTREAM).ok_or(HarnessFederationError::NotConfigured)?;
    match &spec.server {
        crate::mcp_config::RawServer::Local { enabled: false, .. } => Err(HarnessFederationError::Disabled),
        crate::mcp_config::RawServer::Remote { .. } => Err(HarnessFederationError::WrongTransport),
        crate::mcp_config::RawServer::Local { .. } => Ok(spec),
    }
}

/// The harness tools that are missing from a set of advertised tool names.
#[must_use]
pub fn missing_tools(advertised: &[String]) -> Vec<String> {
    TOOLS.iter().filter(|t| !advertised.iter().any(|a| a == *t)).map(|t| (*t).to_string()).collect()
}

/// The engine's binary: `$TELOS_HOOK_BIN`, else `telos-hook` on `PATH`.
#[must_use]
pub fn hook_binary() -> std::path::PathBuf {
    match std::env::var_os("TELOS_HOOK_BIN") {
        Some(p) if !p.is_empty() => std::path::PathBuf::from(p),
        _ => std::path::PathBuf::from(BINARY),
    }
}

/// The human escape hatch, read from the environment that launches the agent — the
/// same switch the `PreToolUse` gate honours. An inline assignment on a tool command
/// does not reach here, which is the asymmetry that makes it a human switch.
#[must_use]
pub fn gate_disabled() -> bool {
    for var in ["TELOS_HARNESS_GATE", "SYNDESI_HARNESS_GATE"] {
        if let Ok(v) = std::env::var(var) {
            if v.eq_ignore_ascii_case("off") {
                return true;
            }
        }
    }
    false
}

/// What the engine's `state --json` answer means for a federated call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GateVerdict {
    Open,
    Refused(String),
}

/// Read a `telos-hook harness state --json` payload. Pure, so the mapping is
/// testable without a process: `FRESH` opens, everything else refuses, and an
/// unparseable answer refuses too — an answer this code cannot read must never be
/// reported as permission.
#[must_use]
pub fn gate_verdict(state_json: &str) -> GateVerdict {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(state_json.trim()) else {
        return GateVerdict::Refused(format!(
            "`{BINARY} harness state --json` returned something that is not JSON: {}",
            state_json.trim().chars().take(120).collect::<String>()
        ));
    };
    let key = v.get("key").and_then(|k| k.as_str()).unwrap_or("(no key)");
    match v.get("status").and_then(|s| s.as_str()) {
        Some("FRESH") => GateVerdict::Open,
        Some("STALE") => {
            let why = v
                .get("state")
                .and_then(|s| s.get("stale_reason"))
                .and_then(|r| r.as_str())
                .unwrap_or("the constraint list no longer matches this task");
            GateVerdict::Refused(format!("the harness for {key} is STALE — {why}"))
        }
        Some("ABSENT") => GateVerdict::Refused(format!(
            "no harness for {key}. The loop starts at HARNESS: `{BINARY} harness generate \"<task>\" \
             --task-id <operately-task-id> --repo <repo>`"
        )),
        other => GateVerdict::Refused(format!(
            "`{BINARY} harness state --json` answered with status {other:?} for {key}, which this gate does not recognise"
        )),
    }
}

// ---------------------------------------------------------------------------
// Spawning: an error, never a skip
// ---------------------------------------------------------------------------

/// Spawn **only** the harness upstream and hand back a live client.
///
/// [`crate::federation::spawn_upstreams`] deliberately reports a failed upstream in
/// its `skipped` list and carries on, which is right for optional tool servers. It is
/// wrong for the harness: a caller that asked for the harness and got nothing must be
/// told. So this wraps that function, keeps its report, and turns every entry in it
/// into an error.
///
/// # Errors
/// Any [`HarnessFederationError`]: not configured, disabled, wrong transport, or a
/// spawn/`initialize` failure reported by the child.
pub async fn spawn_harness(
    specs: Vec<crate::mcp_config::ServerSpec>,
) -> Result<crate::federation::Upstream, HarnessFederationError> {
    harness_spec(&specs)?;
    let spec = specs
        .into_iter()
        .find(|s| s.name == UPSTREAM)
        .ok_or(HarnessFederationError::NotConfigured)?;
    let table = crate::federation::servers_from_specs(vec![spec]);
    let (mut upstreams, skipped) = crate::federation::spawn_upstreams(&table).await;
    if let Some(reason) = skipped.first() {
        return Err(HarnessFederationError::Spawn(reason.clone()));
    }
    upstreams.pop().ok_or(HarnessFederationError::Spawn("the upstream did not start".into()))
}

/// The harness upstream's catalog, after checking the server really is the harness
/// server. `missing_tools` is how a wrong binary (one that starts and speaks MCP but
/// has no harness tools) is caught instead of producing an empty, permissive catalog.
///
/// # Errors
/// [`HarnessFederationError::ToolsMissing`] naming every tool the server did not
/// advertise.
pub async fn harness_catalog(
    upstream: &mut crate::federation::Upstream,
) -> Result<Vec<crate::federation::CatalogEntry>, HarnessFederationError> {
    let catalog = crate::federation::build_catalog(std::slice::from_mut(upstream)).await;
    let names: Vec<String> = catalog.iter().map(|e| e.tool.name.clone()).collect();
    let missing = missing_tools(&names);
    if !missing.is_empty() {
        return Err(HarnessFederationError::ToolsMissing(missing));
    }
    Ok(catalog)
}

// ---------------------------------------------------------------------------
// The gate on a federated call
// ---------------------------------------------------------------------------

/// Ask the engine whether this task may make a federated call.
///
/// **This fails closed.** The function it replaced (`federation::operately_gate`)
/// shelled out to `syndesi harness state` and returned `Ok` when the binary was
/// missing, so an environment without the engine was indistinguishable from one
/// where the harness was fresh — the same defect as the bash gate that never ran.
/// Missing engine, unreadable answer, STALE and ABSENT now all refuse.
///
/// The human escape hatch is [`gate_disabled`] (`TELOS_HARNESS_GATE=off`), read from
/// the environment that launches the agent.
///
/// # Errors
/// [`HarnessFederationError::GateUnavailable`] when the binary cannot run, or
/// [`HarnessFederationError::GateRefused`] with the engine's own reason.
pub async fn evaluate_gate(
    binary: Option<&Path>,
    cwd: &Path,
    disabled: bool,
) -> Result<(), HarnessFederationError> {
    if disabled {
        return Ok(());
    }
    let bin = binary.map(Path::to_path_buf).unwrap_or_else(hook_binary);
    let out = tokio::process::Command::new(&bin)
        .args(["harness", "state", "--json", "--repo"])
        .arg(cwd)
        .output()
        .await
        .map_err(|e| HarnessFederationError::GateUnavailable(format!("{}: {e}", bin.display())))?;
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    match gate_verdict(&stdout) {
        GateVerdict::Open => Ok(()),
        GateVerdict::Refused(reason) => Err(HarnessFederationError::GateRefused(reason)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp_config::{parse_mcp_servers, RawServer};
    use std::path::PathBuf;

    fn bin() -> PathBuf {
        PathBuf::from("/home/ctown/.local/bin/telos-hook")
    }

    #[test]
    fn the_declared_upstream_parses_as_a_local_mcp_server() {
        let text = config_json(&bin());
        let specs = parse_mcp_servers(&text).expect("the document this module emits must parse");
        assert_eq!(specs.len(), 1);
        let spec = &specs[0];
        assert_eq!(spec.name, UPSTREAM);
        match &spec.server {
            RawServer::Local { command, enabled, timeout, cwd, environment } => {
                assert_eq!(command, &vec!["/home/ctown/.local/bin/telos-hook".to_string(), "harness-mcp".to_string()]);
                assert!(*enabled);
                assert_eq!(*timeout, Some(30_000));
                assert!(cwd.is_none());
                // Inheriting the runtime's environment is how the server learns whose
                // harness it is; a fixed map here would pin every task to one id.
                assert!(environment.is_empty(), "{environment:?}");
            }
            other => panic!("expected a local stdio server, got {other:?}"),
        }
    }

    #[test]
    fn the_federated_names_carry_the_upstream_prefix_a_runtime_will_see() {
        assert_eq!(
            federated_tool_names(),
            vec![
                "telos_harness_state",
                "telos_harness_generate",
                "telos_harness_phase",
                "telos_harness_verify",
                "telos_harness_authorize",
            ]
        );
    }

    #[test]
    fn the_gate_hook_is_the_engine_and_not_a_script() {
        let cmd = gate_hook_command(&bin());
        assert_eq!(cmd, "/home/ctown/.local/bin/telos-hook gate");
        assert!(!cmd.contains("syndesi"), "the retired engine must not appear in the wiring");
        assert!(!cmd.contains("harness-gate.sh"), "the bash re-implementation is retired");
    }

    #[test]
    fn the_upstream_and_the_gate_are_the_same_binary() {
        // One implementation: the process that answers `tools/call` is the process
        // that answers `PreToolUse`, so the two cannot disagree about the policy.
        let text = config_json(&bin());
        assert!(text.contains(BINARY));
        assert!(gate_hook_command(&bin()).contains(BINARY));
    }

    use crate::mcp_config::ServerSpec;
    use std::collections::BTreeMap;

    fn local(name: &str, enabled: bool) -> ServerSpec {
        ServerSpec {
            name: name.to_string(),
            server: RawServer::Local {
                command: vec![BINARY.to_string(), SERVE_ARG.to_string()],
                cwd: None,
                environment: BTreeMap::new(),
                enabled,
                timeout: None,
            },
        }
    }

    #[test]
    fn an_absent_upstream_is_a_specific_error_and_not_an_empty_catalog() {
        // The failure the retired bash gate had for its whole life: enforcement that
        // is absent being indistinguishable from enforcement that passed.
        let specs = vec![local("sre", true)];
        assert_eq!(harness_spec(&specs).unwrap_err(), HarnessFederationError::NotConfigured);
        assert!(harness_spec(&vec![]).is_err(), "an empty configuration is not a working harness");
        let msg = harness_spec(&vec![]).unwrap_err().to_string();
        assert!(msg.contains("must not look like one that allowed"), "{msg}");
    }

    #[test]
    fn a_disabled_upstream_is_not_a_working_harness() {
        let specs = vec![local(UPSTREAM, false)];
        assert_eq!(harness_spec(&specs).unwrap_err(), HarnessFederationError::Disabled);
        assert!(harness_spec(&vec![local(UPSTREAM, true)]).is_ok());
    }

    #[test]
    fn a_remote_upstream_is_refused_rather_than_silently_skipped() {
        let specs = vec![ServerSpec {
            name: UPSTREAM.to_string(),
            server: RawServer::Remote {
                url: "https://example.invalid/mcp".into(),
                headers: BTreeMap::new(),
                enabled: true,
                timeout: None,
            },
        }];
        assert_eq!(harness_spec(&specs).unwrap_err(), HarnessFederationError::WrongTransport);
    }

    #[test]
    fn a_server_that_does_not_advertise_every_harness_tool_is_not_the_harness_server() {
        let all: Vec<String> = TOOLS.iter().map(|t| t.to_string()).collect();
        assert!(missing_tools(&all).is_empty());
        let partial: Vec<String> = all.iter().filter(|t| *t != "harness_authorize").cloned().collect();
        assert_eq!(missing_tools(&partial), vec!["harness_authorize".to_string()]);
        assert_eq!(missing_tools(&[]).len(), TOOLS.len());
    }

    #[test]
    fn only_fresh_opens_and_an_unreadable_answer_refuses() {
        assert_eq!(gate_verdict(r#"{"status":"FRESH","key":"telos-harness://r/t"}"#), GateVerdict::Open);
        for (json, needle) in [
            (r#"{"status":"ABSENT","key":"telos-harness://r/t"}"#, "no harness for telos-harness://r/t"),
            (
                r#"{"status":"STALE","key":"k","state":{"stale_reason":"AGENTS.md (edited)"}}"#,
                "is STALE — AGENTS.md (edited)",
            ),
            (r#"{"status":"MAYBE"}"#, "does not recognise"),
            ("", "not JSON"),
        ] {
            match gate_verdict(json) {
                GateVerdict::Refused(r) => assert!(r.contains(needle), "{json}: {r}"),
                GateVerdict::Open => panic!("{json} must not open the gate"),
            }
        }
    }
}
