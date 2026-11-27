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
}
