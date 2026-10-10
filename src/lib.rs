//! conduit — resource/context aggregation middleware between agent runtimes
//! and the model. See ARCHITECTURE.md for the full scope; this crate
//! currently implements the MCP client + upstream federation slice of it.

// Modules restored one at a time by the C2a build-unblock PR. Each commit in
// that PR un-gates exactly one module (plus the dependency it needs); a module
// that cannot come back stays listed here with the precise reason.
//
// STILL GATED (removed from this file until restored):
//   artifact      needs `memoryfold::git_history` + `caretaker-evidence`
//   agent_skill   source not in git history of this repo
//   capability    source not in git history of this repo
//   (tool_registry + privacy restored below)
pub mod a2a;
pub mod agent_loop_dispatch;
pub mod client;
pub mod codemode;
pub mod federation;
pub mod hcom;
pub mod hooks;
pub mod privacy;
pub mod task_bus;
pub mod task_bus_outbox;
pub mod tool_registry;
