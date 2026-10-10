//! conduit — resource/context aggregation middleware between agent runtimes
//! and the model. See ARCHITECTURE.md for the full scope; this crate
//! currently implements the MCP client + upstream federation slice of it.

// Modules restored one at a time by the C2a build-unblock PR. Each commit in
// that PR un-gates exactly one module (plus the dependency it needs); a module
// that cannot come back stays listed here with the precise reason.
//
// STILL GATED (removed from this file until restored):
//   (tool_registry + privacy restored below)
pub mod a2a;
pub mod agent_loop_dispatch;
pub mod agent_skill;
pub mod artifact;
pub mod client;
pub mod codemode;
pub mod federation;
pub mod hcom;
pub mod capability;
pub mod hooks;
pub mod privacy;
pub mod task_bus;
pub mod telos_gate;
pub mod task_bus_outbox;
pub mod tool_registry;

// Ptyktos PageIndex adoption (Slice 5): the `ptyktos.tree_search` MCP tool's
// input/output types. Behind `tree-search` (off by default) because only
// tree-reasoning consumers need them; build/test it with `--features tree-search`.
#[cfg(feature = "tree-search")]
pub mod tools;
