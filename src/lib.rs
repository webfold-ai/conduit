//! conduit — resource/context aggregation middleware between agent runtimes
//! and the model. See ARCHITECTURE.md for the full scope; this crate
//! currently implements the MCP client + upstream federation slice of it.

pub mod a2a;
pub mod accounts;
pub mod agent_loop_dispatch;
pub mod agent_skill;
pub mod artifact;
pub mod capability;
pub mod client;
pub mod codemode;
pub mod federation;
pub mod gateway;
pub mod gated_queue;
pub mod harness;
pub mod hcom;
pub mod hooks;
pub mod mcp_config;
pub mod meter;
pub mod outbox_driver;
pub mod privacy;
mod record_log;
pub mod scope;
pub mod sessions;
pub mod servelet_gateway;
pub mod task_bus;
pub mod task_bus_outbox;
pub mod telos_gate;
pub mod tool_annotations;
pub mod tool_registry;

// Webfold PageIndex adoption (Slice 5): the `ptyktos.tree_search` MCP tool's
// input/output types. Behind `tree-search` (off by default) because only
// tree-reasoning consumers need them; build/test it with `--features tree-search`.
#[cfg(feature = "tree-search")]
pub mod tools;
