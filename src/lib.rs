//! conduit — resource/context aggregation middleware between agent runtimes
//! and the model. See ARCHITECTURE.md for the full scope; this crate
//! currently implements the MCP client + upstream federation slice of it.

// TEMPORARILY disabled for isolated codemode.rs verification — both pull in `bedrock`,
// which is currently broken upstream (sangdb API drift, unrelated to codemode.rs). Restore
// once that's fixed.
pub mod artifact;
pub mod agent_loop_dispatch;
pub mod agent_skill;
pub mod capability;
pub mod client;
pub mod codemode;
pub mod federation;
pub mod hooks;
pub mod task_bus;
pub mod tool_registry;
pub mod hcom;
pub mod task_bus_outbox;
