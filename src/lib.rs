//! conduit — resource/context aggregation middleware between agent runtimes
//! and the model. See ARCHITECTURE.md for the full scope; this crate
//! currently implements the MCP client + upstream federation slice of it.

// TEMPORARILY disabled for isolated codemode.rs verification — both pull in `bedrock`,
// which is currently broken upstream (sangdb API drift, unrelated to codemode.rs). Restore
// once that's fixed.
// pub mod artifact;
pub mod agent_loop_dispatch;
pub mod client;
pub mod codemode;
pub mod federation;
pub mod hooks;
pub mod http_client;
// pub mod hcom;
