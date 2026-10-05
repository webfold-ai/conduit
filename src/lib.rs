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
// Pure parts of the `conduit_serve` stdio federation front (config + rules_for).
pub mod serve;

// Ptyktos agent-observability substrate (Phases 5.1 / 5.2 / 5.4).
// All opt-in: a deployment that doesn't want Ptyktos-native identity /
// telos-gating / OTel just doesn't import these modules.
pub mod identity;
pub mod telos_gate;
#[cfg(feature = "otel")]
pub mod otel;

// Ptyktos PageIndex adoption (Slice 5 of swot-pageindex.md):
// Ptyktos-native MCP tool for vectorless tree-reasoning retrieval.
// Reuses memoryfold::tree_optimize + memoryfold::room_context_tree.
pub mod tools;
