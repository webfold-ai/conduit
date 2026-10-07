//! conduit — resource/context aggregation middleware between agent runtimes
//! and the model. See ARCHITECTURE.md for the full scope; this crate
//! currently implements the MCP client + upstream federation slice of it.

// TEMPORARILY disabled for isolated codemode.rs verification — both pull in `bedrock`,
// which is currently broken upstream (sangdb API drift, unrelated to codemode.rs). Restore
// once that's fixed.
pub mod artifact;
pub mod agent_loop_dispatch;
pub mod client;
pub mod codemode;
pub mod federation;
pub mod hooks;
pub mod task_bus;
pub mod hcom;

// A2A v1.0 protocol support (lifted from nasiko): the agent_skill /
// capability / tool_registry modules live on a feature branch we haven't
// merged here yet. Commented out to keep `conduit` building on the
// agent-observability branch; the modules re-appear on the A2A branch where
// they were authored (commit bed546a).
// pub mod agent_skill;
// pub mod capability;
// pub mod tool_registry;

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
// The `tools` directory is feature-gated behind `tree-search` so a
// consumer that only needs the rest of conduit doesn't pull the
// memoryfold + PageIndex surface.
#[cfg(feature = "tree-search")]
pub mod tools;
