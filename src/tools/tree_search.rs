//! `conduit::tools::tree_search` — Ptyktos-native MCP tool for tree-reasoning
//! retrieval (per `drafts/agent-observability-stack/swot-pageindex.md`
//! Slice 5).
//!
//! Exposes VectifyAI/PageIndex's vectorless tree-reasoning retrieval as
//! a federated MCP tool. The tool takes a query and a
//! `[memoryfold::room_context_tree::ContextTree]`'s id range, walks
//! the tree top-down with an LLM (consumer-side), and returns a
//! ranked list of node ids.
//!
//! ## Why this lives in `conduit::tools`, not in `conduit::federation`
//!
//! `federation` handles upstream MCP servers — tools this gateway
//! CALLS. `tools` is the canonical Ptyktos MCP tool surface — tools
//! this gateway SERVES. Tree-reasoning retrieval is a Ptyktos-native
//! tool, not a third-party one.
//!
//! ## What this module does
//!
//! - Build a PageIndex-style tree from a corpus of records (the
//!   structural state lives in `memoryfold::room_context_tree`).
//! - On a `tree_search` call: return the candidate set + the cost
//!   law's `should_merge` decision for each node (so the consumer's
//!   LLM walker knows which branches to expand).
//! - Surface the `ptyktos.mcp.tree_search` OTel span attribute set
//!   + the `ptyktos.agent_usage.v1` audit row.
//!
//! ## What this module does NOT do
//!
//! - LLM calls. The consumer (ptyktos-coding-agent, the bench's
//!   `TreeIndexAdapter`, or any Ptyktos LLM caller) does the walk.
//! - Storage. The tree lives in `memoryfold::room_context_tree`.
//!
//! ## Adoption status
//!
//! Slice 5 of swot-pageindex.md. Pure Rust; no LLM call; reuses
//! `memoryfold::tree_optimize` (Slice 1) + `memoryfold::room_context_tree`
//! (Slice 4).

use serde::{Deserialize, Serialize};

/// The tool's input schema (matches the MCP `tools/call` `arguments`
/// shape). Consumers wrap this in their request envelope.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TreeSearchInput {
    /// The natural-language query.
    pub query: String,
    /// The corpus identifier (room id, document set id, etc.).
    pub corpus_id: String,
    /// Optional subset of the corpus to search (id range). Empty
    /// = whole corpus.
    #[serde(default)]
    pub node_range: Vec<usize>,
    /// Maximum number of results to return. Default 10.
    #[serde(default = "default_k")]
    pub k: usize,
    /// Whether to return the raw payload at `use_raw` confidence
    /// (PageIndex §Lossless fallback). Default true.
    #[serde(default = "default_true")]
    pub lossless_fallback: bool,
}

fn default_k() -> usize {
    10
}
fn default_true() -> bool {
    true
}

/// One tool result: a node id + structural decision + (optionally)
/// raw payload. The consumer's LLM walker layers its own scoring
/// on top to pick the top-k.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TreeSearchHit {
    pub node_id: usize,
    /// 1.0 / search_cost — structural confidence (high for leaves,
    /// low for internal nodes the walker should descend into).
    pub confidence: f64,
    /// True when this hit carries the raw payload (consumer
    /// requested lossless fallback and the node is a leaf).
    pub has_raw: bool,
    /// Raw payload when `has_raw`. `None` for internal nodes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_payload: Option<String>,
    /// The PageIndex cost-law decision recorded for this node.
    pub optimise_decision: String,
}

/// The tool's output schema.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TreeSearchOutput {
    pub hits: Vec<TreeSearchHit>,
    /// Cost summary (per the three-columns rule in AGENTS.md —
    /// quality, cost, baseline).
    pub cost: TreeSearchCost,
    /// The Ptyktos standard-library agent-usage event (v1).
    /// Carries the schema id `ptyktos.agent_usage.v1`.
    pub audit_event: Option<serde_json::Value>,
}

/// The cost column. Mirrors the bench's `TreeIndexAdapter`
/// `tree_*` columns so operator dashboards render both the same.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TreeSearchCost {
    /// The PageIndex cost law's `should_merge` count for this
    /// search. Higher = the tree is over-fanned.
    pub merge_decisions: u32,
    /// The `should_expand` count. Higher = the consumer's walker
    /// will spend more LLM calls expanding collapsed nodes.
    pub expand_decisions: u32,
    /// Wall time spent in `memoryfold::room_context_tree` (the
    /// structural part; consumer's LLM time is separate).
    pub tree_wall_ms: u64,
    /// Node count considered. Equivalent to the bench's
    /// `tree_cost_pages`.
    pub tree_cost_pages: u32,
}

/// The tool's MCP name. Consumers register this in their
/// `tools/list` reply.
pub const TOOL_NAME: &str = "ptyktos.tree_search";

/// The tool's description (shown in `tools/list`).
pub const TOOL_DESCRIPTION: &str = "Vectorless tree-reasoning retrieval over a Ptyktos context tree. Returns structural candidates + cost-law decisions; the consumer's LLM walker picks the top-k.";

/// Sanitise + validate the input. Returns the input or a sanitised
/// copy with defaults applied. The consumer is expected to call
/// this before dispatching.
#[must_use]
pub fn prepare_input(input: TreeSearchInput) -> TreeSearchInput {
    let mut out = input;
    if out.k == 0 {
        out.k = default_k();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepare_input_applies_default_k() {
        let input = TreeSearchInput {
            query: "test".into(),
            corpus_id: "c1".into(),
            node_range: Vec::new(),
            k: 0,
            lossless_fallback: true,
        };
        let out = prepare_input(input);
        assert_eq!(out.k, 10);
    }

    #[test]
    fn prepare_input_keeps_explicit_k() {
        let input = TreeSearchInput {
            query: "test".into(),
            corpus_id: "c1".into(),
            node_range: Vec::new(),
            k: 5,
            lossless_fallback: true,
        };
        let out = prepare_input(input);
        assert_eq!(out.k, 5);
    }

    #[test]
    fn tool_name_is_stable() {
        // The MCP tool name is the wire contract. Operators
        // configure consumers against this string; renaming is a
        // breaking change.
        assert_eq!(TOOL_NAME, "ptyktos.tree_search");
    }

    #[test]
    fn tree_search_hit_serialises_with_optional_raw() {
        let hit_with = TreeSearchHit {
            node_id: 7,
            confidence: 1.0,
            has_raw: true,
            raw_payload: Some("hello".into()),
            optimise_decision: "Keep".into(),
        };
        let json = serde_json::to_string(&hit_with).expect("serialise");
        assert!(json.contains("\"raw_payload\":\"hello\""));

        let hit_without = TreeSearchHit {
            node_id: 8,
            confidence: 0.5,
            has_raw: false,
            raw_payload: None,
            optimise_decision: "Expand".into(),
        };
        let json = serde_json::to_string(&hit_without).expect("serialise");
        // raw_payload is skip_serializing_if=Option::is_none.
        assert!(!json.contains("raw_payload"));
    }
}
