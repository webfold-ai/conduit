//! `conduit::telos_gate` — Cedar + GoRules ZEN policy gate on
//! `tools/call` (and optionally `tools/list`).
//!
//! Per the Ptyktos agent-observability plan (Phase 5.2,
//! `~/projects/ptyktos/drafts/agent-observability-stack/README.md`).
//! Mirrors `ai-gateway::pipelines::telos_gate` (the chat-completion
//! path) so the same policy bundle gates both the model call AND
//! the tool call it triggers.
//!
//! ## Why this is its own module (not inline in `federation.rs`)
//!
//! The dispatcher (`federation::call_federated_with_hooks`) is already
//! large. Putting policy inline would make it longer and couple it to
//! `telos-client`. The gate is a thin layer between the verified
//! identity and the upstream call site — the dispatcher composes them.

use std::path::PathBuf;
use telos_client::{
    TelosActionProposal, TelosAgentContext, TelosCapability, TelosEngine,
};
use thiserror::Error;

/// Gate configuration. Operator-supplied; mirrors
/// `ai-gateway::pipelines::telos_gate::TelosGateConfig`.
#[derive(Debug, Clone)]
pub struct ToolGateConfig {
    /// Path to the `margin` checkout containing `policies/cedar/margin.cedar`.
    /// When `None`, `TelosEngine::with_default_rulesets()` is used
    /// (Ptyktos default permit-by-default).
    pub margin_repo_root: Option<PathBuf>,
    /// ZEN spend-band `purpose` — matches the chat path's `purpose`
    /// so the same accounting row covers both the model call and
    /// the tool call.
    pub purpose: String,
    /// Tenant ID for the proposal.
    pub tenant_id: String,
    /// `true` → gate `tools/list` too. Default is `false`
    /// (catalog rendering is cheap; gating is for `tools/call`).
    pub gate_list: bool,
}

impl Default for ToolGateConfig {
    fn default() -> Self {
        Self {
            margin_repo_root: None,
            purpose: "conduit.mcp.tools_call".into(),
            tenant_id: "default".into(),
            gate_list: false,
        }
    }
}

/// The gate decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolGateDecision {
    /// Pass through to the upstream call.
    Allow,
    /// Server-side approval flow required. Host process decides
    /// whether to surface a UI; the dispatcher treats this as a
    /// pass-through once approved.
    ApprovalRequired,
    /// Denied. The reason is the operator-configured policy text.
    Deny(String),
}

/// Errors the gate can return. The dispatcher's caller treats all of
/// these as "policy failure" and returns the relevant JSON-RPC error.
#[derive(Debug, Error)]
pub enum ToolGateError {
    /// Other Telos engine failure (e.g. invalid policy bundle).
    #[error("telos gate: {0}")]
    Engine(String),
}

/// The gate. Cheap to clone (`Arc`-shared internally).
#[derive(Clone)]
pub struct ToolGate {
    engine: std::sync::Arc<TelosEngine>,
    config: std::sync::Arc<ToolGateConfig>,
}

impl ToolGate {
    /// Build a gate from a config. The Telos engine is built once
    /// from the operator-supplied margin checkout (or the bundled
    /// default rulesets).
    ///
    /// # Errors
    /// [`ToolGateError::Engine`] when the engine fails to initialise
    /// (typically: missing `margin.cedar` file, or malformed Cedar
    /// policy syntax).
    pub fn new(config: ToolGateConfig) -> Result<Self, ToolGateError> {
        let engine = match &config.margin_repo_root {
            Some(root) => TelosEngine::from_repo(root),
            None => TelosEngine::with_default_rulesets(),
        }
        .map_err(ToolGateError::Engine)?;
        Ok(Self {
            engine: std::sync::Arc::new(engine),
            config: std::sync::Arc::new(config),
        })
    }

    /// Evaluate the gate for a tool call.
    ///
    /// `tool_name` is the full MCP tool name (e.g.
    /// `ptyktos-webfold_create_incident` — server-prefixed per
    /// `conduit::federation::prefixed_name`).
    /// `tenant_id` is operator-supplied; the config's `tenant_id` is
    /// the fallback when the caller doesn't carry one.
    ///
    /// # Errors
    /// See [`ToolGateError`].
    pub async fn evaluate(
        &self,
        tool_name: &str,
        tenant_id: Option<&str>,
    ) -> Result<ToolGateDecision, ToolGateError> {
        let proposal = proposal_for(self.config.as_ref(), tool_name);
        let ctx = TelosAgentContext::no_budget(
            tenant_id.unwrap_or(&self.config.tenant_id),
        );
        let dec = self.engine.gate(&ctx, &proposal).await;
        if dec.allowed {
            // The actual telos Decision has only `allowed: bool` + reason;
            // the deny branch is the operator-policy reason. We treat
            // "allowed but not allow-routed" as ApprovalRequired so the
            // host process can surface a UI before the upstream call.
            if dec.reason.is_empty() || dec.reason == "ok" || dec.reason == "allow" {
                Ok(ToolGateDecision::Allow)
            } else {
                Ok(ToolGateDecision::ApprovalRequired)
            }
        } else {
            Ok(ToolGateDecision::Deny(dec.reason))
        }
    }
}

fn proposal_for(config: &ToolGateConfig, tool_name: &str) -> TelosActionProposal {
    // `ActionProposal::zero_cost` is the trivial-passing proposal for
    // callers with no real money/P&L concept — same shape as the chat
    // path's "tool call" purpose. The P&L gate still runs unconditionally.
    let mut p = TelosActionProposal::zero_cost(&config.purpose);
    p.capability = TelosCapability {
        name: format!("mcp.tool.{tool_name}"),
        side_effects: vec!["tool_call".to_string()],
        max_unit_cost: telos_client::TelosDec::ZERO,
    };
    p
}
