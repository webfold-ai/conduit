//! `conduit::telos_gate` — Cedar + GoRules ZEN policy gate on
//! `conduit::tools/call` (and optionally `tools/list`).
//!
//! Per the Ptyktos agent-observability plan (Phase 5.2,
//! `~/projects/ptyktos/drafts/agent-observability-stack/README.md`).
//! Mirrors `ai-gateway::pipelines::telos_gate` (the chat-completion
//! path) so the same policy bundle gates both the model call AND
//! the tool call it triggers.
//!
//! ## Why this is its own module (not inline in `federation.rs`)
//!
//! The dispatcher (`federation::call_federated_with_hooks`) is
//! already large. Putting policy inline would make it longer and
//! couple it to `telos-client`. The gate is a thin layer between
//! the verified [`CallerIdentity`] and the upstream call site —
//! the dispatcher composes them.
//!
//! ## What this gate does
//!
//! 1. Build a `TelosActionProposal` from the verified identity:
//!    `capability.name = mcp.tool.<name>`, `purpose = <config>`,
//!    `estimated_cost_worst_case = <per-tool-configured ceiling>`.
//! 2. Evaluate via `TelosEngine::gate` — same Cedar + GoRules ZEN
//!    as the chat-completion path. Margin's ruleset when the
//!    `margin_repo_root` is configured.
//! 3. On `allow`: pass through. On `deny`: return
//!    [`ToolGateDecision::Deny`] with the policy's reason string.
//!    On `approval_required`: return
//!    [`ToolGateDecision::ApprovalRequired`] (host-process decides
//!    whether to surface a UI).
//!
//! ## What this gate does NOT do
//!
//! - Telemetry. The audit-row emission is the dispatcher's job
//!   (via `conduit::federation::call_federated_with_hooks`).
//! - Authentication. The dispatcher's hook fires after identity
//!   verification; this gate operates on the verified record.
//! - Rate limiting / per-tenant quota. That's `conduit::quota` (or
//!   the upstream `ai-gateway::pipelines::per_tenant_quota` if the
//!   chat path is the source of truth).

use std::path::PathBuf;
use telos_client::{
    TelosActionProposal, TelosAgentContext, TelosCapability, TelosDec, TelosEngine,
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
    /// Per-tool ceiling in USD. Defaults to `"1.00"` (high enough
    /// for read tools; destructive tools override).
    pub max_cost_usd_per_request: String,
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
            max_cost_usd_per_request: "1.00".into(),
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
/// these as "policy failure" and returns the relevant JSON-RPC
/// error.
#[derive(Debug, Error)]
pub enum ToolGateError {
    /// The operator's `max_cost_usd_per_request` is malformed.
    #[error("invalid max_cost_usd_per_request `{0}`: {1:?}")]
    InvalidCost(String, telos_client::CoreError),
    /// The Telos engine returned `unavailable` (e.g. SpiceDB is down).
    /// Surfaced to the caller as a `503 Service Unavailable` JSON-RPC
    /// error.
    #[error("telos unavailable: {0}")]
    Unavailable(String),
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
        };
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
    /// `caller` is the verified identity (`CallerIdentity::subject()`).
    /// `tenant_id` is operator-supplied; the config's `tenant_id` is
    /// the fallback when the caller doesn't carry one.
    ///
    /// # Errors
    /// See [`ToolGateError`].
    pub fn evaluate(
        &self,
        tool_name: &str,
        caller: &str,
        tenant_id: Option<&str>,
    ) -> Result<ToolGateDecision, ToolGateError> {
        let proposal = proposal_for(self.config.as_ref(), tool_name)?;
        let ctx = TelosAgentContext {
            caller: caller.to_string(),
            tenant_id: tenant_id
                .unwrap_or(&self.config.tenant_id)
                .to_string(),
        };
        match self.engine.gate(&proposal, &ctx) {
            Ok(true) => Ok(ToolGateDecision::Allow),
            Ok(false) => Ok(ToolGateDecision::ApprovalRequired),
            Err(telos_client::TelosError::Unavailable(m)) => {
                Err(ToolGateError::Unavailable(m))
            }
            Err(e) => Err(ToolGateError::Engine(e.to_string())),
        }
    }
}

fn proposal_for(
    config: &ToolGateConfig,
    tool_name: &str,
) -> Result<TelosActionProposal, ToolGateError> {
    let ceiling = TelosDec::from_strict(&config.max_cost_usd_per_request)
        .map_err(|e| ToolGateError::InvalidCost(config.max_cost_usd_per_request.clone(), e))?;
    Ok(TelosActionProposal {
        capability: TelosCapability {
            name: format!("mcp.tool.{tool_name}"),
            side_effects: vec!["tool_call".to_string()],
            max_unit_cost: ceiling.clone(),
        },
        purpose: config.purpose.clone(),
        estimated_cost_worst_case: ceiling,
        lower_bound_profit: TelosDec::from("0"),
        maximum_loss: TelosDec::from("0"),
        protected_reserve: TelosDec::from("0"),
        worst_case_cash_after: TelosDec::from("0"),
        attribution_method: "conduit.tools_call".to_string(),
        has_stop_conditions: true,
        has_rollback: true,
        counterparty_screened: false,
        evidence_ids: vec!["conduit".to_string()],
    })
}

/// Map a [`ToolGateDecision`] to a JSON-RPC 2.0 error body. The
/// dispatcher uses this to construct the wire response.
#[must_use]
pub fn decision_to_jsonrpc(decision: &ToolGateDecision, request_id: &serde_json::Value) -> serde_json::Value {
    match decision {
        ToolGateDecision::Allow => serde_json::Value::Null, // not an error
        ToolGateDecision::ApprovalRequired => serde_json::json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {
                "code": -32001,
                "message": "approval_required",
                "data": { "kind": "approval_required" }
            }
        }),
        ToolGateDecision::Deny(reason) => serde_json::json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {
                "code": -32002,
                "message": "policy_denied",
                "data": { "reason": reason }
            }
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decision_allow_is_null() {
        let d = ToolGateDecision::Allow;
        let v = decision_to_jsonrpc(&d, &serde_json::json!(1));
        assert!(v.is_null());
    }

    #[test]
    fn decision_deny_serialises_reason() {
        let d = ToolGateDecision::Deny("no destructive tools".into());
        let v = decision_to_jsonrpc(&d, &serde_json::json!(1));
        let err = v.get("error").expect("error field");
        assert_eq!(err.get("code").unwrap(), -32002);
        assert_eq!(
            err.get("data").unwrap().get("reason").unwrap(),
            "no destructive tools"
        );
    }

    #[test]
    fn decision_approval_required_serialises() {
        let d = ToolGateDecision::ApprovalRequired;
        let v = decision_to_jsonrpc(&d, &serde_json::json!(1));
        let err = v.get("error").expect("error field");
        assert_eq!(err.get("code").unwrap(), -32001);
    }

    #[test]
    fn default_config_is_sane() {
        let c = ToolGateConfig::default();
        assert_eq!(c.purpose, "conduit.mcp.tools_call");
        assert_eq!(c.max_cost_usd_per_request, "1.00");
        assert!(!c.gate_list);
    }

    #[test]
    fn proposal_for_uses_tool_name_in_capability() {
        let c = ToolGateConfig::default();
        let p = proposal_for(&c, "ptyktos-webfold_create_incident").expect("proposal");
        assert_eq!(p.capability.name, "mcp.tool.ptyktos-webfold_create_incident");
        assert!(p.capability.side_effects.contains(&"tool_call".to_string()));
    }
}
