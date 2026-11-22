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
//! `telos-policy`. The gate is a thin layer between the verified
//! identity and the upstream call site — the dispatcher composes them.
//!
//! ## Upstream API this is written against
//!
//! `telos_policy::PolicyEngine` (Ptyktos/telos@e2aed4b): `authorize` is
//! `async` and returns a [`telos_policy::Decision`] of
//! `{allowed, layer, reason, policy_versions}`. This module depends on
//! `telos-policy` directly rather than the `telos-client` facade: the facade
//! only adds receipt persistence through `memoryfold`, which this gate never
//! uses, and `telos-client` pulls `memoryfold` from gitlab.tas.twn.network.
//!
//! That `Decision` has exactly two outcomes — allowed or denied. There is no
//! "allowed, but needs approval" signal in it, so [`ToolGateDecision::
//! ApprovalRequired`] is never produced by the engine at this rev (see
//! [`map_decision`]).

use crate::tool_annotations::{
    classify, short_circuits, side_effect_tags, GateClass, ToolAnnotations,
};
use std::path::PathBuf;
use telos_policy::{
    ActionProposal, AgentContext, Capability, Dec, Decision, PolicyEngine, DEFAULT_PERMIT_CEDAR,
    UNLIMITED_JDM,
};
use thiserror::Error;

/// Gate configuration. Operator-supplied; mirrors
/// `ai-gateway::pipelines::telos_gate::TelosGateConfig`.
#[derive(Debug, Clone)]
pub struct ToolGateConfig {
    /// Path to the `margin` checkout containing `policies/cedar/margin.cedar`.
    /// When `None`, the bundled permit-by-default Cedar + unlimited ZEN
    /// rulesets are used (Ptyktos default).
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
    /// [`ToolGate::evaluate_tool`]: a tool whose server declares
    /// `readOnlyHint: true` (and not `destructiveHint: true`) is allowed without
    /// asking the engine. Default `true`, which is what peregrine's approval tiers
    /// do. Set `false` to send every call to the engine, e.g. for an upstream you
    /// do not trust to describe itself honestly.
    pub trust_read_only_hint: bool,
}

impl Default for ToolGateConfig {
    fn default() -> Self {
        Self {
            margin_repo_root: None,
            purpose: "conduit.mcp.tools_call".into(),
            tenant_id: "default".into(),
            gate_list: false,
            trust_read_only_hint: true,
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
    ///
    /// Reserved: `telos_policy::Decision` at the pinned rev carries no
    /// approval outcome, so [`ToolGate::evaluate`] never returns this today.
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

/// Maps an engine decision to the gate's. Swappable (via
/// [`ToolGate::evaluate_with`]) so tests can run a mutant of it.
pub(crate) type MapFn = fn(&Decision) -> ToolGateDecision;

/// The real mapping: `allowed` → [`ToolGateDecision::Allow`]; otherwise
/// [`ToolGateDecision::Deny`] carrying the engine's reason.
///
/// The previous mapping treated any `allowed` decision whose reason was not
/// literally `""`/`"ok"`/`"allow"` as `ApprovalRequired`. The engine's allow
/// reason is always `"all layers permit"`, so every allowed tool call came out
/// as `ApprovalRequired`.
pub(crate) fn map_decision(dec: &Decision) -> ToolGateDecision {
    if dec.allowed {
        ToolGateDecision::Allow
    } else {
        ToolGateDecision::Deny(dec.reason.clone())
    }
}

/// The gate. Cheap to clone (`Arc`-shared internally).
#[derive(Clone)]
pub struct ToolGate {
    engine: std::sync::Arc<PolicyEngine>,
    config: std::sync::Arc<ToolGateConfig>,
}

impl ToolGate {
    /// Build a gate from a config. The policy engine is built once
    /// from the operator-supplied margin checkout (or the bundled
    /// default rulesets).
    ///
    /// # Errors
    /// [`ToolGateError::Engine`] when the engine fails to initialise
    /// (typically: missing `margin.cedar` file, or malformed Cedar
    /// policy syntax).
    pub fn new(config: ToolGateConfig) -> Result<Self, ToolGateError> {
        let engine = match &config.margin_repo_root {
            Some(root) => PolicyEngine::from_repo(root),
            None => PolicyEngine::from_sources(DEFAULT_PERMIT_CEDAR, UNLIMITED_JDM),
        }
        .map_err(ToolGateError::Engine)?;
        Ok(Self::with_engine(engine, config))
    }

    /// Build a gate from caller-supplied Cedar + ZEN sources (the operational
    /// knob `telos_client::TelosEngine::from_sources` offered).
    ///
    /// # Errors
    /// [`ToolGateError::Engine`] when either source fails to parse.
    pub fn from_sources(
        config: ToolGateConfig,
        cedar_src: &str,
        zen_src: &str,
    ) -> Result<Self, ToolGateError> {
        let engine =
            PolicyEngine::from_sources(cedar_src, zen_src).map_err(ToolGateError::Engine)?;
        Ok(Self::with_engine(engine, config))
    }

    fn with_engine(engine: PolicyEngine, config: ToolGateConfig) -> Self {
        Self {
            engine: std::sync::Arc::new(engine),
            config: std::sync::Arc::new(config),
        }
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
        self.evaluate_with(tool_name, tenant_id, map_decision).await
    }

    pub(crate) async fn evaluate_with(
        &self,
        tool_name: &str,
        tenant_id: Option<&str>,
        map: MapFn,
    ) -> Result<ToolGateDecision, ToolGateError> {
        let proposal = proposal_for(self.config.as_ref(), tool_name);
        let ctx = AgentContext::no_budget(tenant_id.unwrap_or(&self.config.tenant_id));
        let dec = self.engine.authorize(&ctx, &proposal).await;
        Ok(map(&dec))
    }

    /// Annotation-aware gate for a federated MCP tool call.
    ///
    /// The tool is classified from the annotations its server advertised in
    /// `tools/list` (see [`crate::tool_annotations`], the same table as peregrine's
    /// approval tiers):
    ///
    /// * read-only (and [`ToolGateConfig::trust_read_only_hint`]): `Allow`
    ///   immediately, the engine is not consulted;
    /// * write, destructive, undeclared, malformed or contradictory: always sent to the
    ///   engine, with the class carried in `Capability::side_effects`
    ///   (`tool_call`, `write`, `external_state`, `irreversible`) so policy can key on it.
    ///
    /// [`ToolGate::evaluate`] (no annotations) is unchanged and always asks the engine.
    ///
    /// # Errors
    /// See [`ToolGateError`].
    pub async fn evaluate_tool(
        &self,
        tool_name: &str,
        annotations: Option<&ToolAnnotations>,
        tenant_id: Option<&str>,
    ) -> Result<ToolGateDecision, ToolGateError> {
        let class = classify(annotations);
        if short_circuits(class, self.config.trust_read_only_hint) {
            return Ok(ToolGateDecision::Allow);
        }
        let proposal = proposal_for_tool(self.config.as_ref(), tool_name, class, annotations);
        let ctx = AgentContext::no_budget(tenant_id.unwrap_or(&self.config.tenant_id));
        let dec = self.engine.authorize(&ctx, &proposal).await;
        Ok(map_decision(&dec))
    }

    /// The engine's raw decision for an arbitrary capability (not an MCP
    /// tool): `capability` is the Cedar `resource.name`, `side_effects` its
    /// `resource.side_effects` set, `purpose` the ZEN purpose. Used by
    /// [`crate::gated_queue`], whose decision events record the engine's
    /// reason on allow as well as on deny. Same two outcomes as
    /// [`map_decision`]: `allowed` or not — no approval outcome exists.
    pub async fn decide(
        &self,
        tenant_id: &str,
        purpose: &str,
        capability: &str,
        side_effects: Vec<String>,
    ) -> Decision {
        let mut p = ActionProposal::zero_cost(purpose);
        p.capability = Capability {
            name: capability.to_owned(),
            side_effects,
            max_unit_cost: Dec::ZERO,
        };
        self.engine
            .authorize(&AgentContext::no_budget(tenant_id), &p)
            .await
    }
}

fn proposal_for(config: &ToolGateConfig, tool_name: &str) -> ActionProposal {
    // `ActionProposal::zero_cost` is the trivial-passing proposal for
    // callers with no real money/P&L concept — same shape as the chat
    // path's "tool call" purpose. The P&L gate still runs unconditionally.
    let mut p = ActionProposal::zero_cost(&config.purpose);
    p.capability = Capability {
        name: format!("mcp.tool.{tool_name}"),
        side_effects: vec!["tool_call".to_string()],
        max_unit_cost: Dec::ZERO,
    };
    p
}

fn proposal_for_tool(
    config: &ToolGateConfig,
    tool_name: &str,
    class: GateClass,
    annotations: Option<&ToolAnnotations>,
) -> ActionProposal {
    let mut p = proposal_for(config, tool_name);
    p.capability.side_effects = side_effect_tags(class, annotations);
    p
}

#[cfg(test)]
mod tests {
    use super::*;

    // SYNTHETIC policy: a tiny Cedar bundle written for these tests, not an
    // operator policy. It permits every tool and forbids exactly one.
    const SYNTHETIC_CEDAR: &str = r#"
        permit(principal, action, resource);
        forbid(principal, action, resource) when { resource.name == "mcp.tool.rm_rf" };
    "#;
    // SYNTHETIC: a bundle with no `permit` at all — Cedar is default-deny.
    const SYNTHETIC_CEDAR_NO_PERMIT: &str =
        r#"forbid(principal, action, resource) when { resource.name == "mcp.tool.rm_rf" };"#;

    const ALLOWED_TOOLS: [&str; 3] = ["read_file", "ptyktos-webfold_create_incident", "echo"];
    const DENIED_TOOLS: [&str; 1] = ["rm_rf"];

    fn gate() -> ToolGate {
        ToolGate::from_sources(ToolGateConfig::default(), SYNTHETIC_CEDAR, UNLIMITED_JDM)
            .expect("synthetic bundle must parse")
    }

    /// Property checker for the gate-decision mapping, run against the REAL
    /// `PolicyEngine` over [`SYNTHETIC_CEDAR`]. `map` is the function under
    /// test: the real [`map_decision`] must pass, mutants of it must not.
    ///
    /// - G1: every tool the policy permits maps to `Allow` (not
    ///   `ApprovalRequired`, not `Deny`).
    /// - G2: every tool the policy forbids maps to `Deny` carrying the
    ///   engine's non-empty reason.
    async fn check_gate(map: MapFn) -> Result<(), String> {
        let gate = gate();
        for tool in ALLOWED_TOOLS {
            let got = gate
                .evaluate_with(tool, None, map)
                .await
                .map_err(|e| e.to_string())?;
            if got != ToolGateDecision::Allow {
                return Err(format!("G1 violated: permitted tool {tool:?} -> {got:?}"));
            }
        }
        for tool in DENIED_TOOLS {
            let got = gate
                .evaluate_with(tool, None, map)
                .await
                .map_err(|e| e.to_string())?;
            match got {
                ToolGateDecision::Deny(reason) if !reason.is_empty() => {}
                other => {
                    return Err(format!(
                        "G2 violated: forbidden tool {tool:?} -> {other:?} (want Deny with reason)"
                    ))
                }
            }
        }
        Ok(())
    }

    // M1 — the pre-fix mapping: an allowed decision whose reason is not
    // literally ""/"ok"/"allow" becomes ApprovalRequired.
    fn mutant_m1_reason_heuristic(dec: &Decision) -> ToolGateDecision {
        if dec.allowed {
            if dec.reason.is_empty() || dec.reason == "ok" || dec.reason == "allow" {
                ToolGateDecision::Allow
            } else {
                ToolGateDecision::ApprovalRequired
            }
        } else {
            ToolGateDecision::Deny(dec.reason.clone())
        }
    }

    // M2 — ignores `allowed`: everything passes (fail-open).
    fn mutant_m2_fail_open(_dec: &Decision) -> ToolGateDecision {
        ToolGateDecision::Allow
    }

    // M3 — keeps Deny but drops the engine's reason.
    fn mutant_m3_drops_reason(dec: &Decision) -> ToolGateDecision {
        match map_decision(dec) {
            ToolGateDecision::Deny(_) => ToolGateDecision::Deny(String::new()),
            other => other,
        }
    }

    #[tokio::test]
    async fn real_mapping_passes_both_properties() {
        assert_eq!(check_gate(map_decision).await, Ok(()));
    }

    #[tokio::test]
    async fn m1_reason_heuristic_is_caught() {
        let err = check_gate(mutant_m1_reason_heuristic).await.unwrap_err();
        assert!(err.contains("G1 violated"), "{err}");
    }

    #[tokio::test]
    async fn m2_fail_open_is_caught() {
        let err = check_gate(mutant_m2_fail_open).await.unwrap_err();
        assert!(err.contains("G2 violated"), "{err}");
    }

    #[tokio::test]
    async fn m3_dropped_reason_is_caught() {
        let err = check_gate(mutant_m3_drops_reason).await.unwrap_err();
        assert!(err.contains("G2 violated"), "{err}");
    }

    #[tokio::test]
    async fn allow_deny_via_the_public_entry_point() {
        let gate = gate();
        assert_eq!(
            gate.evaluate("read_file", None).await.unwrap(),
            ToolGateDecision::Allow
        );
        match gate.evaluate("rm_rf", Some("tenant-b")).await.unwrap() {
            ToolGateDecision::Deny(reason) => assert_eq!(reason, "cedar policy denies"),
            other => panic!("want Deny, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn no_permit_policy_is_default_deny() {
        let gate = ToolGate::from_sources(
            ToolGateConfig::default(),
            SYNTHETIC_CEDAR_NO_PERMIT,
            UNLIMITED_JDM,
        )
        .unwrap();
        assert!(matches!(
            gate.evaluate("read_file", None).await.unwrap(),
            ToolGateDecision::Deny(_)
        ));
    }

    #[tokio::test]
    async fn default_bundle_allows_a_tool_call() {
        let gate = ToolGate::new(ToolGateConfig::default()).unwrap();
        assert_eq!(
            gate.evaluate("read_file", None).await.unwrap(),
            ToolGateDecision::Allow
        );
    }

    #[test]
    fn malformed_cedar_is_an_engine_error_not_a_degraded_allow() {
        let err = ToolGate::from_sources(ToolGateConfig::default(), "permit(", UNLIMITED_JDM)
            .err()
            .expect("malformed cedar must fail construction");
        assert!(matches!(err, ToolGateError::Engine(_)));
    }

    /// `ApprovalRequired` cannot be exercised through the real engine: the
    /// pinned `telos_policy::Decision` has only allowed/denied. This pins that
    /// fact — across every real decision the tests can produce, the gate never
    /// returns `ApprovalRequired`. If a future telos rev adds an approval
    /// outcome, this is the test that should change with the mapping.
    #[tokio::test]
    async fn approval_required_is_not_reachable_from_the_pinned_engine() {
        let gate = gate();
        for tool in ALLOWED_TOOLS.into_iter().chain(DENIED_TOOLS) {
            assert_ne!(
                gate.evaluate(tool, None).await.unwrap(),
                ToolGateDecision::ApprovalRequired,
                "{tool}"
            );
        }
    }

    // ---- annotation-aware gating (`evaluate_tool`) ------------------------------
    //
    // SYNTHETIC bundles. Default-deny Cedar (no `permit`) makes "was the engine
    // asked?" observable: a short-circuited read tool is allowed, anything that
    // reaches the engine is denied.
    const SYNTHETIC_CEDAR_FORBID_IRREVERSIBLE: &str = r#"
        permit(principal, action, resource);
        forbid(principal, action, resource) when { resource.side_effects.contains("irreversible") };
    "#;

    fn ann(read_only: Option<bool>, destructive: Option<bool>) -> ToolAnnotations {
        ToolAnnotations {
            read_only_hint: read_only,
            destructive_hint: destructive,
            idempotent_hint: None,
            open_world_hint: Some(true),
        }
    }

    fn deny_all_gate(trust_read_only_hint: bool) -> ToolGate {
        ToolGate::from_sources(
            ToolGateConfig {
                trust_read_only_hint,
                ..ToolGateConfig::default()
            },
            SYNTHETIC_CEDAR_NO_PERMIT,
            UNLIMITED_JDM,
        )
        .expect("synthetic bundle must parse")
    }

    #[tokio::test]
    async fn a_read_only_tool_short_circuits_allow_without_the_engine() {
        let gate = deny_all_gate(true);
        let a = ann(Some(true), Some(false));
        assert_eq!(
            gate.evaluate_tool("sre_prometheus_query", Some(&a), None)
                .await
                .unwrap(),
            ToolGateDecision::Allow,
            "the default-deny engine was not consulted"
        );
    }

    #[tokio::test]
    async fn write_destructive_and_undeclared_tools_always_go_to_the_engine() {
        let gate = deny_all_gate(true);
        let cases = [
            ("sre_argocd_sync", Some(ann(Some(false), Some(true)))),
            (
                "sre_alertmanager_create_silence",
                Some(ann(Some(false), Some(false))),
            ),
            ("sre_contradictory", Some(ann(Some(true), Some(true)))),
            ("sre_undeclared", None),
            ("sre_open_world_only", Some(ann(None, None))),
        ];
        for (tool, a) in cases {
            let got = gate.evaluate_tool(tool, a.as_ref(), None).await.unwrap();
            assert!(matches!(got, ToolGateDecision::Deny(_)), "{tool}: {got:?}");
        }
    }

    #[tokio::test]
    async fn distrusting_read_only_hints_sends_reads_to_the_engine_too() {
        let gate = deny_all_gate(false);
        let a = ann(Some(true), None);
        assert!(matches!(
            gate.evaluate_tool("sre_prometheus_query", Some(&a), None)
                .await
                .unwrap(),
            ToolGateDecision::Deny(_)
        ));
    }

    #[tokio::test]
    async fn policy_can_key_on_the_irreversible_tag_of_a_destructive_tool() {
        let gate = ToolGate::from_sources(
            ToolGateConfig::default(),
            SYNTHETIC_CEDAR_FORBID_IRREVERSIBLE,
            UNLIMITED_JDM,
        )
        .expect("synthetic bundle must parse");
        let destructive = ann(Some(false), Some(true));
        let write = ann(Some(false), Some(false));
        assert!(matches!(
            gate.evaluate_tool("sre_argocd_rollback", Some(&destructive), None)
                .await
                .unwrap(),
            ToolGateDecision::Deny(_)
        ));
        assert_eq!(
            gate.evaluate_tool("sre_alertmanager_create_silence", Some(&write), None)
                .await
                .unwrap(),
            ToolGateDecision::Allow
        );
    }

    #[tokio::test]
    async fn the_unannotated_entry_point_is_unchanged() {
        // `evaluate` still asks the engine for every tool, annotations or not.
        let gate = deny_all_gate(true);
        assert!(matches!(
            gate.evaluate("sre_prometheus_query", None).await.unwrap(),
            ToolGateDecision::Deny(_)
        ));
    }
}
