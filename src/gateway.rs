//! The aggregation gateway's decision core: one chat request in, one dispatch
//! out, one metered record behind it.
//!
//! This is deliberately **not** the HTTP layer. A `/v1/chat/completions` route
//! is thirty lines once these two functions exist, and every rule that could be
//! wrong is testable without a socket:
//!
//! * [`plan`] answers "may this principal call this model, on whose key, at
//!   which price, and by which billing mode" — using the *same* `scope::Rule`
//!   policy and the *same* `tool_registry` visibility that govern tool calls.
//!   A model is a catalog row with `capability = "chat"`, so there is one policy
//!   language and not two.
//! * [`settle`] turns the provider's own token counts into a [`UsageEvent`] and
//!   records it once, so a retry cannot double-bill.
//!
//! Three properties are load-bearing and tested:
//!
//! 1. **Deny is a typed refusal, never an empty answer.** `plan` returns
//!    [`GatewayError::Forbidden`] with the policy layer's own code
//!    (`tool_forbidden`, `tenant_mismatch`, `attribution_missing`).
//! 2. **The edition is data.** `BillingMode`/`KeySource` come from the request's
//!    resolved scope, so a self-hosted deployment serves the same route and
//!    bills nothing, and a tenant with their own key or endpoint is routed to it
//!    and charged no tokens.
//! 3. **No key ever appears in a dispatch** — only *which* key source serves the
//!    call; the credential store resolves it at call time, as it does for tools.

use crate::meter::{
    charge, event_id, BillingMode, KeySource, Ledger, MeterError, RateCard, Recorded, Tokens,
    UsageEvent,
};
use crate::scope::{authorize, BillingAttribution, Decision, RequestAttrs, Rule, Scope};
use crate::tool_registry::{HttpTool, PiiEgress};

/// One message in an OpenAI-shaped chat request.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Message {
    pub role: String,
    pub content: String,
}

/// The request as the gateway understands it. Unknown fields are ignored by the
/// deserializer, so a client may send its whole OpenAI payload.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChatRequest {
    pub model: String,
    #[serde(default)]
    pub messages: Vec<Message>,
}

/// A model for sale: the catalog row that policy sees, plus the price.
#[derive(Clone, Debug)]
pub struct ModelRow {
    pub tool: HttpTool,
    /// Served by our own inference stack (webtrainer / apeiron / modelfold
    /// behind `ai-gateway`) rather than by a rented provider. A local model is
    /// dispatched to the local upstream with `KeySource::Own`, so the rate card's
    /// provider cost for it is zero and the whole line is margin.
    pub local: bool,
}

impl ModelRow {
    /// A model served by our own inference stack.
    pub fn local(id: &str, capability: &str) -> Self {
        let mut row = Self::new(id, capability, 0, None);
        row.local = true;
        row.tool.provider = "local".into();
        row
    }

    /// A model is a catalog row with `capability = "chat"`, so the tenant
    /// visibility and RBAC/ABAC rules that govern tools govern models too.
    pub fn new(id: &str, capability: &str, price_micros: u64, tenant: Option<&str>) -> Self {
        Self {
            tool: HttpTool {
                id: id.to_string(),
                tenant_id: tenant.map(str::to_string),
                provider: "gateway".into(),
                name: id.into(),
                description: String::new(),
                category: "inference".into(),
                method: "POST".into(),
                url: "/v1/chat/completions".into(),
                query_parameters: vec![],
                path_parameters: vec![],
                input_schema: serde_json::json!({}),
                request_content_type: Some("application/json".into()),
                price_micros,
                credential: None,
                additional_credentials: vec![],
                capability: Some(capability.to_string()),
                pii_egress: PiiEgress::default(),
            },
            local: false,
        }
    }
}

/// What the router is allowed to do for one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dispatch {
    pub model: String,
    pub mode: BillingMode,
    pub keys: KeySource,
    /// The rule index that permitted it, for the audit line.
    pub rule: usize,
    /// Who to bill.
    pub attribution: BillingAttribution,
}

/// Why a request was not dispatched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GatewayError {
    /// The model is not in the catalog.
    UnknownModel { model: String },
    /// The policy refused. Carries the policy layer's stable code.
    Forbidden { code: &'static str },
    /// A mode/key pair that cannot both be true.
    Incoherent { mode: BillingMode, keys: KeySource },
    /// Pricing failed (unpriced model, negative amount, ...).
    Meter(MeterError),
}

impl GatewayError {
    /// Stable machine code for the wire.
    pub fn code(&self) -> &'static str {
        match self {
            GatewayError::UnknownModel { .. } => "model_not_found",
            GatewayError::Forbidden { code } => code,
            GatewayError::Incoherent { .. } => "billing_mode_incoherent",
            GatewayError::Meter(e) => e.code(),
        }
    }

    /// The OpenAI-shaped error envelope, so an OpenAI client surfaces the
    /// refusal instead of parsing a mystery 500.
    pub fn to_openai_error(&self) -> serde_json::Value {
        serde_json::json!({
            "error": {
                "type": "invalid_request_error",
                "code": self.code(),
                "message": match self {
                    GatewayError::UnknownModel { model } => format!("model `{model}` is not served"),
                    GatewayError::Forbidden { code } => format!("not permitted: {code}"),
                    GatewayError::Incoherent { .. } => "billing mode and key source disagree".to_string(),
                    GatewayError::Meter(e) => format!("cannot price this call: {}", e.code()),
                }
            }
        })
    }
}

impl From<MeterError> for GatewayError {
    fn from(e: MeterError) -> Self {
        GatewayError::Meter(e)
    }
}

/// How the caller asked to pay. Absent headers mean the hosted default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestTerms {
    pub mode: BillingMode,
    pub keys: KeySource,
}

impl Default for RequestTerms {
    fn default() -> Self {
        Self {
            mode: BillingMode::Resold,
            keys: KeySource::Platform,
        }
    }
}

impl RequestTerms {
    /// Read the terms from request headers. The deployment decides what a
    /// header may ask for (`allow_byok`, `allow_byo_inference`); a header that
    /// asks for something this deployment does not offer is refused rather
    /// than silently downgraded, because a silent downgrade would charge a
    /// tenant who brought their own key.
    pub fn from_headers(
        mode: Option<&str>,
        keys: Option<&str>,
        allow_byok: bool,
        allow_byo_inference: bool,
    ) -> Result<Self, GatewayError> {
        let mode = match mode {
            None => BillingMode::Resold,
            Some(m) => parse_mode(m).ok_or(GatewayError::Forbidden {
                code: "billing_mode_unknown",
            })?,
        };
        let keys = match keys {
            None => KeySource::Platform,
            Some(k) => parse_keys(k).ok_or(GatewayError::Forbidden {
                code: "key_source_unknown",
            })?,
        };
        match (mode, keys) {
            (BillingMode::Byok, _) if !allow_byok => {
                return Err(GatewayError::Forbidden { code: "byok_not_enabled" })
            }
            (BillingMode::ByoInference, _) if !allow_byo_inference => {
                return Err(GatewayError::Forbidden {
                    code: "byo_inference_not_enabled",
                })
            }
            _ => {}
        }
        Ok(Self { mode, keys })
    }
}

fn parse_mode(s: &str) -> Option<BillingMode> {
    match s {
        "resold" => Some(BillingMode::Resold),
        "byok" => Some(BillingMode::Byok),
        "byo_inference" => Some(BillingMode::ByoInference),
        "self_hosted" => Some(BillingMode::SelfHosted),
        _ => None,
    }
}

fn parse_keys(s: &str) -> Option<KeySource> {
    match s {
        "platform" => Some(KeySource::Platform),
        "tenant" => Some(KeySource::Tenant),
        "tenant_endpoint" => Some(KeySource::TenantEndpoint),
        "own" => Some(KeySource::Own),
        _ => None,
    }
}

/// Decide whether, and on what terms, this request may be served.
///
/// Order of operations: the catalog must know the model, the policy must allow
/// the call for this scope, and the price must be computable under the terms the
/// caller asked for. Any failure is typed; nothing falls through to a default.
pub fn plan(
    request: &ChatRequest,
    rows: &[ModelRow],
    policy: &[Rule],
    scope: &Scope,
    attrs: &RequestAttrs,
    terms: RequestTerms,
    card: &RateCard,
) -> Result<Dispatch, GatewayError> {
    let row = rows
        .iter()
        .find(|r| r.tool.id == request.model)
        .ok_or_else(|| GatewayError::UnknownModel {
            model: request.model.clone(),
        })?;

    let decision = authorize(policy, scope, attrs, &row.tool);
    let (attribution, rule) = match decision {
        Decision::Allow { attribution, rule } => (attribution, rule),
        Decision::Deny { reason } => {
            return Err(GatewayError::Forbidden { code: reason.code() })
        }
    };

    // The mode and the key source are the caller's terms, not the model's
    // property, so pricing is what validates the pair.
    // Validate the mode/key pair (and that the model has a rate row) by pricing
    // a zero-token call: the real charge is computed in `settle` from the
    // provider's own counts. Nothing here can invent a token count.
    // A local model is served by our own stack: webtrainer / apeiron / modelfold
    // behind `ai-gateway`. `Resold` on the platform default therefore becomes
    // `Resold` on `Own` -- the customer still pays the card, but there is no
    // provider invoice behind the line, so the whole amount is margin. An
    // explicit BYOK request for a local model stays a BYOK request; pricing
    // validates whatever the caller asked for.
    let terms = if row.local
        && terms.mode == BillingMode::Resold
        && terms.keys == KeySource::Platform
    {
        RequestTerms {
            mode: BillingMode::Resold,
            keys: KeySource::Own,
        }
    } else {
        terms
    };

    let _validated = match (terms.mode, terms.keys) {
        (BillingMode::Byok, KeySource::Tenant)
        | (BillingMode::ByoInference, KeySource::TenantEndpoint)
        | (BillingMode::Resold, KeySource::Platform)
        | (BillingMode::Resold, KeySource::Own)
        // A self-hosted deployment serves every request and bills none of them,
        // whatever key source its operator configured.
        | (BillingMode::SelfHosted, _) => {
            charge(card, &request.model, Tokens { input: 0, output: 0 }, terms.mode, terms.keys)?
        }
        (mode, keys) => return Err(GatewayError::Incoherent { mode, keys }),
    };

    Ok(Dispatch {
        model: request.model.clone(),
        mode: terms.mode,
        keys: terms.keys,
        rule,
        attribution,
    })
}

/// What the dispatch produced, once the provider has answered.
#[derive(Clone, Debug)]
pub struct Settled {
    pub event: UsageEvent,
    pub recorded: Recorded,
}

/// Turn the provider's token counts into a metered record, exactly once.
///
/// `recorded_unix_ms` and `request_id` are passed in rather than read from a
/// clock or a UUID so the caller's request identity is what makes the record
/// idempotent — two replicas serving the same request produce the same id.
pub fn settle(
    dispatch: &Dispatch,
    request_id: &str,
    tokens: Tokens,
    card: &RateCard,
    ledger: &mut dyn Ledger,
    recorded_unix_ms: i64,
) -> Result<Settled, GatewayError> {
    let event = UsageEvent::from_attribution(
        &dispatch.attribution,
        request_id,
        &dispatch.model,
        tokens,
        dispatch.mode,
        dispatch.keys,
        card,
        recorded_unix_ms,
    )?;
    let recorded = ledger.record(event.clone())?;
    Ok(Settled { event, recorded })
}

/// The id a record will carry, for a caller that wants to name it in a response
/// header before settling.
pub fn usage_id(tenant: &str, request_id: &str) -> String {
    event_id(tenant, request_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meter::{InMemoryLedger, Rate, RateCard};

    fn card() -> RateCard {
        RateCard::default().with(
            "m",
            Rate {
                input_micros_per_mtok: 1_000_000,
                output_micros_per_mtok: 2_000_000,
                provider_input_micros_per_mtok: 700_000,
                provider_output_micros_per_mtok: 1_400_000,
            },
        )
    }

    fn rows() -> Vec<ModelRow> {
        vec![
            ModelRow::new("m", "chat", 0, None),
            ModelRow::new("tenant-model", "chat", 0, Some("other")),
        ]
    }

    fn policy() -> Vec<Rule> {
        vec![Rule::allow().for_capability("chat").for_role("chat:invoke").up_to_price(9_000_000)]
    }

    fn scope() -> Scope {
        Scope::tenant("acme")
            .with_user("alice")
            .with_agent("intent-1")
            .with_roles(&["chat:invoke"])
    }

    fn req(model: &str) -> ChatRequest {
        ChatRequest {
            model: model.into(),
            messages: vec![Message {
                role: "user".into(),
                content: "hi".into(),
            }],
        }
    }

    fn dispatch_ok(mode: BillingMode, keys: KeySource) -> Result<Dispatch, GatewayError> {
        plan(
            &req("m"),
            &rows(),
            &policy(),
            &scope(),
            &RequestAttrs::default(),
            RequestTerms { mode, keys },
            &card(),
        )
    }

    #[test]
    fn allowed_request_dispatches_with_attribution_and_rule() {
        let d = dispatch_ok(BillingMode::Resold, KeySource::Platform).unwrap();
        assert_eq!(d.model, "m");
        assert_eq!(d.mode, BillingMode::Resold);
        assert_eq!(d.attribution.tenant, "acme");
        assert_eq!(d.attribution.user.as_deref(), Some("alice"));
        assert_eq!(d.attribution.agent.as_deref(), Some("intent-1"));
        assert_eq!(d.rule, 0);
    }

    #[test]
    fn unknown_model_is_404_shaped_not_a_policy_denial() {
        let e = plan(
            &req("nope"),
            &rows(),
            &policy(),
            &scope(),
            &RequestAttrs::default(),
            RequestTerms::default(),
            &card(),
        )
        .unwrap_err();
        assert_eq!(e.code(), "model_not_found");
        assert_eq!(e.to_openai_error()["error"]["type"], "invalid_request_error");
        assert_eq!(e.to_openai_error()["error"]["code"], "model_not_found");
    }

    #[test]
    fn policy_denial_is_a_typed_forbidden_with_the_policy_code() {
        let no_role = Scope::tenant("acme");
        let e = plan(
            &req("m"),
            &rows(),
            &policy(),
            &no_role,
            &RequestAttrs::default(),
            RequestTerms::default(),
            &card(),
        )
        .unwrap_err();
        assert_eq!(e.code(), "tool_forbidden");
        // And a tenant-private model is a mismatch, not a 404.
        let e = plan(
            &req("tenant-model"),
            &rows(),
            &policy(),
            &scope(),
            &RequestAttrs::default(),
            RequestTerms::default(),
            &card(),
        )
        .unwrap_err();
        assert_eq!(e.code(), "tenant_mismatch");
    }

    #[test]
    fn byok_is_routed_and_not_charged_for_tokens() {
        let d = dispatch_ok(BillingMode::Byok, KeySource::Tenant).unwrap();
        assert_eq!(d.keys, KeySource::Tenant, "the tenant's key serves the call");
        let mut ledger = InMemoryLedger::default();
        let s = settle(
            &d,
            "req-1",
            Tokens { input: 1_000_000, output: 1_000_000 },
            &card(),
            &mut ledger,
            0,
        )
        .unwrap();
        assert_eq!(s.event.charge.customer_micros, 0);
        assert_eq!(s.event.charge.provider_micros, 2_100_000, "cost still attributed");
        assert_eq!(s.recorded, Recorded::New);
    }

    #[test]
    fn self_hosted_serves_the_same_route_and_bills_nothing() {
        let d = dispatch_ok(BillingMode::SelfHosted, KeySource::Platform).unwrap();
        let mut ledger = InMemoryLedger::default();
        let s = settle(
            &d,
            "req-2",
            Tokens { input: 10, output: 10 },
            &card(),
            &mut ledger,
            0,
        )
        .unwrap();
        assert_eq!(s.event.charge.customer_micros, 0);
        assert_eq!(s.event.charge.margin_micros, 0);
        assert!(!s.event.mode.is_recorded_externally());
    }

    #[test]
    fn resold_charges_the_card_and_settles_once() {
        let d = dispatch_ok(BillingMode::Resold, KeySource::Platform).unwrap();
        let mut ledger = InMemoryLedger::default();
        let tokens = Tokens { input: 1_000_000, output: 1_000_000 };
        let first = settle(&d, "req-3", tokens, &card(), &mut ledger, 10).unwrap();
        assert_eq!(first.event.charge.customer_micros, 3_000_000);
        assert_eq!(first.event.charge.margin_micros, 900_000);
        let retry = settle(&d, "req-3", tokens, &card(), &mut ledger, 11).unwrap();
        assert_eq!(retry.recorded, Recorded::Duplicate);
        assert_eq!(retry.event.id, first.event.id, "the id is the request identity");
        assert_eq!(ledger.len(), 1);
    }

    #[test]
    fn incoherent_terms_are_refused_before_any_upstream_call() {
        assert_eq!(
            dispatch_ok(BillingMode::Resold, KeySource::Tenant).unwrap_err().code(),
            "billing_mode_incoherent"
        );
        assert_eq!(
            dispatch_ok(BillingMode::Byok, KeySource::Platform).unwrap_err().code(),
            "billing_mode_incoherent"
        );
    }

    #[test]
    fn headers_cannot_ask_for_an_edition_that_is_not_enabled() {
        // Hosted deployment with BYOK switched off.
        let e = RequestTerms::from_headers(Some("byok"), Some("tenant"), false, false).unwrap_err();
        assert_eq!(e.code(), "byok_not_enabled");
        // Self-hosted operator: BYOK is on, everything is allowed.
        let t = RequestTerms::from_headers(Some("byok"), Some("tenant"), true, true).unwrap();
        assert_eq!(t.mode, BillingMode::Byok);
        // Unknown values are refused, never defaulted to the billable mode.
        assert_eq!(
            RequestTerms::from_headers(Some("free-tokens"), None, true, true)
                .unwrap_err()
                .code(),
            "billing_mode_unknown"
        );
        assert_eq!(
            RequestTerms::from_headers(None, Some("my-key"), true, true)
                .unwrap_err()
                .code(),
            "key_source_unknown"
        );
        // No headers at all is the hosted default.
        let d = RequestTerms::from_headers(None, None, false, false).unwrap();
        assert_eq!(d.mode, BillingMode::Resold);
        assert_eq!(d.keys, KeySource::Platform);
    }

    #[test]
    fn a_dispatch_never_carries_a_secret() {
        let d = dispatch_ok(BillingMode::Byok, KeySource::Tenant).unwrap();
        // Dispatch is not Serialize on purpose: it names *which* key source
        // serves the call, and a serialization step is how a key would leak.
        assert_eq!(d.keys, KeySource::Tenant);
        let text = format!("{d:?}");
        for forbidden in ["sk-", "bearer", "api_key=", "secret"] {
            assert!(
                !text.to_lowercase().contains(forbidden),
                "{forbidden} appeared in a dispatch"
            );
        }
    }

    #[test]
    fn usage_id_is_the_same_for_two_replicas() {
        let a = usage_id("acme", "req-9");
        let b = usage_id("acme", "req-9");
        assert_eq!(a, b);
        assert_ne!(a, usage_id("other", "req-9"));
    }

    #[test]
    fn price_ceiling_in_policy_bounds_what_may_be_dispatched() {
        // The ceiling is on the catalog row's advertised price, so the row has
        // to advertise one for the rule to have anything to bound.
        let priced = vec![ModelRow::new("m", "chat", 5_000_000, None)];
        let tight = vec![Rule::allow().for_capability("chat").for_role("chat:invoke").up_to_price(100)];
        let e = plan(
            &req("m"),
            &priced,
            &tight,
            &scope(),
            &RequestAttrs::default(),
            RequestTerms::default(),
            &card(),
        )
        .unwrap_err();
        assert_eq!(e.code(), "tool_forbidden", "no allow matched under the ceiling");
    }
}
