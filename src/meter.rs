//! Token metering for an aggregated inference gateway.
//!
//! The commercial shape is nicht bring-your-own-key-only: **we host inference,
//! aggregate the providers behind one endpoint, and take a margin per token**.
//! That makes three things load-bearing and they all live here:
//!
//! 1. A **rate card** — what a model costs us and what we charge, per million
//!    tokens, integer micro-dollars. Margin is a column, not an afterthought,
//!    so a price change is a data change.
//! 2. A **usage event** — one immutable row per call, keyed to the same
//!    tenant/user/agent chain the policy layer already decided on, carrying
//!    both the provider cost and the customer price.
//! 3. An **idempotent** record. The id is derived from the request identity so a
//!    retried call is billed once, not twice.
//!
//! Everything fails closed: a call with no tenant, an unknown model, or a
//! model with no rate row is a typed error, never a free call and never a
//! silently-zero charge.
//!
//! # Three ways a call gets paid for, and one way it does not
//!
//! Selling tokens is the *hosted* shape, not the only shape. The same ledger
//! row has to serve:
//!
//! * [`BillingMode::Resold`] — our key, our margin. Customer pays, we pay the
//!   provider, the difference is ours.
//! * [`BillingMode::Byok`] — the tenant's provider key. We charge nothing for
//!   tokens (the provider bills them directly); the row still records the
//!   tokens and the provider cost, because attribution, rate limits and audit do
//!   not stop existing when the money does. A platform fee, if any, is a
//!   separate line.
//! * [`BillingMode::ByoInference`] — the tenant's own endpoint, reached through
//!   the same aggregation and routing layer. Provider cost is theirs; we charge
//!   the platform fee only.
//! * [`BillingMode::SelfHosted`] — no billing authority exists. Rows are still
//!   written (an operator wants usage), every billable amount is zero, and
//!   nothing is handed to a billing system, because in a self-hosted deployment
//!   there is nobody to hand it to.
//!
//! The mode is a **field on the request**, not a build variant: a self-hosted
//! operator and the hosted service run the same binary, and the routing decision
//! that picks a provider for a capability is the one the gateway already makes.
//!
//! Conduit does not speak Stripe either. `Webfold/payments` owns money —
//! `payments-amount` for integer amounts, `payments-psp::Collector` as the only
//! place a PSP is named, `payments-ledger` as the only writer,
//! `entitlement-journal` for the append-only fold. This module prices and
//! attributes; it produces a [`MeteredCall`] and stops there.

use crate::scope::BillingAttribution;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Micro-dollars (1e-6 USD). Integer throughout: a float cent is how billing
/// acquires a rounding bug that cannot be reconciled.
pub type Micros = i64;

/// One model's price in micro-dollars per **million** tokens, both sides.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Rate {
    pub input_micros_per_mtok: Micros,
    pub output_micros_per_mtok: Micros,
    /// What the upstream provider charges us, same units. Kept beside our
    /// price so margin is observable per model and per event. Zero for models
    /// we serve ourselves, where the whole line is margin.
    pub provider_input_micros_per_mtok: Micros,
    pub provider_output_micros_per_mtok: Micros,
}

impl Rate {
    /// Margin in basis points, computed from the rates rather than stored, so
    /// it cannot drift out of sync with a price edit.
    pub fn margin_bps(&self) -> i64 {
        let cost = self.provider_input_micros_per_mtok + self.provider_output_micros_per_mtok;
        let price = self.input_micros_per_mtok + self.output_micros_per_mtok;
        if cost <= 0 {
            return 0;
        }
        (price - cost) * 10_000 / cost
    }
}

/// The rate card. A model absent from the card is not sellable — `charge`
/// returns `MeterError::ModelNotPriced` rather than guessing.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RateCard {
    pub models: BTreeMap<String, Rate>,
}

impl RateCard {
    pub fn with(mut self, model: &str, rate: Rate) -> Self {
        self.models.insert(model.to_string(), rate);
        self
    }

    /// The card the hosted gateway starts from: one markup over provider cost,
    /// expressed per model because providers differ. 25% on both legs.
    pub fn hosted_default() -> Self {
        let r = |ci: Micros, co: Micros| Rate {
            input_micros_per_mtok: ci + ci / 4,
            output_micros_per_mtok: co + co / 4,
            provider_input_micros_per_mtok: ci,
            provider_output_micros_per_mtok: co,
        };
        Self::default()
            // Real listed provider prices, micro-dollars per million tokens, read
            // from the provider's own model list rather than estimated:
            //   deepseek/deepseek-v4.1-flash  $0.050 in / $0.150 out
            //   (OpenRouter model list, 2026-11-25)
            // The 25% markup below is then applied to both legs, and the
            // `margin_bps` test asserts it stays exact if either number moves.
            .with("deepseek/deepseek-v4.1-flash", r(50_000, 150_000))
            // Kept for the local leg's pricing comparison; served from our stack.
            .with("minimax-m2", r(300_000, 1_200_000))
            .with("gpt-5.1-mini", r(250_000, 2_000_000))
            // Served by our own inference stack: no provider cost at all.
            .with("modelfold-local", Rate {
                input_micros_per_mtok: 50_000,
                output_micros_per_mtok: 80_000,
                provider_input_micros_per_mtok: 0,
                provider_output_micros_per_mtok: 0,
            })
    }
}

/// Who pays the provider for this call.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum KeySource {
    /// Our credentials. The hosted default.
    #[default]
    Platform,
    /// The tenant's own provider key (BYOK). Still routed and aggregated by us.
    Tenant,
    /// The tenant's own inference endpoint (bring your own inference).
    TenantEndpoint,
    /// We serve the model ourselves; no provider is billed by anyone.
    Own,
}

/// The commercial mode of the deployment, per request.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BillingMode {
    /// We resell tokens at the rate card. Billable.
    Resold,
    /// BYOK: tokens are free to the customer, attributed to us for audit.
    /// A platform fee may still apply and is a separate line.
    Byok,
    /// Bring your own inference endpoint: only the platform fee applies.
    ByoInference,
    /// Self-hosted: no billing authority, nothing leaves the deployment.
    SelfHosted,
}

impl Default for BillingMode {
    fn default() -> Self {
        BillingMode::Resold
    }
}

impl BillingMode {
    /// Does this mode produce a billable amount at all?
    pub fn is_billable(&self) -> bool {
        matches!(self, BillingMode::Resold)
    }

    /// Does a record leave the deployment? In a self-hosted deployment no
    /// external billing system exists, so the answer is no; everywhere else the
    /// row is emitted so `payments`/`entitlement-journal` can consume it.
    pub fn is_recorded_externally(&self) -> bool {
        !matches!(self, BillingMode::SelfHosted)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tokens {
    pub input: u64,
    pub output: u64,
}

/// What one call costs, on both sides of the margin.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Charge {
    /// What the customer owes us. Zero under BYOK, BYO-inference and
    /// self-hosted.
    pub customer_micros: Micros,
    /// What the provider charges (us, under `Resold`; the tenant, otherwise).
    pub provider_micros: Micros,
    /// `customer - provider` under `Resold`; zero elsewhere, because a zero
    /// customer price against a non-zero cost is not negative margin, it is
    /// someone else's expense.
    pub margin_micros: Micros,
}

/// Round **up** to the next micro-dollar when a fractional micro results: the
/// aggregate is unrepresentable in integer money, and rounding down lets a
/// caller with many tiny calls pay nothing.
fn ceil_div(n: u128, d: u128) -> u128 {
    if d == 0 {
        return 0;
    }
    n.div_ceil(d)
}

fn leg(tokens: u64, micros_per_mtok: Micros) -> Micros {
    let product = (tokens as u128).saturating_mul(micros_per_mtok.max(0) as u128);
    ceil_div(product, 1_000_000) as Micros
}

/// Price a call under a billing mode and key source. Deterministic integer
/// arithmetic, no float anywhere.
///
/// The mode and the key source are checked for coherence: `Resold` with a
/// tenant key would charge the customer for tokens the provider bills them
/// directly, and `Byok` with a platform key would give our margin away. Both are
/// typed errors rather than a silent wrong number.
pub fn charge(
    card: &RateCard,
    model: &str,
    tokens: Tokens,
    mode: BillingMode,
    keys: KeySource,
) -> Result<Charge, MeterError> {
    let rate = card
        .models
        .get(model)
        .ok_or_else(|| MeterError::ModelNotPriced {
            model: model.to_string(),
        })?;
    match (mode, keys) {
        (BillingMode::Resold, KeySource::Platform) => {}
        (BillingMode::Resold, KeySource::Own) => {}
        (BillingMode::Byok, KeySource::Tenant) => {}
        (BillingMode::ByoInference, KeySource::TenantEndpoint) => {}
        (BillingMode::SelfHosted, _) => {}
        (m, k) => {
            return Err(MeterError::IncoherentMode {
                mode: m,
                keys: k,
            })
        }
    }
    let listed = leg(tokens.input, rate.input_micros_per_mtok)
        + leg(tokens.output, rate.output_micros_per_mtok);
    let provider = leg(tokens.input, rate.provider_input_micros_per_mtok)
        + leg(tokens.output, rate.provider_output_micros_per_mtok);

    Ok(match mode {
        BillingMode::Resold => Charge {
            customer_micros: listed,
            provider_micros: provider,
            margin_micros: listed - provider,
        },
        // The provider bills the tenant directly; we do not.
        BillingMode::Byok | BillingMode::ByoInference | BillingMode::SelfHosted => Charge {
            customer_micros: 0,
            provider_micros: provider,
            margin_micros: 0,
        },
    })
}

/// Identity of one billable call. `request_id` is the *caller's* id for the
/// request; combined with the scope it makes the event idempotent across
/// retries and across gateway replicas.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageEvent {
    /// Deterministic id: hex of the stable hash over (tenant, request_id).
    pub id: String,
    pub request_id: String,
    pub tenant: String,
    pub user: Option<String>,
    pub agent: Option<String>,
    pub model: String,
    pub tokens: Tokens,
    pub charge: Charge,
    pub mode: BillingMode,
    pub keys: KeySource,
    pub capability: Option<String>,
    pub tool_id: Option<String>,
    pub recorded_unix_ms: i64,
}

impl UsageEvent {
    /// Build a metered event from the policy layer's attribution plus the
    /// provider's own token counts. Both are required and neither is guessed.
    pub fn from_attribution(
        attribution: &BillingAttribution,
        request_id: &str,
        model: &str,
        tokens: Tokens,
        mode: BillingMode,
        keys: KeySource,
        card: &RateCard,
        recorded_unix_ms: i64,
    ) -> Result<Self, MeterError> {
        if attribution.tenant.trim().is_empty() {
            return Err(MeterError::Unattributable);
        }
        Ok(Self {
            id: event_id(&attribution.tenant, request_id),
            request_id: request_id.to_string(),
            tenant: attribution.tenant.clone(),
            user: attribution.user.clone(),
            agent: attribution.agent.clone(),
            model: model.to_string(),
            tokens,
            charge: charge(card, model, tokens, mode, keys)?,
            mode,
            keys,
            capability: attribution.capability.clone(),
            tool_id: Some(attribution.tool_id.clone()),
            recorded_unix_ms,
        })
    }

    /// The neutral record a billing system consumes. **Not** a Stripe body:
    /// conduit prices and attributes, `Webfold/payments` charges. The field
    /// names are the ones `entitlement-journal` folds over (party, quantity,
    /// external id, evidence); `payments-psp::Collector` is the only place a PSP
    /// is named, and it is not named here.
    pub fn metered_call(&self) -> MeteredCall {
        MeteredCall {
            external_id: self.id.clone(),
            tenant: self.tenant.clone(),
            user: self.user.clone(),
            agent: self.agent.clone(),
            usage_units: self.tokens.input + self.tokens.output,
            billable_micros: self.charge.customer_micros,
            cost_micros: self.charge.provider_micros,
            margin_micros: self.charge.margin_micros,
            model: self.model.clone(),
            mode: self.mode,
            keys: self.keys,
        }
    }
}

/// What a billing system receives. Conditional fields, not a second currency
/// type: `payments-amount` converts `billable_micros` to its integer amount on
/// the way in, which is where money should change representation.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MeteredCall {
    pub external_id: String,
    pub tenant: String,
    pub user: Option<String>,
    pub agent: Option<String>,
    pub usage_units: u64,
    pub billable_micros: Micros,
    pub cost_micros: Micros,
    pub margin_micros: Micros,
    pub model: String,
    pub mode: BillingMode,
    pub keys: KeySource,
}

/// Stable id over (tenant, request_id). FNV-1a: no dependency, and the point is
/// determinism, not cryptographic strength — the id is a deduplication key.
pub fn event_id(tenant: &str, request_id: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in tenant.as_bytes().iter().chain(b"\x1f").chain(request_id.as_bytes()) {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("ue_{h:016x}")
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "snake_case")]
pub enum MeterError {
    /// An allow without a tenant never becomes a billed event.
    Unattributable,
    /// No rate row: the model is not for sale on this deployment.
    ModelNotPriced { model: String },
    /// The ledger already holds this id with a different amount.
    ConflictingReplay { id: String },
    /// A mode and a key source that cannot both be true. Charging a customer for
    /// tokens on their own key, or giving away our own margin, is refused rather
    /// than priced.
    IncoherentMode { mode: BillingMode, keys: KeySource },
}

impl MeterError {
    pub fn code(&self) -> &'static str {
        match self {
            MeterError::Unattributable => "attribution_missing",
            MeterError::ModelNotPriced { .. } => "model_not_priced",
            MeterError::ConflictingReplay { .. } => "usage_conflict",
            MeterError::IncoherentMode { .. } => "billing_mode_incoherent",
        }
    }
}

/// Where usage rows go. Implemented over iotaDB in production (MIG-4: the store
/// is the store); in-memory here so the arithmetic is testable without one.
pub trait Ledger {
    fn record(&mut self, event: UsageEvent) -> Result<Recorded, MeterError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Recorded {
    /// New row written; bill it if the mode is billable.
    New,
    /// Same id, same amount: a retry. Bill nothing.
    Duplicate,
}

#[derive(Default)]
pub struct InMemoryLedger {
    rows: BTreeMap<String, Micros>,
}

impl InMemoryLedger {
    pub fn total_micros(&self) -> Micros {
        self.rows.values().sum()
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

impl Ledger for InMemoryLedger {
    fn record(&mut self, event: UsageEvent) -> Result<Recorded, MeterError> {
        match self.rows.get(&event.id) {
            Some(existing) if *existing == event.charge.customer_micros => Ok(Recorded::Duplicate),
            Some(_) => Err(MeterError::ConflictingReplay { id: event.id }),
            None => {
                self.rows.insert(event.id.clone(), event.charge.customer_micros);
                Ok(Recorded::New)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn card() -> RateCard {
        RateCard::default().with(
            "m",
            Rate {
                input_micros_per_mtok: 1_000_000,        // $1 / Mtok
                output_micros_per_mtok: 2_000_000,       // $2 / Mtok
                provider_input_micros_per_mtok: 800_000, // $0.80 / Mtok
                provider_output_micros_per_mtok: 1_600_000,
            },
        )
    }

    fn attr() -> BillingAttribution {
        BillingAttribution {
            tenant: "acme".into(),
            user: Some("alice".into()),
            agent: Some("intent-1".into()),
            price_micros: 0,
            tool_id: "gateway.chat".into(),
            capability: Some("chat".into()),
        }
    }

    fn ev(
        mode: BillingMode,
        keys: KeySource,
        tokens: Tokens,
        request_id: &str,
    ) -> Result<UsageEvent, MeterError> {
        UsageEvent::from_attribution(&attr(), request_id, "m", tokens, mode, keys, &card(), 0)
    }

    #[test]
    fn one_million_tokens_costs_the_rate_exactly_when_resold() {
        let c = charge(
            &card(),
            "m",
            Tokens { input: 1_000_000, output: 1_000_000 },
            BillingMode::Resold,
            KeySource::Platform,
        )
        .unwrap();
        assert_eq!(c.customer_micros, 3_000_000);
        assert_eq!(c.provider_micros, 2_400_000);
        assert_eq!(c.margin_micros, 600_000);
    }

    #[test]
    fn partial_tokens_round_up_so_no_call_is_free() {
        let c = charge(
            &card(),
            "m",
            Tokens { input: 1, output: 0 },
            BillingMode::Resold,
            KeySource::Platform,
        )
        .unwrap();
        assert_eq!(c.customer_micros, 1);
        assert_eq!(c.provider_micros, 1);
        assert!(c.customer_micros >= 1);
    }

    #[test]
    fn unknown_model_is_a_typed_refusal_not_a_free_call() {
        let e = charge(
            &card(),
            "not-sold-here",
            Tokens { input: 10, output: 10 },
            BillingMode::Resold,
            KeySource::Platform,
        )
        .unwrap_err();
        assert_eq!(e, MeterError::ModelNotPriced { model: "not-sold-here".into() });
        assert_eq!(e.code(), "model_not_priced");
    }

    #[test]
    fn event_requires_a_tenant() {
        let mut a = attr();
        a.tenant = "  ".into();
        let e = UsageEvent::from_attribution(
            &a,
            "req-1",
            "m",
            Tokens { input: 1, output: 1 },
            BillingMode::Resold,
            KeySource::Platform,
            &card(),
            0,
        )
        .unwrap_err();
        assert_eq!(e, MeterError::Unattributable);
        assert_eq!(e.code(), "attribution_missing");
    }

    #[test]
    fn event_id_is_deterministic_and_tenant_scoped() {
        let a = event_id("acme", "req-1");
        assert_eq!(a, event_id("acme", "req-1"));
        assert_ne!(a, event_id("other", "req-1"));
        assert_ne!(a, event_id("acme", "req-2"));
        assert!(a.starts_with("ue_"));
    }

    #[test]
    fn retry_bills_once() {
        let mut ledger = InMemoryLedger::default();
        let e1 = ev(
            BillingMode::Resold,
            KeySource::Platform,
            Tokens { input: 1_000_000, output: 0 },
            "req-7",
        )
        .unwrap();
        let e2 = e1.clone();
        assert_eq!(ledger.record(e1).unwrap(), Recorded::New);
        assert_eq!(ledger.record(e2).unwrap(), Recorded::Duplicate);
        assert_eq!(ledger.len(), 1);
        assert_eq!(ledger.total_micros(), 1_000_000);
    }

    #[test]
    fn same_id_different_amount_is_a_conflict() {
        let mut ledger = InMemoryLedger::default();
        let mut e = ev(
            BillingMode::Resold,
            KeySource::Platform,
            Tokens { input: 10, output: 0 },
            "req-7",
        )
        .unwrap();
        ledger.record(e.clone()).unwrap();
        e.charge.customer_micros += 1;
        assert_eq!(ledger.record(e).unwrap_err().code(), "usage_conflict");
    }

    #[test]
    fn metered_call_is_a_neutral_record_not_a_psp_body() {
        let e = ev(
            BillingMode::Resold,
            KeySource::Platform,
            Tokens { input: 1_000_000, output: 1_000_000 },
            "req-9",
        )
        .unwrap();
        let m = e.metered_call();
        assert_eq!(m.external_id, e.id);
        assert_eq!(m.usage_units, 2_000_000);
        assert_eq!(m.billable_micros, 3_000_000);
        assert_eq!(m.cost_micros, 2_400_000);
        assert_eq!(m.margin_micros, 600_000);
        let j = serde_json::to_value(&m).unwrap();
        // No PSP vocabulary leaks out of conduit.
        for forbidden in ["stripe_customer_id", "event_name", "payment_intent"] {
            assert!(j.get(forbidden).is_none(), "{forbidden} leaked into the record");
        }
    }

    #[test]
    fn margin_bps_follows_the_card_not_a_constant() {
        assert_eq!(card().models["m"].margin_bps(), 2_500);
        let thin = Rate {
            input_micros_per_mtok: 1_000_000,
            output_micros_per_mtok: 1_000_000,
            provider_input_micros_per_mtok: 990_000,
            provider_output_micros_per_mtok: 990_000,
        };
        assert_eq!(thin.margin_bps(), 101);
    }

    #[test]
    fn hosted_default_card_prices_the_test_models_and_marks_up() {
        let card = RateCard::hosted_default();
        for m in ["deepseek/deepseek-v4.1-flash", "minimax-m2", "gpt-5.1-mini"] {
            assert!(card.models.contains_key(m), "{m} not priced");
            assert_eq!(card.models[m].margin_bps(), 2_500);
        }
        let local = &card.models["modelfold-local"];
        assert_eq!(local.provider_input_micros_per_mtok, 0);
        assert_eq!(local.margin_bps(), 0, "no provider cost means no cost basis to divide by");
    }

    // ---- BYOK / BYO-inference / self-hosted ---------------------------------

    #[test]
    fn byok_charges_nothing_and_still_records_the_tokens() {
        let e = ev(
            BillingMode::Byok,
            KeySource::Tenant,
            Tokens { input: 1_000_000, output: 1_000_000 },
            "req-byok",
        )
        .unwrap();
        assert_eq!(e.charge.customer_micros, 0, "the provider bills the tenant directly");
        assert_eq!(e.charge.margin_micros, 0);
        assert_eq!(e.charge.provider_micros, 2_400_000, "cost is still attributed");
        let m = e.metered_call();
        assert_eq!(m.billable_micros, 0);
        assert_eq!(m.usage_units, 2_000_000, "usage is still recorded for audit");
        assert_eq!(m.keys, KeySource::Tenant);
    }

    #[test]
    fn byo_inference_is_the_same_shape_with_a_tenant_endpoint() {
        let e = ev(
            BillingMode::ByoInference,
            KeySource::TenantEndpoint,
            Tokens { input: 100, output: 100 },
            "req-byoi",
        )
        .unwrap();
        assert_eq!(e.charge.customer_micros, 0);
        assert_eq!(e.mode, BillingMode::ByoInference);
        assert!(e.mode.is_recorded_externally());
    }

    #[test]
    fn self_hosted_is_zero_and_never_leaves_the_deployment() {
        for keys in [KeySource::Platform, KeySource::Own, KeySource::Tenant] {
            let e = ev(
                BillingMode::SelfHosted,
                keys,
                Tokens { input: 5, output: 5 },
                "req-self",
            )
            .unwrap();
            assert_eq!(e.charge.customer_micros, 0);
            assert_eq!(e.charge.margin_micros, 0);
            assert!(!e.mode.is_billable());
            assert!(
                !e.mode.is_recorded_externally(),
                "a self-hosted deployment has no billing authority to hand a row to"
            );
        }
    }

    #[test]
    fn our_own_inference_resold_is_all_margin() {
        let card = RateCard::hosted_default();
        let c = charge(
            &card,
            "modelfold-local",
            Tokens { input: 1_000_000, output: 1_000_000 },
            BillingMode::Resold,
            KeySource::Own,
        )
        .unwrap();
        assert_eq!(c.customer_micros, 130_000);
        assert_eq!(c.provider_micros, 0);
        assert_eq!(c.margin_micros, c.customer_micros);
    }

    #[test]
    fn incoherent_mode_and_keys_are_refused_rather_than_priced() {
        // Charging a customer for tokens on their own key.
        let e = charge(
            &card(),
            "m",
            Tokens { input: 1, output: 1 },
            BillingMode::Resold,
            KeySource::Tenant,
        )
        .unwrap_err();
        assert_eq!(e.code(), "billing_mode_incoherent");
        // Giving away our own margin.
        let e = charge(
            &card(),
            "m",
            Tokens { input: 1, output: 1 },
            BillingMode::Byok,
            KeySource::Platform,
        )
        .unwrap_err();
        assert_eq!(e.code(), "billing_mode_incoherent");
        // A tenant endpoint named while reselling someone else's model.
        let e = charge(
            &card(),
            "m",
            Tokens { input: 1, output: 1 },
            BillingMode::Resold,
            KeySource::TenantEndpoint,
        )
        .unwrap_err();
        assert_eq!(e.code(), "billing_mode_incoherent");
    }

    #[test]
    fn modes_are_data_on_the_request_not_build_variants() {
        // The same binary, four request shapes: nothing here is cfg-gated, and
        // every mode prices through the same card.
        let shapes = [
            (BillingMode::Resold, KeySource::Platform, 3_000_000),
            (BillingMode::Byok, KeySource::Tenant, 0),
            (BillingMode::ByoInference, KeySource::TenantEndpoint, 0),
            (BillingMode::SelfHosted, KeySource::Platform, 0),
        ];
        for (i, (mode, keys, expected)) in shapes.iter().enumerate() {
            let e = ev(
                *mode,
                *keys,
                Tokens { input: 1_000_000, output: 1_000_000 },
                &format!("req-{i}"),
            )
            .unwrap();
            assert_eq!(e.charge.customer_micros, *expected, "{mode:?}/{keys:?}");
        }
        // And the JSON round-trips, so the mode survives the wire.
        let e = ev(BillingMode::Byok, KeySource::Tenant, Tokens { input: 1, output: 1 }, "r").unwrap();
        let back: UsageEvent = serde_json::from_str(&serde_json::to_string(&e).unwrap()).unwrap();
        assert_eq!(back.mode, BillingMode::Byok);
        assert_eq!(back.keys, KeySource::Tenant);
    }
}
