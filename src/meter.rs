//! Token metering for a hosted, resold inference gateway.
//!
//! The commercial shape is not bring-your-own-key: **we host the inference,
//! aggregate the providers behind one endpoint, and take a margin per token**.
//! That makes three things load-bearing and they all live here:
//!
//! 1. A **rate card** — what a model costs us and what we charge, per million
//!    tokens, integer micro-dollars. Margin is a column, not an afterthought,
//!    so a price change is a data change.
//! 2. A **usage event** — one immutable row per call, keyed to the same
//!    tenant/user/agent chain the policy layer already decided on, carrying
//!    both the provider cost and the customer price.
//! 3. An **idempotent** hand-off to the billing system. Stripe's meter events
//!    take an `Idempotency-Key`; the key is derived from the request identity
//!    so a retried call is billed once, not twice.
//!
//! Everything fails closed: a call with no tenant, an unknown model, or a
//! model with no rate row is a typed error, never a free call and never a
//! silently-zero charge.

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
    /// price so margin is observable per model and per event.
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

    /// The card used for the shared hosted gateway: one markup over provider
    /// cost, expressed per model because providers differ. 25% on both legs.
    pub fn hosted_default() -> Self {
        let r = |ci: Micros, co: Micros| Rate {
            input_micros_per_mtok: ci + ci / 4,
            output_micros_per_mtok: co + co / 4,
            provider_input_micros_per_mtok: ci,
            provider_output_micros_per_mtok: co,
        };
        Self::default()
            // Prices are placeholders in provider units; the card is data and
            // is replaced per deployment without a code change.
            .with("deepseek-v4.1-flash", r(140_000, 280_000))
            .with("minimax-m2", r(300_000, 1_200_000))
            .with("gpt-5.1-mini", r(250_000, 2_000_000))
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
    pub customer_micros: Micros,
    pub provider_micros: Micros,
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
    // micro-dollars = tokens * (micros per million tokens) / 1_000_000
    let product = (tokens as u128).saturating_mul(micros_per_mtok.max(0) as u128);
    ceil_div(product, 1_000_000) as Micros
}

/// Price a call. Deterministic integer arithmetic, no float anywhere.
pub fn charge(card: &RateCard, model: &str, tokens: Tokens) -> Result<Charge, MeterError> {
    let rate = card
        .models
        .get(model)
        .ok_or_else(|| MeterError::ModelNotPriced {
            model: model.to_string(),
        })?;
    let customer = leg(tokens.input, rate.input_micros_per_mtok)
        + leg(tokens.output, rate.output_micros_per_mtok);
    let provider = leg(tokens.input, rate.provider_input_micros_per_mtok)
        + leg(tokens.output, rate.provider_output_micros_per_mtok);
    Ok(Charge {
        customer_micros: customer,
        provider_micros: provider,
        margin_micros: customer - provider,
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
    pub capability: Option<String>,
    pub tool_id: Option<String>,
    pub recorded_unix_ms: i64,
}

impl UsageEvent {
    /// Build a billable event from the policy layer's attribution plus the
    /// provider's own token counts. Both are required and neither is guessed.
    pub fn from_attribution(
        attribution: &BillingAttribution,
        request_id: &str,
        model: &str,
        tokens: Tokens,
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
            charge: charge(card, model, tokens)?,
            capability: attribution.capability.clone(),
            tool_id: Some(attribution.tool_id.clone()),
            recorded_unix_ms,
        })
    }

    /// The Stripe meter event body, exactly: `event_name` + `payload` with the
    /// customer and the billable quantity in micro-dollars. Returned as JSON so
    /// the transport is the caller's choice and the shape is testable.
    pub fn stripe_meter_event(&self, event_name: &str, customer: &str) -> serde_json::Value {
        serde_json::json!({
            "event_name": event_name,
            "payload": {
                "stripe_customer_id": customer,
                "value": self.charge.customer_micros.to_string(),
                "identifier": self.id,
            }
        })
    }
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
}

impl MeterError {
    pub fn code(&self) -> &'static str {
        match self {
            MeterError::Unattributable => "attribution_missing",
            MeterError::ModelNotPriced { .. } => "model_not_priced",
            MeterError::ConflictingReplay { .. } => "usage_conflict",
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
    /// New row written; bill it.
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
                input_micros_per_mtok: 1_000_000,       // $1 / Mtok
                output_micros_per_mtok: 2_000_000,      // $2 / Mtok
                provider_input_micros_per_mtok: 800_000,  // $0.80 / Mtok
                provider_output_micros_per_mtok: 1_600_000,
            },
        )
    }

    fn attr() -> BillingAttribution {
        BillingAttribution {
            tenant: "acme".into(),
            user: Some("clay".into()),
            agent: Some("intent-1".into()),
            price_micros: 0,
            tool_id: "gateway.chat".into(),
            capability: Some("chat".into()),
        }
    }

    #[test]
    fn one_million_tokens_costs_the_rate_exactly() {
        let c = charge(&card(), "m", Tokens { input: 1_000_000, output: 1_000_000 }).unwrap();
        assert_eq!(c.customer_micros, 3_000_000);
        assert_eq!(c.provider_micros, 2_400_000);
        assert_eq!(c.margin_micros, 600_000);
    }

    #[test]
    fn partial_tokens_round_up_so_no_call_is_free() {
        // 1 token at $1/Mtok = 1 micro-dollar exactly.
        let c = charge(&card(), "m", Tokens { input: 1, output: 0 }).unwrap();
        assert_eq!(c.customer_micros, 1);
        // 1 token at $0.80/Mtok = 0.8 micro -> 1 micro (up, never down).
        assert_eq!(c.provider_micros, 1);
        // A margin can therefore be zero on a single token; that is correct and
        // cheaper than losing money, and the customer side is never free.
        assert!(c.customer_micros >= 1);
    }

    #[test]
    fn unknown_model_is_a_typed_refusal_not_a_free_call() {
        let e = charge(&card(), "not-sold-here", Tokens { input: 10, output: 10 }).unwrap_err();
        assert_eq!(e, MeterError::ModelNotPriced { model: "not-sold-here".into() });
        assert_eq!(e.code(), "model_not_priced");
    }

    #[test]
    fn event_requires_a_tenant() {
        let mut a = attr();
        a.tenant = "  ".into();
        let e = UsageEvent::from_attribution(&a, "req-1", "m", Tokens { input: 1, output: 1 }, &card(), 0)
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
        let card = card();
        let mut ledger = InMemoryLedger::default();
        let e1 = UsageEvent::from_attribution(&attr(), "req-7", "m", Tokens { input: 1_000_000, output: 0 }, &card, 100).unwrap();
        let e2 = e1.clone();
        assert_eq!(ledger.record(e1).unwrap(), Recorded::New);
        assert_eq!(ledger.record(e2).unwrap(), Recorded::Duplicate);
        assert_eq!(ledger.len(), 1);
        assert_eq!(ledger.total_micros(), 1_000_000);
    }

    #[test]
    fn same_id_different_amount_is_a_conflict() {
        let mut ledger = InMemoryLedger::default();
        let mut e = UsageEvent::from_attribution(&attr(), "req-7", "m", Tokens { input: 10, output: 0 }, &card(), 0).unwrap();
        ledger.record(e.clone()).unwrap();
        e.charge.customer_micros += 1;
        assert_eq!(ledger.record(e).unwrap_err().code(), "usage_conflict");
    }

    #[test]
    fn stripe_payload_shape_is_the_meter_event_contract() {
        let e = UsageEvent::from_attribution(&attr(), "req-9", "m", Tokens { input: 1_000_000, output: 1_000_000 }, &card(), 0).unwrap();
        let v = e.stripe_meter_event("webfold_tokens", "cus_123");
        assert_eq!(v["event_name"], "webfold_tokens");
        assert_eq!(v["payload"]["stripe_customer_id"], "cus_123");
        // Quantity travels as a string, as Stripe's meter-event API requires.
        assert_eq!(v["payload"]["value"], "3000000");
        assert_eq!(v["payload"]["identifier"], e.id);
    }

    #[test]
    fn margin_bps_follows_the_card_not_a_constant() {
        assert_eq!(card().models["m"].margin_bps(), 2_500); // 25%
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
        for m in ["deepseek-v4.1-flash", "minimax-m2", "gpt-5.1-mini"] {
            assert!(card.models.contains_key(m), "{m} not priced");
            assert_eq!(card.models[m].margin_bps(), 2_500);
        }
    }
}
