//! Cost from a DATA table, never a guess: the models.dev price list, snapshotted as
//! `data/models-dev-prices.json` (source URL, fetch time and unit are in the file). A model that is
//! not in the table has no price: its tokens are reported as `unpriced_tokens` and its cost is
//! absent, not zero and not estimated from a neighbour.
//!
//! Known limits, stated because they bias the number: one price per model id (tiered and
//! long-context pricing are not represented); when several providers list the same id the first of
//! anthropic, openai, google, deepseek wins (see the file's `note`); a model served through a
//! reseller is priced at the list price, not what was paid. The figure is an ESTIMATE, labelled so.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use serde::Deserialize;

use super::canonical::Usage;

#[derive(Debug, Clone, Deserialize)]
pub struct Price {
    pub provider: String,
    pub input: f64,
    pub output: f64,
    pub cache_read: Option<f64>,
    pub cache_write: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct Table {
    pub source: String,
    pub fetched_at: String,
    pub unit: String,
    pub models: BTreeMap<String, Price>,
}

const EMBEDDED: &str = include_str!("../../data/models-dev-prices.json");

pub fn table() -> &'static Table {
    static T: OnceLock<Table> = OnceLock::new();
    T.get_or_init(|| {
        serde_json::from_str(EMBEDDED).expect("data/models-dev-prices.json is valid (tested)")
    })
}

/// Exact id first, then the part after the last `/` (a `provider/model` spelling).
pub fn price(model: &str) -> Option<&'static Price> {
    let t = table();
    t.models
        .get(model)
        .or_else(|| model.rsplit_once('/').and_then(|(_, m)| t.models.get(m)))
}

/// USD for `usage` at `model`'s price, or `None` when the model has no price. A cache counter with no
/// listed price costs nothing here only if the table says so (`null` means not listed: it is priced as
/// plain input, the conservative reading, and that is the one deliberate assumption).
pub fn cost(model: &str, u: &Usage) -> Option<f64> {
    let p = price(model)?;
    let per = |tokens: u64, rate: f64| tokens as f64 * rate / 1_000_000.0;
    Some(
        per(u.input, p.input)
            + per(u.output, p.output)
            + per(u.cache_read, p.cache_read.unwrap_or(p.input))
            + per(u.cache_write, p.cache_write.unwrap_or(p.input)),
    )
}
