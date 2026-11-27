//! Read queries over the folded state: the Timeline, the Usage dashboard's numbers and the event
//! roll-ups. Pure functions of [`State`], so they are testable without a log.

use std::collections::BTreeMap;

use serde_json::{json, Value};

use super::canonical::Usage;
use super::events::{self, Event};
use super::fold::SessionRecord;
use super::pricing;
use super::store::State;

#[derive(Debug, Default)]
pub struct Filter {
    /// Keep sessions whose working directory starts with this.
    pub project: Option<String>,
    pub source: Option<String>,
    /// Keep records with activity at or after this RFC 3339 / `YYYY-MM-DD` prefix.
    pub since: Option<String>,
    pub org: Option<String>,
    pub fleet: Option<String>,
    pub device: Option<String>,
    pub key_id: Option<String>,
}

impl Filter {
    fn keeps(&self, s: &SessionRecord) -> bool {
        let eq = |want: &Option<String>, have: &str| want.as_deref().is_none_or(|w| w == have);
        self.project
            .as_deref()
            .is_none_or(|p| s.cwd.starts_with(p) || s.attrs.project == p)
            && self.source.as_deref().is_none_or(|x| s.source == x)
            && self
                .since
                .as_deref()
                .is_none_or(|t| s.last_activity_at.as_str() >= t)
            && eq(&self.org, &s.attrs.org)
            && eq(&self.fleet, &s.attrs.fleet)
            && eq(&self.device, &s.attrs.device)
            && eq(&self.key_id, &s.attrs.key_id)
    }

    fn keeps_event(&self, e: &Event) -> bool {
        let eq = |want: &Option<String>, have: &str| want.as_deref().is_none_or(|w| w == have);
        self.since.as_deref().is_none_or(|t| e.ts.as_str() >= t)
            && self.project.as_deref().is_none_or(|p| e.project == p)
            && eq(&self.org, &e.org)
            && eq(&self.fleet, &e.fleet)
            && eq(&self.device, &e.device)
            && eq(&self.key_id, &e.key_id)
    }
}

fn usage_json(u: &Usage) -> Value {
    json!({
        "input": u.input, "output": u.output, "cache_read": u.cache_read, "cache_write": u.cache_write,
        "reasoning": u.reasoning, "tokens": u.input + u.output, "total": u.total(), "cache_hit_rate": u.cache_hit_rate(),
    })
}

/// Cost of `by_model` in USD (an ESTIMATE from the models.dev snapshot) and the tokens that had no price.
#[derive(Default, Clone, Copy)]
struct Cost {
    usd: f64,
    priced: bool,
    unpriced_tokens: u64,
}

impl Cost {
    fn add_model(&mut self, model: &str, u: &Usage) {
        match pricing::cost(model, u) {
            Some(c) => {
                self.usd += c;
                self.priced = true;
            }
            None => self.unpriced_tokens += u.total(),
        }
    }
    fn json(&self) -> Value {
        json!({ "usd": self.priced.then_some(self.usd), "unpriced_tokens": self.unpriced_tokens, "estimate": true })
    }
}

fn session_cost(s: &SessionRecord) -> Cost {
    let mut c = Cost::default();
    for (m, u) in &s.usage_by_model {
        c.add_model(m, u);
    }
    c
}

/// A timeline row: enough to draw it, no file list.
fn summary(s: &SessionRecord, checkpoints: usize, insertions: u64, deletions: u64) -> Value {
    json!({
        "id": s.id, "source": s.source, "session": s.session, "title": s.title, "cwd": s.cwd, "branch": s.branch,
        "model": s.model, "models": s.models, "day": s.day(),
        "started_at": s.started_at, "last_activity_at": s.last_activity_at,
        "messages": s.messages, "tool_calls": s.tool_calls, "files_touched": s.files_touched.len(),
        "usage": usage_json(&s.usage), "cost": session_cost(s).json(),
        "attrs": s.attrs,
        "checkpoints": checkpoints, "insertions": insertions, "deletions": deletions,
    })
}

fn row(state: &State, s: &SessionRecord) -> Value {
    let cps = state
        .checkpoints
        .get(&s.id)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    summary(
        s,
        cps.len(),
        cps.iter().map(|c| c.insertions).sum(),
        cps.iter().map(|c| c.deletions).sum(),
    )
}

fn sorted<'a>(state: &'a State, f: &Filter) -> Vec<&'a SessionRecord> {
    let mut rows: Vec<&SessionRecord> = state.sessions.values().filter(|s| f.keeps(s)).collect();
    rows.sort_by(|a, b| {
        b.last_activity_at
            .cmp(&a.last_activity_at)
            .then(a.id.cmp(&b.id))
    });
    rows
}

/// Newest activity first. `limit` is applied after filtering; `total` is the count before it.
pub fn list(state: &State, f: &Filter, limit: usize) -> Value {
    let rows = sorted(state, f);
    let total = rows.len();
    let sessions: Vec<Value> = rows
        .into_iter()
        .take(limit)
        .map(|s| row(state, s))
        .collect();
    json!({ "total": total, "returned": sessions.len(), "sessions": sessions })
}

/// The Timeline: sessions grouped by the UTC day of their last activity, newest day first, each day
/// carrying its token and cost totals (the day header in the Atlas timeline).
pub fn timeline(state: &State, f: &Filter, limit: usize) -> Value {
    let mut days: BTreeMap<String, Vec<&SessionRecord>> = BTreeMap::new();
    for s in sorted(state, f).into_iter().take(limit) {
        days.entry(s.day().to_string()).or_default().push(s);
    }
    let out: Vec<Value> = days
        .into_iter()
        .rev()
        .map(|(day, ss)| {
            let (mut u, mut c) = (Usage::default(), Cost::default());
            for s in &ss {
                u += s.usage;
                let sc = session_cost(s);
                c.usd += sc.usd;
                c.priced |= sc.priced;
                c.unpriced_tokens += sc.unpriced_tokens;
            }
            json!({
                "day": day, "sessions": ss.len(), "usage": usage_json(&u), "cost": c.json(),
                "rows": ss.iter().map(|s| row(state, s)).collect::<Vec<_>>(),
            })
        })
        .collect();
    json!({ "days": out })
}

pub fn get(state: &State, id: &str) -> Option<Value> {
    let s = state.sessions.get(id)?;
    let cps = state.checkpoints.get(id).cloned().unwrap_or_default();
    Some(
        json!({ "session": s, "usage": usage_json(&s.usage), "cost": session_cost(s).json(), "checkpoints": cps }),
    )
}

pub fn checkpoints(state: &State, id: &str) -> Option<Value> {
    state.sessions.get(id)?;
    Some(json!({ "id": id, "checkpoints": state.checkpoints.get(id).cloned().unwrap_or_default() }))
}

/// Group usage from SESSION records by `day`, `model`, `source`, `project`, `org`, `fleet`, `device`
/// or `key_id`. Day and model split a session's usage where it happened; the rest sum whole sessions.
pub fn usage_summary(state: &State, f: &Filter, group_by: &str) -> Result<Value, String> {
    #[derive(Default)]
    struct G {
        u: Usage,
        c: Cost,
        n: u64,
    }
    let mut groups: BTreeMap<String, G> = BTreeMap::new();
    let (mut total, mut tcost) = (Usage::default(), Cost::default());
    let (mut sessions, mut responses) = (0u64, 0u64);
    let none = |s: &str| {
        if s.is_empty() {
            "(none)".to_string()
        } else {
            s.to_string()
        }
    };
    for s in state.sessions.values().filter(|s| f.keeps(s)) {
        sessions += 1;
        responses += s.responses;
        total += s.usage;
        let sc = session_cost(s);
        tcost.usd += sc.usd;
        tcost.priced |= sc.priced;
        tcost.unpriced_tokens += sc.unpriced_tokens;
        match group_by {
            "day" => {
                let since_day = f.since.as_deref().map(|t| t.get(..10).unwrap_or(t));
                for (day, models) in &s.usage_by_day_model {
                    if since_day.is_some_and(|t| day.as_str() < t) {
                        continue;
                    }
                    let g = groups.entry(day.clone()).or_default();
                    g.n += 1;
                    for (m, u) in models {
                        g.u += *u;
                        g.c.add_model(m, u);
                    }
                }
            }
            "model" => {
                for (m, u) in &s.usage_by_model {
                    let g = groups.entry(m.clone()).or_default();
                    g.n += 1;
                    g.u += *u;
                    g.c.add_model(m, u);
                }
            }
            other => {
                let key = match other {
                    "source" => s.source.clone(),
                    "project" => none(if s.attrs.project.is_empty() { &s.cwd } else { &s.attrs.project }),
                    "org" => none(&s.attrs.org),
                    "fleet" => none(&s.attrs.fleet),
                    "device" => none(&s.attrs.device),
                    "key_id" => none(&s.attrs.key_id),
                    _ => return Err(format!("group_by must be one of day, model, source, project, org, fleet, device, key_id, not {other:?}")),
                };
                let g = groups.entry(key).or_default();
                g.n += 1;
                g.u += s.usage;
                g.c.usd += sc.usd;
                g.c.priced |= sc.priced;
                g.c.unpriced_tokens += sc.unpriced_tokens;
            }
        }
    }
    let rows: Vec<Value> = groups
        .into_iter()
        .map(|(k, g)| json!({ "key": k, "sessions": g.n, "usage": usage_json(&g.u), "cost": g.c.json() }))
        .collect();
    let t = pricing::table();
    Ok(json!({
        "group_by": group_by, "sessions": sessions, "responses": responses,
        "usage": usage_json(&total), "cost": tcost.json(),
        "pricing": { "source": t.source, "fetched_at": t.fetched_at, "unit": t.unit },
        "rows": rows,
    }))
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i.min(sorted.len() - 1)]
}

/// Roll up EVENTS by any tag dimension (`key_id`, `org`, `fleet`, `device`, `project`, `agent`, `name`,
/// `tool`, `model`, `day`): count, errors, duration p50/p95/max, and usage with a cost estimate.
pub fn events_summary(state: &State, f: &Filter, group_by: &str) -> Result<Value, String> {
    if !events::DIMENSIONS.contains(&group_by) {
        return Err(format!(
            "group_by must be one of {}",
            events::DIMENSIONS.join(", ")
        ));
    }
    struct G {
        n: u64,
        errors: u64,
        durs: Vec<f64>,
        u: Usage,
        c: Cost,
    }
    let mut groups: BTreeMap<String, G> = BTreeMap::new();
    for e in state.events.iter().filter(|e| f.keeps_event(e)) {
        let Some(k) = events::dimension(e, group_by) else {
            continue;
        };
        let g = groups.entry(k).or_insert(G {
            n: 0,
            errors: 0,
            durs: vec![],
            u: Usage::default(),
            c: Cost::default(),
        });
        g.n += 1;
        g.errors += u64::from(e.status == "error");
        g.durs.push(e.duration_ms);
        if let Some(u) = e.usage {
            g.u += u;
            g.c.add_model(&e.model, &u);
        }
    }
    let rows: Vec<Value> = groups
        .into_iter()
        .map(|(k, mut g)| {
            g.durs.sort_by(f64::total_cmp);
            json!({
                "key": k, "events": g.n, "errors": g.errors,
                "duration_ms": { "p50": percentile(&g.durs, 0.5), "p95": percentile(&g.durs, 0.95), "max": g.durs.last().copied().unwrap_or(0.0) },
                "usage": usage_json(&g.u), "cost": g.c.json(),
            })
        })
        .collect();
    Ok(
        json!({ "group_by": group_by, "events": state.events.iter().filter(|e| f.keeps_event(e)).count(), "rows": rows }),
    )
}
