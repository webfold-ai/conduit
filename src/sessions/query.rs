//! Read queries over the folded state: the Timeline (a list grouped by day by the client) and the
//! Usage dashboard's numbers. Pure functions of [`State`], so they are testable without a log.

use std::collections::BTreeMap;

use serde_json::{json, Value};

use super::canonical::Usage;
use super::fold::SessionRecord;
use super::store::State;

#[derive(Debug, Default)]
pub struct Filter {
    /// Keep sessions whose working directory starts with this.
    pub project: Option<String>,
    pub source: Option<String>,
    /// Keep sessions with activity at or after this RFC 3339 / `YYYY-MM-DD` prefix.
    pub since: Option<String>,
}

impl Filter {
    fn keeps(&self, s: &SessionRecord) -> bool {
        self.project.as_deref().is_none_or(|p| s.cwd.starts_with(p))
            && self.source.as_deref().is_none_or(|x| s.source == x)
            && self.since.as_deref().is_none_or(|t| s.last_activity_at.as_str() >= t)
    }
}

fn usage_json(u: &Usage) -> Value {
    json!({
        "input": u.input, "output": u.output, "cache_read": u.cache_read, "cache_write": u.cache_write,
        "reasoning": u.reasoning, "tokens": u.input + u.output, "total": u.total(), "cache_hit_rate": u.cache_hit_rate(),
    })
}

/// A timeline row: enough to draw it, no file list.
fn summary(s: &SessionRecord, checkpoints: usize, insertions: u64, deletions: u64) -> Value {
    json!({
        "id": s.id, "source": s.source, "session": s.session, "title": s.title, "cwd": s.cwd, "branch": s.branch,
        "model": s.model, "models": s.models, "day": s.day(),
        "started_at": s.started_at, "last_activity_at": s.last_activity_at,
        "messages": s.messages, "tool_calls": s.tool_calls, "files_touched": s.files_touched.len(),
        "usage": usage_json(&s.usage),
        "checkpoints": checkpoints, "insertions": insertions, "deletions": deletions,
    })
}

/// Newest activity first. `limit` is applied after filtering; `total` is the count before it.
pub fn list(state: &State, f: &Filter, limit: usize) -> Value {
    let mut rows: Vec<&SessionRecord> = state.sessions.values().filter(|s| f.keeps(s)).collect();
    rows.sort_by(|a, b| b.last_activity_at.cmp(&a.last_activity_at).then(a.id.cmp(&b.id)));
    let total = rows.len();
    let sessions: Vec<Value> = rows
        .into_iter()
        .take(limit)
        .map(|s| {
            let cps = state.checkpoints.get(&s.id).map(Vec::as_slice).unwrap_or(&[]);
            summary(
                s,
                cps.len(),
                cps.iter().map(|c| c.insertions).sum(),
                cps.iter().map(|c| c.deletions).sum(),
            )
        })
        .collect();
    json!({ "total": total, "returned": sessions.len(), "sessions": sessions })
}

pub fn get(state: &State, id: &str) -> Option<Value> {
    let s = state.sessions.get(id)?;
    let cps = state.checkpoints.get(id).cloned().unwrap_or_default();
    Some(json!({
        "session": s,
        "usage": usage_json(&s.usage),
        "checkpoints": cps,
    }))
}

/// Group usage by `day`, `model`, `source` or `project` (working directory). Day and model split a
/// session's usage where it happened; source and project sum whole sessions. Cost is not computed:
/// it needs a price table, which is stage 2 (`cost_usd` is always null here, never a guess).
pub fn usage_summary(state: &State, f: &Filter, group_by: &str) -> Result<Value, String> {
    let mut groups: BTreeMap<String, (Usage, u64)> = BTreeMap::new();
    let mut total = Usage::default();
    let mut sessions = 0u64;
    let mut responses = 0u64;
    for s in state.sessions.values().filter(|s| f.keeps(s)) {
        sessions += 1;
        responses += s.responses;
        total += s.usage;
        match group_by {
            "day" => {
                for (k, u) in &s.usage_by_day {
                    if f.since.as_deref().is_none_or(|t| k.as_str() >= t.get(..10).unwrap_or(t)) {
                        let e = groups.entry(k.clone()).or_default();
                        e.0 += *u;
                        e.1 += 1;
                    }
                }
            }
            "model" => {
                for (k, u) in &s.usage_by_model {
                    let e = groups.entry(k.clone()).or_default();
                    e.0 += *u;
                    e.1 += 1;
                }
            }
            "source" => {
                let e = groups.entry(s.source.clone()).or_default();
                e.0 += s.usage;
                e.1 += 1;
            }
            "project" => {
                let e = groups.entry(s.cwd.clone()).or_default();
                e.0 += s.usage;
                e.1 += 1;
            }
            other => return Err(format!("group_by must be day, model, source or project, not {other:?}")),
        }
    }
    let rows: Vec<Value> = groups
        .into_iter()
        .map(|(k, (u, n))| json!({ "key": k, "sessions": n, "usage": usage_json(&u) }))
        .collect();
    Ok(json!({
        "group_by": group_by, "sessions": sessions, "responses": responses,
        "usage": usage_json(&total), "cost_usd": null, "rows": rows,
    }))
}
