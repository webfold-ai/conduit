//! Folding canonical records into one session record per `(source, session)`.
//!
//! The record is STRUCTURAL: counts, models, files, usage, times, plus one bounded `title` that is
//! redacted before it is stored. No transcript body is kept; bodies are the next stage and arrive
//! behind the same redaction (docs/architecture/agent-source-control.md §6).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::canonical::{Canonical, Usage};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Messages {
    pub user: u64,
    pub assistant: u64,
}

/// Who and where, as the ingester states it. The transcript does not know its organisation, fleet,
/// device or API key; whoever ingests it does, so these are tags on the record, empty when unstated.
/// `key_id` is an identifier of a key, never the key (`events::check_tags` rejects a secret-shaped one).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Attrs {
    pub org: String,
    pub fleet: String,
    pub device: String,
    pub key_id: String,
    pub project: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    /// `{source}:{session}`: the harness name keeps two harnesses' ids from colliding.
    pub id: String,
    pub source: String,
    /// The session id in the source harness's own id space. It is also what `Session-Id` commit
    /// trailers carry, which is how a checkpoint finds its session.
    pub session: String,
    pub source_path: String,
    /// First line of the first user prompt, at most 120 characters, REDACTED before it is stored
    /// (`privacy::redact_text`, fail-closed). Empty when the session has no user text.
    pub title: String,
    pub cwd: String,
    pub branch: String,
    /// Distinct models in order of first use, and the last one.
    pub models: Vec<String>,
    pub model: String,
    pub started_at: String,
    pub last_activity_at: String,
    pub messages: Messages,
    pub tool_calls: u64,
    pub tool_results: u64,
    pub compactions: u64,
    /// Paths an edit/write tool call named, sorted and distinct.
    pub files_touched: Vec<String>,
    /// Model responses that reported usage.
    pub responses: u64,
    pub usage: Usage,
    pub usage_by_model: BTreeMap<String, Usage>,
    /// Usage keyed by the UTC day of the response that reported it, so a session spanning midnight
    /// is split where it happened rather than booked to its last day.
    pub usage_by_day: BTreeMap<String, Usage>,
    /// Day then model, so a cost per day is exact rather than priced at the session's last model.
    #[serde(default)]
    pub usage_by_day_model: BTreeMap<String, BTreeMap<String, Usage>>,
    #[serde(default)]
    pub attrs: Attrs,
}

impl SessionRecord {
    /// The UTC day of the last activity, `YYYY-MM-DD`, for grouping a timeline by day.
    pub fn day(&self) -> &str {
        self.last_activity_at.get(..10).unwrap_or("")
    }
}

/// Tools whose call names a file it changes. Lower-cased: pi writes `edit`, Claude Code `Edit`.
const EDIT_TOOLS: &[&str] = &["edit", "write", "multiedit", "notebookedit"];

fn edited_path(tool: &str, args: &str) -> Option<String> {
    if !EDIT_TOOLS.contains(&tool.to_ascii_lowercase().as_str()) {
        return None;
    }
    let v: Value = serde_json::from_str(args).ok()?;
    ["file_path", "path", "notebook_path"]
        .iter()
        .find_map(|k| v.get(*k).and_then(Value::as_str))
        .map(str::to_string)
}

/// Fold every record of one session. `records` must all share `(source, session)`.
pub fn fold(records: &[&Canonical]) -> Option<SessionRecord> {
    let first = records.first()?;
    let mut models: Vec<String> = Vec::new();
    let mut files: BTreeSet<String> = BTreeSet::new();
    let mut s = SessionRecord {
        id: format!("{}:{}", first.source, first.session),
        source: first.source.clone(),
        session: first.session.clone(),
        source_path: first.source_path.clone(),
        title: String::new(),
        cwd: String::new(),
        branch: String::new(),
        models: Vec::new(),
        model: String::new(),
        started_at: String::new(),
        last_activity_at: String::new(),
        messages: Messages::default(),
        tool_calls: 0,
        tool_results: 0,
        compactions: 0,
        files_touched: Vec::new(),
        responses: 0,
        usage: Usage::default(),
        usage_by_model: BTreeMap::new(),
        usage_by_day: BTreeMap::new(),
        usage_by_day_model: BTreeMap::new(),
        attrs: Attrs::default(),
    };
    for r in records {
        if !r.ts.is_empty() {
            // The stamps are RFC 3339 in one zone, so string order is time order.
            if s.started_at.is_empty() || r.ts < s.started_at {
                s.started_at = r.ts.clone();
            }
            if r.ts > s.last_activity_at {
                s.last_activity_at = r.ts.clone();
            }
        }
        if !r.cwd.is_empty() {
            s.cwd = r.cwd.clone();
        }
        if !r.branch.is_empty() {
            s.branch = r.branch.clone();
        }
        if !r.model.is_empty() {
            if !models.contains(&r.model) {
                models.push(r.model.clone());
            }
            s.model = r.model.clone();
        }
        match (r.kind.as_str(), r.role.as_str()) {
            ("text", "user") => {
                s.messages.user += 1;
                if s.title.is_empty() {
                    s.title = title_of(&r.text);
                }
            }
            ("text", "assistant") => s.messages.assistant += 1,
            ("tool_call", _) => {
                s.tool_calls += 1;
                if let Some(p) = edited_path(&r.tool_name, &r.args) {
                    files.insert(p);
                }
            }
            ("tool_result", _) => s.tool_results += 1,
            ("compaction", _) => s.compactions += 1,
            _ => {}
        }
        if let Some(u) = r.usage {
            s.responses += 1;
            s.usage += u;
            let key = if r.model.is_empty() {
                "unknown"
            } else {
                r.model.as_str()
            };
            *s.usage_by_model.entry(key.to_string()).or_default() += u;
            if let Some(day) = r.ts.get(..10) {
                *s.usage_by_day.entry(day.to_string()).or_default() += u;
                *s.usage_by_day_model
                    .entry(day.to_string())
                    .or_default()
                    .entry(key.to_string())
                    .or_default() += u;
            }
        }
    }
    s.models = models;
    s.files_touched = files.into_iter().collect();
    Some(s)
}

/// Group a stream into sessions, ordered by `(source, session)`.
pub fn fold_all(records: &[Canonical]) -> Vec<SessionRecord> {
    let mut groups: BTreeMap<(&str, &str), Vec<&Canonical>> = BTreeMap::new();
    for r in records {
        if r.session.is_empty() || r.source.is_empty() {
            continue;
        }
        groups.entry((&r.source, &r.session)).or_default().push(r);
    }
    groups.values().filter_map(|g| fold(g)).collect()
}

/// The first non-empty line, cut to 120 characters, then redacted. Cut first, so the redactor
/// never sees (and a span never straddles) a megabyte pasted into a prompt.
fn title_of(text: &str) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    let cut: String = line.chars().take(120).collect();
    if cut.is_empty() {
        return cut;
    }
    crate::privacy::redact_text(&cut)
}
