//! Files for `webfold push usage|sessions` (webfold-ai/webfold, `docs/auth/device-flow.md`), cut from the local session record.
//!
//! This module only WRITES what the user may later push; it sends nothing and holds no credential. Sending, the platform sign-in
//! (`webfold auth login`), the sync switch (off by default) and the dry run belong to `webfold` alone (one home per capability).
//!
//! * usage: counts per UTC day, source (the agent harness) and model, with cost in millionths of a dollar from the local price
//!   table. No prompts, no paths.
//! * sessions: id, agent, model, times, message and token counts, a SHA-256 of the working directory (never the path), and one
//!   checkpoint per commit labelled `commit <7 hex>`. The title and the commit subjects are CONTENT: included only with
//!   `with_content`, and the platform still refuses them unless the user enabled content sync for the device.

use serde_json::{json, Value};

use super::pricing;
use super::store::State;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn sha256_hex(s: &str) -> String {
    hex(&hashtrinity::crypto::sha256(s.as_bytes()))
}

fn since_day(since: Option<&str>) -> Option<&str> {
    since.map(|t| t.get(..10).unwrap_or(t))
}

/// `{"entries":[{day,agent,model,input_tokens,output_tokens,cached_tokens,cost_micros}]}` for days on or after `since`.
pub fn usage(state: &State, since: Option<&str>) -> Value {
    use std::collections::BTreeMap;
    let mut rows: BTreeMap<(String, String, String), (u64, u64, u64, f64)> = BTreeMap::new();
    for s in state.sessions.values() {
        for (day, models) in &s.usage_by_day_model {
            if since_day(since).is_some_and(|t| day.as_str() < t) {
                continue;
            }
            for (model, u) in models {
                let r = rows
                    .entry((day.clone(), s.source.clone(), model.clone()))
                    .or_default();
                r.0 += u.input;
                r.1 += u.output + u.reasoning;
                r.2 += u.cache_read + u.cache_write;
                r.3 += pricing::cost(model, u).unwrap_or(0.0);
            }
        }
    }
    let entries: Vec<Value> = rows
        .into_iter()
        .map(|((day, agent, model), (i, o, c, usd))| {
            json!({ "day": day, "agent": agent, "model": model, "input_tokens": i, "output_tokens": o,
                    "cached_tokens": c, "cost_micros": (usd * 1_000_000.0).round() as u64 })
        })
        .collect();
    json!({ "entries": entries })
}

/// `{"sessions":[…]}` for sessions whose last activity is on or after `since`.
pub fn sessions(state: &State, since: Option<&str>, with_content: bool) -> Value {
    let mut out: Vec<Value> = Vec::new();
    for s in state.sessions.values() {
        if since_day(since).is_some_and(|t| s.day() < t) {
            continue;
        }
        let cps: Vec<Value> = state
            .checkpoints
            .get(&s.id)
            .into_iter()
            .flatten()
            .map(|c| {
                let mut v = json!({ "at": c.committed_at, "label": format!("commit {}", c.commit.get(..7).unwrap_or(&c.commit)) });
                if with_content && !c.subject.is_empty() {
                    v["summary"] = json!(c.subject);
                }
                v
            })
            .collect();
        let tokens = s.usage.input + s.usage.output + s.usage.reasoning;
        let mut v = json!({
            "id": s.id, "agent": s.source, "started_at": s.started_at, "ended_at": s.last_activity_at,
            "turns": s.messages.user + s.messages.assistant, "tokens": tokens, "checkpoints": cps,
        });
        if !s.model.is_empty() {
            v["model"] = json!(s.model);
        }
        let place = if s.attrs.project.is_empty() {
            &s.cwd
        } else {
            &s.attrs.project
        };
        if !place.is_empty() {
            v["project_hash"] = json!(sha256_hex(place));
        }
        if with_content && !s.title.is_empty() {
            v["title"] = json!(s.title);
        }
        out.push(v);
    }
    json!({ "sessions": out })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sessions::canonical::Usage;
    use crate::sessions::checkpoint::Checkpoint;
    use crate::sessions::fold::{Attrs, Messages, SessionRecord};
    use std::collections::BTreeMap;

    fn rec() -> SessionRecord {
        let u = Usage {
            input: 100,
            output: 40,
            cache_read: 7,
            cache_write: 3,
            reasoning: 5,
        };
        SessionRecord {
            id: "pi:s1".into(),
            source: "pi".into(),
            session: "s1".into(),
            source_path: "/home/alice/.pi/secret-path.jsonl".into(),
            title: "fix the login bug".into(),
            cwd: "/home/alice/work/app".into(),
            branch: "main".into(),
            models: vec!["claude-sonnet-4-5".into()],
            model: "claude-sonnet-4-5".into(),
            started_at: "2026-11-28T01:00:00Z".into(),
            last_activity_at: "2026-11-28T02:00:00Z".into(),
            messages: Messages {
                user: 3,
                assistant: 4,
            },
            tool_calls: 9,
            tool_results: 9,
            compactions: 0,
            files_touched: vec!["/home/alice/work/app/src/secret.rs".into()],
            responses: 4,
            usage: u,
            usage_by_model: BTreeMap::from([("claude-sonnet-4-5".to_string(), u)]),
            usage_by_day: BTreeMap::from([("2026-11-28".to_string(), u)]),
            usage_by_day_model: BTreeMap::from([(
                "2026-11-28".to_string(),
                BTreeMap::from([("claude-sonnet-4-5".to_string(), u)]),
            )]),
            attrs: Attrs::default(),
        }
    }

    fn state() -> State {
        let mut st = State::default();
        let r = rec();
        st.checkpoints.insert(
            r.id.clone(),
            vec![Checkpoint {
                commit: "abcdef0123456789".into(),
                committed_at: "2026-11-28T01:30:00Z".into(),
                subject: "rotate the api key sk-live-123".into(),
                agent: "pi".into(),
                files: 1,
                insertions: 2,
                deletions: 0,
            }],
        );
        st.sessions.insert(r.id.clone(), r);
        st
    }

    #[test]
    fn usage_is_counts_only_and_filters_by_day() {
        let v = usage(&state(), None);
        let e = &v["entries"][0];
        assert_eq!(e["day"], "2026-11-28");
        assert_eq!(e["agent"], "pi");
        assert_eq!(e["input_tokens"], 100);
        assert_eq!(e["output_tokens"], 45, "output plus reasoning");
        assert_eq!(e["cached_tokens"], 10);
        assert!(usage(&state(), Some("2026-11-29"))["entries"]
            .as_array()
            .unwrap()
            .is_empty());
        let text = v.to_string();
        assert!(!text.contains("login") && !text.contains("/home"), "{text}");
    }

    #[test]
    fn sessions_default_to_metadata_without_titles_paths_or_commit_subjects() {
        let v = sessions(&state(), None, false);
        let text = v.to_string();
        let s = &v["sessions"][0];
        assert_eq!(s["turns"], 7);
        assert_eq!(s["checkpoints"][0]["label"], "commit abcdef0");
        assert_eq!(s["project_hash"].as_str().unwrap().len(), 64);
        for leak in ["login", "/home/alice", "secret", "sk-live", "main"] {
            assert!(!text.contains(leak), "{leak} leaked: {text}");
        }
        assert!(s.get("title").is_none() && s["checkpoints"][0].get("summary").is_none());
    }

    #[test]
    fn content_only_with_the_explicit_switch() {
        let v = sessions(&state(), None, true);
        assert_eq!(v["sessions"][0]["title"], "fix the login bug");
        assert!(v["sessions"][0]["checkpoints"][0]["summary"]
            .as_str()
            .unwrap()
            .contains("rotate"));
    }
}
