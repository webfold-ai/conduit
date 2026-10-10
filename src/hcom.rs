//! hcom — DEPRECATED. Retired by G4 in favour of the `taskq` crate
//! at `../taskq/`. The five defects verified in the G3 brief
//! (whole-ledger replay on every call; no claim or lease; colliding
//! `t{secs}-{micros}` ids; non-stable `DefaultHasher` dedup;
//! unescaped-delimited keys; silent hex nibble drops; per-process
//! `OnceLock` invisibility) are property-checked under `taskq/tests/`.
//!
//! **Do not call any function in this module from new code.** New code
//! uses `taskq::TaskQueue` directly. This module remains in the tree
//! only as a dependency for callers that have not yet been migrated;
//! those callers will be rewritten in the follow-up to this PR.
//!
//! Migration: read the existing `conduit::hcom` ledger via
//! `taskq::compat::import_hcom_kvlog`, then switch to
//! `taskq::TaskQueue::open` on a fresh directory. See
//! `../taskq/README.md` for the migration walkthrough.
//!
//! Below: the original `hcom` body, preserved as-is. The module is
//! re-exported under the same paths so existing call sites continue to
//! compile while the migration PR is staged.
//!
//! Original module-level doc:
//
//! hcom — the append-only coordination bus: an event ledger, a task queue
//! built on top of it, and session-linking. Ported from syndesi's
//! `src/session.rs`, unchanged in behavior — every field stays a plain,
//! opaque `&str` (`session_id`/`kind`/`agent_id`/`body`). This module never
//! interprets what those strings mean; that's the caller's convention, which
//! is what makes this middleware rather than a syndesi-specific bus.
//!
//! Deliberately NOT ported: syndesi's one-time `hcom.kvlog` legacy-file
//! migration (`migrate_legacy_kvlog`) — that's ingestion of syndesi's own
//! pre-2026-08-05 history, not a generic capability. A caller with an
//! un-migrated legacy file runs that migration itself, once, before
//! switching to this module.

#![deprecated(
    since = "0.1.0",
    note = "hcom is retired; use the `taskq` crate at `../taskq/` instead. \
            Existing call sites must be migrated to `taskq::TaskQueue`; \
            the `taskq::compat::import_hcom_kvlog` helper reads legacy \
            hcom kvlogs into the new format. See ../taskq/README.md."
)]

use kleis::kvlog::Kvlog;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

/// The hcom lake directory — `$HCOM_LEDGER` or `~/.syndesi/hcom.lake`.
pub fn hcom_lake_dir() -> PathBuf {
    if let Ok(p) = std::env::var("HCOM_LEDGER") {
        return PathBuf::from(p);
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    Path::new(&home).join(".syndesi").join("hcom.lake")
}

static HCOM_LAKES: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<Kvlog>>>>> = OnceLock::new();

/// Open (or create) the persistent hcom lake for `dir` — keyed per-directory so
/// tests that point `HCOM_LEDGER` at a fresh temp dir get a fresh lake.
fn hcom_lake_for(dir: PathBuf) -> Arc<Mutex<Kvlog>> {
    let lakes = HCOM_LAKES.get_or_init(|| Mutex::new(HashMap::new()));
    let mut lakes = lakes.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(lake) = lakes.get(&dir) {
        return lake.clone();
    }
    // Use a single "hcom" kvlog collection per dir.
    let lake = Kvlog::open(&dir, "hcom").expect("open hcom kvlog");
    let lake = Arc::new(Mutex::new(lake));
    lakes.insert(dir, lake.clone());
    lake
}

/// The hcom lake for the current `HCOM_LEDGER` (or the default dir).
fn hcom_lake() -> Arc<Mutex<Kvlog>> {
    hcom_lake_for(hcom_lake_dir())
}

/// The global hcom broadcast channel — set by `set_hcom_broadcast` for a
/// caller's own SSE/websocket server. Every `append_hcom_event` pushes to
/// this channel at write time, so subscribers get events with zero polling.
static HCOM_BROADCAST: OnceLock<tokio::sync::broadcast::Sender<String>> = OnceLock::new();

/// Register a broadcast sender that receives every hcom event at write time.
/// Set once by the caller's own web/SSE server. No polling, no timer — the
/// write IS the notification.
pub fn set_hcom_broadcast(tx: tokio::sync::broadcast::Sender<String>) {
    let _ = HCOM_BROADCAST.set(tx);
}

/// Append an event to the hcom ledger — content-addressed commit, no subprocess.
/// Ref = `hcom:{session_id}|{kind}|{agent_id}|<body-hash>` (distinct per event
/// body; identical bodies dedup by construction). Value = the body.
/// Also pushes the wire line (`S\tkey\thex`) to the broadcast channel if one is
/// registered.
pub fn append_hcom_event(session_id: &str, agent_id: &str, kind: &str, body: &str) {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    body.hash(&mut h);
    let key = format!("{session_id}|{kind}|{agent_id}|{:016x}", h.finish());

    let lake_arc = hcom_lake();
    if let Ok(mut lake) = lake_arc.lock() {
        // kleis::kvlog is append-only; set() always appends, no seal needed.
        let _ = lake.set(&format!("hcom:{}", key), &hex_encode(body.as_bytes()));
    }
    let hex_val = hex_encode(body.as_bytes());
    let line = format!("S\t{key}\t{hex_val}\n");
    if let Some(tx) = HCOM_BROADCAST.get() {
        let _ = tx.send(line);
    }
}

/// Replay the hcom ledger and return all events as `(session_id, kind, agent_id, body)`.
pub fn replay_hcom() -> Vec<(String, String, String, String)> {
    let lake_arc = hcom_lake();
    let Ok(lake) = lake_arc.lock() else {
        return Vec::new();
    };
    let mut events = Vec::new();
    for kv_key in lake.keys() {
        if let Some(key) = kv_key.strip_prefix("hcom:") {
            if let Some(hex_val) = lake.get(kv_key) {
                if let Some(body_bytes) = hex_decode(hex_val) {
                    if let Ok(body) = String::from_utf8(body_bytes) {
                        let parts: Vec<&str> = key.splitn(4, '|').collect();
                        if parts.len() >= 3 {
                            events.push((
                                parts[0].to_string(), // session_id
                                parts[1].to_string(), // kind
                                parts[2].to_string(), // agent_id
                                body,
                            ));
                        }
                    }
                }
            }
        }
    }
    events
}

/// Replay just the body values for a given session_id and kind.
pub fn replay_hcom_kind(session_id: &str, kind: &str) -> Vec<String> {
    replay_hcom()
        .into_iter()
        .filter(|(sid, k, _, _)| sid == session_id && k == kind)
        .map(|(_, _, _, body)| body)
        .collect()
}

/// One queued cross-harness instruction, replayed off the hcom ledger.
#[derive(Clone, Debug, PartialEq)]
pub struct HcomTask {
    pub id: String,
    /// Unix seconds at enqueue — the queue order.
    pub ts: u64,
    /// Caller-defined target convention (e.g. `<kind>` or `<kind>:<session-id>`).
    pub target: String,
    pub msg: String,
}

/// Enqueue a task on the hcom bus. Returns the task id. `agent_id` names the
/// enqueuing surface — pure provenance, uninterpreted.
pub fn hcom_task_add(agent_id: &str, target: &str, msg: &str) -> String {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    // seconds + a sub-second discriminator so two adds in one second stay
    // distinct AND ordered; the body hash in the event key dedups exact replays.
    let id = format!("t{}-{:06}", ts.as_secs(), ts.subsec_micros());
    let body = serde_json::json!({
        "id": id,
        "ts": ts.as_secs(),
        "target": target,
        "msg": msg,
    })
    .to_string();
    append_hcom_event("fleet", agent_id, "task", &body);
    id
}

/// Mark a task done (a separate append — the ledger stays append-only).
pub fn hcom_task_done(agent_id: &str, id: &str) {
    append_hcom_event("fleet", agent_id, "task-done", id);
}

/// Record a task's execution output on the bus, readable by any surface.
pub fn hcom_task_result(agent_id: &str, id: &str, output: &str) {
    let body = serde_json::json!({ "id": id, "output": output }).to_string();
    append_hcom_event("fleet", agent_id, "task-result", &body);
}

/// Pending tasks (enqueued minus done), oldest first. `replay_hcom` is
/// unordered, so order is re-established from each task's own `ts`+id.
pub fn hcom_tasks_pending() -> Vec<HcomTask> {
    let events = replay_hcom();
    let done: std::collections::HashSet<String> = events
        .iter()
        .filter(|(sid, k, _, _)| sid == "fleet" && k == "task-done")
        .map(|(_, _, _, body)| body.clone())
        .collect();
    let mut tasks: Vec<HcomTask> = events
        .iter()
        .filter(|(sid, k, _, _)| sid == "fleet" && k == "task")
        .filter_map(|(sid, k, agent, body)| {
            let parsed: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
            // A task that fails to parse must SURFACE, not vanish. We carry a
            // stable stub id derived from the body hash so a caller can still
            // see it — dedup-by-id is meaningless without one, so this one
            // case is diagnosed on stderr rather than silently dropped.
            let id = match parsed.get("id").and_then(|v| v.as_str()) {
                Some(id) => id.to_string(),
                None => {
                    use std::hash::{Hash, Hasher};
                    let mut h = std::collections::hash_map::DefaultHasher::new();
                    body.hash(&mut h);
                    let stub_id = format!("unparseable-{:016x}", h.finish());
                    eprintln!(
                        "[hcom] surfacing unparseable task body as `{stub_id}` (sid={sid} kind={k} agent={agent}): {}",
                        if body.len() > 200 { format!("{}...", &body[..200]) } else { body.clone() }
                    );
                    stub_id
                }
            };
            if done.contains(&id) {
                return None;
            }
            Some(HcomTask {
                ts: parsed.get("ts").and_then(|v| v.as_u64()).unwrap_or(0),
                target: parsed.get("target").and_then(|v| v.as_str()).unwrap_or_default().to_string(),
                msg: parsed.get("msg").and_then(|v| v.as_str()).unwrap_or_default().to_string(),
                id,
            })
        })
        .collect();
    tasks.sort_by(|a, b| a.ts.cmp(&b.ts).then_with(|| a.id.cmp(&b.id)));
    tasks
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let bytes = (0..s.len()).step_by(2).filter_map(|i| u8::from_str_radix(&s[i..i+2.min(s.len()-i)], 16).ok()).collect();
    Some(bytes)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut out = Vec::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
    // Every byte pushed is drawn from the fixed ASCII-hex alphabet above.
    unsafe { String::from_utf8_unchecked(out) }
}

/// Process-global lock for tests that touch `HCOM_LEDGER`. The env var is
/// process-global, so concurrent tests each setting it to a different path
/// race — this serializes them at the test boundary. Not `#[cfg(test)]`:
/// this is a plain mutex guard with no test-only dependencies, and a
/// downstream crate's own tests need to call it too — a `#[cfg(test)]` item
/// in this crate would not exist when conduit is compiled as a normal
/// (non-test) dependency of that crate.
pub static HCOM_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn hcom_test_lock() -> std::sync::MutexGuard<'static, ()> {
    HCOM_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_queue_add_pending_done_roundtrip() {
        let _guard = hcom_test_lock();
        let ledger = std::env::temp_dir().join(format!("conduit-hcom-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&ledger);
        std::env::set_var("HCOM_LEDGER", &ledger);

        let id = hcom_task_add("test", "opencode", "do the thing");
        let pending = hcom_tasks_pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, id);
        assert_eq!(pending[0].target, "opencode");
        assert_eq!(pending[0].msg, "do the thing");

        hcom_task_done("test", &id);
        assert!(hcom_tasks_pending().is_empty());

        std::env::remove_var("HCOM_LEDGER");
        let _ = std::fs::remove_dir_all(&ledger);
    }

    /// Ported from syndesi's session.rs regression suite ("Defect A"): a task
    /// whose body is not parseable JSON must surface a diagnostic rather than
    /// vanish silently. The original repro was a `fleet_continue` payload
    /// that never reappeared in `hcom_tasks_pending()` because the id lookup
    /// returned `None` and the `filter_map` dropped it without trace.
    #[test]
    fn unparseable_task_body_is_not_silently_dropped() {
        let _guard = hcom_test_lock();
        let ledger = std::env::temp_dir().join(format!("conduit-hcom-bad-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&ledger);
        std::env::set_var("HCOM_LEDGER", &ledger);

        let bad_body = "this is not json at all";
        append_hcom_event("fleet", "test", "task", bad_body);

        let pending = hcom_tasks_pending();
        assert_eq!(
            pending.len(),
            1,
            "malformed task must surface, not vanish: {pending:?}"
        );
        assert!(
            pending[0].id.starts_with("unparseable-"),
            "missing id surfaces under a stub id so dedup is still possible: got `{}`",
            pending[0].id
        );
        assert_eq!(pending[0].target, "");
        assert_eq!(pending[0].msg, "");

        std::env::remove_var("HCOM_LEDGER");
        let _ = std::fs::remove_dir_all(&ledger);
    }

    /// Adapted from syndesi's session.rs regression suite ("Defect A", second
    /// arm). The original defect: syndesi's old hand-rolled field-by-field
    /// string scanner (not a real JSON parser) mistook an escaped quote
    /// inside `msg` for the string's closing quote, truncating it. Using a
    /// real JSON parser here makes that whole bug class structurally
    /// impossible — a msg containing an escaped quote just round-trips
    /// correctly, in full, rather than needing an empty-string fallback.
    #[test]
    fn msg_with_an_escaped_quote_round_trips_in_full() {
        let _guard = hcom_test_lock();
        let ledger =
            std::env::temp_dir().join(format!("conduit-hcom-partial-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&ledger);
        std::env::set_var("HCOM_LEDGER", &ledger);

        let msg = r#"starts "ok" here"#;
        let id = hcom_task_add("test", "opencode", msg);

        let pending = hcom_tasks_pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, id);
        assert_eq!(pending[0].target, "opencode");
        assert_eq!(
            pending[0].msg, msg,
            "escaped quote must survive the round trip intact"
        );

        std::env::remove_var("HCOM_LEDGER");
        let _ = std::fs::remove_dir_all(&ledger);
    }

    #[test]
    fn append_and_replay_roundtrips_a_plain_event() {
        let _guard = hcom_test_lock();
        let ledger =
            std::env::temp_dir().join(format!("conduit-hcom-test-{}", std::process::id() + 1));
        let _ = std::fs::remove_dir_all(&ledger);
        std::env::set_var("HCOM_LEDGER", &ledger);

        append_hcom_event("workspace", "syndesi", "session-link", "hello");
        let events = replay_hcom();
        assert!(events
            .iter()
            .any(|(sid, kind, agent, body)| sid == "workspace"
                && kind == "session-link"
                && agent == "syndesi"
                && body == "hello"));
        assert_eq!(
            replay_hcom_kind("workspace", "session-link"),
            vec!["hello".to_string()]
        );

        std::env::remove_var("HCOM_LEDGER");
        let _ = std::fs::remove_dir_all(&ledger);
    }
}
