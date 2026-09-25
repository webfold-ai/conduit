//! `record` — a recording-only hook. Captures every fired record
//! into an in-memory `Vec` that a test (or a debug screen) can
//! read. No payload mutation, no I/O beyond an Arc-shared `Mutex`.
//!
//! This is the fourth reference hook pattern, after `RedactPii`
//! (transformer), `AuditLog` (side-effecting), and `Counting`
//! (observer). A recording hook is a side-effecting I/O on in-memory
//! state, which fits its own slot: it's the practical answer to "I
//! want to inspect what the bus did, in-process, without parsing
//! the JSONL sink." Tests use it to assert on the exact records the
//! bus produced (rather than re-deriving them from a sink parse).
//!
//! `RecordedCall` carries the phase, point label, actor, timestamp,
//! and the post-mutation payload. The full `HookRecord` (which also
//! has `hook_names` and `failed_hooks`) is the bus's domain —
//! `RecordHook` knows only what the hook contract hands it.

use crate::hooks::{Hook, HookContext, HookError};
use serde::Serialize;
use serde_json::Value;
use std::sync::{Arc, Mutex};

/// One captured call. Stable JSON serialization for tests that
/// assert on the `Record::snapshot()` shape.
#[derive(Debug, Clone, Serialize)]
pub struct RecordedCall {
    pub phase: &'static str,
    pub point: String,
    pub actor: String,
    pub ts_unix_ms: i64,
    pub payload: Value,
}

impl RecordedCall {
    pub fn from(phase: &'static str, ctx: &HookContext) -> Self {
        Self {
            phase,
            point: ctx.point.label(),
            actor: ctx.actor.clone(),
            ts_unix_ms: ctx.ts_unix_ms,
            payload: ctx.payload.clone(),
        }
    }
}

/// The hook. The buffer is `Arc<Mutex<Vec<_>>>` so multiple
/// `RecordHook` instances can share a single backing store (useful
/// in tests that want one shared log across multiple buses).
#[derive(Debug, Clone)]
pub struct RecordHook {
    log: Arc<Mutex<Vec<RecordedCall>>>,
}

impl Default for RecordHook {
    fn default() -> Self {
        Self::new()
    }
}

impl RecordHook {
    pub fn new() -> Self {
        Self {
            log: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Construct with a shared buffer (for tests that want one log
    /// across multiple hooks).
    pub fn with_log(log: Arc<Mutex<Vec<RecordedCall>>>) -> Self {
        Self { log }
    }

    /// Snapshot the current record list. Cloned, so further fires
    /// don't mutate the returned list.
    pub fn snapshot(&self) -> Vec<RecordedCall> {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Number of captured calls so far. Test helper.
    pub fn len(&self) -> usize {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// True when no calls have been captured. Test helper.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clear the captured log. Test helper.
    pub fn clear(&self) {
        self.log.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    /// Push one call. Internal use; `Hook::before`/`Hook::after`
    /// call this.
    fn push(&self, call: RecordedCall) {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(call);
    }
}

impl Hook for RecordHook {
    fn name(&self) -> &'static str {
        "record"
    }
    fn before(&self, ctx: &mut HookContext) -> Result<(), HookError> {
        self.push(RecordedCall::from("before", ctx));
        Ok(())
    }
    fn after(&self, ctx: &mut HookContext) -> Result<(), HookError> {
        self.push(RecordedCall::from("after", ctx));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hooks::{HookBus, HookPoint, HookSink};
    use serde_json::json;
    use std::sync::Arc;

    #[test]
    fn record_hook_captures_each_fire_with_phase() {
        let rec = RecordHook::new();
        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(rec.clone()));

        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"k": 1}));
        bus.fire_after(HookPoint::MemoryFoldAdd, json!({"k": 2}));

        let snap = rec.snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0].phase, "before");
        assert_eq!(snap[0].point, "MemoryFoldAdd");
        assert_eq!(snap[0].actor, "test");
        assert_eq!(snap[0].payload["k"], 1);
        assert_eq!(snap[1].phase, "after");
        assert_eq!(snap[1].payload["k"], 2);
    }

    #[test]
    fn record_hook_captures_post_mutation_payload() {
        // When a transformer hook (here: a one-off test hook that
        // mutates the payload) ran before RecordHook in registration
        // order, the captured payload already reflects the mutation.
        struct AddField;
        impl Hook for AddField {
            fn name(&self) -> &'static str {
                "add_field"
            }
            fn before(&self, ctx: &mut HookContext) -> Result<(), HookError> {
                if let Value::Object(ref mut m) = ctx.payload {
                    m.insert("added".into(), Value::Bool(true));
                }
                Ok(())
            }
            fn after(&self, _ctx: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
        }

        let rec = RecordHook::new();
        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(AddField)); // runs first
        bus.register(Arc::new(rec.clone())); // then captures the mutated form

        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"k": 1}));

        let snap = rec.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].payload["added"], true);
        assert_eq!(snap[0].payload["k"], 1);
    }

    #[test]
    fn shared_log_across_multiple_record_hooks() {
        // Two `RecordHook`s on the same bus share a buffer when
        // constructed via `with_log`.
        let log = Arc::new(Mutex::new(Vec::<RecordedCall>::new()));
        let rec_a = RecordHook::with_log(log.clone());
        let rec_b = RecordHook::with_log(log.clone());

        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(rec_a));
        bus.register(Arc::new(rec_b));

        bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));

        // Both hooks ran, both pushed into the shared buffer.
        // (One before-record from rec_a, then one before-record from rec_b.)
        assert_eq!(log.lock().unwrap().len(), 2);
    }

    #[test]
    fn clear_resets_the_log() {
        let rec = RecordHook::new();
        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(rec.clone()));

        bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        assert_eq!(rec.len(), 2);
        rec.clear();
        assert!(rec.is_empty());
    }

    #[test]
    fn ts_unix_ms_is_set_on_every_record() {
        let rec = RecordHook::new();
        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(rec.clone()));

        let before_ts = chrono::Utc::now().timestamp_millis();
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        bus.fire_after(HookPoint::MemoryFoldAdd, json!({}));
        let after_ts = chrono::Utc::now().timestamp_millis();

        let snap = rec.snapshot();
        assert!(snap[0].ts_unix_ms >= before_ts && snap[0].ts_unix_ms <= after_ts);
        assert!(snap[1].ts_unix_ms >= before_ts && snap[1].ts_unix_ms <= after_ts);
    }
}
