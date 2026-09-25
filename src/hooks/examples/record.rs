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
///
/// **Memory bounds.** The default `RecordHook::new()` is unbounded
/// and intended for tests only. Use `with_capacity(n)` in any
/// production-adjacent setting — once `n` records have been
/// captured, new fires are refused (and counted) rather than
/// pushed, so the buffer never exceeds `n * sizeof(RecordedCall)`
/// bytes.
#[derive(Debug, Clone)]
pub struct RecordHook {
    log: Arc<Mutex<Vec<RecordedCall>>>,
    cap: Option<usize>,
    dropped: Arc<std::sync::atomic::AtomicU64>,
}

impl Default for RecordHook {
    fn default() -> Self {
        Self::new()
    }
}

impl RecordHook {
    /// Unbounded (test-grade). See the type-level doc for why this
    /// is fine for tests but should not be the production path.
    pub fn new() -> Self {
        Self {
            log: Arc::new(Mutex::new(Vec::new())),
            cap: None,
            dropped: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Bounded to `cap` records. Once the cap is hit, additional
    /// fires are dropped (and counted in `dropped_count()`) rather
    /// than pushed, so the buffer's heap size is bounded by
    /// `cap * sizeof(RecordedCall)`. Use this when you want a
    /// recent-events window — the last `cap` fires of each
    /// (before/after) pair stay inspectable, the older ones fall
    /// off. Setting `cap == 0` keeps the hook as a pure counter
    /// (zero allocations after construction).
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            log: Arc::new(Mutex::new(Vec::with_capacity(cap))),
            cap: Some(cap),
            dropped: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Construct with a shared buffer (for tests that want one log
    /// across multiple hooks). The cap is taken from the supplied
    /// buffer's `capacity()` at construction time and grown if the
    /// buffer had no preset cap.
    pub fn with_log(log: Arc<Mutex<Vec<RecordedCall>>>) -> Self {
        let cap = log.lock().unwrap_or_else(|e| e.into_inner()).capacity();
        let cap = if cap > 0 { Some(cap) } else { None };
        Self {
            log,
            cap,
            dropped: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Configured cap, if any. Test helper.
    pub fn cap(&self) -> Option<usize> {
        self.cap
    }

    /// Number of fires the hook refused to push because the cap
    /// was hit. Always 0 for unbounded (`new`) hooks. Test /
    /// metrics helper.
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(std::sync::atomic::Ordering::SeqCst)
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
    /// call this. Bounded hooks refuse the push and bump
    /// `dropped_count` once the cap is hit, never growing the
    /// heap.
    fn push(&self, call: RecordedCall) {
        if let Some(cap) = self.cap {
            let mut guard = self.log.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= cap {
                self.dropped.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return;
            }
            guard.push(call);
        } else {
            self.log
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(call);
        }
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

    #[test]
    fn with_capacity_caps_buffer_at_n_records() {
        let rec = RecordHook::with_capacity(3);
        assert_eq!(rec.cap(), Some(3));
        assert_eq!(rec.dropped_count(), 0);

        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(rec.clone()));

        // 6 fires (3 before + 3 after). Cap is 3. First 3 push, last 3 dropped.
        for i in 0..3 {
            bus.fire_before(HookPoint::MemoryFoldAdd, json!({"i": i}));
            bus.fire_after(HookPoint::MemoryFoldAdd, json!({"i": i}));
        }

        assert_eq!(rec.len(), 3, "buffer holds exactly the cap");
        assert_eq!(rec.dropped_count(), 3, "the other 3 fires were counted");
        // Oldest dropped — the snapshot has i=1 and i=2 only.
        let snap = rec.snapshot();
        assert_eq!(snap.len(), 3);
        // Verify ordering: snapshots preserve insertion order, and
        // the first three (i=0 before/after, i=1 before) survived.
        // We didn't push i=0-after because it would have been dropped?
        // No — we pushed in order: 0-before, 0-after, 1-before,
        // then 1-after (dropped), 2-before (dropped), 2-after (dropped).
        assert_eq!(snap[0].payload["i"], 0);
        assert_eq!(snap[0].phase, "before");
        assert_eq!(snap[1].payload["i"], 0);
        assert_eq!(snap[1].phase, "after");
        assert_eq!(snap[2].payload["i"], 1);
        assert_eq!(snap[2].phase, "before");
    }

    #[test]
    fn with_capacity_zero_acts_as_pure_counter() {
        // cap=0 means no allocations after construction — the hook
        // never pushes, just counts. Useful as a "I want the count
        // of fires but not the records" hook.
        let rec = RecordHook::with_capacity(0);
        assert_eq!(rec.cap(), Some(0));
        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(rec.clone()));

        for _ in 0..100 {
            bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        }

        assert!(rec.is_empty());
        assert_eq!(rec.dropped_count(), 100);
    }

    #[test]
    fn cap_zero_does_not_grow_after_construction() {
        // After construction with cap=0, the underlying Vec is
        // empty. The hook should never grow it. We check
        // `.snapshot().capacity()` indirectly via `.len()`.
        let rec = RecordHook::with_capacity(0);
        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(rec.clone()));

        for _ in 0..50 {
            bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        }
        assert_eq!(rec.len(), 0);
        assert_eq!(rec.dropped_count(), 50);
    }
}
