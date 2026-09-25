//! `counting` — a pure-observer hook. Increments atomic counters on
//! every `before`/`after` call, grouped by the fired `HookPoint` and
//! phase. No payload mutation, no I/O — the simplest possible hook
//! shape, alongside `AuditLog` (side-effecting: writes to a file) and
//! `RedactPii` (transforming: rewrites the payload).
//!
//! Use this for `/metrics` endpoints, in-memory telemetry tables, or
//! any "count how often each point fires in each phase" workload.

use crate::hooks::{Hook, HookContext, HookError};
use serde::Serialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

/// Distinguishes the two phases. Stable serialization for downstream
/// consumers — changing the string is breaking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HookEvent {
    Before,
    After,
}

impl HookEvent {
    #[allow(dead_code)]
    fn as_str(self) -> &'static str {
        // Test/debug helper. The serialization path uses the derived
        // Serialize; this exists for ergonomic log messages / explicit
        // string construction in tests.
        match self {
            HookEvent::Before => "before",
            HookEvent::After => "after",
        }
    }
}

/// One counter cell: the (point label, phase) pair and its cumulative
/// count. Stable JSON shape — adding fields is fine, renaming is
/// breaking.
#[derive(Debug, Clone, Serialize)]
pub struct Counter {
    pub point: String,
    pub phase: HookEvent,
    pub count: u64,
}

/// The hook. Wraps an inner `Counters` (separately cloneable so a
/// service can read the numbers from elsewhere — a `/metrics`
/// handler, a tracing exporter, etc.).
pub struct Counting {
    inner: Counters,
}

impl Default for Counting {
    fn default() -> Self {
        Self::new()
    }
}

impl Counting {
    pub fn new() -> Self {
        Self {
            inner: Counters::new(),
        }
    }

    /// Hand the `Counters` handle out to a caller. Cheap clone
    /// (Arc-like).
    pub fn counters(&self) -> Counters {
        self.inner.clone()
    }
}

impl Hook for Counting {
    fn name(&self) -> &'static str {
        "counting"
    }
    fn before(&self, ctx: &mut HookContext) -> Result<(), HookError> {
        self.inner.bump(&ctx.point.label(), HookEvent::Before);
        Ok(())
    }
    fn after(&self, ctx: &mut HookContext) -> Result<(), HookError> {
        self.inner.bump(&ctx.point.label(), HookEvent::After);
        Ok(())
    }
}

/// A separately-cloneable handle to the counter map. Behind an
/// `RwLock<HashMap>` so `Hook::before`/`Hook::after` can lazy-insert
/// `Custom(...)` cells. Read paths take a read lock and are fast.
#[derive(Debug, Clone)]
pub struct Counters {
    map: std::sync::Arc<RwLock<HashMap<(String, HookEvent), AtomicU64>>>,
}

impl Default for Counters {
    fn default() -> Self {
        Self::new()
    }
}

impl Counters {
    pub fn new() -> Self {
        let mut m = HashMap::new();
        // Pre-populate the five named points in both phases so a
        // snapshot returns every cell even before it has been hit.
        for p in [
            "MemoryFoldAdd",
            "TelosDecision",
            "SwitchyardRoute",
            "CalamineLift",
            "DocumentCacheHit",
        ] {
            m.insert((p.to_string(), HookEvent::Before), AtomicU64::new(0));
            m.insert((p.to_string(), HookEvent::After), AtomicU64::new(0));
        }
        Self {
            map: std::sync::Arc::new(RwLock::new(m)),
        }
    }

    fn bump(&self, point_label: &str, phase: HookEvent) {
        let key = (point_label.to_string(), phase);
        // Fast path: read lock, hit the AtomicU64.
        {
            let read = self.map.read().unwrap_or_else(|e| e.into_inner());
            if let Some(cell) = read.get(&key) {
                cell.fetch_add(1, Ordering::SeqCst);
                return;
            }
        }
        // Slow path: write lock, insert, increment.
        let mut write = self.map.write().unwrap_or_else(|e| e.into_inner());
        write
            .entry(key)
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::SeqCst);
    }

    /// Snapshot all counters, ordered (point, phase) for stable output.
    pub fn snapshot(&self) -> Vec<Counter> {
        let read = self.map.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<Counter> = read
            .iter()
            .map(|((point, phase), cell)| Counter {
                point: point.clone(),
                phase: *phase,
                count: cell.load(Ordering::SeqCst),
            })
            .collect();
        out.sort_by(|a, b| {
            a.point.cmp(&b.point).then(a.phase.cmp(&b.phase))
        });
        out
    }

    /// Read a single (point, phase) counter. Returns 0 for unknown
    /// points that haven't fired yet.
    pub fn count(&self, point: &str, phase: HookEvent) -> u64 {
        let read = self.map.read().unwrap_or_else(|e| e.into_inner());
        read.get(&(point.to_string(), phase))
            .map(|c| c.load(Ordering::SeqCst))
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hooks::{HookBus, HookPoint, HookSink};
    use serde_json::json;
    use std::sync::Arc;

    #[test]
    fn counter_snapshot_serializes_to_stable_shape() {
        let c = Counter {
            point: "MemoryFoldAdd".into(),
            phase: HookEvent::Before,
            count: 7,
        };
        let s = serde_json::to_value(&c).unwrap();
        assert_eq!(s["point"], "MemoryFoldAdd");
        assert_eq!(s["phase"], "before");
        assert_eq!(s["count"], 7);
    }

    #[test]
    fn direct_before_after_increments_named_point() {
        let counting = Counting::new();
        let counters = counting.counters();

        let mut ctx = crate::hooks::HookContext::new(
            HookPoint::MemoryFoldAdd,
            serde_json::Value::Null,
            "test",
        );
        counting.before(&mut ctx).unwrap();
        counting.before(&mut ctx).unwrap();
        counting.after(&mut ctx).unwrap();

        assert_eq!(counters.count("MemoryFoldAdd", HookEvent::Before), 2);
        assert_eq!(counters.count("MemoryFoldAdd", HookEvent::After), 1);
        // Untouched named points are zero.
        assert_eq!(counters.count("TelosDecision", HookEvent::Before), 0);
    }

    #[test]
    fn custom_point_inserts_lazily_and_increments() {
        let counters = Counters::new();
        counters.bump("Custom(my_point)", HookEvent::Before);
        counters.bump("Custom(my_point)", HookEvent::Before);
        counters.bump("Custom(my_point)", HookEvent::After);

        let snap = counters.snapshot();
        let my = snap
            .iter()
            .find(|c| c.point == "Custom(my_point)" && c.phase == HookEvent::Before)
            .unwrap();
        assert_eq!(my.count, 2);
        let my_after = snap
            .iter()
            .find(|c| c.point == "Custom(my_point)" && c.phase == HookEvent::After)
            .unwrap();
        assert_eq!(my_after.count, 1);
    }

    #[test]
    fn bus_wired_counting_records_via_fire_before_and_after() {
        // End-to-end: register Counting on a real bus, fire once on
        // each of three different points, assert the per-(point,
        // phase) counts.
        let counting = Counting::new();
        let counters = counting.counters();

        let mut bus = HookBus::with_actor(HookSink::BlackHole, "test");
        bus.register(Arc::new(counting));

        bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        bus.fire_after(HookPoint::MemoryFoldAdd, json!({}));

        bus.fire_before(HookPoint::TelosDecision, json!({}));
        bus.fire_after(HookPoint::TelosDecision, json!({}));

        // SwitchyardRoute is fired through the bus's hook chain but
        // not by this test — verify it's still zero.
        assert_eq!(
            counters.count("MemoryFoldAdd", HookEvent::Before),
            2,
            "MemoryFoldAdd::before fired twice",
        );
        assert_eq!(
            counters.count("MemoryFoldAdd", HookEvent::After),
            1,
            "MemoryFoldAdd::after fired once",
        );
        assert_eq!(counters.count("TelosDecision", HookEvent::Before), 1);
        assert_eq!(counters.count("TelosDecision", HookEvent::After), 1);
        assert_eq!(
            counters.count("SwitchyardRoute", HookEvent::Before),
            0,
            "untouched points stay zero",
        );
    }

    #[test]
    fn snapshot_is_sorted_for_stable_output() {
        let counters = Counters::new();
        counters.bump("MemoryFoldAdd", HookEvent::Before);
        counters.bump("MemoryFoldAdd", HookEvent::After);
        counters.bump("CalamineLift", HookEvent::Before);

        let snap = counters.snapshot();
        // Find indices in the sorted output: ascending by point,
        // then by phase (after before — Before < After in the enum's
        // declaration order, so it sorts first).
        let mfb = snap
            .iter()
            .position(|c| c.point == "MemoryFoldAdd" && c.phase == HookEvent::Before)
            .unwrap();
        let mfa = snap
            .iter()
            .position(|c| c.point == "MemoryFoldAdd" && c.phase == HookEvent::After)
            .unwrap();
        assert!(mfb < mfa, "before sorts before after for same point");
        // CalamineLift < MemoryFoldAdd alphabetically, so it lands
        // earlier in the sorted output.
        let cb = snap
            .iter()
            .position(|c| c.point == "CalamineLift" && c.phase == HookEvent::Before)
            .unwrap();
        assert!(cb < mfb, "CalamineLift < MemoryFoldAdd alphabetically");
    }
}
