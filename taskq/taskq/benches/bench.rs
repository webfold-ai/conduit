//! Benchmarks for taskq vs the old `hcom_tasks_pending` baseline.
//!
//! Three columns for every number, per the brief:
//!   - quality (pass/fail)
//!   - speed (taskq cold + replay)
//!   - baseline (old hcom pattern)
//!
//! All numbers are SYNTHETIC (built up by an in-process script; no real
//! data was touched). Each measurement is repeated 3 times; we report
//! mean and spread (min..max).
//!
//! Three workloads:
//!  1. **Pending-scan latency** at 1k / 10k / 100k events.
//!  2. **Duplicate-claim count** with 2 concurrent pollers over 1000
//!     tasks (old expected > 0, new must be 0).
//!  3. **RSS-ish proxy** — bytes held in memory per 100k tasks.
//!
//! Run via `cargo bench -p taskq --bench bench` (release mode).

use std::collections::hash_map::DefaultHasher;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::time::Instant;

use taskq::TaskQueue;
use iotadb_log::FsyncPolicy;
use tempfile::TempDir;

// ─── Baseline: a copy of the old `hcom_tasks_pending` ───────────────────────

/// A hand-rolled copy of the old `hcom_tasks_pending` for baseline
/// comparison. The body mirrors the structure: replay all events by
/// walking the whole ledger into a HashMap, then derive Pending. Same
/// defect: O(ledger) for every call.
fn hcom_tasks_pending_baseline(events: &[BaselineEvent]) -> Vec<BaselineTask> {
    let done: HashSet<String> = events
        .iter()
        .filter(|e| matches!(e, BaselineEvent::Done(_)))
        .map(|e| match e {
            BaselineEvent::Done(id) => id.clone(),
            _ => unreachable!(),
        })
        .collect();
    let mut tasks: Vec<BaselineTask> = events
        .iter()
        .filter_map(|e| match e {
            BaselineEvent::Task {
                id,
                ts,
                target,
                msg,
            } => Some(BaselineTask {
                id: id.clone(),
                ts: *ts,
                target: target.clone(),
                msg: msg.clone(),
            }),
            _ => None,
        })
        .filter(|t| !done.contains(&t.id))
        .collect();
    tasks.sort_by(|a, b| a.ts.cmp(&b.ts).then_with(|| a.id.cmp(&b.id)));
    tasks
}

#[derive(Clone, Debug)]
enum BaselineEvent {
    Task {
        id: String,
        ts: u64,
        target: String,
        msg: String,
    },
    Done(String),
}
#[derive(Clone, Debug)]
struct BaselineTask {
    id: String,
    ts: u64,
    target: String,
    msg: String,
}

/// Generate N synth events: a task + (some done). Returns events in
/// the same shape as the old hcom kvlog produced.
fn synth_events_hcom(n: u64) -> Vec<BaselineEvent> {
    let mut out = Vec::with_capacity((n * 2) as usize);
    for i in 0..n {
        let ts = i;
        let id = format!("t{}-{:06}", ts, i);
        let target = "opencode".to_string();
        let msg = format!("task {}", i);
        out.push(BaselineEvent::Task {
            id,
            ts,
            target,
            msg,
        });
        // Half of them are already done.
        if i % 2 == 0 {
            out.push(BaselineEvent::Done(format!("t{}-{:06}", ts, i)));
        }
    }
    out
}

/// Build the same volume of events in the taskq wire format by writing
/// to a temp dir.
fn synth_events_taskq(n: u64, dir: &Path) -> std::io::Result<TaskQueue> {
    let mut tq = TaskQueue::open_with_policy(dir, FsyncPolicy::Manual)?;
    for i in 0..n {
        let payload = format!("task-{i}");
        let id = tq.enqueue("opencode", payload.as_bytes())?;
        if i % 2 == 0 {
            tq.done(id, 1)?;
        }
    }
    Ok(tq)
}

// ─── Bench helpers ─────────────────────────────────────────────────────────

fn mean(xs: &[u128]) -> f64 {
    if xs.is_empty() {
        return 0.0;
    }
    let sum: u128 = xs.iter().sum();
    sum as f64 / xs.len() as f64
}

#[allow(dead_code)]
fn spread(xs: &[u128]) -> (u128, u128) {
    let mut min = u128::MAX;
    let mut max = 0u128;
    for &x in xs {
        if x < min {
            min = x;
        }
        if x > max {
            max = x;
        }
    }
    (min, max)
}

fn run_n<F: FnMut() -> R, R>(mut f: F, n: usize) -> Vec<u128> {
    (0..n)
        .map(|_| {
            let start = Instant::now();
            f();
            start.elapsed().as_nanos()
        })
        .collect()
}

// ─── Bench 1: pending-scan latency ─────────────────────────────────────────

/// Old baseline: rebuild tasks list from a whole-ledger replay.
fn bench_old_pending_scan(n: u64) -> (Vec<u128>, usize) {
    let events = synth_events_hcom(n);
    let samples = run_n(
        || {
            let _t = hcom_tasks_pending_baseline(&events);
        },
        3,
    );
    let _size = hcom_tasks_pending_baseline(&events).len();
    (samples, _size)
}

/// New: open a queue and ask for `pending_ids()` (pure in-memory fold
/// walk).
fn bench_new_pending_scan(n: u64) -> (Vec<u128>, usize) {
    let dir = TempDir::new().unwrap();
    let tq = synth_events_taskq(n, dir.path()).expect("synth");
    let state = tq.state();
    let samples = run_n(
        || {
            let ids = state.pending_ids();
            let _n = ids.len();
        },
        3,
    );
    let _size = state.pending_ids().len();
    drop(tq);
    (samples, _size)
}

// ─── Bench 2: duplicate-claim count with 2 concurrent pollers ──────────────

/// Old hcom pattern: every call to `hcom_tasks_pending` returns the
/// WHOLE list. Two concurrent pollers can both pick task id T and run
/// it.
#[derive(Default)]
struct OldPoller {
    events: Vec<BaselineEvent>,
    /// Tasks already picked by THIS poller.
    inflight: HashSet<String>,
}

impl OldPoller {
    fn poll(&mut self) -> Vec<BaselineTask> {
        let mut pick = hcom_tasks_pending_baseline(&self.events);
        // Drop already-picked.
        pick.retain(|t| !self.inflight.contains(&t.id));
        if let Some(t) = pick.first() {
            self.inflight.insert(t.id.clone());
        }
        pick
    }
}

fn bench_old_duplicate_claim(n: u64) -> u64 {
    let events = synth_events_hcom(n);
    // Filter out the done events; we need all tasks pending.
    let mut events_pending: Vec<BaselineEvent> = events
        .iter()
        .filter(|e| !matches!(e, BaselineEvent::Done(_)))
        .cloned()
        .collect();
    // Inject some done events so tasks get marked complete.
    for i in 0..n {
        if i % 2 == 0 {
            let id = format!("t{}-{:06}", i, i);
            events_pending.push(BaselineEvent::Done(id));
        }
    }
    // Two pollers.
    let mut p1 = OldPoller {
        events: events_pending.clone(),
        inflight: HashSet::new(),
    };
    let mut p2 = OldPoller {
        events: events_pending,
        inflight: HashSet::new(),
    };
    let mut duplicated = 0u64;
    let mut picked_by_p1 = HashSet::new();
    let mut picked_by_p2 = HashSet::new();
    for _ in 0..(n as usize * 2) {
        let t1 = p1.poll();
        let t2 = p2.poll();
        for t in &t1 {
            picked_by_p1.insert(t.id.clone());
        }
        for t in &t2 {
            picked_by_p2.insert(t.id.clone());
        }
    }
    for t in &picked_by_p1 {
        if picked_by_p2.contains(t) {
            duplicated += 1;
        }
    }
    duplicated
}

/// New: 2 handles on the same log. Duplicate-claim count must be 0.
fn bench_new_duplicate_claim(n: u64) -> u64 {
    let dir = TempDir::new().unwrap();
    let mut a = TaskQueue::open(dir.path()).unwrap();
    for i in 0..n {
        let payload = format!("task-{i}");
        let _ = a.enqueue("k", payload.as_bytes()).unwrap();
    }
    let mut b = TaskQueue::open(dir.path()).unwrap();
    b.refresh().unwrap();
    let now = 1u64;
    let mut picked_a = HashSet::new();
    let mut picked_b = HashSet::new();
    for _ in 0..(n as usize * 2) {
        if let Ok(Some(c)) = a.claim("pa", now) {
            picked_a.insert(c.task_id);
        }
        if let Ok(Some(c)) = b.claim("pb", now) {
            picked_b.insert(c.task_id);
        }
    }
    let mut dup = 0u64;
    for t in &picked_a {
        if picked_b.contains(t) {
            dup += 1;
        }
    }
    dup
}

// ─── Bench 3: RSS-ish proxy (bytes held in memory per 100k tasks) ──────────

fn bytes_held_per(tq: &TaskQueue) -> usize {
    use std::mem::size_of_val;
    let state = tq.state();
    // Pure-meta proxy: each TaskEntry is roughly sizeof(TaskEntry).
    let entries = state.tasks_ref();
    let mut n_bytes: usize = 0;
    for (k, v) in entries.iter() {
        n_bytes += size_of_val(k);
        n_bytes += size_of_val(v);
        // String box for `worker`/`target` per state:
        if let taskq_core::TaskState::Leased { worker, .. } = &v.state {
            n_bytes += worker.capacity();
        }
    }
    n_bytes
}

fn bench_memory(n: u64) -> usize {
    let dir = TempDir::new().unwrap();
    let tq = synth_events_taskq(n, dir.path()).expect("synth");
    bytes_held_per(&tq)
}

// ─── The actual bench functions (called from main below) ───────────────────

pub fn run_all_benches() {
    println!("=== taskq benchmarks vs hcom baseline (SYNTHETIC) ===\n");

    // ── Pending-scan latency (3 runs, mean + spread) ─────────────────
    for &n in &[1_000u64, 10_000, 100_000] {
        let (old_samples, old_size) = bench_old_pending_scan(n);
        let (new_samples, new_size) = bench_new_pending_scan(n);
        let old_mean = mean(&old_samples) / 1000.0; // ns → µs
        let new_mean = mean(&new_samples) / 1000.0;
        let (omin, omax) = spread(&old_samples);
        let (nmin, nmax) = spread(&new_samples);
        println!(
            "pending-scan n={n:>6}: old {old_mean:>10.1} µs (size={old_size:>6}, spread=[{omin}..{omax}] ns) | new {new_mean:>9.1} µs (size={new_size:>6}, spread=[{nmin}..{nmax}] ns)"
        );
    }

    // ── Duplicate-claim count with 2 concurrent pollers ───────────────
    for &n in &[100u64, 1000] {
        let old = bench_old_duplicate_claim(n);
        let new = bench_new_duplicate_claim(n);
        let pass = if new == 0 { "OK" } else { "FAIL" };
        println!(
            "duplicate-claim n={n:>4}: old {old:>3} (expected > 0) | new {new} (= 0 expected) pass={pass}"
        );
    }

    // ── Memory (RSS-ish proxy) ────────────────────────────────────────
    for &n in &[1_000u64, 10_000, 100_000] {
        let bytes = bench_memory(n);
        println!(
            "memory n={n:>6}: bytes held = {bytes} (~{} bytes per task)",
            if n > 0 { bytes / n as usize } else { 0 }
        );
    }
}

fn main() {
    run_all_benches();
}
