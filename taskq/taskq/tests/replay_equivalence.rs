//! Q6 — replay equivalence: the state a live handle reports equals the state
//! a fresh handle rebuilds from the same log, over seeded schedules of every
//! queue operation (enqueue, claim across lease expiry, heartbeat, done, fail,
//! release, tick) driven through two handles on one directory.
//!
//! This is the property a restart relies on. It is checked through the real
//! `TaskQueue` adapter only (no fold-level shortcut): every operation goes
//! through the public API and every comparison reads `state()`.
//!
//! Q7 — enqueue ids are collision-free across handles: every `enqueue` from
//! either handle returns an id no earlier `enqueue` returned.

use std::collections::BTreeMap;
use std::path::PathBuf;

use taskq::{TaskQueue, TaskState, DEFAULT_LEASE_TICKS};

/// Test roots live under cargo's per-target scratch dir, not /tmp.
fn fresh_root(tag: &str, seed: u64) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let p = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("q6-{tag}-{seed}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

/// splitmix64 — a deterministic schedule source with no dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

type Snapshot = BTreeMap<u64, (TaskState, u64, u32)>;

fn snapshot(q: &TaskQueue) -> Snapshot {
    q.state()
        .tasks_ref()
        .iter()
        .map(|(id, e)| (*id, (e.state.clone(), e.fence, e.failures)))
        .collect()
}

/// The checker. Runs `steps` seeded operations over two handles on one
/// directory, then compares each live handle (after `refresh`) with a
/// handle freshly opened on the same log.
fn check_replay_equivalence(seed: u64, steps: usize) -> Result<(), String> {
    let root = fresh_root("real", seed);
    let mut rng = Rng(seed);
    let mut a = TaskQueue::open(&root).map_err(|e| e.to_string())?;
    let mut b = TaskQueue::open(&root).map_err(|e| e.to_string())?;
    let mut now: u64 = 1;
    let mut ids_seen: Vec<u64> = Vec::new();
    // Leases each handle believes it holds: (task_id, fence).
    let mut held: Vec<(u64, u64, bool)> = Vec::new(); // (id, fence, on_a)

    for step in 0..steps {
        let on_a = rng.below(2) == 0;
        let q = if on_a { &mut a } else { &mut b };
        match rng.below(9) {
            0 | 1 => {
                let id = q
                    .enqueue("k", &step.to_be_bytes())
                    .map_err(|e| e.to_string())?;
                if ids_seen.contains(&id) {
                    return Err(format!("Q7 violated: step {step} enqueue reused id {id}"));
                }
                ids_seen.push(id);
            }
            2 | 3 => {
                if let Some(c) = q
                    .claim(if on_a { "wa" } else { "wb" }, now)
                    .map_err(|e| e.to_string())?
                {
                    held.push((c.task_id, c.fence, on_a));
                }
            }
            4 => {
                // Jump past every outstanding lease so the next claim must
                // reclaim an expired one.
                now += DEFAULT_LEASE_TICKS + 1 + rng.below(3);
            }
            5 => {
                if let Some(&(id, fence, _)) = pick(&held, &mut rng) {
                    q.heartbeat(id, fence, now + DEFAULT_LEASE_TICKS)
                        .map_err(|e| e.to_string())?;
                }
            }
            6 => {
                if let Some(&(id, fence, _)) = pick(&held, &mut rng) {
                    q.done(id, fence).map_err(|e| e.to_string())?;
                }
            }
            7 => {
                if let Some(&(id, fence, _)) = pick(&held, &mut rng) {
                    q.fail(id, fence, now + rng.below(4))
                        .map_err(|e| e.to_string())?;
                }
            }
            _ => {
                if let Some(&(id, fence, _)) = pick(&held, &mut rng) {
                    q.release(id, fence).map_err(|e| e.to_string())?;
                }
            }
        }
        now += rng.below(2);
    }

    a.refresh().map_err(|e| e.to_string())?;
    b.refresh().map_err(|e| e.to_string())?;
    let reopened = TaskQueue::open(&root).map_err(|e| e.to_string())?;
    let (sa, sb, sr) = (snapshot(&a), snapshot(&b), snapshot(&reopened));
    if sa != sr {
        return Err(format!("Q6 violated (seed {seed}): handle A diverges from replay\nlive:   {sa:?}\nreplay: {sr:?}"));
    }
    if sb != sr {
        return Err(format!("Q6 violated (seed {seed}): handle B diverges from replay\nlive:   {sb:?}\nreplay: {sr:?}"));
    }
    Ok(())
}

fn pick<'a>(held: &'a [(u64, u64, bool)], rng: &mut Rng) -> Option<&'a (u64, u64, bool)> {
    if held.is_empty() {
        None
    } else {
        held.get(rng.below(held.len() as u64) as usize)
    }
}

#[test]
fn q6_q7_live_state_equals_replayed_state() {
    for seed in 0..64u64 {
        if let Err(e) = check_replay_equivalence(seed, 120) {
            panic!("{e}");
        }
    }
}

/// A done on the handle that holds the lease is visible on that same handle
/// immediately — not only after a reopen.
#[test]
fn own_done_is_visible_without_reopen() {
    let root = fresh_root("own-done", 0);
    let mut q = TaskQueue::open(&root).unwrap();
    let id = q.enqueue("k", b"x").unwrap();
    let c = q.claim("w", 1).unwrap().unwrap();
    q.done(id, c.fence).unwrap();
    assert_eq!(q.state().state_of(id), Some(&TaskState::Done));
    // And a later claim past the old deadline must not resurrect it.
    assert!(q.claim("w2", c.deadline + 10).unwrap().is_none());
}

/// `claim_task` leases exactly the named task, and only when it is claimable.
#[test]
fn claim_task_leases_the_named_task_only() {
    let root = fresh_root("claim-task", 0);
    let mut q = TaskQueue::open(&root).unwrap();
    let first = q.enqueue("k", b"1").unwrap();
    let second = q.enqueue("k", b"2").unwrap();
    let c = q
        .claim_task(second, "w", 1)
        .unwrap()
        .expect("second is pending");
    assert_eq!(c.task_id, second);
    assert!(
        q.claim_task(second, "w2", 2).unwrap().is_none(),
        "already leased"
    );
    assert_eq!(
        q.state().state_of(first).map(TaskState::kind),
        Some(taskq::TaskStateKind::Pending)
    );
    let reopened = TaskQueue::open(&root).unwrap();
    assert_eq!(snapshot(&q), snapshot(&reopened));
}

/// A fence is never reissued for a task: after a fail or a release the next
/// lease gets a fresh fence, so a delayed `done` from the previous holder is
/// dropped instead of completing the new holder's lease.
#[test]
fn fence_is_not_reissued_after_fail_or_release() {
    let root = fresh_root("fence", 0);
    let mut q = TaskQueue::open(&root).unwrap();
    let id = q.enqueue("k", b"x").unwrap();

    let first = q.claim("w1", 1).unwrap().unwrap();
    q.fail(id, first.fence, 0).unwrap();
    let second = q.claim("w2", 2).unwrap().unwrap();
    assert_ne!(
        first.fence, second.fence,
        "fail must not let the fence be reissued"
    );
    q.done(id, first.fence).unwrap(); // the failed holder's late done
    assert!(matches!(
        q.state().state_of(id),
        Some(TaskState::Leased { .. })
    ));

    q.release(id, second.fence).unwrap();
    let third = q.claim("w3", 3).unwrap().unwrap();
    assert!(
        third.fence > second.fence,
        "release must not let the fence be reissued"
    );
    q.done(id, second.fence).unwrap(); // the releaser's late done
    assert!(matches!(
        q.state().state_of(id),
        Some(TaskState::Leased { .. })
    ));
    q.done(id, third.fence).unwrap();
    assert_eq!(q.state().state_of(id), Some(&TaskState::Done));
}
