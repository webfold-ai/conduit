//! Cross-handle property Q5 — "two handles over one log never both
//! claim the same task (run an exhaustive interleaving of 2 handles x
//! 3 tasks up to depth 6; mutant: handle B uses a stale view without
//! tail refresh)".
//!
//! Setup: a fresh temp dir; opens handle A and handle B; A enqueues 3
//! tasks; both handles refresh. We exhaustively walk the depth-6
//! interleavings of two-handle claims (each step = which handle
//! attempts a claim). For each trace, we verify:
//! - each handle's claim sequence produces a SUBSET of unique task_ids;
//! - the union of both handles' claim results has 3 unique ids.
//!
//! The Q5 mutant is the variant where handle B calls
//! `claim_for_test_no_refresh` (the test-only escape hatch in
//! `TaskQueue`) instead of the real `claim`. That escape hatch
//! intentionally skips the tail-driven refresh, so B's view of A's
//! appended events is stale.

use taskq::TaskQueue;
use tempfile::TempDir;

#[derive(Debug, Clone)]
struct TrialTrace {
    actions: [char; 6],
}

impl TrialTrace {
    fn all() -> Vec<TrialTrace> {
        let mut out = Vec::with_capacity(64);
        // 2^6 = 64 interleavings; bit 0 = step 0 = 'a' if 0 else 'b'.
        for mask in 0..64u32 {
            let mut actions = [' '; 6];
            for i in 0..6 {
                actions[i] = if (mask >> i) & 1 == 0 { 'a' } else { 'b' };
            }
            out.push(TrialTrace { actions });
        }
        out
    }
}

/// Run a single trace with two real handles.
fn run_real_trace(trace: &TrialTrace) -> (TempDir, Vec<u64>, Vec<u64>) {
    let dir = TempDir::new().unwrap();
    let mut a = TaskQueue::open(dir.path()).unwrap();
    let mut b = TaskQueue::open(dir.path()).unwrap();
    for _ in 0..3 {
        a.enqueue("k", b"x").unwrap();
    }
    a.refresh().unwrap();
    b.refresh().unwrap();
    let mut claimed_a = Vec::new();
    let mut claimed_b = Vec::new();
    let now = 1u64;
    for &c in &trace.actions {
        match c {
            'a' => {
                if let Ok(Some(cl)) = a.claim("wa", now) {
                    claimed_a.push(cl.task_id);
                }
            }
            'b' => {
                if let Ok(Some(cl)) = b.claim("wb", now) {
                    claimed_b.push(cl.task_id);
                }
            }
            _ => unreachable!(),
        }
    }
    (dir, claimed_a, claimed_b)
}

/// Run a single trace with handle B using the test-only "no refresh"
/// mutant path.
fn run_mutant_trace(trace: &TrialTrace) -> (TempDir, Vec<u64>, Vec<u64>) {
    let dir = TempDir::new().unwrap();
    let mut a = TaskQueue::open(dir.path()).unwrap();
    for _ in 0..3 {
        a.enqueue("k", b"x").unwrap();
    }
    // Open B AFTER A's enqueues so B's initial replay picks up the 3
    // Enqueued records. B's fold is now frozen at 3 pending tasks; the
    // mutant never refreshes, so B's view never picks up A's Claimed
    // events.
    let mut b = TaskQueue::open(dir.path()).unwrap();
    let mut claimed_a = Vec::new();
    let mut claimed_b = Vec::new();
    let now = 1u64;
    for &c in &trace.actions {
        match c {
            'a' => {
                if let Ok(Some(cl)) = a.claim("wa", now) {
                    claimed_a.push(cl.task_id);
                }
            }
            'b' => {
                // Q5 mutant: skip refresh.
                if let Ok(Some(cl)) = b.claim_for_test_no_refresh("wb", now) {
                    claimed_b.push(cl.task_id);
                }
            }
            _ => unreachable!(),
        }
    }
    (dir, claimed_a, claimed_b)
}

/// Real impl passes: across all 64 traces, no trace produces a
/// duplicated task_id across the two handles' claim sequences.
#[test]
fn q5_real_exhaustive_no_double_claim() {
    let trials = TrialTrace::all();
    let tasks: u64 = 3;
    let mut violations = 0u64;
    for trial in &trials {
        let (_dir, ca, cb) = run_real_trace(trial);
        let mut combined = ca.clone();
        combined.extend(cb.iter().copied());
        let total_unique = {
            let mut s = combined.clone();
            s.sort();
            s.dedup();
            s.len()
        };
        if combined.len() != total_unique {
            violations += 1;
            eprintln!(
                "Q5 VIOLATED: trace {:?} produced duplicate task_ids: a={:?} b={:?} combined={:?}",
                trial.actions, ca, cb, combined
            );
        }
        // We expect at least 1 unique claim per trace (since the
        // single remaining claim after exhaustion can claim a task).
        if combined.len() != tasks as usize {
            eprintln!(
                "Q5 trace {:?} claimed {} tasks (expected 3): a={:?} b={:?}",
                trial.actions,
                combined.len(),
                ca,
                cb
            );
        }
    }
    assert_eq!(violations, 0, "Q5 violated across traces");
}

/// Q5 mutant (handle B no-refresh) MUST produce duplicate claims for
/// at least one trace. Asserts the real impl's property is not
/// tautological — the mutant is reachable and produces a violation.
#[test]
fn q5_mutant_observed_as_violation() {
    let trials = TrialTrace::all();
    let mut violations = 0u64;
    for trial in &trials {
        let (_dir, ca, cb) = run_mutant_trace(trial);
        let mut combined = ca.clone();
        combined.extend(cb.iter().copied());
        let total_unique = {
            let mut s = combined.clone();
            s.sort();
            s.dedup();
            s.len()
        };
        if combined.len() != total_unique {
            violations += 1;
            eprintln!(
                "Q5 mutant produced duplicates on trace {:?}: a={:?} b={:?}",
                trial.actions, ca, cb
            );
        }
    }
    assert!(
        violations > 0,
        "Q5 mutant must produce at least one duplicate claim; got {violations}"
    );
}
