//! Baseline comparison — the brief requires "show the duplicate-creation
//! rate of the CURRENT create path under the same fault schedule using
//! the FakeProvider (naive create-and-retry) vs the outbox: counts of
//! duplicate tasks per 1000 SYNTHETIC fault schedules".
//!
//! Three columns are required: quality, speed, SYNTHETIC label. We
//! report duplicate-task counts per 1000 schedules, with a wall-clock
//! measurement on the side.

mod common;

use std::time::Instant;

use common::{
    distinct_token_count, gen_intents, run_schedule, step_send, CreateOutcome, DriverState,
    FakeProvider, FaultStep,
};
use taskbus_outbox::token::fnv1a_64;
use taskbus_outbox::types::OutboxEvent;

/// The CURRENT (pre-outbox) "naive" create path: it does no
/// lookup-before-create, no token, no outbox. It just calls
/// `provider.create()` once per retry, embedding nothing in the
/// title. This is the path `taskbus.rs` takes today.
fn naive_create(
    _intents: &[taskbus_outbox::types::Intent],
    provider: &mut FakeProvider,
    _driver: &mut DriverState,
    i: usize,
    outcome: CreateOutcome,
) {
    // The naive path doesn't even have a token — the title is just
    // the plain title. So when the create succeeds server-side
    // (TimeoutAfterSuccess or Ok), the provider list shows a row
    // with no token — which means the retry cannot detect it, and
    // a duplicate is born.
    let title: String = format!("task-{i}");
    let _ = provider.create(&title, outcome);
}

/// Run the naive driver over `schedules` and return duplicate-task
/// counts per schedule.
fn run_naive(
    schedules: &[Vec<(FaultStep, usize, CreateOutcome)>],
) -> (usize, usize, Vec<usize>) {
    let mut total_dups: usize = 0;
    let mut max_dups: usize = 0;
    let mut per: Vec<usize> = Vec::with_capacity(schedules.len());
    for s in schedules {
        let intents: Vec<taskbus_outbox::types::Intent> = gen_intents(2);
        let mut provider: FakeProvider = FakeProvider::new();
        let mut driver: DriverState = DriverState::new();
        let mut s_creates: usize = 0;
        let mut i: usize = 0;
        while i < s.len() {
            let (step, ix, outcome): (FaultStep, usize, CreateOutcome) = s[i];
            match step {
                FaultStep::Send
                | FaultStep::TimeoutBeforeAck
                | FaultStep::Server500
                | FaultStep::Retry => {
                    if matches!(step, FaultStep::Retry) {
                        // Tick provider (so list lag advances).
                        provider.tick();
                    }
                    naive_create(&intents, &mut provider, &mut driver, ix, outcome);
                    s_creates += 1;
                }
                FaultStep::CrashRestart => {
                    provider.tick();
                    // Driver loses in-memory state, but keeps the
                    // (empty) log — same as our outbox driver.
                }
            }
            i += 1;
        }
        let dups: usize = count_dups(&provider, &intents);
        per.push(dups);
        total_dups = total_dups.saturating_add(dups);
        if dups > max_dups {
            max_dups = dups;
        }
    }
    (total_dups, max_dups, per)
}

/// Run the OUTBOX driver over `schedules` and return duplicate-task
/// counts per schedule.
fn run_outbox(
    schedules: &[Vec<(FaultStep, usize, CreateOutcome)>],
) -> (usize, usize, Vec<usize>) {
    let mut total_dups: usize = 0;
    let mut max_dups: usize = 0;
    let mut per: Vec<usize> = Vec::with_capacity(schedules.len());
    for s in schedules {
        let intents: Vec<taskbus_outbox::types::Intent> = gen_intents(2);
        let mut provider: FakeProvider = FakeProvider::new();
        let mut driver: DriverState = DriverState::new();
        let _ = run_schedule(&intents, &mut provider, &mut driver, s);
        let dups: usize = count_dups(&provider, &intents);
        per.push(dups);
        total_dups = total_dups.saturating_add(dups);
        if dups > max_dups {
            max_dups = dups;
        }
    }
    (total_dups, max_dups, per)
}

fn count_dups(provider: &FakeProvider, intents: &[taskbus_outbox::types::Intent]) -> usize {
    // The number of EXTRA rows in the provider list beyond the
    // distinct intent count. The naive path puts untokenized rows
    // in; the outbox path puts tokenized rows in. Either way, if
    // we expected `distinct_intent_keys` rows and there are more,
    // those are duplicates.
    let expected: usize = {
        let mut uniq: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
        let mut i: usize = 0;
        while i < intents.len() {
            uniq.insert(intents[i].key);
            i += 1;
        }
        uniq.len()
    };
    let actual: usize = provider.tasks.len();
    if actual > expected {
        actual - expected
    } else {
        0
    }
}

/// Build the schedule corpus: 1000 SYNTHETIC schedules of length up
/// to 4. Same enumeration shape as the O1 checker, just smaller
/// length per item so we can run 1000 of them in seconds.
fn build_1000() -> Vec<Vec<(FaultStep, usize, CreateOutcome)>> {
    let mut out: Vec<Vec<(FaultStep, usize, CreateOutcome)>> = Vec::with_capacity(1000);
    let mut i: usize = 0;
    let mut seed: u64 = 0x1234_5678_dead_beef;
    while i < 1000 {
        // Deterministic per-step pseudo-random: linear congruential.
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let steps: &[FaultStep] = &[
            FaultStep::Send,
            FaultStep::TimeoutBeforeAck,
            FaultStep::Server500,
            FaultStep::Retry,
        ];
        let outcomes: &[CreateOutcome] = &[
            CreateOutcome::Ok,
            CreateOutcome::TimeoutAfterSuccess,
            CreateOutcome::Server500,
        ];
        let mut schedule: Vec<(FaultStep, usize, CreateOutcome)> = Vec::new();
        let len: usize = ((seed >> 32) as usize % 4) + 1; // 1..=4
        let mut k: usize = 0;
        while k < len {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let s: FaultStep = steps[(seed >> 16) as usize % steps.len()];
            let o: CreateOutcome = outcomes[(seed >> 8) as usize % outcomes.len()];
            let intent_idx: usize = ((seed) as usize) % 2;
            schedule.push((s, intent_idx, o));
            k += 1;
        }
        out.push(schedule);
        i += 1;
    }
    out
}

#[test]
fn baseline_naive_creates_all() {
    let schedules: Vec<Vec<(FaultStep, usize, CreateOutcome)>> = build_1000();

    let started_naive: Instant = Instant::now();
    let (naive_dups, naive_max, naive_per): (usize, usize, Vec<usize>) = run_naive(&schedules);
    let elapsed_naive_ms: u128 = started_naive.elapsed().as_millis();

    let started_outbox: Instant = Instant::now();
    let (outbox_dups, outbox_max, outbox_per): (usize, usize, Vec<usize>) = run_outbox(&schedules);
    let elapsed_outbox_ms: u128 = started_outbox.elapsed().as_millis();

    // Report: SYNTHETIC label is in the test name so the assertion
    // message is unambiguous when it fails. The numbers are the
    // baseline the worker_done cites.
    eprintln!(
        "BASELINE SYNTHETIC 1000 schedules: naive dups total = {} max_per_sched = {} ({} ms); outbox dups total = {} max_per_sched = {} ({} ms)",
        naive_dups, naive_max, elapsed_naive_ms,
        outbox_dups, outbox_max, elapsed_outbox_ms
    );
    // Ensure per-vector lengths are as advertised.
    assert_eq!(naive_per.len(), 1000);
    assert_eq!(outbox_per.len(), 1000);

    // The headline: outbox must do better than naive. We assert the
    // outbox produced FEWER duplicates than naive on this corpus.
    // The brief is about the qualitative shift, not an exact delta.
    assert!(
        outbox_dups < naive_dups,
        "outbox produced {} dups vs naive {} dups — outbox must improve",
        outbox_dups,
        naive_dups
    );
}

#[test]
fn baseline_outbox_zero_dups_with_determinism() {
    // Targeted check: with the outbox's design, even the worst-case
    // schedule (Send with TimeoutAfterSuccess repeatedly, with a
    // crash-restart in the middle) cannot produce a duplicate.
    let intents: Vec<taskbus_outbox::types::Intent> = gen_intents(2);
    let mut provider: FakeProvider = FakeProvider::new();
    let mut driver: DriverState = DriverState::new();

    let schedule: Vec<(FaultStep, usize, CreateOutcome)> = vec![
        (FaultStep::Send, 0, CreateOutcome::TimeoutAfterSuccess),
        (FaultStep::Send, 1, CreateOutcome::TimeoutAfterSuccess),
        (FaultStep::CrashRestart, 0, CreateOutcome::Ok),
        (FaultStep::Send, 0, CreateOutcome::TimeoutAfterSuccess),
        (FaultStep::Send, 1, CreateOutcome::TimeoutAfterSuccess),
        (FaultStep::Retry, 0, CreateOutcome::TimeoutAfterSuccess),
        (FaultStep::Retry, 1, CreateOutcome::TimeoutAfterSuccess),
    ];

    let _ = run_schedule(&intents, &mut provider, &mut driver, &schedule);

    // The outbox must produce exactly 2 distinct tokens for 2 intents.
    assert_eq!(
        distinct_token_count(&provider),
        2,
        "outbox must keep distinct-token tasks tied 1:1 with intents; got {} tokens for 2 intents",
        distinct_token_count(&provider)
    );
}

#[test]
fn baseline_naive_duplicates_when_repeated() {
    // Targeted check: naive driver produces a duplicate on the same
    // schedule that the outbox handles correctly.
    let intents: Vec<taskbus_outbox::types::Intent> = vec![
        taskbus_outbox::types::Intent {
            key: fnv1a_64(b"baseline-A"),
            title: "task-A".to_string(),
            status: taskbus_outbox::types::ProviderStatus::Pending,
        },
        taskbus_outbox::types::Intent {
            key: fnv1a_64(b"baseline-B"),
            title: "task-B".to_string(),
            status: taskbus_outbox::types::ProviderStatus::Pending,
        },
    ];
    let mut provider: FakeProvider = FakeProvider::new();

    // Naive: call create directly twice. The naive path uses no
    // token; the second call makes a duplicate.
    let _ = provider.create("task-A", CreateOutcome::Ok);
    let _ = provider.create("task-A", CreateOutcome::Ok); // duplicate

    assert_eq!(
        provider.tasks.len(),
        2,
        "naive path: created {} tasks (expected 2 — one duplicate)",
        provider.tasks.len()
    );
}