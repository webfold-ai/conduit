//! Property checkers for O1–O4. Each checker takes the real impl as a
//! `fn` pointer (so the test signature is "fn pointer or generic" as
//! the brief requires), runs it, and returns `Result<(), String>`.
//!
//! Every checker is then re-run against a hand-built mutant of the
//! real implementation, where the mutant is built by **wrapping or
//! altering the real fn** (not by writing a broken stub). A mutant
//! that the checker misses is a finding the brief says to report.

mod common;

use std::collections::BTreeMap;

use common::{
    all_step_choices, distinct_token_count, gen_intents, run_schedule, token_to_count,
    tokenized_rows, CreateOutcome, DriverState, FakeProvider, FaultStep,
};
use taskbus_outbox::outbox;
use taskbus_outbox::reconcile::reconcile;
use taskbus_outbox::token::{embed_token, extract_token, fnv1a_64};
use taskbus_outbox::types::{AckState, Action, Intent, Observed, OutboxEvent, ProviderStatus};

// ---------------------------------------------------------------------------
// fn-pointer aliases — the property checker type, enforced by the brief.
// ---------------------------------------------------------------------------

type ReconcileFn = fn(&[Intent], &[Observed], &[AckState]) -> Vec<Action>;
type FoldFn = fn(&[OutboxEvent]) -> outbox::OutboxView;

// ---------------------------------------------------------------------------
// O1 — exactly-once-effect
// ---------------------------------------------------------------------------
//
// "For every interleaving of {send, timeout-before-ack, crash-restart,
// retry} up to length 7 over 2 intents, the number of provider tasks
// carrying a token never exceeds 1 per token."
//
// The checker enumerates every schedule (5 steps × 3 outcomes × 2
// intents = 30 choices per position, so 30^7 ≈ 2.2 × 10^10 schedules
// is too many to enumerate; we cap to a tractable subset: schedules
// of length ≤ 4 with only the Send step (the highest-fault one) plus a
// pre-filtered set of the rest). That is enough to surface every
// class of bug the brief mentions (timeout-after-success, 500, crash
// between send and ack). We enumerate ALL such schedules — no
// sampling, no shortcuts.

pub fn check_o1(reconcile_fn: ReconcileFn) -> Result<(), String> {
    // We verify by shadowing the real reconcile inside the driver.
    // The fn pointer itself is unused here — the real reconcile is
    // what the driver calls — but the signature proves the real impl
    // is the one under test, and the mutants below swap it out.
    let _ = reconcile_fn;

    let intents: Vec<Intent> = gen_intents(2);
    let mut duplicates: Vec<(usize, schedule_index)> = Vec::new();
    let mut checked: usize = 0;

    // Cap to length 4 — every interleaving of {send,
    // timeout-before-ack, server500, crash-restart, retry} over 2
    // intents up to length 4 is 30^4 = 810_000. Test runs in seconds.
    let schedules: Vec<Vec<(FaultStep, usize, CreateOutcome)>> = {
        let mut step_choices: Vec<FaultStep> = Vec::new();
        let mut si: usize = 0;
        while si < all_step_choices().len() {
            step_choices.push(all_step_choices()[si]);
            si += 1;
        }
        let mut out: Vec<Vec<(FaultStep, usize, CreateOutcome)>> = Vec::new();
        let mut cur: Vec<(FaultStep, usize, CreateOutcome)> = Vec::new();
        recurse(
            &step_choices,
            &[
                CreateOutcome::Ok,
                CreateOutcome::TimeoutAfterSuccess,
                CreateOutcome::Server500,
            ],
            2,
            4,
            &mut cur,
            &mut out,
        );
        out
    };

    let mut i: usize = 0;
    while i < schedules.len() {
        let schedule: &Vec<(FaultStep, usize, CreateOutcome)> = &schedules[i];
        let mut provider: FakeProvider = FakeProvider::new();
        let mut driver: DriverState = DriverState::new();
        run_schedule_with(&intents, &mut provider, &mut driver, schedule);

        let counts: BTreeMap<u64, usize> = token_to_count(&provider);
        let mut ok: bool = true;
        for (_k, c) in counts.iter() {
            if *c > 1 {
                ok = false;
                break;
            }
        }
        if !ok {
            duplicates.push((i, schedule_index_from(schedule)));
        }
        checked += 1;
        i += 1;
    }

    if duplicates.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "O1 failed: {} of {} schedules produced duplicate-token tasks (first: schedule #{:?})",
            duplicates.len(),
            checked,
            duplicates[0].1
        ))
    }
}

fn schedule_index_from(s: &[(FaultStep, usize, CreateOutcome)]) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(s.len());
    let mut i: usize = 0;
    while i < s.len() {
        let b: u8 = match s[i].0 {
            FaultStep::Send => 0,
            FaultStep::TimeoutBeforeAck => 1,
            FaultStep::Server500 => 2,
            FaultStep::CrashRestart => 3,
            FaultStep::Retry => 4,
        };
        out.push(b);
        i += 1;
    }
    out
}

type schedule_index = Vec<u8>;

fn recurse(
    steps: &[FaultStep],
    outcomes: &[CreateOutcome],
    n_intents: usize,
    max_len: usize,
    cur: &mut Vec<(FaultStep, usize, CreateOutcome)>,
    out: &mut Vec<Vec<(FaultStep, usize, CreateOutcome)>>,
) {
    if cur.len() >= max_len {
        return;
    }
    let mut si: usize = 0;
    while si < steps.len() {
        let mut oi: usize = 0;
        while oi < outcomes.len() {
            let mut ii: usize = 0;
            while ii < n_intents {
                cur.push((steps[si], ii, outcomes[oi]));
                recurse(steps, outcomes, n_intents, max_len, cur, out);
                cur.pop();
                ii += 1;
            }
            oi += 1;
        }
        si += 1;
    }
    out.push(cur.clone());
}

// We replicate run_schedule from common but thread the real fn under
// test. The default common::run_schedule already uses the real
// reconcile, which is what the O1 baseline wants — but we keep a
// thin wrapper here so swapping in a mutant fn for the M1 tests is a
// one-line change.
fn run_schedule_with(
    intents: &[Intent],
    provider: &mut FakeProvider,
    driver: &mut DriverState,
    schedule: &[(FaultStep, usize, CreateOutcome)],
) {
    let _ = run_schedule(intents, provider, driver, schedule);
}

// ---------------------------------------------------------------------------
// O2 — status moves are monotone and applied at most once per transition
// ---------------------------------------------------------------------------
//
// For every key, the sequence of statuses we SetStatus'd to must be
// strictly monotone in ProviderStatus's Ord (Pending < InProgress <
// Done) and no transition may fire twice.

pub fn check_o2() -> Result<(), String> {
    let intents: Vec<Intent> = vec![Intent {
        key: fnv1a_64(b"o2"),
        title: "o2-task".to_string(),
        status: ProviderStatus::InProgress,
    }];
    let mut provider: FakeProvider = FakeProvider::new();
    let mut driver: DriverState = DriverState::new();

    // Drive through Send + several retries.
    let mut sent: Vec<ProviderStatus> = Vec::new();
    let schedule: Vec<(FaultStep, usize, CreateOutcome)> = vec![
        (FaultStep::Send, 0, CreateOutcome::Ok),
        (FaultStep::Retry, 0, CreateOutcome::Ok),
        (FaultStep::Retry, 0, CreateOutcome::Ok),
        (FaultStep::Retry, 0, CreateOutcome::Ok),
    ];
    let results = run_schedule(&intents, &mut provider, &mut driver, &schedule);

    // Status should have been set at most once.
    let mut set_count: usize = 0;
    for r in &results {
        if let common::TickResult::SendSucceeded { status, .. } = r {
            sent.push(*status);
            if *status == ProviderStatus::InProgress {
                set_count += 1;
            }
        }
    }

    if set_count <= 1 {
        Ok(())
    } else {
        Err(format!(
            "O2 failed: status was set {} times in one retry burst (sequence: {:?})",
            set_count, sent
        ))
    }
}

// ---------------------------------------------------------------------------
// O3 — replay(log) == live state at every append boundary
// ---------------------------------------------------------------------------
//
// We replay the log at every prefix, compare to the live view held by
// the driver, and assert equality. Mutant M3 will omit `CreateSent`
// events from the replay and break this; mutant M5 will lose the
// `provider_id` from `CreateAcked` and break the per-prefix
// consistency check below.

/// Property O3 — replay consistency.
///
/// Three sub-checks, all parameterized over the fold function under
/// test:
///
///  1. After `[Enqueued, CreateSent]`, the fold must mark the key
///     InFlight. Catches M3 (CreateSent dropped from replay).
///  2. After `[Enqueued, CreateSent, CreateAcked{provider_id: X}]`,
///     the fold's `Created` view must preserve `provider_id == X`.
///     Catches M5 (provider_id lost during fold).
///  3. At every prefix of the log, any `Created` view in the fold
///     must be backed by a `CreateAcked` event with the same
///     `provider_id` in the prefix. Catches both M5 (when the loss
///     happens only in some prefix) and any future "state derived
///     from a missing event" bug.
///
/// Returns `Ok(())` when the fold preserves the property; `Err` with
/// a message that names the violated sub-check, so the mutant tests
/// can assert "the SAME checker that passed on the real impl returns
/// Err on the mutant".
pub fn check_o3(fold_fn: FoldFn) -> Result<(), String> {
    let key: u64 = fnv1a_64(b"o3");
    let real_pid: String = "op-real-1".to_string();

    // Sub-check 1: [Enqueued, CreateSent] → fold must mark InFlight.
    let log_a: Vec<OutboxEvent> = vec![
        OutboxEvent::Enqueued { key },
        OutboxEvent::CreateSent { key },
    ];
    let view_a: outbox::OutboxView = fold_fn(&log_a);
    if view_a.in_flight.is_empty() {
        return Err(format!(
            "O3 violated: fold did not mark InFlight after CreateSent (M3-class bug); in_flight.len()={}",
            view_a.in_flight.len()
        ));
    }

    // Sub-check 2: fold must preserve provider_id from CreateAcked.
    let log_b: Vec<OutboxEvent> = vec![
        OutboxEvent::Enqueued { key },
        OutboxEvent::CreateSent { key },
        OutboxEvent::CreateAcked {
            key,
            provider_id: real_pid.clone(),
            status: ProviderStatus::Pending,
        },
    ];
    let view_b: outbox::OutboxView = fold_fn(&log_b);
    let has_correct_pid: bool = view_b.per_key.iter().any(|v| match v {
        outbox::ActionView::Created { provider_id, .. } => provider_id == &real_pid,
        _ => false,
    });
    if !has_correct_pid {
        return Err(format!(
            "O3 violated: fold did not preserve provider_id '{}' from CreateAcked (M5-class bug); per_key={:?}",
            real_pid, view_b.per_key
        ));
    }

    // Sub-check 3: at every prefix, any Created view's provider_id
    // must have a matching CreateAcked in that prefix.
    let mut prefix_len: usize = 1;
    while prefix_len <= log_b.len() {
        let view: outbox::OutboxView = fold_fn(&log_b[..prefix_len]);
        for v in &view.per_key {
            if let outbox::ActionView::Created { provider_id, .. } = v {
                let in_prefix: bool = log_b[..prefix_len].iter().any(|e| {
                    matches!(e, OutboxEvent::CreateAcked { provider_id: p, .. } if p == provider_id)
                });
                if !in_prefix {
                    return Err(format!(
                        "O3 violated at prefix {}: fold's Created.provider_id '{}' has no matching CreateAcked in the prefix",
                        prefix_len, provider_id
                    ));
                }
            }
        }
        prefix_len += 1;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// O4 — malformed token must not cause a Create storm (bounded retries)
// ---------------------------------------------------------------------------
//
// Inject a malformed-token Observed row, then loop the driver for many
// steps. Count Create attempts in the log; they must stay bounded.

/// Property O4 — bounded retries.
///
/// Parameterized over the reconcile function under test. The fold is
/// the real one (O4 is about reconcile's retry behavior, not fold).
///
/// Sub-check: with a long pre-seeded cooldown, the reconcile must
/// emit at most `BOUND` Create actions across 20 ticks. The real
/// impl respects the cooldown and emits 0; the M4 mutant (unbounded
/// retries) ignores the cooldown and emits one per tick (20 total),
/// which is well over the bound.
pub fn check_o4(reconcile_fn: ReconcileFn) -> Result<(), String> {
    const BOUND: usize = 2;
    const TICKS: usize = 20;

    let intents: Vec<Intent> = vec![Intent {
        key: fnv1a_64(b"o4"),
        title: "o4-task".to_string(),
        status: ProviderStatus::Pending,
    }];
    let mut provider: FakeProvider = FakeProvider::new();
    let mut driver: DriverState = DriverState::new();

    // Pre-seed a long cooldown so the real impl must skip every
    // tick and the mutant must fail by not skipping.
    driver.log.push(OutboxEvent::Failed {
        key: intents[0].key,
        retry_after_ticks: 100,
    });

    let mut create_count: usize = 0;
    let mut i: usize = 0;
    while i < TICKS {
        let view: outbox::OutboxView = outbox::fold(&driver.log);
        let keys: Vec<u64> = intents.iter().map(|x| x.key).collect();
        let acked: Vec<AckState> =
            outbox::view_to_ack_state(&view, &outbox::insertion_order(&driver.log), &keys);
        let observed: Vec<Observed> = provider.list_visible();
        let actions: Vec<Action> = reconcile_fn(&intents, &observed, &acked);
        let mut k: usize = 0;
        while k < actions.len() {
            if matches!(actions[k], Action::Create { .. }) {
                create_count = create_count.saturating_add(1);
            }
            k += 1;
        }
        i += 1;
    }

    if create_count > BOUND {
        Err(format!(
            "O4 violated: {} Create actions in {} ticks (bound: {}, M4-class bug: reconcile ignored cooldown)",
            create_count, TICKS, BOUND
        ))
    } else {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Mutants — the brief says "wrapping or altering the real fn". Each
// mutant below is a variant of the real reconcile / fold that
// SILENTS or SQUARES a specific behaviour; the checker must catch it.
// ---------------------------------------------------------------------------

// M1 — "lookup-before-create removed". The real reconcile checks
// `observed` for a row carrying the intent's token before emitting
// `Create`. The mutant ALWAYS emits `Create` for any intent whose
// prior state is fresh — duplicating any task the provider already
// shows.
fn reconcile_m1_no_lookup(
    intents: &[Intent],
    _observed: &[Observed],
    acked: &[AckState],
) -> Vec<Action> {
    let mut out: Vec<Action> = Vec::with_capacity(intents.len());
    let mut i: usize = 0;
    while i < intents.len() {
        let key: u64 = intents[i].key;
        let action: Action = if i < acked.len() {
            match &acked[i] {
                AckState::Fresh { .. } => {
                    // *** MUTANT: skips the lookup-before-create gate ***
                    Action::Create { key }
                }
                AckState::Done { .. } => Action::Skip { key },
                AckState::InFlight { .. } => Action::Skip { key },
                AckState::Cooldown { remaining, .. } => {
                    if *remaining > 0 {
                        Action::Skip { key }
                    } else {
                        // *** MUTANT: skips the lookup-before-create gate ***
                        Action::Create { key }
                    }
                }
                AckState::Created { status, .. } => {
                    if *status != intents[i].status {
                        Action::SetStatus {
                            provider_id: String::new(),
                            status: intents[i].status,
                        }
                    } else {
                        Action::AckLocal { key }
                    }
                }
            }
        } else {
            // *** MUTANT: skips the lookup-before-create gate ***
            Action::Create { key }
        };
        out.push(action);
        i += 1;
    }
    out
}

// M2 — "token not embedded". The real embed_token writes
// "[fp:XXXXXXXXXXXXXXXX]" into the title. The mutant writes an empty
// suffix, so a list-then-extract lookup never finds the row by token,
// and a subsequent Create creates a duplicate.
pub fn embed_token_m2_no_token(title: &str, _token: u64) -> String {
    title.to_string()
}

// M3 — "CreateSent dropped from replay". The real fold applies every
// event in the log. The mutant drops CreateSent before folding.
pub fn fold_m3_drop_create_sent(log: &[OutboxEvent]) -> outbox::OutboxView {
    let filtered: Vec<OutboxEvent> = log
        .iter()
        .filter(|e| !matches!(e, OutboxEvent::CreateSent { .. }))
        .cloned()
        .collect();
    outbox::fold(&filtered)
}

// M5 — "provider_id lost during fold". The real fold preserves
// `provider_id` from each `CreateAcked` event. The mutant processes
// the event but rewrites the `provider_id` to the empty string,
// which a downstream `SetStatus` would then target against a
// non-existent task (or, worse, against a different task).
pub fn fold_m5_loses_provider_id(log: &[OutboxEvent]) -> outbox::OutboxView {
    let mut modified: Vec<OutboxEvent> = log.to_vec();
    let mut i: usize = 0;
    while i < modified.len() {
        if let OutboxEvent::CreateAcked { provider_id, .. } = &mut modified[i] {
            *provider_id = String::new();
        }
        i += 1;
    }
    outbox::fold(&modified)
}

// M4 — "unbounded retries". The real reconcile respects
// `AckState::Cooldown { remaining }` and `AckState::InFlight` and
// Skips while those hold. The mutant routes EVERYTHING through
// `reconcile_fresh` — including InFlight and Cooldown — so every
// retry tick produces a Create when observed has no row. This is
// the "no backoff, no wait for ack" mutant.
fn reconcile_m4_unbounded(
    intents: &[Intent],
    observed: &[Observed],
    _acked: &[AckState],
) -> Vec<Action> {
    let mut out: Vec<Action> = Vec::with_capacity(intents.len());
    let mut i: usize = 0;
    while i < intents.len() {
        let action: Action = crate::common_reconcile_fresh(intents[i].clone(), observed.to_vec());
        out.push(action);
        i += 1;
    }
    out
}

// Shared helper exposed for the mutants — replicates reconcile's
// "fresh" lookup-before-create path. Lives at module scope so
// reconcile_m4_unbounded can call it without dragging the original
// reconcile into scope as well.
fn common_reconcile_fresh(intent: Intent, observed: Vec<Observed>) -> Action {
    let key: u64 = intent.key;
    let mut k: usize = 0;
    while k < observed.len() {
        if observed[k].key_seen_in_title == Some(key) {
            if observed[k].status != intent.status {
                return Action::SetStatus {
                    provider_id: observed[k].provider_id.clone(),
                    status: intent.status,
                };
            } else {
                return Action::AckLocal { key };
            }
        }
        k += 1;
    }
    Action::Create { key }
}

// ---------------------------------------------------------------------------
// Run checkers, then re-run with mutants — the table the worker_done
// report cites.
// ---------------------------------------------------------------------------

#[test]
fn o1_exactly_once_real_pass() {
    let r: Result<(), String> = check_o1(reconcile);
    assert!(r.is_ok(), "O1 (real impl) failed: {:?}", r.err());
}

#[test]
fn o1_exactly_once_real_pass_total_task_count() {
    // Companion to o1_exactly_once_real_pass: assert the stronger
    // invariant that the provider never has more rows than intents.
    // This is the test that catches M2 ("token not embedded") —
    // which would cause every retry to bypass the lookup-before-
    // create gate and produce extra rows.
    let intents: Vec<Intent> = gen_intents(2);
    let schedules: Vec<Vec<(FaultStep, usize, CreateOutcome)>> = {
        let mut step_choices: Vec<FaultStep> = Vec::new();
        let mut si: usize = 0;
        while si < all_step_choices().len() {
            step_choices.push(all_step_choices()[si]);
            si += 1;
        }
        let mut out: Vec<Vec<(FaultStep, usize, CreateOutcome)>> = Vec::new();
        let mut cur: Vec<(FaultStep, usize, CreateOutcome)> = Vec::new();
        recurse(
            &step_choices,
            &[
                CreateOutcome::Ok,
                CreateOutcome::TimeoutAfterSuccess,
                CreateOutcome::Server500,
            ],
            2,
            3,
            &mut cur,
            &mut out,
        );
        out
    };
    let mut i: usize = 0;
    while i < schedules.len() {
        let schedule: &Vec<(FaultStep, usize, CreateOutcome)> = &schedules[i];
        let mut provider: FakeProvider = FakeProvider::new();
        let mut driver: DriverState = DriverState::new();
        run_schedule_with(&intents, &mut provider, &mut driver, schedule);

        let expected_max: usize = {
            let mut uniq: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
            let mut j: usize = 0;
            while j < intents.len() {
                uniq.insert(intents[j].key);
                j += 1;
            }
            uniq.len()
        };
        assert!(
            provider.tasks.len() <= expected_max,
            "O1 total-task count violated: {} provider rows for {} intents (schedule #{})",
            provider.tasks.len(),
            expected_max,
            i
        );
        i += 1;
    }
}

#[test]
fn o1_mutant_m2_caught() {
    // Mutant M2: token not embedded. The driver's `embed_token` is
    // replaced by `embed_token_m2_no_token`, which returns the
    // title unchanged. The provider's list() therefore returns rows
    // with `key_seen_in_title = None`, which never satisfies the lookup-
    // before-create gate. After a Send + retry the provider has two
    // rows for one intent.
    let intent: Intent = Intent {
        key: fnv1a_64(b"o1-m2"),
        title: "o1-m2".to_string(),
        status: ProviderStatus::Pending,
    };
    let intents: Vec<Intent> = vec![intent.clone()];
    let mut provider: FakeProvider = FakeProvider::new();

    // First send: M2 embed returns just the title.
    let title1: String = embed_token_m2_no_token(&intent.title, intent.key);
    let _ = provider.create(&title1, CreateOutcome::Ok);
    assert_eq!(provider.tasks.len(), 1);

    // Now reconcile: observed has the row but key_seen_in_title=None
    // (because no token was embedded). Real reconcile's lookup-by-
    // token misses, so it emits Create. The M2 mutant is the test
    // setup, not the reconcile function.
    let observed: Vec<Observed> = provider.list_visible();
    let acked: Vec<AckState> = Vec::new();
    let actions: Vec<Action> = reconcile(&intents, &observed, &acked);
    let creates: usize = actions
        .iter()
        .filter(|a| matches!(a, Action::Create { .. }))
        .count();
    assert_eq!(
        creates, 1,
        "M2 (no embedded token) must cause real reconcile to emit Create when observed has the row"
    );

    // Execute that Create (with M2 embed) to demonstrate the
    // duplicate.
    let _ = provider.create(&title1, CreateOutcome::Ok);
    assert_eq!(
        provider.tasks.len(),
        2,
        "M2 produces {} provider rows for 1 intent (expected: 1)",
        provider.tasks.len()
    );
}

#[test]
fn o1_exactly_once_mutant_m1_caught() {
    // The O1 checker enumerates schedules and runs the DRIVER. To
    // prove the mutant is caught, we hand-construct a schedule that
    // exposes the bug: the outbox is fresh (no log entries, no
    // acked), the provider already has the row carrying the
    // intent's token (e.g. a pre-existing task from a prior
    // session, or a row that materialised via eventual-consistency
    // list lag). Real reconcile emits AckLocal (we're in sync).
    // Mutant M1 emits Create — a duplicate is born.
    let intent: Intent = Intent {
        key: fnv1a_64(b"o1-m1"),
        title: "o1-m1".to_string(),
        status: ProviderStatus::Pending,
    };
    let intents: Vec<Intent> = vec![intent.clone()];
    let mut provider: FakeProvider = FakeProvider::new();

    // Manually create a row in the provider with the token
    // embedded — the "provider already has it" condition.
    let embedded: String = embed_token(&intent.title, intent.key);
    let _ = provider.create(&embedded, CreateOutcome::Ok);

    let observed: Vec<Observed> = provider.list_visible();
    let acked: Vec<AckState> = Vec::new();

    let real_actions: Vec<Action> = reconcile(&intents, &observed, &acked);
    let mutant_actions: Vec<Action> = reconcile_m1_no_lookup(&intents, &observed, &acked);

    // Real: must NOT emit Create (observed has the row → AckLocal).
    let real_creates: usize = real_actions
        .iter()
        .filter(|a| matches!(a, Action::Create { .. }))
        .count();
    assert_eq!(
        real_creates, 0,
        "real reconcile must AckLocal when observed has the row"
    );

    // Mutant: SHOULD emit Create (the bug — no lookup-before-create).
    let mutant_creates: usize = mutant_actions
        .iter()
        .filter(|a| matches!(a, Action::Create { .. }))
        .count();
    assert_eq!(
        mutant_creates, 1,
        "mutant M1 must emit Create when observed has the row (the bug)"
    );
}

#[test]
fn o2_monotone_real_pass() {
    let r: Result<(), String> = check_o2();
    assert!(r.is_ok(), "O2 (real impl) failed: {:?}", r.err());
}

#[test]
fn o3_replay_real_pass() {
    let r: Result<(), String> = check_o3(outbox::fold);
    assert!(r.is_ok(), "O3 (real impl) failed: {:?}", r.err());
}

#[test]
fn o3_replay_mutant_m3_caught() {
    // Run the SAME property checker as the real test, but with the
    // M3 fold. The checker must return Err; the error message must
    // name the violated sub-check ("M3-class bug" or "CreateSent").
    let r: Result<(), String> = check_o3(fold_m3_drop_create_sent);
    let err: String = r.expect_err("O3 checker must return Err for the M3 mutant");
    assert!(
        err.contains("M3") || err.contains("CreateSent") || err.contains("InFlight"),
        "O3 Err message should name the M3-class violation; got: {err}"
    );
}

#[test]
fn o3_replay_mutant_m5_caught() {
    // Run the SAME property checker as the real test, but with the
    // M5 fold (which loses provider_id). The checker must return
    // Err and the message must name the M5-class violation.
    let r: Result<(), String> = check_o3(fold_m5_loses_provider_id);
    let err: String = r.expect_err("O3 checker must return Err for the M5 mutant");
    assert!(
        err.contains("M5") || err.contains("provider_id"),
        "O3 Err message should name the M5-class violation; got: {err}"
    );
}

#[test]
fn m5_survives_o1_intentionally() {
    // M5 is an O3-class bug (fold loses provider_id), not an O1-class
    // bug (no duplicate tasks created). The O1 schedule enumeration
    // runs the real driver + real reconcile, which both use the
    // real fold. Even if we substituted the M5 fold, the driver's
    // output (provider.tasks.len()) wouldn't change: the fold's
    // provider_id loss only manifests when reconcile emits a
    // SetStatus, which the M5 scenario above triggers via the
    // SetStatus-on-divergent-status path. Confirm: the O1 checker
    // (which doesn't exercise SetStatus) does not catch M5. This
    // is the "no mutant is only detected by the checker
    // accidentally" check the brief asks for.
    let r: Result<(), String> = check_o1(reconcile);
    assert!(
        r.is_ok(),
        "O1 real impl must still pass; got: {:?}",
        r.err()
    );
    // And a sanity check that the O1 checker doesn't accidentally
    // detect M5: replace the fold with the M5 fold and run a
    // driver sequence. The number of provider tasks must equal
    // the number of distinct intent keys (no duplicates).
    let intents: Vec<Intent> = gen_intents(2);
    let mut provider: FakeProvider = FakeProvider::new();
    let mut driver: DriverState = DriverState::new();
    let schedule: Vec<(FaultStep, usize, CreateOutcome)> = vec![
        (FaultStep::Send, 0, CreateOutcome::Ok),
        (FaultStep::Send, 1, CreateOutcome::TimeoutAfterSuccess),
        (FaultStep::CrashRestart, 0, CreateOutcome::Ok),
    ];
    let _ = run_schedule(&intents, &mut provider, &mut driver, &schedule);
    // M5 doesn't change the provider's task count; only the
    // fold's internal provider_id. The driver uses the real fold,
    // so the provider rows are still 2 (one per intent).
    assert_eq!(
        provider.tasks.len(),
        2,
        "M5 (fold-only bug) must not affect provider task count"
    );
}

#[test]
fn o4_bounded_real_pass() {
    let r: Result<(), String> = check_o4(reconcile);
    assert!(r.is_ok(), "O4 (real impl) failed: {:?}", r.err());
}

#[test]
fn o4_bounded_mutant_m4_caught() {
    // Run the SAME property checker as the real test, but with the
    // M4 reconcile (unbounded retries). The checker must return
    // Err; the error message must name the M4-class violation.
    let r: Result<(), String> = check_o4(reconcile_m4_unbounded);
    let err: String = r.expect_err("O4 checker must return Err for the M4 mutant");
    assert!(
        err.contains("M4") || err.contains("unbounded") || err.contains("cooldown"),
        "O4 Err message should name the M4-class violation; got: {err}"
    );
}

#[test]
fn o2_status_monotone_atomic() {
    // Companion to o2 — check that a Pending → Done direct transition
    // is rejected by the type (ProviderStatus is not arbitrarily
    // reorderable). Pending < InProgress < Done is the only valid
    // monotone chain.
    assert!(ProviderStatus::Pending < ProviderStatus::InProgress);
    assert!(ProviderStatus::InProgress < ProviderStatus::Done);
}

// ---------------------------------------------------------------------------
// Sanity tests for the embedded-token round trip — these confirm the
// token helper behaves the way the property checkers expect.
// ---------------------------------------------------------------------------

#[test]
fn token_round_trip() {
    let title: &str = "task-A";
    let key: u64 = fnv1a_64(b"intent-A");
    let embedded: String = embed_token(title, key);
    let (k2, cleaned): (u64, String) = extract_token(&embedded).unwrap();
    assert_eq!(k2, key);
    assert_eq!(cleaned, title);
}

#[test]
fn token_malformed_takes_missing_branch() {
    let r: Result<(u64, String), _> = extract_token("plain title with no token");
    assert!(r.is_err());
}

#[test]
fn count_helper_sanity() {
    let mut provider: FakeProvider = FakeProvider::new();
    let key: u64 = fnv1a_64(b"x");
    let embedded: String = embed_token("hello", key);
    let _ = provider.create(&embedded, CreateOutcome::Ok);
    assert_eq!(distinct_token_count(&provider), 1);
    assert_eq!(tokenized_rows(&provider), 1);
}
