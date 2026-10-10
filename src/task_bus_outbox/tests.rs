//! Tests through the REAL adapter against a fault-injecting provider.
//!
//! `FakeProvider` implements [`TaskProvider`] and can inject, per call:
//! a create that times out after the server-side create succeeded (the
//! duplicate case), an HTTP 500, a crash between the server-side create and
//! the adapter's ack (the create future never completes, so the pass is
//! dropped and the adapter is reopened from its log), list() failures,
//! set_status failures, and eventual-consistency lag (a created row is
//! absent from the next `lag` list() calls).
//!
//! `check_adapter` is the property checker. It runs seeded fault schedules
//! through the real `OutboxAdapter` (`Mutation::None`) and through the same
//! adapter with one point changed (`Mutation::*`), and checks:
//!
//! - P1 no duplicate: no intent ever has more than one provider row;
//! - P2 convergence: after the faults stop, every intent has exactly one
//!   row, at its desired status;
//! - P3 token convention: every row the adapter created carries its
//!   intent's `[fp:…]` token.
//!
//! All numbers printed here are SYNTHETIC (generated fault schedules).

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Mutex;

use futures_util::FutureExt;
use sangdb_log::FsyncPolicy;
use taskbus_outbox::token::{extract_token, fnv1a_64};
use taskbus_outbox::types::{Intent, OutboxEvent, ProviderStatus};

use super::{Mutation, OutboxAdapter, OutboxConfig, StatusLabels};
use crate::task_bus::{TaskBusError, TaskProvider, TaskRef};

// ─── the fake provider ──────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CreateOutcome {
    Ok,
    /// The row is created server-side; the caller gets an error.
    TimeoutAfterSuccess,
    /// No row; the caller gets an error.
    Http500,
    /// The row is created server-side; the call never returns (the process
    /// dies before it can append CreateAcked).
    CrashAfterSuccess,
}

#[derive(Clone, Copy, Debug)]
struct Faults {
    p_timeout: u64,
    p_500: u64,
    p_crash: u64,
    p_list_fail: u64,
    p_status_fail: u64,
}

impl Faults {
    const NONE: Faults = Faults {
        p_timeout: 0,
        p_500: 0,
        p_crash: 0,
        p_list_fail: 0,
        p_status_fail: 0,
    };
    /// Percent chances per call.
    const DEFAULT: Faults = Faults {
        p_timeout: 20,
        p_500: 20,
        p_crash: 10,
        p_list_fail: 10,
        p_status_fail: 20,
    };
}

struct Row {
    id: String,
    title: String,
    label: String,
    /// list() calls this row stays invisible for.
    hidden_for: u64,
}

struct FakeState {
    rows: Vec<Row>,
    next_id: u64,
    rng: Rng,
    faults: Faults,
    lag: u64,
    script: VecDeque<CreateOutcome>,
    calls: u64,
}

struct FakeProvider {
    s: Mutex<FakeState>,
}

impl FakeProvider {
    fn new(seed: u64, lag: u64, faults: Faults) -> Self {
        Self {
            s: Mutex::new(FakeState {
                rows: Vec::new(),
                next_id: 0,
                rng: Rng(seed ^ 0x5eed),
                faults,
                lag,
                script: VecDeque::new(),
                calls: 0,
            }),
        }
    }
    fn state(&self) -> std::sync::MutexGuard<'_, FakeState> {
        self.s.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn script(&self, outcomes: &[CreateOutcome]) {
        self.state().script.extend(outcomes.iter().copied());
    }
    fn set_faults(&self, f: Faults) {
        self.state().faults = f;
    }
    fn calls(&self) -> u64 {
        self.state().calls
    }
    /// (title, label) of every row, visible or not.
    fn rows(&self) -> Vec<(String, String)> {
        self.state()
            .rows
            .iter()
            .map(|r| (r.title.clone(), r.label.clone()))
            .collect()
    }
}

fn transport(msg: &str) -> TaskBusError {
    TaskBusError::Transport(msg.to_owned())
}

impl TaskProvider for FakeProvider {
    async fn create(
        &self,
        _project: &str,
        title: &str,
        _a: Option<&str>,
        _due: &str,
    ) -> Result<TaskRef, TaskBusError> {
        let (outcome, row) = {
            let mut s = self.state();
            s.calls += 1;
            let outcome = match s.script.pop_front() {
                Some(o) => o,
                None => {
                    let f = s.faults;
                    let d = s.rng.below(100);
                    if d < f.p_timeout {
                        CreateOutcome::TimeoutAfterSuccess
                    } else if d < f.p_timeout + f.p_500 {
                        CreateOutcome::Http500
                    } else if d < f.p_timeout + f.p_500 + f.p_crash {
                        CreateOutcome::CrashAfterSuccess
                    } else {
                        CreateOutcome::Ok
                    }
                }
            };
            let id = format!("op-{}", s.next_id);
            s.next_id += 1;
            let row = TaskRef {
                id: id.clone(),
                title: title.to_owned(),
                status_label: Some("Pending".into()),
            };
            if outcome != CreateOutcome::Http500 {
                let lag = s.lag;
                s.rows.push(Row {
                    id,
                    title: title.to_owned(),
                    label: "Pending".into(),
                    hidden_for: lag,
                });
            }
            (outcome, row)
        };
        match outcome {
            CreateOutcome::Ok => Ok(row),
            CreateOutcome::TimeoutAfterSuccess => {
                Err(transport("timeout after the server created the task"))
            }
            CreateOutcome::Http500 => Err(transport("HTTP 500")),
            CreateOutcome::CrashAfterSuccess => std::future::pending().await,
        }
    }

    async fn list(&self, _project: &str) -> Result<Vec<TaskRef>, TaskBusError> {
        let mut s = self.state();
        s.calls += 1;
        let p = s.faults.p_list_fail;
        if s.rng.below(100) < p {
            return Err(transport("HTTP 500 on list"));
        }
        let mut out = Vec::new();
        for r in s.rows.iter_mut() {
            if r.hidden_for == 0 {
                out.push(TaskRef {
                    id: r.id.clone(),
                    title: r.title.clone(),
                    status_label: Some(r.label.clone()),
                });
            } else {
                r.hidden_for -= 1;
            }
        }
        Ok(out)
    }

    async fn set_status(&self, task_id: &str, label: &str) -> Result<TaskRef, TaskBusError> {
        let mut s = self.state();
        s.calls += 1;
        let p = s.faults.p_status_fail;
        if s.rng.below(100) < p {
            return Err(transport("HTTP 500 on set_status"));
        }
        let row = s
            .rows
            .iter_mut()
            .find(|r| r.id == task_id)
            .ok_or(TaskBusError::EmptyResponse)?;
        row.label = label.to_owned();
        Ok(TaskRef {
            id: row.id.clone(),
            title: row.title.clone(),
            status_label: Some(row.label.clone()),
        })
    }

    async fn delete(&self, _task_id: &str) -> Result<(), TaskBusError> {
        Ok(())
    }

    async fn add_comment(&self, _task_id: &str, _text: &str) -> Result<(), TaskBusError> {
        Ok(())
    }
}

// ─── schedules ──────────────────────────────────────────────────────────────

/// splitmix64.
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

const STATUSES: [ProviderStatus; 3] = [
    ProviderStatus::Pending,
    ProviderStatus::InProgress,
    ProviderStatus::Done,
];

struct Schedule {
    seed: u64,
    intents: Vec<Intent>,
    lag: u64,
    faulty_passes: u64,
    /// (pass, intent index, new status)
    change: Option<(u64, usize, ProviderStatus)>,
}

fn schedule(seed: u64, lag: Option<u64>) -> Schedule {
    let mut r = Rng(seed);
    let n = 1 + r.below(3) as usize;
    let intents = (0..n)
        .map(|i| Intent {
            key: fnv1a_64(format!("intent-{seed}-{i}").as_bytes()),
            title: format!("task {i} of schedule {seed}"),
            status: STATUSES[r.below(3) as usize],
        })
        .collect();
    let lag = lag.unwrap_or_else(|| r.below(3));
    let faulty_passes = 4 + r.below(6);
    let change = (r.below(2) == 0).then(|| {
        (
            r.below(faulty_passes),
            r.below(n as u64) as usize,
            STATUSES[r.below(3) as usize],
        )
    });
    Schedule {
        seed,
        intents,
        lag,
        faulty_passes,
        change,
    }
}

fn root(tag: &str) -> PathBuf {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("outbox-test-roots")
        .join(format!("{tag}-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn config() -> OutboxConfig {
    OutboxConfig::new("project-1", "2026-10-15")
}

fn open(path: &std::path::Path, mutation: Mutation) -> OutboxAdapter {
    let mut a = OutboxAdapter::open_with_policy(path, config(), FsyncPolicy::Manual).unwrap();
    a.mutation = mutation;
    a
}

/// Rows that belong to `intent`: its bare title, or its title plus a token.
fn rows_of<'a>(rows: &'a [(String, String)], intent: &Intent) -> Vec<&'a (String, String)> {
    let tokened = format!("{} [fp:", intent.title);
    rows.iter()
        .filter(|(t, _)| *t == intent.title || t.starts_with(&tokened))
        .collect()
}

fn check_safety(fake: &FakeProvider, intents: &[Intent], when: &str) -> Result<(), String> {
    let rows = fake.rows();
    for i in intents {
        let mine = rows_of(&rows, i);
        if mine.len() > 1 {
            return Err(format!(
                "P1 violated {when}: {} rows for {:?}",
                mine.len(),
                i.title
            ));
        }
        for (title, _) in mine {
            if extract_token(title).ok().map(|(k, _)| k) != Some(i.key) {
                return Err(format!(
                    "P3 violated {when}: row {title:?} does not carry its token"
                ));
            }
        }
    }
    Ok(())
}

/// Run one schedule through the adapter (with `mutation`). Returns the
/// number of crashes injected.
fn run_schedule(mutation: Mutation, s: &Schedule) -> Result<u64, String> {
    let dir = root("chk");
    let path = dir.join("outbox.log");
    let fake = FakeProvider::new(s.seed, s.lag, Faults::DEFAULT);
    let mut intents = s.intents.clone();
    let mut adapter = open(&path, mutation);
    for i in &intents {
        adapter.enqueue(i.clone()).map_err(|e| e.to_string())?;
    }
    let mut crashes = 0;
    let quiet = config().retry_after_passes + s.lag + 4;
    for pass in 0..s.faulty_passes + quiet {
        if pass == s.faulty_passes {
            fake.set_faults(Faults::NONE);
        }
        if let Some((at, ix, status)) = s.change {
            if at == pass {
                intents[ix].status = status;
                adapter
                    .enqueue(intents[ix].clone())
                    .map_err(|e| e.to_string())?;
            }
        }
        match adapter.run_once(&fake).now_or_never() {
            None => {
                // The process died mid-pass: reopen from the log.
                crashes += 1;
                drop(adapter);
                adapter = open(&path, mutation);
            }
            Some(Ok(_)) => {}
            Some(Err(super::OutboxError::Provider(_))) => {}
            Some(Err(e)) => return Err(format!("log error: {e}")),
        }
        check_safety(&fake, &intents, &format!("after pass {pass}"))?;
    }
    let rows = fake.rows();
    let labels = StatusLabels::default();
    for i in &intents {
        let mine = rows_of(&rows, i);
        if mine.len() != 1 {
            return Err(format!(
                "P2 violated: {} rows for {:?} after the faults stopped",
                mine.len(),
                i.title
            ));
        }
        let got = labels.status(Some(&mine[0].1));
        if got != i.status {
            return Err(format!(
                "P2 violated: {:?} is {got:?}, want {:?}",
                i.title, i.status
            ));
        }
    }
    Ok(crashes)
}

/// The property checker: every schedule in `seeds` must satisfy P1–P3.
fn check_adapter(mutation: Mutation, seeds: std::ops::Range<u64>) -> Result<u64, String> {
    let mut crashes = 0;
    for seed in seeds {
        crashes += run_schedule(mutation, &schedule(seed, None))
            .map_err(|e| format!("seed {seed}: {e}"))?;
    }
    Ok(crashes)
}

#[test]
fn real_adapter_satisfies_p1_p2_p3_over_1000_fault_schedules() {
    let crashes = check_adapter(Mutation::None, 0..1000).unwrap();
    assert!(crashes > 0, "the schedules must actually inject crashes");
}

#[test]
fn mutant_without_lookup_before_create_is_caught() {
    let err = check_adapter(Mutation::NoLookupBeforeCreate, 0..1000).unwrap_err();
    eprintln!("caught: {err}");
}

#[test]
fn mutant_acking_before_the_provider_call_is_caught() {
    let err = check_adapter(Mutation::AckBeforeProviderCall, 0..1000).unwrap_err();
    eprintln!("caught: {err}");
}

#[test]
fn mutant_without_the_token_in_the_title_is_caught() {
    let err = check_adapter(Mutation::NoTokenInTitle, 0..1000).unwrap_err();
    eprintln!("caught: {err}");
}

// ─── SYNTHETIC baseline: naive create-retry vs the adapter ──────────────────

/// Extra rows (beyond one per intent) after a schedule.
fn duplicates(fake: &FakeProvider, intents: &[Intent]) -> u64 {
    let rows = fake.rows();
    intents
        .iter()
        .map(|i| rows_of(&rows, i).len().saturating_sub(1) as u64)
        .sum()
}

/// The naive driver: remembers (durably) which intents got an Ok create
/// response, and re-sends the create for every other intent each pass.
fn naive_duplicates(s: &Schedule) -> u64 {
    let fake = FakeProvider::new(s.seed, s.lag, Faults::DEFAULT);
    let mut created = vec![false; s.intents.len()];
    let quiet = config().retry_after_passes + s.lag + 4;
    for pass in 0..s.faulty_passes + quiet {
        if pass == s.faulty_passes {
            fake.set_faults(Faults::NONE);
        }
        for (i, intent) in s.intents.iter().enumerate() {
            if created[i] {
                continue;
            }
            // Only an Ok response counts; an error or a crash is retried next pass.
            if let Some(Ok(_)) = fake
                .create("project-1", &intent.title, None, "2026-10-15")
                .now_or_never()
            {
                created[i] = true;
            }
        }
    }
    duplicates(&fake, &s.intents)
}

fn adapter_duplicates(s: &Schedule) -> u64 {
    let path = root("dup").join("outbox.log");
    let fake = FakeProvider::new(s.seed, s.lag, Faults::DEFAULT);
    let mut adapter = open(&path, Mutation::None);
    for i in &s.intents {
        adapter.enqueue(i.clone()).unwrap();
    }
    let quiet = config().retry_after_passes + s.lag + 4;
    for pass in 0..s.faulty_passes + quiet {
        if pass == s.faulty_passes {
            fake.set_faults(Faults::NONE);
        }
        if adapter.run_once(&fake).now_or_never().is_none() {
            drop(adapter);
            adapter = open(&path, Mutation::None);
        }
    }
    duplicates(&fake, &s.intents)
}

fn tally(lag: Option<u64>, f: fn(&Schedule) -> u64) -> (u64, u64) {
    let (mut schedules_with_dup, mut rows) = (0, 0);
    for seed in 0..1000 {
        let d = f(&schedule(seed, lag));
        rows += d;
        schedules_with_dup += u64::from(d > 0);
    }
    (schedules_with_dup, rows)
}

#[test]
fn synthetic_duplicates_per_1000_schedules_naive_vs_adapter() {
    let t0 = std::time::Instant::now();
    let naive = tally(None, naive_duplicates);
    let t_naive = t0.elapsed();
    let t1 = std::time::Instant::now();
    let adapter = tally(None, adapter_duplicates);
    let t_adapter = t1.elapsed();
    println!("SYNTHETIC: 1000 fault schedules, lag 0-2 list calls, retry_after_passes 3");
    println!("driver\tschedules_with_duplicate\tduplicate_rows\twall_ms");
    println!(
        "naive create-retry\t{}\t{}\t{}",
        naive.0,
        naive.1,
        t_naive.as_millis()
    );
    println!(
        "outbox adapter\t{}\t{}\t{}",
        adapter.0,
        adapter.1,
        t_adapter.as_millis()
    );
    assert_eq!(adapter, (0, 0));
    assert!(naive.1 > 0, "the schedules must provoke the duplicate case");
}

/// The located boundary: when a created row stays out of list() for as many
/// list calls as the retry cooldown has passes, lookup-before-create runs
/// before the row is visible and a duplicate can be created.
#[test]
fn synthetic_boundary_list_lag_equal_to_the_cooldown_can_duplicate() {
    let lag = config().retry_after_passes;
    let (with_dup, rows) = tally(Some(lag), adapter_duplicates);
    let (safe, _) = tally(Some(lag - 1), adapter_duplicates);
    println!("SYNTHETIC boundary: lag {lag} -> {with_dup} schedules / {rows} duplicate rows; lag {} -> {safe}", lag - 1);
    assert_eq!(safe, 0);
    assert!(
        with_dup > 0,
        "lag >= retry_after_passes is outside the guarantee"
    );
}

// ─── targeted cases ─────────────────────────────────────────────────────────

fn one_intent(status: ProviderStatus) -> Intent {
    Intent {
        key: fnv1a_64(b"targeted"),
        title: "Ship the thing".into(),
        status,
    }
}

#[test]
fn enqueue_is_durable_and_never_calls_the_provider() {
    let path = root("hot").join("outbox.log");
    let fake = FakeProvider::new(1, 0, Faults::NONE);
    let mut a = open(&path, Mutation::None);
    a.enqueue(one_intent(ProviderStatus::Pending)).unwrap();
    assert_eq!(fake.calls(), 0);
    drop(a);
    let a = open(&path, Mutation::None);
    assert_eq!(a.intents(), &[one_intent(ProviderStatus::Pending)]);
    assert_eq!(
        a.events(),
        &[OutboxEvent::Enqueued {
            key: one_intent(ProviderStatus::Pending).key
        }]
    );
}

#[test]
fn timeout_after_server_side_create_does_not_duplicate() {
    let path = root("timeout").join("outbox.log");
    let fake = FakeProvider::new(2, 1, Faults::NONE);
    fake.script(&[CreateOutcome::TimeoutAfterSuccess]);
    let mut a = open(&path, Mutation::None);
    let intent = one_intent(ProviderStatus::Pending);
    a.enqueue(intent.clone()).unwrap();
    let r = a.run_once(&fake).now_or_never().unwrap().unwrap();
    assert_eq!(r.create_failed, 1);
    for _ in 0..5 {
        a.run_once(&fake).now_or_never().unwrap().unwrap();
    }
    assert_eq!(rows_of(&fake.rows(), &intent).len(), 1);
    assert!(
        a.events()
            .iter()
            .any(|e| matches!(e, OutboxEvent::CreateAcked { .. })),
        "adopted"
    );
    assert!(
        a.events()
            .iter()
            .any(|e| matches!(e, OutboxEvent::Acked { .. })),
        "settled"
    );
}

#[test]
fn http_500_is_retried_and_creates_once() {
    let path = root("500").join("outbox.log");
    let fake = FakeProvider::new(3, 0, Faults::NONE);
    fake.script(&[CreateOutcome::Http500, CreateOutcome::Http500]);
    let mut a = open(&path, Mutation::None);
    let intent = one_intent(ProviderStatus::Pending);
    a.enqueue(intent.clone()).unwrap();
    for _ in 0..12 {
        a.run_once(&fake).now_or_never().unwrap().unwrap();
    }
    let rows = fake.rows();
    assert_eq!(rows_of(&rows, &intent).len(), 1);
}

#[test]
fn crash_between_create_and_ack_resumes_from_the_log_without_duplicate() {
    let path = root("crash").join("outbox.log");
    let fake = FakeProvider::new(4, 2, Faults::NONE);
    fake.script(&[CreateOutcome::CrashAfterSuccess]);
    let intent = one_intent(ProviderStatus::InProgress);
    {
        let mut a = open(&path, Mutation::None);
        a.enqueue(intent.clone()).unwrap();
        assert!(
            a.run_once(&fake).now_or_never().is_none(),
            "the pass dies inside create"
        );
        assert_eq!(
            a.events().last(),
            Some(&OutboxEvent::CreateSent { key: intent.key })
        );
    } // the adapter is gone; only the log remains
    let mut a = open(&path, Mutation::None);
    let first = a.run_once(&fake).now_or_never().unwrap().unwrap();
    assert_eq!(
        first.orphans_cooled, 1,
        "row still hidden by lag: cool down, do not re-create"
    );
    for _ in 0..6 {
        a.run_once(&fake).now_or_never().unwrap().unwrap();
    }
    let rows = fake.rows();
    let mine = rows_of(&rows, &intent);
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0].1, "In Progress");
}

#[test]
fn a_settled_intent_reopens_when_its_status_changes() {
    let path = root("reopen").join("outbox.log");
    let fake = FakeProvider::new(5, 0, Faults::NONE);
    let mut a = open(&path, Mutation::None);
    a.enqueue(one_intent(ProviderStatus::Pending)).unwrap();
    for _ in 0..3 {
        a.run_once(&fake).now_or_never().unwrap().unwrap();
    }
    assert!(a
        .events()
        .iter()
        .any(|e| matches!(e, OutboxEvent::Acked { .. })));
    a.enqueue(one_intent(ProviderStatus::Done)).unwrap();
    for _ in 0..3 {
        a.run_once(&fake).now_or_never().unwrap().unwrap();
    }
    let rows = fake.rows();
    let mine = rows_of(&rows, &one_intent(ProviderStatus::Done));
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0].1, "Done");
}

#[test]
fn every_record_round_trips_through_the_codec() {
    use super::{decode, encode, Record};
    let k = 0xdead_beef_u64;
    let events = [
        OutboxEvent::Enqueued { key: k },
        OutboxEvent::CreateSent { key: k },
        OutboxEvent::CreateAcked {
            key: k,
            provider_id: "op-7\t|x".into(),
            status: ProviderStatus::InProgress,
        },
        OutboxEvent::StatusSent {
            key: k,
            status: ProviderStatus::Done,
        },
        OutboxEvent::Acked { key: k },
        OutboxEvent::Failed {
            key: k,
            retry_after_ticks: 9,
        },
        OutboxEvent::Ticked { key: k },
    ];
    for e in events {
        match decode(&encode(&Record::Event(e.clone()))) {
            Some(Record::Event(back)) => assert_eq!(back, e),
            _ => panic!("{e:?} did not round-trip"),
        }
    }
    let i = Intent {
        key: k,
        title: "t é".into(),
        status: ProviderStatus::Done,
    };
    assert!(
        matches!(decode(&encode(&Record::Intent(i.clone()))), Some(Record::Intent(b)) if b == i)
    );
}
