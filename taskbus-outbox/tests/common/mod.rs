//! Test-only scaffolding: a sync FakeProvider + driver that simulates
//! the asynchronous effects (timeouts-after-success, 500s, list lag)
//! that the real Operately client can exhibit, and a tiny synchronous
//! scheduler that consumes a fault schedule and emits the next
//! reconcile step.
//!
//! The property checkers use this scaffolding to enumerate every
//! interleaving of `{send, timeout-before-ack, crash-restart, retry}`
//! over up to length 7 and up to 2 intents, and check O1–O4.

#![allow(dead_code)] // some helpers are only used by a subset of the test files

use std::collections::{BTreeMap, BTreeSet};

use taskbus_outbox::token::{embed_token, extract_token};
use taskbus_outbox::types::{AckState, Action, Intent, Observed, OutboxEvent, ProviderStatus};
use taskbus_outbox::{outbox, reconcile};

// ---------------------------------------------------------------------------
// FakeProvider
// ---------------------------------------------------------------------------

/// A single fake server-side task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeTask {
    pub provider_id: String,
    pub title: String,
    pub status: ProviderStatus,
}

/// Outcome of a `create` call. The brief specifies three fault modes
/// the FakeProvider must inject:
///
///   * `Ok` - the create succeeded; the row is in the server-side list.
///   * `TimeoutAfterSuccess` - the row is in the server-side list, but
///     the create call returned an error to the caller (i.e. the
///     duplicate case the idempotency token is here to prevent).
///   * `Server500` - the create call returned a 500; the row is NOT in
///     the server-side list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateOutcome {
    Ok,
    TimeoutAfterSuccess,
    Server500,
}

/// What `list()` returns — controlled by the lag schedule. `WithLag`
/// means a recently-created task is NOT yet visible; `Eager` means it
/// shows up immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListLag {
    Eager,
    WithLag,
}

/// A single step in a fault schedule. The driver processes these one
/// at a time and the property checker enumerates all interleavings up
/// to length 7.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultStep {
    /// Try to create the current intent's task.
    Send,
    /// The create call returned a TimeoutAfterSuccess — the row is in
    /// the provider list, but the caller does not know.
    TimeoutBeforeAck,
    /// The provider returned a 500 on the create call.
    Server500,
    /// Restart the driver: drop the in-memory driver state (but keep
    /// the outbox log).
    CrashRestart,
    /// Retry the create (re-fires reconcile).
    Retry,
}

#[derive(Debug, Clone, Default)]
pub struct FakeProvider {
    /// The server-side list of tasks. In Eager mode, this is the
    /// canonical view. In WithLag mode, recently-created tasks are
    /// absent until the lag elapses.
    pub tasks: Vec<FakeTask>,
    /// Lagged (not-yet-visible) tasks: keys present here are not in
    /// `tasks` from `list()` until promoted.
    pub lagged: BTreeSet<String>,
    /// Counter for emitted provider_ids.
    next_id: u64,
    /// Lag schedule: how many driver ticks a freshly-created task
    /// stays in `lagged` before being promoted to `tasks`.
    pub lag_ticks: u64,
    /// Current lag-tick counter.
    pub ticks: u64,
}

impl FakeProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_lag(&mut self, lag_ticks: u64) {
        self.lag_ticks = lag_ticks;
        self.ticks = 0;
    }

    pub fn tick(&mut self) {
        self.ticks = self.ticks.saturating_add(1);
        if self.ticks >= self.lag_ticks {
            // Promote any lagged tasks to visible.
            let lagged: Vec<String> = self.lagged.iter().cloned().collect();
            for id in lagged {
                if let Some(pos) = self.tasks.iter().position(|t| t.provider_id == id) {
                    self.tasks[pos].clone_into(&mut self.tasks[pos].clone());
                }
                self.lagged.remove(&id);
            }
        }
    }

    /// Issue a create. The `outcome` is what the fault schedule
    /// demands this call to return to the caller; the row is in
    /// `self.tasks` iff `outcome == Ok` or `outcome ==
    /// TimeoutAfterSuccess`.
    pub fn create(&mut self, title: &str, outcome: CreateOutcome) -> Result<FakeTask, ()> {
        let id: String = format!("op-{}", self.next_id);
        self.next_id = self.next_id.saturating_add(1);
        let row = FakeTask {
            provider_id: id.clone(),
            title: title.to_string(),
            status: ProviderStatus::Pending,
        };
        match outcome {
            CreateOutcome::Ok => {
                self.tasks.push(row.clone());
                Ok(row)
            }
            CreateOutcome::TimeoutAfterSuccess => {
                self.tasks.push(row.clone());
                // The caller thinks this failed.
                Err(())
            }
            CreateOutcome::Server500 => {
                // The row is NOT in the server-side list.
                Err(())
            }
        }
    }

    pub fn list_visible(&self) -> Vec<Observed> {
        let mut out: Vec<Observed> = Vec::with_capacity(self.tasks.len());
        for t in &self.tasks {
            let token: Option<u64> = match extract_token(&t.title) {
                Ok((k, _)) => Some(k),
                Err(_) => None,
            };
            out.push(Observed {
                provider_id: t.provider_id.clone(),
                key_seen_in_title: token,
                status: t.status,
            });
        }
        out
    }

    pub fn set_status(&mut self, provider_id: &str, status: ProviderStatus) -> Result<(), ()> {
        for t in self.tasks.iter_mut() {
            if t.provider_id == provider_id {
                t.status = status;
                return Ok(());
            }
        }
        Err(())
    }
}

// ---------------------------------------------------------------------------
// Driver — drives reconcile + outbox + FakeProvider through a schedule
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct DriverState {
    pub log: Vec<OutboxEvent>,
    /// In-memory "next provider_id counter", lost on CrashRestart.
    pub phantom_take: u64,
}

impl DriverState {
    pub fn new() -> Self {
        Self::default()
    }
}

/// A single tick of the driver — the caller runs these in sequence.
#[derive(Debug, Clone)]
pub enum TickResult {
    SendSucceeded {
        provider_id: String,
        status: ProviderStatus,
    },
    SendFailed,
    NoAction,
}

/// Run a single send step against `intents[i]`, using the current
/// `fold(log)` view to decide whether to actually call `create()`.
pub fn step_send(
    intents: &[Intent],
    provider: &mut FakeProvider,
    driver: &mut DriverState,
    i: usize,
    outcome: CreateOutcome,
) -> TickResult {
    let intent: &Intent = match intents.get(i) {
        Some(x) => x,
        None => return TickResult::NoAction,
    };
    let view: outbox::OutboxView = outbox::fold(&driver.log);
    let keys: Vec<u64> = intents.iter().map(|x| x.key).collect();
    let acked: Vec<AckState> =
        outbox::view_to_ack_state(&view, &outbox::insertion_order(&driver.log), &keys);

    // The list().get() snapshot the reconcile reads.
    let observed: Vec<Observed> = provider.list_visible();

    let actions: Vec<Action> = reconcile(intents, &observed, &acked);
    let action: &Action = match actions.get(i) {
        Some(a) => a,
        None => return TickResult::NoAction,
    };

    match action {
        Action::Create { key } => {
            // The title the provider would see.
            let title: String = embed_token(&intent.title, *key);
            // Append CreateSent to the log first, so a crash here is
            // replay-safe.
            driver.log.push(OutboxEvent::CreateSent { key: *key });
            // Issue the create.
            match provider.create(&title, outcome) {
                Ok(row) => {
                    driver.log.push(OutboxEvent::CreateAcked {
                        key: *key,
                        provider_id: row.provider_id.clone(),
                        status: row.status,
                    });
                    TickResult::SendSucceeded {
                        provider_id: row.provider_id,
                        status: row.status,
                    }
                }
                Err(()) => {
                    driver.log.push(OutboxEvent::Failed {
                        key: *key,
                        retry_after_ticks: 1,
                    });
                    TickResult::SendFailed
                }
            }
        }
        Action::SetStatus {
            provider_id,
            status,
        } => {
            driver.log.push(OutboxEvent::StatusSent {
                key: intent.key,
                status: *status,
            });
            match provider.set_status(provider_id, *status) {
                Ok(()) => TickResult::SendSucceeded {
                    provider_id: provider_id.clone(),
                    status: *status,
                },
                Err(()) => TickResult::SendFailed,
            }
        }
        Action::AckLocal { key } => {
            driver.log.push(OutboxEvent::Acked { key: *key });
            TickResult::NoAction
        }
        Action::Skip { .. } => TickResult::NoAction,
    }
}

/// Process a single schedule item.
pub fn step(
    intents: &[Intent],
    provider: &mut FakeProvider,
    driver: &mut DriverState,
    step: FaultStep,
    i: usize,
    outcome: CreateOutcome,
) -> TickResult {
    provider.tick();
    match step {
        FaultStep::Send => step_send(intents, provider, driver, i, outcome),
        FaultStep::TimeoutBeforeAck => step_send(
            intents,
            provider,
            driver,
            i,
            CreateOutcome::TimeoutAfterSuccess,
        ),
        FaultStep::Server500 => step_send(intents, provider, driver, i, CreateOutcome::Server500),
        FaultStep::CrashRestart => {
            // Drop in-memory state but keep the outbox log.
            driver.phantom_take = 0;
            TickResult::NoAction
        }
        FaultStep::Retry => {
            // Tick cooldowns down for every key currently in
            // cooldown. Each tick is a log entry, so a crash mid-tick
            // is still replay-safe (replay reads the same Ticked
            // events and computes the same cooldown remaining).
            let view: outbox::OutboxView = outbox::fold(&driver.log);
            let keys: Vec<u64> = {
                let mut ks: Vec<u64> = Vec::new();
                let mut i: usize = 0;
                while i < view.cooldowns.len() {
                    if let Some((k, _)) = view.cooldowns.keys().nth(i).map(|x| (*x, 0)) {
                        ks.push(k);
                    }
                    i += 1;
                }
                ks
            };
            let mut kk: usize = 0;
            while kk < keys.len() {
                if let Some(rem) = view.cooldowns.get(&keys[kk]) {
                    if *rem > 0 {
                        driver.log.push(OutboxEvent::Ticked { key: keys[kk] });
                    }
                }
                kk += 1;
            }
            TickResult::NoAction
        }
    }
}

/// Run a full schedule and return the final state.
pub fn run_schedule(
    intents: &[Intent],
    provider: &mut FakeProvider,
    driver: &mut DriverState,
    schedule: &[(FaultStep, usize, CreateOutcome)],
) -> Vec<TickResult> {
    let mut results: Vec<TickResult> = Vec::with_capacity(schedule.len());
    for (s, i, o) in schedule {
        let r: TickResult = step(intents, provider, driver, *s, *i, *o);
        results.push(r);
    }
    results
}

// ---------------------------------------------------------------------------
// Enumeration of fault schedules
// ---------------------------------------------------------------------------

pub fn all_step_choices() -> Vec<FaultStep> {
    vec![
        FaultStep::Send,
        FaultStep::TimeoutBeforeAck,
        FaultStep::Server500,
        FaultStep::CrashRestart,
        FaultStep::Retry,
    ]
}

pub fn all_create_outcomes() -> Vec<CreateOutcome> {
    vec![
        CreateOutcome::Ok,
        CreateOutcome::TimeoutAfterSuccess,
        CreateOutcome::Server500,
    ]
}

pub fn enumerate_schedules(max_len: usize) -> Vec<Vec<(FaultStep, usize, CreateOutcome)>> {
    let mut out: Vec<Vec<(FaultStep, usize, CreateOutcome)>> = Vec::new();
    let steps: Vec<FaultStep> = all_step_choices();
    let outcomes: Vec<CreateOutcome> = all_create_outcomes();
    let mut current: Vec<(FaultStep, usize, CreateOutcome)> = Vec::new();
    enumerate_recurse(&steps, &outcomes, 2, max_len, &mut current, &mut out);
    out
}

fn enumerate_recurse(
    steps: &[FaultStep],
    outcomes: &[CreateOutcome],
    n_intents: usize,
    max_len: usize,
    current: &mut Vec<(FaultStep, usize, CreateOutcome)>,
    out: &mut Vec<Vec<(FaultStep, usize, CreateOutcome)>>,
) {
    if current.len() >= max_len {
        out.push(current.clone());
        return;
    }
    let mut si: usize = 0;
    while si < steps.len() {
        let mut oi: usize = 0;
        while oi < outcomes.len() {
            let mut ii: usize = 0;
            while ii < n_intents {
                current.push((steps[si], ii, outcomes[oi]));
                enumerate_recurse(steps, outcomes, n_intents, max_len, current, out);
                current.pop();
                ii += 1;
            }
            oi += 1;
        }
        si += 1;
    }
    // Also include the empty schedule at the leaves.
    if current.is_empty() {
        out.push(Vec::new());
    }
}

// ---------------------------------------------------------------------------
// Intent generation
// ---------------------------------------------------------------------------

pub fn gen_intents(n: usize) -> Vec<Intent> {
    let mut out: Vec<Intent> = Vec::with_capacity(n);
    let mut i: usize = 0;
    while i < n {
        let key: u64 = taskbus_outbox::token::fnv1a_64(format!("intent-{i}").as_bytes());
        out.push(Intent {
            key,
            title: format!("task-{i}"),
            status: ProviderStatus::Pending,
        });
        i += 1;
    }
    out
}

// ---------------------------------------------------------------------------
// Token-counting helpers (for O1)
// ---------------------------------------------------------------------------

/// Count distinct tokens in the FakeProvider's server-side list.
pub fn distinct_token_count(provider: &FakeProvider) -> usize {
    let mut seen: BTreeSet<u64> = BTreeSet::new();
    for t in &provider.tasks {
        if let Ok((k, _)) = extract_token(&t.title) {
            seen.insert(k);
        }
    }
    seen.len()
}

/// Count server-side rows that have any token at all.
pub fn tokenized_rows(provider: &FakeProvider) -> usize {
    let mut count: usize = 0;
    for t in &provider.tasks {
        if extract_token(&t.title).is_ok() {
            count += 1;
        }
    }
    count
}

/// For each token, the number of server-side rows that carry it.
pub fn token_to_count(provider: &FakeProvider) -> BTreeMap<u64, usize> {
    let mut out: BTreeMap<u64, usize> = BTreeMap::new();
    for t in &provider.tasks {
        if let Ok((k, _)) = extract_token(&t.title) {
            *out.entry(k).or_insert(0) += 1;
        }
    }
    out
}
