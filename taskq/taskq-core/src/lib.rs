//! taskq-core — the pure integer fold over a leased task queue's event stream.
//!
//! This crate is the "model" half of the taskq migration that retires
//! `conduit/src/hcom.rs`. It contains **zero IO**: every public API takes an
//! in-memory [`State`] and either folds an [`Event`] or runs a query against
//! the folded state. The IO-bound adapter that materializes this state from
//! a `iotadb_log::Log` lives in `taskq` (the sibling crate).
//!
//! ## State machine (per task, integer-keyed)
//!
//! ```text
//!                ┌──────────────── Done ───────────────┐
//! Pending ─claim─►│              ▲                      │
//!                │              │ Done                 │
//!                ▼              │                      ▼
//!            Leased {worker, deadline}      ─fail─►  Pending (retry_at)  ── N fails ──► Dead
//!                │                                       ▲
//!                └───expire──► Pending (bumped fence) ───┘
//! ```
//!
//! Tasks start Pending immediately after an [`Event::Enqueued`]. They become
//! `Leased` when [`State::claim`] runs against them and the worker holds the
//! lease until [`State::done`]/[`State::fail`]/[`State::release`] (or a Tick past
//! its deadline returns it to Pending with a bumped fence).
//!
//! All events — including `Enqueued` — carry `task_id: u64`. The id is the
//! log offset where the `Enqueued` event was appended, which is unique by
//! construction (it is monotonically assigned by the durable log on every
//! successful append). This is the fix for the old `t{secs}-{micros}` id
//! scheme that collided across processes.
//!
//! The pure fold has no clock. Time is supplied explicitly via
//! [`Event::Tick { now }`]; folding a Tick fires expiry: every `Leased` task
//! whose `deadline < now` transitions back to `Pending` and its fence is
//! bumped. [`State::claim`] is `Tick { now }` followed by `Claimed`, and the
//! adapter logs both, so expiry replays exactly as it happened live.
//!
//! ## Aeneas-extractability
//!
//! The fold body uses only integer arithmetic, `BTreeMap`/`Vec`, and string
//! ownership. There are no `HashMap`s (ordered iteration is required by the
//! FIFO claim semantics), no closures in the fold's pure surface, no
//! trait objects, no `unsafe`, no `f32`/`f64`. The crate is
//! `#[forbid(unsafe_code)]`.
//!
//! ## Fence semantics
//!
//! The fold tracks a per-task `fence: u64` integer in the [`TaskEntry`]
//! (independent of [`TaskState`], which only carries the visible state). A
//! fresh claim bumps fence to `fence + 1`; expiry also bumps fence; nothing
//! ever resets it, so a fence value is never reissued for a task. A
//! stale-fence heartbeat/done/fail/release is dropped silently (the fold
//! records the event offset in the event log so it can be replayed
//! identically, but the state stays unchanged).

#![forbid(unsafe_code)]
#![allow(clippy::needless_pass_by_value)]

use std::collections::BTreeMap;

/// How many times a task may fail before it transitions to `Dead`. The
/// default matches the brief's "Dead after N failures" — N is 3.
pub const DEFAULT_MAX_FAILURES: u32 = 3;

/// Default lease duration in ticks for an automatic claim.
pub const DEFAULT_LEASE_TICKS: u64 = 1000;

/// A monotonic fence token. A holder of fence F can act on a task only
/// while the task's currently-stored fence is F. Any event with a stale
/// fence (current != event.fence) is dropped silently by the fold.
pub type Fence = u64;

/// A single event in the queue's event log. Every variant is total.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A new task entered the queue.
    Enqueued {
        task_id: u64,
        target: String,
        payload_offset: u64,
        payload_len: u64,
    },
    /// A worker claimed the task.
    Claimed {
        task_id: u64,
        worker: String,
        deadline_tick: u64,
    },
    /// Worker extended its lease. Fence check on the matching task.
    Heartbeat {
        task_id: u64,
        fence: Fence,
        deadline_tick: u64,
    },
    /// Worker successfully completed the task. Fence check.
    Done { task_id: u64, fence: Fence },
    /// Worker could not complete the task. Fence check.
    Failed {
        task_id: u64,
        fence: Fence,
        retry_at_tick: u64,
    },
    /// Worker voluntarily released the task. Fence check.
    Released { task_id: u64, fence: Fence },
    /// Pure-clock advance.
    Tick { now: u64 },
}

impl Event {
    /// The task_id this event addresses, or `None` for `Tick`.
    pub fn task_id(&self) -> Option<u64> {
        match self {
            Event::Enqueued { task_id, .. }
            | Event::Claimed { task_id, .. }
            | Event::Heartbeat { task_id, .. }
            | Event::Done { task_id, .. }
            | Event::Failed { task_id, .. }
            | Event::Released { task_id, .. } => Some(*task_id),
            Event::Tick { .. } => None,
        }
    }
}

/// Per-task state, keyed by task_id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskState {
    /// Available to be claimed; may have a `retry_at` from a prior
    /// failure (when `retry_at > 0`, only a claim with `now >= retry_at`
    /// will pick this task up).
    Pending { retry_at: u64 },
    /// Currently held by `worker` until `deadline`. The associated
    /// fence lives in [`TaskEntry`], not here.
    Leased { worker: String, deadline: u64 },
    /// Successfully completed. Terminal.
    Done,
    /// Exceeded `max_failures`. Terminal.
    Dead,
}

impl TaskState {
    /// The `retry_at` value if `Pending`, otherwise `0`.
    pub fn retry_at(&self) -> u64 {
        if let Self::Pending { retry_at } = self {
            *retry_at
        } else {
            0
        }
    }
    /// The `worker` if `Leased`, otherwise `""`.
    pub fn leased_worker(&self) -> &str {
        if let Self::Leased { worker, .. } = self {
            worker.as_str()
        } else {
            ""
        }
    }
    /// The `deadline` if `Leased`, otherwise `0`.
    pub fn leased_deadline(&self) -> u64 {
        if let Self::Leased { deadline, .. } = self {
            *deadline
        } else {
            0
        }
    }
}

impl TaskState {
    /// Stable discriminant.
    pub fn kind(&self) -> TaskStateKind {
        match self {
            TaskState::Pending { .. } => TaskStateKind::Pending,
            TaskState::Leased { .. } => TaskStateKind::Leased,
            TaskState::Done => TaskStateKind::Done,
            TaskState::Dead => TaskStateKind::Dead,
        }
    }
}

/// Stable discriminant of [`TaskState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskStateKind {
    Pending,
    Leased,
    Done,
    Dead,
}

/// The folded queue state.
#[derive(Clone, Debug)]
pub struct State {
    tasks: BTreeMap<u64, TaskEntry>,
    /// Monotonically growing tick value of the most recent `Tick` event
    /// or claim. Claims without an explicit `Tick` still update `now`.
    now: u64,
    max_failures: u32,
    event_count: u64,
    last_offset: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct TaskEntry {
    pub state: TaskState,
    /// Fence held while this task is leased; 0 when not leased. Survives
    /// across an expiry transition back to Pending — the bump on expiry
    /// invalidates any old worker's in-flight events.
    pub fence: Fence,
    pub failures: u32,
    pub enqueued_at_offset: u64,
}

impl TaskEntry {
    /// `true` if the task is `Leased` and its fence matches `f`.
    fn fence_matches(&self, f: Fence) -> bool {
        matches!(self.state, TaskState::Leased { .. }) && self.fence == f
    }
}

impl State {
    /// Construct an empty state with the default max-failures.
    pub fn new() -> Self {
        Self::new_with_max_failures(DEFAULT_MAX_FAILURES)
    }

    /// Construct an empty state with a caller-supplied max-failures.
    pub fn new_with_max_failures(max_failures: u32) -> Self {
        let mf = if max_failures == 0 { 1 } else { max_failures };
        Self {
            tasks: BTreeMap::new(),
            now: 0,
            max_failures: mf,
            event_count: 0,
            last_offset: None,
        }
    }

    /// Most recent `now` observed by the fold.
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Max-failure threshold.
    pub fn max_failures(&self) -> u32 {
        self.max_failures
    }

    /// Number of events folded so far.
    pub fn event_count(&self) -> u64 {
        self.event_count
    }

    /// Set the checkpoint offset (log offset of the most recently folded event).
    pub fn set_last_offset(&mut self, offset: u64) {
        self.last_offset = Some(offset);
    }

    /// The checkpoint offset, or `None` if no event has been folded yet.
    pub fn last_offset(&self) -> Option<u64> {
        self.last_offset
    }

    /// Number of tasks in the in-memory map (across all states).
    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    /// `true` if no tasks are tracked.
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Current state of a specific task, or `None` if unknown.
    pub fn state_of(&self, task_id: u64) -> Option<&TaskState> {
        self.tasks.get(&task_id).map(|e| &e.state)
    }

    /// `&mut` view of the per-task map. Exposed for the property
    /// checkers in `tests/properties.rs` so they can construct mutants
    /// by altering specific task entries (e.g. force-claim a second
    /// leased task). Not intended for production use.
    #[doc(hidden)]
    pub fn tasks_mut(&mut self) -> &mut BTreeMap<u64, TaskEntry> {
        &mut self.tasks
    }

    /// Read-only `&` view of the per-task map. Same as `tasks_mut` but
    /// non-mutating.
    #[doc(hidden)]
    pub fn tasks_ref(&self) -> &BTreeMap<u64, TaskEntry> {
        &self.tasks
    }

    /// Read-only view of the `TaskEntry` for a task (state + fence +
    /// failures + enqueued offset). Property checkers use this to
    /// assert invariants without re-implementing the fold's structure.
    #[doc(hidden)]
    pub fn entry_of(&self, task_id: u64) -> Option<&TaskEntry> {
        self.tasks.get(&task_id)
    }

    /// Test-only mutator: force a task into the `Leased` state with
    /// a new fence bump. Used by the Q1 mutant (which claims first
    /// pending regardless of existing leases) and by other mutants
    /// that need to set up state without going through `apply`.
    #[doc(hidden)]
    pub fn force_lease(&mut self, task_id: u64, worker: String, deadline: u64) -> bool {
        if let Some(entry) = self.tasks.get_mut(&task_id) {
            entry.fence = entry.fence.saturating_add(1);
            entry.state = TaskState::Leased { worker, deadline };
            true
        } else {
            false
        }
    }

    /// Test-only mutator: force a task back to `Pending`.
    #[doc(hidden)]
    pub fn force_pending(&mut self, task_id: u64, retry_at: u64) -> bool {
        if let Some(entry) = self.tasks.get_mut(&task_id) {
            entry.state = TaskState::Pending { retry_at };
            entry.fence = 0;
            true
        } else {
            false
        }
    }

    /// Test-only mutator: force a task to `Done`.
    #[doc(hidden)]
    pub fn force_done(&mut self, task_id: u64) -> bool {
        if let Some(entry) = self.tasks.get_mut(&task_id) {
            entry.state = TaskState::Done;
            entry.fence = 0;
            true
        } else {
            false
        }
    }

    /// Test-only mutator: mutate a leased task's deadline.
    #[doc(hidden)]
    pub fn force_set_deadline(&mut self, task_id: u64, deadline: u64) -> bool {
        if let Some(entry) = self.tasks.get_mut(&task_id) {
            if let TaskState::Leased { deadline: d, .. } = &mut entry.state {
                *d = deadline;
                return true;
            }
        }
        false
    }

    /// Test-only mutator: bump a task's failure count and transition
    /// to Pending (or Dead if it crosses `max_failures`).
    #[doc(hidden)]
    pub fn force_fail(&mut self, task_id: u64, retry_at_tick: u64) -> bool {
        if let Some(entry) = self.tasks.get_mut(&task_id) {
            if !matches!(entry.state, TaskState::Leased { .. }) {
                return false;
            }
            entry.failures = entry.failures.saturating_add(1);
            let next = entry.failures;
            entry.fence = 0;
            entry.state = if next >= self.max_failures {
                TaskState::Dead
            } else {
                TaskState::Pending {
                    retry_at: retry_at_tick,
                }
            };
            true
        } else {
            false
        }
    }

    /// Live fence of a task (0 if not leased; matches the lease's fence
    /// while leased).
    pub fn fence_of(&self, task_id: u64) -> Fence {
        self.tasks.get(&task_id).map(|e| e.fence).unwrap_or(0)
    }

    /// Failure count of a specific task.
    pub fn failures_of(&self, task_id: u64) -> u32 {
        self.tasks.get(&task_id).map(|e| e.failures).unwrap_or(0)
    }

    /// The offset where the `Enqueued` event for `task_id` lives.
    pub fn enqueued_offset_of(&self, task_id: u64) -> Option<u64> {
        self.tasks.get(&task_id).map(|e| e.enqueued_at_offset)
    }

    /// All pending task ids in FIFO order.
    pub fn pending_ids(&self) -> Vec<u64> {
        let mut ids: Vec<(u64, u64)> = self
            .tasks
            .iter()
            .filter_map(|(id, e)| match &e.state {
                TaskState::Pending { .. } => Some((*id, e.enqueued_at_offset)),
                _ => None,
            })
            .collect();
        ids.sort_by_key(|(id, off)| (*off, *id));
        ids.into_iter().map(|(id, _)| id).collect()
    }

    /// All leased task ids.
    pub fn leased_ids(&self) -> Vec<u64> {
        self.tasks
            .iter()
            .filter_map(|(id, e)| match &e.state {
                TaskState::Leased { .. } => Some(*id),
                _ => None,
            })
            .collect()
    }

    /// All done task ids.
    pub fn done_ids(&self) -> Vec<u64> {
        self.tasks
            .iter()
            .filter_map(|(id, e)| match &e.state {
                TaskState::Done => Some(*id),
                _ => None,
            })
            .collect()
    }

    /// All dead task ids.
    pub fn dead_ids(&self) -> Vec<u64> {
        self.tasks
            .iter()
            .filter_map(|(id, e)| match &e.state {
                TaskState::Dead => Some(*id),
                _ => None,
            })
            .collect()
    }

    /// Fold one event.
    pub fn apply(&mut self, event: &Event) {
        self.event_count = self.event_count.saturating_add(1);
        match *event {
            Event::Enqueued {
                task_id,
                ref target,
                payload_offset,
                payload_len,
            } => {
                let _ = target;
                let _ = (payload_offset, payload_len);
                self.tasks.entry(task_id).or_insert_with(|| TaskEntry {
                    state: TaskState::Pending { retry_at: 0 },
                    fence: 0,
                    failures: 0,
                    enqueued_at_offset: task_id,
                });
            }
            Event::Claimed {
                task_id,
                ref worker,
                deadline_tick,
            } => {
                if let Some(entry) = self.tasks.get_mut(&task_id) {
                    match entry.state {
                        TaskState::Pending { retry_at } => {
                            if retry_at > self.now {
                                return;
                            }
                            let new_fence = entry.fence.saturating_add(1);
                            entry.fence = new_fence;
                            entry.state = TaskState::Leased {
                                worker: worker.clone(),
                                deadline: deadline_tick,
                            };
                        }
                        _ => {
                            // Already leased / done / dead — silently ignore.
                        }
                    }
                }
            }
            Event::Heartbeat {
                task_id,
                fence,
                deadline_tick,
            } => {
                if let Some(entry) = self.tasks.get_mut(&task_id) {
                    if entry.fence_matches(fence) {
                        if let TaskState::Leased { deadline, .. } = &mut entry.state {
                            *deadline = deadline_tick;
                        }
                    }
                    // else: stale fence, drop silently (Q2).
                }
            }
            Event::Done { task_id, fence } => {
                if let Some(entry) = self.tasks.get_mut(&task_id) {
                    if entry.fence_matches(fence) {
                        // The fence is kept, never reset: fences are
                        // monotonic per task so a fence is never reissued.
                        entry.state = TaskState::Done;
                    }
                }
            }
            Event::Failed {
                task_id,
                fence,
                retry_at_tick,
            } => {
                if let Some(entry) = self.tasks.get_mut(&task_id) {
                    if entry.fence_matches(fence) {
                        entry.failures = entry.failures.saturating_add(1);
                        let next = entry.failures;
                        // Fence kept (monotonic): resetting it to 0 let the
                        // next claim reissue fence 1, so a delayed Done from
                        // the failed holder was accepted against the new
                        // holder's lease.
                        entry.state = if next >= self.max_failures {
                            TaskState::Dead
                        } else {
                            TaskState::Pending {
                                retry_at: retry_at_tick,
                            }
                        };
                    }
                }
            }
            Event::Released { task_id, fence } => {
                if let Some(entry) = self.tasks.get_mut(&task_id) {
                    if entry.fence_matches(fence) {
                        // Fence kept (monotonic), as for Failed.
                        entry.state = TaskState::Pending { retry_at: 0 };
                    }
                }
            }
            Event::Tick { now } => {
                self.now = now;
                // Expiry is part of the fold, not a side effect of a query:
                // every lease whose deadline is before `now` returns to
                // Pending with a bumped fence. Because the adapter logs the
                // Tick before the Claimed it precedes, a replay of the log
                // fires exactly the expiries the live handle fired.
                for entry in self.tasks.values_mut() {
                    if let TaskState::Leased { deadline, .. } = entry.state {
                        if deadline < now {
                            entry.fence = entry.fence.saturating_add(1);
                            entry.state = TaskState::Pending { retry_at: 0 };
                        }
                    }
                }
            }
        }
    }

    /// The task the next [`State::claim`] at `now` would lease, without
    /// changing anything: the oldest task (FIFO by enqueue offset) that is
    /// Pending with `retry_at <= now`, or Leased with an expired deadline
    /// (`deadline < now`, which the claim's Tick returns to Pending first).
    pub fn next_claimable(&self, now: u64) -> Option<u64> {
        let mut best: Option<(u64, u64)> = None;
        for (id, entry) in self.tasks.iter() {
            if Self::claimable_entry(entry, now) {
                let key = (entry.enqueued_at_offset, *id);
                if best.map_or(true, |b| key < b) {
                    best = Some(key);
                }
            }
        }
        best.map(|(_, id)| id)
    }

    /// `true` if `task_id` exists and a claim at `now` would lease it.
    pub fn is_claimable(&self, task_id: u64, now: u64) -> bool {
        self.tasks
            .get(&task_id)
            .is_some_and(|e| Self::claimable_entry(e, now))
    }

    fn claimable_entry(entry: &TaskEntry, now: u64) -> bool {
        match entry.state {
            TaskState::Pending { retry_at } => retry_at <= now,
            TaskState::Leased { deadline, .. } => deadline < now,
            TaskState::Done | TaskState::Dead => false,
        }
    }

    /// Lease `task_id` specifically (not the FIFO head) if it is claimable
    /// at `now`. Same event sequence as [`State::claim`]:
    /// `Tick { now }` then `Claimed`.
    pub fn claim_task(&mut self, task_id: u64, worker: &str, now: u64) -> Option<Claim> {
        self.apply(&Event::Tick { now });
        if !self.is_claimable(task_id, now) {
            return None;
        }
        self.lease(task_id, worker, now)
    }

    fn lease(&mut self, task_id: u64, worker: &str, now: u64) -> Option<Claim> {
        let deadline = now.saturating_add(DEFAULT_LEASE_TICKS);
        self.apply(&Event::Claimed {
            task_id,
            worker: worker.to_owned(),
            deadline_tick: deadline,
        });
        let entry = self.tasks.get(&task_id)?;
        match &entry.state {
            TaskState::Leased {
                worker: w,
                deadline: d,
            } if w == worker && *d == deadline => Some(Claim {
                task_id,
                deadline,
                fence: entry.fence,
                worker: worker.to_owned(),
            }),
            _ => None,
        }
    }

    /// Claim the oldest Pending task whose `retry_at <= now`.
    ///
    /// First fires expiry: any task that is `Leased` with `deadline < now`
    /// has its fence bumped and transitions back to Pending (Q3: expiry
    /// fires exactly once per lease, no double-bump).
    ///
    /// Implemented as exactly the events the adapter logs — `Tick { now }`
    /// (which fires expiry) then `Claimed` for [`State::next_claimable`] — so
    /// the in-memory result and a replay of those two events agree.
    pub fn claim(&mut self, worker: &str, now: u64) -> Option<Claim> {
        self.apply(&Event::Tick { now });
        let task_id = self.next_claimable(now)?;
        self.lease(task_id, worker, now)
    }
}

impl Default for State {
    fn default() -> Self {
        Self::new()
    }
}

/// A successful claim, returned by [`State::claim`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub task_id: u64,
    pub deadline: u64,
    pub fence: Fence,
    pub worker: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fold_enqueue_then_done_round_trip() {
        let mut s = State::new();
        s.apply(&Event::Enqueued {
            task_id: 0,
            target: "k".into(),
            payload_offset: 0,
            payload_len: 0,
        });
        s.apply(&Event::Tick { now: 1 });
        let c = s.claim("w", 1).expect("claim must succeed");
        assert_eq!(c.task_id, 0);
        assert_eq!(c.worker, "w");
        assert!(c.fence >= 1, "first lease gets a non-zero fence");
        s.apply(&Event::Done {
            task_id: 0,
            fence: c.fence,
        });
        assert_eq!(s.state_of(0), Some(&TaskState::Done));
        assert!(s.pending_ids().is_empty());
    }

    #[test]
    fn duplicate_enqueue_is_idempotent() {
        let mut s = State::new();
        s.apply(&Event::Enqueued {
            task_id: 5,
            target: "k".into(),
            payload_offset: 5,
            payload_len: 5,
        });
        s.apply(&Event::Enqueued {
            task_id: 5,
            target: "k".into(),
            payload_offset: 5,
            payload_len: 5,
        });
        assert_eq!(s.len(), 1, "duplicate Enqueued for the same id is a no-op");
    }

    #[test]
    fn stale_fence_heartbeat_is_dropped() {
        let mut s = State::new();
        s.apply(&Event::Enqueued {
            task_id: 0,
            target: "k".into(),
            payload_offset: 0,
            payload_len: 0,
        });
        s.apply(&Event::Tick { now: 1 });
        let c = s.claim("w", 1).unwrap();
        s.apply(&Event::Heartbeat {
            task_id: 0,
            fence: c.fence + 999,
            deadline_tick: c.deadline + 10,
        });
        if let Some(TaskState::Leased { deadline, .. }) = s.state_of(0) {
            assert_eq!(*deadline, c.deadline);
        } else {
            unreachable!();
        }
    }

    #[test]
    fn expiry_returns_lease_to_pending_and_bumps_fence() {
        let mut s = State::new();
        s.apply(&Event::Enqueued {
            task_id: 0,
            target: "k".into(),
            payload_offset: 0,
            payload_len: 0,
        });
        s.apply(&Event::Tick { now: 1 });
        let c1 = s.claim("w", 1).unwrap();
        let old_fence = c1.fence;
        let new_claim = s
            .claim("w2", c1.deadline + 1)
            .expect("second claim after expiry");
        assert_eq!(new_claim.task_id, 0);
        assert!(new_claim.fence > old_fence, "fence must bump after expiry");
        if let Some(TaskState::Leased { worker, .. }) = s.state_of(0) {
            assert_eq!(worker, "w2");
        } else {
            unreachable!();
        }
    }

    #[test]
    fn done_with_stale_fence_is_dropped() {
        let mut s = State::new();
        s.apply(&Event::Enqueued {
            task_id: 0,
            target: "k".into(),
            payload_offset: 0,
            payload_len: 0,
        });
        s.apply(&Event::Tick { now: 1 });
        let c = s.claim("w", 1).unwrap();
        let _ = s.claim("w2", c.deadline + 1).unwrap();
        s.apply(&Event::Done {
            task_id: 0,
            fence: c.fence,
        });
        if let Some(TaskState::Leased { worker, .. }) = s.state_of(0) {
            assert_eq!(worker, "w2");
        } else {
            unreachable!();
        }
    }

    #[test]
    fn max_failures_transitions_to_dead() {
        let mut s = State::new_with_max_failures(2);
        s.apply(&Event::Enqueued {
            task_id: 0,
            target: "k".into(),
            payload_offset: 0,
            payload_len: 0,
        });
        for round in 0..2u64 {
            s.apply(&Event::Tick { now: round });
            let c = s
                .claim("w", round)
                .unwrap_or_else(|| panic!("round {round} claim"));
            s.apply(&Event::Failed {
                task_id: 0,
                fence: c.fence,
                retry_at_tick: round + 1,
            });
        }
        assert_eq!(s.state_of(0), Some(&TaskState::Dead));
    }
}
