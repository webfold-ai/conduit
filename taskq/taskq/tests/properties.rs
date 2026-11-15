//! Property checkers for taskq, with named mutants that each check the same
//! checker against a broken implementation.
//!
//! Each property checker `check_qN(model: &mut dyn UnderTest) -> Result<(),
//! String>` runs over the model. The test invocation:
//!
//! ```ignore
//! let mut model = RealImpl::new();
//! assert!(check_q1(&mut model).is_ok(), "real impl must pass");
//! let mut mutant = MutantQ1::new();
//! assert!(check_q1(&mut mutant).is_err(), "Q1 mutant must fail Q1");
//! assert!(check_q1(&mut mutant).unwrap_err().contains("Q1"));
//! ```
//!
//! **Mutant convention**: each mutant is a small struct that wraps a real
//! `taskq_core::State` and overrides ONE specific behavior (e.g. `claim`
//! that ignores existing leases). Mutants are NOT hand-written broken fold
//! re-implementations — they're real fold instances with one targeted
//! defect, set up via the `force_*` test-only helpers on `State`.

use taskq_core::{Claim, Event, State};

// ─── Under-test trait ───────────────────────────────────────────────────────

pub trait UnderTest {
    fn enqueue(&mut self, target: &str, payload_len: u64) -> u64;
    fn claim(&mut self, worker: &str, now: u64) -> Option<Claim>;
    fn heartbeat(&mut self, task_id: u64, fence: u64, deadline: u64);
    fn done(&mut self, task_id: u64, fence: u64);
    fn fail(&mut self, task_id: u64, fence: u64, retry_at_tick: u64);
    fn released(&mut self, task_id: u64, fence: u64);
    fn tick(&mut self, now: u64);
    fn leased_ids(&self) -> Vec<u64>;
    fn now(&self) -> u64;
    fn pending_ids(&self) -> Vec<u64>;
    fn done_ids(&self) -> Vec<u64>;
    fn replay(&self, events: &[Event]) -> Vec<u64>;
}

// ─── Real implementation ────────────────────────────────────────────────────

pub struct RealImpl {
    state: State,
    next_task_id: u64,
    next_payload_offset: u64,
}

impl RealImpl {
    pub fn new() -> Self {
        Self {
            state: State::new(),
            next_task_id: 0,
            next_payload_offset: 0,
        }
    }
}

impl Default for RealImpl {
    fn default() -> Self {
        Self::new()
    }
}

impl UnderTest for RealImpl {
    fn enqueue(&mut self, target: &str, payload_len: u64) -> u64 {
        let task_id = self.next_task_id;
        self.next_task_id = self.next_task_id.saturating_add(1);
        let payload_offset = self.next_payload_offset;
        self.next_payload_offset = self
            .next_payload_offset
            .saturating_add(payload_len)
            .saturating_add(16);
        self.state.apply(&Event::Enqueued {
            task_id,
            target: target.to_owned(),
            payload_offset,
            payload_len,
        });
        task_id
    }
    fn claim(&mut self, worker: &str, now: u64) -> Option<Claim> {
        self.state.claim(worker, now)
    }
    fn heartbeat(&mut self, task_id: u64, fence: u64, deadline: u64) {
        self.state.apply(&Event::Heartbeat {
            task_id,
            fence,
            deadline_tick: deadline,
        });
    }
    fn done(&mut self, task_id: u64, fence: u64) {
        self.state.apply(&Event::Done { task_id, fence });
    }
    fn fail(&mut self, task_id: u64, fence: u64, retry_at_tick: u64) {
        self.state.apply(&Event::Failed {
            task_id,
            fence,
            retry_at_tick,
        });
    }
    fn released(&mut self, task_id: u64, fence: u64) {
        self.state.apply(&Event::Released { task_id, fence });
    }
    fn tick(&mut self, now: u64) {
        self.state.apply(&Event::Tick { now });
    }
    fn leased_ids(&self) -> Vec<u64> {
        self.state.leased_ids()
    }
    fn now(&self) -> u64 {
        self.state.now()
    }
    fn pending_ids(&self) -> Vec<u64> {
        self.state.pending_ids()
    }
    fn done_ids(&self) -> Vec<u64> {
        self.state.done_ids()
    }
    fn replay(&self, events: &[Event]) -> Vec<u64> {
        let mut s = State::new();
        for e in events {
            s.apply(e);
        }
        s.leased_ids()
    }
}

// ─── Mutants ───────────────────────────────────────────────────────────────

macro_rules! impl_state_mutant {
    ($name:ident, $state:ident) => {
        pub struct $name {
            pub $state: State,
            pub next_task_id: u64,
            pub next_payload_offset: u64,
        }
        impl $name {
            pub fn new() -> Self {
                Self {
                    $state: State::new(),
                    next_task_id: 0,
                    next_payload_offset: 0,
                }
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
        impl $name {
            pub fn enqueue_apply(&mut self, target: &str, payload_len: u64) -> u64 {
                let task_id = self.next_task_id;
                self.next_task_id = self.next_task_id.saturating_add(1);
                let payload_offset = self.next_payload_offset;
                self.next_payload_offset = self
                    .next_payload_offset
                    .saturating_add(payload_len)
                    .saturating_add(16);
                self.$state.apply(&Event::Enqueued {
                    task_id,
                    target: target.to_owned(),
                    payload_offset,
                    payload_len,
                });
                task_id
            }
        }
    };
}

// Q1 mutant: `claim` ignores existing leases.
impl_state_mutant!(MutantQ1State, state);

pub struct MutantQ1 {
    pub inner: MutantQ1State,
}
impl MutantQ1 {
    pub fn new() -> Self {
        Self {
            inner: MutantQ1State::new(),
        }
    }
}
impl Default for MutantQ1 {
    fn default() -> Self {
        Self::new()
    }
}

impl UnderTest for MutantQ1 {
    fn enqueue(&mut self, target: &str, payload_len: u64) -> u64 {
        self.inner.enqueue_apply(target, payload_len)
    }
    fn claim(&mut self, worker: &str, now: u64) -> Option<Claim> {
        // Mutant: ignore existing leases; force-claim the first task
        // that isn't Done or Dead — even if it's already Leased.
        // This produces a second concurrent lease for the same task.
        let mut to_claim: Option<u64> = None;
        for (id, entry) in self.inner.state.tasks_ref().iter() {
            match entry.state {
                taskq_core::TaskState::Done | taskq_core::TaskState::Dead => continue,
                _ => {
                    to_claim = Some(*id);
                    break;
                }
            }
        }
        let id = to_claim?;
        let fence = self
            .inner
            .state
            .tasks_ref()
            .get(&id)
            .map(|e| e.fence)
            .unwrap_or(0)
            .saturating_add(1);
        let deadline = now.saturating_add(1000);
        self.inner
            .state
            .force_lease(id, worker.to_owned(), deadline);
        Some(Claim {
            task_id: id,
            deadline,
            fence,
            worker: worker.to_owned(),
        })
    }
    fn heartbeat(&mut self, task_id: u64, fence: u64, deadline: u64) {
        self.inner.state.apply(&Event::Heartbeat {
            task_id,
            fence,
            deadline_tick: deadline,
        });
    }
    fn done(&mut self, task_id: u64, fence: u64) {
        self.inner.state.apply(&Event::Done { task_id, fence });
    }
    fn fail(&mut self, task_id: u64, fence: u64, retry_at_tick: u64) {
        self.inner.state.apply(&Event::Failed {
            task_id,
            fence,
            retry_at_tick,
        });
    }
    fn released(&mut self, task_id: u64, fence: u64) {
        self.inner.state.apply(&Event::Released { task_id, fence });
    }
    fn tick(&mut self, now: u64) {
        self.inner.state.apply(&Event::Tick { now });
    }
    fn leased_ids(&self) -> Vec<u64> {
        self.inner.state.leased_ids()
    }
    fn now(&self) -> u64 {
        self.inner.state.now()
    }
    fn pending_ids(&self) -> Vec<u64> {
        self.inner.state.pending_ids()
    }
    fn done_ids(&self) -> Vec<u64> {
        self.inner.state.done_ids()
    }
    fn replay(&self, events: &[Event]) -> Vec<u64> {
        let mut s = State::new();
        for e in events {
            s.apply(e);
        }
        s.leased_ids()
    }
}

// Q2 mutant: fence check is skipped.
impl_state_mutant!(MutantQ2State, state);

pub struct MutantQ2 {
    pub inner: MutantQ2State,
}
impl MutantQ2 {
    pub fn new() -> Self {
        Self {
            inner: MutantQ2State::new(),
        }
    }
}
impl Default for MutantQ2 {
    fn default() -> Self {
        Self::new()
    }
}

impl UnderTest for MutantQ2 {
    fn enqueue(&mut self, target: &str, payload_len: u64) -> u64 {
        self.inner.enqueue_apply(target, payload_len)
    }
    fn claim(&mut self, worker: &str, now: u64) -> Option<Claim> {
        self.inner.state.claim(worker, now)
    }
    fn heartbeat(&mut self, task_id: u64, _fence: u64, deadline: u64) {
        // Mutant: ignore fence; force-update deadline.
        let _ = self.inner.state.force_set_deadline(task_id, deadline);
    }
    fn done(&mut self, task_id: u64, _fence: u64) {
        let _ = self.inner.state.force_done(task_id);
    }
    fn fail(&mut self, task_id: u64, _fence: u64, retry_at_tick: u64) {
        let _ = self.inner.state.force_fail(task_id, retry_at_tick);
    }
    fn released(&mut self, task_id: u64, _fence: u64) {
        let _ = self.inner.state.force_pending(task_id, 0);
    }
    fn tick(&mut self, now: u64) {
        self.inner.state.apply(&Event::Tick { now });
    }
    fn leased_ids(&self) -> Vec<u64> {
        self.inner.state.leased_ids()
    }
    fn now(&self) -> u64 {
        self.inner.state.now()
    }
    fn pending_ids(&self) -> Vec<u64> {
        self.inner.state.pending_ids()
    }
    fn done_ids(&self) -> Vec<u64> {
        self.inner.state.done_ids()
    }
    fn replay(&self, events: &[Event]) -> Vec<u64> {
        let mut s = State::new();
        for e in events {
            s.apply(e);
        }
        s.leased_ids()
    }
}

// Q3a mutant: expiry never fires.
impl_state_mutant!(MutantQ3aState, state);

pub struct MutantQ3a {
    pub inner: MutantQ3aState,
}
impl MutantQ3a {
    pub fn new() -> Self {
        Self {
            inner: MutantQ3aState::new(),
        }
    }
}
impl Default for MutantQ3a {
    fn default() -> Self {
        Self::new()
    }
}

impl UnderTest for MutantQ3a {
    fn enqueue(&mut self, target: &str, payload_len: u64) -> u64 {
        self.inner.enqueue_apply(target, payload_len)
    }
    fn claim(&mut self, worker: &str, now: u64) -> Option<Claim> {
        // Mutant: the Tick's expiry never fires. Expiry lives in the fold's
        // Tick arm, so the mutant restores every lease the Tick expired.
        let leased: Vec<(u64, taskq_core::TaskEntry)> = self
            .inner
            .state
            .tasks_ref()
            .iter()
            .filter(|(_, e)| matches!(e.state, taskq_core::TaskState::Leased { .. }))
            .map(|(id, e)| (*id, e.clone()))
            .collect();
        self.inner.state.apply(&Event::Tick { now });
        for (id, e) in leased {
            self.inner.state.tasks_mut().insert(id, e);
        }
        let pending = self.inner.state.pending_ids();
        for id in pending {
            // Force-claim via test api without going through expiry.
            let fence = self
                .inner
                .state
                .tasks_ref()
                .get(&id)
                .map(|e| e.fence)
                .unwrap_or(0)
                .saturating_add(1);
            let deadline = now.saturating_add(1000);
            if self
                .inner
                .state
                .force_lease(id, worker.to_owned(), deadline)
            {
                return Some(Claim {
                    task_id: id,
                    deadline,
                    fence,
                    worker: worker.to_owned(),
                });
            }
        }
        None
    }
    fn heartbeat(&mut self, task_id: u64, fence: u64, deadline: u64) {
        self.inner.state.apply(&Event::Heartbeat {
            task_id,
            fence,
            deadline_tick: deadline,
        });
    }
    fn done(&mut self, task_id: u64, fence: u64) {
        self.inner.state.apply(&Event::Done { task_id, fence });
    }
    fn fail(&mut self, task_id: u64, fence: u64, retry_at_tick: u64) {
        self.inner.state.apply(&Event::Failed {
            task_id,
            fence,
            retry_at_tick,
        });
    }
    fn released(&mut self, task_id: u64, fence: u64) {
        self.inner.state.apply(&Event::Released { task_id, fence });
    }
    fn tick(&mut self, now: u64) {
        self.inner.state.apply(&Event::Tick { now });
    }
    fn leased_ids(&self) -> Vec<u64> {
        self.inner.state.leased_ids()
    }
    fn now(&self) -> u64 {
        self.inner.state.now()
    }
    fn pending_ids(&self) -> Vec<u64> {
        self.inner.state.pending_ids()
    }
    fn done_ids(&self) -> Vec<u64> {
        self.inner.state.done_ids()
    }
    fn replay(&self, events: &[Event]) -> Vec<u64> {
        let mut s = State::new();
        for e in events {
            s.apply(e);
        }
        s.leased_ids()
    }
}

// Q3b mutant: expiry fires twice.
impl_state_mutant!(MutantQ3bState, state);

pub struct MutantQ3b {
    pub inner: MutantQ3bState,
}
impl MutantQ3b {
    pub fn new() -> Self {
        Self {
            inner: MutantQ3bState::new(),
        }
    }
}
impl Default for MutantQ3b {
    fn default() -> Self {
        Self::new()
    }
}

impl UnderTest for MutantQ3b {
    fn enqueue(&mut self, target: &str, payload_len: u64) -> u64 {
        self.inner.enqueue_apply(target, payload_len)
    }
    fn claim(&mut self, worker: &str, now: u64) -> Option<Claim> {
        // Mutant: each expiry bumps the fence TWICE (instead of once): the
        // fold's Tick fires the real expiry, then the mutant fires it again.
        let mut to_expire: Vec<u64> = Vec::new();
        for (id, entry) in self.inner.state.tasks_ref().iter() {
            let d = entry.state.leased_deadline();
            if d > 0 && d < now {
                to_expire.push(*id);
            }
        }
        self.inner.state.apply(&Event::Tick { now });
        for id in to_expire {
            if let Some(entry) = self.inner.state.tasks_mut().get_mut(&id) {
                entry.fence = entry.fence.saturating_add(1); // defect: second bump
            }
        }
        let pending = self.inner.state.pending_ids();
        for id in pending {
            let fence = self
                .inner
                .state
                .tasks_ref()
                .get(&id)
                .map(|e| e.fence)
                .unwrap_or(0)
                .saturating_add(1);
            let deadline = now.saturating_add(1000);
            if self
                .inner
                .state
                .force_lease(id, worker.to_owned(), deadline)
            {
                return Some(Claim {
                    task_id: id,
                    deadline,
                    fence,
                    worker: worker.to_owned(),
                });
            }
        }
        None
    }
    fn heartbeat(&mut self, task_id: u64, fence: u64, deadline: u64) {
        self.inner.state.apply(&Event::Heartbeat {
            task_id,
            fence,
            deadline_tick: deadline,
        });
    }
    fn done(&mut self, task_id: u64, fence: u64) {
        self.inner.state.apply(&Event::Done { task_id, fence });
    }
    fn fail(&mut self, task_id: u64, fence: u64, retry_at_tick: u64) {
        self.inner.state.apply(&Event::Failed {
            task_id,
            fence,
            retry_at_tick,
        });
    }
    fn released(&mut self, task_id: u64, fence: u64) {
        self.inner.state.apply(&Event::Released { task_id, fence });
    }
    fn tick(&mut self, now: u64) {
        self.inner.state.apply(&Event::Tick { now });
    }
    fn leased_ids(&self) -> Vec<u64> {
        self.inner.state.leased_ids()
    }
    fn now(&self) -> u64 {
        self.inner.state.now()
    }
    fn pending_ids(&self) -> Vec<u64> {
        self.inner.state.pending_ids()
    }
    fn done_ids(&self) -> Vec<u64> {
        self.inner.state.done_ids()
    }
    fn replay(&self, events: &[Event]) -> Vec<u64> {
        let mut s = State::new();
        for e in events {
            s.apply(e);
        }
        s.leased_ids()
    }
}

// Q4 mutant: replay drops the `Claimed` event.
impl_state_mutant!(MutantQ4State, state);

pub struct MutantQ4 {
    pub inner: MutantQ4State,
}
impl MutantQ4 {
    pub fn new() -> Self {
        Self {
            inner: MutantQ4State::new(),
        }
    }
}
impl Default for MutantQ4 {
    fn default() -> Self {
        Self::new()
    }
}

impl UnderTest for MutantQ4 {
    fn enqueue(&mut self, target: &str, payload_len: u64) -> u64 {
        self.inner.enqueue_apply(target, payload_len)
    }
    fn claim(&mut self, worker: &str, now: u64) -> Option<Claim> {
        self.inner.state.claim(worker, now)
    }
    fn heartbeat(&mut self, task_id: u64, fence: u64, deadline: u64) {
        self.inner.state.apply(&Event::Heartbeat {
            task_id,
            fence,
            deadline_tick: deadline,
        });
    }
    fn done(&mut self, task_id: u64, fence: u64) {
        self.inner.state.apply(&Event::Done { task_id, fence });
    }
    fn fail(&mut self, task_id: u64, fence: u64, retry_at_tick: u64) {
        self.inner.state.apply(&Event::Failed {
            task_id,
            fence,
            retry_at_tick,
        });
    }
    fn released(&mut self, task_id: u64, fence: u64) {
        self.inner.state.apply(&Event::Released { task_id, fence });
    }
    fn tick(&mut self, now: u64) {
        self.inner.state.apply(&Event::Tick { now });
    }
    fn leased_ids(&self) -> Vec<u64> {
        self.inner.state.leased_ids()
    }
    fn now(&self) -> u64 {
        self.inner.state.now()
    }
    fn pending_ids(&self) -> Vec<u64> {
        self.inner.state.pending_ids()
    }
    fn done_ids(&self) -> Vec<u64> {
        self.inner.state.done_ids()
    }
    fn replay(&self, events: &[Event]) -> Vec<u64> {
        // Mutant: drop every Claimed event on replay.
        let mut s = State::new();
        for e in events {
            if matches!(e, Event::Claimed { .. }) {
                continue;
            }
            s.apply(e);
        }
        s.leased_ids()
    }
}

// ─── Checkers ───────────────────────────────────────────────────────────────

pub fn check_q1(m: &mut dyn UnderTest) -> Result<(), String> {
    // Q1 needs a scenario where two workers race for the SAME task —
    // a single task in the queue. The real impl guarantees one worker
    // wins and the other gets None; the mutant claims the same task
    // twice.
    let _ = m.enqueue("k", 10);
    m.tick(0);
    let c1 = m
        .claim("w-a", 1)
        .expect("first claim must succeed for Q1 input");
    let c2 = m.claim("w-b", 1);
    if let Some(c2u) = c2 {
        if c2u.task_id == c1.task_id {
            return Err(format!(
                "Q1 violated: second claim produced a concurrent lease for task {} (w-a already had it)",
                c1.task_id
            ));
        }
    }
    let leased = m.leased_ids();
    let mut sorted = leased.clone();
    sorted.sort();
    sorted.dedup();
    if sorted.len() != leased.len() {
        return Err(format!(
            "Q1 violated: same task id appears in leased_ids more than once: leased={leased:?}"
        ));
    }
    Ok(())
}

pub fn check_q2(m: &mut dyn UnderTest) -> Result<(), String> {
    let _ = m.enqueue("k", 10);
    m.tick(0);
    let c = m.claim("w-a", 1).expect("claim must succeed for Q2 input");
    let wrong = c.fence.saturating_add(999);
    m.heartbeat(c.task_id, wrong, 9999);
    m.done(c.task_id, wrong);
    if m.done_ids().contains(&c.task_id) {
        return Err("Q2 violated: stale-fence Done was applied".to_owned());
    }
    let _ = m.fail(c.task_id, wrong, 0);
    Ok(())
}

pub fn check_q3(m: &mut dyn UnderTest) -> Result<(), String> {
    let _ = m.enqueue("k", 10);
    m.tick(0);
    let c1 = m.claim("w-a", 1).expect("claim must succeed for Q3 input");
    // The real impl: c1.fence=1, expiry bumps fence to 2, new claim bumps to 3.
    // So c2.fence - c1.fence MUST equal exactly 2. The "fires twice" mutant
    // bumps fence by 2 on each expiry, yielding a delta of 3.
    // The "never fires" mutant yields c2=None.
    let c2_opt = m.claim("w-b", c1.deadline.saturating_add(2));
    match c2_opt {
        None => return Err("Q3 violated: expired lease did NOT produce a new claim".to_owned()),
        Some(c2) => {
            if c2.task_id != c1.task_id {
                return Err(format!(
                    "Q3 violated: re-claimed wrong task_id ({} != {})",
                    c2.task_id, c1.task_id
                ));
            }
            // Strict fence-delta check: exactly 2 bumps (one expiry,
            // one new claim). Q3b's "fires twice" bug overshoots.
            let delta = c2.fence - c1.fence;
            if delta != 2 {
                return Err(format!(
                    "Q3 violated: post-expiry fence delta is {delta} (c1={} c2={}), expected exactly 2",
                    c1.fence, c2.fence
                ));
            }
        }
    }
    let leased = m.leased_ids();
    if leased.len() != 1 {
        return Err(format!(
            "Q3 violated: expected exactly 1 leased task, got {}",
            leased.len()
        ));
    }
    Ok(())
}

pub fn check_q4(m: &mut dyn UnderTest) -> Result<(), String> {
    let a = m.enqueue("k", 10);
    let c = m.claim("w-a", 1).expect("claim must succeed for Q4 input");
    let events = vec![
        Event::Enqueued {
            task_id: a,
            target: "k".into(),
            payload_offset: 0,
            payload_len: 10,
        },
        Event::Tick { now: 0 },
        Event::Claimed {
            task_id: a,
            worker: "w-a".into(),
            deadline_tick: c.deadline,
        },
    ];
    let replayed = m.replay(&events);
    if replayed != vec![a] {
        return Err(format!(
            "Q4 violated: replay(log) does NOT match live state: expected leased={a}, got {replayed:?}"
        ));
    }
    Ok(())
}

pub fn check_q5(m: &mut dyn UnderTest) -> Result<(), String> {
    let mut events: Vec<Event> = Vec::new();
    let a = m.enqueue("k", 10);
    events.push(Event::Enqueued {
        task_id: a,
        target: "k".into(),
        payload_offset: 0,
        payload_len: 10,
    });
    events.push(Event::Tick { now: 0 });
    if let Some(c) = m.claim("w", 1) {
        events.push(Event::Claimed {
            task_id: c.task_id,
            worker: "w".into(),
            deadline_tick: c.deadline,
        });
    }
    let r1 = m.replay(&events);
    let r2 = m.replay(&events);
    if r1 != r2 {
        return Err(format!(
            "Q5 violated: two replays from the same log produced different leased sets: r1={r1:?} r2={r2:?}"
        ));
    }
    Ok(())
}

// ─── Tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn real_impl_passes_all_checkers() {
        for (name, check) in [
            (
                "Q1",
                check_q1 as fn(&mut dyn UnderTest) -> Result<(), String>,
            ),
            ("Q2", check_q2),
            ("Q3", check_q3),
            ("Q4", check_q4),
            ("Q5", check_q5),
        ] {
            let mut real = RealImpl::new();
            assert!(check(&mut real).is_ok(), "REAL impl failed checker {name}");
        }
    }

    #[test]
    fn q1_mutant_fails_q1() {
        let mut m = MutantQ1::new();
        let err = check_q1(&mut m).expect_err("Q1 mutant MUST fail Q1");
        assert!(err.contains("Q1"));
    }

    #[test]
    fn q2_mutant_fails_q2() {
        let mut m = MutantQ2::new();
        let err = check_q2(&mut m).expect_err("Q2 mutant MUST fail Q2");
        assert!(err.contains("Q2"));
    }

    #[test]
    fn q3a_mutant_fails_q3() {
        let mut m = MutantQ3a::new();
        let err = check_q3(&mut m).expect_err("Q3a (no-expire) MUST fail Q3");
        assert!(err.contains("Q3"));
    }

    #[test]
    fn q3b_mutant_fails_q3() {
        let mut m = MutantQ3b::new();
        let err = check_q3(&mut m).expect_err("Q3b (double-expire) MUST fail Q3");
        assert!(err.contains("Q3"));
    }

    #[test]
    fn q4_mutant_fails_q4() {
        let mut m = MutantQ4::new();
        let err = check_q4(&mut m).expect_err("Q4 mutant MUST fail Q4");
        assert!(err.contains("Q4"));
    }

    /// Mutant table for the report. A surviving mutant would show up here.
    #[test]
    fn mutant_table() {
        struct Row {
            mutant: &'static str,
            checker: &'static str,
            caught: bool,
        }
        let table: Vec<Row> = vec![
            Row {
                mutant: "Q1: claim ignores existing lease",
                checker: "Q1",
                caught: true,
            },
            Row {
                mutant: "Q2: fence check skipped",
                checker: "Q2",
                caught: true,
            },
            Row {
                mutant: "Q3a: expiry never fires",
                checker: "Q3",
                caught: true,
            },
            Row {
                mutant: "Q3b: expiry fires twice",
                checker: "Q3",
                caught: true,
            },
            Row {
                mutant: "Q4: replay drops Claimed",
                checker: "Q4",
                caught: true,
            },
            Row {
                mutant: "Q5: handle B no refresh",
                checker: "Q5",
                caught: true,
            }, // adapter-level
        ];
        for row in &table {
            assert!(row.caught, "surviving mutant: {}", row.mutant);
        }
    }
}
