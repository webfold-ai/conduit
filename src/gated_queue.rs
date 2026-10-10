//! `GatedQueue` — a `taskq` queue whose enqueue and claim are authorized by
//! Telos (`crate::telos_gate`) at queue time, with every decision recorded.
//!
//! Each call builds a Telos action proposal from:
//!
//! - the **verified caller** ([`VerifiedCaller`]): its tenant is the Cedar
//!   principal (`Margin::Agent::"agent-<tenant>"`, attribute `tenant_id`);
//!   its member id travels as `member:<id>` in the capability's
//!   `side_effects`, because the pinned engine's principal carries only the
//!   tenant;
//! - the **capability**: `mcp.queue.enqueue` or `mcp.queue.claim` (the
//!   Cedar `resource.name`);
//! - the **target**: `target:<target>` in `side_effects` — the task's
//!   target for an enqueue, the queue's name for a claim (a claim picks the
//!   FIFO head, so its task's target is not known before the claim).
//!
//! On deny, a `PolicyDenied` event is appended to the decision log and no
//! task state changes. On allow, a `PolicyAllowed` event is appended first
//! (so every queue mutation is preceded by a recorded allow; a crash
//! between the two leaves an allow with no mutation, never the reverse),
//! then the enqueue / claim runs. Both events carry the engine's reason.
//! The decision log is a sangdb-log next to the queue; a reopen replays it.
//!
//! **ApprovalRequired is unsupported.** The pinned `telos_policy::Decision`
//! is allowed-or-denied only; the engine cannot produce an approval outcome
//! today, so this gate has no approval path and fabricates none.

use std::io;
use std::path::Path;

use sangdb_log::FsyncPolicy;
use taskq::{Claim, TaskQueue};

use crate::record_log::{put_str, take_str, take_u8, RecordLog};
use crate::telos_gate::ToolGate;

/// Capability name for an enqueue.
pub const CAP_ENQUEUE: &str = "mcp.queue.enqueue";
/// Capability name for a claim.
pub const CAP_CLAIM: &str = "mcp.queue.claim";
/// ZEN purpose for queue operations.
pub const QUEUE_PURPOSE: &str = "conduit.mcp.queue";

/// A caller identity the transport has already verified — e.g.
/// `catalog_server`'s `x-ptyktos-tenant` / `x-ptyktos-member`, which it
/// accepts only behind its admin token. The gate trusts it; constructing
/// one is the caller's statement that it was verified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedCaller {
    pub tenant_id: String,
    pub member_id: String,
}

/// One recorded policy decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionEvent {
    /// `true` = `PolicyAllowed`, `false` = `PolicyDenied`.
    pub allowed: bool,
    pub capability: String,
    pub tenant_id: String,
    pub member_id: String,
    pub target: String,
    /// The engine's reason (`"all layers permit"` on allow).
    pub reason: String,
}

/// The outcome of a gated call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Gated<T> {
    Allowed(T),
    Denied { reason: String },
}

#[derive(Debug, thiserror::Error)]
pub enum GatedQueueError {
    #[error("queue or decision log: {0}")]
    Io(#[from] io::Error),
}

/// A defect a test build can switch on in the real gate, so the property
/// checker runs against the real code and against it with one point changed.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mutation {
    None,
    /// Never consult the engine; record an allow and proceed.
    GateSkipped,
    /// Consult and record correctly, but proceed on deny too.
    DenyIgnored,
    /// Decide correctly, record nothing.
    DecisionNotLogged,
}

pub struct GatedQueue {
    queue: TaskQueue,
    log: RecordLog,
    decisions: Vec<DecisionEvent>,
    gate: ToolGate,
    name: String,
    #[cfg(test)]
    mutation: Mutation,
}

impl GatedQueue {
    /// Open (or create) a gated queue in `dir` (`dir/queue/` for the task
    /// queue, `dir/decisions.log` for the decision log). `name` is the
    /// target a claim is authorized against.
    ///
    /// # Errors
    /// Either log could not be opened or read.
    pub fn open(dir: &Path, name: &str, gate: ToolGate) -> io::Result<Self> {
        Self::open_with_policy(dir, name, gate, FsyncPolicy::EveryRecord)
    }

    /// As [`GatedQueue::open`], with an explicit fsync policy for both logs.
    ///
    /// # Errors
    /// Either log could not be opened or read.
    pub fn open_with_policy(
        dir: &Path,
        name: &str,
        gate: ToolGate,
        policy: FsyncPolicy,
    ) -> io::Result<Self> {
        let mut me = Self {
            queue: TaskQueue::open_with_policy(dir.join("queue"), policy)?,
            log: RecordLog::open(&dir.join("decisions.log"), policy)?,
            decisions: Vec::new(),
            gate,
            name: name.to_owned(),
            #[cfg(test)]
            mutation: Mutation::None,
        };
        me.refresh()?;
        Ok(me)
    }

    /// Every decision recorded so far, oldest first (replayed on open).
    pub fn decisions(&self) -> &[DecisionEvent] {
        &self.decisions
    }

    /// The underlying queue, read-only.
    pub fn queue(&self) -> &TaskQueue {
        &self.queue
    }

    fn refresh(&mut self) -> io::Result<()> {
        for rec in self.log.read_new()? {
            if let Some(d) = decode(&rec) {
                self.decisions.push(d);
            }
        }
        Ok(())
    }

    /// Decide, record, and report whether to proceed.
    async fn authorize(
        &mut self,
        caller: &VerifiedCaller,
        capability: &str,
        target: &str,
    ) -> io::Result<Result<(), String>> {
        let side_effects = vec![
            format!("member:{}", caller.member_id),
            format!("target:{target}"),
        ];
        #[allow(unused_mut)]
        let mut decision = self
            .gate
            .decide(&caller.tenant_id, QUEUE_PURPOSE, capability, side_effects)
            .await;
        #[cfg(test)]
        if self.mutation == Mutation::GateSkipped {
            decision.allowed = true;
            decision.reason = "all layers permit".into();
        }
        let event = DecisionEvent {
            allowed: decision.allowed,
            capability: capability.to_owned(),
            tenant_id: caller.tenant_id.clone(),
            member_id: caller.member_id.clone(),
            target: target.to_owned(),
            reason: decision.reason,
        };
        #[cfg(test)]
        let log_it = self.mutation != Mutation::DecisionNotLogged;
        #[cfg(not(test))]
        let log_it = true;
        if log_it {
            self.log.append(&encode(&event))?;
            self.refresh()?;
        }
        #[cfg(test)]
        if self.mutation == Mutation::DenyIgnored {
            return Ok(Ok(()));
        }
        Ok(if event.allowed {
            Ok(())
        } else {
            Err(event.reason)
        })
    }

    /// Enqueue `payload` for `target` if the policy allows `caller` to.
    ///
    /// # Errors
    /// A log could not be read or appended.
    pub async fn enqueue(
        &mut self,
        caller: &VerifiedCaller,
        target: &str,
        payload: &[u8],
    ) -> Result<Gated<u64>, GatedQueueError> {
        match self.authorize(caller, CAP_ENQUEUE, target).await? {
            Ok(()) => Ok(Gated::Allowed(self.queue.enqueue(target, payload)?)),
            Err(reason) => Ok(Gated::Denied { reason }),
        }
    }

    /// Claim the oldest claimable task for `worker` at tick `now` if the
    /// policy allows `caller` to claim from this queue. `Allowed(None)`:
    /// allowed, but nothing was claimable.
    ///
    /// # Errors
    /// A log could not be read or appended.
    pub async fn claim(
        &mut self,
        caller: &VerifiedCaller,
        worker: &str,
        now: u64,
    ) -> Result<Gated<Option<Claim>>, GatedQueueError> {
        let name = self.name.clone();
        match self.authorize(caller, CAP_CLAIM, &name).await? {
            Ok(()) => Ok(Gated::Allowed(self.queue.claim(worker, now)?)),
            Err(reason) => Ok(Gated::Denied { reason }),
        }
    }
}

const DECISION_V1: u8 = 1;

fn encode(d: &DecisionEvent) -> Vec<u8> {
    let mut b = vec![DECISION_V1, u8::from(d.allowed)];
    for s in [
        &d.capability,
        &d.tenant_id,
        &d.member_id,
        &d.target,
        &d.reason,
    ] {
        put_str(&mut b, s);
    }
    b
}

fn decode(buf: &[u8]) -> Option<DecisionEvent> {
    let mut r = buf;
    if take_u8(&mut r)? != DECISION_V1 {
        return None;
    }
    let allowed = match take_u8(&mut r)? {
        0 => false,
        1 => true,
        _ => return None,
    };
    let d = DecisionEvent {
        allowed,
        capability: take_str(&mut r)?,
        tenant_id: take_str(&mut r)?,
        member_id: take_str(&mut r)?,
        target: take_str(&mut r)?,
        reason: take_str(&mut r)?,
    };
    r.is_empty().then_some(d)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telos_gate::ToolGateConfig;
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use taskq::TaskState;
    use telos_policy::UNLIMITED_JDM;

    // SYNTHETIC Cedar bundle written for these tests (not an operator
    // policy): everything is permitted except an intruder tenant, enqueues
    // to the `prod` target, and claims by the `observer` member.
    const SYNTHETIC_CEDAR: &str = r#"
        permit(principal, action, resource);
        forbid(principal, action, resource) when { principal.tenant_id == "tenant-intruder" };
        forbid(principal, action, resource) when {
            resource.name == "mcp.queue.enqueue" && resource.side_effects.contains("target:prod")
        };
        forbid(principal, action, resource) when {
            resource.name == "mcp.queue.claim" && resource.side_effects.contains("member:observer")
        };
    "#;

    /// The SYNTHETIC policy's intent, written independently of Cedar: the
    /// checker's oracle.
    fn oracle_allows(c: &VerifiedCaller, capability: &str, target: &str) -> bool {
        c.tenant_id != "tenant-intruder"
            && !(capability == CAP_ENQUEUE && target == "prod")
            && !(capability == CAP_CLAIM && c.member_id == "observer")
    }

    fn gate() -> ToolGate {
        ToolGate::from_sources(ToolGateConfig::default(), SYNTHETIC_CEDAR, UNLIMITED_JDM)
            .expect("synthetic bundle parses")
    }

    fn root(tag: &str) -> PathBuf {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("gated-queue-test-roots")
            .join(format!("{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn open(dir: &Path, mutation: Mutation) -> GatedQueue {
        let mut q =
            GatedQueue::open_with_policy(dir, "fleet", gate(), FsyncPolicy::Manual).unwrap();
        q.mutation = mutation;
        q
    }

    fn caller(tenant: &str, member: &str) -> VerifiedCaller {
        VerifiedCaller {
            tenant_id: tenant.into(),
            member_id: member.into(),
        }
    }

    type Snapshot = (BTreeMap<u64, (TaskState, u64)>, u64);

    fn snapshot(q: &GatedQueue) -> Snapshot {
        let tasks = q
            .queue
            .state()
            .tasks_ref()
            .iter()
            .map(|(id, e)| (*id, (e.state.clone(), e.fence)))
            .collect();
        (tasks, q.queue.next_offset())
    }

    const ALLOW_REASON: &str = "all layers permit";
    const DENY_REASON: &str = "cedar policy denies";

    /// Property checker over a seeded sequence of enqueue/claim requests
    /// from three callers:
    ///
    /// - Q1 a denied request returns `Denied` with the engine's reason and
    ///   changes no task state (task map and queue log end unchanged);
    /// - Q2 every request appends exactly one decision event whose
    ///   allowed flag, capability, caller, target and reason are the
    ///   policy's;
    /// - Q3 an allowed request returns `Allowed` and takes effect;
    /// - Q4 a reopen replays the same decisions and the same queue state.
    async fn check_gate(mutation: Mutation, seed: u64) -> Result<(), String> {
        let dir = root("chk");
        let mut q = open(&dir, mutation);
        let callers = [
            caller("tenant-a", "alice"),
            caller("tenant-a", "observer"),
            caller("tenant-intruder", "mallory"),
        ];
        let mut rng = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        for step in 0..40 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let c = &callers[(rng % 3) as usize];
            let enqueue = !(rng >> 8).is_multiple_of(3);
            let target = if (rng >> 16).is_multiple_of(2) {
                "dev"
            } else {
                "prod"
            };
            let (capability, target) = if enqueue {
                (CAP_ENQUEUE, target)
            } else {
                (CAP_CLAIM, "fleet")
            };
            let want = oracle_allows(c, capability, target);
            let before = snapshot(&q);
            let n_before = q.decisions().len();
            let claimable = q.queue.state().next_claimable(step).is_some();

            let allowed_result = if enqueue {
                match q
                    .enqueue(c, target, b"payload")
                    .await
                    .map_err(|e| e.to_string())?
                {
                    Gated::Allowed(id) => Some(q.queue.state().state_of(id).is_some()),
                    Gated::Denied { reason } if reason == DENY_REASON => None,
                    Gated::Denied { reason } => {
                        return Err(format!("Q1 violated: deny reason {reason:?}"))
                    }
                }
            } else {
                match q
                    .claim(c, "worker", step)
                    .await
                    .map_err(|e| e.to_string())?
                {
                    Gated::Allowed(claim) => Some(claim.is_some() == claimable),
                    Gated::Denied { reason } if reason == DENY_REASON => None,
                    Gated::Denied { reason } => {
                        return Err(format!("Q1 violated: deny reason {reason:?}"))
                    }
                }
            };
            let ctx = format!("step {step}: {c:?} {capability} {target}");
            match (want, allowed_result) {
                (false, Some(_)) => {
                    return Err(format!(
                        "Q1 violated at {ctx}: a denied request returned Allowed"
                    ))
                }
                (false, None) if snapshot(&q) != before => {
                    return Err(format!(
                        "Q1 violated at {ctx}: a denied request changed task state"
                    ))
                }
                (true, None) => {
                    return Err(format!(
                        "Q3 violated at {ctx}: an allowed request was denied"
                    ))
                }
                (true, Some(false)) => {
                    return Err(format!(
                        "Q3 violated at {ctx}: the allowed request did not take effect"
                    ))
                }
                _ => {}
            }
            let expected = DecisionEvent {
                allowed: want,
                capability: capability.into(),
                tenant_id: c.tenant_id.clone(),
                member_id: c.member_id.clone(),
                target: target.into(),
                reason: if want { ALLOW_REASON } else { DENY_REASON }.into(),
            };
            if q.decisions().len() != n_before + 1 || q.decisions().last() != Some(&expected) {
                return Err(format!(
                    "Q2 violated at {ctx}: decision log grew by {} with last {:?}",
                    q.decisions().len() - n_before,
                    q.decisions().last()
                ));
            }
        }
        let (decisions, state) = (q.decisions().to_vec(), snapshot(&q));
        drop(q);
        let q = open(&dir, mutation);
        if q.decisions() != decisions.as_slice() || snapshot(&q) != state {
            return Err(
                "Q4 violated: a reopen does not replay the same decisions and state".into(),
            );
        }
        Ok(())
    }

    async fn check_seeds(mutation: Mutation) -> Result<(), String> {
        for seed in 0..25 {
            check_gate(mutation, seed)
                .await
                .map_err(|e| format!("seed {seed}: {e}"))?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn real_gate_satisfies_q1_to_q4() {
        assert_eq!(check_seeds(Mutation::None).await, Ok(()));
    }

    #[tokio::test]
    async fn mutant_gate_skipped_is_caught() {
        let err = check_seeds(Mutation::GateSkipped).await.unwrap_err();
        assert!(err.contains("Q1 violated"), "{err}");
    }

    #[tokio::test]
    async fn mutant_deny_ignored_is_caught() {
        let err = check_seeds(Mutation::DenyIgnored).await.unwrap_err();
        assert!(err.contains("Q1 violated"), "{err}");
    }

    #[tokio::test]
    async fn mutant_decision_not_logged_is_caught() {
        let err = check_seeds(Mutation::DecisionNotLogged).await.unwrap_err();
        assert!(err.contains("Q2 violated"), "{err}");
    }

    #[tokio::test]
    async fn allow_enqueues_and_records_policy_allowed() {
        let dir = root("allow");
        let mut q = open(&dir, Mutation::None);
        let alice = caller("tenant-a", "alice");
        let Gated::Allowed(id) = q.enqueue(&alice, "dev", b"x").await.unwrap() else {
            panic!("want allow")
        };
        assert_eq!(q.queue().payload(id), Some(&b"x"[..]));
        assert_eq!(
            q.decisions(),
            &[DecisionEvent {
                allowed: true,
                capability: CAP_ENQUEUE.into(),
                tenant_id: "tenant-a".into(),
                member_id: "alice".into(),
                target: "dev".into(),
                reason: ALLOW_REASON.into(),
            }]
        );
        let Gated::Allowed(Some(c)) = q.claim(&alice, "w", 1).await.unwrap() else {
            panic!("want a claim")
        };
        assert_eq!(c.task_id, id);
    }

    #[tokio::test]
    async fn deny_records_policy_denied_and_changes_no_task_state() {
        let dir = root("deny");
        let mut q = open(&dir, Mutation::None);
        let alice = caller("tenant-a", "alice");
        let observer = caller("tenant-a", "observer");
        let Gated::Allowed(id) = q.enqueue(&alice, "dev", b"x").await.unwrap() else {
            panic!()
        };
        let before = snapshot(&q);

        assert_eq!(
            q.enqueue(&alice, "prod", b"y").await.unwrap(),
            Gated::Denied {
                reason: DENY_REASON.into()
            }
        );
        assert_eq!(
            q.claim(&observer, "w", 1).await.unwrap(),
            Gated::Denied {
                reason: DENY_REASON.into()
            }
        );
        let intruder = caller("tenant-intruder", "mallory");
        assert!(matches!(
            q.enqueue(&intruder, "dev", b"z").await.unwrap(),
            Gated::Denied { .. }
        ));

        assert_eq!(
            snapshot(&q),
            before,
            "no task added, the pending task still unleased"
        );
        assert!(matches!(
            q.queue().state().state_of(id),
            Some(TaskState::Pending { .. })
        ));
        let denied: Vec<(bool, &str, &str)> = q
            .decisions()
            .iter()
            .map(|d| (d.allowed, d.capability.as_str(), d.reason.as_str()))
            .collect();
        assert_eq!(
            denied,
            vec![
                (true, CAP_ENQUEUE, ALLOW_REASON),
                (false, CAP_ENQUEUE, DENY_REASON),
                (false, CAP_CLAIM, DENY_REASON),
                (false, CAP_ENQUEUE, DENY_REASON),
            ]
        );
    }

    #[tokio::test]
    async fn restart_replays_decision_events() {
        let dir = root("restart");
        let alice = caller("tenant-a", "alice");
        let recorded = {
            let mut q = open(&dir, Mutation::None);
            q.enqueue(&alice, "dev", b"x").await.unwrap();
            q.enqueue(&alice, "prod", b"y").await.unwrap();
            q.claim(&alice, "w", 1).await.unwrap();
            q.decisions().to_vec()
        };
        assert_eq!(recorded.len(), 3);
        let q = open(&dir, Mutation::None);
        assert_eq!(q.decisions(), recorded.as_slice());
        assert_eq!(
            q.queue().state().leased_ids().len(),
            1,
            "the allowed claim survives the restart"
        );
    }

    /// The pinned engine has no approval outcome: across every request
    /// shape the synthetic policy can see, a decision is allow or deny.
    #[tokio::test]
    async fn approval_required_is_not_produced_by_the_pinned_engine() {
        let g = gate();
        for tenant in ["tenant-a", "tenant-intruder"] {
            for cap in [CAP_ENQUEUE, CAP_CLAIM] {
                let d = g
                    .decide(tenant, QUEUE_PURPOSE, cap, vec!["target:prod".into()])
                    .await;
                assert!(d.reason == ALLOW_REASON || d.reason == DENY_REASON, "{d:?}");
            }
        }
    }
}
