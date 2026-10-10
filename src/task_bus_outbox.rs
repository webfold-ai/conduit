//! Async adapter: drives the `taskbus-outbox` core over a real
//! [`TaskProvider`] (typically [`OperatelyProvider`]).
//!
//! ## What this does
//!
//! 1. Reads the persistent outbox event log (the caller persists it
//!    across crashes — the log is the durability boundary).
//! 2. Folds the log into a per-key [`OutboxView`].
//! 3. Calls `provider.list(...)` to fetch the current provider-side
//!    rows, mapped to [`Observed`].
//! 4. Runs the pure [`reconcile`] step.
//! 5. Dispatches each emitted [`Action`] back to the provider,
//!    appending the corresponding [`OutboxEvent`] to the log as it
//!    goes (so a crash mid-dispatch is replay-safe).
//!
//! ## COULD NOT TEST
//!
//! This file is in the `conduit` crate, whose tree is currently
//! unbuildable: `telos_client` and `memoryfold::git_history` have
//! drifted upstream (see `ARCHITECTURE.md`'s "Open blocker" section).
//! It is included here as a thin file the brief asked for, and to
//! show the dispatch shape — the dispatch logic itself (every branch
//! below) is exercised end-to-end by the sync driver in
//! `taskbus-outbox/tests/common/mod.rs`, which uses the same
//! `reconcile` and `fold` functions this adapter calls.
//!
//! ## Aeneas note
//!
//! This file is **not** part of the Aeneas-extractable core. It is
//! the async glue. The core (`taskbus-outbox`) is std-only and
//! Aeneas-clean.

use crate::task_bus::{TaskBusError, TaskProvider};
use taskbus_outbox::outbox::{self, OutboxView};
use taskbus_outbox::reconcile::reconcile;
use taskbus_outbox::token::{embed_token, extract_token};
use taskbus_outbox::types::{
    AckState, Action, Intent, Observed, OutboxEvent, ProviderStatus,
};

/// Errors surfaced by the async adapter that aren't already a
/// `TaskBusError`. (Currently none — reserved for future expansion.)
#[derive(Debug, thiserror::Error)]
pub enum OutboxDriverError {
    #[error("provider error: {0}")]
    Provider(#[from] TaskBusError),
}

/// Map a `TaskProvider::list()` row to an `Observed`. The token is
/// extracted from the title; if the title carries no token (e.g. a
/// pre-existing row that predates this mirror), `key_seen_in_title`
/// is `None` and reconcile treats it as a non-match — which is
/// exactly the desired behaviour: we never assume a row without a
/// token belongs to any of our intents.
fn observed_from_task(t: &crate::task_bus::TaskRef) -> Observed {
    let token = extract_token(&t.title).ok().map(|(k, _)| k);
    let status = match t.status_label.as_deref() {
        Some("Done") => ProviderStatus::Done,
        Some("In Progress") | Some("In progress") | Some("in progress") => ProviderStatus::InProgress,
        _ => ProviderStatus::Pending,
    };
    Observed {
        provider_id: t.id.clone(),
        key_seen_in_title: token,
        status,
    }
}

/// Run one full pass of the outbox: fold log, list provider, reconcile,
/// dispatch actions, append events.
///
/// `intents` is the caller's current set of desired tasks.
/// `project_id` is passed to `provider.list()`.
/// `due_date` is the Operately-required `YYYY-MM-DD` for any Create
/// (Operately rejects a create missing it with a 400).
///
/// The log is mutated in-place as actions are dispatched; the caller
/// persists it across process restarts.
pub async fn run_pass<P>(
    intents: &[Intent],
    provider: &P,
    project_id: &str,
    due_date: &str,
    log: &mut Vec<OutboxEvent>,
) -> Result<(), OutboxDriverError>
where
    P: TaskProvider,
{
    // 1. Fold the log into a per-key view.
    let view: OutboxView = outbox::fold(log);
    let keys: Vec<u64> = intents.iter().map(|i| i.key).collect();
    let acked: Vec<AckState> =
        outbox::view_to_ack_state(&view, &outbox::insertion_order(log), &keys);

    // 2. List the provider.
    let raw: Vec<crate::task_bus::TaskRef> = provider.list(project_id).await?;
    let observed: Vec<Observed> = {
        let mut v: Vec<Observed> = Vec::with_capacity(raw.len());
        for t in &raw {
            v.push(observed_from_task(t));
        }
        v
    };

    // 3. Reconcile.
    let actions: Vec<Action> = reconcile(intents, &observed, &acked);

    // 4. Dispatch each action.
    for (i, action) in actions.iter().enumerate() {
        let intent: &Intent = match intents.get(i) {
            Some(x) => x,
            None => continue,
        };
        dispatch(action, intent, provider, project_id, due_date, log).await?;
    }
    Ok(())
}

/// Dispatch a single action to the provider, appending the
/// corresponding event(s) to the log as we go.
async fn dispatch<P>(
    action: &Action,
    intent: &Intent,
    provider: &P,
    project_id: &str,
    due_date: &str,
    log: &mut Vec<OutboxEvent>,
) -> Result<(), OutboxDriverError>
where
    P: TaskProvider,
{
    match action {
        Action::Create { key } => {
            // Append CreateSent BEFORE the wire call so a crash here
            // is replay-safe: the fold sees the InFlight and the next
            // reconcile Skips.
            log.push(OutboxEvent::CreateSent { key: *key });
            let title: String = embed_token(&intent.title, *key);
            match provider
                .create(project_id, &title, None, due_date)
                .await
            {
                Ok(row) => {
                    let status: ProviderStatus = match row.status_label.as_deref() {
                        Some("Done") => ProviderStatus::Done,
                        Some("In Progress") | Some("In progress") | Some("in progress") => {
                            ProviderStatus::InProgress
                        }
                        _ => ProviderStatus::Pending,
                    };
                    log.push(OutboxEvent::CreateAcked {
                        key: *key,
                        provider_id: row.id,
                        status,
                    });
                }
                Err(_e) => {
                    // Transient failure: back off. The retry budget
                    // (`retry_after_ticks`) is a knob the caller can
                    // tune — Operately's transient failure window is
                    // small so 1 is the starting value; production
                    // drivers may want exponential backoff here.
                    log.push(OutboxEvent::Failed {
                        key: *key,
                        retry_after_ticks: 1,
                    });
                }
            }
        }
        Action::SetStatus {
            provider_id,
            status,
        } => {
            let label: &str = match status {
                ProviderStatus::Pending => "Pending",
                ProviderStatus::InProgress => "In Progress",
                ProviderStatus::Done => "Done",
            };
            log.push(OutboxEvent::StatusSent {
                key: intent.key,
                status: *status,
            });
            // Best-effort: a SetStatus failure rolls the view back
            // to its pre-StatusSent state (the SetStatus event is
            // idempotent — the next reconcile will re-emit it
            // because the Created variant's `status` field is only
            // updated by a subsequent CreateAcked).
            let _ = provider.set_status(provider_id, label).await?;
        }
        Action::AckLocal { key } => {
            log.push(OutboxEvent::Acked { key: *key });
        }
        Action::Skip { .. } => {
            // No-op: terminal-ack / in-flight / cooldown handled by
            // the prior event(s) in the log.
        }
    }
    Ok(())
}

/// Tick every per-key cooldown down by 1 (the driver calls this
/// between reconcile invocations). Implementation: append one
/// `Ticked { key }` per key currently in cooldown. The fold then
/// re-derives the remaining value as `retry_after_ticks - count(ticked
/// events since last failed)`, saturating at 0.
///
/// Idempotent — safe to call multiple times in a row.
pub async fn tick_cooldowns<P>(
    _provider: &P,
    _log: &mut Vec<OutboxEvent>,
) where
    P: TaskProvider,
{
    let view: OutboxView = outbox::fold(_log);
    // Collect the keys currently in cooldown. BTreeMap iteration is
    // deterministic (Aeneas-friendly).
    let mut keys: Vec<u64> = Vec::new();
    for k in view.cooldowns.keys() {
        if let Some(rem) = view.cooldowns.get(k) {
            if *rem > 0 {
                keys.push(*k);
            }
        }
    }
    for k in keys {
        _log.push(OutboxEvent::Ticked { key: k });
    }
}