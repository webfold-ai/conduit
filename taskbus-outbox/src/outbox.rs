//! The Outbox state machine — a pure fold over an append-only event log.
//!
//! ## Why a fold
//!
//! The outbox is the persistent record of every transition we have
//! taken for every intent. Replay = fold over the log = current
//! per-key view. That is the entire durability story: any crash at
//! any boundary (between CreateSent and CreateAcked, between
//! StatusSent and Acked, anywhere) loses the in-memory state but the
//! log survives, so a fresh fold produces the same view — and the
//! reconcile step emits no `Create` for keys the provider already
//! shows. Property O3 is exactly this.
//!
//! ## State derivation
//!
//! For a single key, the events fold into one of four terminal /
//! non-terminal states:
//!
//!   * **Fresh**      — `Enqueued` seen, no other events.
//!   * **InFlight**   — `CreateSent` seen, no `CreateAcked` since.
//!   * **Created**    — `CreateAcked` seen (and possibly `StatusSent`
//!                      since — a successful status move does not roll
//!                      back the Created state).
//!   * **Done**       — `Acked` seen — terminal.
//!
//! `Failed{key, retry_after_ticks}` does not change the "shape" of
//! the state — it just stamps a cooldown on whichever state we are
//! in. A `Fresh` → `CreateSent` → `Failed` folds back to `Fresh` +
//! `Cooldown { retry_after_ticks }`, which the driver ticks down on
//! each reconcile pass.
//!
//! ## Aeneas notes
//!
//! No `HashMap` iteration, no closures, no panics. The fold uses
//! `BTreeMap` for deterministic iteration order and indexed loops
//! over the event slice.

use std::collections::BTreeMap;

use crate::types::{AckState, OutboxEvent, ProviderStatus};

/// What the fold says about each key in priority order: terminal `Done`,
/// then `InFlight`, then `Cooldown { remaining }`, then `Created { ... }`,
/// then `Fresh`. The reconcile layer does the right thing with each of
/// these (see [`crate::reconcile`]).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ActionView {
    Fresh {
        key: u64,
    },
    Created {
        key: u64,
        provider_id: String,
        status: ProviderStatus,
    },
    InFlight {
        key: u64,
    },
    Cooldown {
        key: u64,
        remaining: u64,
    },
    Done {
        key: u64,
    },
}

/// Result of folding the log: one [`ActionView`] per known key, in
/// insertion order (so a caller can pair it with their `intents` slice
/// positionally).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct OutboxView {
    /// Parallel-to-intents view: position `i` is the state for
    /// `intents[i]`. Keys the caller never enqueued are absent.
    pub per_key: Vec<ActionView>,
    /// Side lookup: a per-key cooldown map so the driver can tick
    /// `remaining` down between reconcile passes and rebuild the view.
    pub cooldowns: BTreeMap<u64, u64>,
    /// Side lookup: in-flight keys, for tests and debug assertions.
    pub in_flight: Vec<u64>,
}

impl OutboxView {
    /// Tick every cooldown down by one (saturating at 0). Idempotent
    /// and pure — the caller calls this between reconcile passes.
    pub fn tick_cooldowns(&mut self) {
        let keys: Vec<u64> = self.cooldowns.keys().cloned().collect();
        for k in keys {
            let cur: u64 = match self.cooldowns.get(&k) {
                Some(v) => *v,
                None => 0,
            };
            if cur > 0 {
                self.cooldowns.insert(k, cur - 1);
            }
        }
    }
}

/// Pure fold of the event log. See the module doc for the state
/// derivation rules.
///
/// The output `per_key` Vec is in insertion order: the first time a
/// key is seen, that position is its index. Subsequent events for the
/// same key do not re-insert.
pub fn fold(log: &[OutboxEvent]) -> OutboxView {
    let mut view: OutboxView = OutboxView::default();

    // Position-wise insertion order. We use `BTreeMap<u64, usize>` for
    // deterministic iteration when assigning indices.
    let mut order: BTreeMap<u64, usize> = BTreeMap::new();

    let mut i: usize = 0;
    while i < log.len() {
        let ev: &OutboxEvent = &log[i];
        apply(&mut view, &mut order, ev);
        i += 1;
    }

    view
}

fn apply(view: &mut OutboxView, order: &mut BTreeMap<u64, usize>, ev: &OutboxEvent) {
    match ev {
        OutboxEvent::Enqueued { key } => {
            ensure_slot(view, order, *key);
            set_view(view, order, *key, ActionView::Fresh { key: *key });
            view.cooldowns.remove(key);
            remove_in_flight(&mut view.in_flight, *key);
        }
        OutboxEvent::CreateSent { key } => {
            ensure_slot(view, order, *key);
            // A transition Stale message we may have just observed
            // (list lag): the row showed up while CreateSent was
            // pending. We honour the more recent event — Created or
            // InFlight depending on whether CreateAcked followed.
            let cur: ActionView = current_view(view, order, *key);
            match cur {
                ActionView::Created { .. } => { /* nothing — already acked */ }
                ActionView::Done { .. } => { /* nothing — terminal */ }
                _ => {
                    set_view(view, order, *key, ActionView::InFlight { key: *key });
                    add_in_flight(&mut view.in_flight, *key);
                    view.cooldowns.remove(key);
                }
            }
        }
        OutboxEvent::CreateAcked {
            key,
            provider_id,
            status,
        } => {
            ensure_slot(view, order, *key);
            set_view(
                view,
                order,
                *key,
                ActionView::Created {
                    key: *key,
                    provider_id: provider_id.clone(),
                    status: *status,
                },
            );
            remove_in_flight(&mut view.in_flight, *key);
            view.cooldowns.remove(key);
        }
        OutboxEvent::StatusSent { key, status } => {
            ensure_slot(view, order, *key);
            // StatusSent keeps the Created view, but updates the
            // recorded status so the next reconcile pass compares
            // against the freshest status we sent.
            let cur: ActionView = current_view(view, order, *key);
            match cur {
                ActionView::Created { provider_id, .. } => {
                    set_view(
                        view,
                        order,
                        *key,
                        ActionView::Created {
                            key: *key,
                            provider_id,
                            status: *status,
                        },
                    );
                }
                _ => {
                    // No-op: we never sent Create so StatusSent is
                    // meaningless. Surface as a synthetic Created so
                    // the fold stays total.
                    set_view(
                        view,
                        order,
                        *key,
                        ActionView::Created {
                            key: *key,
                            provider_id: String::new(),
                            status: *status,
                        },
                    );
                }
            }
            view.cooldowns.remove(key);
            remove_in_flight(&mut view.in_flight, *key);
        }
        OutboxEvent::Acked { key } => {
            ensure_slot(view, order, *key);
            set_view(view, order, *key, ActionView::Done { key: *key });
            remove_in_flight(&mut view.in_flight, *key);
            view.cooldowns.remove(key);
        }
        OutboxEvent::Failed {
            key,
            retry_after_ticks,
        } => {
            ensure_slot(view, order, *key);
            view.cooldowns.insert(*key, *retry_after_ticks);
            // The Failed event itself does not change the shape of
            // the state — the prior attempt's terminal state stands
            // (Created if CreateAcked was seen, else Fresh/InFlight).
            // For the in_flight list, we drop the key: the attempt
            // is over, even though the result was a failure.
            remove_in_flight(&mut view.in_flight, *key);
        }
        OutboxEvent::Ticked { key } => {
            // Each Ticked event reduces the cooldown for the latest
            // Failed by 1, saturating at 0.
            let cur: u64 = match view.cooldowns.get(key) {
                Some(v) => *v,
                None => 0,
            };
            if cur > 0 {
                view.cooldowns.insert(*key, cur - 1);
            } else {
                // Cooldown already at 0 — nothing to do.
                view.cooldowns.remove(key);
            }
        }
    }
}

fn ensure_slot(view: &mut OutboxView, order: &mut BTreeMap<u64, usize>, key: u64) {
    if order.contains_key(&key) {
        return;
    }
    let idx: usize = view.per_key.len();
    order.insert(key, idx);
    view.per_key.push(ActionView::Fresh { key });
}

fn current_view(view: &OutboxView, order: &BTreeMap<u64, usize>, key: u64) -> ActionView {
    match order.get(&key) {
        Some(i) => match view.per_key.get(*i) {
            Some(v) => v.clone(),
            None => ActionView::Fresh { key },
        },
        None => ActionView::Fresh { key },
    }
}

fn set_view(view: &mut OutboxView, order: &BTreeMap<u64, usize>, key: u64, v: ActionView) {
    match order.get(&key) {
        Some(i) => {
            // In-bounds because ensure_slot keeps them aligned.
            if *i < view.per_key.len() {
                view.per_key[*i] = v;
            }
        }
        None => {
            // Defensive — set_view is always preceded by ensure_slot.
            // We append here so the post-condition holds even if a
            // future change reorders calls.
            view.per_key.push(v);
        }
    }
}

fn add_in_flight(list: &mut Vec<u64>, key: u64) {
    let mut i: usize = 0;
    while i < list.len() {
        if list[i] == key {
            return;
        }
        i += 1;
    }
    list.push(key);
}

fn remove_in_flight(list: &mut Vec<u64>, key: u64) {
    let mut i: usize = 0;
    while i < list.len() {
        if list[i] == key {
            list.remove(i);
            return;
        }
        i += 1;
    }
}

/// Build the per-key `AckState` slice (parallel to `intents`) from a
/// fold view. `intents_keys[i]` is the key for `intents[i]`; the
/// returned `AckState[i]` describes what we have done for that key.
///
/// A key that was never enqueued (no entry in the fold) maps to
/// `AckState::Fresh { key }`, which is the explicit "no prior state"
/// sentinel — reconcile routes it through `reconcile_fresh`, which
/// applies the lookup-before-create gate against `observed`.
///
/// If a key has a per-key cooldown set in the fold (i.e. the latest
/// event for that key was a `Failed { retry_after_ticks: N }` and
/// the resulting cooldown has not yet elapsed), the AckState is
/// `Cooldown { key, remaining }` — NOT `Fresh`. A Fresh AckState
/// would make reconcile think the key is "free to Create", and
/// emit a Create during the back-off window — exactly the O4 bug.
///
/// IMPORTANT: this function must NOT conflate Fresh with InFlight. A
/// real InFlight (Create sent, no ack yet) must surface as InFlight
/// so reconcile emits Skip; emitting Cooldown{0} (an earlier bug)
/// would route through Create and produce a duplicate on retry.
pub fn view_to_ack_state(
    view: &OutboxView,
    order: &BTreeMap<u64, usize>,
    intents_keys: &[u64],
) -> Vec<AckState> {
    let mut out: Vec<AckState> = Vec::with_capacity(intents_keys.len());
    let mut i: usize = 0;
    while i < intents_keys.len() {
        let k: u64 = intents_keys[i];
        let av: ActionView = match order.get(&k) {
            Some(idx) => match view.per_key.get(*idx) {
                Some(v) => v.clone(),
                None => ActionView::Fresh { key: k },
            },
            None => ActionView::Fresh { key: k },
        };
        // Cooldown overrides shape: a Fresh shape with an active
        // cooldown is reported as Cooldown{remaining}, not Fresh.
        // The shape would otherwise allow reconcile to think the
        // key is free to Create.
        let cooldown_remaining: Option<u64> = view.cooldowns.get(&k).cloned();
        let acked: AckState = match (av, cooldown_remaining) {
            (_, Some(remaining)) if remaining > 0 => AckState::Cooldown { key: k, remaining },
            (ActionView::Fresh { key }, _) => AckState::Fresh { key },
            (
                ActionView::Created {
                    key,
                    provider_id,
                    status,
                },
                _,
            ) => AckState::Created {
                key,
                provider_id,
                status,
            },
            (ActionView::InFlight { key }, _) => AckState::InFlight { key },
            (ActionView::Cooldown { key, remaining }, _) => AckState::Cooldown { key, remaining },
            (ActionView::Done { key }, _) => AckState::Done { key },
        };
        out.push(acked);
        i += 1;
    }
    out
}

/// Build the `BTreeMap<u64, usize>` insertion-order index from a log
/// WITHOUT computing the full view. Used by the property checker
/// that builds ack slices for synthetic schedules.
pub fn insertion_order(log: &[OutboxEvent]) -> BTreeMap<u64, usize> {
    let mut order: BTreeMap<u64, usize> = BTreeMap::new();
    let mut counter: usize = 0;
    for ev in log {
        let key: u64 = match ev {
            OutboxEvent::Enqueued { key }
            | OutboxEvent::CreateSent { key }
            | OutboxEvent::CreateAcked { key, .. }
            | OutboxEvent::StatusSent { key, .. }
            | OutboxEvent::Acked { key }
            | OutboxEvent::Failed { key, .. }
            | OutboxEvent::Ticked { key } => *key,
        };
        if !order.contains_key(&key) {
            order.insert(key, counter);
            counter += 1;
        }
    }
    order
}
