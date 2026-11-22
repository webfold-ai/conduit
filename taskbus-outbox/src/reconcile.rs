//! The pure reconcile step.
//!
//! Given the caller's current intents, what the provider currently shows
//! us (the `Observed` list), and the outbox's per-key view of what we
//! have already done (the `AckState` slice, parallel to `intents`),
//! emit the next set of `Action`s to converge.
//!
//! ## Signature (and why it is the shape it is)
//!
//! The brief specified `reconcile(intents, observed, acked) -> Vec<Action>`.
//! That signature is kept verbatim here. The per-key view (`AckState`)
//! carries the in-flight / cooldown / terminal-ack / created-state
//! needed for O1 / O2 / O4 — those states cannot be inferred from "is
//! this key acked or not" alone. Splitting them across two slices
//! (acked vs. in-flight) would be a worse design: one source of
//! truth per key, derived from the event log, is what the
//! outbox-state-machine piece is for.
//!
//! ## Ordering guarantee
//!
//! Actions are emitted in **input order**: actions for `intents[i]` come
//! before actions for `intents[j]` whenever `i < j`. That gives the
//! caller a stable ordering without bringing `HashMap` iteration into
//! the core (Aeneas-extractability rule: deterministic iteration only).
//!
//! ## Aeneas notes
//!
//! No `unwrap`/`expect`/`panic!`/`[]` indexing on user data, no
//! `HashMap`, no `f32`/`f64`, no `dyn Trait`, no closures. All control
//! is via indexed loops over the input slices (range-bounded, not
//! element-bounded).

use crate::types::{AckState, Action, Intent, Observed};

/// Pure: emit the next set of actions. See the module doc for the
/// signature rationale.
///
/// `acked` is parallel to `intents`: `acked.len()` may be <
///
/// `intents.len()` if some intents have never been observed — those
/// rows are treated as "fresh" and will emit `Create`. `acked[i]`
/// (when present) describes what we have already done for
/// `intents[i]`.
pub fn reconcile(intents: &[Intent], observed: &[Observed], acked: &[AckState]) -> Vec<Action> {
    let mut out: Vec<Action> = Vec::with_capacity(intents.len());
    let mut i: usize = 0;
    while i < intents.len() {
        let intent: &Intent = &intents[i];
        let key: u64 = intent.key;

        // Look up the per-key AckState (if any) and decide.
        let state: Option<&AckState> = if i < acked.len() {
            Some(&acked[i])
        } else {
            None
        };

        let action: Action = match state {
            Some(s) => match s {
                AckState::Fresh { .. } => reconcile_fresh(intent, observed),
                AckState::Done { .. } => Action::Skip { key },
                AckState::InFlight { .. } => {
                    // Create sent, no provider ack yet. Skip to avoid
                    // a duplicate Create if reconcile re-fires.
                    Action::Skip { key }
                }
                AckState::Cooldown { remaining, .. } => {
                    if *remaining > 0 {
                        Action::Skip { key }
                    } else {
                        // Cooldown expired: treat as fresh.
                        reconcile_fresh(intent, observed)
                    }
                }
                AckState::Created { .. } => {
                    // Provider acked. If observed says the status
                    // diverges, SetStatus; if observed matches (or
                    // observed has no row — list lag), AckLocal /
                    // Skip.
                    match observe_for(observed, key) {
                        Some(o) => {
                            if o.status != intent.status {
                                Action::SetStatus {
                                    provider_id: o.provider_id.clone(),
                                    status: intent.status,
                                }
                            } else {
                                Action::AckLocal { key }
                            }
                        }
                        None => {
                            // List lag: provider has the task but we
                            // cannot see it on the list call. Don't
                            // re-Create (we know Create acked
                            // already) — wait for the next list.
                            Action::Skip { key }
                        }
                    }
                }
            },
            None => reconcile_fresh(intent, observed),
        };

        out.push(action);
        i += 1;
    }
    out
}

/// Decide the action for an intent that has no prior `AckState` (or
/// whose cooldown has expired). Two cases:
///
///   1. `observed` has a row carrying this token → AckLocal (in sync)
///      or SetStatus (status diverges). Note: this is the **fresh**
///      retry path after a `Failed`, and also the path that runs
///      before the first Create. Either way, looking up by token in
///      `observed` is the lookup-before-create gate, and is the only
///      thing preventing a duplicate Create from being emitted here.
///   2. `observed` has no such row → `Create`.
fn reconcile_fresh(intent: &Intent, observed: &[Observed]) -> Action {
    let key: u64 = intent.key;
    match observe_for(observed, key) {
        Some(o) => {
            if o.status != intent.status {
                Action::SetStatus {
                    provider_id: o.provider_id.clone(),
                    status: intent.status,
                }
            } else {
                Action::AckLocal { key }
            }
        }
        None => Action::Create { key },
    }
}

/// Linear lookup of an observed row by extracted token.
fn observe_for(observed: &[Observed], key: u64) -> Option<Observed> {
    let mut k: usize = 0;
    while k < observed.len() {
        let row: &Observed = &observed[k];
        if row.key_seen_in_title == Some(key) {
            return Some(row.clone());
        }
        k += 1;
    }
    None
}
