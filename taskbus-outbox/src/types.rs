//! Public types for the outbox core. Everything here is `Clone +
//! PartialEq + Eq + Debug + Hash` so the property checkers can reason
//! about sets and orders without trait objects.

/// The caller-visible request to mirror a task to the provider.
///
/// `key` is the deterministic idempotency token (FNV-1a 64 over the
/// caller's unique key bytes, computed at the seam — see [`crate::token`]).
/// `status` is the desired target status; the reconcile step moves the
/// provider task to this status any time it changes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Intent {
    pub key: u64,
    pub title: String,
    pub status: ProviderStatus,
}

/// What the provider told us when we asked for the list. `key_seen_in_title`
/// is the token extracted from the task's actual title on the wire; the
/// reconcile step uses it to map observed rows back to caller intent keys.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Observed {
    pub provider_id: String,
    pub key_seen_in_title: Option<u64>,
    pub status: ProviderStatus,
}

/// Status enum, mirrors Operately's `pending` / `in_progress` / `done`
/// set (and the same enum on a Linear/Jira provider would map cleanly).
/// Integer-only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ProviderStatus {
    Pending,
    InProgress,
    Done,
}

/// What the reconcile step decided to emit next, per intent.
///
///   * `Create{key}`        — provider has no row for this token; send Create.
///   * `SetStatus{...}`    — provider has a row, but its status is wrong.
///   * `Skip{key}`          — already in sync, or back-off cooldown, or
///                            in-flight, or terminal-acked.
///   * `AckLocal{key}`      — observed the row with the matching token; the
///                            caller can drop the intent locally.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    Create {
        key: u64,
    },
    SetStatus {
        provider_id: String,
        status: ProviderStatus,
    },
    Skip {
        key: u64,
    },
    AckLocal {
        key: u64,
    },
}

/// Per-key view of what we have already done for an intent.
///
/// This is what reconcile consumes as its third argument. The shape is
/// designed so the brief's literal `(intents, observed, acked)`
/// signature has all the information O1 / O4 require:
///
///   * `Fresh`    — the outbox log has no entries for this key. The
///                  driver treats this as "free to Create" but routes
///                 the decision through `reconcile_fresh`, which checks
///                  `observed` first (lookup-before-create gate).
///   * `Done`     — terminal; reconcile emits `Skip`.
///   * `InFlight` — we sent a Create but have not seen one back yet;
///                  reconcile emits `Skip` to avoid duplicating.
///   * `Cooldown` — the last attempt failed; reconcile emits `Skip`
///                  while `remaining > 0`. When `remaining == 0` the
///                  driver routes through `reconcile_fresh` (i.e.,
///                  re-checks `observed` before re-Creating).
///   * `Created`  — provider acked; reconcile emits `SetStatus` if
///                  the intent's status diverges from the last-known
///                  observed status, or `AckLocal` if it matches.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum AckState {
    Fresh {
        key: u64,
    },
    Done {
        key: u64,
    },
    InFlight {
        key: u64,
    },
    Cooldown {
        key: u64,
        remaining: u64,
    },
    Created {
        key: u64,
        provider_id: String,
        status: ProviderStatus,
    },
}

/// The outbox event log — every transition is appended, never overwritten.
/// Replay = fold over this log = current per-key view.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum OutboxEvent {
    Enqueued {
        key: u64,
    },
    CreateSent {
        key: u64,
    },
    CreateAcked {
        key: u64,
        provider_id: String,
        status: ProviderStatus,
    },
    StatusSent {
        key: u64,
        status: ProviderStatus,
    },
    Acked {
        key: u64,
    },
    /// A Create attempt failed; back off for `retry_after_ticks`
    /// driver ticks before retrying. The fold keeps a separate
    /// per-key cooldown map for this — see [`crate::outbox::fold`].
    Failed {
        key: u64,
        retry_after_ticks: u64,
    },
    /// A cooldown tick. The fold counts these per key and reduces
    /// the cooldown to `retry_after_ticks` of the latest `Failed`
    /// minus the number of subsequent `Ticked` events for that key.
    /// Saturating at zero.
    Ticked {
        key: u64,
    },
}

/// Reasons a token extractor can fail. The reconcile layer treats every
/// non-`Ok` outcome as "do not Create" — that is property O4.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TokenParseError {
    MissingToken,
    MalformedToken,
}
