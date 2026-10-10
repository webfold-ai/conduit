//! `taskbus-outbox` — the pure, std-only core of an idempotent Operately mirror.
//!
//! ## Why this crate exists
//!
//! The Operately task bus in `conduit/src/task_bus.rs` creates Operately
//! tasks with **no idempotency token**. Operately itself has no
//! idempotency-key header on `tasks_create`, so a retry after a timeout or
//! a crash between create and ack can leave a duplicate task in Operately
//! (confirmed against the live API: nothing the client sends is used as
//! an idempotency key). This crate is the pure core of the layer that fixes
//! it, by:
//!
//!   1. Embedding a deterministic idempotency token in the task title
//!      (`[fp:XXXXXXXX]`, FNV-1a 64 — see [`token`]).
//!   2. Reconciling pending intents against the current provider list
//!      *before* emitting a Create (see [`reconcile`]).
//!   3. Tracking a replayable log of attempts (see [`outbox`]) so any
//!      crash between send and ack resumes without duplicating.
//!
//! ## What is in here
//!
//!   * [`token`]    — FNV-1a 64, title encoding, extraction, and the
//!                     collision policy.
//!   * [`types`]    — `Intent`, `Observed`, `Action`, `AckState`,
//!                     `OutboxEvent`, all integer-only and Aeneas-safe.
//!   * [`reconcile`]— Pure `reconcile(intents, observed, acked, in_flight,
//!                     cooldown) -> Vec<Action>`.
//!   * [`outbox`]   — Pure fold of an event log into a `Vec<Action>`
//!                     sequence and a per-key view.
//!
//! ## What is NOT in here
//!
//!   * No I/O, no async, no network. The async adapter that drives the
//!     reconcile / outbox over a real `TaskProvider` lives in conduit's
//!     own crate (`conduit/src/task_bus_outbox.rs`), and is listed under
//!     **COULD NOT TEST** in this delivery (see the repo-wide README).
//!
//! ## Aeneas-extractability contract
//!
//! The pure core (everything outside `#[cfg(test)]`) obeys:
//!
//!   * Integer arithmetic only — no `f32`/`f64`.
//!   * No `unsafe`.
//!   * No `unwrap()`/`expect()`/`panic!()`/`[]` indexing outside tests.
//!   * `BTreeMap`/`BTreeSet`/`Vec` (deterministic iteration), never
//!     `HashMap`/`HashSet` for state that is folded over.
//!   * No `dyn Trait` (trait objects) and no closures in the public core
//!     surface. Tests use `fn` items as fn-pointers for property
//!     checkers; the real impl is a `fn` item as well.

pub mod outbox;
pub mod reconcile;
pub mod token;
pub mod types;

// Re-exports for the test suite (and for downstream users who want a
// flat surface to drive the properties against).
pub use outbox::{fold, ActionView, OutboxView};
pub use reconcile::reconcile;
pub use token::{extract_token, fnv1a_64, token_suffix};
pub use types::{AckState, Action, Intent, Observed, OutboxEvent, ProviderStatus, TokenParseError};