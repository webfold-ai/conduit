//! The Operately outbox: an async adapter that drives the pure
//! `taskbus-outbox` core over a real [`TaskProvider`] (typically
//! [`crate::task_bus::OperatelyProvider`]) from a durable log.
//!
//! ## Shape
//!
//! - [`OutboxAdapter::enqueue`] is the only call on a dispatch hot path: it
//!   appends the intent to the durable outbox log and returns. It never
//!   talks to the provider.
//! - [`OutboxAdapter::run_once`] is the background pass: it reads the log,
//!   lists the project's provider tasks, maps each row back to an intent by
//!   the `[fp:<16 hex>]` token in its title, runs the core's `reconcile`,
//!   performs the Create / SetStatus actions through the provider, and
//!   appends `CreateSent` / `CreateAcked` / `StatusSent` / `Acked` /
//!   `Failed` / `Ticked` events to the log as it goes.
//!
//! The log (a [`crate::record_log::RecordLog`] on iotadb-log) is the
//! durability boundary: every decision is re-derived from it on each pass,
//! so a process that dies anywhere — including between the provider's
//! create succeeding and `CreateAcked` being written — resumes by reopening
//! the log, with no duplicate created.
//!
//! ## What the adapter adds to the core's rules
//!
//! The core decides per intent from `(intents, observed, acked)`. Two cases
//! it leaves stuck are decided here, before `reconcile` runs:
//!
//! - **Adoption.** A row carrying an intent's token, for an intent the log
//!   does not yet record as created (a create whose response was lost, or
//!   a crash before `CreateAcked`), is adopted: `CreateAcked` is appended
//!   with the observed row's id. Lookup-before-create, made durable.
//! - **Unknown outcome.** A create that failed, or was orphaned by a crash
//!   (`CreateSent` with nothing after it), may still have landed. The core
//!   would keep such a key `InFlight` forever (never retried). The adapter
//!   puts it in a cooldown of `retry_after_passes` passes (a crash-orphan
//!   gets a `Failed` appended) and, once the cooldown has elapsed, hands it
//!   back to `reconcile` as fresh — which looks the token up in the list
//!   before creating.
//!
//! Exactly-once creation therefore holds as long as a created row becomes
//! visible in `list()` within `retry_after_passes - 1` list calls of the
//! create. A provider whose list lags longer than that can still get a
//! duplicate; the SYNTHETIC boundary test below demonstrates this.
//!
//! One driver per outbox log: two processes running `run_once` on the same
//! log concurrently can both create. `enqueue` from any number of handles
//! is fine. [`crate::outbox_driver`] is the daemon-side driver and enforces
//! this with an advisory lock on a sidecar file.
//!
//! ## Status after settlement
//!
//! `AckLocal` (row seen with the desired status) appends `Acked`, which is
//! terminal in the core. Enqueueing a settled intent again with a different
//! status re-opens it (`Enqueued`); the next pass adopts the existing row by
//! token and moves its status. A title change after creation is not
//! propagated (the core has no rename action).

use std::io;
use std::path::Path;

use iotadb_log::FsyncPolicy;
use taskbus_outbox::outbox::{self, ActionView, OutboxView};
use taskbus_outbox::reconcile::reconcile;
use taskbus_outbox::token::{embed_token, extract_token};
use taskbus_outbox::types::{AckState, Action, Intent, Observed, OutboxEvent, ProviderStatus};

use crate::record_log::{put_str, take_str, take_u64, take_u8, RecordLog};
use crate::task_bus::{TaskBusError, TaskProvider, TaskRef};

/// Provider status labels, matched case-insensitively both ways (the
/// provider's `set_status` picks among the task's available statuses by
/// label; `list()` rows are mapped back by label).
#[derive(Clone, Debug)]
pub struct StatusLabels {
    pub pending: String,
    pub in_progress: String,
    pub done: String,
}

impl Default for StatusLabels {
    fn default() -> Self {
        Self {
            pending: "Pending".into(),
            in_progress: "In Progress".into(),
            done: "Done".into(),
        }
    }
}

impl StatusLabels {
    fn label(&self, s: ProviderStatus) -> &str {
        match s {
            ProviderStatus::Pending => &self.pending,
            ProviderStatus::InProgress => &self.in_progress,
            ProviderStatus::Done => &self.done,
        }
    }

    /// A label that is neither `done` nor `in_progress` reads as Pending.
    fn status(&self, label: Option<&str>) -> ProviderStatus {
        match label {
            Some(l) if l.eq_ignore_ascii_case(&self.done) => ProviderStatus::Done,
            Some(l) if l.eq_ignore_ascii_case(&self.in_progress) => ProviderStatus::InProgress,
            _ => ProviderStatus::Pending,
        }
    }
}

/// Adapter configuration.
#[derive(Clone, Debug)]
pub struct OutboxConfig {
    /// Passed to `provider.list()` and `provider.create()`.
    pub project_id: String,
    /// `YYYY-MM-DD` sent on every create (Operately rejects a create without
    /// a due date).
    pub due_date: String,
    /// Passes to wait after a create whose outcome is unknown (failed,
    /// timed out, orphaned by a crash) before looking the token up again
    /// and, if absent, re-creating. Must exceed the provider's list lag in
    /// list calls; see the module doc.
    pub retry_after_passes: u64,
    pub labels: StatusLabels,
}

impl OutboxConfig {
    pub fn new(project_id: impl Into<String>, due_date: impl Into<String>) -> Self {
        Self {
            project_id: project_id.into(),
            due_date: due_date.into(),
            retry_after_passes: 3,
            labels: StatusLabels::default(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OutboxError {
    #[error("outbox log: {0}")]
    Log(#[from] io::Error),
    #[error("provider: {0}")]
    Provider(#[from] TaskBusError),
}

/// What one pass did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PassReport {
    pub created: u64,
    pub create_failed: u64,
    pub adopted: u64,
    pub orphans_cooled: u64,
    pub status_set: u64,
    pub status_failed: u64,
    pub acked: u64,
    /// Create / set-status calls the provider rejected with 401. Those
    /// failures are also counted in `create_failed` / `status_failed` (and
    /// recorded as `Failed`); this count lets a driver tell "the credential
    /// is bad" from "the provider is flaky" without parsing errors.
    pub auth_rejected: u64,
}

/// A defect a test build can switch on in the real adapter, so the property
/// checker runs against the real code and against that code with exactly
/// one point changed.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mutation {
    None,
    /// Decide creates without the provider list (no lookup-before-create,
    /// no adoption).
    NoLookupBeforeCreate,
    /// Append `CreateAcked` before the provider's create call.
    AckBeforeProviderCall,
    /// Create with the bare title (no `[fp:…]` token).
    NoTokenInTitle,
}

/// The adapter. See the module doc.
pub struct OutboxAdapter {
    log: RecordLog,
    config: OutboxConfig,
    /// Every outbox event in the log, in order (the core's fold input).
    events: Vec<OutboxEvent>,
    /// Latest intent per key, in first-enqueue order.
    intents: Vec<Intent>,
    #[cfg(test)]
    mutation: Mutation,
}

impl OutboxAdapter {
    /// Open (or create) the outbox log at `path`, fsyncing every record.
    ///
    /// # Errors
    /// The log could not be opened or read.
    pub fn open(path: &Path, config: OutboxConfig) -> io::Result<Self> {
        Self::open_with_policy(path, config, FsyncPolicy::EveryRecord)
    }

    /// As [`OutboxAdapter::open`], with an explicit fsync policy.
    ///
    /// # Errors
    /// The log could not be opened or read.
    pub fn open_with_policy(
        path: &Path,
        config: OutboxConfig,
        policy: FsyncPolicy,
    ) -> io::Result<Self> {
        let mut me = Self {
            log: RecordLog::open(path, policy)?,
            config,
            events: Vec::new(),
            intents: Vec::new(),
            #[cfg(test)]
            mutation: Mutation::None,
        };
        me.refresh()?;
        Ok(me)
    }

    /// The outbox events folded so far, oldest first.
    pub fn events(&self) -> &[OutboxEvent] {
        &self.events
    }

    /// The current intents, in first-enqueue order.
    pub fn intents(&self) -> &[Intent] {
        &self.intents
    }

    fn refresh(&mut self) -> io::Result<()> {
        for rec in self.log.read_new()? {
            match decode(&rec) {
                Some(Record::Intent(i)) => match self.intents.iter_mut().find(|x| x.key == i.key) {
                    Some(slot) => *slot = i,
                    None => self.intents.push(i),
                },
                Some(Record::Event(e)) => self.events.push(e),
                None => {}
            }
        }
        Ok(())
    }

    fn append(&mut self, rec: &Record) -> io::Result<()> {
        self.log.append(&encode(rec))?;
        self.refresh()
    }

    fn event(&mut self, ev: OutboxEvent) -> io::Result<()> {
        self.append(&Record::Event(ev))
    }

    /// Record that `intent` should be mirrored. Durable on return; no
    /// provider call. Re-enqueueing a key updates its title/status; a
    /// settled key whose status changes is re-opened.
    ///
    /// # Errors
    /// The log could not be appended to.
    pub fn enqueue(&mut self, intent: Intent) -> io::Result<()> {
        self.refresh()?;
        let prev = self.intents.iter().find(|x| x.key == intent.key).cloned();
        if prev.as_ref() == Some(&intent) {
            return Ok(());
        }
        let key = intent.key;
        let reopen = prev.as_ref().is_some_and(|p| p.status != intent.status)
            && matches!(self.shape(key), Some(ActionView::Done { .. }));
        self.append(&Record::Intent(intent))?;
        if prev.is_none() || reopen {
            self.event(OutboxEvent::Enqueued { key })?;
        }
        Ok(())
    }

    fn shape(&self, key: u64) -> Option<ActionView> {
        let view = outbox::fold(&self.events);
        let order = outbox::insertion_order(&self.events);
        order.get(&key).and_then(|i| view.per_key.get(*i)).cloned()
    }

    fn observed_from(&self, t: &TaskRef) -> Observed {
        Observed {
            provider_id: t.id.clone(),
            key_seen_in_title: extract_token(&t.title).ok().map(|(k, _)| k),
            status: self.config.labels.status(t.status_label.as_deref()),
        }
    }

    /// One reconcile pass. See the module doc.
    ///
    /// # Errors
    /// [`OutboxError::Log`] if the log cannot be read or appended (the pass
    /// stops; everything appended so far stands). [`OutboxError::Provider`]
    /// only if `list()` fails — create / set-status failures are recorded
    /// as `Failed` and the pass continues.
    pub async fn run_once<P: TaskProvider>(
        &mut self,
        provider: &P,
    ) -> Result<PassReport, OutboxError> {
        self.refresh()?;
        let mut report = PassReport::default();

        // 1. What the provider shows, mapped to intents by token.
        let rows = provider.list(&self.config.project_id).await?;

        // 2. One cooldown tick per pass whose list() succeeded: a cooldown
        // counts list observations, because what it waits for is a lagging
        // row to show up in a list. (Ticking on passes whose list failed let
        // the cooldown run out with the row still unseen: duplicates.)
        let view: OutboxView = outbox::fold(&self.events);
        let cooling: Vec<u64> = view
            .cooldowns
            .iter()
            .filter(|(_, r)| **r > 0)
            .map(|(k, _)| *k)
            .collect();
        for key in cooling {
            self.event(OutboxEvent::Ticked { key })?;
        }
        #[allow(unused_mut)]
        let mut observed: Vec<Observed> = rows.iter().map(|t| self.observed_from(t)).collect();
        #[cfg(test)]
        if self.mutation == Mutation::NoLookupBeforeCreate {
            observed.clear();
        }

        // 3. Per-intent state, with the adapter's two rules applied.
        let intents = self.intents.clone();
        let keys: Vec<u64> = intents.iter().map(|i| i.key).collect();
        let view = outbox::fold(&self.events);
        let order = outbox::insertion_order(&self.events);
        let mut acked: Vec<AckState> = outbox::view_to_ack_state(&view, &order, &keys);
        for (i, intent) in intents.iter().enumerate() {
            let key = intent.key;
            let shape = order.get(&key).and_then(|ix| view.per_key.get(*ix));
            if matches!(
                shape,
                Some(ActionView::Created { .. } | ActionView::Done { .. })
            ) {
                continue;
            }
            if let Some(row) = observed.iter().find(|o| o.key_seen_in_title == Some(key)) {
                // Adoption: the row exists; record it instead of creating.
                self.event(OutboxEvent::CreateAcked {
                    key,
                    provider_id: row.provider_id.clone(),
                    status: row.status,
                })?;
                acked[i] = AckState::Created {
                    key,
                    provider_id: row.provider_id.clone(),
                    status: row.status,
                };
                report.adopted += 1;
            } else if matches!(acked[i], AckState::InFlight { .. }) {
                if view.in_flight.contains(&key) {
                    // CreateSent with nothing after it: a crash mid-create.
                    // The row may exist but not be listed yet: cool down.
                    let retry = self.config.retry_after_passes;
                    self.event(OutboxEvent::Failed {
                        key,
                        retry_after_ticks: retry,
                    })?;
                    acked[i] = AckState::Cooldown {
                        key,
                        remaining: retry,
                    };
                    report.orphans_cooled += 1;
                } else {
                    // A failed attempt whose cooldown has elapsed, and the
                    // token is still not listed: free to create again.
                    acked[i] = AckState::Fresh { key };
                }
            }
        }

        // 4. Reconcile (one action per intent, in intent order) and act.
        let actions = reconcile(&intents, &observed, &acked);
        for (intent, action) in intents.iter().zip(&actions) {
            self.dispatch(provider, intent, action, &mut report).await?;
        }
        Ok(report)
    }

    async fn dispatch<P: TaskProvider>(
        &mut self,
        provider: &P,
        intent: &Intent,
        action: &Action,
        report: &mut PassReport,
    ) -> Result<(), OutboxError> {
        let retry = self.config.retry_after_passes;
        match action {
            Action::Create { key } => {
                let key = *key;
                // Durable before the call: a crash during it leaves a
                // CreateSent that the next pass treats as an unknown outcome.
                self.event(OutboxEvent::CreateSent { key })?;
                #[allow(unused_mut)]
                let mut title = embed_token(&intent.title, key);
                #[cfg(test)]
                {
                    if self.mutation == Mutation::NoTokenInTitle {
                        title = intent.title.clone();
                    }
                    if self.mutation == Mutation::AckBeforeProviderCall {
                        self.event(OutboxEvent::CreateAcked {
                            key,
                            provider_id: String::new(),
                            status: ProviderStatus::Pending,
                        })?;
                    }
                }
                let created = provider
                    .create(&self.config.project_id, &title, None, &self.config.due_date)
                    .await;
                match created {
                    Ok(row) => {
                        let status = self.config.labels.status(row.status_label.as_deref());
                        self.event(OutboxEvent::CreateAcked {
                            key,
                            provider_id: row.id,
                            status,
                        })?;
                        report.created += 1;
                    }
                    Err(e) => {
                        // Unknown outcome: it may have been created anyway.
                        self.event(OutboxEvent::Failed {
                            key,
                            retry_after_ticks: retry,
                        })?;
                        report.create_failed += 1;
                        report.auth_rejected += u64::from(e.is_auth_rejection());
                    }
                }
            }
            Action::SetStatus {
                provider_id,
                status,
            } => {
                self.event(OutboxEvent::StatusSent {
                    key: intent.key,
                    status: *status,
                })?;
                let label = self.config.labels.label(*status).to_owned();
                match provider.set_status(provider_id, &label).await {
                    Ok(_) => report.status_set += 1,
                    Err(e) => {
                        // Back off; the next pass compares the listed status
                        // with the intent again and re-sends if it still differs.
                        self.event(OutboxEvent::Failed {
                            key: intent.key,
                            retry_after_ticks: retry,
                        })?;
                        report.status_failed += 1;
                        report.auth_rejected += u64::from(e.is_auth_rejection());
                    }
                }
            }
            Action::AckLocal { key } => {
                self.event(OutboxEvent::Acked { key: *key })?;
                report.acked += 1;
            }
            Action::Skip { .. } => {}
        }
        Ok(())
    }

    /// Switch on a test-build defect (see [`Mutation`]); used by the driver's
    /// checker to run the real driver over the real adapter with one point
    /// changed.
    #[cfg(test)]
    pub(crate) fn set_mutation(&mut self, mutation: Mutation) {
        self.mutation = mutation;
    }

    /// fsync the log (meaningful under a non-`EveryRecord` policy).
    ///
    /// # Errors
    /// The sync failed.
    pub fn sync(&mut self) -> io::Result<()> {
        self.log.sync()
    }
}

// ─── durable record codec ───────────────────────────────────────────────────

enum Record {
    Intent(Intent),
    Event(OutboxEvent),
}

const TAG_INTENT: u8 = 0x01;
const TAG_ENQUEUED: u8 = 0x10;
const TAG_CREATE_SENT: u8 = 0x11;
const TAG_CREATE_ACKED: u8 = 0x12;
const TAG_STATUS_SENT: u8 = 0x13;
const TAG_ACKED: u8 = 0x14;
const TAG_FAILED: u8 = 0x15;
const TAG_TICKED: u8 = 0x16;

fn status_byte(s: ProviderStatus) -> u8 {
    match s {
        ProviderStatus::Pending => 0,
        ProviderStatus::InProgress => 1,
        ProviderStatus::Done => 2,
    }
}

fn byte_status(b: u8) -> Option<ProviderStatus> {
    match b {
        0 => Some(ProviderStatus::Pending),
        1 => Some(ProviderStatus::InProgress),
        2 => Some(ProviderStatus::Done),
        _ => None,
    }
}

fn encode(rec: &Record) -> Vec<u8> {
    let mut b = Vec::new();
    let key_only = |b: &mut Vec<u8>, tag: u8, key: u64| {
        b.push(tag);
        b.extend_from_slice(&key.to_be_bytes());
    };
    match rec {
        Record::Intent(i) => {
            key_only(&mut b, TAG_INTENT, i.key);
            b.push(status_byte(i.status));
            put_str(&mut b, &i.title);
        }
        Record::Event(e) => match e {
            OutboxEvent::Enqueued { key } => key_only(&mut b, TAG_ENQUEUED, *key),
            OutboxEvent::CreateSent { key } => key_only(&mut b, TAG_CREATE_SENT, *key),
            OutboxEvent::CreateAcked {
                key,
                provider_id,
                status,
            } => {
                key_only(&mut b, TAG_CREATE_ACKED, *key);
                b.push(status_byte(*status));
                put_str(&mut b, provider_id);
            }
            OutboxEvent::StatusSent { key, status } => {
                key_only(&mut b, TAG_STATUS_SENT, *key);
                b.push(status_byte(*status));
            }
            OutboxEvent::Acked { key } => key_only(&mut b, TAG_ACKED, *key),
            OutboxEvent::Failed {
                key,
                retry_after_ticks,
            } => {
                key_only(&mut b, TAG_FAILED, *key);
                b.extend_from_slice(&retry_after_ticks.to_be_bytes());
            }
            OutboxEvent::Ticked { key } => key_only(&mut b, TAG_TICKED, *key),
        },
    }
    b
}

fn decode(buf: &[u8]) -> Option<Record> {
    let mut r = buf;
    let tag = take_u8(&mut r)?;
    let key = take_u64(&mut r)?;
    let rec = match tag {
        TAG_INTENT => {
            let status = byte_status(take_u8(&mut r)?)?;
            Record::Intent(Intent {
                key,
                title: take_str(&mut r)?,
                status,
            })
        }
        TAG_ENQUEUED => Record::Event(OutboxEvent::Enqueued { key }),
        TAG_CREATE_SENT => Record::Event(OutboxEvent::CreateSent { key }),
        TAG_CREATE_ACKED => {
            let status = byte_status(take_u8(&mut r)?)?;
            Record::Event(OutboxEvent::CreateAcked {
                key,
                provider_id: take_str(&mut r)?,
                status,
            })
        }
        TAG_STATUS_SENT => Record::Event(OutboxEvent::StatusSent {
            key,
            status: byte_status(take_u8(&mut r)?)?,
        }),
        TAG_ACKED => Record::Event(OutboxEvent::Acked { key }),
        TAG_FAILED => Record::Event(OutboxEvent::Failed {
            key,
            retry_after_ticks: take_u64(&mut r)?,
        }),
        TAG_TICKED => Record::Event(OutboxEvent::Ticked { key }),
        _ => return None,
    };
    r.is_empty().then_some(rec)
}

#[cfg(test)]
#[path = "task_bus_outbox/tests.rs"]
mod tests;
