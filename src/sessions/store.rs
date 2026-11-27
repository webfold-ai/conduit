//! The durable store: an append-only `iotadb-log` of session and checkpoint entries.
//!
//! Durable state lives on `iotadb-log` (CRC-framed, torn-tail recovery, fsync policy), the same
//! log `hcom`, the Operately outbox and the queue gate already persist through, via
//! [`crate::record_log`]. There is no SQLite here. The current view is a fold of the log: the last
//! `session` entry for an id wins, and the last `checkpoints` entry for a session replaces its set.
//! An entry equal to the current view is not appended, so re-ingesting the same transcript does not
//! grow the log.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;

use iotadb_log::FsyncPolicy;
use serde::Serialize;

use super::checkpoint::Checkpoint;
use super::events::Event;
use super::fold::SessionRecord;
use crate::record_log::RecordLog;

#[derive(Serialize)]
#[serde(tag = "t")]
enum Entry {
    #[serde(rename = "session")]
    Session { v: SessionRecord },
    #[serde(rename = "checkpoints")]
    Checkpoints { session: String, v: Vec<Checkpoint> },
    #[serde(rename = "event")]
    Event { v: Event },
}

/// The folded current view.
#[derive(Debug, Default)]
pub struct State {
    pub sessions: BTreeMap<String, SessionRecord>,
    /// Keyed by the session record id (`{source}:{session}`).
    pub checkpoints: BTreeMap<String, Vec<Checkpoint>>,
    /// Append order. Held in memory: fine for a dev stack, and the reason `events` is the first thing to
    /// move behind an iotaDB table at volume (docs section 9).
    pub events: Vec<Event>,
}

pub struct SessionStore {
    log: RecordLog,
    state: State,
}

impl SessionStore {
    /// Open (or create) the log at `path` and fold what is already in it. An entry that does not
    /// decode is skipped: a newer writer's entry kind must not stop an older reader.
    pub fn open(path: &Path) -> io::Result<Self> {
        let mut s = Self {
            log: RecordLog::open(path, FsyncPolicy::EveryRecord)?,
            state: State::default(),
        };
        s.refresh()?;
        Ok(s)
    }

    /// Fold what any other handle (another process, the ingest CLI) appended since the last call.
    pub fn refresh(&mut self) -> io::Result<()> {
        for payload in self.log.read_new()? {
            if let Some(entry) = decode(&payload) {
                match entry {
                    Entry::Session { v } => {
                        self.state.sessions.insert(v.id.clone(), v);
                    }
                    Entry::Checkpoints { session, v } => {
                        self.state.checkpoints.insert(session, v);
                    }
                    Entry::Event { v } => self.state.events.push(v),
                }
            }
        }
        Ok(())
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    /// Returns whether an entry was appended (false when the record is already current).
    pub fn put_session(&mut self, s: SessionRecord) -> io::Result<bool> {
        if self.state.sessions.get(&s.id) == Some(&s) {
            return Ok(false);
        }
        let entry =
            serde_json::to_vec(&Entry::Session { v: s.clone() }).map_err(io::Error::other)?;
        self.log.append(&entry)?;
        self.refresh()?;
        Ok(true)
    }

    /// Replace the checkpoint set of a session. An empty set for a session that has none is a no-op.
    pub fn put_checkpoints(&mut self, session_id: &str, cps: Vec<Checkpoint>) -> io::Result<bool> {
        let current = self
            .state
            .checkpoints
            .get(session_id)
            .cloned()
            .unwrap_or_default();
        if current == cps {
            return Ok(false);
        }
        let entry = serde_json::to_vec(&Entry::Checkpoints {
            session: session_id.to_string(),
            v: cps.clone(),
        })
        .map_err(io::Error::other)?;
        self.log.append(&entry)?;
        self.refresh()?;
        Ok(true)
    }
}

impl SessionStore {
    /// Append one validated event.
    pub fn put_event(&mut self, e: Event) -> io::Result<()> {
        let entry = serde_json::to_vec(&Entry::Event { v: e.clone() }).map_err(io::Error::other)?;
        // Folded by `refresh`, not pushed here: the log returns this handle's own appends too, so pushing
        // here as well would count the event twice.
        self.log.append(&entry)?;
        self.refresh()
    }
}

/// Decode by hand: through `serde_json::Value`, not a derived internally tagged enum. serde buffers an
/// internally tagged enum's body as `Content`, and with serde_json's `arbitrary_precision` feature (on
/// somewhere in this dependency graph) a float inside that buffer comes back as a map, so an event's
/// `duration_ms` failed to read back while its `usage` integers did. An entry that does not decode is
/// skipped (a newer writer's kind must not stop an older reader).
fn decode(payload: &[u8]) -> Option<Entry> {
    let mut v: serde_json::Value = serde_json::from_slice(payload).ok()?;
    let tag = v.get("t")?.as_str()?.to_string();
    let body = v.get_mut("v").map(serde_json::Value::take);
    match tag.as_str() {
        "session" => serde_json::from_value(body?)
            .ok()
            .map(|v| Entry::Session { v }),
        "checkpoints" => {
            let session = v.get("session")?.as_str()?.to_string();
            serde_json::from_value(body?)
                .ok()
                .map(|v| Entry::Checkpoints { session, v })
        }
        "event" => serde_json::from_value(body?)
            .ok()
            .map(|v| Entry::Event { v }),
        _ => None,
    }
}
