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
use serde::{Deserialize, Serialize};

use super::checkpoint::Checkpoint;
use super::fold::SessionRecord;
use crate::record_log::RecordLog;

#[derive(Serialize, Deserialize)]
#[serde(tag = "t")]
enum Entry {
    #[serde(rename = "session")]
    Session { v: SessionRecord },
    #[serde(rename = "checkpoints")]
    Checkpoints { session: String, v: Vec<Checkpoint> },
}

/// The folded current view.
#[derive(Debug, Default)]
pub struct State {
    pub sessions: BTreeMap<String, SessionRecord>,
    /// Keyed by the session record id (`{source}:{session}`).
    pub checkpoints: BTreeMap<String, Vec<Checkpoint>>,
}

pub struct SessionStore {
    log: RecordLog,
    state: State,
}

impl SessionStore {
    /// Open (or create) the log at `path` and fold what is already in it. An entry that does not
    /// decode is skipped: a newer writer's entry kind must not stop an older reader.
    pub fn open(path: &Path) -> io::Result<Self> {
        let mut log = RecordLog::open(path, FsyncPolicy::EveryRecord)?;
        let mut state = State::default();
        for payload in log.read_new()? {
            match serde_json::from_slice::<Entry>(&payload) {
                Ok(Entry::Session { v }) => {
                    state.sessions.insert(v.id.clone(), v);
                }
                Ok(Entry::Checkpoints { session, v }) => {
                    state.checkpoints.insert(session, v);
                }
                Err(_) => {}
            }
        }
        Ok(Self { log, state })
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    /// Returns whether an entry was appended (false when the record is already current).
    pub fn put_session(&mut self, s: SessionRecord) -> io::Result<bool> {
        if self.state.sessions.get(&s.id) == Some(&s) {
            return Ok(false);
        }
        let entry = serde_json::to_vec(&Entry::Session { v: s.clone() }).map_err(io::Error::other)?;
        self.log.append(&entry)?;
        self.state.sessions.insert(s.id.clone(), s);
        Ok(true)
    }

    /// Replace the checkpoint set of a session. An empty set for a session that has none is a no-op.
    pub fn put_checkpoints(&mut self, session_id: &str, cps: Vec<Checkpoint>) -> io::Result<bool> {
        let current = self.state.checkpoints.get(session_id).cloned().unwrap_or_default();
        if current == cps {
            return Ok(false);
        }
        let entry = serde_json::to_vec(&Entry::Checkpoints { session: session_id.to_string(), v: cps.clone() })
            .map_err(io::Error::other)?;
        self.log.append(&entry)?;
        self.state.checkpoints.insert(session_id.to_string(), cps);
        Ok(true)
    }
}
