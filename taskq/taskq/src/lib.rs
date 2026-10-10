//! `taskq` — the leased task queue adapter over `sangdb-log`.
//!
//! This crate is the adapter half of the taskq migration that retires
//! `conduit/src/hcom.rs`. It contains:
//!
//! - [`TaskQueue::open`] — open a queue on a directory.
//! - [`TaskQueue::enqueue`] — write a task + its payload bytes to the log.
//! - [`TaskQueue::claim`] — claim the oldest Pending task whose `retry_at <= now`.
//! - [`TaskQueue::heartbeat`], [`TaskQueue::done`], [`TaskQueue::fail`],
//!   [`TaskQueue::release`] — worker-side mutators.
//! - [`TaskQueue::refresh`] — fold in any new events from the log (the
//!   "tail-driven refresh" that lets a second handle opened separately on
//!   the same log see appended events without reopening).
//! - [`TaskQueue::payload`] — read a task's payload bytes by task_id (the
//!   bytes live in their own log records, addressed by `(payload_offset,
//!   payload_len)` and indexed in memory by task_id).
//!
//! ## On-disk wire format
//!
//! The adapter writes 8 record types to a single `sangdb_log::Log`:
//!
//! | Tag | Record | Fold-visible |
//! |-----|--------|--------------|
//! | 0x01 | `Enqueued { task_id, target, payload_offset, payload_len }` | yes |
//! | 0x02 | `Claimed { task_id, worker, deadline_tick }` | yes |
//! | 0x03 | `Heartbeat { task_id, fence, deadline_tick }` | yes |
//! | 0x04 | `Done { task_id, fence }` | yes |
//! | 0x05 | `Failed { task_id, fence, retry_at_tick }` | yes |
//! | 0x06 | `Released { task_id, fence }` | yes |
//! | 0x07 | `Tick { now }` | yes |
//! | 0x10 | `Payload { task_id, bytes }` | no — adapter-only |
//!
//! Each tag byte is followed by a big-endian fixed-width field encoding.
//! Targets and workers are length-prefixed UTF-8 strings.
//!
//! ## Threading model
//!
//! A single `TaskQueue` handle is **not** `Sync`; the user is expected to
//! wrap it in a `Mutex`. Two `TaskQueue` handles on the same log
//! directory are independent — that is the "two processes" property
//! covered by Q5. To emulate a second process in tests, open two handles
//! via [`TaskQueue::open`] on the same path; the second one will see
//! records the first appended only after a [`TaskQueue::refresh`] call
//! (or `tail`-style read).
//!
//! ## Compatibility
//!
//! The [`compat`] module contains a one-shot migrator that imports the
//! legacy `conduit::hcom` ledger (a kleis `kvlog` AOF with `hcom:` keys
//! containing `S\t<key>\t<hex>` lines) into the queue's event stream.
//! See [`compat::import_hcom_kvlog`].

#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::needless_pass_by_value)]

pub use taskq_core::{
    Claim, Event, Fence, State, TaskState, TaskStateKind, DEFAULT_LEASE_TICKS,
    DEFAULT_MAX_FAILURES,
};

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use sangdb_log::{FileWriter, FsyncPolicy, Log, Offset};

// ─── wire codec ─────────────────────────────────────────────────────────────

const TAG_ENQUEUED: u8 = 0x01;
const TAG_CLAIMED: u8 = 0x02;
const TAG_HEARTBEAT: u8 = 0x03;
const TAG_DONE: u8 = 0x04;
const TAG_FAILED: u8 = 0x05;
const TAG_RELEASED: u8 = 0x06;
const TAG_TICK: u8 = 0x07;
const TAG_PAYLOAD: u8 = 0x10;

#[derive(Debug)]
enum DecodedRecord {
    Event(Event),
    Payload { task_id: u64, bytes: Vec<u8> },
}

fn encode_event(ev: &Event) -> Vec<u8> {
    match ev {
        Event::Enqueued { task_id, target, payload_offset, payload_len } => {
            let mut buf = Vec::new();
            buf.push(TAG_ENQUEUED);
            buf.extend_from_slice(&task_id.to_be_bytes());
            let tbytes = target.as_bytes();
            buf.extend_from_slice(&(tbytes.len() as u32).to_be_bytes());
            buf.extend_from_slice(tbytes);
            buf.extend_from_slice(&payload_offset.to_be_bytes());
            buf.extend_from_slice(&payload_len.to_be_bytes());
            buf
        }
        Event::Claimed { task_id, worker, deadline_tick } => {
            let mut buf = Vec::new();
            buf.push(TAG_CLAIMED);
            buf.extend_from_slice(&task_id.to_be_bytes());
            let wbytes = worker.as_bytes();
            buf.extend_from_slice(&(wbytes.len() as u32).to_be_bytes());
            buf.extend_from_slice(wbytes);
            buf.extend_from_slice(&deadline_tick.to_be_bytes());
            buf
        }
        Event::Heartbeat { task_id, fence, deadline_tick } => {
            let mut buf = Vec::new();
            buf.push(TAG_HEARTBEAT);
            buf.extend_from_slice(&task_id.to_be_bytes());
            buf.extend_from_slice(&fence.to_be_bytes());
            buf.extend_from_slice(&deadline_tick.to_be_bytes());
            buf
        }
        Event::Done { task_id, fence } => {
            let mut buf = Vec::new();
            buf.push(TAG_DONE);
            buf.extend_from_slice(&task_id.to_be_bytes());
            buf.extend_from_slice(&fence.to_be_bytes());
            buf
        }
        Event::Failed { task_id, fence, retry_at_tick } => {
            let mut buf = Vec::new();
            buf.push(TAG_FAILED);
            buf.extend_from_slice(&task_id.to_be_bytes());
            buf.extend_from_slice(&fence.to_be_bytes());
            buf.extend_from_slice(&retry_at_tick.to_be_bytes());
            buf
        }
        Event::Released { task_id, fence } => {
            let mut buf = Vec::new();
            buf.push(TAG_RELEASED);
            buf.extend_from_slice(&task_id.to_be_bytes());
            buf.extend_from_slice(&fence.to_be_bytes());
            buf
        }
        Event::Tick { now } => {
            let mut buf = Vec::new();
            buf.push(TAG_TICK);
            buf.extend_from_slice(&now.to_be_bytes());
            buf
        }
    }
}

fn encode_payload(task_id: u64, bytes: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + 8 + 4 + bytes.len());
    buf.push(TAG_PAYLOAD);
    buf.extend_from_slice(&task_id.to_be_bytes());
    buf.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    buf.extend_from_slice(bytes);
    buf
}

fn decode_record(buf: &[u8]) -> Result<DecodedRecord, DecodeError> {
    if buf.is_empty() {
        return Err(DecodeError::Empty);
    }
    let tag = buf[0];
    let rest = &buf[1..];
    match tag {
        TAG_ENQUEUED => {
            let (task_id, r) = read_u64(rest)?;
            let (tlen, mut r) = read_u32(r)?;
            if r.len() < tlen as usize + 16 {
                return Err(DecodeError::Truncated);
            }
            let target = std::str::from_utf8(&r[..tlen as usize])
                .map_err(|_| DecodeError::InvalidUtf8)?
                .to_owned();
            r = &r[tlen as usize..];
            let (payload_offset, r) = read_u64(r)?;
            let (payload_len, r) = read_u64(r)?;
            if !r.is_empty() {
                return Err(DecodeError::Trailing);
            }
            Ok(DecodedRecord::Event(Event::Enqueued {
                task_id,
                target,
                payload_offset,
                payload_len,
            }))
        }
        TAG_CLAIMED => {
            let (task_id, r) = read_u64(rest)?;
            let (wlen, mut r) = read_u32(r)?;
            if r.len() < wlen as usize + 8 {
                return Err(DecodeError::Truncated);
            }
            let worker = std::str::from_utf8(&r[..wlen as usize])
                .map_err(|_| DecodeError::InvalidUtf8)?
                .to_owned();
            r = &r[wlen as usize..];
            let (deadline_tick, r) = read_u64(r)?;
            if !r.is_empty() {
                return Err(DecodeError::Trailing);
            }
            Ok(DecodedRecord::Event(Event::Claimed { task_id, worker, deadline_tick }))
        }
        TAG_HEARTBEAT => {
            let (task_id, r) = read_u64(rest)?;
            let (fence, r) = read_u64(r)?;
            let (deadline_tick, r) = read_u64(r)?;
            if !r.is_empty() {
                return Err(DecodeError::Trailing);
            }
            Ok(DecodedRecord::Event(Event::Heartbeat { task_id, fence, deadline_tick }))
        }
        TAG_DONE => {
            let (task_id, r) = read_u64(rest)?;
            let (fence, r) = read_u64(r)?;
            if !r.is_empty() {
                return Err(DecodeError::Trailing);
            }
            Ok(DecodedRecord::Event(Event::Done { task_id, fence }))
        }
        TAG_FAILED => {
            let (task_id, r) = read_u64(rest)?;
            let (fence, r) = read_u64(r)?;
            let (retry_at_tick, r) = read_u64(r)?;
            if !r.is_empty() {
                return Err(DecodeError::Trailing);
            }
            Ok(DecodedRecord::Event(Event::Failed { task_id, fence, retry_at_tick }))
        }
        TAG_RELEASED => {
            let (task_id, r) = read_u64(rest)?;
            let (fence, r) = read_u64(r)?;
            if !r.is_empty() {
                return Err(DecodeError::Trailing);
            }
            Ok(DecodedRecord::Event(Event::Released { task_id, fence }))
        }
        TAG_TICK => {
            let (now, r) = read_u64(rest)?;
            if !r.is_empty() {
                return Err(DecodeError::Trailing);
            }
            Ok(DecodedRecord::Event(Event::Tick { now }))
        }
        TAG_PAYLOAD => {
            let (task_id, r) = read_u64(rest)?;
            let (plen, r) = read_u32(r)?;
            if r.len() < plen as usize {
                return Err(DecodeError::Truncated);
            }
            let bytes = r[..plen as usize].to_vec();
            Ok(DecodedRecord::Payload { task_id, bytes })
        }
        _ => Err(DecodeError::UnknownTag(tag)),
    }
}

#[derive(Debug)]
enum DecodeError {
    Empty,
    Truncated,
    Trailing,
    InvalidUtf8,
    UnknownTag(u8),
}

fn read_u64(b: &[u8]) -> Result<(u64, &[u8]), DecodeError> {
    if b.len() < 8 {
        return Err(DecodeError::Truncated);
    }
    let n = u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
    Ok((n, &b[8..]))
}

fn read_u32(b: &[u8]) -> Result<(u32, &[u8]), DecodeError> {
    if b.len() < 4 {
        return Err(DecodeError::Truncated);
    }
    let n = u32::from_be_bytes([b[0], b[1], b[2], b[3]]);
    Ok((n, &b[4..]))
}

// Read `need` bytes from the events log starting at `start` directly via
// the file system. `sangdb_log`'s public read API returns iterator-based
// frames; we need a raw byte pull for the wire codec.
fn read_events_chunked(dir: &Path, start: Offset, out: &mut [u8]) -> io::Result<usize> {
    let data_path = dir.join("events.log");
    let mut f = fs::File::open(&data_path)?;
    f.seek(SeekFrom::Start(start))?;
    let n = f.read(out)?;
    Ok(n)
}

// ─── TaskQueue ──────────────────────────────────────────────────────────────

/// A leased task queue persisted via `sangdb-log`. Two handles on the same
/// `dir` are independent — they communicate only through the on-disk log.
///
/// `TaskQueue` is **not** `Sync`; wrap in a `Mutex` if a single handle must
/// be shared across threads.
pub struct TaskQueue {
    dir: PathBuf,
    log: Log<FileWriter>,
    state: State,
    payloads: BTreeMap<u64, Vec<u8>>,
    next_offset: Offset,
    #[allow(dead_code)]
    policy: FsyncPolicy,
}

impl TaskQueue {
    /// Open a queue on `dir`. Existing records are replayed; the in-memory
    /// fold and payload cache are rebuilt identically from the log.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_policy(dir, FsyncPolicy::EveryRecord)
    }

    /// Like [`open`] but allows the caller to pick an fsync policy.
    pub fn open_with_policy(
        dir: impl AsRef<Path>,
        policy: FsyncPolicy,
    ) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let data_path = dir.join("events.log");
        let writer = FileWriter::open_append(&data_path)?;
        let (log, _rep) = Log::open(writer, data_path, policy)?;
        // next_offset starts at 0; refresh_replay walks the entire log
        // and folds everything into the in-memory state.
        let next_offset = 0u64;

        let mut me = Self {
            dir,
            log,
            state: State::new(),
            payloads: BTreeMap::new(),
            next_offset,
            policy,
        };
        me.refresh_replay()?;
        Ok(me)
    }

    /// The directory passed to `open`.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The active fsync policy.
    pub fn policy(&self) -> FsyncPolicy {
        self.policy
    }

    /// The cached end offset — the byte offset the next append would
    /// land at.
    pub fn next_offset(&self) -> Offset {
        self.next_offset
    }

    /// Read-only view of the fold's current state. Tests use this to
    /// inspect task states without modifying the queue.
    pub fn state(&self) -> &State {
        &self.state
    }

    /// Read the payload bytes for a task.
    pub fn payload(&self, task_id: u64) -> Option<&[u8]> {
        self.payloads.get(&task_id).map(Vec::as_slice)
    }

    /// Refresh the in-memory state from the on-disk log. Walks any new
    /// records since `next_offset` and folds them in. Idempotent.
    ///
    /// **Tail-driven refresh**: callers running two handles on the same
    /// directory invoke `refresh()` before every cross-handle decision
    /// (e.g. before `claim`) so the local view includes what the other
    /// handle appended. `claim()` does this internally.
    pub fn refresh(&mut self) -> io::Result<()> {
        self.refresh_replay()
    }

    /// Internal replay walker. Loops reading frame headers + bodies
    /// directly from the events log file; folds every encoded event;
    /// caches every payload.
    fn refresh_replay(&mut self) -> io::Result<()> {
        let start = self.next_offset;
        let current_end = self.log.current_len();
        if start >= current_end {
            self.state.set_last_offset(self.next_offset);
            return Ok(());
        }
        let mut pos = start;
        loop {
            // Re-read the file length on every iteration so a parallel
            // appender's bytes are visible after sync.
            let end_now = self.log.current_len();
            if pos + 8 > end_now {
                break;
            }
            // Read the 8-byte frame header.
            let mut header = [0u8; 8];
            let n = read_events_chunked(&self.dir, pos, &mut header)?;
            if n < 8 {
                break; // torn-tail guard
            }
            let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            let need = 8u64 + len as u64;
            if pos + need > end_now {
                break;
            }
            // Read the body.
            let mut body = vec![0u8; len as usize];
            let nb = read_events_chunked(&self.dir, pos + 8, &mut body)?;
            if (nb as u64) < len as u64 {
                break;
            }
            // Body only — sangdb-log's frame header is unrelated to our
            // wire codec. The body begins with our tag byte.
            match decode_record(&body) {
                Ok(DecodedRecord::Event(ev)) => {
                    self.state.apply(&ev)
                },
                Ok(DecodedRecord::Payload { task_id, bytes }) => {
                    self.payloads.insert(task_id, bytes);
                }
                Err(_) => {
                    // Unknown tag / truncated / trailing bytes — skip.
                }
            }
            pos += need;
        }
        self.next_offset = pos;
        self.state.set_last_offset(self.next_offset);
        // CRITICAL: re-run sangdb-log's tail validation so the log's
        // internal `end` advances to the file's current length. Without
        // this, `self.log.end_offset()` stays at whatever value it had
        // when this handle was opened, even though records from another
        // handle have been appended to the file. The next `append()`
        // would return the stale offset and increment `end` from there,
        // corrupting the file.
        let _recovery = self.log.replay_into_end()?;
        Ok(())
    }

    /// Append a new task to the queue. Returns the assigned `task_id`
    /// (the log offset of the `Enqueued` record, collision-free across
    /// processes by construction).
    pub fn enqueue(&mut self, target: &str, payload: &[u8]) -> io::Result<u64> {
        // task_id == log offset of the upcoming Enqueued record. We can
        // only know that offset after computing the size of the
        // payload record (and its 8-byte sangdb-log frame header) that
        // must precede it. We write the payload record first; the
        // Enqueued record then lands at exactly the offset we said it
        // would.
        let payload_wire_size = 1u64 + 8 + 4 + payload.len() as u64;
        let payload_record_size = payload_wire_size + 8; // + sangdb-log frame header
        let payload_offset = self.next_offset;
        let task_id = payload_offset + payload_record_size;

        let payload_bytes = encode_payload(task_id, payload);
        let actual_payload_offset = self.log.append(&payload_bytes).map_err(ioerr_writer)?;
        debug_assert_eq!(actual_payload_offset, payload_offset);

        let enq_bytes = encode_event(&Event::Enqueued {
            task_id,
            target: target.to_owned(),
            payload_offset,
            payload_len: payload.len() as u64,
        });
        let actual_enq_offset = self.log.append(&enq_bytes).map_err(ioerr_writer)?;
        debug_assert_eq!(actual_enq_offset, task_id);

        // Apply to the local fold so the caller sees the task
        // immediately.
        self.state.apply(&Event::Enqueued {
            task_id,
            target: target.to_owned(),
            payload_offset,
            payload_len: payload.len() as u64,
        });
        self.payloads.insert(task_id, payload.to_vec());
        self.next_offset = self.log.end_offset();
        self.state.set_last_offset(self.next_offset);
        // Sync only on EveryRecord policy. Manual/GroupCommit batches.
        if matches!(self.policy, sangdb_log::FsyncPolicy::EveryRecord) {
            let _ = maybe_sync(&mut self.log, self.policy);
        }
        Ok(task_id)
    }

    /// Claim the oldest Pending task whose `retry_at <= now` (FIFO by
    /// `enqueued_at_offset`, then by `task_id`). Refreshes first so any
    /// other handle's appended events are folded in.
    pub fn claim(&mut self, worker: &str, now: u64) -> io::Result<Option<Claim>> {
        self.refresh()?;
        let result = self.state.claim(worker, now);
        if let Some(c) = result.as_ref() {
            let bytes = encode_event(&Event::Claimed {
                task_id: c.task_id,
                worker: worker.to_owned(),
                deadline_tick: c.deadline,
            });
            let _off = self.log.append(&bytes).map_err(ioerr_writer)?;
            self.next_offset = self.log.end_offset();
            self.state.set_last_offset(self.next_offset);
            let _ = maybe_sync(&mut self.log, self.policy);
        }
        Ok(result)
    }

    /// Worker extends its lease to a new `deadline_tick`. `fence` must
    /// match the task's current fence (the fence returned by `claim`).
    pub fn heartbeat(
        &mut self,
        task_id: u64,
        fence: Fence,
        deadline_tick: u64,
    ) -> io::Result<()> {
        self.refresh()?;
        let bytes = encode_event(&Event::Heartbeat { task_id, fence, deadline_tick });
        let _off = self.log.append(&bytes).map_err(ioerr_writer)?;
        self.next_offset = self.log.end_offset();
        self.state.set_last_offset(self.next_offset);
        let _ = maybe_sync(&mut self.log, self.policy);
        Ok(())
    }

    /// Worker successfully completed the task. The task transitions to
    /// `Done` and is no longer reclaimable.
    pub fn done(&mut self, task_id: u64, fence: Fence) -> io::Result<()> {
        self.refresh()?;
        let bytes = encode_event(&Event::Done { task_id, fence });
        let _off = self.log.append(&bytes).map_err(ioerr_writer)?;
        self.next_offset = self.log.end_offset();
        self.state.set_last_offset(self.next_offset);
        let _ = maybe_sync(&mut self.log, self.policy);
        Ok(())
    }

    /// Worker could not complete the task; it is returned to the queue
    /// and becomes eligible again at `retry_at_tick`. If this is the
    /// `max_failures`th failure, the task transitions to `Dead`.
    pub fn fail(
        &mut self,
        task_id: u64,
        fence: Fence,
        retry_at_tick: u64,
    ) -> io::Result<()> {
        self.refresh()?;
        let bytes = encode_event(&Event::Failed { task_id, fence, retry_at_tick });
        let _off = self.log.append(&bytes).map_err(ioerr_writer)?;
        self.next_offset = self.log.end_offset();
        self.state.set_last_offset(self.next_offset);
        let _ = maybe_sync(&mut self.log, self.policy);
        Ok(())
    }

    /// Worker voluntarily released the task. It is returned to the
    /// queue with no failure counted.
    pub fn release(&mut self, task_id: u64, fence: Fence) -> io::Result<()> {
        self.refresh()?;
        let bytes = encode_event(&Event::Released { task_id, fence });
        let _off = self.log.append(&bytes).map_err(ioerr_writer)?;
        self.next_offset = self.log.end_offset();
        self.state.set_last_offset(self.next_offset);
        let _ = maybe_sync(&mut self.log, self.policy);
        Ok(())
    }

    /// Append a `Tick { now }` event — fold-only.
    pub fn tick(&mut self, now: u64) -> io::Result<()> {
        let bytes = encode_event(&Event::Tick { now });
        let _off = self.log.append(&bytes).map_err(ioerr_writer)?;
        self.next_offset = self.log.end_offset();
        self.state.set_last_offset(self.next_offset);
        let _ = maybe_sync(&mut self.log, self.policy);
        Ok(())
    }

    /// Force a checkpoint sidecar write (mirror of `sangdb_log::Log::sync`).
    pub fn sync(&mut self) -> io::Result<()> {
        self.log.sync().map_err(ioerr_writer)?;
        Ok(())
    }

    /// Test-only escape hatch: claim WITHOUT first calling `refresh()`.
    /// This is the Q5 mutant — an in-process path that emulates a
    /// handle that hasn't observed recent writes from another process.
    /// Production callers must use `claim()` (which always refreshes
    /// first).
    #[doc(hidden)]
    pub fn claim_for_test_no_refresh(
        &mut self,
        worker: &str,
        now: u64,
    ) -> io::Result<Option<Claim>> {
        // Mutant: skip refresh() so the local fold is stale relative
        // to whatever the other handle has appended.
        let result = self.state.claim(worker, now);
        if let Some(c) = result.as_ref() {
            let bytes = encode_event(&Event::Claimed {
                task_id: c.task_id,
                worker: worker.to_owned(),
                deadline_tick: c.deadline,
            });
            let _off = self.log.append(&bytes).map_err(ioerr_writer)?;
            self.next_offset = self.log.end_offset();
            self.state.set_last_offset(self.next_offset);
            let _ = maybe_sync(&mut self.log, self.policy);
        }
        Ok(result)
    }

    /// Read the payload bytes for a claimed task.
    pub fn payload_bytes(&self, task_id: u64) -> Option<&[u8]> {
        self.payloads.get(&task_id).map(Vec::as_slice)
    }
}

fn ioerr_writer(e: sangdb_log::WriterError) -> io::Error {
    match e {
        sangdb_log::WriterError::Io(e) => e,
        sangdb_log::WriterError::SimulatedCrash => io::Error::other("simulated crash"),
    }
}

/// Append-only sync helper: syncs only when `EveryRecord` is in
/// effect. Manual and GroupCommit batch their own syncs (GroupCommit
/// automatically at group boundaries, Manual at the caller's explicit
/// `sync()`). This keeps the bench workloads tractable while
/// preserving production durability semantics.
fn maybe_sync(log: &mut sangdb_log::Log<sangdb_log::FileWriter>, policy: sangdb_log::FsyncPolicy) -> io::Result<()> {
    match policy {
        sangdb_log::FsyncPolicy::EveryRecord => log.sync().map_err(ioerr_writer),
        _ => Ok(()),
    }
}

// ─── compat: hcom ledger import ─────────────────────────────────────────────

/// Compatibility module — imports a legacy `conduit::hcom` ledger (a kleis
/// `kvlog` AOF with `hcom:` keys containing `S\t<key>\t<hex>` lines) into
/// the queue's event stream.
pub mod compat {
    use super::*;
    use std::io::{BufRead, BufReader};

    /// Migration report.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct ImportReport {
        pub tasks_imported: u64,
        pub tasks_skipped: u64,
        pub bytes_imported: u64,
    }

    /// Walk `kvlog_path` (a kleis `kvlog` AOF) and append every
    /// `fleet|task|...|hash` entry as an `Enqueued` event on `queue`.
    pub fn import_hcom_kvlog<P: AsRef<Path>>(
        queue: &mut TaskQueue,
        kvlog_path: P,
    ) -> io::Result<ImportReport> {
        let path = kvlog_path.as_ref();
        let f = fs::File::open(path)?;
        let mut reader = BufReader::new(f);
        let mut report = ImportReport::default();
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line)?;
            if n == 0 {
                break;
            }
            let trimmed = line.trim_end_matches(['\n', '\r']);
            if !trimmed.starts_with("S\t") {
                continue;
            }
            let parts: Vec<&str> = trimmed.splitn(3, '\t').collect();
            if parts.len() != 3 {
                continue;
            }
            let key = parts[1];
            let key_parts: Vec<&str> = key.splitn(4, '|').collect();
            if key_parts.len() < 3 || key_parts[0] != "fleet" || key_parts[1] != "task" {
                report.tasks_skipped = report.tasks_skipped.saturating_add(1);
                continue;
            }
            let hex = parts[2];
            let bytes = decode_hex_body(hex);
            if bytes.is_empty() {
                report.tasks_skipped = report.tasks_skipped.saturating_add(1);
                continue;
            }
            let target = extract_json_string_field(&bytes, "target").unwrap_or_else(|| "task".to_owned());
            queue.enqueue(&target, &bytes)?;
            report.tasks_imported = report.tasks_imported.saturating_add(1);
            report.bytes_imported = report.bytes_imported.saturating_add(bytes.len() as u64);
        }
        Ok(report)
    }

    /// Tiny hand-rolled extractor for a string-valued JSON field. Looks
    /// for `"<field>": "<value>"` in the body (where `<value>` is a
    /// double-quoted JSON string with `\"` and `\\` escapes). Sufficient
    /// for the well-formed legacy hcom bodies; falls back to `None` for
    /// anything else. Pulling in a real JSON parser just for this is
    /// not worth the dep in a one-shot migrator.
    fn extract_json_string_field(body: &[u8], field: &str) -> Option<String> {
        let needle = format!("\"{}\":\"", field);
        let mut i = 0;
        while i + needle.len() <= body.len() {
            if &body[i..i + needle.len()] == needle.as_bytes() {
                let mut j = i + needle.len();
                let mut out = Vec::new();
                while j < body.len() {
                    let b = body[j];
                    if b == b'\\' && j + 1 < body.len() {
                        let next = body[j + 1];
                        match next {
                            b'"' => out.push(b'"'),
                            b'\\' => out.push(b'\\'),
                            b'/' => out.push(b'/'),
                            b'n' => out.push(b'\n'),
                            b't' => out.push(b'\t'),
                            b'r' => out.push(b'\r'),
                            b'b' => out.push(b'\x08'),
                            b'f' => out.push(b'\x0c'),
                            _ => {
                                out.push(b'\\');
                                out.push(next);
                            }
                        }
                        j += 2;
                    } else if b == b'"' {
                        return String::from_utf8(out).ok();
                    } else {
                        out.push(b);
                        j += 1;
                    }
                }
                return None;
            }
            i += 1;
        }
        None
    }

    fn decode_hex_body(hex: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(hex.len() / 2);
        let bytes = hex.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            let hi = match hex_nibble(bytes[i]) {
                Some(n) => n,
                None => break, // bad high nibble — mirroring legacy hcom
            };
            // If the high nibble is the last byte, pad low with 0.
            let lo = if i + 1 < bytes.len() {
                match hex_nibble(bytes[i + 1]) {
                    Some(n) => n,
                    None => break, // bad low nibble
                }
            } else {
                0
            };
            out.push((hi << 4) | lo);
            i += 2;
        }
        out
    }

    fn hex_nibble(b: u8) -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn hex_decode_drops_bad_nibbles() {
            // Mirrors legacy hcom: a bad nibble stops the decode at that
            // byte (silently — no error). Malformed input maps to empty.
            assert_eq!(decode_hex_body("zzzz"), Vec::<u8>::new());
            assert_eq!(decode_hex_body("ab"), vec![0xab]);
            assert_eq!(decode_hex_body("abcdef"), vec![0xab, 0xcd, 0xef]);
            // Odd-length: trailing single char pads the high nibble.
            assert_eq!(decode_hex_body("abc"), vec![0xab, 0xc0]);
        }
    }
}

// ─── tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn fresh_dir() -> TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn open_close_reopen_returns_same_state() {
        let dir = fresh_dir();
        let mut tq = TaskQueue::open(dir.path()).unwrap();
        let id = tq.enqueue("opencode", b"hello").unwrap();
        let claim = tq.claim("worker-a", 10).unwrap().expect("a task is pending");
        assert_eq!(claim.task_id, id);
        tq.done(claim.task_id, claim.fence).unwrap();
        drop(tq);

        let tq2 = TaskQueue::open(dir.path()).unwrap();
        assert_eq!(
            tq2.state().state_of(id),
            Some(&TaskState::Done),
            "task must be Done after reopen"
        );
        assert_eq!(tq2.payload(id), Some(&b"hello"[..]));
    }

    #[test]
    fn claim_picks_oldest_pending_first() {
        let dir = fresh_dir();
        let mut tq = TaskQueue::open(dir.path()).unwrap();
        let a = tq.enqueue("k", b"first").unwrap();
        let b = tq.enqueue("k", b"second").unwrap();
        let c = tq.claim("w", 1).unwrap().unwrap();
        assert_eq!(c.task_id, a, "FIFO: oldest is claimed first");
        let c2 = tq.claim("w", 1).unwrap().unwrap();
        assert_eq!(c2.task_id, b);
    }

    #[test]
    fn second_handle_opens_sees_appended_events_via_initial_replay() {
        let dir = fresh_dir();
        {
            let mut a = TaskQueue::open(dir.path()).unwrap();
            a.enqueue("k", b"hi").unwrap();
        }
        let mut b = TaskQueue::open(dir.path()).unwrap();
        let claim = b.claim("worker", 10).unwrap().expect("B sees A's task");
        assert_eq!(b.payload(claim.task_id), Some(&b"hi"[..]), "B sees A's task");
    }

    #[test]
    fn payload_round_trips_unicode() {
        let dir = fresh_dir();
        let mut tq = TaskQueue::open(dir.path()).unwrap();
        let payload = "héllo—世界 🚀".as_bytes().to_vec();
        let id = tq.enqueue("k", &payload).unwrap();
        assert_eq!(tq.payload(id), Some(payload.as_slice()));
    }

    #[test]
    fn done_with_stale_fence_leaves_task_leased() {
        let dir = fresh_dir();
        let mut tq = TaskQueue::open(dir.path()).unwrap();
        let id = tq.enqueue("k", b"x").unwrap();
        let c1 = tq.claim("w-a", 10).unwrap().unwrap();
        let c2 = tq.claim("w-b", c1.deadline + 1).unwrap().unwrap();
        assert_ne!(c1.fence, c2.fence);
        tq.done(id, c1.fence).unwrap();
        assert!(matches!(
            tq.state().state_of(id),
            Some(TaskState::Leased { .. }),
        ));
    }
}
