//! A durable, append-only log of opaque records on `iotadb-log` (CRC-framed,
//! torn-tail recovery, fsync policy), shared by every handle that opens the
//! same file.
//!
//! What the hcom bus ([`crate::hcom`]), the Operately outbox
//! ([`crate::task_bus_outbox`]) and the queue gate's decision log
//! ([`crate::gated_queue`]) persist through. Callers own the
//! record encoding; this owns ordering and cross-handle visibility: [`RecordLog::read_new`]
//! returns, in log order, every record appended since the previous call —
//! by this handle or by any other handle (another process) on the same
//! file — so a caller that folds what `read_new` returns never skips a
//! record and never sees one twice.

use std::io;
use std::path::Path;

use iotadb_log::{FileWriter, FsyncPolicy, Log, Offset};

pub(crate) struct RecordLog {
    log: Log<FileWriter>,
    /// Every record before this offset has been returned by `read_new`.
    read_to: Offset,
}

impl RecordLog {
    /// Open (or create) the log at `path`. Nothing is returned yet: the
    /// first [`RecordLog::read_new`] returns every record already there.
    pub(crate) fn open(path: &Path, policy: FsyncPolicy) -> io::Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let writer = FileWriter::open_append(path)?;
        let (log, _report) = Log::open(writer, path.to_path_buf(), policy)?;
        Ok(Self { log, read_to: 0 })
    }

    /// Records appended since the last call, oldest first.
    pub(crate) fn read_new(&mut self) -> io::Result<Vec<Vec<u8>>> {
        if self.log.current_len() > self.log.end_offset() {
            // Another handle appended: advance this handle's end (validating
            // only the new bytes) so our next append lands after theirs.
            self.log.replay_into_end_from(self.log.end_offset())?;
        }
        let mut out = Vec::new();
        for rec in self.log.read_from(self.read_to) {
            match rec {
                Ok(rec) => out.push(rec.payload),
                Err(_) => break,
            }
        }
        self.read_to = self.log.end_offset();
        Ok(out)
    }

    /// Append one record. It is returned by the next [`RecordLog::read_new`],
    /// after any record another handle appended before it.
    pub(crate) fn append(&mut self, payload: &[u8]) -> io::Result<()> {
        if self.log.current_len() > self.log.end_offset() {
            self.log.replay_into_end_from(self.log.end_offset())?;
        }
        self.log.append(payload).map_err(writer_err)?;
        Ok(())
    }

    /// fsync (and write the checkpoint sidecar).
    pub(crate) fn sync(&mut self) -> io::Result<()> {
        self.log.sync().map_err(writer_err)
    }
}

pub(crate) fn writer_err(e: iotadb_log::WriterError) -> io::Error {
    match e {
        iotadb_log::WriterError::Io(e) => e,
        iotadb_log::WriterError::SimulatedCrash => io::Error::other("simulated crash"),
    }
}

// Length-prefixed field codec shared by the record encodings (no delimiter
// to escape, so no field value can be misparsed as another field).

pub(crate) fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

pub(crate) fn take_str(buf: &mut &[u8]) -> Option<String> {
    let len = u32::from_be_bytes(buf.get(..4)?.try_into().ok()?) as usize;
    let s = std::str::from_utf8(buf.get(4..4 + len)?).ok()?.to_owned();
    *buf = &buf[4 + len..];
    Some(s)
}

pub(crate) fn take_u64(buf: &mut &[u8]) -> Option<u64> {
    let n = u64::from_be_bytes(buf.get(..8)?.try_into().ok()?);
    *buf = &buf[8..];
    Some(n)
}

pub(crate) fn take_u8(buf: &mut &[u8]) -> Option<u8> {
    let (&b, rest) = buf.split_first()?;
    *buf = rest;
    Some(b)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn path(tag: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("record-log-test-roots")
            .join(format!("{tag}-{}-{nanos}", std::process::id()))
            .join("r.log")
    }

    #[test]
    fn two_handles_see_every_record_once_in_log_order() {
        let p = path("two");
        let mut a = RecordLog::open(&p, FsyncPolicy::EveryRecord).unwrap();
        let mut b = RecordLog::open(&p, FsyncPolicy::EveryRecord).unwrap();
        a.append(b"a1").unwrap();
        b.append(b"b1").unwrap(); // b has not read a1: must still land after it
        a.append(b"a2").unwrap();
        let want: Vec<Vec<u8>> = vec![b"a1".to_vec(), b"b1".to_vec(), b"a2".to_vec()];
        assert_eq!(a.read_new().unwrap(), want);
        assert_eq!(b.read_new().unwrap(), want);
        assert!(
            a.read_new().unwrap().is_empty(),
            "nothing is returned twice"
        );
        let mut c = RecordLog::open(&p, FsyncPolicy::EveryRecord).unwrap();
        assert_eq!(
            c.read_new().unwrap(),
            want,
            "a reopen replays the same order"
        );
    }
}
