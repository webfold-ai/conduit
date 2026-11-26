//! hcom — the coordination bus and its task queue, now stored on `taskq`.
//!
//! Two things live under one lake directory (`$HCOM_LEDGER`, default
//! `~/.syndesi/hcom.lake`), in `<lake>/taskq-v1/`:
//!
//! - `queue/` — a [`taskq::TaskQueue`]: the source of truth for tasks. Task
//!   ids are log offsets (collision-free), claims are leased and fenced, and
//!   a restart replays to exactly the live state.
//! - `bus.log` — a `iotadb-log` of every bus event `(session_id, kind,
//!   agent_id, body)`, in append order. [`replay_hcom`] and the broadcast
//!   wire line read from here. Task operations also write their legacy
//!   `task` / `task-done` / `task-result` events here so existing bus
//!   readers (syndesi's `todos.rs`, `live_fleet.rs`) keep working; those
//!   events are notifications, the queue is the state.
//!
//! ## Two APIs
//!
//! - The lease API — [`hcom_lease_claim`], [`hcom_lease_heartbeat`],
//!   [`hcom_lease_release`], [`hcom_lease_done`], [`hcom_lease_fail`] —
//!   returns `io::Result` and a fenced [`HcomLease`]: a holder whose lease
//!   expired or was taken over cannot complete the task.
//! - The legacy task functions — [`hcom_task_add`], [`hcom_tasks_pending`],
//!   [`hcom_task_done`], [`hcom_task_result`], [`replay_hcom`],
//!   [`replay_hcom_kind`] — keep their signatures and are `#[deprecated]`
//!   thin shims over the same queue and bus.
//!
//! ## Migration from the pre-taskq ledger
//!
//! The first open of a lake that has a legacy `hcom.kvlog` and no
//! `taskq-v1/` imports it once ([`import_legacy_ledger`]): every live bus
//! event is copied to `bus.log` (in file order), and every task the old code
//! reported as pending is enqueued with its legacy id, so `hcom_task_done`
//! with an old id still works. The import is built in a staging directory
//! and renamed into place, so a crash mid-import leaves no half-imported
//! store, and two processes racing the first open import once. Writers still
//! running the old code after the cut-over append to `hcom.kvlog`, which is
//! no longer read: cut every writer over together.
//!
//! ## What was removed, and why
//!
//! The old implementation kept one `kleis::Kvlog` per directory in a
//! process-global `OnceLock` loaded once, so a second process's writes were
//! never seen; deduplicated events by a `DefaultHasher` key (not stable
//! across Rust releases); minted `t{secs}-{micros}` ids that collide; had no
//! claim or lease; replayed the whole ledger on every `hcom_tasks_pending`;
//! and decoded hex with a decoder that silently dropped bad nibbles. All of
//! that is gone. The handle registry below is per-directory too, but every
//! call first folds in whatever any other handle appended since the last
//! call (`refresh`), so the view is never stale.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use iotadb_log::FsyncPolicy;
use taskbus_outbox::token::fnv1a_64;
use taskq::{TaskQueue, TaskState};

use crate::record_log::{put_str, take_str, take_u64, RecordLog};

/// The hcom lake directory — `$HCOM_LEDGER` or `~/.syndesi/hcom.lake`.
pub fn hcom_lake_dir() -> PathBuf {
    if let Ok(p) = std::env::var("HCOM_LEDGER") {
        return PathBuf::from(p);
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    Path::new(&home).join(".syndesi").join("hcom.lake")
}

/// The store directory inside a lake.
const STORE_DIR: &str = "taskq-v1";
/// The pre-taskq ledger file inside a lake (kleis kvlog collection `hcom`).
const LEGACY_KVLOG: &str = "hcom.kvlog";

/// Lease length, in seconds (taskq ticks are unix seconds here).
pub const HCOM_LEASE_SECS: u64 = taskq::DEFAULT_LEASE_TICKS;

/// The global hcom broadcast channel — set by `set_hcom_broadcast` for a
/// caller's own SSE/websocket server. Every bus append pushes to this
/// channel at write time, so subscribers get events with zero polling.
static HCOM_BROADCAST: OnceLock<tokio::sync::broadcast::Sender<String>> = OnceLock::new();

/// Register a broadcast sender that receives every hcom event at write time.
/// Set once by the caller's own web/SSE server. No polling, no timer — the
/// write IS the notification.
///
/// Wire line (unchanged shape): `S\t{session_id}|{kind}|{agent_id}|{h}\t{hex(body)}\n`
/// where `h` is the 16-hex-digit FNV-1a 64 of the body (stable across
/// builds; the old `DefaultHasher` value was not).
pub fn set_hcom_broadcast(tx: tokio::sync::broadcast::Sender<String>) {
    let _ = HCOM_BROADCAST.set(tx);
}

/// One bus event.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HcomEvent {
    pub session_id: String,
    pub kind: String,
    pub agent_id: String,
    pub body: String,
}

/// One queued cross-harness instruction.
#[derive(Clone, Debug, PartialEq)]
pub struct HcomTask {
    /// `tq-<16 hex digits>` (the taskq id) for tasks added here; the
    /// original id for tasks imported from a legacy ledger or ingested from
    /// a raw `task` event.
    pub id: String,
    /// Unix seconds at enqueue.
    pub ts: u64,
    /// Caller-defined target convention (e.g. `<kind>` or `<kind>:<session-id>`).
    pub target: String,
    pub msg: String,
}

/// A held lease on one task. Pass it back to the other `hcom_lease_*` calls;
/// they act only while `fence` is still the task's current fence.
#[derive(Clone, Debug, PartialEq)]
pub struct HcomLease {
    pub task: HcomTask,
    /// The taskq id (the log offset of the task's `Enqueued` record).
    pub task_id: u64,
    pub worker: String,
    pub fence: u64,
    /// Unix seconds; after this the task can be claimed by someone else.
    pub deadline: u64,
}

/// What a legacy import did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ImportReport {
    /// Bus events copied (live kvlog keys, in file order).
    pub events: u64,
    /// Tasks the old code reported pending, now enqueued.
    pub tasks_pending: u64,
    /// Tasks already done in the old ledger (kept as bus history only).
    pub tasks_done: u64,
    /// Live keys that could not be decoded (bad prefix or bad hex / UTF-8).
    pub corrupt: u64,
}

// ─── the lake: queue + bus ──────────────────────────────────────────────────

struct Lake {
    queue: TaskQueue,
    bus: Bus,
}

impl Lake {
    /// Open the store for a lake directory, importing a legacy ledger first
    /// if this is the first open. Returns the import report when an import
    /// ran in this call.
    fn open(lake_dir: &Path) -> io::Result<(Self, Option<ImportReport>)> {
        let store = lake_dir.join(STORE_DIR);
        let legacy = lake_dir.join(LEGACY_KVLOG);
        let mut report = None;
        if !store.exists() && legacy.exists() {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let staging = lake_dir.join(format!(
                "{STORE_DIR}.importing-{}-{nanos}",
                std::process::id()
            ));
            {
                let mut lake = Self::open_store(&staging, FsyncPolicy::Manual)?;
                let r = import_into(&mut lake, &legacy)?;
                lake.queue.sync()?;
                lake.bus.log.sync()?;
                report = Some(r);
            }
            if let Err(e) = std::fs::rename(&staging, &store) {
                if !store.exists() {
                    return Err(e);
                }
                // Another process finished the import first; use its store.
                let _ = std::fs::remove_dir_all(&staging);
                report = None;
            }
        }
        Ok((Self::open_store(&store, FsyncPolicy::EveryRecord)?, report))
    }

    fn open_store(store: &Path, policy: FsyncPolicy) -> io::Result<Self> {
        std::fs::create_dir_all(store)?;
        Ok(Self {
            queue: TaskQueue::open_with_policy(store.join("queue"), policy)?,
            bus: Bus::open(&store.join("bus.log"), policy)?,
        })
    }

    fn refresh(&mut self) -> io::Result<()> {
        self.queue.refresh()?;
        self.bus.refresh()
    }

    fn task(&self, task_id: u64) -> Option<HcomTask> {
        let p = decode_task_payload(self.queue.payload(task_id)?)?;
        let id = if p.legacy_id.is_empty() {
            tq_id(task_id)
        } else {
            p.legacy_id
        };
        Some(HcomTask {
            id,
            ts: p.ts,
            target: p.target,
            msg: p.msg,
        })
    }

    fn enqueue(
        &mut self,
        agent: &str,
        target: &str,
        msg: &str,
        legacy_id: &str,
        ts: u64,
    ) -> io::Result<u64> {
        let payload = encode_task_payload(&TaskPayload {
            ts,
            agent: agent.to_owned(),
            legacy_id: legacy_id.to_owned(),
            target: target.to_owned(),
            msg: msg.to_owned(),
        });
        self.queue.enqueue(target, &payload)
    }

    /// Resolve an `HcomTask::id` to the taskq id.
    fn find(&self, id: &str) -> Option<u64> {
        if let Some(n) = id
            .strip_prefix("tq-")
            .and_then(|h| u64::from_str_radix(h, 16).ok())
        {
            if self.queue.state().state_of(n).is_some() && self.task(n).is_some_and(|t| t.id == id)
            {
                return Some(n);
            }
        }
        self.queue
            .state()
            .tasks_ref()
            .keys()
            .copied()
            .find(|n| self.task(*n).is_some_and(|t| t.id == id))
    }

    /// Tasks not yet finished (Pending or Leased), oldest first by `(ts, id)`.
    fn unfinished(&self) -> Vec<HcomTask> {
        let mut out: Vec<HcomTask> = self
            .queue
            .state()
            .tasks_ref()
            .iter()
            .filter(|(_, e)| {
                matches!(
                    e.state,
                    TaskState::Pending { .. } | TaskState::Leased { .. }
                )
            })
            .filter_map(|(n, _)| self.task(*n))
            .collect();
        out.sort_by(|a, b| a.ts.cmp(&b.ts).then_with(|| a.id.cmp(&b.id)));
        out
    }

    /// Mark a task done by id without holding a lease (the legacy
    /// `hcom_task_done` contract): claim it, then complete it. A task under
    /// someone else's unexpired lease, or waiting out a retry back-off, is
    /// left alone. Returns whether the task is Done afterwards.
    fn done_by_id(&mut self, agent: &str, id: &str, now: u64) -> io::Result<bool> {
        let Some(n) = self.find(id) else {
            return Ok(false);
        };
        if matches!(self.queue.state().state_of(n), Some(TaskState::Done)) {
            return Ok(true);
        }
        match self.queue.claim_task(n, agent, now)? {
            Some(c) => {
                self.queue.done(n, c.fence)?;
                Ok(true)
            }
            None => {
                eprintln!(
                    "[hcom] task-done for `{id}` not applied: the task is {:?} (leased elsewhere, retrying later, or dead)",
                    self.queue.state().state_of(n)
                );
                Ok(false)
            }
        }
    }

    /// Ingest one legacy-shaped bus event: append it to the bus, and if it
    /// is a fleet `task` / `task-done`, apply it to the queue (the old bus
    /// WAS the queue, so raw `append_hcom_event("fleet", _, "task", body)`
    /// calls must still enqueue).
    fn ingest(&mut self, ev: &HcomEvent, now: u64) -> io::Result<()> {
        self.bus.append(ev)?;
        if ev.session_id != "fleet" {
            return Ok(());
        }
        match ev.kind.as_str() {
            "task" => {
                let t = parse_legacy_task(&ev.body);
                if self.find(&t.id).is_none() {
                    self.enqueue(&ev.agent_id, &t.target, &t.msg, &t.id, t.ts)?;
                }
            }
            "task-done" => {
                self.done_by_id(&ev.agent_id, &ev.body, now)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn lease_of(&self, task_id: u64) -> Option<HcomLease> {
        let e = self.queue.state().entry_of(task_id)?;
        match &e.state {
            TaskState::Leased { worker, deadline } => Some(HcomLease {
                task: self.task(task_id)?,
                task_id,
                worker: worker.clone(),
                fence: e.fence,
                deadline: *deadline,
            }),
            _ => None,
        }
    }

    /// `true` if `lease` is still the task's current lease.
    fn holds(&self, lease: &HcomLease) -> bool {
        self.queue.state().entry_of(lease.task_id).is_some_and(|e| {
            e.fence == lease.fence
                && matches!(&e.state, TaskState::Leased { worker, .. } if *worker == lease.worker)
        })
    }
}

fn tq_id(task_id: u64) -> String {
    format!("tq-{task_id:016x}")
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Per-directory handles. Each entry is refreshed from the log before every
/// use (see [`with_lake`]), so it is a cache of file handles and of the
/// folded state up to the last refresh, never a stale view.
static LAKES: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<Lake>>>>> = OnceLock::new();

fn lake_for(dir: PathBuf) -> io::Result<Arc<Mutex<Lake>>> {
    let lakes = LAKES.get_or_init(|| Mutex::new(HashMap::new()));
    let mut lakes = lakes.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(lake) = lakes.get(&dir) {
        return Ok(lake.clone());
    }
    let (lake, report) = Lake::open(&dir)?;
    if let Some(r) = report {
        eprintln!(
            "[hcom] imported legacy ledger {}: {r:?}",
            dir.join(LEGACY_KVLOG).display()
        );
    }
    let lake = Arc::new(Mutex::new(lake));
    lakes.insert(dir, lake.clone());
    Ok(lake)
}

/// Run `f` on the current lake (`hcom_lake_dir()`), refreshed first.
fn with_lake<R>(f: impl FnOnce(&mut Lake) -> io::Result<R>) -> io::Result<R> {
    let lake = lake_for(hcom_lake_dir())?;
    let mut lake = lake.lock().unwrap_or_else(|e| e.into_inner());
    lake.refresh()?;
    f(&mut lake)
}

// ─── the bus log ────────────────────────────────────────────────────────────

struct Bus {
    log: RecordLog,
    /// Distinct events in first-append order. An exact repeat of an earlier
    /// event is kept in the log but not listed again (the old ledger's
    /// observable behaviour, minus its hash-collision risk).
    events: Vec<HcomEvent>,
    /// FNV-1a 64 of an encoded event -> indices into `events` with that hash.
    seen: HashMap<u64, Vec<usize>>,
}

impl Bus {
    fn open(path: &Path, policy: FsyncPolicy) -> io::Result<Self> {
        let mut bus = Self {
            log: RecordLog::open(path, policy)?,
            events: Vec::new(),
            seen: HashMap::new(),
        };
        bus.refresh()?;
        Ok(bus)
    }

    /// Fold in records any handle appended since the last refresh.
    fn refresh(&mut self) -> io::Result<()> {
        for payload in self.log.read_new()? {
            if let Some(ev) = decode_event(&payload) {
                let h = fnv1a_64(&payload);
                let slot = self.seen.entry(h).or_default();
                if !slot.iter().any(|i| self.events.get(*i) == Some(&ev)) {
                    slot.push(self.events.len());
                    self.events.push(ev);
                }
            }
        }
        Ok(())
    }

    /// Append without broadcasting (the legacy import).
    fn append_quiet(&mut self, ev: &HcomEvent) -> io::Result<()> {
        self.log.append(&encode_event(ev))?;
        self.refresh()
    }

    fn append(&mut self, ev: &HcomEvent) -> io::Result<()> {
        self.append_quiet(ev)?;
        if let Some(tx) = HCOM_BROADCAST.get() {
            let line = format!(
                "S\t{}|{}|{}|{:016x}\t{}\n",
                ev.session_id,
                ev.kind,
                ev.agent_id,
                fnv1a_64(ev.body.as_bytes()),
                hex_encode(ev.body.as_bytes())
            );
            let _ = tx.send(line);
        }
        Ok(())
    }
}

// ─── record codecs ──────────────────────────────────────────────────────────

const EVENT_V1: u8 = 1;
const TASK_V1: u8 = 1;

fn encode_event(ev: &HcomEvent) -> Vec<u8> {
    let mut buf = vec![EVENT_V1];
    for s in [&ev.session_id, &ev.kind, &ev.agent_id, &ev.body] {
        put_str(&mut buf, s);
    }
    buf
}

fn decode_event(buf: &[u8]) -> Option<HcomEvent> {
    let (&v, mut rest) = buf.split_first()?;
    if v != EVENT_V1 {
        return None;
    }
    let ev = HcomEvent {
        session_id: take_str(&mut rest)?,
        kind: take_str(&mut rest)?,
        agent_id: take_str(&mut rest)?,
        body: take_str(&mut rest)?,
    };
    rest.is_empty().then_some(ev)
}

struct TaskPayload {
    ts: u64,
    agent: String,
    /// Empty for tasks added through this module (their id is `tq-…`).
    legacy_id: String,
    target: String,
    msg: String,
}

fn encode_task_payload(p: &TaskPayload) -> Vec<u8> {
    let mut buf = vec![TASK_V1];
    buf.extend_from_slice(&p.ts.to_be_bytes());
    for s in [&p.agent, &p.legacy_id, &p.target, &p.msg] {
        put_str(&mut buf, s);
    }
    buf
}

fn decode_task_payload(buf: &[u8]) -> Option<TaskPayload> {
    let (&v, mut rest) = buf.split_first()?;
    if v != TASK_V1 {
        return None;
    }
    let p = TaskPayload {
        ts: take_u64(&mut rest)?,
        agent: take_str(&mut rest)?,
        legacy_id: take_str(&mut rest)?,
        target: take_str(&mut rest)?,
        msg: take_str(&mut rest)?,
    };
    rest.is_empty().then_some(p)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Strict hex decode: `None` on odd length or any non-hex digit (the old
/// decoder silently dropped them).
fn hex_decode_strict(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    s.as_bytes()
        .chunks(2)
        .map(|p| {
            let hi = (p[0] as char).to_digit(16)?;
            let lo = (p[1] as char).to_digit(16)?;
            Some((hi * 16 + lo) as u8)
        })
        .collect()
}

// ─── the legacy task body (JSON), without a JSON dependency ─────────────────

/// The legacy task body's fields, as the old code read them: `id`, `target`
/// and `msg` only when they are JSON strings, `ts` only when it is a JSON
/// non-negative integer (else 0). A body that is not a JSON object, or has
/// no string `id`, surfaces under a stable stub id instead of vanishing.
struct LegacyTask {
    id: String,
    ts: u64,
    target: String,
    msg: String,
}

fn parse_legacy_task(body: &str) -> LegacyTask {
    let fields = json::flat_object(body);
    let get = |k: &str| {
        fields
            .as_ref()
            .and_then(|f| f.iter().find(|(n, _)| n == k))
            .map(|(_, v)| v)
    };
    let string = |k: &str| match get(k) {
        Some(json::Value::Str(s)) => Some(s.clone()),
        _ => None,
    };
    let id = string("id").unwrap_or_else(|| {
        let stub = format!("unparseable-{:016x}", fnv1a_64(body.as_bytes()));
        let shown: String = body.chars().take(200).collect();
        eprintln!("[hcom] surfacing unparseable task body as `{stub}`: {shown}");
        stub
    });
    LegacyTask {
        id,
        ts: match get("ts") {
            Some(json::Value::Num(n)) => n.parse().unwrap_or(0),
            _ => 0,
        },
        target: string("target").unwrap_or_default(),
        msg: string("msg").unwrap_or_default(),
    }
}

/// The legacy task body: `{"id":…,"ts":…,"target":…,"msg":…}` (the old
/// code's key order, which bus readers may depend on).
fn legacy_task_body(id: &str, ts: u64, target: &str, msg: &str) -> String {
    format!(
        "{{\"id\":{},\"ts\":{ts},\"target\":{},\"msg\":{}}}",
        json::quote(id),
        json::quote(target),
        json::quote(msg)
    )
}

fn legacy_result_body(id: &str, output: &str) -> String {
    format!(
        "{{\"id\":{},\"output\":{}}}",
        json::quote(id),
        json::quote(output)
    )
}

/// Just enough JSON for the legacy task body: read the top-level members of
/// an object (string and number values kept, nested values validated and
/// skipped) and quote a string.
mod json {
    use std::fmt::Write as _;

    pub enum Value {
        Str(String),
        /// The number's literal text.
        Num(String),
        Other,
    }

    pub fn quote(s: &str) -> String {
        let mut out = String::with_capacity(s.len() + 2);
        out.push('"');
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{08}' => out.push_str("\\b"),
                '\u{0c}' => out.push_str("\\f"),
                c if (c as u32) < 0x20 => {
                    let _ = write!(out, "\\u{:04x}", c as u32);
                }
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }

    /// Top-level members of a JSON object, or `None` if `s` is not exactly
    /// one well-formed JSON object.
    pub fn flat_object(s: &str) -> Option<Vec<(String, Value)>> {
        let mut p = Parser {
            b: s.as_bytes(),
            i: 0,
        };
        p.ws();
        p.eat(b'{')?;
        let mut out = Vec::new();
        p.ws();
        if p.peek() == Some(b'}') {
            p.i += 1;
        } else {
            loop {
                p.ws();
                let k = p.string()?;
                p.ws();
                p.eat(b':')?;
                p.ws();
                let v = match p.peek()? {
                    b'"' => Value::Str(p.string()?),
                    b'-' | b'0'..=b'9' => Value::Num(p.number()?),
                    _ => {
                        p.skip_value(0)?;
                        Value::Other
                    }
                };
                out.push((k, v));
                p.ws();
                match p.peek()? {
                    b',' => p.i += 1,
                    b'}' => {
                        p.i += 1;
                        break;
                    }
                    _ => return None,
                }
            }
        }
        p.ws();
        (p.i == p.b.len()).then_some(out)
    }

    struct Parser<'a> {
        b: &'a [u8],
        i: usize,
    }

    impl Parser<'_> {
        fn peek(&self) -> Option<u8> {
            self.b.get(self.i).copied()
        }
        fn eat(&mut self, c: u8) -> Option<()> {
            (self.peek()? == c).then(|| self.i += 1)
        }
        fn ws(&mut self) {
            while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
                self.i += 1;
            }
        }
        fn hex4(&mut self) -> Option<u32> {
            let h = std::str::from_utf8(self.b.get(self.i..self.i + 4)?).ok()?;
            self.i += 4;
            u32::from_str_radix(h, 16).ok()
        }
        fn string(&mut self) -> Option<String> {
            self.eat(b'"')?;
            let mut out: Vec<u8> = Vec::new();
            loop {
                let c = self.peek()?;
                self.i += 1;
                match c {
                    b'"' => return String::from_utf8(out).ok(),
                    b'\\' => {
                        let e = self.peek()?;
                        self.i += 1;
                        let ch = match e {
                            b'"' => '"',
                            b'\\' => '\\',
                            b'/' => '/',
                            b'b' => '\u{08}',
                            b'f' => '\u{0c}',
                            b'n' => '\n',
                            b'r' => '\r',
                            b't' => '\t',
                            b'u' => {
                                let hi = self.hex4()?;
                                let cp = if (0xd800..0xdc00).contains(&hi) {
                                    self.eat(b'\\')?;
                                    self.eat(b'u')?;
                                    let lo = self.hex4()?;
                                    if !(0xdc00..0xe000).contains(&lo) {
                                        return None;
                                    }
                                    0x10000 + ((hi - 0xd800) << 10) + (lo - 0xdc00)
                                } else {
                                    hi
                                };
                                char::from_u32(cp)?
                            }
                            _ => return None,
                        };
                        let mut tmp = [0u8; 4];
                        out.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
                    }
                    c if c < 0x20 => return None,
                    c => out.push(c),
                }
            }
        }
        fn number(&mut self) -> Option<String> {
            let start = self.i;
            while matches!(
                self.peek(),
                Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
            ) {
                self.i += 1;
            }
            let lit = std::str::from_utf8(&self.b[start..self.i]).ok()?;
            // Well-formedness only; the caller decides what it accepts.
            lit.parse::<f64>().ok()?;
            Some(lit.to_owned())
        }
        fn skip_value(&mut self, depth: u32) -> Option<()> {
            if depth > 64 {
                return None;
            }
            self.ws();
            match self.peek()? {
                b'"' => self.string().map(|_| ()),
                b'-' | b'0'..=b'9' => self.number().map(|_| ()),
                b't' => self.lit(b"true"),
                b'f' => self.lit(b"false"),
                b'n' => self.lit(b"null"),
                open @ (b'{' | b'[') => {
                    let close = if open == b'{' { b'}' } else { b']' };
                    self.i += 1;
                    self.ws();
                    if self.peek()? == close {
                        self.i += 1;
                        return Some(());
                    }
                    loop {
                        self.ws();
                        if open == b'{' {
                            self.string()?;
                            self.ws();
                            self.eat(b':')?;
                        }
                        self.skip_value(depth + 1)?;
                        self.ws();
                        match self.peek()? {
                            b',' => self.i += 1,
                            c if c == close => {
                                self.i += 1;
                                return Some(());
                            }
                            _ => return None,
                        }
                    }
                }
                _ => None,
            }
        }
        fn lit(&mut self, word: &[u8]) -> Option<()> {
            (self.b.get(self.i..self.i + word.len())? == word).then(|| self.i += word.len())
        }
    }
}

// ─── the one-time legacy import ─────────────────────────────────────────────

/// Import a pre-taskq ledger (`<lake>/hcom.kvlog`) into the store at
/// `store_dir` — normally done automatically by the first open of a lake;
/// exposed for an operator who wants to migrate into a fresh directory.
///
/// The live key set and values come from the real `kleis` kvlog reader
/// (last-write-wins, deletes applied, torn tail dropped — exactly what the
/// old code saw); event order is each live key's first appearance in the
/// file. Pending tasks are enqueued in the old `hcom_tasks_pending` order.
pub fn import_legacy_ledger(legacy_kvlog: &Path, store_dir: &Path) -> io::Result<ImportReport> {
    let mut lake = Lake::open_store(store_dir, FsyncPolicy::Manual)?;
    let report = import_into(&mut lake, legacy_kvlog)?;
    lake.queue.sync()?;
    lake.bus.log.sync()?;
    Ok(report)
}

fn import_into(lake: &mut Lake, legacy_kvlog: &Path) -> io::Result<ImportReport> {
    let dir = legacy_kvlog.parent().unwrap_or(Path::new("."));
    let coll = legacy_kvlog
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| io::Error::other("legacy kvlog path has no file stem"))?;
    // kleis' reader opens for append (create) as well; it adds no records.
    let kv = kleis::kvlog::Kvlog::open(dir, coll)?;
    let text = std::fs::read_to_string(legacy_kvlog)?;
    let mut order: Vec<&str> = Vec::new();
    let mut listed = std::collections::HashSet::new();
    for line in text.split('\n') {
        if let Some(rest) = line.strip_prefix("S\t") {
            if let Some(key) = rest.split('\t').next() {
                if kv.get(key).is_some() && listed.insert(key) {
                    order.push(key);
                }
            }
        }
    }

    let mut report = ImportReport::default();
    let mut tasks: Vec<(LegacyTask, String)> = Vec::new(); // (task, enqueuing agent)
    let mut done: std::collections::HashSet<String> = std::collections::HashSet::new();
    for key in order {
        let decoded = key.strip_prefix("hcom:").and_then(|k| {
            // The old key format, parsed exactly as the old replay parsed it.
            let parts: Vec<&str> = k.splitn(4, '|').collect();
            let body = String::from_utf8(hex_decode_strict(kv.get(key)?)?).ok()?;
            (parts.len() >= 3).then(|| HcomEvent {
                session_id: parts[0].to_owned(),
                kind: parts[1].to_owned(),
                agent_id: parts[2].to_owned(),
                body,
            })
        });
        let Some(ev) = decoded else {
            report.corrupt += 1;
            continue;
        };
        lake.bus.append_quiet(&ev)?;
        report.events += 1;
        if ev.session_id == "fleet" {
            match ev.kind.as_str() {
                "task" => tasks.push((parse_legacy_task(&ev.body), ev.agent_id.clone())),
                "task-done" => {
                    done.insert(ev.body.clone());
                }
                _ => {}
            }
        }
    }
    tasks.sort_by(|(a, _), (b, _)| a.ts.cmp(&b.ts).then_with(|| a.id.cmp(&b.id)));
    let mut enqueued = std::collections::HashSet::new();
    for (t, agent) in tasks {
        if done.contains(&t.id) {
            report.tasks_done += 1;
        } else if enqueued.insert(t.id.clone()) {
            lake.enqueue(&agent, &t.target, &t.msg, &t.id, t.ts)?;
            report.tasks_pending += 1;
        }
    }
    Ok(report)
}

// ─── the bus API ────────────────────────────────────────────────────────────

/// Append an event to the hcom bus and push its wire line to the broadcast
/// channel, if one is registered.
///
/// A `fleet` / `task` event also enqueues the task (with the body's `id`, or
/// a stable `unparseable-…` stub id), and a `fleet` / `task-done` event
/// marks the task with that id done — the old bus was the queue, and raw
/// task events written this way must keep working.
pub fn append_hcom_event(session_id: &str, agent_id: &str, kind: &str, body: &str) {
    if let Err(e) = try_append_hcom_event(session_id, agent_id, kind, body) {
        eprintln!("[hcom] append_hcom_event({session_id}, {kind}) failed: {e}");
    }
}

/// [`append_hcom_event`] that reports a failure instead of printing it, for a caller that must tell its own caller
/// (an HTTP route answers 500, never 200, when the event was not written).
///
/// # Errors
/// Opening the lake or appending to the bus log failed.
pub fn try_append_hcom_event(
    session_id: &str,
    agent_id: &str,
    kind: &str,
    body: &str,
) -> io::Result<()> {
    let ev = HcomEvent {
        session_id: session_id.to_owned(),
        kind: kind.to_owned(),
        agent_id: agent_id.to_owned(),
        body: body.to_owned(),
    };
    with_lake(|lake| lake.ingest(&ev, now_secs()))
}

/// Bus events from position `from` on (positions count distinct events in
/// append order), and the position to pass next time. The incremental
/// replacement for [`replay_hcom`].
///
/// # Errors
/// Opening or reading the lake failed.
pub fn hcom_events_since(from: usize) -> io::Result<(Vec<HcomEvent>, usize)> {
    with_lake(|lake| {
        let evs = lake
            .bus
            .events
            .get(from..)
            .map(<[HcomEvent]>::to_vec)
            .unwrap_or_default();
        Ok((evs, lake.bus.events.len()))
    })
}

/// Every bus event as `(session_id, kind, agent_id, body)`, in append order.
#[deprecated(note = "use hcom_events_since (incremental) — this returns the whole bus")]
pub fn replay_hcom() -> Vec<(String, String, String, String)> {
    match hcom_events_since(0) {
        Ok((evs, _)) => evs
            .into_iter()
            .map(|e| (e.session_id, e.kind, e.agent_id, e.body))
            .collect(),
        Err(e) => {
            eprintln!("[hcom] replay_hcom failed: {e}");
            Vec::new()
        }
    }
}

/// Bodies of the bus events for one `session_id` and `kind`.
#[deprecated(note = "use hcom_events_since and filter")]
pub fn replay_hcom_kind(session_id: &str, kind: &str) -> Vec<String> {
    match hcom_events_since(0) {
        Ok((evs, _)) => evs
            .into_iter()
            .filter(|e| e.session_id == session_id && e.kind == kind)
            .map(|e| e.body)
            .collect(),
        Err(e) => {
            eprintln!("[hcom] replay_hcom_kind failed: {e}");
            Vec::new()
        }
    }
}

// ─── the lease API ──────────────────────────────────────────────────────────

/// Claim the oldest claimable task (FIFO by enqueue order; a task whose
/// lease expired is claimable again) for `worker`, leased for
/// [`HCOM_LEASE_SECS`].
///
/// # Errors
/// Opening, reading or appending to the lake failed.
pub fn hcom_lease_claim(worker: &str) -> io::Result<Option<HcomLease>> {
    with_lake(|lake| {
        Ok(match lake.queue.claim(worker, now_secs())? {
            Some(c) => lake.lease_of(c.task_id),
            None => None,
        })
    })
}

/// Extend a held lease by [`HCOM_LEASE_SECS`] from now. `None` if the lease
/// is no longer held (expired and taken over, completed, released).
///
/// # Errors
/// Opening, reading or appending to the lake failed.
pub fn hcom_lease_heartbeat(lease: &HcomLease) -> io::Result<Option<HcomLease>> {
    with_lake(|lake| {
        if !lake.holds(lease) {
            return Ok(None);
        }
        let deadline = now_secs().saturating_add(HCOM_LEASE_SECS);
        lake.queue.heartbeat(lease.task_id, lease.fence, deadline)?;
        Ok(lake
            .lease_of(lease.task_id)
            .filter(|l| l.fence == lease.fence))
    })
}

/// Give the task back without counting a failure. `false` if the lease was
/// no longer held (nothing changed).
///
/// # Errors
/// Opening, reading or appending to the lake failed.
pub fn hcom_lease_release(lease: &HcomLease) -> io::Result<bool> {
    with_lake(|lake| {
        if !lake.holds(lease) {
            return Ok(false);
        }
        lake.queue.release(lease.task_id, lease.fence)?;
        Ok(true)
    })
}

/// Complete the task, optionally recording its output (a `task-result` bus
/// event, as [`hcom_task_result`] writes). `false` if the lease was no
/// longer held: the task is not completed and no event is written.
///
/// # Errors
/// Opening, reading or appending to the lake failed.
pub fn hcom_lease_done(lease: &HcomLease, output: Option<&str>) -> io::Result<bool> {
    with_lake(|lake| {
        if !lake.holds(lease) {
            return Ok(false);
        }
        lake.queue.done(lease.task_id, lease.fence)?;
        let done = matches!(
            lake.queue.state().state_of(lease.task_id),
            Some(TaskState::Done)
        );
        if done {
            lake.bus.append(&HcomEvent {
                session_id: "fleet".into(),
                kind: "task-done".into(),
                agent_id: lease.worker.clone(),
                body: lease.task.id.clone(),
            })?;
            if let Some(out) = output {
                lake.bus.append(&HcomEvent {
                    session_id: "fleet".into(),
                    kind: "task-result".into(),
                    agent_id: lease.worker.clone(),
                    body: legacy_result_body(&lease.task.id, out),
                })?;
            }
        }
        Ok(done)
    })
}

/// Fail the task: it becomes claimable again after `retry_after_secs`, or
/// Dead after `taskq::DEFAULT_MAX_FAILURES` failures. `false` if the lease
/// was no longer held.
///
/// # Errors
/// Opening, reading or appending to the lake failed.
pub fn hcom_lease_fail(lease: &HcomLease, retry_after_secs: u64) -> io::Result<bool> {
    with_lake(|lake| {
        if !lake.holds(lease) {
            return Ok(false);
        }
        let retry_at = now_secs().saturating_add(retry_after_secs);
        lake.queue.fail(lease.task_id, lease.fence, retry_at)?;
        Ok(true)
    })
}

// ─── the legacy task functions (deprecated shims) ───────────────────────────

/// Enqueue a task. Returns its id (`tq-<16 hex>`). `agent_id` names the
/// enqueuing surface — pure provenance, uninterpreted. On a storage error
/// the error is printed and the returned id is empty.
#[deprecated(note = "returns no error; use taskq::TaskQueue or GatedQueue for new code")]
pub fn hcom_task_add(agent_id: &str, target: &str, msg: &str) -> String {
    let ts = now_secs();
    let res = with_lake(|lake| {
        let n = lake.enqueue(agent_id, target, msg, "", ts)?;
        let id = tq_id(n);
        lake.bus.append(&HcomEvent {
            session_id: "fleet".into(),
            kind: "task".into(),
            agent_id: agent_id.into(),
            body: legacy_task_body(&id, ts, target, msg),
        })?;
        Ok(id)
    });
    res.unwrap_or_else(|e| {
        eprintln!("[hcom] hcom_task_add({target}) failed, task NOT queued: {e}");
        String::new()
    })
}

/// Mark a task done by id, without a lease. A task under another worker's
/// unexpired lease is not completed (a diagnostic is printed); the
/// `task-done` bus event is written either way, as before.
#[deprecated(note = "no fencing; use hcom_lease_claim + hcom_lease_done")]
pub fn hcom_task_done(agent_id: &str, id: &str) {
    let res = with_lake(|lake| {
        lake.ingest(
            &HcomEvent {
                session_id: "fleet".into(),
                kind: "task-done".into(),
                agent_id: agent_id.into(),
                body: id.into(),
            },
            now_secs(),
        )
    });
    if let Err(e) = res {
        eprintln!("[hcom] hcom_task_done({id}) failed: {e}");
    }
}

/// Record a task's output on the bus (`task-result`, body
/// `{"id":…,"output":…}`), readable by any surface.
#[deprecated(note = "use hcom_lease_done(lease, Some(output))")]
pub fn hcom_task_result(agent_id: &str, id: &str, output: &str) {
    let res = with_lake(|lake| {
        lake.bus.append(&HcomEvent {
            session_id: "fleet".into(),
            kind: "task-result".into(),
            agent_id: agent_id.into(),
            body: legacy_result_body(id, output),
        })
    });
    if let Err(e) = res {
        eprintln!("[hcom] hcom_task_result({id}) failed: {e}");
    }
}

/// Tasks not yet finished — Pending or under a lease — oldest first by
/// `(ts, id)`. Dead tasks (failed `DEFAULT_MAX_FAILURES` times) are not
/// listed.
#[deprecated(note = "use hcom_lease_claim to take work; this lists without claiming")]
pub fn hcom_tasks_pending() -> Vec<HcomTask> {
    with_lake(|lake| Ok(lake.unfinished())).unwrap_or_else(|e| {
        eprintln!("[hcom] hcom_tasks_pending failed: {e}");
        Vec::new()
    })
}

/// Process-global lock for tests that touch `HCOM_LEDGER`. The env var is
/// process-global, so concurrent tests each setting it to a different path
/// race — this serializes them at the test boundary. Not `#[cfg(test)]`:
/// this is a plain mutex guard with no test-only dependencies, and a
/// downstream crate's own tests need to call it too — a `#[cfg(test)]` item
/// in this crate would not exist when conduit is compiled as a normal
/// (non-test) dependency of that crate.
pub static HCOM_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn hcom_test_lock() -> std::sync::MutexGuard<'static, ()> {
    HCOM_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;

    /// A fresh lake directory under `<crate>/target/` (never /tmp).
    fn fresh_lake(tag: &str) -> PathBuf {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("hcom-test-roots")
            .join(format!("{tag}-{}-{n}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    /// Point `HCOM_LEDGER` at a fresh lake for the guard's lifetime.
    struct Ledger {
        dir: PathBuf,
        _guard: std::sync::MutexGuard<'static, ()>,
    }
    impl Ledger {
        fn new(tag: &str) -> Self {
            Self::at(fresh_lake(tag))
        }
        fn at(dir: PathBuf) -> Self {
            let guard = hcom_test_lock();
            std::env::set_var("HCOM_LEDGER", &dir);
            Self { dir, _guard: guard }
        }
    }
    impl Drop for Ledger {
        fn drop(&mut self) {
            std::env::remove_var("HCOM_LEDGER");
        }
    }

    // ── the four pre-taskq tests, unchanged in what they assert ──

    #[test]
    fn task_queue_add_pending_done_roundtrip() {
        let _l = Ledger::new("roundtrip");
        let id = hcom_task_add("test", "opencode", "do the thing");
        let pending = hcom_tasks_pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, id);
        assert_eq!(pending[0].target, "opencode");
        assert_eq!(pending[0].msg, "do the thing");

        hcom_task_done("test", &id);
        assert!(hcom_tasks_pending().is_empty());
    }

    /// Ported from syndesi's session.rs regression suite ("Defect A"): a task
    /// whose body is not parseable JSON must surface a diagnostic rather than
    /// vanish silently.
    #[test]
    fn unparseable_task_body_is_not_silently_dropped() {
        let _l = Ledger::new("bad");
        append_hcom_event("fleet", "test", "task", "this is not json at all");
        let pending = hcom_tasks_pending();
        assert_eq!(
            pending.len(),
            1,
            "malformed task must surface, not vanish: {pending:?}"
        );
        assert!(
            pending[0].id.starts_with("unparseable-"),
            "missing id surfaces under a stub id so dedup is still possible: got `{}`",
            pending[0].id
        );
        assert_eq!(pending[0].target, "");
        assert_eq!(pending[0].msg, "");
        // The stub id is stable, so a second identical event is the same task.
        append_hcom_event("fleet", "test", "task", "this is not json at all");
        assert_eq!(hcom_tasks_pending().len(), 1);
    }

    /// The old field-by-field scanner truncated a msg at an escaped quote.
    #[test]
    fn msg_with_an_escaped_quote_round_trips_in_full() {
        let _l = Ledger::new("partial");
        let msg = r#"starts "ok" here"#;
        let id = hcom_task_add("test", "opencode", msg);
        let pending = hcom_tasks_pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, id);
        assert_eq!(pending[0].target, "opencode");
        assert_eq!(
            pending[0].msg, msg,
            "escaped quote must survive the round trip intact"
        );
        // And the bus mirror carries a body that parses back to the same task.
        let body = replay_hcom_kind("fleet", "task").pop().unwrap();
        let t = parse_legacy_task(&body);
        assert_eq!(
            (t.id.as_str(), t.target.as_str(), t.msg.as_str()),
            (id.as_str(), "opencode", msg)
        );
    }

    #[test]
    fn append_and_replay_roundtrips_a_plain_event() {
        let _l = Ledger::new("plain");
        append_hcom_event("workspace", "syndesi", "session-link", "hello");
        let events = replay_hcom();
        assert!(events
            .iter()
            .any(|(sid, kind, agent, body)| sid == "workspace"
                && kind == "session-link"
                && agent == "syndesi"
                && body == "hello"));
        assert_eq!(
            replay_hcom_kind("workspace", "session-link"),
            vec!["hello".to_string()]
        );
    }

    // ── the legacy import, against a ledger the old code wrote ──

    fn unhex(s: &str) -> String {
        String::from_utf8(hex_decode_strict(s).expect("fixture hex")).expect("fixture utf8")
    }

    /// `tests/fixtures/hcom-legacy-v1/expected.tsv`: what the old code's own
    /// `hcom_tasks_pending()` (P rows) and `replay_hcom()` (E rows) returned
    /// for the `hcom.kvlog` beside it.
    fn expected() -> (Vec<HcomTask>, Vec<HcomEvent>) {
        let tsv = include_str!("../tests/fixtures/hcom-legacy-v1/expected.tsv");
        let (mut tasks, mut events) = (Vec::new(), Vec::new());
        for line in tsv.lines() {
            let f: Vec<&str> = line.split('\t').collect();
            match f[0] {
                "P" => tasks.push(HcomTask {
                    id: unhex(f[1]),
                    ts: f[2].parse().unwrap(),
                    target: unhex(f[3]),
                    msg: unhex(f[4]),
                }),
                "E" => events.push(HcomEvent {
                    session_id: unhex(f[1]),
                    kind: unhex(f[2]),
                    agent_id: unhex(f[3]),
                    body: unhex(f[4]),
                }),
                other => panic!("bad fixture row {other}"),
            }
        }
        (tasks, events)
    }

    /// A lake directory holding a copy of the legacy fixture. The import
    /// tests open it by path, never through `HCOM_LEDGER`: other modules'
    /// tests (artifact publishing) call `append_hcom_event` without the hcom
    /// test lock, and would otherwise open — and import — this lake first.
    fn lake_with_legacy_fixture(tag: &str) -> PathBuf {
        let dir = fresh_lake(tag);
        std::fs::copy(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/hcom-legacy-v1/hcom.kvlog"
            ),
            dir.join(LEGACY_KVLOG),
        )
        .unwrap();
        dir
    }

    /// Same id, except the unparseable stub: the old stub hashed with
    /// `DefaultHasher`, the new one with FNV-1a; both keep the prefix.
    fn same_task(old: &HcomTask, new: &HcomTask) -> bool {
        let ids = if old.id.starts_with("unparseable-") {
            new.id.starts_with("unparseable-")
        } else {
            old.id == new.id
        };
        ids && old.ts == new.ts && old.target == new.target && old.msg == new.msg
    }

    #[test]
    fn import_reports_what_the_old_code_reported_for_the_same_ledger() {
        let dir = lake_with_legacy_fixture("import");
        let (old_pending, old_events) = expected();
        let (lake, report) = Lake::open(&dir).unwrap();
        assert!(report.is_some(), "first open imports");

        // `hcom_tasks_pending` is `unfinished()` on the refreshed lake.
        let new_pending = lake.unfinished();
        assert_eq!(new_pending.len(), old_pending.len(), "{new_pending:#?}");
        for (o, n) in old_pending.iter().zip(&new_pending) {
            assert!(same_task(o, n), "old {o:?}\nnew {n:?}");
        }

        // Same events; the old replay was in key order, the new in file order.
        let mut new_events: Vec<HcomEvent> = lake.bus.events.clone();
        let mut old_events = old_events;
        let key = |e: &HcomEvent| {
            (
                e.session_id.clone(),
                e.kind.clone(),
                e.agent_id.clone(),
                e.body.clone(),
            )
        };
        new_events.sort_by_key(key);
        old_events.sort_by_key(key);
        assert_eq!(new_events, old_events);
    }

    #[test]
    fn import_runs_once_and_legacy_ids_still_complete_tasks() {
        let dir = lake_with_legacy_fixture("import-once");
        let (r1_lake, r1) = Lake::open(&dir).unwrap();
        let r1 = r1.expect("first open imports");
        assert_eq!(
            (r1.events, r1.tasks_pending, r1.tasks_done, r1.corrupt),
            (15, 5, 2, 0),
            "fixture: 15 live events, 5 pending tasks, 2 done tasks (one done twice)"
        );
        drop(r1_lake);
        let (_lake, r2) = Lake::open(&dir).unwrap();
        assert!(r2.is_none(), "second open must not import again");

        // Through the public shims: a task id minted by the old code
        // completes the imported task.
        let _l = Ledger::at(dir);
        assert!(hcom_tasks_pending().iter().any(|t| t.id == "legacy-raw-1"));
        hcom_task_done("cli", "legacy-raw-1");
        assert!(!hcom_tasks_pending().iter().any(|t| t.id == "legacy-raw-1"));
        assert_eq!(hcom_tasks_pending().len(), 4);
    }

    #[test]
    fn a_corrupt_legacy_value_is_counted_not_half_decoded() {
        let dir = fresh_lake("corrupt");
        // An odd-length hex value and a bad nibble: the old decoder silently
        // produced a truncated body for both.
        std::fs::write(
            dir.join(LEGACY_KVLOG),
            "S\thcom:workspace|k|a|0\t68656c6c6\nS\thcom:workspace|k|a|1\t68zz\nS\thcom:workspace|k|a|2\t6f6b\n",
        )
        .unwrap();
        let (lake, r) = Lake::open(&dir).unwrap();
        assert_eq!(r.map(|r| (r.events, r.corrupt)), Some((1, 2)));
        let bodies: Vec<&str> = lake.bus.events.iter().map(|e| e.body.as_str()).collect();
        assert_eq!(bodies, vec!["ok"]);
    }

    // ── the defects the shims remove ──

    /// The old ids were `t{secs}-{micros}`: two adds in one microsecond
    /// collided and one `done` finished both.
    #[test]
    fn ids_never_collide_and_done_finishes_exactly_one() {
        let _l = Ledger::new("ids");
        let ids: Vec<String> = (0..200)
            .map(|i| hcom_task_add("t", "k", &format!("m{i}")))
            .collect();
        let distinct: std::collections::HashSet<&String> = ids.iter().collect();
        assert_eq!(distinct.len(), ids.len());
        hcom_task_done("t", &ids[7]);
        let pending = hcom_tasks_pending();
        assert_eq!(pending.len(), 199);
        assert!(!pending.iter().any(|t| t.id == ids[7]));
    }

    /// The old per-process `OnceLock<Kvlog>` never re-read the file, so a
    /// second process's tasks were invisible. A handle opened separately on
    /// the same store (a second process's view) appends; the next shim call
    /// sees it.
    #[test]
    fn another_handles_writes_are_visible_to_the_next_call() {
        let l = Ledger::new("cross");
        assert!(hcom_tasks_pending().is_empty()); // opens and caches the lake
        let mut other = Lake::open_store(&l.dir.join(STORE_DIR), FsyncPolicy::EveryRecord).unwrap();
        other
            .enqueue("other-proc", "opencode", "from elsewhere", "", 1)
            .unwrap();
        other
            .ingest(
                &HcomEvent {
                    session_id: "workspace".into(),
                    kind: "session-link".into(),
                    agent_id: "other".into(),
                    body: "linked".into(),
                },
                1,
            )
            .unwrap();
        let pending = hcom_tasks_pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].msg, "from elsewhere");
        assert_eq!(
            replay_hcom_kind("workspace", "session-link"),
            vec!["linked".to_string()]
        );
        // And this handle's next append lands after the other handle's records.
        let id = hcom_task_add("me", "k", "mine");
        assert_eq!(hcom_tasks_pending().len(), 2);
        assert!(hcom_tasks_pending().iter().any(|t| t.id == id));
    }

    // ── the lease API ──

    #[test]
    fn lease_claim_heartbeat_done_records_the_result() {
        let _l = Ledger::new("lease-done");
        let id = hcom_task_add("q", "opencode", "work");
        let lease = hcom_lease_claim("w1").unwrap().expect("one task");
        assert_eq!(lease.task.id, id);
        assert!(
            hcom_lease_claim("w2").unwrap().is_none(),
            "a leased task is not claimable"
        );
        assert_eq!(
            hcom_tasks_pending().len(),
            1,
            "a leased task is still unfinished"
        );

        let lease = hcom_lease_heartbeat(&lease).unwrap().expect("still held");
        assert!(hcom_lease_done(&lease, Some("the output")).unwrap());
        assert!(hcom_tasks_pending().is_empty());
        assert_eq!(
            replay_hcom_kind("fleet", "task-result"),
            vec![legacy_result_body(&id, "the output")]
        );
        assert!(
            !hcom_lease_done(&lease, None).unwrap(),
            "done twice is refused"
        );
    }

    #[test]
    fn a_lost_lease_cannot_complete_the_task() {
        let l = Ledger::new("lease-lost");
        hcom_task_add("q", "opencode", "work");
        let mine = hcom_lease_claim("slow").unwrap().unwrap();

        // Another process claims after the lease deadline (its clock is past
        // it): the task is re-leased with a new fence.
        let mut other = Lake::open_store(&l.dir.join(STORE_DIR), FsyncPolicy::EveryRecord).unwrap();
        let theirs = other
            .queue
            .claim("fast", mine.deadline + 1)
            .unwrap()
            .expect("expired lease is claimable");
        assert!(theirs.fence > mine.fence);

        assert!(
            !hcom_lease_done(&mine, Some("late")).unwrap(),
            "the stale holder must not complete it"
        );
        assert!(hcom_lease_heartbeat(&mine).unwrap().is_none());
        assert!(!hcom_lease_release(&mine).unwrap());
        assert!(replay_hcom_kind("fleet", "task-result").is_empty());
        assert_eq!(hcom_tasks_pending().len(), 1);
    }

    #[test]
    fn release_and_fail_return_the_task() {
        let _l = Ledger::new("lease-fail");
        hcom_task_add("q", "opencode", "work");
        let a = hcom_lease_claim("w").unwrap().unwrap();
        assert!(hcom_lease_release(&a).unwrap());
        let b = hcom_lease_claim("w")
            .unwrap()
            .expect("released task is claimable");
        assert!(b.fence > a.fence);
        assert!(hcom_lease_fail(&b, 3600).unwrap());
        assert!(
            hcom_lease_claim("w").unwrap().is_none(),
            "in retry back-off"
        );
        assert_eq!(hcom_tasks_pending().len(), 1);
    }

    #[test]
    fn legacy_json_reader_matches_what_serde_json_accepted() {
        let t = parse_legacy_task(
            r#" {"id":"a","ts":12,"target":"t","msg":"é🚀\"x","extra":{"n":[1,2,{"k":null}]}} "#,
        );
        assert_eq!(
            (t.id.as_str(), t.ts, t.target.as_str(), t.msg.as_str()),
            ("a", 12, "t", "é🚀\"x")
        );
        // Non-integer ts and non-string fields read as the old code read them.
        let t = parse_legacy_task(r#"{"id":"b","ts":1.5,"target":7,"msg":null}"#);
        assert_eq!(
            (t.id.as_str(), t.ts, t.target.as_str(), t.msg.as_str()),
            ("b", 0, "", "")
        );
        // Trailing garbage and a non-string id are not a task body.
        assert!(parse_legacy_task(r#"{"id":"c"} x"#)
            .id
            .starts_with("unparseable-"));
        assert!(parse_legacy_task(r#"{"id":3}"#)
            .id
            .starts_with("unparseable-"));
        // quote() round-trips every control character through the reader.
        let nasty = "q\"b\\s\n\r\t\u{1}\u{1f}é";
        let back = parse_legacy_task(&legacy_task_body("i", 1, "t", nasty));
        assert_eq!(back.msg, nasty);
    }
}
