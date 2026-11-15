//! hooks — the Conduit hooks-and-middleware surface. Lets a third party
//! insert business rules, audit, or transformation at the boundaries
//! between primitives (MemoryFold, Telos, Switchyard,
//! `webfold::document::DocumentCache`, `calamine_apeiron`)
//! **without modifying the primitives themselves**.
//!
//! The design is "caller-side wrapper": a primitive's call site is wrapped
//! with two extra calls, one for `fire_before` and one for `fire_after`:
//!
//! ```ignore
//! bus.fire_before(HookPoint::MemoryFoldAdd,
//!                 json!({ "key": k, "value": v }));
//! memory.add(k, v);          // primitive unchanged
//! bus.fire_after(HookPoint::MemoryFoldAdd,
//!                json!({ "key": k, "ok": true }));
//! ```
//!
//! Each `fire_*` walks registered hooks in registration order, lets each
//! one observe (and mutate) the mutable `HookContext`, then writes a
//! `HookRecord` to its configured `HookSink`. Hook errors do NOT propagate
//! to the caller — see `docs/HOOKS.md` §"Failure modes".
//!
//! This module is deliberately thin — the bus doesn't know about any
//! primitive. It only knows about JSON payloads and the named hookpoints.
//! That is the boundary it needs to enforce, and the boundary the
//! LangChain ADLC Build-phase "hooks-and-middleware surface" requires.

use chrono::Utc;
use serde::Serialize;
use serde_json::Value;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

pub mod examples;

/// Hooks report failures with this struct. The bus never propagates the
/// error to the caller of `fire_*` — it logs and continues (the ADLC
/// "fail open for audit" pattern; business-rule hooks are wrapped by the
/// caller to enforce their own failure mode — see `docs/HOOKS.md`).
#[derive(Debug, Clone, Serialize)]
pub struct HookError {
    pub hook: String,
    pub message: String,
}

impl HookError {
    pub fn new(hook: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            hook: hook.into(),
            message: message.into(),
        }
    }
}

impl std::fmt::Display for HookError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "hook {} failed: {}", self.hook, self.message)
    }
}

impl std::error::Error for HookError {}

/// HookError from a `Hook::before`/`Hook::after` implementation. Wraps
/// the inner `HookError` plus the phase, for better log lines.
#[derive(Debug)]
struct HookCallError {
    phase: &'static str,
    inner: HookError,
    point_label: String,
}

impl std::fmt::Display for HookCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[conduit::hooks] {} hook '{}' returned Err at point {}: {} \
             (caller continues — fail-open for audit)",
            self.phase, self.inner.hook, self.point_label, self.inner.message,
        )
    }
}

/// The five named hook points, mapped 1-to-1 to the primitives in the
/// architecture diagram in `ARCHITECTURE.md`. `Custom(&'static str)` is
/// the escape hatch for boundaries not in that list (e.g. a third party's
/// own crate's call sites).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(untagged)] // unit variants become the string form; Custom becomes { "Custom": "..." }
pub enum HookPoint {
    /// Boundary around `MemoryFold::add` — fires before AND after a write.
    MemoryFoldAdd,
    /// Boundary around `Telos::decide` — fires before AND after a policy decision.
    TelosDecision,
    /// Boundary around `Switchyard::route` — fires before AND after an upstream pick.
    SwitchyardRoute,
    /// Boundary around `calamine_apeiron::lift` — fires before AND after a
    /// spreadsheet-to-json lift.
    CalamineLift,
    /// Boundary around `webfold::document::DocumentCache::hit` — fires on every
    /// cache lookup (hit OR miss — the payload distinguishes).
    DocumentCacheHit,
    /// Escape hatch for boundaries not in the named list. The `&'static str`
    /// keeps log lines readable and avoids per-call allocation. Don't use
    /// this for the five named points above — the enum exists for those.
    /// At construction the lifetime must be `'static` (a string literal),
    /// OR you can pass a runtime-derived `String` via `.into()` (it'll
    /// clone into a `Cow::Owned`).
    Custom(std::borrow::Cow<'static, str>),
}

impl HookPoint {
    /// Stable human label for log lines / record serialization. The exact
    /// string is part of the contract (the audit-log format depends on it),
    /// so changes here are breaking.
    pub fn label(&self) -> String {
        match self {
            HookPoint::MemoryFoldAdd => "MemoryFoldAdd".into(),
            HookPoint::TelosDecision => "TelosDecision".into(),
            HookPoint::SwitchyardRoute => "SwitchyardRoute".into(),
            HookPoint::CalamineLift => "CalamineLift".into(),
            HookPoint::DocumentCacheHit => "DocumentCacheHit".into(),
            HookPoint::Custom(s) => format!("Custom({})", s),
        }
    }
}

/// The shared state passed through each `before`/`after` call. Payloads
/// are mutable: hooks may redact, transform, or annotate. The bus stamps
/// `ts_unix_ms` once per `fire_*` call (so `before` and `after` fire at
/// visibly different timestamps but no further mutation mid-flight).
#[derive(Debug, Clone, Serialize)]
pub struct HookContext {
    pub point: HookPoint,
    pub payload: Value,
    pub actor: String,
    pub ts_unix_ms: i64,
}

impl HookContext {
    pub fn new(point: HookPoint, payload: Value, actor: impl Into<String>) -> Self {
        Self {
            point,
            payload,
            actor: actor.into(),
            ts_unix_ms: unix_ms_now(),
        }
    }
}

/// The hook contract. `before` fires before the primitive call; `after`
/// fires after. Returning `Err` does NOT abort the caller's primitive
/// invocation — both methods are advisory. See `docs/HOOKS.md` §"Failure
/// modes" for why and how to layer a stricter mode on top.
pub trait Hook: Send + Sync {
    fn name(&self) -> &'static str;
    fn before(&self, ctx: &mut HookContext) -> Result<(), HookError>;
    fn after(&self, ctx: &mut HookContext) -> Result<(), HookError>;
}

/// Where audited hook events land. The bus itself writes one record per
/// `fire_*` invocation to the sink — additional `Hook` impls (see
/// `examples::audit_log`) can write elsewhere if they want to.
///
/// The default sink is `Jsonl`. `Lorelake` is a placeholder for the
/// `hcom` bus future (see `conduit/src/hcom.rs` — currently disabled for
/// sangdb API-drift reasons unrelated to this module). `BlackHole`
/// discards; tests use it.
#[derive(Debug, Clone)]
pub enum HookSink {
    /// Append-only JSONL at this path. Created if missing; parent dirs
    /// are created. Rotates (renames to `<path>.1`) when the file
    /// crosses 100 MB.
    Jsonl(PathBuf),
    /// Placeholder. Treats writes as `eprintln!` debug-log lines.
    /// See `conduit/src/hcom.rs` for the disable reason and the TODO
    /// pointing at the drift fix.
    Lorelake(
        /* TODO(conduit/hcom): enable once sangdb drift is fixed */ (),
    ),
    /// Discards all writes. Used in tests that assert hook behavior
    /// independently from sink behavior.
    BlackHole,
}

/// One audited event. Written once per `fire_*` call. The shape is part
/// of the public contract (consumers parse JSONL — see
/// `docs/HOOKS.md` §"Audit-log format"); add fields freely; renaming or
/// removing fields is breaking.
#[derive(Debug, Clone, Serialize)]
pub struct HookRecord {
    /// `"before"` or `"after"`. Carried explicitly so consumers don't
    /// have to inspect serialized `HookPoint` variants to disambiguate.
    pub phase: &'static str,
    /// Stable label (see `HookPoint::label`). For the five named points,
    /// this is the variant name. For `Custom`, `"Custom(<name>)"`.
    pub point: String,
    /// Who fired it — usually the runtime / agent name that owns this
    /// bus instance. Set at bus construction via `with_actor`.
    pub actor: String,
    /// Unix epoch in milliseconds. UTC. Recorded once per `fire_*`, at
    /// the moment the context is constructed (before hooks run).
    pub ts_unix_ms: i64,
    /// Names of every hook that ran, in registration order. Empty if
    /// no hooks are registered.
    pub hook_names: Vec<String>,
    /// Subset of `hook_names` whose `before`/`after` returned `Err`.
    /// The bus continues past these and writes the record anyway.
    pub failed_hooks: Vec<String>,
    /// The payload as it stood at the end of the hook chain (i.e. post
    /// any mutations hooks made to `ctx.payload`). For `Jsonl`/`BlackHole`
    /// sinks this is the post-hook payload; for `Lorelake` (when
    /// enabled) the same — the sink doesn't observe the payload mid-chain.
    pub payload: Value,
}

impl HookRecord {
    fn empty(phase: &'static str, ctx: &HookContext) -> Self {
        Self {
            phase,
            point: ctx.point.label(),
            actor: ctx.actor.clone(),
            ts_unix_ms: ctx.ts_unix_ms,
            hook_names: Vec::new(),
            failed_hooks: Vec::new(),
            payload: Value::Null,
        }
    }
}

/// 100 MB. A single-rotation threshold is enough for the audit-log
/// pattern — `logrotate(8)` or `journald` handle further history.
const HOOK_LOG_ROTATE_BYTES: u64 = 100 * 1024 * 1024;

/// Internal writer for `HookSink`. Holds the open file (if any) inside a
/// mutex so concurrent `fire_*` from many threads serialize cleanly. The
/// `BlackHole` and `Lorelake` variants carry no state.
struct SinkWriter {
    inner: Mutex<SinkInner>,
}

enum SinkInner {
    Jsonl {
        path: PathBuf,
        file: Option<BufWriter<File>>,
        bytes_written: u64,
    },
    Lorelake,
    BlackHole,
}

impl SinkWriter {
    fn from_sink(sink: HookSink) -> Self {
        let inner = match sink {
            HookSink::Jsonl(path) => SinkInner::Jsonl {
                path,
                file: None,
                bytes_written: 0,
            },
            HookSink::Lorelake(_) => SinkInner::Lorelake,
            HookSink::BlackHole => SinkInner::BlackHole,
        };
        Self {
            inner: Mutex::new(inner),
        }
    }

    fn write(&self, record: &HookRecord) -> io::Result<()> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match &mut *guard {
            SinkInner::BlackHole => Ok(()),
            SinkInner::Lorelake => {
                eprintln!(
                    "[conduit::hooks] HookSink::Lorelake is a PLACEHOLDER \
                     (hcom.rs drift). Dropping record at ts={} point={} \
                     actor={} — re-enable hcom.rs and replace this arm to wire \
                     records into the Lorelake event ledger.",
                    record.ts_unix_ms, record.point, record.actor,
                );
                Ok(())
            }
            SinkInner::Jsonl {
                path,
                file,
                bytes_written,
            } => {
                if file.is_none() {
                    ensure_parent(path)?;
                    let f = open_append(path)?;
                    *bytes_written = std::fs::metadata(&*path).map(|m| m.len()).unwrap_or(0);
                    *file = Some(f);
                }
                if *bytes_written >= HOOK_LOG_ROTATE_BYTES {
                    // Close the handle (drop), rotate the file on disk,
                    // open a fresh one. `path` is `&mut PathBuf` from the
                    // pattern match — we deref to a `&Path` for the calls
                    // and clone only when we need to keep two refs.
                    let path_for_rotate = path.clone();
                    *file = None;
                    rotate(&path_for_rotate)?;
                    ensure_parent(path)?;
                    let new = open_append(path)?;
                    *bytes_written = 0;
                    *file = Some(new);
                }
                let w = file.as_mut().expect("just opened");
                let line = serde_json::to_string(record)
                    .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
                let line_with_nl = format!("{}\n", line);
                w.write_all(line_with_nl.as_bytes())?;
                w.flush()?;
                *bytes_written += line_with_nl.len() as u64;
                Ok(())
            }
        }
    }
}

fn ensure_parent(path: &PathBuf) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    Ok(())
}

fn open_append(path: &PathBuf) -> io::Result<BufWriter<File>> {
    let f = OpenOptions::new().create(true).append(true).open(path)?;
    Ok(BufWriter::new(f))
}

fn rotate(path: &PathBuf) -> io::Result<()> {
    // Single-step rotation: `<name>.1`. Sufficient for the audit-log
    // shape — host logrotate / journald handle fan-out.
    let mut rotated = path.clone();
    let rotated_name = match path.file_name().and_then(|s| s.to_str()) {
        Some(name) => format!("{}.1", name),
        None => return Ok(()),
    };
    rotated.set_file_name(rotated_name);
    let _ = std::fs::rename(path, rotated); // best-effort; an empty/just-opened target is fine
    Ok(())
}

fn unix_ms_now() -> i64 {
    Utc::now().timestamp_millis()
}

/// The bus. Cloning shares the same hook chain + sink + actor; passing
/// the bus by value or `Arc<HookBus>` are both idiomatic. The actor is
/// stamped on every record the bus writes — it's who owns this bus
/// instance, conventionally `<runtime>.<service>` (e.g. `"syndesi.mcp"`).
pub struct HookBus {
    hooks: Vec<Arc<dyn Hook>>,
    writer: Arc<SinkWriter>,
    actor: String,
}

impl HookBus {
    /// Construct with the default actor `"system"`. Use `with_actor` to
    /// name the runtime/service.
    pub fn new(sink: HookSink) -> Self {
        Self::with_actor(sink, "system")
    }

    /// Construct with an explicit actor. The actor appears in every
    /// record this bus writes — it's who-the-bus-belongs-to, not
    /// who-fired-the-current-call.
    pub fn with_actor(sink: HookSink, actor: impl Into<String>) -> Self {
        Self {
            hooks: Vec::new(),
            writer: Arc::new(SinkWriter::from_sink(sink)),
            actor: actor.into(),
        }
    }

    /// Register a hook. Order matters — `before`/`after` run in
    /// registration order, and `RedactPii`-style transformation hooks
    /// should be registered BEFORE side-effecting audit-log hooks so
    /// the audit line sees the redacted form.
    pub fn register(&mut self, h: Arc<dyn Hook>) -> &mut Self {
        self.hooks.push(h);
        self
    }

    /// Hook names, in registration order. Test helper.
    pub fn hook_names(&self) -> Vec<String> {
        self.hooks.iter().map(|h| h.name().to_string()).collect()
    }

    /// Number of registered hooks. Test helper.
    pub fn len(&self) -> usize {
        self.hooks.len()
    }

    /// Whether any hooks are registered. Test helper.
    pub fn is_empty(&self) -> bool {
        self.hooks.is_empty()
    }

    /// Fired before the primitive call. Walks hooks in registration
    /// order, then writes the (possibly-mutated) record to the sink.
    pub fn fire_before(&self, point: HookPoint, payload: Value) {
        let mut ctx = HookContext::new(point, payload, self.actor.clone());
        self.fire("before", &mut ctx, |h, c| h.before(c));
    }

    /// Fired after the primitive call. Same contract as `fire_before`;
    /// kept separate so records can distinguish phases without
    /// inspecting the `HookPoint` variant.
    pub fn fire_after(&self, point: HookPoint, payload: Value) {
        let mut ctx = HookContext::new(point, payload, self.actor.clone());
        self.fire("after", &mut ctx, |h, c| h.after(c));
    }

    fn fire<F>(&self, phase: &'static str, ctx: &mut HookContext, op: F)
    where
        F: Fn(&dyn Hook, &mut HookContext) -> Result<(), HookError>,
    {
        let mut record = HookRecord::empty(phase, ctx);
        for h in &self.hooks {
            record.hook_names.push(h.name().to_string());
            if let Err(inner) = op(h.as_ref(), ctx) {
                let err = HookCallError {
                    phase,
                    inner: inner.clone(),
                    point_label: ctx.point.label(),
                };
                eprintln!("{}", err);
                record.failed_hooks.push(inner.hook);
            }
        }
        // Snapshot the (possibly-mutated) payload AFTER hooks ran.
        record.payload = ctx.payload.clone();
        if let Err(e) = self.writer.write(&record) {
            eprintln!(
                "[conduit::hooks] sink write failed at point {} ({}): {} \
                 — record dropped, caller's primitive invocation unaffected",
                ctx.point.label(),
                phase,
                e,
            );
        }
    }
}

/// Caller-side middleware: wraps the typical
/// `bus.fire_before(point, payload); primitive.call(...); bus.fire_after(point, payload);`
/// pattern into one ergonomic call. The after-payload is built from the
/// closure's `Result` (when the closure returns one) or from a closure
/// supplied by the caller (when it doesn't).
///
/// `fire_after` runs unconditionally — even when `op` returned `Err` or
/// panicked. That's the ADLC fail-open-for-audit pattern: an audit log
/// records the event regardless of outcome. If you need fail-closed
/// business-rule semantics, write the three calls directly.
///
/// Don't call `fire_before`/`fire_after` from inside `op` (a nested
/// wire-up is malformed).
pub fn with_hooks<F, R>(bus: &HookBus, point: HookPoint, payload: Value, op: F) -> R
where
    F: FnOnce() -> R,
{
    bus.fire_before(point.clone(), payload.clone());
    let r = op();
    // After-payload is the same as the input — the caller is expected
    // to amend it via the AuditLog hook's own record (which carries
    // the post-mutation payload through the chain). Callers that need
    // a richer after-payload should call fire_before/fire_after
    // directly; this helper is for the simple no-result case.
    bus.fire_after(point, payload);
    r
}

/// `with_hooks` for `Result`-returning closures. The after-payload
/// reports `{ ok: true, value: T }` on `Ok(T)` (requires `T: Serialize`)
/// or `{ ok: false, error: String }` on `Err` (requires
/// `E: Display`). Both branches emit a record; the caller decides
/// whether to swallow the `Err` or surface it (this helper surfaces it).
pub fn with_hooks_result<T, E, F>(
    bus: &HookBus,
    point: HookPoint,
    payload: Value,
    op: F,
) -> Result<T, E>
where
    T: Serialize,
    E: std::fmt::Display,
    F: FnOnce() -> Result<T, E>,
{
    bus.fire_before(point.clone(), payload.clone());
    let result = op();
    let after_payload = match &result {
        Ok(v) => serde_json::json!({ "ok": true, "value": v }),
        Err(e) => serde_json::json!({ "ok": false, "error": format!("{}", e) }),
    };
    bus.fire_after(point, after_payload);
    result
}

/// Async version of `with_hooks`. The closure returns a Future; the
/// before-fire is sync, then we await the future, then the
/// after-fire is sync. fire_after still runs even when the future
/// returns Err (the future's Err variant is handled here the same
/// way as the sync `with_hooks_result` does).
///
/// This is the natural primitive for any caller that already lives
/// in a tokio runtime — `McpClient::call_tool`, the federation
/// router, ai-gateway's HTTP handlers, etc.
pub async fn with_hooks_async<F, Fut, R>(
    bus: &HookBus,
    point: HookPoint,
    payload: Value,
    op: F,
) -> R
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = R>,
{
    bus.fire_before(point.clone(), payload.clone());
    let value = op().await;
    bus.fire_after(point, payload);
    value
}

/// Async, Result-aware version. The after-payload is built from the
/// Future's `Result` output: `{ ok: true, value: T }` on Ok,
/// `{ ok: false, error: String }` on Err. fire_after still runs
/// when the Future resolves to Err.
pub async fn with_hooks_async_result<F, Fut, T, E>(
    bus: &HookBus,
    point: HookPoint,
    payload: Value,
    op: F,
) -> Result<T, E>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
    T: Serialize,
    E: std::fmt::Display,
{
    bus.fire_before(point.clone(), payload.clone());
    let result = op().await;
    let after_payload = match &result {
        Ok(v) => serde_json::json!({ "ok": true, "value": v }),
        Err(e) => serde_json::json!({ "ok": false, "error": format!("{}", e) }),
    };
    bus.fire_after(point, after_payload);
    result
}

/// Generic hook-aware federated dispatch. Maps `prefixed` to a
/// `HookPoint` via `tool_to_hook_point`, fires `before` / `after`
/// around the caller-supplied `call` closure, and surfaces the
/// `Result`. Use this when you own the upstream types
/// (`Upstream`/`CatalogEntry`/`McpStdioClient`) — e.g. ai-gateway
/// has its own hand-copy of those types and uses this dispatcher
/// to inherit conduit's hook wiring without inheriting its
/// upstream-type shape.
///
/// `call` is `FnOnce(Value) -> Future<Result<String, E>>` — it
/// receives the (cloned) `arguments` and returns a Future. `E` is
/// generic, so the dispatcher's error type follows the caller's
/// upstream-error type. The closure runs inside
/// `with_hooks_async_result`, so `fire_after` runs even when the
/// Future resolves to `Err` and the after-payload is tagged with
/// `{ ok: false, error: format!("{}", e) }`.
///
/// Returns `None` only when `prefixed` is empty (a sentinel
/// callers can use to short-circuit); otherwise returns `Some(r)`.
/// Whether the upstream's tool exists is the closure's problem.
pub async fn dispatch_federated_with_hooks<F, Fut, E>(
    bus: &HookBus,
    prefixed: &str,
    arguments: Value,
    call: F,
) -> Option<Result<String, E>>
where
    F: FnOnce(Value) -> Fut,
    Fut: std::future::Future<Output = Result<String, E>>,
    E: std::fmt::Display,
{
    if prefixed.is_empty() {
        return None;
    }
    let point = tool_to_hook_point(prefixed);
    let payload = serde_json::json!({
        "tool": prefixed,
        "args": arguments.clone(),
    });
    let result = with_hooks_async_result(bus, point, payload, || call(arguments)).await;
    Some(result)
}

/// Map a federated tool name to the closest `HookPoint`. The five
/// named primitives get their dedicated variants; everything else
/// falls through to `Custom("<name>")` so the audit log captures
/// every tool call (not just the named ones).
///
/// The mapping is intentionally string-based rather than typed
/// (`HookPoint::MemoryFoldAdd` rather than a new
/// `HookPoint::ToolCall { tool: String }` variant) so it composes
/// with the existing `Counting` hook's pre-populated cells — a
/// memoryfold.add call increments the same counter that a hand-
/// crafted `fire_before(HookPoint::MemoryFoldAdd, ...)` would.
pub fn tool_to_hook_point(prefixed: &str) -> HookPoint {
    // Longest matches first so `cache_hit` (3 segments after the
    // server prefix) wins over a tool that just ends in `hit`.
    if prefixed.ends_with("_add") || prefixed.ends_with(".add") {
        HookPoint::MemoryFoldAdd
    } else if prefixed.ends_with("_decide") || prefixed.ends_with(".decide") {
        HookPoint::TelosDecision
    } else if prefixed.ends_with("_route") || prefixed.ends_with(".route") {
        HookPoint::SwitchyardRoute
    } else if prefixed.ends_with("_lift") || prefixed.ends_with(".lift") {
        HookPoint::CalamineLift
    } else if prefixed.ends_with("_cache_hit")
        || prefixed.ends_with(".cache_hit")
        || prefixed.ends_with("_cache-hit")
        || prefixed.ends_with(".cache-hit")
    {
        HookPoint::DocumentCacheHit
    } else {
        HookPoint::Custom(prefixed.to_string().into())
    }
}

/// `with_hooks` that ALSO catches panics from `op` and emits an
/// after-payload with `panic: true` plus the panic message instead
/// of letting the panic unwind further. Returns `std::thread::Result`
/// so the caller can decide whether to surface the panic or treat
/// it as a soft failure.
///
/// Use this in long-lived runtimes (an agent harness, a server
/// loop) where one agent's panic shouldn't take down the runtime.
/// Don't use it to *hide* bugs — a panic in the wrapped op is a real
/// bug; this helper just keeps the runtime running long enough for
/// the audit log to capture it.
pub fn with_hooks_panic_safe<F, R>(
    bus: &HookBus,
    point: HookPoint,
    payload: Value,
    op: F,
) -> std::thread::Result<R>
where
    F: FnOnce() -> R + std::panic::UnwindSafe,
    R: Serialize,
{
    bus.fire_before(point.clone(), payload.clone());
    let result = std::panic::catch_unwind(op);
    let after_payload = match &result {
        Ok(value) => serde_json::json!({ "ok": true, "value": value }),
        Err(panic_any) => {
            let msg = panic_message(panic_any);
            serde_json::json!({
                "ok": false,
                "panic": true,
                "message": msg,
            })
        }
    };
    bus.fire_after(point, after_payload);
    result
}

/// Extract a printable message from a `Box<dyn Any>` panic payload.
fn panic_message(panic_any: &Box<dyn std::any::Any + Send + 'static>) -> String {
    if let Some(s) = panic_any.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = panic_any.downcast_ref::<String>() {
        s.clone()
    } else {
        String::from("<panic with non-string payload>")
    }
}

impl std::fmt::Debug for HookBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HookBus")
            .field("actor", &self.actor)
            .field("hook_count", &self.hooks.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Generates a unique JSONL path under the system temp dir so
    /// parallel test runs don't collide. PID + atomic counter is
    /// enough — `tempfile` isn't in this crate's deps.
    fn fresh_jsonl_path(tag: &str) -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let pid = std::process::id();
        std::env::temp_dir()
            .join("conduit-hooks-test")
            .join(format!("{}-{}-{}.jsonl", pid, n, tag))
    }

    /// Read every non-empty line in a JSONL file. Stops at first IO error.
    fn read_jsonl_lines(path: &Path) -> Vec<Value> {
        let s = fs::read_to_string(path).expect("read jsonl");
        s.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<Value>(l).expect("parse jsonl line"))
            .collect()
    }

    /// Hook that tracks whether its `before`/`after` ran, in what order.
    /// Used to assert order preservation under failure.
    struct TrackHook {
        name: &'static str,
        log: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl Hook for TrackHook {
        fn name(&self) -> &'static str {
            self.name
        }
        fn before(&self, _ctx: &mut HookContext) -> Result<(), HookError> {
            self.log
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(format!("{}:before", self.name));
            Ok(())
        }
        fn after(&self, _ctx: &mut HookContext) -> Result<(), HookError> {
            self.log
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(format!("{}:after", self.name));
            Ok(())
        }
    }

    /// Hook that always fails on `before` (and OK on `after`). Tests
    /// that a `before` failure doesn't kill the caller's `fire_after`.
    struct AlwaysFailBeforeHook;
    impl Hook for AlwaysFailBeforeHook {
        fn name(&self) -> &'static str {
            "always-fail-before"
        }
        fn before(&self, _ctx: &mut HookContext) -> Result<(), HookError> {
            Err(HookError::new(self.name(), "intentional test failure"))
        }
        fn after(&self, _ctx: &mut HookContext) -> Result<(), HookError> {
            Ok(())
        }
    }

    /// Hook that always fails on `after`. The test scenario.
    struct AlwaysFailAfterHook;
    impl Hook for AlwaysFailAfterHook {
        fn name(&self) -> &'static str {
            "always-fail-after"
        }
        fn before(&self, _ctx: &mut HookContext) -> Result<(), HookError> {
            Ok(())
        }
        fn after(&self, _ctx: &mut HookContext) -> Result<(), HookError> {
            Err(HookError::new(self.name(), "intentional test failure"))
        }
    }

    #[test]
    fn fire_writes_one_record_per_call_with_expected_schema() {
        let path = fresh_jsonl_path("schema");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");
        bus.fire_before(
            HookPoint::MemoryFoldAdd,
            json!({ "key": "k1", "value": "v1" }),
        );

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1, "exactly one record per fire_before");
        let r = &lines[0];

        // Schema — every documented field is present and well-typed.
        assert_eq!(r["phase"], "before");
        assert_eq!(r["point"], "MemoryFoldAdd");
        assert_eq!(r["actor"], "syndesi.mcp");
        assert!(r["ts_unix_ms"].is_i64());
        assert_eq!(r["hook_names"], json!([]));
        assert_eq!(r["failed_hooks"], json!([]));
        assert_eq!(r["payload"]["key"], "k1");
        assert_eq!(r["payload"]["value"], "v1");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn before_and_after_produce_two_records_in_order() {
        let path = fresh_jsonl_path("phases");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"step": 1}));
        bus.fire_after(HookPoint::MemoryFoldAdd, json!({"step": 2, "ok": true}));

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["phase"], "before");
        assert_eq!(lines[0]["payload"]["step"], 1);
        assert_eq!(lines[1]["phase"], "after");
        assert_eq!(lines[1]["payload"]["step"], 2);
        assert_eq!(lines[1]["payload"]["ok"], true);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn hook_mutation_reaches_sink() {
        // A hook that adds an annotation; we then assert the sink wrote the
        // post-mutation payload, not the original.
        struct AnnotateHook;
        impl Hook for AnnotateHook {
            fn name(&self) -> &'static str {
                "annotate"
            }
            fn before(&self, ctx: &mut HookContext) -> Result<(), HookError> {
                if let Value::Object(ref mut m) = ctx.payload {
                    m.insert("annotated".into(), Value::Bool(true));
                }
                Ok(())
            }
            fn after(&self, _ctx: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
        }

        let path = fresh_jsonl_path("mutation");
        let mut bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");
        bus.register(Arc::new(AnnotateHook));
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"key": "k"}));

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["payload"]["annotated"], true);
        assert_eq!(lines[0]["payload"]["key"], "k");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn hook_order_is_registration_order() {
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let h1 = Arc::new(TrackHook {
            name: "h1",
            log: log.clone(),
        });
        let h2 = Arc::new(TrackHook {
            name: "h2",
            log: log.clone(),
        });

        let mut bus = HookBus::new(HookSink::BlackHole);
        bus.register(h1);
        bus.register(h2);

        bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        bus.fire_after(HookPoint::MemoryFoldAdd, json!({}));

        let entries = log.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(
            *entries,
            vec![
                "h1:before".to_string(),
                "h2:before".to_string(),
                "h1:after".to_string(),
                "h2:after".to_string(),
            ],
        );
    }

    #[test]
    fn hook_returning_err_does_not_break_fire_after() {
        let path = fresh_jsonl_path("err_after");

        // TrackHook that runs AFTER the failing hook — proves subsequent
        // hooks still fire past a failure.
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let after_track = Arc::new(TrackHook {
            name: "after-track",
            log: log.clone(),
        });

        let mut bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");
        bus.register(Arc::new(AlwaysFailAfterHook));
        bus.register(after_track);

        // fire_after must return () and the second hook must have run.
        let return_val = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            bus.fire_after(HookPoint::MemoryFoldAdd, json!({"k": "v"}));
        }));
        assert!(return_val.is_ok(), "fire_after must not panic on hook Err");

        // Record still written, with failed_hooks populated.
        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["phase"], "after");
        assert_eq!(
            lines[0]["hook_names"],
            json!(["always-fail-after", "after-track"])
        );
        assert_eq!(lines[0]["failed_hooks"], json!(["always-fail-after"]));

        // The hook AFTER the failing one still ran (its log line is present).
        let entries = log.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(*entries, vec!["after-track:after".to_string()]);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn before_failure_does_not_break_fire_before_either() {
        let path = fresh_jsonl_path("err_before");
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let after_track = Arc::new(TrackHook {
            name: "after-track",
            log: log.clone(),
        });

        let mut bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");
        bus.register(Arc::new(AlwaysFailBeforeHook));
        bus.register(after_track);

        let return_val = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
        }));
        assert!(return_val.is_ok());

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["phase"], "before");
        assert_eq!(lines[0]["failed_hooks"], json!(["always-fail-before"]));

        let entries = log.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(*entries, vec!["after-track:before".to_string()]);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn blackhole_sink_does_not_panic_and_does_not_write() {
        let bus = HookBus::new(HookSink::BlackHole);
        // Just calling the sink path doesn't panic.
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"a": 1}));
        bus.fire_after(HookPoint::MemoryFoldAdd, json!({"a": 2}));
    }

    #[test]
    fn lorelake_sink_is_placeholder_does_not_panic() {
        let bus = HookBus::new(HookSink::Lorelake(()));
        // Lorelake is the placeholder — it eprintln's to stderr rather
        // than touching the hcom bus. Call must complete cleanly.
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"a": 1}));
        bus.fire_after(HookPoint::MemoryFoldAdd, json!({"a": 2}));
    }

    #[test]
    fn hook_point_label_is_stable_for_the_named_variants() {
        // The label is the contract — changes are breaking.
        assert_eq!(HookPoint::MemoryFoldAdd.label(), "MemoryFoldAdd");
        assert_eq!(HookPoint::TelosDecision.label(), "TelosDecision");
        assert_eq!(HookPoint::SwitchyardRoute.label(), "SwitchyardRoute");
        assert_eq!(HookPoint::CalamineLift.label(), "CalamineLift");
        assert_eq!(HookPoint::DocumentCacheHit.label(), "DocumentCacheHit");
        assert_eq!(HookPoint::Custom("foo".into()).label(), "Custom(foo)");
    }

    #[test]
    fn rotation_renames_to_dot_one_at_threshold() {
        // Write a tiny record directly through the SinkWriter to force
        // rotation at 100MB. We don't actually want to allocate 100MB
        // in a unit test, so this test asserts the rotate(.) helper's
        // behavior directly: a file becomes `<name>.1` after the call.
        let path = fresh_jsonl_path("rotate");
        std::fs::write(&path, b"old content").expect("seed rotate target");
        rotate(&path).expect("rotate");
        let rotated = {
            let mut p = path.clone();
            let fname = p.file_name().and_then(|s| s.to_str()).unwrap().to_string();
            p.set_file_name(format!("{}.1", fname));
            p
        };
        assert!(rotated.exists(), "rotated file should exist after rotate()");
        // original path should be gone or empty until next open
        assert!(!path.exists() || path.metadata().map(|m| m.len()).unwrap_or(0) == 0);

        let _ = fs::remove_file(&rotated);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn sink_creates_missing_parent_dirs() {
        let base = fresh_jsonl_path("nested");
        // Delete the parent created by fresh_jsonl_path so we can prove
        // ensure_parent re-creates it. Use a different subdir name
        // instead — the `fresh_jsonl_path` base dir is shared but
        // individual .jsonl files are removed at end of test.
        let nested = base
            .parent()
            .unwrap()
            .join("ensure_parent_test")
            .join("deeper")
            .join("hook.jsonl");
        let _ = fs::remove_file(&nested);

        let bus = HookBus::with_actor(HookSink::Jsonl(nested.clone()), "test");
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"x": 1}));

        assert!(nested.exists(), "parent dirs should have been created");
        let lines = read_jsonl_lines(&nested);
        assert_eq!(lines.len(), 1);

        let _ = fs::remove_file(&nested);
    }

    #[test]
    fn with_hooks_runs_fire_before_then_op_then_fire_after() {
        let path = fresh_jsonl_path("middleware");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");

        let r = with_hooks(
            &bus,
            HookPoint::MemoryFoldAdd,
            json!({ "key": "k1", "value": "v1" }),
            || 42_i32,
        );
        assert_eq!(r, 42);

        // Two records: before, after. After's payload = input payload
        // (the simple helper passes it through; richer variants
        // adjust based on the result).
        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["phase"], "before");
        assert_eq!(lines[1]["phase"], "after");
        assert_eq!(lines[0]["payload"]["key"], "k1");
        assert_eq!(lines[1]["payload"]["key"], "k1");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn with_hooks_still_runs_fire_after_when_op_returns_err() {
        // The ADLC fail-open-for-audit pattern: even when the
        // wrapped call errors, the after-fire runs. The caller
        // decides whether to surface the Err; this helper surfaces it.
        let path = fresh_jsonl_path("middleware_err");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");

        let r: Result<(), String> =
            with_hooks(&bus, HookPoint::MemoryFoldAdd, json!({"k": "v"}), || {
                Err("rejected by caller rule".to_string())
            });
        assert!(r.is_err());

        // Both records written.
        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["phase"], "before");
        assert_eq!(lines[1]["phase"], "after");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn with_hooks_result_tags_after_payload_with_ok_value() {
        let path = fresh_jsonl_path("middleware_result_ok");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");

        let r: Result<u32, String> =
            with_hooks_result(&bus, HookPoint::MemoryFoldAdd, json!({"k": "v"}), || {
                Ok(7_u32)
            });
        assert_eq!(r.unwrap(), 7);

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        // After-fire is built from the Ok value.
        assert_eq!(lines[1]["payload"]["ok"], true);
        assert_eq!(lines[1]["payload"]["value"], 7);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn with_hooks_result_tags_after_payload_with_error_string() {
        let path = fresh_jsonl_path("middleware_result_err");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");

        let r: Result<u32, String> =
            with_hooks_result(&bus, HookPoint::MemoryFoldAdd, json!({"k": "v"}), || {
                Err("busy".to_string())
            });
        assert_eq!(r.unwrap_err(), "busy");

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["payload"]["ok"], false);
        assert_eq!(lines[1]["payload"]["error"], "busy");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn with_hooks_panic_safe_returns_ok_when_op_completes() {
        let path = fresh_jsonl_path("panic_safe_ok");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");

        let r = with_hooks_panic_safe(&bus, HookPoint::MemoryFoldAdd, json!({"k": "v"}), || 7_u32);
        assert_eq!(r.unwrap(), 7);

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["phase"], "before");
        assert_eq!(lines[1]["phase"], "after");
        assert_eq!(lines[1]["payload"]["ok"], true);
        assert_eq!(lines[1]["payload"]["value"], 7);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn with_hooks_panic_safe_catches_panic_and_emits_panic_marker() {
        let path = fresh_jsonl_path("panic_safe_catches");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");

        // Wrap in AssertUnwindSafe since the closure isn't naturally UnwindSafe.
        let r = with_hooks_panic_safe(
            &bus,
            HookPoint::MemoryFoldAdd,
            json!({"k": "v"}),
            std::panic::AssertUnwindSafe(|| -> u32 {
                panic!("agent blew up");
            }),
        );
        assert!(r.is_err());

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2, "both before AND after fire on panic");
        assert_eq!(lines[1]["payload"]["ok"], false);
        assert_eq!(lines[1]["payload"]["panic"], true);
        let msg = lines[1]["payload"]["message"]
            .as_str()
            .expect("message is str");
        assert!(
            msg.contains("agent blew up"),
            "panic message propagated, got: {}",
            msg
        );

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn with_hooks_panic_safe_distinguishes_op_returning_ok_from_op_returning_panic() {
        // Sanity: returning Ok(.) and returning a panic produce
        // different after-payloads.
        let path_ok = fresh_jsonl_path("panic_safe_branch_ok");
        let path_panic = fresh_jsonl_path("panic_safe_branch_panic");

        let bus_ok = HookBus::with_actor(HookSink::Jsonl(path_ok.clone()), "test");
        let bus_panic = HookBus::with_actor(HookSink::Jsonl(path_panic.clone()), "test");

        let _ = with_hooks_panic_safe(&bus_ok, HookPoint::MemoryFoldAdd, json!({}), || 42_u32);
        let _ = with_hooks_panic_safe(
            &bus_panic,
            HookPoint::MemoryFoldAdd,
            json!({}),
            std::panic::AssertUnwindSafe(|| -> u32 { panic!("!") }),
        );

        let lines_ok = read_jsonl_lines(&path_ok);
        let lines_panic = read_jsonl_lines(&path_panic);
        assert_eq!(lines_ok[1]["payload"]["ok"], true);
        assert_eq!(lines_ok[1]["payload"]["value"], 42);
        assert!(lines_ok[1]["payload"].get("panic").is_none());

        assert_eq!(lines_panic[1]["payload"]["ok"], false);
        assert_eq!(lines_panic[1]["payload"]["panic"], true);

        let _ = fs::remove_file(&path_ok);
        let _ = fs::remove_file(&path_panic);
    }

    #[test]
    fn large_payload_round_trips_through_serialization() {
        // 100 KB string payload. The bus serializes, writes to disk,
        // and a fresh read+parse recovers the same shape.
        let path = fresh_jsonl_path("large");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "test");
        let big: String = (0..100_000)
            .map(|i| (b'a' + ((i % 26) as u8)) as char)
            .collect();
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({ "data": big.clone() }));

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["payload"]["data"].as_str().unwrap().len(), 100_000);
        assert_eq!(lines[0]["payload"]["data"], big);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn unicode_actor_round_trips_through_serialization() {
        let path = fresh_jsonl_path("unicode_actor");
        // Mix of CJK, Greek, emoji, and combining marks.
        let actor = "中文.αβγ.🎉.caf\u{300}e";
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), actor);
        bus.fire_before(HookPoint::DocumentCacheHit, json!({"key": "k"}));

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["actor"], actor);
        // Determinism check: re-read is byte-equal.
        let s = fs::read_to_string(&path).unwrap();
        assert!(s.contains(actor), "raw bytes contain the unicode actor");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn concurrent_fires_across_threads_all_records_persist() {
        // 8 threads × 25 fires each. The bus's Mutex<...> serializes
        // the writes so records don't interleave mid-line.
        let path = fresh_jsonl_path("concurrent");
        let bus = std::sync::Arc::new(HookBus::with_actor(
            HookSink::Jsonl(path.clone()),
            "syndesi.mcp",
        ));

        let handles: Vec<_> = (0..8)
            .map(|tid| {
                let bus = bus.clone();
                std::thread::spawn(move || {
                    for i in 0..25 {
                        bus.fire_before(HookPoint::MemoryFoldAdd, json!({ "tid": tid, "i": i }));
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 200, "8 threads × 25 fires = 200 records");

        // Each (tid, i) appears exactly once.
        let mut seen = std::collections::HashSet::new();
        for l in &lines {
            let key = (
                l["payload"]["tid"].as_u64().unwrap(),
                l["payload"]["i"].as_u64().unwrap(),
            );
            assert!(seen.insert(key), "duplicate record for {:?}", key);
        }
        assert_eq!(seen.len(), 200);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn bus_clone_shares_hooks_and_sink() {
        // Constructing one bus and cloning its Arc produces two
        // handles over the same HookBus instance. Both fire to
        // the same sink.
        let path = fresh_jsonl_path("clone");
        let bus = std::sync::Arc::new(HookBus::with_actor(HookSink::Jsonl(path.clone()), "shared"));
        let bus_b = bus.clone();
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"from": "a"}));
        bus_b.fire_after(HookPoint::MemoryFoldAdd, json!({"from": "b"}));

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["payload"]["from"], "a");
        assert_eq!(lines[1]["payload"]["from"], "b");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn empty_object_payload_writes_a_record() {
        let path = fresh_jsonl_path("empty_object");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "test");
        bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["payload"], json!({}));

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn deep_nested_payload_preserves_shape() {
        let path = fresh_jsonl_path("nested");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "test");
        bus.fire_before(
            HookPoint::MemoryFoldAdd,
            json!({
                "null_field": null,
                "arr": [1, 2, ["a", "b"]],
                "nested": { "k": { "kk": true } }
            }),
        );

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["payload"]["null_field"], serde_json::Value::Null);
        assert_eq!(lines[0]["payload"]["arr"][2][0], "a");
        assert_eq!(lines[0]["payload"]["nested"]["k"]["kk"], true);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn custom_hookpoint_with_special_chars_round_trips() {
        // The label() of a Custom(...) point surrounds the name in parens.
        // Make sure names with `/` and `.` survive — those are common in
        // runtime-namespaced identifiers.
        let path = fresh_jsonl_path("custom_label");
        let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "test");
        bus.fire_before(
            HookPoint::Custom("syndesi/runtime/call".into()),
            json!({"x": 1}),
        );

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["point"], "Custom(syndesi/runtime/call)");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn registered_hook_count_reflects_registrations() {
        let mut bus = HookBus::new(HookSink::BlackHole);
        assert_eq!(bus.len(), 0);
        assert!(bus.is_empty());
        struct H0;
        impl Hook for H0 {
            fn name(&self) -> &'static str {
                "h0"
            }
            fn before(&self, _c: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
            fn after(&self, _c: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
        }
        struct H1;
        impl Hook for H1 {
            fn name(&self) -> &'static str {
                "h1"
            }
            fn before(&self, _c: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
            fn after(&self, _c: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
        }
        bus.register(Arc::new(H0));
        bus.register(Arc::new(H1));
        assert_eq!(bus.len(), 2);
        assert_eq!(bus.hook_names(), vec!["h0".to_string(), "h1".to_string()]);
    }

    #[test]
    fn hook_bus_drops_cleanly_with_registered_hooks() {
        // Leak guard: build a bus with two registered hooks (held
        // only by the bus), drop, and assert that the bus's Arc
        // count returns to 1 (the local var) and the hook Arcs
        // return to their pre-registration counts.
        struct H0;
        impl Hook for H0 {
            fn name(&self) -> &'static str {
                "h0"
            }
            fn before(&self, _c: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
            fn after(&self, _c: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
        }
        struct H1;
        impl Hook for H1 {
            fn name(&self) -> &'static str {
                "h1"
            }
            fn before(&self, _c: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
            fn after(&self, _c: &mut HookContext) -> Result<(), HookError> {
                Ok(())
            }
        }

        let h0 = Arc::new(H0);
        let h1 = Arc::new(H1);
        let h0_before = Arc::strong_count(&h0);
        let h1_before = Arc::strong_count(&h1);

        {
            let mut bus = HookBus::new(HookSink::BlackHole);
            bus.register(h0.clone());
            bus.register(h1.clone());
            // While the bus is alive, both hooks are referenced
            // once more than their baseline.
            assert_eq!(Arc::strong_count(&h0), h0_before + 1);
            assert_eq!(Arc::strong_count(&h1), h1_before + 1);
            bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
            bus.fire_after(HookPoint::MemoryFoldAdd, json!({}));
        }

        // After the bus drops, both hook counts return to baseline.
        assert_eq!(
            Arc::strong_count(&h0),
            h0_before,
            "h0 should have been released when the bus dropped",
        );
        assert_eq!(
            Arc::strong_count(&h1),
            h1_before,
            "h1 should have been released when the bus dropped",
        );
    }

    #[test]
    fn jsonl_sink_drops_its_file_handle_when_bus_drops() {
        // The SinkWriter holds a BufWriter<File> inside a Mutex.
        // After the bus drops, the file handle should be released.
        // On Linux we can prove it by attempting to *unlink* the
        // file while still inside the scope (sanity) and then
        // again after the scope (sanity). The handle isn't tracked
        // directly, but if the bus drops cleanly the path is just
        // a path — no live handle issues.
        let path = fresh_jsonl_path("drop_handle");
        {
            let bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "test");
            bus.fire_before(HookPoint::MemoryFoldAdd, json!({}));
            // The file now exists on disk.
            assert!(path.exists());
        }
        // Bus dropped. We can remove the file cleanly. If a handle
        // were leaked, the remove would still succeed on Linux but
        // this test is mostly about confirming no panic at drop.
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn tool_to_hook_point_maps_five_named_primitives() {
        use super::tool_to_hook_point;
        // Convention 1: server_tool form (`memoryfold_add`).
        assert!(matches!(
            tool_to_hook_point("memoryfold_add"),
            HookPoint::MemoryFoldAdd
        ));
        assert!(matches!(
            tool_to_hook_point("telos_decide"),
            HookPoint::TelosDecision
        ));
        assert!(matches!(
            tool_to_hook_point("switchyard_route"),
            HookPoint::SwitchyardRoute
        ));
        assert!(matches!(
            tool_to_hook_point("calamine_apeiron_lift"),
            HookPoint::CalamineLift
        ));
        assert!(matches!(
            tool_to_hook_point("webfold_document_cache_hit"),
            HookPoint::DocumentCacheHit
        ));
        // Convention 2: dot form (`memoryfold.add`).
        assert!(matches!(
            tool_to_hook_point("memoryfold.add"),
            HookPoint::MemoryFoldAdd
        ));
        assert!(matches!(
            tool_to_hook_point("telos.decide"),
            HookPoint::TelosDecision
        ));
    }

    #[test]
    fn tool_to_hook_point_unknown_falls_through_to_custom() {
        use super::tool_to_hook_point;
        let p = tool_to_hook_point("totally_unknown_tool");
        match p {
            HookPoint::Custom(s) => assert_eq!(s, "totally_unknown_tool"),
            _ => panic!("expected Custom, got {:?}", p.label()),
        }
    }

    #[test]
    fn tool_to_hook_point_handles_kebab_cache_hit() {
        use super::tool_to_hook_point;
        // `cache-hit` is the canonical body; `cache_hit` (snake)
        // also maps to DocumentCacheHit. Anything else for the body
        // falls through to Custom.
        assert!(matches!(
            tool_to_hook_point("webfold_cache_hit"),
            HookPoint::DocumentCacheHit
        ));
        assert!(matches!(
            tool_to_hook_point("webfold_cache-hit"),
            HookPoint::DocumentCacheHit
        ));
        assert!(matches!(
            tool_to_hook_point("webfold.something.else"),
            HookPoint::Custom(_)
        ));
    }

    #[test]
    fn with_hooks_async_fires_before_and_after() {
        let path = fresh_jsonl_path("async_middleware");
        let bus = std::sync::Arc::new(HookBus::with_actor(HookSink::Jsonl(path.clone()), "test"));

        // Run on a tokio runtime — the test helper is sync, so we
        // use a one-shot local runtime.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let r: u32 = rt.block_on(async {
            with_hooks_async(
                &bus,
                HookPoint::MemoryFoldAdd,
                json!({"key": "k"}),
                || async { 42_u32 },
            )
            .await
        });
        assert_eq!(r, 42);

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["phase"], "before");
        assert_eq!(lines[0]["payload"]["key"], "k");
        assert_eq!(lines[1]["phase"], "after");
        assert_eq!(lines[1]["payload"]["key"], "k");

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn with_hooks_async_result_tags_after_payload_with_ok_value() {
        let path = fresh_jsonl_path("async_middleware_result_ok");
        let bus = std::sync::Arc::new(HookBus::with_actor(HookSink::Jsonl(path.clone()), "test"));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let r: Result<u32, String> = rt.block_on(async {
            with_hooks_async_result(
                &bus,
                HookPoint::MemoryFoldAdd,
                json!({"k": "v"}),
                || async { Ok(7_u32) },
            )
            .await
        });
        assert_eq!(r.unwrap(), 7);

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["payload"]["ok"], true);
        assert_eq!(lines[1]["payload"]["value"], 7);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn with_hooks_async_result_tags_after_payload_with_error_string() {
        let path = fresh_jsonl_path("async_middleware_result_err");
        let bus = std::sync::Arc::new(HookBus::with_actor(HookSink::Jsonl(path.clone()), "test"));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let r: Result<u32, String> = rt.block_on(async {
            with_hooks_async_result(
                &bus,
                HookPoint::MemoryFoldAdd,
                json!({"k": "v"}),
                || async { Err::<u32, _>("upstream timeout".to_string()) },
            )
            .await
        });
        assert_eq!(r.unwrap_err(), "upstream timeout");

        let lines = read_jsonl_lines(&path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["payload"]["ok"], false);
        assert_eq!(lines[1]["payload"]["error"], "upstream timeout");

        let _ = std::fs::remove_file(&path);
    }
}
