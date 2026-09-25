//! `audit_log` — an append-only JSONL audit-logger hook that writes
//! one line per fired hook to `/var/log/conduit/hooks.jsonl`
//! (or `$CONDUIT_HOOK_LOG` if set). Rotates at 100 MB.
//!
//! This is a *separate* `Hook` impl, layered on top of the bus's own
//! sink. The bus's sink is the default wiring (`HookSink::Jsonl` on
//! `HookBus::new` etc.); this hook is the example for "how do I
//! write a third-party hook that maintains its own audit log?".
//! A deployment may run both (bus sink for ops tails, this hook for
//! a regulated compliance archive) — they're independent writers
//! to independent files.
//!
//! The line format is intentionally a subset of the bus's own
//! `HookRecord`: `phase`, `point`, `actor`, `ts_unix_ms`, `payload`.
//! See `docs/HOOKS.md` §"Audit-log format" for the contract.

use crate::hooks::{Hook, HookContext, HookError};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::Mutex;

/// Default audit-log path. Linux conventional; overridable via
/// `CONDUIT_HOOK_LOG`.
pub const DEFAULT_AUDIT_LOG_PATH: &str = "/var/log/conduit/hooks.jsonl";

/// 100 MB single-rotation threshold. Companion to the one in
/// `hooks.rs::HOOK_LOG_ROTATE_BYTES` — kept identical on purpose.
const ROTATE_BYTES: u64 = 100 * 1024 * 1024;

/// Resolve the audit-log path. `$CONDUIT_HOOK_LOG` wins; else the
/// conventional `/var/log/conduit/hooks.jsonl`.
pub fn audit_log_path() -> PathBuf {
    if let Ok(p) = std::env::var("CONDUIT_HOOK_LOG") {
        return PathBuf::from(p);
    }
    PathBuf::from(DEFAULT_AUDIT_LOG_PATH)
}

/// Append-only JSONL audit-logger hook. Holds its own file handle
/// (mutex-protected) and rotates by size, independently of the
/// bus's own sink.
pub struct AuditLog {
    /// `None` ⇒ lazy-open on first write at `audit_log_path()`. Use
    /// `AuditLog::at(path)` to open eagerly at a chosen path (tests).
    inner: Mutex<Option<BufWriter<File>>>,
    /// Path used when `inner` is `None`. Captured at construction
    /// so the path-to-open stays stable across the env var
    /// (a later env-var change shouldn't redirect an already-running
    /// logger — surprising and risky).
    default_path: PathBuf,
}

impl Default for AuditLog {
    fn default() -> Self {
        Self::new()
    }
}

impl AuditLog {
    /// New audit logger that resolves its path lazily via
    /// `audit_log_path()`. The path is captured NOW so env-var
    /// changes after construction don't retarget it.
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(None),
            default_path: audit_log_path(),
        }
    }

    /// New audit logger that opens eagerly at `path`. For tests
    /// pointing at a tempdir without manipulating the env.
    pub fn at(path: PathBuf) -> Self {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
        }
        Self {
            inner: Mutex::new(Some(open_at(&path))),
            default_path: path,
        }
    }

    /// Capture the current path. Test helper.
    pub fn path(&self) -> &PathBuf {
        &self.default_path
    }

    /// Take a fresh open of `default_path`. Caller puts the result
    /// into `self.inner` under the mutex.
    fn open_default(&self) -> std::io::Result<BufWriter<File>> {
        if let Some(parent) = self.default_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        Ok(open_at(&self.default_path))
    }

    fn write_record(&self, phase: &str, ctx: &HookContext) -> Result<(), HookError> {
        // Audit-log line shape — a deliberate subset of the bus's
        // `HookRecord`. Same five fields, no `hook_names`/`failed_hooks`
        // (audit consumers get those from the bus's own sink).
        let line = serde_json::json!({
            "phase": phase,
            "point": ctx.point.label(),
            "actor": ctx.actor,
            "ts_unix_ms": ctx.ts_unix_ms,
            "payload": &ctx.payload,
        });
        let s = serde_json::to_string(&line).map_err(|e| {
            HookError::new("audit_log", format!("serialise record: {}", e))
        })?;
        let line = format!("{}\n", s);

        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());

        // Lazy-open.
        if guard.is_none() {
            *guard = Some(
                self.open_default()
                    .map_err(|e| HookError::new("audit_log", format!("open: {}", e)))?,
            );
        }

        // Rotate if the file on disk has crossed the threshold.
        if let Ok(meta) = std::fs::metadata(&self.default_path) {
            if meta.len() >= ROTATE_BYTES {
                *guard = None;
                rotate(&self.default_path);
                *guard = Some(
                    self.open_default()
                        .map_err(|e| HookError::new("audit_log", format!("reopen: {}", e)))?,
                );
            }
        }

        let w = guard.as_mut().expect("just opened");
        w.write_all(line.as_bytes())
            .map_err(|e| HookError::new("audit_log", format!("write: {}", e)))?;
        w.flush()
            .map_err(|e| HookError::new("audit_log", format!("flush: {}", e)))?;
        Ok(())
    }
}

impl Hook for AuditLog {
    fn name(&self) -> &'static str {
        "audit_log"
    }
    fn before(&self, ctx: &mut HookContext) -> Result<(), HookError> {
        self.write_record("before", ctx)
    }
    fn after(&self, ctx: &mut HookContext) -> Result<(), HookError> {
        self.write_record("after", ctx)
    }
}

fn open_at(path: &PathBuf) -> BufWriter<File> {
    let f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("audit_log: open append");
    BufWriter::new(f)
}

fn rotate(path: &PathBuf) {
    let mut rotated = path.clone();
    if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
        rotated.set_file_name(format!("{}.1", name));
        let _ = std::fs::rename(path, rotated);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hooks::{HookBus, HookPoint, HookSink};
    use serde_json::json;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn temp_path(tag: &str) -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir()
            .join("conduit-hooks-audit-test")
            .join(format!("{}-{}-{}.jsonl", std::process::id(), n, tag))
    }

    #[test]
    fn writes_one_line_per_fired_hook_to_configured_path() {
        let path = temp_path("writes");
        let audit = AuditLog::at(path.clone());

        let mut bus = HookBus::with_actor(HookSink::BlackHole, "syndesi.mcp");
        bus.register(std::sync::Arc::new(audit));

        bus.fire_before(HookPoint::MemoryFoldAdd, json!({"key": "k"}));
        bus.fire_after(HookPoint::MemoryFoldAdd, json!({"ok": true}));

        let s = fs::read_to_string(&path).expect("read audit log");
        let lines: Vec<&str> = s.lines().filter(|l| !l.trim().is_empty()).collect();
        assert_eq!(lines.len(), 2, "two fired hooks → two audit lines");

        let r0: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        let r1: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(r0["phase"], "before");
        assert_eq!(r1["phase"], "after");
        assert_eq!(r0["point"], "MemoryFoldAdd");
        assert_eq!(r0["actor"], "syndesi.mcp");
        assert_eq!(r0["payload"]["key"], "k");
        assert_eq!(r1["payload"]["ok"], true);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn audit_log_resolves_conduit_hook_log_env_when_set() {
        let path = temp_path("env-set");
        std::env::set_var("CONDUIT_HOOK_LOG", &path);
        let got = audit_log_path();
        std::env::remove_var("CONDUIT_HOOK_LOG");
        assert_eq!(got, path);
    }

    #[test]
    fn audit_log_default_path_is_conventional_when_env_unset() {
        // The env-var may be set in CI for unrelated reasons; clear
        // before this assertion and restore after.
        let prior = std::env::var_os("CONDUIT_HOOK_LOG");
        std::env::remove_var("CONDUIT_HOOK_LOG");
        let got = audit_log_path();
        if let Some(p) = prior {
            std::env::set_var("CONDUIT_HOOK_LOG", p);
        }
        assert_eq!(got, PathBuf::from(DEFAULT_AUDIT_LOG_PATH));
    }
}
