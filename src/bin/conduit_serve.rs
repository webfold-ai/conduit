//! conduit_serve — one stdio MCP front that federates the local MCP servers
//! named in a config file and adds native, read-only context tools.
//!
//! Register this single binary in Claude Code instead of each server. It
//! speaks newline-delimited JSON-RPC 2.0 over stdio (`initialize`,
//! `notifications/initialized`, `ping`, `tools/list`, `tools/call`) and reuses
//! `conduit::federation` for the upstream config type, spawning, catalog and
//! dispatch. Config: `$CONDUIT_FEDERATION_CONFIG` or
//! `~/.config/conduit/federation.json` (see `docs/federation.example.json`).
//!
//! Startup never blocks the client: `initialize` is answered at once,
//! upstreams start in the background with a 5 s limit each, and the first
//! `tools/list` waits at most 3 s for the ones still starting. A dead or hung
//! upstream is reported by `conduit_status` and never takes the front down.
//! stdout carries protocol only; diagnostics go to stderr.
//!
//! No network, no tokens, no model. Upstreams get only the environment the
//! config gives them (plus this process's own environment, as any child does).

use conduit::client::{McpError, StderrMode};
use conduit::federation::{
    build_catalog, call_federated_raw, spawn_upstreams_with_stderr, CatalogEntry, McpConfig,
    Upstream,
};
use conduit::serve::{
    config_path, load_config, resolve_cwd, rules_for, RulesEnv, AGENTS_HEAD_LINES,
    MEMORY_MATCH_LIMIT,
};
use futures_util::FutureExt;
use hashtrinity::Table;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::io::{BufRead, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::task::JoinSet;
use tokio::time::timeout;

/// Spawn + initialize + list tools, per upstream, unless the config sets
/// `timeout_ms` for that server.
const INIT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the very first `tools/list` waits for upstreams still starting.
const FIRST_LIST_WAIT: Duration = Duration::from_secs(3);
/// One federated `tools/call`, including the wait for the upstream's turn.
const CALL_TIMEOUT: Duration = Duration::from_secs(120);
/// At stdin EOF, how long in-flight requests get to finish.
const EOF_DRAIN: Duration = Duration::from_secs(10);

const DEFAULT_PROTOCOL: &str = "2024-11-05";

/// Claude Code caps a tool name at 64 chars *including* its `mcp__<server>__`
/// prefix. Registered as `conduit` that prefix is 14 chars, leaving 50 for the
/// name this front advertises. Longer federated names are not advertised and
/// are listed by `conduit_status` instead.
const MAX_TOOL_NAME_LEN: usize = 50;

/// A started upstream and the tools it advertised (entries index into a
/// one-element upstream slice, which is what `call_federated_raw` is handed).
struct Live {
    upstream: Mutex<Upstream>,
    catalog: Vec<CatalogEntry>,
    /// Prefixed names left out because they exceed `MAX_TOOL_NAME_LEN`.
    rejected: Vec<String>,
    /// Set when a request to this upstream was cancelled or its connection
    /// broke. `McpStdioClient` is not cancellation-safe (a cancelled read can
    /// leave a half-read line), so a dead client is never used again, even by
    /// calls that were already queued on its mutex.
    dead: AtomicBool,
}

enum SlotState {
    Pending,
    Ok(Arc<Live>),
    Failed(String),
}

struct Slot {
    name: String,
    state: StdMutex<SlotState>,
}

fn lock_state(slot: &Slot) -> MutexGuard<'_, SlotState> {
    slot.state.lock().unwrap_or_else(PoisonError::into_inner)
}

struct Hub {
    slots: Vec<Slot>,
    /// Number of upstreams still starting.
    pending: watch::Sender<usize>,
    first_list: AtomicBool,
    initialized: AtomicBool,
    /// Lines for the stdout writer; `None` stops it after the queue drains.
    out: mpsc::UnboundedSender<Option<String>>,
    config_path: String,
    config_status: String,
}

impl Hub {
    fn emit(&self, value: Value) {
        let _ = self.out.send(Some(value.to_string()));
    }

    /// Tell the client the tool list changed, once it has finished the
    /// handshake (an upstream that finishes starting after the first
    /// `tools/list` would otherwise stay invisible).
    fn list_changed(&self) {
        if self.initialized.load(Ordering::SeqCst) {
            self.emit(json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}));
        }
    }

    fn fail(&self, idx: usize, reason: String) {
        *lock_state(&self.slots[idx]) = SlotState::Failed(reason);
        self.list_changed();
    }
}

fn rpc_ok(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn rpc_err(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message.into()}})
}

fn tool_result(text: String, is_error: bool) -> Value {
    json!({"content": [{"type": "text", "text": text}], "isError": is_error})
}

fn native_tools() -> Vec<Value> {
    vec![
        json!({
            "name": "rules_for",
            "description": format!(
                "Read-only context for a working directory: the nearest AGENTS.md and CLAUDE.md \
                 found walking up from cwd (stopping at $HOME), the first {AGENTS_HEAD_LINES} lines \
                 of that AGENTS.md, the standing-rule lines of ~/.claude/hooks/specs/KB-INDEX.md, \
                 and up to {MEMORY_MATCH_LIMIT} memory-index lines that mention the repo name \
                 (basename of the git root, else of the directory holding the instruction file, \
                 else of cwd)."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "cwd": {
                        "type": "string",
                        "description": "Directory to inspect; defaults to this server's working directory."
                    }
                }
            }
        }),
        json!({
            "name": "conduit_status",
            "description": "Federation health: for each configured upstream its name, state \
                (ok, failed or pending), the reason when not ok, and its tool count.",
            "inputSchema": {"type": "object", "properties": {}}
        }),
    ]
}

/// Start one upstream with the init limit and record the outcome. Reuses
/// `spawn_upstreams` / `build_catalog` on a one-entry table; on timeout the
/// future (and with it the child, `kill_on_drop`) is dropped.
async fn start_one(hub: Arc<Hub>, idx: usize, cfg: McpConfig) {
    let name = hub.slots[idx].name.clone();
    let limit = match &cfg {
        McpConfig::Local(l) => l.timeout.map(Duration::from_millis),
        McpConfig::Remote(_) => None,
    }
    .unwrap_or(INIT_TIMEOUT);
    let mut table = Table::new();
    table.insert(name, cfg);
    let started = timeout(limit, async {
        let (mut upstreams, skipped) =
            spawn_upstreams_with_stderr(&table, StderrMode::Inherit).await;
        let Some(mut up) = upstreams.pop() else {
            return Err(if skipped.is_empty() {
                "upstream did not start".to_string()
            } else {
                skipped.join("; ")
            });
        };
        let mut catalog = build_catalog(std::slice::from_mut(&mut up)).await;
        let mut rejected = Vec::new();
        catalog.retain(|e| {
            let fits = e.prefixed_name.len() <= MAX_TOOL_NAME_LEN;
            if !fits {
                rejected.push(e.prefixed_name.clone());
            }
            fits
        });
        Ok(Live {
            upstream: Mutex::new(up),
            catalog,
            rejected,
            dead: AtomicBool::new(false),
        })
    })
    .await;
    let state = match started {
        Ok(Ok(live)) => SlotState::Ok(Arc::new(live)),
        Ok(Err(reason)) => SlotState::Failed(reason),
        Err(_) => SlotState::Failed(format!(
            "no answer within the {}ms init limit",
            limit.as_millis()
        )),
    };
    let ok = matches!(state, SlotState::Ok(_));
    *lock_state(&hub.slots[idx]) = state;
    hub.pending.send_modify(|n| *n = n.saturating_sub(1));
    if ok {
        hub.list_changed();
    }
}

fn status_json(hub: &Hub) -> Value {
    let servers: Vec<Value> = hub
        .slots
        .iter()
        .map(|slot| match &*lock_state(slot) {
            SlotState::Pending => json!({
                "name": slot.name, "state": "pending",
                "reason": "still starting",
                "tools": 0
            }),
            SlotState::Ok(live) if live.rejected.is_empty() => json!({
                "name": slot.name, "state": "ok", "reason": null, "tools": live.catalog.len()
            }),
            SlotState::Ok(live) => json!({
                "name": slot.name, "state": "ok",
                "reason": format!(
                    "{} tool name(s) not advertised: longer than {MAX_TOOL_NAME_LEN} chars \
                     (Claude Code's 64-char limit includes the mcp__<server>__ prefix)",
                    live.rejected.len()
                ),
                "tools": live.catalog.len(),
                "rejected_tools": live.rejected,
            }),
            SlotState::Failed(reason) => json!({
                "name": slot.name, "state": "failed", "reason": reason, "tools": 0
            }),
        })
        .collect();
    json!({
        "config": {"path": hub.config_path, "status": hub.config_status},
        "servers": servers
    })
}

async fn tools_list(hub: &Hub, id: Value) -> Value {
    if hub.first_list.swap(false, Ordering::SeqCst) {
        let mut rx = hub.pending.subscribe();
        let _ = timeout(FIRST_LIST_WAIT, async {
            rx.wait_for(|n| *n == 0).await.map(|_| ())
        })
        .await;
    }
    let mut tools = native_tools();
    let mut seen: HashSet<String> = tools
        .iter()
        .filter_map(|t| t["name"].as_str().map(str::to_owned))
        .collect();
    for slot in &hub.slots {
        if let SlotState::Ok(live) = &*lock_state(slot) {
            for e in &live.catalog {
                // Native names win, then the first server to claim a name.
                if seen.insert(e.prefixed_name.clone()) {
                    tools.push(json!({
                        "name": e.prefixed_name,
                        "description": e.tool.description,
                        "inputSchema": e.tool.input_schema,
                    }));
                }
            }
        }
    }
    rpc_ok(id, json!({"tools": tools}))
}

async fn tools_call(hub: &Hub, id: Value, params: Value) -> Value {
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return rpc_err(id, -32602, "tools/call: missing tool name");
    };
    let args = params
        .get("arguments")
        .filter(|a| !a.is_null())
        .cloned()
        .unwrap_or_else(|| json!({}));

    match name {
        "rules_for" => {
            let env = RulesEnv::from_process_env();
            let cwd = resolve_cwd(args.get("cwd").and_then(Value::as_str), &env);
            let text = tokio::task::spawn_blocking(move || rules_for(&cwd, &env)).await;
            match text {
                Ok(text) => rpc_ok(id, tool_result(text, false)),
                Err(e) => rpc_ok(id, tool_result(format!("rules_for failed: {e}"), true)),
            }
        }
        "conduit_status" => {
            let text = serde_json::to_string_pretty(&status_json(hub)).unwrap_or_default();
            rpc_ok(id, tool_result(text, false))
        }
        _ => federated_call(hub, id, name, args).await,
    }
}

async fn federated_call(hub: &Hub, id: Value, name: &str, args: Value) -> Value {
    let found = hub
        .slots
        .iter()
        .enumerate()
        .find_map(|(idx, slot)| match &*lock_state(slot) {
            SlotState::Ok(live) if live.catalog.iter().any(|e| e.prefixed_name == name) => {
                Some((idx, live.clone()))
            }
            _ => None,
        });
    let Some((idx, live)) = found else {
        let starting = *hub.pending.borrow();
        let hint = if starting > 0 {
            format!(" ({starting} upstream(s) still starting; see conduit_status)")
        } else {
            String::new()
        };
        return rpc_err(id, -32602, format!("unknown tool: {name}{hint}"));
    };

    let call = timeout(CALL_TIMEOUT, async {
        let mut guard = live.upstream.lock().await;
        if live.dead.load(Ordering::SeqCst) {
            return Some(Err(McpError::Protocol(
                "upstream unavailable after an earlier failure; see conduit_status".to_string(),
            )));
        }
        call_federated_raw(&live.catalog, std::slice::from_mut(&mut *guard), name, args).await
    })
    .await;

    match call {
        // The upstream's own `result` (content, isError, structuredContent)
        // is relayed unchanged.
        Ok(Some(Ok(result))) => rpc_ok(id, result),
        // A JSON-RPC error from the upstream keeps its code and message.
        Ok(Some(Err(McpError::Rpc(raw)))) => {
            let upstream_err: Option<Value> = serde_json::from_str(&raw).ok();
            let code = upstream_err
                .as_ref()
                .and_then(|e| e["code"].as_i64())
                .unwrap_or(-32603);
            let message = upstream_err
                .as_ref()
                .and_then(|e| e["message"].as_str().map(str::to_owned))
                .unwrap_or(raw);
            rpc_err(id, code, message)
        }
        Ok(Some(Err(e))) => {
            if matches!(e, McpError::Closed | McpError::Io(_)) {
                live.dead.store(true, Ordering::SeqCst);
                hub.fail(idx, format!("upstream connection lost: {e}"));
            }
            rpc_ok(id, tool_result(e.to_string(), true))
        }
        // Looked up above under the same catalog, so this is not expected.
        Ok(None) => rpc_err(id, -32602, format!("unknown tool: {name}")),
        Err(_) => {
            let reason = format!(
                "tool call timed out after {}s; upstream dropped",
                CALL_TIMEOUT.as_secs()
            );
            live.dead.store(true, Ordering::SeqCst);
            hub.fail(idx, reason.clone());
            rpc_ok(id, tool_result(reason, true))
        }
    }
}

/// Answer one JSON-RPC message; `None` for notifications and stray responses.
async fn handle(hub: &Hub, msg: Value) -> Option<Value> {
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let Some(id) = msg.get("id").cloned() else {
        if method == "notifications/initialized" {
            hub.initialized.store(true, Ordering::SeqCst);
        }
        return None;
    };
    if method.is_empty() {
        return None; // a response to something we never asked
    }
    let params = msg.get("params").cloned().unwrap_or(Value::Null);
    Some(match method {
        "initialize" => {
            let version = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or(DEFAULT_PROTOCOL);
            rpc_ok(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {"listChanged": true}},
                    "serverInfo": {"name": "conduit-serve", "version": env!("CARGO_PKG_VERSION")},
                }),
            )
        }
        "ping" => rpc_ok(id, json!({})),
        "tools/list" => tools_list(hub, id).await,
        "tools/call" => tools_call(hub, id, params).await,
        other => rpc_err(id, -32601, format!("method not found: {other}")),
    })
}

#[tokio::main]
async fn main() {
    let loaded = load_config(&config_path());
    eprintln!(
        "conduit_serve: config {} ({}), {} server(s)",
        loaded.path.display(),
        loaded.status,
        loaded.servers.len()
    );

    let mut slots = Vec::new();
    let mut to_start = Vec::new();
    for (name, entry) in loaded.servers {
        match entry {
            Err(reason) => slots.push(Slot {
                name,
                state: StdMutex::new(SlotState::Failed(reason)),
            }),
            // Disabled in config: off, not failed, not listed.
            Ok(McpConfig::Local(l)) if !l.enabled => {}
            Ok(cfg) => {
                to_start.push((slots.len(), cfg));
                slots.push(Slot {
                    name,
                    state: StdMutex::new(SlotState::Pending),
                });
            }
        }
    }

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Option<String>>();
    // One writer owns stdout, so lines from concurrent requests never
    // interleave. Plain std I/O on a blocking task: no tokio stdio feature needed.
    let writer = tokio::task::spawn_blocking(move || {
        let mut stdout = std::io::stdout().lock();
        while let Some(Some(line)) = out_rx.blocking_recv() {
            let wrote = writeln!(stdout, "{line}").and_then(|()| stdout.flush());
            if wrote.is_err() {
                break; // the client is gone
            }
        }
    });

    let hub = Arc::new(Hub {
        slots,
        pending: watch::channel(to_start.len()).0,
        first_list: AtomicBool::new(true),
        initialized: AtomicBool::new(false),
        out: out_tx,
        config_path: loaded.path.display().to_string(),
        config_status: loaded.status,
    });

    let mut startup = JoinSet::new();
    for (idx, cfg) in to_start {
        startup.spawn(start_one(hub.clone(), idx, cfg));
    }

    // stdin is read on its own thread and forwarded line by line.
    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });
    let mut inflight: JoinSet<()> = JoinSet::new();
    while let Some(line) = line_rx.recv().await {
        while let Some(Some(_)) = inflight.join_next().now_or_never() {}
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<Value>(line) {
            Ok(msg) if msg.is_object() => {
                let hub = hub.clone();
                inflight.spawn(async move {
                    let id = msg.get("id").cloned();
                    // A panic while handling one request must not take the
                    // front down: answer that request with an error instead.
                    let worker = {
                        let hub = hub.clone();
                        tokio::spawn(async move { handle(&hub, msg).await })
                    };
                    match worker.await {
                        Ok(Some(resp)) => hub.emit(resp),
                        Ok(None) => {}
                        Err(_) => {
                            if let Some(id) = id {
                                hub.emit(rpc_err(id, -32603, "internal error"));
                            }
                        }
                    }
                });
            }
            Ok(_) => hub.emit(rpc_err(Value::Null, -32600, "invalid request")),
            Err(e) => hub.emit(rpc_err(Value::Null, -32700, format!("parse error: {e}"))),
        }
    }

    // stdin closed: let in-flight requests finish briefly, then stop everything
    // and drop the upstreams (their children are killed on drop).
    let _ = timeout(EOF_DRAIN, async {
        while inflight.join_next().await.is_some() {}
    })
    .await;
    inflight.shutdown().await;
    startup.shutdown().await;
    for slot in &hub.slots {
        *lock_state(slot) = SlotState::Failed("shutdown".to_string());
    }
    let _ = hub.out.send(None);
    let _ = writer.await;
}
