//! The stdio MCP transport: the process/IO boundary behind [`super::McpCatalog`].
//!
//! One configured server is one child process. Framing is newline-delimited
//! JSON-RPC 2.0 (the MCP stdio transport): one message per line on the child's
//! stdin, one per line on its stdout, and nothing else is legal there — a line
//! that is not a JSON-RPC object ends the session as a protocol violation rather
//! than being skipped, because a server whose stdout this client cannot parse
//! cannot be reported on honestly.
//!
//! The lifecycle is the spec's order and nothing runs ahead of it:
//! spawn → `initialize` → `notifications/initialized` → `tools/list` →
//! `tools/call`. [`McpCatalog::connect_stdio`](super::McpCatalog::connect_stdio)
//! drives the first three; the funnel drives the last.
//!
//! **Boundaries this module owns.** Every one of them is a named trust edge in
//! `docs/TRUST.md` terms, and none is proved:
//!
//! - **Process spawn.** `command` is an arbitrary configured program. It is not
//!   the shell tool's `CodeAction::Bash`, so the shell sandbox transform does
//!   not wrap it, and it runs with this process's environment inherited. Only
//!   the child's *working directory* is constrained: it is the session work dir,
//!   or a path [`path_jail::resolve_within`](super::super::path_jail::resolve_within)
//!   accepted inside it.
//! - **Framing and deadlines.** One reader thread per child feeds a channel;
//!   every request waits under the server's `timeout_ms` and no longer, so a
//!   server that stops answering cannot hold the agent. Exceeding the deadline
//!   kills and reaps the child.
//! - **Reaping.** Only the direct child is killed and reaped. No
//!   all-descendants claim is made: a descendant that left the process group is
//!   not ours to kill, and the reader thread is detached at EOF rather than
//!   joined (a descendant holding the pipe open would park the join).
//! - **The server's stderr** is drained into a bounded tail so a server that
//!   logs cannot block on a full pipe, and so its last words can be quoted in a
//!   typed refusal. A refusal closes the session, and a close waits — bounded —
//!   for that drain to end, so quoting the tail is not a race with the thread
//!   that fills it.
//!
//! **Not in this module:** the HTTP/streamable-HTTP transport (that is
//! [`super::http`], the same three methods over POST), OAuth, and
//! resource/subscribe.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStderr, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{Content, McpTransport, RemoteTool, ServerInfo, ToolOutcome};

/// The MCP revision this client requests. The server answers with the revision
/// it negotiated, which is recorded in [`ServerInfo::protocol_version`] and not
/// enforced: the three methods issued below are unchanged across the revisions
/// this client speaks. Version enforcement is an open item, not a claim.
pub const PROTOCOL_VERSION: &str = "2025-06-18";

/// Header names the transport sets itself.
const RESERVED_HEADERS: [&str; 6] =
    ["content-type", "accept", "content-length", "host", "mcp-session-id", "mcp-protocol-version"];

/// The per-request deadline when a table does not set one.
pub const DEFAULT_TIMEOUT_MS: u64 = 10_000;

/// The ceiling on a configured deadline. A server that needs more than this is
/// refused at parse time rather than allowed to park the agent.
pub const MAX_TIMEOUT_MS: u64 = 600_000;

/// The largest single protocol line this client will buffer. A server's output
/// does not decide how much memory this process holds.
pub const MAX_LINE_BYTES: usize = 1 << 20;

/// The server-stderr tail kept for diagnosis.
pub const STDERR_TAIL_BYTES: usize = 8 * 1024;

/// The ceiling on the close path's wait for the stderr drain thread to reach
/// EOF. The child is reaped before the wait starts, so its last words are
/// already in the pipe and the wait ends as soon as the thread is scheduled;
/// this bound is what a descendant that inherited the stderr pipe and holds it
/// open can cost, and it is why the wait is not a join.
const STDERR_DRAIN_WAIT: Duration = Duration::from_millis(200);

/// The step the close path polls that wait with. One millisecond keeps the
/// wait's own cost below the granularity any caller of a dead server can
/// observe, and keeps a descendant-held pipe from costing a spinning thread.
const STDERR_DRAIN_POLL: Duration = Duration::from_millis(1);

/// Who this client says it is in `initialize`. One identity for both transports, so a caller names itself once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientIdentity {
    pub name: String,
    pub version: String,
}

impl Default for ClientIdentity {
    fn default() -> Self {
        Self { name: "conduit-mcp".into(), version: env!("CARGO_PKG_VERSION").into() }
    }
}

impl ClientIdentity {
    #[must_use]
    pub fn new(name: impl Into<String>, version: impl Into<String>) -> Self {
        Self { name: name.into(), version: version.into() }
    }
}

/// The `initialize` params both transports send. One definition, so the HTTP
/// transport cannot drift from the stdio one on the revision it asks for or the
/// client it announces.
pub(super) fn initialize_params(identity: &ClientIdentity) -> Value {
    json!({
        "protocolVersion": PROTOCOL_VERSION,
        "capabilities": {"tools": {}},
        "clientInfo": {"name": identity.name, "version": identity.version},
    })
}

/// The server's identity from an `initialize` result. A result missing any of
/// its three fields is a refusal: a server that did not say who it is has not
/// completed the handshake, whatever else it answered.
pub(super) fn parse_server_info(result: &Value) -> Result<ServerInfo, String> {
    let protocol_version = result
        .get("protocolVersion")
        .and_then(Value::as_str)
        .ok_or("mcp: the initialize result carries no \"protocolVersion\"")?
        .to_string();
    let server = result
        .get("serverInfo")
        .ok_or("mcp: the initialize result carries no \"serverInfo\"")?;
    let name = server
        .get("name")
        .and_then(Value::as_str)
        .ok_or("mcp: the serverInfo carries no \"name\"")?
        .to_string();
    let version = server
        .get("version")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    Ok(ServerInfo {
        name,
        version,
        protocol_version,
    })
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

/// One configured MCP server: the `[mcp_servers.<name>]` table.
///
/// The table declares one of two bindings, and exactly one. A `command` spawns
/// a local process and speaks newline-delimited JSON on its pipes
/// ([`StdioSession`]); a `url` binds a remote endpoint over HTTP
/// ([`super::http::HttpSession`]). Both register their tools under the same
/// `{name}_{tool}` namespace with the same schema checks, so what the transport
/// is does not change what the model is offered.
///
/// ```toml
/// [mcp_servers.fixture]
/// command = "python3"            # a stdio server: a program to spawn
/// args = ["-m", "fixture_mcp"]
/// timeout_ms = 5000
/// # env = { MCP_TOKEN = "…" }   # merged over the inherited environment
/// # cwd  = "subdir"             # resolved inside the session work dir
///
/// [mcp_servers.remote]
/// url = "https://mcp.example/v1" # a remote server: an endpoint to bind
/// token = "…"                    # sent as `Authorization: Bearer …`
/// timeout_ms = 5000
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StdioSpec {
    /// The table key. Also the namespace: its tools are offered as `{name}_{tool}`.
    /// Taken from the key, never from inside the table — so a `name =` line in a
    /// server's own table is an unknown key and is refused.
    #[serde(skip)]
    pub name: String,
    /// The program to spawn. Present → this server is a stdio server.
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    /// Extra environment entries, merged over the inherited environment.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// A working directory *inside* the session work dir. Absent → the work dir.
    #[serde(default)]
    pub cwd: Option<String>,
    /// The endpoint to bind. Present → this server is an HTTP server.
    pub url: Option<String>,
    /// The bearer token sent as `Authorization: Bearer <token>`, if any.
    #[serde(default)]
    pub token: Option<String>,
    /// Further request headers an HTTP server wants (an API key header, a tenant header), sent on every request. Names
    /// the protocol owns (`Content-Type`, `Accept`, `Content-Length`, `Host`, `Mcp-Session-Id`, `MCP-Protocol-Version`)
    /// are refused, and so is any name or value that is not a single plain header line (no CR or LF).
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// The per-request deadline in milliseconds.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

impl StdioSpec {
    /// Check a spec that was read from a config table. `name` must already be set from the table key.
    ///
    /// Exactly one of `command`/`url` decides the transport. A table carrying both names two mutually exclusive
    /// bindings and one carrying neither names none, so both are refused here: resolved by asking, never by guessing
    /// which of the two the author meant. A caller that reads its config from TOML (or anything else) deserialises
    /// into [`StdioSpec`], sets `name`, and calls this.
    ///
    /// # Errors
    /// The sentence naming the first rule the spec breaks, prefixed `mcp_servers.<name>:`.
    pub fn validate(&self) -> Result<(), String> {
        let name = self.name.as_str();
        match (self.command.is_some(), self.url.is_some()) {
            (true, true) => {
                return Err(format!(
                    "mcp_servers.{name}: \"command\" and \"url\" are mutually exclusive — one names the program to spawn, the other the endpoint to bind"
                ))
            }
            (false, false) => {
                return Err(format!(
                    "mcp_servers.{name}: exactly one of \"command\" (a program to spawn) or \"url\" (an endpoint to bind) MUST be present"
                ))
            }
            _ => {}
        }
        if self.command.as_deref().is_some_and(|c| c.trim().is_empty()) {
            return Err(format!("mcp_servers.{name}: \"command\" MUST name a program to spawn"));
        }
        if let Some(url) = self.url.as_deref() {
            if !url.starts_with("http://") && !url.starts_with("https://") {
                return Err(format!(
                    "mcp_servers.{name}: \"url\" MUST start with \"http://\" or \"https://\", got {url:?}"
                ));
            }
        }
        if self.token.as_deref().is_some_and(|t| t.trim().is_empty()) {
            return Err(format!(
                "mcp_servers.{name}: \"token\" MUST be non-empty when present — an empty bearer is not a credential"
            ));
        }
        for (header, value) in &self.headers {
            let token_char = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c);
            if header.is_empty() || !header.chars().all(token_char) {
                return Err(format!("mcp_servers.{name}: header name {header:?} is not a valid HTTP header name"));
            }
            if value.chars().any(|c| c == '\r' || c == '\n' || c == '\0') {
                return Err(format!(
                    "mcp_servers.{name}: the value of header {header:?} MUST be one plain line (no CR, LF or NUL)"
                ));
            }
            if RESERVED_HEADERS.contains(&header.to_ascii_lowercase().as_str()) {
                return Err(format!(
                    "mcp_servers.{name}: header {header:?} is set by the protocol and cannot be configured"
                ));
            }
            if self.command.is_some() {
                return Err(format!("mcp_servers.{name}: \"headers\" apply to a \"url\" server, not a \"command\" one"));
            }
        }
        if self.timeout_ms == 0 || self.timeout_ms > MAX_TIMEOUT_MS {
            return Err(format!(
                "mcp_servers.{name}: \"timeout_ms\" MUST be 1..={MAX_TIMEOUT_MS}, got {}",
                self.timeout_ms
            ));
        }
        Ok(())
    }

    /// The per-request deadline. `pub(super)` so the HTTP transport bounds its
    /// own request by the same configured number.
    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout_ms)
    }
}

/// One message read off the child's stdout, or the reason the stream ended.
enum ReaderMsg {
    Message(Value),
    /// A line that is not a JSON-RPC object. Fatal for the session: the framing
    /// can no longer be trusted.
    Protocol(String),
    /// The child's stdout reached EOF.
    Eof,
    /// `read(2)` failed.
    Read(String),
}

/// One live stdio MCP server connection.
///
/// Temporal cost per request: one write of a bounded line plus one wait bounded
/// by `timeout_ms`; the wait is the server's latency, not this client's work.
/// Closing adds one wait bounded by [`STDERR_DRAIN_WAIT`], polled at
/// [`STDERR_DRAIN_POLL`]: the loop ends when the drain thread reports EOF, so it
/// costs one poll per iteration of that thread's scheduling latency and its
/// ceiling. Spatial cost per server: one process, two threads (reader, stderr
/// drain), one pipe line bounded by [`MAX_LINE_BYTES`] and one stderr tail
/// bounded by [`STDERR_TAIL_BYTES`] — derived from those bounds, not from the
/// server's output size.
pub struct StdioSession {
    spec: StdioSpec,
    identity: ClientIdentity,
    child: Child,
    stdin: Option<ChildStdin>,
    rx: Receiver<ReaderMsg>,
    stderr: Arc<Mutex<Vec<u8>>>,
    /// Set by the stderr drain thread when its read loop has ended, so a close
    /// can wait for the tail it exists to quote instead of racing it.
    stderr_drained: Arc<AtomicBool>,
    next_id: u64,
    dead: bool,
}

impl std::fmt::Debug for StdioSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StdioSession")
            .field("server", &self.spec.name)
            .field("command", &self.spec.command)
            .field("dead", &self.dead)
            .finish()
    }
}

impl StdioSession {
    /// Spawn the server. The child inherits this process's environment, runs
    /// with its working directory inside `work_dir`, and speaks newline-
    /// delimited JSON on stdin/stdout.
    pub fn spawn(spec: &StdioSpec, cwd: &Path) -> Result<Self, String> {
        Self::spawn_as(spec, cwd, ClientIdentity::default())
    }

    /// [`StdioSession::spawn`] announcing `identity` in `initialize`.
    ///
    /// `cwd` is the directory the child runs in, **already resolved by the caller**. A spec's own `cwd` field is a path
    /// the caller's policy has to contain (telos resolves it inside its session work dir through its path jail); this
    /// crate does not guess a policy, so it does not read that field.
    ///
    /// # Errors
    /// A message when the spec is not a stdio spec or the program cannot be spawned.
    pub fn spawn_as(spec: &StdioSpec, cwd: &Path, identity: ClientIdentity) -> Result<Self, String> {
        let cwd = cwd.to_path_buf();
        // A spec that declares `url` is not a stdio server. `parse` refuses such
        // a table, so reaching this is a caller that built the value directly:
        // it is refused here too, before anything is spawned, rather than
        // spawning an empty program name.
        let program = spec
            .command
            .as_deref()
            .map(str::trim)
            .filter(|program| !program.is_empty())
            .ok_or_else(|| {
                format!(
                    "mcp {}: this spec declares \"url\", not \"command\", so there is no program to spawn",
                    spec.name
                )
            })?
            .to_string();
        let mut command = Command::new(&program);
        command
            .args(&spec.args)
            .current_dir(&cwd)
            .envs(&spec.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().map_err(|e| {
            format!(
                "cannot spawn the stdio server {program:?} in {}: {e}",
                cwd.display()
            )
        })?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| format!("mcp {}: the child has no stdout pipe", spec.name))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| format!("mcp {}: the child has no stderr pipe", spec.name))?;
        let (tx, rx) = mpsc::channel();
        let reader_name = spec.name.clone();
        std::thread::spawn(move || read_loop(stdout, tx, reader_name));
        let stderr_tail = Arc::new(Mutex::new(Vec::new()));
        let stderr_sink = Arc::clone(&stderr_tail);
        let stderr_drained = Arc::new(AtomicBool::new(false));
        let drain_flag = Arc::clone(&stderr_drained);
        std::thread::spawn(move || drain_stderr(stderr, stderr_sink, drain_flag));
        let stdin = child.stdin.take();
        Ok(Self {
            spec: spec.clone(),
            identity,
            child,
            stdin,
            rx,
            stderr: stderr_tail,
            stderr_drained,
            next_id: 1,
            dead: false,
        })
    }

    /// The server key this session answers for.
    pub fn server(&self) -> &str {
        &self.spec.name
    }

    /// `initialize`, then `notifications/initialized`. No other request may be
    /// sent between them.
    fn initialize(&mut self) -> Result<ServerInfo, String> {
        let result = self.request("initialize", initialize_params(&self.identity))?;
        let info = parse_server_info(&result)?;
        self.notify("notifications/initialized", json!({}))?;
        Ok(info)
    }

    fn list_tools(&mut self) -> Result<Vec<RemoteTool>, String> {
        parse_tool_list(&self.request("tools/list", json!({}))?)
    }

    fn call_tool(&mut self, tool: &str, args: &Value) -> Result<ToolOutcome, String> {
        self.call_tool_with_meta(tool, args, None)
    }

    fn call_tool_with_meta(&mut self, tool: &str, args: &Value, meta: Option<&Value>) -> Result<ToolOutcome, String> {
        if !args.is_object() {
            return Err(format!(
                "the arguments for {tool:?} must be a JSON object, got {}",
                json_type(args)
            ));
        }
        let result = self.request("tools/call", call_params(tool, args, meta))?;
        parse_call_result(&result)
    }

    /// Send one JSON-RPC request and wait for the answer with this id.
    fn request(&mut self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.next_id;
        self.next_id += 1;
        let payload = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        self.write_line(&payload.to_string())?;
        self.await_response(id, method)
    }

    /// Send one JSON-RPC notification (no id, no answer expected).
    fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        let payload = json!({"jsonrpc": "2.0", "method": method, "params": params});
        self.write_line(&payload.to_string())
    }

    /// Answer a server-initiated request this client does not implement. Not
    /// answering would leave a waiting server stalled; answering `-32601` is
    /// the protocol's own way to say so.
    fn refuse_server_request(&mut self, id: Option<&Value>, method: &str) {
        let Some(id) = id.cloned() else {
            return;
        };
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": format!(
                "{} implements no server method {method:?}", self.identity.name
            )}
        });
        let _ = self.write_line(&payload.to_string());
    }

    fn await_response(&mut self, id: u64, method: &str) -> Result<Value, String> {
        let budget = self.spec.timeout();
        let started = Instant::now();
        loop {
            let elapsed = started.elapsed();
            if elapsed >= budget {
                let reason = format!("no answer to {method:?} within {}ms", self.spec.timeout_ms);
                return Err(self.close(&reason));
            }
            match self.rx.recv_timeout(budget - elapsed) {
                Ok(ReaderMsg::Message(value)) => {
                    let answer_id = value.get("id");
                    if answer_id.and_then(Value::as_u64) == Some(id) {
                        if let Some(error) = value.get("error") {
                            return Err(format!(
                                "the server answered {method:?} with a JSON-RPC error: {}",
                                rpc_error(error)
                            ));
                        }
                        return value.get("result").cloned().ok_or_else(|| {
                            format!("the server answered {method:?} with neither \"result\" nor \"error\"")
                        });
                    }
                    if answer_id.is_some() && value.get("method").is_some() {
                        let called = value
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("?")
                            .to_string();
                        self.refuse_server_request(answer_id, &called);
                    }
                }
                Ok(ReaderMsg::Protocol(reason)) => return Err(self.close(&reason)),
                Ok(ReaderMsg::Read(reason)) => return Err(self.close(&reason)),
                Ok(ReaderMsg::Eof) => {
                    return Err(self.close("the server closed its stdout before answering"))
                }
                Err(RecvTimeoutError::Timeout) => {
                    let reason =
                        format!("no answer to {method:?} within {}ms", self.spec.timeout_ms);
                    return Err(self.close(&reason));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(self.close("the thread reading the server's stdout is gone"))
                }
            }
        }
    }

    /// One bounded line to the child's stdin.
    fn write_line(&mut self, line: &str) -> Result<(), String> {
        if self.dead {
            return Err("the session is already closed".into());
        }
        let outcome = match self.stdin.as_mut() {
            Some(stdin) => stdin
                .write_all(line.as_bytes())
                .and_then(|()| stdin.write_all(b"\n"))
                .and_then(|()| stdin.flush()),
            None => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "the child's stdin pipe is gone",
            )),
        };
        outcome.map_err(|e| {
            let reason = format!("writing to the server failed: {e}");
            self.close(&reason)
        })
    }

    /// The session is unusable from here: stop and reap the child, and return
    /// the typed reason the caller reports. Idempotent.
    fn close(&mut self, reason: &str) -> String {
        if !self.dead {
            self.dead = true;
            self.stdin = None;
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        // The child is reaped, so the diagnosis it left is in the pipe and only
        // the drain thread's scheduling stands between it and this message.
        // Reading the tail without that wait drops the one thing a dead server
        // can say about itself.
        self.await_stderr_drain();
        let tail = self.stderr_tail();
        if tail.is_empty() {
            reason.to_string()
        } else {
            format!("{reason}; server stderr: {tail}")
        }
    }

    /// Wait, bounded by [`STDERR_DRAIN_WAIT`], for the detached stderr drain
    /// thread to end, so the tail [`close`] quotes is the whole tail. Not a
    /// join: a descendant that inherited the stderr pipe would park it.
    fn await_stderr_drain(&self) {
        let deadline = Instant::now() + STDERR_DRAIN_WAIT;
        while !self.stderr_drained.load(Ordering::Acquire) {
            if Instant::now() >= deadline {
                return;
            }
            std::thread::sleep(STDERR_DRAIN_POLL);
        }
    }

    fn stderr_tail(&self) -> String {
        match self.stderr.lock() {
            Ok(bytes) => String::from_utf8_lossy(&bytes).trim().to_string(),
            Err(_) => String::new(),
        }
    }
}

impl McpTransport for StdioSession {
    fn initialize(&mut self) -> Result<ServerInfo, String> {
        StdioSession::initialize(self)
    }

    fn list_tools(&mut self) -> Result<Vec<RemoteTool>, String> {
        StdioSession::list_tools(self)
    }

    fn call_tool(&mut self, tool: &str, args: &Value) -> Result<ToolOutcome, String> {
        StdioSession::call_tool(self, tool, args)
    }

    fn call_tool_with_meta(&mut self, tool: &str, args: &Value, meta: Option<&Value>) -> Result<ToolOutcome, String> {
        StdioSession::call_tool_with_meta(self, tool, args, meta)
    }
}

impl Drop for StdioSession {
    /// Stop and reap the child: a server process outliving its session is a
    /// process this run no longer accounts for. Only the direct child is
    /// killed — a descendant that left this child's process group is not ours to
    /// kill, and the reader thread is left to exit at EOF rather than joined
    /// (joining would park on a descendant holding the pipe).
    fn drop(&mut self) {
        self.stdin = None;
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Read JSON-RPC messages off the child's stdout until EOF or a framing
/// violation. O(bytes read); bounded by [`MAX_LINE_BYTES`] per message.
fn read_loop(stdout: std::process::ChildStdout, tx: Sender<ReaderMsg>, server: String) {
    let mut reader = BufReader::new(stdout);
    loop {
        match read_bounded_line(&mut reader) {
            Ok(None) => {
                let _ = tx.send(ReaderMsg::Eof);
                return;
            }
            Ok(Some(line)) => {
                let line = trim(&line);
                if line.is_empty() {
                    continue;
                }
                match serde_json::from_slice::<Value>(line) {
                    Ok(value) if value.is_object() => {
                        if tx.send(ReaderMsg::Message(value)).is_err() {
                            return;
                        }
                    }
                    Ok(_) => {
                        let _ = tx.send(ReaderMsg::Protocol(format!(
                            "the server {server:?} wrote a JSON value that is not a JSON-RPC object: {}",
                            preview(line)
                        )));
                        return;
                    }
                    Err(e) => {
                        let _ = tx.send(ReaderMsg::Protocol(format!(
                            "the server {server:?} wrote a line that is not JSON ({e}): {}",
                            preview(line)
                        )));
                        return;
                    }
                }
            }
            Err(reason) => {
                let _ = tx.send(ReaderMsg::Read(format!(
                    "reading the server {server:?}'s stdout failed: {reason}"
                )));
                return;
            }
        }
    }
}

/// One `\n`-terminated line, refusing to buffer more than [`MAX_LINE_BYTES`].
/// `Ok(None)` is EOF. Every byte read is either returned in this line or left in
/// the reader's buffer for the next call: a `read` that spans several lines must
/// not lose the ones after the first.
///
/// Temporal cost: O(bytes in the line). Spatial cost: the line, capped at
/// [`MAX_LINE_BYTES`] — a server cannot decide how much this process holds.
fn read_bounded_line<R: BufRead>(reader: &mut R) -> Result<Option<Vec<u8>>, String> {
    let mut line: Vec<u8> = Vec::new();
    loop {
        let (complete, used) = {
            let available = match reader.fill_buf() {
                Ok(available) => available,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.to_string()),
            };
            if available.is_empty() {
                return if line.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(line))
                };
            }
            match available.iter().position(|b| *b == b'\n') {
                Some(at) => {
                    if line.len() + at > MAX_LINE_BYTES {
                        return Err(format!("a protocol line exceeded {MAX_LINE_BYTES} bytes"));
                    }
                    // The terminator is `\n`; a `\r` before it belongs to
                    // the terminator, not to the line.
                    let take = if at > 0 && available[at - 1] == b'\r' {
                        at - 1
                    } else {
                        at
                    };
                    line.extend_from_slice(&available[..take]);
                    (true, at + 1)
                }
                None => {
                    if line.len() + available.len() > MAX_LINE_BYTES {
                        return Err(format!("a protocol line exceeded {MAX_LINE_BYTES} bytes"));
                    }
                    line.extend_from_slice(available);
                    (false, available.len())
                }
            }
        };
        reader.consume(used);
        if complete {
            return Ok(Some(line));
        }
    }
}

/// Drain the child's stderr into a bounded tail: a logging server must never
/// block on a full pipe, and its last words are the only diagnosis available.
fn drain_stderr(stderr: ChildStderr, sink: Arc<Mutex<Vec<u8>>>, drained: Arc<AtomicBool>) {
    let mut reader = BufReader::new(stderr);
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                if let Ok(mut sink) = sink.lock() {
                    sink.extend_from_slice(&chunk[..read]);
                    if sink.len() > STDERR_TAIL_BYTES {
                        let excess = sink.len() - STDERR_TAIL_BYTES;
                        sink.drain(..excess);
                    }
                }
            }
        }
    }
    // Every byte read is in `sink` under its mutex before this is published, so
    // a close that sees the flag then locks the tail sees all of them.
    drained.store(true, Ordering::Release);
}

/// Everything a `tools/list` result advertises. One definition of the contract
/// for both transports: a schema is the tool's promise about its arguments, so a
/// missing one is refused, never replaced with an empty object that would admit
/// anything.
pub(super) fn parse_tool_list(result: &Value) -> Result<Vec<RemoteTool>, String> {
    let items = result
        .get("tools")
        .and_then(Value::as_array)
        .ok_or("mcp: the tools/list result carries no \"tools\" array")?;
    let mut tools = Vec::with_capacity(items.len());
    for item in items {
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .ok_or("mcp: an advertised tool carries no \"name\"")?
            .to_string();
        let description = item
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let input_schema = item
            .get("inputSchema")
            .cloned()
            .ok_or_else(|| format!("mcp: the tool {name:?} advertises no \"inputSchema\""))?;
        tools.push(RemoteTool {
            name,
            description,
            input_schema,
            annotations: item.get("annotations").filter(|a| a.is_object()).cloned(),
        });
    }
    Ok(tools)
}

/// The `tools/call` params, with `_meta` only when the caller supplied one.
pub(super) fn call_params(tool: &str, args: &Value, meta: Option<&Value>) -> Value {
    let mut params = json!({"name": tool, "arguments": args});
    if let (Some(meta), Some(object)) = (meta, params.as_object_mut()) {
        object.insert("_meta".to_string(), meta.clone());
    }
    params
}

/// A `tools/call` result. `isError` is the server's own verdict, kept separate
/// from the transport: a call the server handled and refused is data.
pub(super) fn parse_call_result(result: &Value) -> Result<ToolOutcome, String> {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let content =
        match result.get("content") {
            Some(Value::Array(items)) => items.iter().map(parse_content).collect(),
            Some(other) => {
                return Err(format!(
                    "the tools/call result's \"content\" must be an array, got {other}"
                ))
            }
            None => match result.get("structuredContent") {
                Some(value) => vec![Content::Other(value.clone())],
                None => return Err(
                    "the tools/call result carries neither \"content\" nor \"structuredContent\""
                        .into(),
                ),
            },
        };
    Ok(ToolOutcome { content, is_error })
}

/// A `text` block is modelled; every other block shape is kept verbatim.
fn parse_content(block: &Value) -> Content {
    match block.get("type").and_then(Value::as_str) {
        Some("text") => match block.get("text").and_then(Value::as_str) {
            Some(text) => Content::Text(text.to_string()),
            None => Content::Other(block.clone()),
        },
        _ => Content::Other(block.clone()),
    }
}

pub(super) fn rpc_error(error: &Value) -> String {
    let code = error
        .get("code")
        .and_then(Value::as_i64)
        .unwrap_or_default();
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("(no message)");
    format!("code {code}: {message}")
}

fn trim(line: &[u8]) -> &[u8] {
    let mut end = line.len();
    while end > 0 && (line[end - 1] == b'\r' || line[end - 1] == b'\n') {
        end -= 1;
    }
    &line[..end]
}

/// The first bytes of an offending line or body, for a diagnostic. O(1) per
/// byte, bounded at 120.
pub(super) fn preview(line: &[u8]) -> String {
    let take = line.len().min(120);
    String::from_utf8_lossy(&line[..take]).to_string()
}

pub(super) fn json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base(name: &str) -> StdioSpec {
        StdioSpec {
            name: name.into(),
            command: Some("prog".into()),
            args: vec![],
            env: BTreeMap::new(),
            cwd: None,
            url: None,
            token: None,
            headers: BTreeMap::new(),
            timeout_ms: DEFAULT_TIMEOUT_MS,
        }
    }

    fn refused(spec: &StdioSpec) -> String {
        spec.validate().expect_err("this spec must be refused")
    }

    #[test]
    fn a_spec_names_exactly_one_binding() {
        assert!(base("a").validate().is_ok());
        let mut http = base("a");
        http.command = None;
        http.url = Some("https://mcp.example/v1".into());
        assert!(http.validate().is_ok());
        let mut both = base("a");
        both.url = Some("https://x".into());
        assert!(refused(&both).contains("mutually exclusive"));
        let mut neither = base("a");
        neither.command = None;
        assert!(refused(&neither).contains("exactly one of"));
        assert!(refused(&neither).starts_with("mcp_servers.a:"), "refusals name the server key");
    }

    #[test]
    fn the_command_the_url_the_token_and_the_deadline_each_have_a_rule() {
        let mut blank = base("a");
        blank.command = Some("  ".into());
        assert!(refused(&blank).contains("MUST name a program"));

        let mut ftp = base("a");
        ftp.command = None;
        ftp.url = Some("ftp://x".into());
        assert!(refused(&ftp).contains("http://"));

        let mut empty_token = base("a");
        empty_token.token = Some("   ".into());
        assert!(refused(&empty_token).contains("not a credential"));

        for bad in [0, MAX_TIMEOUT_MS + 1] {
            let mut t = base("a");
            t.timeout_ms = bad;
            assert!(refused(&t).contains("timeout_ms"), "{bad}");
        }
        let mut edge = base("a");
        edge.timeout_ms = MAX_TIMEOUT_MS;
        assert!(edge.validate().is_ok(), "the ceiling itself is allowed");
        edge.timeout_ms = 1;
        assert!(edge.validate().is_ok());
    }

    #[test]
    fn a_tools_call_result_keeps_every_block_and_the_servers_verdict() {
        let outcome = parse_call_result(&json!({
            "content": [{"type": "text", "text": "first"}, {"type": "image", "data": "…"}],
            "isError": true
        }))
        .expect("parse");
        assert!(outcome.is_error);
        assert_eq!(outcome.content.len(), 2);
        assert!(
            outcome.render().starts_with("first"),
            "{}",
            outcome.render()
        );
        // A structured-only result is content too.
        let outcome = parse_call_result(&json!({"structuredContent": {"a": 1}})).expect("parse");
        assert_eq!(outcome.render(), "{\"a\":1}");
        // Neither content nor structuredContent is a refusal.
        assert!(parse_call_result(&json!({})).is_err());
        assert!(parse_call_result(&json!({"content": "text"})).is_err());
    }

    #[test]
    fn a_bounded_line_refuses_to_buffer_an_unbounded_one() {
        let mut reader = std::io::Cursor::new(vec![b'x'; MAX_LINE_BYTES + 16]);
        let err = read_bounded_line(&mut reader).expect_err("refuse");
        assert!(err.contains("exceeded"), "{err}");
        // One read may span several lines: every line must come out, in order,
        // and the trailing newline is stripped.
        let mut reader = std::io::Cursor::new(b"{\"a\":1}\n{\"b\":2}\n".to_vec());
        assert_eq!(
            read_bounded_line(&mut reader).expect("line"),
            Some(b"{\"a\":1}".to_vec())
        );
        assert_eq!(
            read_bounded_line(&mut reader).expect("line"),
            Some(b"{\"b\":2}".to_vec())
        );
        assert_eq!(read_bounded_line(&mut reader).expect("eof"), None);
        // A last line with no trailing newline is still a line.
        let mut reader = std::io::Cursor::new(b"{\"c\":3}".to_vec());
        assert_eq!(
            read_bounded_line(&mut reader).expect("line"),
            Some(b"{\"c\":3}".to_vec())
        );
        assert_eq!(read_bounded_line(&mut reader).expect("eof"), None);
        // A CRLF line loses only the line terminator.
        let mut reader = std::io::Cursor::new(b"{\"d\":4}\r\n".to_vec());
        assert_eq!(
            read_bounded_line(&mut reader).expect("line"),
            Some(b"{\"d\":4}".to_vec())
        );
    }

    #[test]
    fn configured_headers_are_one_plain_header_line_the_protocol_does_not_own_and_only_for_a_url_server() {
        let mut http = base("a");
        http.command = None;
        http.url = Some("https://mcp.example/v1".into());
        http.headers.insert("X-Api-Key".into(), "k".into());
        assert!(http.validate().is_ok());

        for (name, value, needle) in [
            ("Content-Type", "x", "set by the protocol"),
            ("ACCEPT", "x", "set by the protocol"),
            ("Mcp-Session-Id", "x", "set by the protocol"),
            ("MCP-Protocol-Version", "x", "set by the protocol"),
            ("X-Ok", "line one\r\nX-Injected: 1", "one plain line"),
            ("X-Ok", "a\nb", "one plain line"),
            ("Bad Name", "x", "not a valid HTTP header name"),
            ("", "x", "not a valid HTTP header name"),
        ] {
            let mut h = http.clone();
            h.headers.clear();
            h.headers.insert(name.into(), value.into());
            assert!(refused(&h).contains(needle), "{name:?}: {}", refused(&h));
        }

        let mut stdio = base("a");
        stdio.headers.insert("X-Api-Key".into(), "k".into());
        assert!(refused(&stdio).contains("apply to a \"url\" server"));
    }

    #[test]
    fn a_transport_that_cannot_forward_meta_refuses_it_instead_of_dropping_it() {
        struct Plain(u32);
        impl McpTransport for Plain {
            fn initialize(&mut self) -> Result<ServerInfo, String> {
                unreachable!()
            }
            fn list_tools(&mut self) -> Result<Vec<RemoteTool>, String> {
                unreachable!()
            }
            fn call_tool(&mut self, _: &str, _: &Value) -> Result<ToolOutcome, String> {
                self.0 += 1;
                Ok(ToolOutcome { content: vec![], is_error: false })
            }
        }
        let mut t = Plain(0);
        assert!(t.call_tool_with_meta("x", &json!({}), None).is_ok());
        assert_eq!(t.0, 1);
        let err = t.call_tool_with_meta("x", &json!({}), Some(&json!({"k": 1}))).unwrap_err();
        assert!(err.contains("_meta"), "{err}");
        assert_eq!(t.0, 1, "a refused call is not made without its _meta");
    }
}
