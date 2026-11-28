//! The HTTP MCP transport: a remote server bound by `url`, one POST per message.
//!
//! One configured remote server is one endpoint. The lifecycle is the stdio
//! transport's order and nothing runs ahead of it: `initialize` →
//! `notifications/initialized` → `tools/list` → `tools/call`.
//! [`McpCatalog::connect_stdio`](super::McpCatalog::connect_stdio) drives the
//! first three, the funnel drives the last, and what the server answers is what
//! the model reads — the namespace and the schema checks are the catalog's, not
//! the transport's, so binding by `url` changes nothing the model sees.
//!
//! The framing is streamable HTTP: each JSON-RPC message is one `POST` of a
//! JSON body, and the answer is either a JSON body or a `text/event-stream`
//! whose first `data:` frame carries the JSON-RPC object. A non-2xx status, a
//! body that is neither, a JSON-RPC `error`, a deadline or a transport failure
//! is a typed `Err`. None of them is a success this client reports.
//!
//! **Boundaries this module owns.** Each is a named trust edge and none is
//! proved:
//!
//! - **The network.** `url` is a configured endpoint this process connects to
//!   and hands a bearer token to. An `http://` endpoint carries that token in
//!   clear text, which is the author's configuration choice and not something
//!   this client can detect. An `https://` endpoint's certificate is the TLS
//!   library's and the OS trust store's claim, not this client's.
//! - **The deadline.** `timeout_ms` becomes the agent's connect, write and read
//!   timeout, so an endpoint that accepts the request and never answers costs
//!   the deadline and not the turn.
//! - **The response body.** Bounded by [`MAX_BODY_BYTES`]; a server does not
//!   decide how much memory this process holds.
//!
//! **Not modelled here:** `Mcp-Session-Id` resumption, the server→client event
//! stream this client does not subscribe to, OAuth, and resource/subscribe. A
//! server that needs one of those to answer `tools/call` fails here as a typed
//! refusal rather than being silently tolerated.

use std::io::Read;

use serde_json::{json, Value};

use super::stdio::{
    call_params, ClientIdentity,
    initialize_params, json_type, parse_call_result, parse_server_info, parse_tool_list, preview,
    rpc_error,
};
use super::{McpTransport, RemoteTool, ServerInfo, StdioSpec, ToolOutcome};

/// The ceiling on one response body this client will buffer. `MAX_LINE_BYTES`
/// is the stdio framing's bound; this is the same bound for an HTTP body, which
/// has no line terminator to lean on.
pub const MAX_BODY_BYTES: usize = 1 << 20;

/// The `Accept` this client sends: a plain JSON answer or a stream, whichever
/// the endpoint prefers. Sending both is what lets one client serve an endpoint
/// that answers either way.
pub const ACCEPT: &str = "application/json, text/event-stream";

const JSON: &str = "application/json";
const EVENT_STREAM: &str = "text/event-stream";

/// One live HTTP MCP server connection.
///
/// Spatial cost per server: one agent (a pooled connection per host), one
/// request body bounded by this client's own envelope, and one response body
/// bounded by [`MAX_BODY_BYTES`] — none of them the server's to choose.
/// Temporal cost per request: the POST and one answer, bounded by `timeout_ms`.
/// There is no child to reap and no stderr tail to quote: a refused request
/// carries the status and the bounded body the endpoint sent, which is the whole
/// of what an HTTP boundary can say about itself.
pub struct HttpSession {
    spec: StdioSpec,
    identity: ClientIdentity,
    /// The `Mcp-Session-Id` the server assigned in its `initialize` answer, sent back on every later request.
    session_id: Option<String>,
    /// The protocol revision the server negotiated, sent as `MCP-Protocol-Version` on every later request.
    protocol_version: Option<String>,
    url: String,
    token: Option<String>,
    agent: ureq::Agent,
    next_id: u64,
}

impl std::fmt::Debug for HttpSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HttpSession")
            .field("server", &self.spec.name)
            .field("url", &self.url)
            .field("authenticated", &self.token.is_some())
            .finish()
    }
}

impl HttpSession {
    /// Bind the endpoint this spec declares. No request is sent here: `connect`
    /// is a local validation, and the first byte on the wire is the
    /// `initialize` the caller drives.
    pub fn connect(spec: &StdioSpec) -> Result<Self, String> {
        Self::connect_as(spec, ClientIdentity::default())
    }

    /// [`HttpSession::connect`] announcing `identity` in `initialize`.
    ///
    /// # Errors
    /// A message when the spec is not an HTTP spec.
    pub fn connect_as(spec: &StdioSpec, identity: ClientIdentity) -> Result<Self, String> {
        let url = spec
            .url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .ok_or_else(|| {
                format!(
                    "mcp {}: this spec declares \"command\", not \"url\", so there is no endpoint to bind",
                    spec.name
                )
            })?
            .to_string();
        let token = spec.token.clone();
        // An empty bearer is not a credential, and sending one would read as a
        // credential that failed rather than one that was never set.
        if token
            .as_deref()
            .is_some_and(|token| token.trim().is_empty())
        {
            return Err(format!(
                "mcp {}: \"token\" is present but empty, so the request would carry no credential",
                spec.name
            ));
        }
        Ok(Self {
            spec: spec.clone(),
            identity,
            session_id: None,
            protocol_version: None,
            url,
            token,
            agent: ureq::AgentBuilder::new().timeout(spec.timeout()).build(),
            next_id: 1,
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
        self.protocol_version = Some(info.protocol_version.clone());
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

    /// POST one JSON-RPC request and read the answer carrying this id.
    fn request(&mut self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.next_id;
        self.next_id += 1;
        let payload = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let envelope = self.post(payload.to_string().as_str(), method, Some(id))?;
        match envelope.get("error") {
            Some(error) => Err(format!(
                "the server answered {method:?} with a JSON-RPC error: {}",
                rpc_error(error)
            )),
            None => match envelope.get("result") {
                Some(result) => Ok(result.clone()),
                None => Err(format!(
                    "the server answered {method:?} with neither \"result\" nor \"error\""
                )),
            },
        }
    }

    /// POST one JSON-RPC notification. A 2xx is the whole contract: no id, no
    /// answer expected, and a body this client does not read.
    fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        let payload = json!({"jsonrpc": "2.0", "method": method, "params": params});
        self.post(payload.to_string().as_str(), method, None)
            .map(|_| ())
    }

    /// One POST, one answer. `expect_id` is the id the answer must carry, or
    /// `None` for a notification whose answer carries none.
    fn post(&mut self, body: &str, method: &str, expect_id: Option<u64>) -> Result<Value, String> {
        let mut request = self
            .agent
            .post(&self.url)
            .set("Content-Type", JSON)
            .set("Accept", ACCEPT);
        if let Some(token) = self.token.as_deref() {
            request = request.set("Authorization", &format!("Bearer {token}"));
        }
        for (name, value) in &self.spec.headers {
            request = request.set(name, value);
        }
        // Streamable HTTP: once `initialize` has assigned a session and a protocol revision, every later request carries
        // both, or a server that issues sessions answers 400/404.
        if let Some(session) = self.session_id.as_deref() {
            request = request.set("Mcp-Session-Id", session);
        }
        if let Some(version) = self.protocol_version.as_deref() {
            request = request.set("MCP-Protocol-Version", version);
        }
        let response = match request.send_bytes(body.as_bytes()) {
            Ok(response) => response,
            Err(ureq::Error::Status(status, response)) => {
                // ureq hands a non-2xx status back as an error carrying the
                // response, and that body is the endpoint's own diagnosis.
                let detail = read_body(response.into_reader()).unwrap_or_else(|reason| reason);
                return Err(non_2xx(&self.spec.name, method, status, &detail));
            }
            Err(ureq::Error::Transport(transport)) => {
                // The agent's timeout is `timeout_ms`, so a deadline that
                // expired is named as one rather than as a generic failure.
                let deadline = if timed_out(&transport) {
                    format!(" within {}ms", self.spec.timeout_ms)
                } else {
                    String::new()
                };
                let detail = transport
                    .message()
                    .map(|message| format!(": {message}"))
                    .unwrap_or_default();
                return Err(format!(
                    "mcp {}: {method} did not reach {}{deadline}: {}{detail}",
                    self.spec.name,
                    self.url,
                    transport.kind(),
                ));
            }
        };
        let status = response.status();
        if !(200..300).contains(&status) {
            return Err(non_2xx(&self.spec.name, method, status, ""));
        }
        if method == "initialize" {
            self.session_id = response
                .header("Mcp-Session-Id")
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string);
        }
        // A notification's answer carries no id and this client reads no
        // server-initiated stream, so a 2xx is the whole contract.
        let Some(id) = expect_id else {
            return Ok(Value::Null);
        };
        let streamed = response
            .content_type()
            .to_ascii_lowercase()
            .contains(EVENT_STREAM);
        let body = read_body(response.into_reader())
            .map_err(|reason| format!("mcp {}: {method}: {reason}", self.spec.name))?;
        let envelope = if streamed {
            first_sse_object(&body)
        } else {
            parse_envelope(&body, method)
        }
        .map_err(|reason| format!("mcp {}: {reason}", self.spec.name))?;
        match envelope.get("id").and_then(Value::as_u64) {
            Some(answer) if answer == id => Ok(envelope),
            other => Err(format!(
                "mcp {}: the server answered {method:?} with id {other:?}, asked for {id}",
                self.spec.name
            )),
        }
    }
}

/// Whether a transport failure is the configured deadline expiring. The cause
/// is one `io::Error` down, so it is read from there rather than guessed from
/// the message.
fn timed_out(transport: &ureq::Transport) -> bool {
    let mut cause = std::error::Error::source(transport);
    while let Some(error) = cause {
        if let Some(io) = error.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::TimedOut {
                return true;
            }
        }
        cause = error.source();
    }
    false
}

impl McpTransport for HttpSession {
    fn initialize(&mut self) -> Result<ServerInfo, String> {
        HttpSession::initialize(self)
    }

    fn list_tools(&mut self) -> Result<Vec<RemoteTool>, String> {
        HttpSession::list_tools(self)
    }

    fn call_tool(&mut self, tool: &str, args: &Value) -> Result<ToolOutcome, String> {
        HttpSession::call_tool(self, tool, args)
    }

    fn call_tool_with_meta(&mut self, tool: &str, args: &Value, meta: Option<&Value>) -> Result<ToolOutcome, String> {
        HttpSession::call_tool_with_meta(self, tool, args, meta)
    }
}

/// A body this client will buffer, bounded at [`MAX_BODY_BYTES`]. One byte past
/// the bound is a refusal rather than a truncated body: a truncated JSON or SSE
/// body would be reported as a malformed answer, naming this client instead of
/// the endpoint that sent it.
fn read_body(reader: impl Read) -> Result<String, String> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_BODY_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("reading the response body failed: {e}"))?;
    if bytes.len() > MAX_BODY_BYTES {
        return Err(format!("the response body exceeded {MAX_BODY_BYTES} bytes"));
    }
    String::from_utf8(bytes).map_err(|_| "the response body is not UTF-8".to_string())
}

/// A non-2xx status is a refusal carrying the endpoint's own bounded body.
fn non_2xx(server: &str, method: &str, status: u16, detail: &str) -> String {
    if detail.trim().is_empty() {
        return format!("mcp {server}: {method} answered HTTP {status} with no body");
    }
    format!(
        "mcp {server}: {method} answered HTTP {status}: {}",
        preview(detail.as_bytes())
    )
}

/// A plain JSON answer: one JSON-RPC object, or a refusal naming what arrived.
fn parse_envelope(body: &str, method: &str) -> Result<Value, String> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return Err(format!(
            "the server answered {method:?} with an empty body, which is not a JSON-RPC response"
        ));
    }
    match serde_json::from_str::<Value>(trimmed) {
        Ok(value) if value.is_object() => Ok(value),
        Ok(_) => Err(format!(
            "the server answered {method:?} with a JSON value that is not a JSON-RPC object: {}",
            preview(body.as_bytes())
        )),
        Err(e) => Err(format!(
            "the server answered {method:?} with a body that is not JSON ({e}): {}",
            preview(body.as_bytes())
        )),
    }
}

/// The first `data:` frame of a `text/event-stream` body that carries a
/// JSON-RPC object. Frames are separated by a blank line; `event:`, `id:`,
/// `retry:` and comment lines are not this client's data.
///
/// A stream carrying no such frame is a refusal, not an empty success. An
/// endpoint that answered something this client does not model has not
/// answered, and reporting it as one is how a broken endpoint becomes a fake
/// success.
fn first_sse_object(body: &str) -> Result<Value, String> {
    let mut data = String::new();
    for line in body.lines() {
        if line.trim().is_empty() {
            if let Some(value) = sse_frame(&data) {
                return Ok(value);
            }
            data.clear();
            continue;
        }
        if let Some(rest) = line.strip_prefix("data:") {
            data.push_str(rest.strip_prefix(' ').unwrap_or(rest));
            data.push('\n');
        }
    }
    match sse_frame(&data) {
        Some(value) => Ok(value),
        None => Err(format!(
            "the streamable-HTTP answer carried no `data:` frame with a JSON-RPC object: {}",
            preview(body.as_bytes())
        )),
    }
}

/// One frame's accumulated `data:` lines, when they are a JSON-RPC object.
fn sse_frame(data: &str) -> Option<Value> {
    let trimmed = data.trim();
    if trimmed.is_empty() {
        return None;
    }
    match serde_json::from_str::<Value>(trimmed) {
        Ok(value) if value.is_object() => Some(value),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stream_is_read_at_the_first_data_frame_and_nothing_else() {
        let body = "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"a\":1}}\n\n";
        let value = first_sse_object(body).expect("a data frame");
        assert_eq!(value["id"], 1);
        // Several frames, the first carrying an object the client does not read
        // is still the answer only when it *is* one; a stream of non-objects is
        // a refusal.
        let body = "data: not json\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{}}\n\n";
        let value = first_sse_object(body).expect("the second frame");
        assert_eq!(value["id"], 7);
        assert!(first_sse_object("event: ping\n\n").is_err());
        assert!(first_sse_object("data: [1,2,3]\n\n").is_err());
        assert!(first_sse_object("").is_err());
    }

    #[test]
    fn a_body_is_bounded_and_an_unbounded_one_is_refused() {
        let short = std::io::Cursor::new(b"{\"jsonrpc\":\"2.0\"}".to_vec());
        assert_eq!(read_body(short).expect("body"), "{\"jsonrpc\":\"2.0\"}");
        let long = std::io::Cursor::new(vec![b'x'; MAX_BODY_BYTES + 1]);
        assert!(read_body(long).expect_err("refuse").contains("exceeded"));
    }

    #[test]
    fn a_plain_body_is_read_as_one_json_rpc_object() {
        let value = parse_envelope("{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{}}", "tools/list")
            .expect("envelope");
        assert_eq!(value["id"], 3);
        assert!(parse_envelope("", "tools/list").is_err());
        assert!(parse_envelope("[1,2]", "tools/list").is_err());
        assert!(parse_envelope("nope", "tools/list").is_err());
    }
}
