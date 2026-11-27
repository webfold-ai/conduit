//! `conduit-mcp`: the one MCP **server** protocol core.
//!
//! Every MCP tool server in this ecosystem used to carry its own hand-rolled copy of the same five methods
//! (`initialize`, `ping`, `tools/list`, `tools/call` and the `initialized` notification), and the copies disagreed:
//! one answered every failure with code `-32000`, one dropped malformed JSON without a reply, one never negotiated a
//! protocol version. This crate is the single, correct implementation; a server supplies only its tools.
//!
//! The core performs **no I/O and needs no async runtime**. A line goes in, a reply comes out, so a blocking stdio
//! server, a tokio server and an HTTP server all use the same dispatch:
//!
//! - [`handle_line`]: the whole job for a server whose tools run synchronously ([`Handler`]).
//! - [`route`] and [`call_response`]: for a server whose `tools/call` is async. `route` resolves everything else and hands
//!   back the one call to run; the caller awaits it and passes the result to `call_response`.
//! - [`serve_stdio`]: a blocking newline-delimited stdio loop over [`handle_line`].
//!
//! Protocol rules, from the MCP specification (revisions 2024-11-05, 2025-03-26, 2025-06-18):
//! - a message with no `id` is a notification and **never** gets a reply, whatever its method;
//! - invalid JSON is answered with `-32700` and a `null` id; a message that is not a request object, has no string
//!   `method`, or has `jsonrpc` other than `"2.0"` is answered with `-32600`;
//! - a client's *response* (an `id` with a `result` or `error` and no method) is ignored, since this core sends no requests;
//! - `resources/list`, `resources/templates/list` and `prompts/list` (capabilities it does not advertise) answer empty;
//! - any other unknown method is `-32601`; a `tools/call` with no string `name` or non-object `arguments` is `-32602`;
//! - an unknown tool is `-32602` (a protocol error); a tool that ran and failed returns a normal result with
//!   `isError: true`, so the model can see and react to the failure;
//! - `initialize` answers with the client's `protocolVersion` when this crate supports it, and its own latest otherwise.

use serde_json::{json, Map, Value};
use std::io::{BufRead, Write};

/// The blocking MCP client (stdio and Streamable HTTP transports). See [`client`]; enable the `client` feature.
#[cfg(feature = "client")]
pub mod client;

/// The newest protocol revision this core speaks.
pub const LATEST_PROTOCOL: &str = "2025-06-18";
/// Every revision it will echo back to a client that asks for it.
pub const SUPPORTED_PROTOCOLS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];

/// JSON-RPC 2.0 error codes used here.
pub mod code {
    pub const PARSE_ERROR: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL_ERROR: i64 = -32603;
}

/// Who the server says it is, in `initialize`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerInfo {
    pub name: String,
    pub version: String,
    /// Optional usage text for the model, returned as `instructions`.
    pub instructions: Option<String>,
}

impl ServerInfo {
    #[must_use]
    pub fn new(name: impl Into<String>, version: impl Into<String>) -> Self {
        Self { name: name.into(), version: version.into(), instructions: None }
    }
}

/// One tool as `tools/list` reports it.
#[derive(Clone, Debug, PartialEq)]
pub struct Tool {
    pub name: String,
    pub description: String,
    /// A JSON Schema object for the arguments.
    pub input_schema: Value,
    /// Further fields merged into the tool object as they are (`annotations`, `title`, `outputSchema`, ...).
    pub extra: Map<String, Value>,
}

impl Tool {
    #[must_use]
    pub fn new(name: impl Into<String>, description: impl Into<String>, input_schema: Value) -> Self {
        Self { name: name.into(), description: description.into(), input_schema, extra: Map::new() }
    }

    /// Read a tool from the JSON object a server already keeps (`name`, `description`, `inputSchema`, anything else).
    /// `None` when there is no string `name`. A missing description is empty and a missing schema is an empty object
    /// schema, so an existing descriptor list can be adopted as it is.
    #[must_use]
    pub fn from_json(v: &Value) -> Option<Self> {
        let o = v.as_object()?;
        let name = o.get("name")?.as_str()?.to_string();
        let description = o.get("description").and_then(Value::as_str).unwrap_or("").to_string();
        let input_schema = o.get("inputSchema").cloned().unwrap_or_else(|| json!({"type": "object"}));
        let extra = o
            .iter()
            .filter(|(k, _)| !matches!(k.as_str(), "name" | "description" | "inputSchema"))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Some(Self { name, description, input_schema, extra })
    }

    fn to_json(&self) -> Value {
        let mut o = Map::new();
        o.insert("name".into(), Value::String(self.name.clone()));
        o.insert("description".into(), Value::String(self.description.clone()));
        o.insert("inputSchema".into(), self.input_schema.clone());
        for (k, v) in &self.extra {
            o.entry(k.clone()).or_insert_with(|| v.clone());
        }
        Value::Object(o)
    }
}

/// What a tool that ran returns.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolResult {
    /// MCP content blocks (`{"type": "text", "text": "..."}` and so on).
    pub content: Vec<Value>,
    /// True when the tool ran and failed.
    pub is_error: bool,
    pub structured: Option<Value>,
}

impl ToolResult {
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self { content: vec![json!({"type": "text", "text": text.into()})], is_error: false, structured: None }
    }

    /// A tool failure the model should see: `isError: true`, with the reason as text.
    #[must_use]
    pub fn error(text: impl Into<String>) -> Self {
        Self { content: vec![json!({"type": "text", "text": text.into()})], is_error: true, structured: None }
    }

    #[must_use]
    pub fn with_structured(mut self, value: Value) -> Self {
        self.structured = Some(value);
        self
    }

    /// Read a result from the JSON object a tool already builds (`content`, `isError`, `structuredContent`).
    ///
    /// # Errors
    /// A message when `content` is missing or not an array: a result with no content is a server bug, and the caller
    /// should report it rather than send it on.
    pub fn from_json(v: &Value) -> Result<Self, String> {
        let content = v
            .get("content")
            .and_then(Value::as_array)
            .ok_or_else(|| "a tool result needs a `content` array".to_string())?
            .clone();
        Ok(Self {
            content,
            is_error: v.get("isError").and_then(Value::as_bool).unwrap_or(false),
            structured: v.get("structuredContent").cloned(),
        })
    }

    fn to_json(&self) -> Value {
        let mut o = Map::new();
        o.insert("content".into(), Value::Array(self.content.clone()));
        o.insert("isError".into(), Value::Bool(self.is_error));
        if let Some(s) = &self.structured {
            o.insert("structuredContent".into(), s.clone());
        }
        Value::Object(o)
    }
}

/// Why a `tools/call` could not run at all (a protocol error, not a tool failure).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallError {
    /// No tool has that name.
    UnknownTool(String),
    /// The arguments do not fit the tool's schema.
    InvalidArguments(String),
    /// The server itself failed.
    Internal(String),
}

impl CallError {
    fn code_and_message(&self) -> (i64, String) {
        match self {
            Self::UnknownTool(n) => (code::INVALID_PARAMS, format!("unknown tool: {n}")),
            Self::InvalidArguments(m) => (code::INVALID_PARAMS, m.clone()),
            Self::Internal(m) => (code::INTERNAL_ERROR, m.clone()),
        }
    }
}

/// What the protocol core needs to describe a server, without running a tool. An async server implements only this
/// and runs `tools/call` itself, through [`route`].
pub trait Describe {
    fn info(&self) -> ServerInfo;
    fn tools(&self) -> Vec<Tool>;
}

/// A server whose tools run synchronously.
pub trait Handler: Describe {
    /// Run one tool. `arguments` is always a JSON object.
    ///
    /// # Errors
    /// [`CallError`] when the call cannot run; a tool that ran and failed returns `Ok(ToolResult::error(..))`.
    fn call(&self, name: &str, arguments: Value) -> Result<ToolResult, CallError>;
}

/// What [`route`] decided.
#[derive(Clone, Debug, PartialEq)]
pub enum Routed {
    /// Send this reply (already a complete JSON-RPC response).
    Reply(Value),
    /// Nothing to send: the message was a notification.
    Silent,
    /// Run this tool, then answer with [`call_response`] using the same `id`.
    Call { id: Value, name: String, arguments: Value },
}

fn error_reply(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message.into()}})
}

fn ok_reply(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// Decide what one incoming line means. Pure: no I/O, no tool runs.
#[must_use]
pub fn route<D: Describe + ?Sized>(server: &D, line: &str) -> Routed {
    match serde_json::from_str::<Value>(line) {
        Ok(v) => route_value(server, &v),
        Err(e) => Routed::Reply(error_reply(Value::Null, code::PARSE_ERROR, format!("parse error: {e}"))),
    }
}

/// [`route`] for a message that is already parsed: for a transport that frames and parses its own input (HTTP bodies,
/// an embedding test) and still wants the same dispatch.
#[must_use]
pub fn route_value<D: Describe + ?Sized>(server: &D, parsed: &Value) -> Routed {
    let Some(obj) = parsed.as_object() else {
        return Routed::Reply(error_reply(
            Value::Null,
            code::INVALID_REQUEST,
            "invalid request: a request must be a JSON object (batch requests are not supported)",
        ));
    };
    let id = obj.get("id").cloned();
    // A message with no id is a notification: it never gets a reply, valid or not.
    let reply_id = id.clone().unwrap_or(Value::Null);
    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        // A client's answer to a request the server sent (an id with a `result` or `error`, and no method). This core
        // never sends requests, so there is nothing to match it to, and it is not an invalid request.
        if obj.contains_key("result") || obj.contains_key("error") {
            return Routed::Silent;
        }
        return if id.is_some() {
            Routed::Reply(error_reply(reply_id, code::INVALID_REQUEST, "invalid request: no string `method`"))
        } else {
            Routed::Silent
        };
    };
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return if id.is_some() {
            Routed::Reply(error_reply(reply_id, code::INVALID_REQUEST, "invalid request: `jsonrpc` must be \"2.0\""))
        } else {
            Routed::Silent
        };
    }
    if id.is_none() {
        return Routed::Silent;
    }
    let params = obj.get("params").cloned().unwrap_or(Value::Null);
    match method {
        "initialize" => {
            let asked = params.get("protocolVersion").and_then(Value::as_str);
            let version = match asked {
                Some(v) if SUPPORTED_PROTOCOLS.contains(&v) => v,
                _ => LATEST_PROTOCOL,
            };
            let info = server.info();
            let mut result = json!({
                "protocolVersion": version,
                "capabilities": {"tools": {"listChanged": false}},
                "serverInfo": {"name": info.name, "version": info.version},
            });
            if let Some(i) = info.instructions {
                result["instructions"] = Value::String(i);
            }
            Routed::Reply(ok_reply(reply_id, result))
        }
        "ping" => Routed::Reply(ok_reply(reply_id, json!({}))),
        "tools/list" => {
            let tools: Vec<Value> = server.tools().iter().map(Tool::to_json).collect();
            Routed::Reply(ok_reply(reply_id, json!({"tools": tools})))
        }
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Routed::Reply(error_reply(reply_id, code::INVALID_PARAMS, "tools/call needs a string `name`"));
            };
            let arguments = match params.get("arguments") {
                None | Some(Value::Null) => json!({}),
                Some(v) if v.is_object() => v.clone(),
                Some(_) => {
                    return Routed::Reply(error_reply(
                        reply_id,
                        code::INVALID_PARAMS,
                        "tools/call `arguments` must be an object",
                    ))
                }
            };
            Routed::Call { id: reply_id, name: name.to_string(), arguments }
        }
        // Optional capabilities this core does not advertise. Answered empty rather than as an error so a permissive
        // client that asks anyway does not log noise.
        "resources/list" => Routed::Reply(ok_reply(reply_id, json!({"resources": []}))),
        "resources/templates/list" => Routed::Reply(ok_reply(reply_id, json!({"resourceTemplates": []}))),
        "prompts/list" => Routed::Reply(ok_reply(reply_id, json!({"prompts": []}))),
        other => Routed::Reply(error_reply(reply_id, code::METHOD_NOT_FOUND, format!("method not found: {other}"))),
    }
}

/// The reply to a `tools/call` that [`route`] handed back.
#[must_use]
pub fn call_response(id: Value, outcome: Result<ToolResult, CallError>) -> Value {
    match outcome {
        Ok(r) => ok_reply(id, r.to_json()),
        Err(e) => {
            let (c, m) = e.code_and_message();
            error_reply(id, c, m)
        }
    }
}

/// The whole job for a synchronous server: one line in, the reply line out (`None` for a notification).
pub fn handle_line<H: Handler + ?Sized>(server: &H, line: &str) -> Option<String> {
    let reply = match route(server, line) {
        Routed::Silent => return None,
        Routed::Reply(v) => v,
        Routed::Call { id, name, arguments } => call_response(id, server.call(&name, arguments)),
    };
    Some(reply.to_string())
}

/// A blocking newline-delimited stdio loop: read a line, [`handle_line`], write the reply and a newline, flush.
///
/// # Errors
/// An I/O error on the reader or writer.
pub fn serve_stdio<H: Handler + ?Sized, R: BufRead, W: Write>(server: &H, reader: R, mut writer: W) -> std::io::Result<()> {
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        if let Some(reply) = handle_line(server, &line) {
            writer.write_all(reply.as_bytes())?;
            writer.write_all(b"\n")?;
            writer.flush()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
