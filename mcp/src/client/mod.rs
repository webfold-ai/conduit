//! The MCP **client** half: a blocking, runtime-free client over the two transports MCP defines for tool servers, a
//! spawned process speaking newline-delimited JSON ([`StdioSession`]) and a remote endpoint speaking Streamable HTTP
//! ([`HttpSession`]). Both drive the same lifecycle (`initialize`, `tools/list`, `tools/call`) behind [`McpTransport`].
//!
//! Moved here from `telos-agent`, where it was written and tested, so the three other places that needed an MCP client
//! (conduit's own federation, which could not reach a remote endpoint at all, and any future agent) use one
//! implementation. Every failure is a typed `Err` and never a success: a non-2xx status, a body that is not a JSON-RPC
//! object, a JSON-RPC `error`, a deadline, a protocol line that cannot be trusted, a child that exited. A server's
//! output never decides how much memory this process holds (bounded lines and bodies).
//!
//! It is synchronous on purpose, so a blocking caller uses it as it is and an async caller wraps a call in
//! `spawn_blocking`. Enable with the `client` cargo feature.

pub mod http;
pub mod stdio;

pub use http::HttpSession;
pub use stdio::{ClientIdentity, StdioSession, StdioSpec};

/// One tool as the server advertised it (`tools/list`).
#[derive(Clone, Debug)]
pub struct RemoteTool {
    pub name: String,
    pub description: String,
    /// The server's `inputSchema`. Required: a missing schema is a typed
    /// refusal, never a fabricated empty one.
    pub input_schema: serde_json::Value,
    /// The server's own `annotations` object (`readOnlyHint`, `destructiveHint`, ...) exactly as advertised, `None` when
    /// the server declared none. A claim by the server, not verified here.
    pub annotations: Option<serde_json::Value>,
}

/// The server's identity from its `initialize` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerInfo {
    pub name: String,
    pub version: String,
    /// The revision the server negotiated. Recorded, not enforced: the three
    /// methods this client issues are unchanged across the revisions it speaks
    /// (see [`stdio::PROTOCOL_VERSION`]).
    pub protocol_version: String,
}

/// One `content` block from a `tools/call` result. A block this client does not
/// model is kept verbatim — it is never dropped on the floor.
#[derive(Clone, Debug)]
pub enum Content {
    Text(String),
    Other(serde_json::Value),
}

impl Content {
    /// The block as text: a text block as it is, any other block as its JSON.
    pub fn render(&self) -> String {
        match self {
            Content::Text(text) => text.clone(),
            Content::Other(value) => value.to_string(),
        }
    }
}

/// What `tools/call` returned.
#[derive(Clone, Debug)]
pub struct ToolOutcome {
    pub content: Vec<Content>,
    /// The server's own verdict on the call. `true` is a failure the server
    /// handled, which is data, not a transport error.
    pub is_error: bool,
}

impl ToolOutcome {
    /// The blocks joined by newlines, for the tool result the model reads.
    pub fn render(&self) -> String {
        if self.content.is_empty() {
            return "(the server returned no content)".into();
        }
        self.content
            .iter()
            .map(Content::render)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// The client side of one MCP server connection. [`StdioSession`] (a spawned
/// child) and [`HttpSession`] (a bound endpoint) are the two implementations;
/// both drive the same lifecycle and register through the same checks, so what
/// the model is offered does not depend on which one is bound.
pub trait McpTransport: Send {
    /// Spawn/connect and complete the `initialize` handshake.
    fn initialize(&mut self) -> Result<ServerInfo, String>;
    /// `tools/list`: everything the server advertises.
    fn list_tools(&mut self) -> Result<Vec<RemoteTool>, String>;
    /// `tools/call`.
    fn call_tool(&mut self, tool: &str, args: &serde_json::Value) -> Result<ToolOutcome, String>;
    /// `tools/call` with an MCP `_meta` object on the request: a host-supplied side channel, never model-controlled.
    ///
    /// The default refuses a `Some(meta)` rather than dropping it. A transport that cannot forward `_meta` must say so,
    /// because a server may act on it (an action gate reading the caller), and a silently dropped `_meta` would look
    /// exactly like a call that had none. Both transports in this crate override it.
    fn call_tool_with_meta(
        &mut self,
        tool: &str,
        args: &serde_json::Value,
        meta: Option<&serde_json::Value>,
    ) -> Result<ToolOutcome, String> {
        match meta {
            None => self.call_tool(tool, args),
            Some(_) => Err("this transport does not forward `_meta` on tools/call".into()),
        }
    }
}

