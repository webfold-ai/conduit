//! The remote half of federation: an MCP server reached over Streamable HTTP, behind the same async surface as a local
//! stdio upstream.
//!
//! The transport is `conduit-mcp`'s blocking [`HttpSession`] (one implementation, moved out of `telos-agent`, with typed
//! errors, bounded bodies, deadlines and `Mcp-Session-Id` tracking). Every call runs on the blocking pool, so this crate's
//! async callers never block a runtime worker on a network round trip. [`McpClient`] is the one type federation holds, so
//! `build_catalog`, `call_federated` and the hooks path need no change for a remote upstream.

use crate::client::{McpError, McpStdioClient, McpTool};
use crate::federation::McpRemoteConfig;
use crate::tool_annotations::ToolAnnotations;
use conduit_mcp::client::{ClientIdentity, HttpSession, McpTransport, StdioSpec};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// The deadline when a remote entry sets none: the shared client's own default.
const DEFAULT_TIMEOUT_MS: u64 = conduit_mcp::client::stdio::DEFAULT_TIMEOUT_MS;

/// A connection to one remote MCP endpoint. Constructed unconnected; [`RemoteClient::initialize`] opens the session.
pub struct RemoteClient {
    spec: StdioSpec,
    session: Arc<Mutex<Option<HttpSession>>>,
}

impl RemoteClient {
    /// Build a client for `name` from its config entry. Nothing is sent yet.
    ///
    /// # Errors
    /// [`McpError::Spawn`] with the sentence naming the rule the entry breaks (a non-http URL, a bad header, a deadline
    /// of 0 or over the ceiling).
    pub fn new(name: &str, cfg: &McpRemoteConfig) -> Result<Self, McpError> {
        let headers: BTreeMap<String, String> = cfg.headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let spec = StdioSpec {
            name: name.to_string(),
            command: None,
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            url: Some(cfg.url.clone()),
            token: None,
            headers,
            timeout_ms: cfg.timeout.unwrap_or(DEFAULT_TIMEOUT_MS),
        };
        spec.validate().map_err(McpError::Spawn)?;
        Ok(Self { spec, session: Arc::new(Mutex::new(None)) })
    }

    async fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Option<HttpSession>) -> Result<T, String> + Send + 'static,
    ) -> Result<T, McpError> {
        let session = Arc::clone(&self.session);
        tokio::task::spawn_blocking(move || {
            let mut guard = session.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            f(&mut guard)
        })
        .await
        .map_err(|e| McpError::Io(format!("the blocking task failed: {e}")))?
        .map_err(McpError::Protocol)
    }

    /// The MCP handshake over HTTP.
    ///
    /// # Errors
    /// [`McpError::Protocol`] carrying the shared client's own sentence (status, JSON-RPC error, deadline, bad body).
    pub async fn initialize(&mut self, client_name: &str, client_version: &str) -> Result<(), McpError> {
        let spec = self.spec.clone();
        let identity = ClientIdentity::new(client_name, client_version);
        self.blocking(move |slot| {
            let mut session = HttpSession::connect_as(&spec, identity)?;
            session.initialize()?;
            *slot = Some(session);
            Ok(())
        })
        .await
    }

    pub async fn list_tools(&mut self) -> Result<Vec<McpTool>, McpError> {
        let tools = self.blocking(|slot| connected(slot)?.list_tools()).await?;
        Ok(tools
            .into_iter()
            .map(|t| McpTool {
                annotations: t
                    .annotations
                    .as_ref()
                    .and_then(|a| ToolAnnotations::from_tool_entry(&json!({ "annotations": a }))),
                name: t.name,
                description: t.description,
                input_schema: t.input_schema,
            })
            .collect())
    }

    pub async fn call_tool(&mut self, name: &str, arguments: Value) -> Result<String, McpError> {
        self.call_tool_with_meta(name, arguments, None).await
    }

    /// `tools/call` with an MCP `_meta` object, forwarded as given.
    pub async fn call_tool_with_meta(&mut self, name: &str, arguments: Value, meta: Option<Value>) -> Result<String, McpError> {
        let name = name.to_string();
        let outcome = self
            .blocking(move |slot| connected(slot)?.call_tool_with_meta(&name, &arguments, meta.as_ref()))
            .await?;
        // Same reading as the stdio client: the server's own `isError` is data, and the result is the text of its
        // content blocks.
        Ok(outcome.render())
    }

    /// Drop the session. There is no process to reap; the endpoint is not told (Streamable HTTP has no goodbye).
    pub async fn shutdown(self) {
        *self.session.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }
}

fn connected(slot: &mut Option<HttpSession>) -> Result<&mut HttpSession, String> {
    slot.as_mut().ok_or_else(|| "the remote MCP session was not initialized".to_string())
}

/// One upstream connection, local or remote, behind one async surface.
pub enum McpClient {
    Stdio(McpStdioClient),
    Remote(RemoteClient),
}

impl McpClient {
    pub async fn initialize(&mut self, client_name: &str, client_version: &str) -> Result<(), McpError> {
        match self {
            Self::Stdio(c) => c.initialize(client_name, client_version).await,
            Self::Remote(c) => c.initialize(client_name, client_version).await,
        }
    }

    pub async fn list_tools(&mut self) -> Result<Vec<McpTool>, McpError> {
        match self {
            Self::Stdio(c) => c.list_tools().await,
            Self::Remote(c) => c.list_tools().await,
        }
    }

    pub async fn call_tool(&mut self, name: &str, arguments: Value) -> Result<String, McpError> {
        match self {
            Self::Stdio(c) => c.call_tool(name, arguments).await,
            Self::Remote(c) => c.call_tool(name, arguments).await,
        }
    }

    pub async fn call_tool_with_meta(&mut self, name: &str, arguments: Value, meta: Option<Value>) -> Result<String, McpError> {
        match self {
            Self::Stdio(c) => c.call_tool_with_meta(name, arguments, meta).await,
            Self::Remote(c) => c.call_tool_with_meta(name, arguments, meta).await,
        }
    }

    pub async fn shutdown(self) {
        match self {
            Self::Stdio(c) => c.shutdown().await,
            Self::Remote(c) => c.shutdown().await,
        }
    }
}
