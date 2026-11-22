//! A real MCP client: JSON-RPC 2.0 over stdio, spawned from a command line.
//!
//! Speaks the wire protocol only — it does not decide policy. Callers (syndesi's
//! `Gate`/`Guardrail`, or anything else) gate `tools/call` themselves.

use crate::tool_annotations::ToolAnnotations;
use hashtrinity::Error;
use hashtrinity::Table;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

#[derive(Error, Debug)]
pub enum McpError {
    #[error("failed to spawn MCP server: {0}")]
    Spawn(String),
    #[error("MCP I/O error: {0}")]
    Io(String),
    #[error("MCP server closed the connection")]
    Closed,
    #[error("MCP RPC error: {0}")]
    Rpc(String),
    #[error("MCP protocol error: {0}")]
    Protocol(String),
}

/// One tool a server advertised via `tools/list`. `input_schema` is kept as the
/// raw JSON Schema value — relayed verbatim (e.g. when federating this tool
/// behind another server) rather than modeled as a typed schema.
#[derive(Clone, Debug)]
pub struct McpTool {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    /// MCP tool annotations as advertised (`readOnlyHint`, `destructiveHint`, ...),
    /// `None` when the server declared none. The telos gate classifies calls by these
    /// (`crate::telos_gate`); they are the server's own claim, not verified here.
    pub annotations: Option<ToolAnnotations>,
}

/// A live stdio connection to one spawned MCP server. `initialize` must be
/// called before `list_tools`/`call_tool`.
pub struct McpStdioClient {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl McpStdioClient {
    /// Spawn `command[0] command[1..]` with `cwd`/`env` applied, piping
    /// stdin/stdout for JSON-RPC. Stderr is discarded (`Stdio::null`) — server
    /// logs there are diagnostic only, and leaving it unread risks the pipe
    /// filling and blocking the child once it writes enough.
    pub async fn spawn(
        command: &[String],
        cwd: Option<&str>,
        env: &Table<String, String>,
    ) -> Result<Self, McpError> {
        let Some(program) = command.first() else {
            return Err(McpError::Spawn("empty command".into()));
        };
        let mut cmd = Command::new(program);
        cmd.args(&command[1..]);
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
        cmd.stdin(std::process::Stdio::piped());
        cmd.stdout(std::process::Stdio::piped());
        cmd.stderr(std::process::Stdio::null());
        cmd.kill_on_drop(true);
        let mut child = cmd.spawn().map_err(|e| McpError::Spawn(e.to_string()))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| McpError::Spawn("no stdin pipe".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| McpError::Spawn("no stdout pipe".into()))?;
        Ok(Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            next_id: 0,
        })
    }

    /// The MCP handshake: `initialize` request, then the `notifications/initialized`
    /// notification. Must be called once before any other request.
    pub async fn initialize(
        &mut self,
        client_name: &str,
        client_version: &str,
    ) -> Result<(), McpError> {
        let params = json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": { "name": client_name, "version": client_version },
        });
        self.send_request("initialize", params).await?;
        self.send_notification("notifications/initialized", json!({}))
            .await
    }

    /// `tools/list` — every tool this server advertises.
    pub async fn list_tools(&mut self) -> Result<Vec<McpTool>, McpError> {
        let result = self.send_request("tools/list", json!({})).await?;
        Ok(parse_tools(&result))
    }

    /// `tools/call` — `arguments` is a JSON object (pass `json!({})` for no
    /// arguments). Returns the concatenated text of every `content[].text`
    /// block; falls back to the raw result if the response carries no text
    /// block (e.g. image/audio-only content).
    pub async fn call_tool(&mut self, name: &str, arguments: Value) -> Result<String, McpError> {
        self.call_tool_with_meta(name, arguments, None).await
    }

    /// `tools/call` with an MCP `_meta` object on the request (a host-supplied
    /// side channel, never model-controlled). `sre-mcp` reads
    /// `sre-core/investigation_id` and `sre-core/caller` from it and shows them
    /// to its action gate. `None` sends exactly what [`Self::call_tool`] always sent.
    pub async fn call_tool_with_meta(
        &mut self,
        name: &str,
        arguments: Value,
        meta: Option<Value>,
    ) -> Result<String, McpError> {
        let mut params = json!({ "name": name, "arguments": arguments });
        if let (Some(m), Some(obj)) = (meta, params.as_object_mut()) {
            obj.insert("_meta".to_string(), m);
        }
        let result = self.send_request("tools/call", params).await?;
        let Some(content) = result.get("content").and_then(Value::as_array) else {
            return Ok(result.to_string());
        };
        let mut out = String::new();
        for block in content {
            if let Some(text) = block.get("text").and_then(Value::as_str) {
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(text);
            }
        }
        if out.is_empty() {
            out = result.to_string();
        }
        Ok(out)
    }

    /// Ask the child to exit. Best-effort; the process is also killed on drop
    /// (`kill_on_drop`) so this is for a clean shutdown, not a required call.
    pub async fn shutdown(mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }

    async fn send_request(&mut self, method: &str, params: Value) -> Result<Value, McpError> {
        self.next_id += 1;
        let id = self.next_id;
        let line = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.write_line(&line.to_string()).await?;
        loop {
            let resp = self.read_line().await?;
            let resp = resp.trim();
            if resp.is_empty() {
                continue;
            }
            let parsed: Value = serde_json::from_str(resp)
                .map_err(|e| McpError::Protocol(format!("invalid JSON-RPC line: {e}: {resp}")))?;
            // A line with no top-level "id" (or a mismatched one) is a
            // server-initiated notification (progress/log), not our reply —
            // skip it and keep reading.
            let line_id = parsed.get("id").and_then(Value::as_u64);
            if line_id != Some(id) {
                continue;
            }
            if let Some(err) = parsed.get("error") {
                return Err(McpError::Rpc(err.to_string()));
            }
            return parsed
                .get("result")
                .cloned()
                .ok_or_else(|| McpError::Rpc(format!("no result/error in response: {resp}")));
        }
    }

    async fn send_notification(&mut self, method: &str, params: Value) -> Result<(), McpError> {
        let line = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        self.write_line(&line.to_string()).await
    }

    async fn write_line(&mut self, line: &str) -> Result<(), McpError> {
        self.stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| McpError::Io(e.to_string()))?;
        self.stdin
            .write_all(b"\n")
            .await
            .map_err(|e| McpError::Io(e.to_string()))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| McpError::Io(e.to_string()))
    }

    async fn read_line(&mut self) -> Result<String, McpError> {
        let mut line = String::new();
        let n = self
            .stdout
            .read_line(&mut line)
            .await
            .map_err(|e| McpError::Io(e.to_string()))?;
        if n == 0 {
            return Err(McpError::Closed);
        }
        Ok(line)
    }
}

/// Every well-formed entry of a `tools/list` result (entries without a string
/// `name` are skipped).
pub(crate) fn parse_tools(result: &Value) -> Vec<McpTool> {
    let Some(tools) = result.get("tools").and_then(Value::as_array) else {
        return Vec::new();
    };
    tools
        .iter()
        .filter_map(|e| {
            let name = e.get("name")?.as_str()?.to_string();
            let description = e
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let input_schema = e.get("inputSchema").cloned().unwrap_or_else(|| json!({}));
            Some(McpTool {
                name,
                description,
                input_schema,
                annotations: ToolAnnotations::from_tool_entry(e),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_tools_parses_a_real_tools_list_response() {
        // A trimmed real response captured from @modelcontextprotocol/server-filesystem.
        let result: Value = serde_json::from_str(
            r#"{"tools":[{"name":"read_file","description":"Read a file","inputSchema":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}},{"name":"list_directory","description":"List a directory","inputSchema":{"type":"object","properties":{"path":{"type":"string"}}}}]}"#,
        )
        .unwrap();
        let tools = parse_tools(&result);
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0].name, "read_file");
        assert_eq!(tools[1].name, "list_directory");
        assert!(tools[0].input_schema["properties"]["path"].is_object());
    }

    #[test]
    fn list_tools_keeps_the_annotations_sre_mcp_advertises() {
        // The shape `sre-mcp` emits (sre/src/mcp/server.rs `tools_list`).
        let result: Value = serde_json::from_str(
            r#"{"tools":[
              {"name":"prometheus_query","description":"q","inputSchema":{"type":"object"},
               "annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":true},
               "_meta":{"sre-core/side_effect":"read_only","sre-core/integration":"prometheus"}},
              {"name":"argocd_sync","description":"s","inputSchema":{"type":"object"},
               "annotations":{"readOnlyHint":false,"destructiveHint":true,"idempotentHint":false,"openWorldHint":true}},
              {"name":"legacy","description":"none declared","inputSchema":{"type":"object"}}]}"#,
        )
        .unwrap();
        let tools = parse_tools(&result);
        assert_eq!(tools.len(), 3);
        let class = |i: usize| crate::tool_annotations::classify(tools[i].annotations.as_ref());
        assert_eq!(class(0), crate::tool_annotations::GateClass::ReadOnly);
        assert_eq!(class(1), crate::tool_annotations::GateClass::Destructive);
        assert_eq!(class(2), crate::tool_annotations::GateClass::Write);
        assert!(tools[2].annotations.is_none());
    }

    /// End-to-end against a REAL MCP server over stdio — the reference
    /// filesystem server from the MCP SDK, via `npx`. Ignored by default
    /// (needs network + npm registry access the first time); run with
    /// `cargo test -- --ignored`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn live_roundtrip_against_real_mcp_filesystem_server() {
        let dir = std::env::temp_dir().join(format!("conduit-it-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("hello.txt"), b"hello mcp").unwrap();

        let command = vec![
            "npx".to_string(),
            "-y".to_string(),
            "@modelcontextprotocol/server-filesystem".to_string(),
            dir.to_string_lossy().to_string(),
        ];
        let mut client = McpStdioClient::spawn(&command, None, &Table::new())
            .await
            .expect("spawn");
        client
            .initialize("conduit-test", "0.1")
            .await
            .expect("initialize");

        let tools = client.list_tools().await.expect("list_tools");
        assert!(
            tools
                .iter()
                .any(|t| t.name == "read_text_file" || t.name == "read_file"),
            "expected a read tool, got: {:?}",
            tools.iter().map(|t| &t.name).collect::<Vec<_>>()
        );

        let read_tool = if tools.iter().any(|t| t.name == "read_text_file") {
            "read_text_file"
        } else {
            "read_file"
        };
        let content = client
            .call_tool(
                read_tool,
                json!({ "path": dir.join("hello.txt").to_string_lossy() }),
            )
            .await
            .expect("call_tool");
        assert!(content.contains("hello mcp"), "got: {content}");

        client.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
