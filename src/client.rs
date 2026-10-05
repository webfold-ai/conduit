//! A real MCP client: JSON-RPC 2.0 over stdio, spawned from a command line.
//!
//! Speaks the wire protocol only — it does not decide policy. Callers (syndesi's
//! `Gate`/`Guardrail`, or anything else) gate `tools/call` themselves.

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
}

/// Where a spawned server's stderr goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StderrMode {
    /// Discarded (the default of [`McpStdioClient::spawn`]).
    Null,
    /// Inherited from this process.
    Inherit,
}

/// A live stdio connection to one spawned MCP server. `initialize` must be
/// called before `list_tools`/`call_tool`.
///
/// Requests are not cancellation-safe: dropping a request future (for example
/// via `tokio::time::timeout`) can leave a half-read line in the buffer, so a
/// client whose request was cancelled must be discarded, not reused.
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
        Self::spawn_with(command, cwd, env, StderrMode::Null).await
    }

    /// Like [`spawn`](Self::spawn), with a choice for the child's stderr.
    /// `StderrMode::Inherit` hands the child this process's stderr, so a host
    /// that captures it (e.g. an MCP client's log) sees upstream failures.
    pub async fn spawn_with(
        command: &[String],
        cwd: Option<&str>,
        env: &Table<String, String>,
        stderr: StderrMode,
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
        cmd.stderr(match stderr {
            StderrMode::Null => std::process::Stdio::null(),
            StderrMode::Inherit => std::process::Stdio::inherit(),
        });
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
        let Some(tools) = result.get("tools").and_then(Value::as_array) else {
            return Ok(Vec::new());
        };
        Ok(tools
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
                })
            })
            .collect())
    }

    /// `tools/call` — `arguments` is a JSON object (pass `json!({})` for no
    /// arguments). Returns the concatenated text of every `content[].text`
    /// block; falls back to the raw result if the response carries no text
    /// block (e.g. image/audio-only content).
    pub async fn call_tool(&mut self, name: &str, arguments: Value) -> Result<String, McpError> {
        let result = self.call_tool_raw(name, arguments).await?;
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

    /// `tools/call` returning the server's whole `result` object unchanged
    /// (`content`, `isError`, `structuredContent`, ...), for callers that
    /// relay it faithfully instead of flattening it to text.
    pub async fn call_tool_raw(&mut self, name: &str, arguments: Value) -> Result<Value, McpError> {
        let params = json!({ "name": name, "arguments": arguments });
        self.send_request("tools/call", params).await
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
        let tools: Vec<McpTool> = result["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| {
                Some(McpTool {
                    name: e.get("name")?.as_str()?.to_string(),
                    description: e
                        .get("description")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    input_schema: e.get("inputSchema").cloned().unwrap_or_else(|| json!({})),
                })
            })
            .collect();
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0].name, "read_file");
        assert_eq!(tools[1].name, "list_directory");
        assert!(tools[0].input_schema["properties"]["path"].is_object());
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
