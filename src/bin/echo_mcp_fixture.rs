//! echo_mcp_fixture — a minimal, real MCP stdio server. Used only as a test
//! fixture for `agent_loop_dispatch`'s integration test
//! (`dispatches_a_real_call_through_a_real_stdio_upstream`), so that test
//! proves `ConduitDispatch` dispatches through a real subprocess speaking
//! real JSON-RPC 2.0 over stdio, not a fake trait object standing in for
//! one.
//!
//! Speaks exactly the three methods `conduit::client::McpStdioClient`
//! sends: `initialize`, `tools/list` (advertises one tool, `echo`), and
//! `tools/call` (echoes back the `text` argument). Everything else about
//! MCP wire-protocol/federation is real, unmodified `conduit` code — this
//! binary only stands in for a real upstream tool server.

use serde_json::{json, Value};
use std::io::{self, BufRead, Write};

fn main() {
    let stdin = io::stdin();
    let mut stdout = io::stdout();

    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(req) = serde_json::from_str::<Value>(line) else {
            continue;
        };

        // A line with no "id" is a notification (e.g.
        // `notifications/initialized`) — never reply to one.
        let Some(id) = req.get("id").cloned() else {
            continue;
        };
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");

        let result = match method {
            "initialize" => json!({}),
            "tools/list" => json!({
                "tools": [{
                    "name": "echo",
                    "description": "Echo the input back",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "text": { "type": "string" } },
                        "required": ["text"]
                    }
                }]
            }),
            "tools/call" => {
                let text = req
                    .get("params")
                    .and_then(|p| p.get("arguments"))
                    .and_then(|a| a.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                json!({ "content": [{ "type": "text", "text": text }] })
            }
            _ => json!({}),
        };

        let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
        if writeln!(stdout, "{resp}").is_err() {
            break;
        }
        let _ = stdout.flush();
    }
}
