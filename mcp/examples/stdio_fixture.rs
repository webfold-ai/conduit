//! A stdio MCP server for the client's tests, built on the crate's own server core. `FIXTURE_MODE` picks a misbehaviour:
//! unset is a well-behaved server; `garbage` answers `tools/list` with a line that is not JSON; `bigline` answers it with a
//! line larger than the client's bound; `silent_after_init` never answers anything after the handshake.
use conduit_mcp::{handle_line, CallError, Describe, Handler, ServerInfo, Tool, ToolResult};
use serde_json::{json, Value};
use std::io::{BufRead, Write};

struct Fixture;

impl Describe for Fixture {
    fn info(&self) -> ServerInfo {
        ServerInfo::new("stdio-fixture", "1.2.3")
    }
    fn tools(&self) -> Vec<Tool> {
        vec![
            Tool::new("echo", "echoes s", json!({"type": "object", "properties": {"s": {"type": "string"}}})),
            Tool::new("fail", "a tool that ran and failed", json!({"type": "object"})),
            Tool::new("sleep", "sleeps ms", json!({"type": "object"})),
            Tool::new("exit", "ends the process", json!({"type": "object"})),
        ]
    }
}

impl Handler for Fixture {
    fn call(&self, name: &str, arguments: Value) -> Result<ToolResult, CallError> {
        match name {
            "echo" => Ok(ToolResult::text(arguments["s"].as_str().unwrap_or("").to_string())),
            "fail" => Ok(ToolResult::error("it failed")),
            "sleep" => {
                std::thread::sleep(std::time::Duration::from_millis(arguments["ms"].as_u64().unwrap_or(0)));
                Ok(ToolResult::text("woke"))
            }
            "exit" => std::process::exit(3),
            other => Err(CallError::UnknownTool(other.into())),
        }
    }
}

fn main() {
    let mode = std::env::var("FIXTURE_MODE").unwrap_or_default();
    let stdin = std::io::stdin();
    let mut out = std::io::stdout();
    let mut initialized = false;
    for line in stdin.lock().lines() {
        let line = line.unwrap();
        if line.trim().is_empty() {
            continue;
        }
        let is_list = line.contains("\"tools/list\"");
        if mode == "silent_after_init" && initialized {
            continue;
        }
        if line.contains("\"initialize\"") {
            initialized = true;
        }
        if is_list && mode == "garbage" {
            writeln!(out, "this is not json").unwrap();
            out.flush().unwrap();
            continue;
        }
        if is_list && mode == "bigline" {
            writeln!(out, "{}", "x".repeat(2 << 20)).unwrap();
            out.flush().unwrap();
            continue;
        }
        if let Some(reply) = handle_line(&Fixture, &line) {
            writeln!(out, "{reply}").unwrap();
            out.flush().unwrap();
        }
    }
}
