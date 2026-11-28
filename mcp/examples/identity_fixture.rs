//! A stdio server that reports the client's own `clientInfo` back as its `serverInfo`, so a test can see what the client
//! announced.
use serde_json::{json, Value};
use std::io::{BufRead, Write};

fn main() {
    let stdin = std::io::stdin();
    let mut out = std::io::stdout();
    for line in stdin.lock().lines() {
        let line = line.unwrap();
        let Ok(v) = serde_json::from_str::<Value>(&line) else { continue };
        if v["method"] == "initialize" {
            let c = &v["params"]["clientInfo"];
            let reply = json!({"jsonrpc": "2.0", "id": v["id"], "result": {
                "protocolVersion": "2025-06-18",
                "serverInfo": {"name": format!("{}@{}", c["name"].as_str().unwrap_or("?"), c["version"].as_str().unwrap_or("?")), "version": "0"},
                "capabilities": {}
            }});
            writeln!(out, "{reply}").unwrap();
            out.flush().unwrap();
        }
    }
}
