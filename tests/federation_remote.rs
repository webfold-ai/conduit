//! `federation::spawn_upstreams` with a `McpConfig::Remote` upstream, against a raw-socket HTTP/1.1 MCP server on an
//! OS-assigned port: no mock, a real TCP connection. This is the transport `docs/REMOTE-MCP.md` said was not implemented.

use conduit::federation::{build_catalog, call_federated, spawn_upstreams, McpConfig, McpRemoteConfig};
use hashtrinity::Table;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct Seen {
    headers: BTreeMap<String, String>,
    body: Value,
}

struct Server {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

/// `status` for every request when it is not 200; otherwise a small MCP server with one annotated tool.
fn serve(status: u16) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let log = log.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let mut headers = BTreeMap::new();
                    loop {
                        let mut h = String::new();
                        reader.read_line(&mut h).unwrap();
                        let h = h.trim_end();
                        if h.is_empty() {
                            break;
                        }
                        if let Some((k, v)) = h.split_once(':') {
                            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                        }
                    }
                    let len: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
                    let mut body = vec![0u8; len];
                    reader.read_exact(&mut body).unwrap();
                    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                    log.lock().unwrap().push(Seen { headers, body: body.clone() });
                    let id = body["id"].clone();
                    let (code, extra, payload) = if status != 200 {
                        (status, String::new(), "denied".to_string())
                    } else {
                        match body["method"].as_str() {
                            Some("initialize") => (
                                200,
                                "Mcp-Session-Id: s-1\r\n".to_string(),
                                json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-06-18","serverInfo":{"name":"board","version":"1"},"capabilities":{}}}).to_string(),
                            ),
                            Some("notifications/initialized") => (202, String::new(), String::new()),
                            Some("tools/list") => (
                                200,
                                String::new(),
                                json!({"jsonrpc":"2.0","id":id,"result":{"tools":[
                                    {"name":"list_tasks","description":"lists","inputSchema":{"type":"object"},"annotations":{"readOnlyHint":true}},
                                    {"name":"delete_task","description":"deletes","inputSchema":{"type":"object"},"annotations":{"destructiveHint":true}}
                                ]}}).to_string(),
                            ),
                            Some("tools/call") => (
                                200,
                                String::new(),
                                json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":format!("ran {}", body["params"]["name"].as_str().unwrap_or("?"))}],"isError":false}}).to_string(),
                            ),
                            _ => (400, String::new(), "no".to_string()),
                        }
                    };
                    let ctype = if payload.starts_with('{') { "application/json" } else { "text/plain" };
                    let head = format!("HTTP/1.1 {code} X\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\n{extra}\r\n", payload.len());
                    let mut out = stream.try_clone().unwrap();
                    if out.write_all(head.as_bytes()).is_err() || out.write_all(payload.as_bytes()).is_err() {
                        return;
                    }
                }
            });
        }
    });
    Server { url, seen }
}

fn remote(url: &str, headers: &[(&str, &str)], enabled: bool, timeout: Option<u64>) -> McpConfig {
    let mut table = Table::new();
    for (k, v) in headers {
        table.insert((*k).to_string(), (*v).to_string());
    }
    McpConfig::Remote(McpRemoteConfig { url: url.into(), headers: table, enabled, timeout })
}

fn servers(entries: Vec<(&str, McpConfig)>) -> Table<String, McpConfig> {
    let mut t = Table::new();
    for (name, cfg) in entries {
        t.insert(name.to_string(), cfg);
    }
    t
}

#[tokio::test]
async fn a_remote_upstream_joins_the_catalog_and_a_federated_call_reaches_it_over_a_real_socket() {
    let s = serve(200);
    let (mut upstreams, skipped) =
        spawn_upstreams(&servers(vec![("board", remote(&s.url, &[("Authorization", "Bearer t0k"), ("X-Tenant", "acme")], true, None))])).await;
    assert!(skipped.is_empty(), "{skipped:?}");
    assert_eq!(upstreams.len(), 1);

    let catalog = build_catalog(&mut upstreams).await;
    let names: Vec<_> = catalog.iter().map(|e| e.prefixed_name.as_str()).collect();
    assert_eq!(names, ["board_list_tasks", "board_delete_task"]);
    // the server's own annotations arrive, so the telos gate can classify the call
    let list = &catalog[0].tool;
    let delete = &catalog[1].tool;
    assert_eq!(format!("{:?}", list.annotations).contains("true"), true, "{:?}", list.annotations);
    assert!(list.annotations.is_some() && delete.annotations.is_some());
    assert_ne!(format!("{:?}", list.annotations), format!("{:?}", delete.annotations), "read-only and destructive differ");

    let out = call_federated(&catalog, &mut upstreams, "board_list_tasks", json!({})).await.expect("a federated tool").unwrap();
    assert_eq!(out, "ran list_tasks", "the call carries the ORIGINAL tool name, not the prefixed one");
    assert!(call_federated(&catalog, &mut upstreams, "board_nope", json!({})).await.is_none());

    let seen = s.seen.lock().unwrap();
    let methods: Vec<_> = seen.iter().map(|r| r.body["method"].as_str().unwrap().to_string()).collect();
    assert_eq!(methods, ["initialize", "notifications/initialized", "tools/list", "tools/call"]);
    for r in seen.iter() {
        assert_eq!(r.headers.get("authorization").map(String::as_str), Some("Bearer t0k"), "configured headers ride on every request");
        assert_eq!(r.headers.get("x-tenant").map(String::as_str), Some("acme"));
    }
    assert_eq!(seen[0].body["params"]["clientInfo"]["name"], "conduit");
    assert!(!seen[0].headers.contains_key("mcp-session-id"));
    assert_eq!(seen[2].headers.get("mcp-session-id").map(String::as_str), Some("s-1"), "the assigned session is sent back");
}

#[tokio::test]
async fn meta_is_forwarded_to_a_remote_upstream_and_not_dropped() {
    let s = serve(200);
    let (mut upstreams, _) = spawn_upstreams(&servers(vec![("board", remote(&s.url, &[], true, None))])).await;
    let client = &mut upstreams[0].client;
    client.call_tool_with_meta("list_tasks", json!({}), Some(json!({"sre-core/caller": "alice"}))).await.unwrap();
    client.call_tool("list_tasks", json!({})).await.unwrap();
    let seen = s.seen.lock().unwrap();
    let calls: Vec<_> = seen.iter().filter(|r| r.body["method"] == "tools/call").collect();
    assert_eq!(calls[0].body["params"]["_meta"], json!({"sre-core/caller": "alice"}));
    assert!(calls[1].body["params"].get("_meta").is_none());
}

#[tokio::test]
async fn a_remote_that_cannot_be_reached_or_refuses_is_reported_not_silently_dropped_and_is_not_called_unimplemented() {
    let refused = serve(401);
    let (upstreams, skipped) = spawn_upstreams(&servers(vec![
        ("down", remote("http://127.0.0.1:1/mcp", &[], true, Some(2_000))),
        ("denied", remote(&refused.url, &[], true, None)),
        ("badurl", remote("ftp://x/mcp", &[], true, None)),
        ("zero", remote("http://127.0.0.1:1/mcp", &[], true, Some(0))),
        ("crlf", remote("http://127.0.0.1:1/mcp", &[("X-A", "a\r\nX-B: b")], true, None)),
    ]))
    .await;
    assert!(upstreams.is_empty());
    assert_eq!(skipped.len(), 5, "{skipped:?}");
    let find = |name: &str| skipped.iter().find(|s| s.starts_with(&format!("{name}:"))).unwrap_or_else(|| panic!("{name} in {skipped:?}"));
    assert!(find("down").contains("initialize failed"));
    assert!(find("denied").contains("401"), "{}", find("denied"));
    assert!(find("badurl").contains("http://"));
    assert!(find("zero").contains("timeout_ms"));
    assert!(find("crlf").contains("plain line"));
    assert!(skipped.iter().all(|s| !s.contains("not implemented")), "{skipped:?}");
}

#[tokio::test]
async fn a_disabled_remote_is_off_not_a_skip() {
    let s = serve(200);
    let (upstreams, skipped) = spawn_upstreams(&servers(vec![("board", remote(&s.url, &[], false, None))])).await;
    assert!(upstreams.is_empty() && skipped.is_empty());
    assert!(s.seen.lock().unwrap().is_empty(), "a disabled upstream is never contacted");
}
