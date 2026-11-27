//! The Streamable HTTP client against a raw-socket HTTP/1.1 server on an OS-assigned port: no mock, a real TCP connection.
#![cfg(feature = "client")]

use conduit_mcp::client::http::MAX_BODY_BYTES;
use conduit_mcp::client::{ClientIdentity, HttpSession, McpTransport, StdioSpec};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// One request the fixture saw.
#[derive(Clone, Debug)]
struct Seen {
    headers: BTreeMap<String, String>,
    body: Value,
}

struct Reply {
    status: u16,
    content_type: &'static str,
    headers: Vec<(&'static str, String)>,
    body: String,
    /// Close the connection without answering, after this long.
    stall: Option<Duration>,
}

impl Reply {
    fn json(body: Value) -> Self {
        Self { status: 200, content_type: "application/json", headers: vec![], body: body.to_string(), stall: None }
    }
    fn sse(body: Value) -> Self {
        Self { status: 200, content_type: "text/event-stream", headers: vec![], body: format!("event: message\ndata: {body}\n\n"), stall: None }
    }
    fn status(status: u16, body: &str) -> Self {
        Self { status, content_type: "text/plain", headers: vec![], body: body.into(), stall: None }
    }
}

struct Fixture {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

fn serve(respond: impl Fn(&Seen) -> Reply + Send + Sync + 'static) -> Fixture {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let respond = Arc::new(respond);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let (respond, log) = (respond.clone(), log.clone());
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
                    let seen = Seen { headers, body: serde_json::from_slice(&body).unwrap_or(Value::Null) };
                    log.lock().unwrap().push(seen.clone());
                    let reply = respond(&seen);
                    if let Some(stall) = reply.stall {
                        std::thread::sleep(stall);
                        return;
                    }
                    let mut out = stream.try_clone().unwrap();
                    let mut head = format!(
                        "HTTP/1.1 {} X\r\nContent-Type: {}\r\nContent-Length: {}\r\n",
                        reply.status,
                        reply.content_type,
                        reply.body.len()
                    );
                    for (k, v) in &reply.headers {
                        head.push_str(&format!("{k}: {v}\r\n"));
                    }
                    head.push_str("\r\n");
                    if out.write_all(head.as_bytes()).is_err() || out.write_all(reply.body.as_bytes()).is_err() {
                        return;
                    }
                }
            });
        }
    });
    Fixture { url, seen }
}

fn rpc_result(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// A well-behaved server: handshake, one tool, an optional session id.
fn good(session: Option<&'static str>) -> impl Fn(&Seen) -> Reply + Send + Sync + 'static {
    move |req| {
        let id = &req.body["id"];
        match req.body["method"].as_str() {
            Some("initialize") => {
                let mut r = Reply::json(rpc_result(id, json!({
                    "protocolVersion": "2025-03-26",
                    "serverInfo": {"name": "http-fixture", "version": "7"},
                    "capabilities": {"tools": {}}
                })));
                if let Some(s) = session {
                    r.headers.push(("Mcp-Session-Id", s.to_string()));
                }
                r
            }
            Some("notifications/initialized") => Reply::status(202, ""),
            Some("tools/list") => Reply::json(rpc_result(id, json!({"tools": [
                {"name": "echo", "description": "echoes", "inputSchema": {"type": "object"}, "annotations": {"readOnlyHint": true}},
                {"name": "plain", "description": "no annotations", "inputSchema": {"type": "object"}},
                {"name": "odd", "description": "annotations that are not an object", "inputSchema": {"type": "object"}, "annotations": "yes"}
            ]}))),
            Some("tools/call") => Reply::json(rpc_result(id, json!({
                "content": [{"type": "text", "text": req.body["params"]["arguments"]["s"].clone()}],
                "isError": false
            }))),
            _ => Reply::status(400, "unexpected"),
        }
    }
}

fn spec(url: &str, token: Option<&str>, timeout_ms: u64) -> StdioSpec {
    StdioSpec {
        name: "remote".into(),
        command: None,
        args: vec![],
        env: BTreeMap::new(),
        cwd: None,
        url: Some(url.into()),
        token: token.map(Into::into),
        headers: BTreeMap::new(),
        timeout_ms,
    }
}

fn session(f: &Fixture, token: Option<&str>, timeout_ms: u64) -> HttpSession {
    HttpSession::connect(&spec(&f.url, token, timeout_ms)).unwrap()
}

#[test]
fn the_handshake_lists_and_calls_over_a_real_socket() {
    let f = serve(good(None));
    let mut s = session(&f, None, 5_000);
    let info = s.initialize().unwrap();
    assert_eq!((info.name.as_str(), info.version.as_str(), info.protocol_version.as_str()), ("http-fixture", "7", "2025-03-26"));
    assert_eq!(s.list_tools().unwrap()[0].name, "echo");
    let out = s.call_tool("echo", &json!({"s": "hi"})).unwrap();
    assert_eq!(out.render(), "hi");
    let seen = f.seen.lock().unwrap();
    let methods: Vec<_> = seen.iter().map(|r| r.body["method"].as_str().unwrap().to_string()).collect();
    assert_eq!(methods, ["initialize", "notifications/initialized", "tools/list", "tools/call"]);
    assert!(seen[0].headers["accept"].contains("text/event-stream"));
    assert_eq!(seen[0].headers["content-type"], "application/json");
}

#[test]
fn the_bearer_token_is_sent_on_every_request_and_only_when_configured() {
    let f = serve(good(None));
    let mut s = session(&f, Some("sekret"), 5_000);
    s.initialize().unwrap();
    s.list_tools().unwrap();
    assert!(f.seen.lock().unwrap().iter().all(|r| r.headers.get("authorization").map(String::as_str) == Some("Bearer sekret")));
    let f = serve(good(None));
    session(&f, None, 5_000).initialize().unwrap();
    assert!(f.seen.lock().unwrap().iter().all(|r| !r.headers.contains_key("authorization")));
}

#[test]
fn a_session_id_the_server_assigns_and_the_negotiated_version_ride_on_every_later_request() {
    let f = serve(good(Some("sess-42")));
    let mut s = session(&f, None, 5_000);
    s.initialize().unwrap();
    s.list_tools().unwrap();
    s.call_tool("echo", &json!({"s": "x"})).unwrap();
    let seen = f.seen.lock().unwrap();
    assert!(!seen[0].headers.contains_key("mcp-session-id"), "the initialize request cannot carry a session yet");
    for later in &seen[1..] {
        assert_eq!(later.headers.get("mcp-session-id").map(String::as_str), Some("sess-42"), "{:?}", later.body["method"]);
        assert_eq!(later.headers.get("mcp-protocol-version").map(String::as_str), Some("2025-03-26"));
    }
}

#[test]
fn a_server_that_assigns_no_session_gets_none_invented() {
    let f = serve(good(None));
    let mut s = session(&f, None, 5_000);
    s.initialize().unwrap();
    s.list_tools().unwrap();
    assert!(f.seen.lock().unwrap().iter().all(|r| !r.headers.contains_key("mcp-session-id")));
}

#[test]
fn an_event_stream_answer_is_read_from_its_first_data_frame() {
    let f = serve(|req| {
        let id = &req.body["id"];
        match req.body["method"].as_str() {
            Some("initialize") => Reply::sse(rpc_result(id, json!({"protocolVersion": "2025-06-18", "serverInfo": {"name": "sse", "version": "1"}}))),
            Some("notifications/initialized") => Reply::status(202, ""),
            _ => Reply::sse(rpc_result(id, json!({"tools": []}))),
        }
    });
    let mut s = session(&f, None, 5_000);
    assert_eq!(s.initialize().unwrap().name, "sse");
    assert!(s.list_tools().unwrap().is_empty());
}

#[test]
fn every_way_a_remote_can_fail_is_a_typed_error_never_a_success() {
    // non-2xx, with the endpoint's own diagnosis
    let f = serve(|_| Reply::status(401, "token expired"));
    let err = session(&f, None, 5_000).initialize().unwrap_err();
    assert!(err.contains("401") && err.contains("token expired"), "{err}");
    let f = serve(|_| Reply::status(500, ""));
    assert!(session(&f, None, 5_000).initialize().unwrap_err().contains("500"));

    // a JSON-RPC error inside a 200
    let f = serve(|req| Reply::json(json!({"jsonrpc": "2.0", "id": req.body["id"], "error": {"code": -32601, "message": "nope"}})));
    let err = session(&f, None, 5_000).initialize().unwrap_err();
    assert!(err.contains("JSON-RPC error") && err.contains("nope"), "{err}");

    // neither result nor error; an answer for the wrong id; a body that is not JSON
    let f = serve(|req| Reply::json(json!({"jsonrpc": "2.0", "id": req.body["id"]})));
    assert!(session(&f, None, 5_000).initialize().unwrap_err().contains("neither"));
    // otherwise a perfectly valid initialize result: the id alone must be what makes this a refusal
    let f = serve(|_| Reply::json(rpc_result(&json!(999), json!({"protocolVersion": "2025-06-18", "serverInfo": {"name": "x", "version": "1"}}))));
    let err = session(&f, None, 5_000).initialize().unwrap_err();
    assert!(err.contains("asked for"), "{err}");
    let f = serve(|_| Reply { status: 200, content_type: "application/json", headers: vec![], body: "<html>".into(), stall: None });
    assert!(session(&f, None, 5_000).initialize().is_err());

    // an event stream with no data frame
    let f = serve(|_| Reply { status: 200, content_type: "text/event-stream", headers: vec![], body: ": keepalive\n\n".into(), stall: None });
    assert!(session(&f, None, 5_000).initialize().is_err());

    // nothing listening
    assert!(HttpSession::connect(&spec("http://127.0.0.1:1/mcp", None, 2_000)).unwrap().initialize().is_err());
}

#[test]
fn an_endpoint_that_never_answers_costs_the_deadline_not_the_turn() {
    let f = serve(|_| Reply { status: 200, content_type: "text/plain", headers: vec![], body: String::new(), stall: Some(Duration::from_secs(5)) });
    let started = Instant::now();
    let err = session(&f, None, 300).initialize().unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(3), "{err}");
    assert!(err.contains("300ms"), "a deadline that expired is named as one: {err}");
}

#[test]
fn a_response_body_is_bounded_so_a_server_does_not_choose_how_much_memory_is_held() {
    let big = "x".repeat(MAX_BODY_BYTES + 10);
    let f = serve(move |req| Reply::json(json!({"jsonrpc": "2.0", "id": req.body["id"], "result": {"pad": big.clone()}})));
    let err = session(&f, None, 10_000).initialize().unwrap_err();
    assert!(err.contains(&MAX_BODY_BYTES.to_string()), "{err}");
}

#[test]
fn the_client_announces_the_identity_it_was_given() {
    let f = serve(good(None));
    let mut s = HttpSession::connect_as(&spec(&f.url, None, 5_000), ClientIdentity::new("my-agent", "4.5.6")).unwrap();
    s.initialize().unwrap();
    let seen = f.seen.lock().unwrap();
    assert_eq!(seen[0].body["params"]["clientInfo"], json!({"name": "my-agent", "version": "4.5.6"}));
    assert_eq!(seen[0].body["params"]["protocolVersion"], "2025-06-18");
}

#[test]
fn a_spec_without_an_endpoint_is_refused() {
    let mut s = spec("http://127.0.0.1:1/", None, 1_000);
    s.url = None;
    s.command = Some("/bin/true".into());
    assert!(HttpSession::connect(&s).is_err());
    s.url = Some("   ".into());
    assert!(HttpSession::connect(&s).is_err());
}

#[test]
fn configured_headers_ride_on_every_request_and_the_server_can_tell_who_called() {
    let f = serve(good(None));
    let mut sp = spec(&f.url, Some("tok"), 5_000);
    sp.headers.insert("X-Api-Key".into(), "k-123".into());
    sp.headers.insert("x-tenant".into(), "acme".into());
    let mut s = HttpSession::connect(&sp).unwrap();
    s.initialize().unwrap();
    s.list_tools().unwrap();
    let seen = f.seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    for r in seen.iter() {
        assert_eq!(r.headers.get("x-api-key").map(String::as_str), Some("k-123"));
        assert_eq!(r.headers.get("x-tenant").map(String::as_str), Some("acme"));
        assert_eq!(r.headers.get("authorization").map(String::as_str), Some("Bearer tok"));
    }
}

#[test]
fn a_tools_annotations_survive_as_advertised_and_a_non_object_is_not_invented() {
    let f = serve(good(None));
    let mut s = session(&f, None, 5_000);
    s.initialize().unwrap();
    let tools = s.list_tools().unwrap();
    assert_eq!(tools[0].annotations, Some(json!({"readOnlyHint": true})));
    assert_eq!(tools[1].annotations, None, "a server that declared none declared none");
    assert_eq!(tools[2].annotations, None, "annotations that are not an object are not annotations");
}

#[test]
fn meta_reaches_the_server_on_tools_call_and_only_when_given() {
    let f = serve(good(None));
    let mut s = session(&f, None, 5_000);
    s.initialize().unwrap();
    s.call_tool("echo", &json!({"s": "a"})).unwrap();
    s.call_tool_with_meta("echo", &json!({"s": "b"}), Some(&json!({"sre-core/caller": "alice"}))).unwrap();
    let seen = f.seen.lock().unwrap();
    let calls: Vec<_> = seen.iter().filter(|r| r.body["method"] == "tools/call").collect();
    assert!(calls[0].body["params"].get("_meta").is_none(), "no _meta unless the caller supplied one");
    assert_eq!(calls[1].body["params"]["_meta"], json!({"sre-core/caller": "alice"}));
}
