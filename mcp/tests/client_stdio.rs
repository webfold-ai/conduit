//! The stdio client against a real child process (`examples/stdio_fixture.rs`, built on this crate's server core).
#![cfg(feature = "client")]

use conduit_mcp::client::stdio::MAX_LINE_BYTES;
use conduit_mcp::client::{ClientIdentity, McpTransport, StdioSession, StdioSpec};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;

fn example(name: &str) -> PathBuf {
    // target/<profile>/deps/<this test> -> target/<profile>/examples/<name>
    let mut p = std::env::current_exe().unwrap();
    p.pop();
    p.pop();
    p.push("examples");
    p.push(name);
    assert!(p.exists(), "{} was not built; `cargo test --features client` builds examples", p.display());
    p
}

fn spec(command: &PathBuf, mode: &str, timeout_ms: u64) -> StdioSpec {
    let mut env = BTreeMap::new();
    if !mode.is_empty() {
        env.insert("FIXTURE_MODE".to_string(), mode.to_string());
    }
    StdioSpec {
        name: "fixture".into(),
        command: Some(command.to_string_lossy().into_owned()),
        args: vec![],
        env,
        cwd: None,
        url: None,
        token: None,
        headers: BTreeMap::new(),
        timeout_ms,
    }
}

fn cwd() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn session(mode: &str, timeout_ms: u64) -> StdioSession {
    StdioSession::spawn(&spec(&example("stdio_fixture"), mode, timeout_ms), &cwd()).expect("spawn")
}

#[test]
fn the_handshake_lists_and_calls_over_a_real_process() {
    let mut s = session("", 5_000);
    let info = s.initialize().unwrap();
    assert_eq!((info.name.as_str(), info.version.as_str()), ("stdio-fixture", "1.2.3"));
    assert_eq!(info.protocol_version, "2025-06-18");
    let tools = s.list_tools().unwrap();
    assert_eq!(tools.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(), ["echo", "fail", "sleep", "exit"]);
    assert_eq!(tools[0].input_schema["properties"]["s"]["type"], "string");
    let out = s.call_tool("echo", &json!({"s": "hello"})).unwrap();
    assert!(!out.is_error);
    assert_eq!(out.render(), "hello");
}

#[test]
fn a_tool_that_failed_is_data_and_an_unknown_tool_is_an_error() {
    let mut s = session("", 5_000);
    s.initialize().unwrap();
    let failed = s.call_tool("fail", &json!({})).unwrap();
    assert!(failed.is_error, "the server's own verdict on the call is data, not a transport error");
    assert_eq!(failed.render(), "it failed");
    let unknown = s.call_tool("nope", &json!({})).unwrap_err();
    assert!(unknown.contains("JSON-RPC error") && unknown.contains("unknown tool"), "{unknown}");
    // and the session is still usable after a refusal
    assert_eq!(s.call_tool("echo", &json!({"s": "x"})).unwrap().render(), "x");
}

#[test]
fn a_server_that_does_not_answer_costs_the_deadline_not_the_turn() {
    let mut s = session("", 300);
    s.initialize().unwrap();
    let started = std::time::Instant::now();
    let err = s.call_tool("sleep", &json!({"ms": 5_000})).unwrap_err();
    assert!(started.elapsed() < std::time::Duration::from_secs(3), "returned at the deadline, not at the sleep: {err}");
    assert!(err.contains("300ms") || err.to_lowercase().contains("timed out") || err.to_lowercase().contains("timeout"), "{err}");
}

#[test]
fn a_child_that_exits_is_an_error_not_a_hang() {
    let mut s = session("", 5_000);
    s.initialize().unwrap();
    let err = s.call_tool("exit", &json!({})).unwrap_err();
    assert!(!err.is_empty(), "{err}");
    let after = s.call_tool("echo", &json!({"s": "x"})).unwrap_err();
    assert!(!after.is_empty(), "a dead session stays dead: {after}");
}

#[test]
fn a_line_that_is_not_json_is_a_protocol_failure_and_a_huge_line_is_bounded() {
    let mut s = session("garbage", 5_000);
    s.initialize().unwrap();
    let err = s.list_tools().unwrap_err();
    assert!(!err.is_empty(), "{err}");

    let mut s = session("bigline", 5_000);
    s.initialize().unwrap();
    let err = s.list_tools().unwrap_err();
    assert!(err.contains(&MAX_LINE_BYTES.to_string()) || err.to_lowercase().contains("line"), "{err}");
}

#[test]
fn a_silent_server_after_the_handshake_hits_the_deadline() {
    let mut s = session("silent_after_init", 300);
    s.initialize().unwrap();
    let err = s.list_tools().unwrap_err();
    assert!(!err.is_empty(), "{err}");
}

#[test]
fn the_client_announces_the_identity_it_was_given_and_a_default_otherwise() {
    let exe = example("identity_fixture");
    let mut s = StdioSession::spawn_as(&spec(&exe, "", 5_000), &cwd(), ClientIdentity::new("my-agent", "4.5.6")).unwrap();
    assert_eq!(s.initialize().unwrap().name, "my-agent@4.5.6");
    let mut s = StdioSession::spawn(&spec(&exe, "", 5_000), &cwd()).unwrap();
    assert_eq!(s.initialize().unwrap().name, format!("conduit-mcp@{}", env!("CARGO_PKG_VERSION")));
}

#[test]
fn a_spec_that_is_not_a_stdio_spec_is_refused_before_anything_is_spawned() {
    let mut http = spec(&example("stdio_fixture"), "", 5_000);
    http.command = None;
    http.url = Some("http://127.0.0.1:1/".into());
    assert!(StdioSession::spawn(&http, &cwd()).is_err());
    let mut missing = spec(&example("stdio_fixture"), "", 5_000);
    missing.command = Some("/no/such/program".into());
    assert!(StdioSession::spawn(&missing, &cwd()).is_err());
}
