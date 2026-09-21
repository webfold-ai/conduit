//! Integration test for `conduit::agent_loop_dispatch::ConduitDispatch` —
//! this crate's real (first) implementation of
//! `agent_loop::dispatch::McpDispatch` (TIM-SPEC.md T10).
//!
//! Lives here (not a unit test inside `src/agent_loop_dispatch.rs`) because
//! only an integration test binary gets Cargo's `CARGO_BIN_EXE_<name>` env
//! var pointing at a compiled sibling binary — here, the real, trivial MCP
//! stdio fixture server at `src/bin/echo_mcp_fixture.rs`.
//!
//! This proves the adapter actually dispatches a call through to a real
//! upstream: a real subprocess is spawned, a real JSON-RPC 2.0
//! initialize/tools-list/tools-call handshake happens over real stdio
//! pipes, and the response comes back through `ConduitDispatch::call` (the
//! `McpDispatch` trait method) — not a type-check against a fake trait
//! object.

use conduit::agent_loop_dispatch::ConduitDispatch;
use conduit::federation::{build_catalog, spawn_upstreams, McpConfig, McpLocalConfig};
use hashtrinity::Table;
use serde_json::{json, Value};

use agent_loop::dispatch::McpDispatch;

#[tokio::test(flavor = "multi_thread")]
async fn dispatches_a_real_call_through_a_real_stdio_upstream() {
    let mut servers = Table::new();
    servers.insert(
        "echo".to_string(),
        McpConfig::Local(McpLocalConfig {
            command: vec![env!("CARGO_BIN_EXE_echo_mcp_fixture").to_string()],
            cwd: None,
            environment: Table::new(),
            enabled: true,
            timeout: None,
        }),
    );

    let (mut upstreams, skipped) = spawn_upstreams(&servers).await;
    assert!(skipped.is_empty(), "spawn/initialize failed: {skipped:?}");
    assert_eq!(upstreams.len(), 1);

    let catalog = build_catalog(&mut upstreams).await;
    assert_eq!(catalog.len(), 1, "fixture advertises exactly one tool");
    let prefixed = catalog[0].prefixed_name.clone();
    assert_eq!(prefixed, "echo_echo");

    let mut dispatch = ConduitDispatch::new(&catalog, &mut upstreams);

    let result = dispatch
        .call(&prefixed, json!({ "text": "hello agent-loop" }))
        .await;
    let text = result
        .expect("a catalogued tool must dispatch, not return None")
        .expect("the real fixture call must succeed");
    assert!(text.contains("hello agent-loop"), "got: {text}");

    // The trait's other documented case: a name not in the catalog is
    // `None` (not an error) — the caller falls through to its own native
    // tools, exactly as `federation::call_federated` documents.
    let miss = dispatch.call("unknown__tool", Value::Null).await;
    assert!(miss.is_none());
}
