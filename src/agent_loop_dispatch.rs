//! agent_loop_dispatch — the real, first implementation of
//! `agent_loop::dispatch::McpDispatch` (TIM-SPEC.md T10), wired to this
//! crate's own `federation::{Upstream, CatalogEntry, call_federated}`.
//!
//! intent's vendored `agent_loop::dispatch` module (the retired agent-loop repo's core) names this exact shape as the
//! natural first implementation: "a thin wrapper over
//! `conduit::federation::{build_catalog, spawn_upstreams, call_federated}`".
//! This module adds no new federation mechanics — it borrows a caller's
//! already-built `catalog`/`upstreams` (the same state
//! `federation::build_catalog`/`spawn_upstreams` produce) and delegates
//! every call to the real `call_federated`, converting `McpError` to the
//! trait's `String` error type at the boundary. What `federation::
//! call_federated` actually dispatches — which upstream, which tool, the
//! catalog-miss `None` case — is completely unchanged by this adapter.

use agent_loop::dispatch::McpDispatch;
use serde_json::Value;

use crate::federation::{call_federated, CatalogEntry, Upstream};

/// Borrows a caller's catalog and upstream pool and dispatches through the
/// real `federation::call_federated`. Lifetime-scoped (rather than owning)
/// so a caller (e.g. a `conduit`-native `ToolLoopHost`) can build the
/// catalog/upstreams once per session and construct a fresh `ConduitDispatch`
/// per turn/batch without cloning either.
pub struct ConduitDispatch<'a> {
    catalog: &'a [CatalogEntry],
    upstreams: &'a mut [Upstream],
}

impl<'a> ConduitDispatch<'a> {
    pub fn new(catalog: &'a [CatalogEntry], upstreams: &'a mut [Upstream]) -> Self {
        Self { catalog, upstreams }
    }
}

impl<'a> McpDispatch for ConduitDispatch<'a> {
    async fn call(&mut self, name: &str, args: Value) -> Option<Result<String, String>> {
        call_federated(self.catalog, self.upstreams, name, args)
            .await
            .map(|r| r.map_err(|e| e.to_string()))
    }
}

// The real end-to-end proof (a real spawned subprocess, real JSON-RPC over
// stdio) lives in `tests/agent_loop_dispatch_it.rs` — an integration test,
// not a unit test here, specifically because only integration test binaries
// get Cargo's `CARGO_BIN_EXE_echo_mcp_fixture` env var pointing at the
// compiled fixture binary (`src/bin/echo_mcp_fixture.rs`).
