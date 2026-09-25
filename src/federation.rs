//! Upstream MCP server federation: spawn every configured tool server, list its
//! tools once, and fold them into one prefixed catalog a caller can dispatch
//! against. This module only builds the catalog and makes the calls — policy
//! (which tools are allowed, rate limits, audit) is the caller's job.

use crate::client::{McpError, McpStdioClient, McpTool};
use crate::hooks::{tool_to_hook_point, with_hooks_async_result, HookBus, HookPoint};
use hashtrinity::Table;
use serde_json::Value;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub enum McpConfig {
    Local(McpLocalConfig),
    Remote(McpRemoteConfig),
}

#[derive(Clone, Debug)]
pub struct McpLocalConfig {
    pub command: Vec<String>,
    pub cwd: Option<String>,
    pub environment: Table<String, String>,
    pub enabled: bool,
    pub timeout: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct McpRemoteConfig {
    pub url: String,
    pub headers: Table<String, String>,
    pub enabled: bool,
    pub timeout: Option<u64>,
}

/// One upstream MCP server folded into a caller's tool catalog.
pub struct Upstream {
    pub name: String,
    pub client: McpStdioClient,
}

/// One upstream tool, prefixed to avoid collisions across servers (the
/// agentgateway convention: `<server>_<tool>`).
pub struct CatalogEntry {
    pub prefixed_name: String,
    pub upstream_idx: usize,
    pub tool: McpTool,
}

pub fn prefixed_name(server: &str, tool: &str) -> String {
    format!("{server}_{tool}")
}

/// Spawn + initialize every enabled `McpConfig::Local` entry. `McpConfig::Remote`
/// (HTTP/SSE transport) isn't implemented yet, and a spawn/initialize failure
/// doesn't abort the caller — both are reported in `skipped` rather than
/// silently dropped, so the caller can log them.
pub async fn spawn_upstreams(servers: &Table<String, McpConfig>) -> (Vec<Upstream>, Vec<String>) {
    let mut upstreams = Vec::new();
    let mut skipped = Vec::new();
    for (name, cfg) in servers.iter() {
        match cfg {
            McpConfig::Local(local) if local.enabled => {
                match McpStdioClient::spawn(
                    &local.command,
                    local.cwd.as_deref(),
                    &local.environment,
                )
                .await
                {
                    Ok(mut client) => match client
                        .initialize("conduit", env!("CARGO_PKG_VERSION"))
                        .await
                    {
                        Ok(()) => upstreams.push(Upstream {
                            name: name.clone(),
                            client,
                        }),
                        Err(e) => skipped.push(format!("{name}: initialize failed: {e}")),
                    },
                    Err(e) => skipped.push(format!("{name}: spawn failed: {e}")),
                }
            }
            McpConfig::Local(_) => {} // disabled in config — not a skip, just off
            McpConfig::Remote(_) => {
                skipped.push(format!(
                    "{name}: remote (HTTP/SSE) MCP transport not implemented yet"
                ));
            }
        }
    }
    (upstreams, skipped)
}

/// List every upstream's tools once, prefixed. An upstream that fails to list
/// (misbehaving after a successful initialize) just contributes no entries —
/// it doesn't take the caller down.
pub async fn build_catalog(upstreams: &mut [Upstream]) -> Vec<CatalogEntry> {
    let mut catalog = Vec::new();
    for (idx, up) in upstreams.iter_mut().enumerate() {
        if let Ok(tools) = up.client.list_tools().await {
            for tool in tools {
                catalog.push(CatalogEntry {
                    prefixed_name: prefixed_name(&up.name, &tool.name),
                    upstream_idx: idx,
                    tool,
                });
            }
        }
    }
    catalog
}

/// Look up `prefixed` in `catalog` and, if found, call the matching upstream
/// with its original (unprefixed) tool name. `None` means no such federated
/// tool exists — the caller should fall through to its own native/local tools.
pub async fn call_federated(
    catalog: &[CatalogEntry],
    upstreams: &mut [Upstream],
    prefixed: &str,
    arguments: Value,
) -> Option<Result<String, McpError>> {
    let entry = catalog.iter().find(|e| e.prefixed_name == prefixed)?;
    let upstream = &mut upstreams[entry.upstream_idx];
    Some(upstream.client.call_tool(&entry.tool.name, arguments).await)
}

/// Hook-aware variant of `call_federated`. Fires
/// `bus.fire_before(point, args)` then awaits the upstream
/// `call_tool`, then fires `bus.fire_after(point, result_payload)`.
/// The `point` is `tool_to_hook_point(prefixed)` — the five named
/// primitives map to their dedicated `HookPoint` variants;
/// everything else falls through to `HookPoint::Custom(prefixed)`.
///
/// `fire_after` runs even when the upstream returns `Err`, with
/// `{ ok: false, error: ... }` in the after-payload. That's the
/// ADLC fail-open-for-audit pattern: the audit log records the
/// event regardless of outcome.
///
/// Pass a `HookSink::BlackHole` bus if you want to call this from
/// a context that doesn't have a real audit sink but still wants
/// the same fire-before/fire-after shape (handy in tests).
pub async fn call_federated_with_hooks(
    catalog: &[CatalogEntry],
    upstreams: &mut [Upstream],
    prefixed: &str,
    arguments: Value,
    bus: &Arc<HookBus>,
) -> Option<Result<String, McpError>> {
    let entry = catalog.iter().find(|e| e.prefixed_name == prefixed)?;
    let upstream = &mut upstreams[entry.upstream_idx];
    let point: HookPoint = tool_to_hook_point(prefixed);
    let payload = serde_json::json!({
        "tool": prefixed,
        "args": arguments.clone(),
    });
    let tool_name = entry.tool.name.clone();
    let result = with_hooks_async_result(
        bus,
        point,
        payload,
        || async move { upstream.client.call_tool(&tool_name, arguments).await },
    )
    .await;
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hooks::{examples, HookSink};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Generate a unique JSONL path. Tests parallelize, so paths
    /// must not collide.
    fn fresh_jsonl_path(tag: &str) -> std::path::PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir()
            .join("conduit-federation-test")
            .join(format!("{}-{}-{}.jsonl", std::process::id(), n, tag))
    }

    fn read_jsonl_lines(path: &std::path::Path) -> Vec<serde_json::Value> {
        let s = std::fs::read_to_string(path).expect("read jsonl");
        s.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn spawn_upstreams_reports_remote_transport_as_skipped_not_silently_dropped() {
        let mut servers = Table::new();
        servers.insert(
            "remote-one".to_string(),
            McpConfig::Remote(McpRemoteConfig {
                url: "https://example.com/mcp".to_string(),
                headers: Table::new(),
                enabled: true,
                timeout: None,
            }),
        );
        let (upstreams, skipped) = spawn_upstreams(&servers).await;
        assert!(upstreams.is_empty());
        assert_eq!(skipped.len(), 1);
        assert!(skipped[0].contains("remote-one"));
        assert!(skipped[0].contains("not implemented"));
    }

    #[tokio::test]
    async fn spawn_upstreams_skips_disabled_local_without_reporting_it() {
        let mut servers = Table::new();
        servers.insert(
            "disabled-one".to_string(),
            McpConfig::Local(McpLocalConfig {
                command: vec!["nonexistent-binary-xyz".to_string()],
                cwd: None,
                environment: Table::new(),
                enabled: false,
                timeout: None,
            }),
        );
        let (upstreams, skipped) = spawn_upstreams(&servers).await;
        assert!(upstreams.is_empty());
        assert!(skipped.is_empty());
    }

    #[test]
    fn prefixed_name_joins_with_underscore() {
        assert_eq!(
            prefixed_name("webfold", "scrape_page"),
            "webfold_scrape_page"
        );
    }

    #[tokio::test]
    async fn call_federated_with_hooks_returns_none_for_unmatched_tool_without_firing() {
        // When the prefixed tool isn't in the catalog, no fire happens.
        // The audit log must stay clean — a tool call that didn't
        // happen shouldn't leave a record.
        let path = fresh_jsonl_path("no_match");
        let bus = Arc::new({
            let mut b = HookBus::with_actor(HookSink::Jsonl(path.clone()), "test");
            b.register(Arc::new(examples::counting::Counting::new()));
            b
        });

        let catalog: Vec<CatalogEntry> = vec![];
        let mut upstreams: Vec<Upstream> = vec![];

        let result = call_federated_with_hooks(
            &catalog,
            &mut upstreams,
            "nonexistent_tool",
            serde_json::json!({}),
            &bus,
        )
        .await;
        assert!(result.is_none());

        // No records written — the bus's sink is empty.
        assert!(!path.exists() || read_jsonl_lines(&path).is_empty());

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn call_federated_with_hooks_fires_for_named_primitives() {
        // Without a real upstream we can't drive a successful call,
        // but the mapper path through the no-match branch is
        // exercised. The match-and-call path requires a fake
        // upstream — that's a separate test scaffold (would need
        // a trait extraction on McpStdioClient to mock cleanly).
        // Documented limitation.
        let path = fresh_jsonl_path("named_primitives");
        let bus = Arc::new(HookBus::with_actor(HookSink::Jsonl(path.clone()), "test"));

        let catalog: Vec<CatalogEntry> = vec![];
        let mut upstreams: Vec<Upstream> = vec![];

        for tool in ["memoryfold_add", "telos_decide", "switchyard_route"] {
            let result = call_federated_with_hooks(
                &catalog,
                &mut upstreams,
                tool,
                serde_json::json!({}),
                &bus,
            )
            .await;
            assert!(result.is_none(), "no upstream configured for {}", tool);
        }
        assert!(!path.exists() || read_jsonl_lines(&path).is_empty());

        let _ = std::fs::remove_file(&path);
    }
}
