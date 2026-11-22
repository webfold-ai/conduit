//! Upstream MCP server federation: spawn every configured tool server, list its
//! tools once, and fold them into one prefixed catalog a caller can dispatch
//! against. This module only builds the catalog and makes the calls — policy
//! (which tools are allowed, rate limits, audit) is the caller's job.

use crate::client::{McpError, McpStdioClient, McpTool};
use crate::hooks::{dispatch_federated_with_hooks, HookBus};
use crate::mcp_config::{RawServer, ServerSpec};
use crate::telos_gate::{ToolGate, ToolGateDecision};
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

/// Turn parsed upstream specs ([`crate::mcp_config::parse_mcp_servers`]) into the table
/// [`spawn_upstreams`] takes. This is how `sre-mcp` is registered: one `local` entry named
/// `sre` (see `docs/SRE.md`); its tools then appear as `sre_<tool>` via [`prefixed_name`].
pub fn servers_from_specs(specs: Vec<ServerSpec>) -> Table<String, McpConfig> {
    let mut table = Table::new();
    for spec in specs {
        let cfg = match spec.server {
            RawServer::Local {
                command,
                cwd,
                environment,
                enabled,
                timeout,
            } => {
                let mut env = Table::new();
                for (k, v) in environment {
                    env.insert(k, v);
                }
                McpConfig::Local(McpLocalConfig {
                    command,
                    cwd,
                    environment: env,
                    enabled,
                    timeout,
                })
            }
            RawServer::Remote {
                url,
                headers,
                enabled,
                timeout,
            } => {
                let mut h = Table::new();
                for (k, v) in headers {
                    h.insert(k, v);
                }
                McpConfig::Remote(McpRemoteConfig {
                    url,
                    headers: h,
                    enabled,
                    timeout,
                })
            }
        };
        table.insert(spec.name, cfg);
    }
    table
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
/// The actual hook-firing logic lives in
/// `crate::hooks::dispatch_federated_with_hooks`; this function
/// is a thin wrapper that resolves the catalog entry and forwards
/// to the dispatcher. That's how ai-gateway (which has its own
/// hand-copy of these types) gets the same hook wiring without
/// duplicating it.
///
/// `fire_after` runs even when the upstream returns `Err`. Pass a
/// `HookSink::BlackHole` bus if you want to call this from a
/// context that doesn't have a real audit sink (handy in tests).
pub async fn call_federated_with_hooks(
    catalog: &[CatalogEntry],
    upstreams: &mut [Upstream],
    prefixed: &str,
    arguments: Value,
    bus: &Arc<HookBus>,
) -> Option<Result<String, McpError>> {
    let entry = catalog.iter().find(|e| e.prefixed_name == prefixed)?;
    // Business-rule check, wired directly at the call site per this crate's
    // own documented convention (docs/HOOKS.md §5, client.rs's own header:
    // "it does not decide policy... callers gate `tools/call` themselves") —
    // deliberately NOT a `Hook` impl, since `HookBus` is advisory/fail-open by
    // design and cannot block a call.
    if let Err(e) = operately_gate().await {
        return Some(Err(e));
    }
    let upstream = &mut upstreams[entry.upstream_idx];
    let tool_name = entry.tool.name.clone();
    let result = dispatch_federated_with_hooks(bus, prefixed, arguments, move |args| async move {
        upstream.client.call_tool(&tool_name, args).await
    })
    .await?;
    Some(result)
}

/// Checks that the current working directory has a fresh harness recording an
/// Operately (projects.tas.twn.network) task/project — by shelling out to
/// `syndesi harness state`, the exact mechanism `~/.claude/hooks/harness-gate.sh`
/// already uses for every Claude Code tool call. Reusing it here means a
/// federated tool call is gated by the same cached signal a human session
/// already is, rather than a second, divergent check.
///
/// Real, but deliberately narrow: this does NOT call the `projects-tas` MCP
/// server itself. That check happens once, at `syndesi harness generate`
/// time (see `harness/src/lib.rs`'s `Doc::operately_task` doc for why a live
/// check from this codebase would require a credential this workspace's own
/// machine floor forbids reading). This function only checks the cached
/// field is present.
///
/// Fails OPEN (returns `Ok`) if `syndesi` is not on `PATH` or cannot run —
/// conduit's federation path should not hard-depend on an external binary
/// being installed in every environment it's embedded in. This mirrors the
/// bash gate's own principle: "an unclassifiable payload must not be
/// reported as checked... allow, but do not pretend."
async fn operately_gate() -> Result<(), McpError> {
    let cwd = std::env::current_dir()
        .map_err(|e| McpError::Protocol(format!("operately gate: cwd unavailable: {e}")))?;
    let output = tokio::process::Command::new("syndesi")
        .arg("harness")
        .arg("state")
        .arg("--repo")
        .arg(&cwd)
        .output()
        .await;
    let Ok(output) = output else {
        return Ok(());
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    if stdout.contains("operately_task: MISSING") || stdout.contains("no harness for") {
        return Err(McpError::Protocol(format!(
            "federated tool call blocked: no Operately task/project reference for this \
             session — run `syndesi harness generate \"<task>\" --operately-task <id>` first \
             ({})",
            stdout.lines().next().unwrap_or("no harness state output")
        )));
    }
    Ok(())
}

/// Telos-gated variant of [`call_federated`]. The tool's advertised annotations decide
/// the path ([`ToolGate::evaluate_tool`]): read-only tools are allowed without the engine,
/// everything else is decided by it. Fails closed: a gate error, a denial and an
/// approval-required answer all return `Err` and the upstream is **not** called.
///
/// `meta` is sent as the request's MCP `_meta` (host-supplied, e.g.
/// `{"sre-core/investigation_id": "...", "sre-core/caller": "peregrine"}`), which is how an
/// investigation id reaches `sre-mcp`'s own action gate. With `bus`, the call is also wrapped
/// in the hook bus (audit), after the gate has allowed it.
///
/// `None` means no such federated tool exists, as for [`call_federated`].
#[allow(clippy::too_many_arguments)]
pub async fn call_federated_gated(
    catalog: &[CatalogEntry],
    upstreams: &mut [Upstream],
    prefixed: &str,
    arguments: Value,
    gate: &ToolGate,
    tenant_id: Option<&str>,
    meta: Option<Value>,
    bus: Option<&Arc<HookBus>>,
) -> Option<Result<String, McpError>> {
    let entry = catalog.iter().find(|e| e.prefixed_name == prefixed)?;
    match gate
        .evaluate_tool(prefixed, entry.tool.annotations.as_ref(), tenant_id)
        .await
    {
        Ok(ToolGateDecision::Allow) => {}
        Ok(ToolGateDecision::Deny(reason)) => {
            return Some(Err(McpError::Protocol(format!(
                "tool call denied by policy: {reason}"
            ))))
        }
        Ok(ToolGateDecision::ApprovalRequired) => {
            return Some(Err(McpError::Protocol(
                "tool call requires approval; it was not executed".into(),
            )))
        }
        Err(e) => {
            return Some(Err(McpError::Protocol(format!(
                "policy gate unavailable, call refused: {e}"
            ))))
        }
    }
    let upstream = &mut upstreams[entry.upstream_idx];
    let tool_name = entry.tool.name.clone();
    match bus {
        Some(bus) => {
            dispatch_federated_with_hooks(bus, prefixed, arguments, move |args| async move {
                upstream
                    .client
                    .call_tool_with_meta(&tool_name, args, meta)
                    .await
            })
            .await
        }
        None => Some(
            upstream
                .client
                .call_tool_with_meta(&tool_name, arguments, meta)
                .await,
        ),
    }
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
    fn servers_from_specs_registers_sre_mcp_as_a_local_upstream_named_sre() {
        let specs = crate::mcp_config::parse_mcp_servers(
            r#"{"mcp":{"sre":{"type":"local","command":["/usr/local/bin/sre-mcp","--config","/etc/sre/sre-mcp.toml"],"environment":{"SRE_CALLER":"conduit"},"timeout":30000},
                      "off":{"type":"local","command":["x"],"enabled":false}}}"#,
        )
        .unwrap();
        let servers = servers_from_specs(specs);
        match servers
            .iter()
            .find(|(k, _)| k.as_str() == "sre")
            .map(|(_, v)| v)
        {
            Some(McpConfig::Local(l)) => {
                assert_eq!(l.command[0], "/usr/local/bin/sre-mcp");
                assert!(l.enabled);
                assert_eq!(l.timeout, Some(30000));
                assert_eq!(l.environment.iter().count(), 1);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(servers.iter().count(), 2);
        assert_eq!(
            prefixed_name("sre", "prometheus_query"),
            "sre_prometheus_query"
        );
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
