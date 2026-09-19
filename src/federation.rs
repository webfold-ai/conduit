//! Upstream MCP server federation: spawn every configured tool server, list its
//! tools once, and fold them into one prefixed catalog a caller can dispatch
//! against. This module only builds the catalog and makes the calls — policy
//! (which tools are allowed, rate limits, audit) is the caller's job.

use crate::client::{McpError, McpStdioClient, McpTool};
use hashtrinity::Table;
use serde_json::Value;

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

#[cfg(test)]
mod tests {
    use super::*;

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
}
