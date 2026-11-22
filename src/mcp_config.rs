//! Parsing of the MCP upstream list that federation spawns, in the JSON shape
//! operators already write for opencode-style hosts:
//!
//! ```json
//! { "mcp": {
//!     "sre": { "type": "local",
//!              "command": ["/usr/local/bin/sre-mcp", "--config", "/etc/sre/sre-mcp.toml"],
//!              "environment": { "SRE_CALLER": "conduit" },
//!              "enabled": true, "timeout": 30000 } } }
//! ```
//!
//! The key is the upstream name and becomes the tool prefix
//! ([`crate::federation::prefixed_name`]): upstream `sre` exposing
//! `prometheus_query` is `sre_prometheus_query`. This module is pure serde plus
//! validation; [`crate::federation::servers_from_specs`] turns the result into
//! the `Table<String, McpConfig>` that `spawn_upstreams` takes.
//!
//! Validation is strict where a mistake would be silent: unknown fields are
//! rejected, a `local` entry needs a non-empty command whose first element is
//! not empty, and names must be usable as a tool prefix.

use serde::Deserialize;
use std::collections::BTreeMap;

/// One upstream as written in the file.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum RawServer {
    Local {
        command: Vec<String>,
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default)]
        environment: BTreeMap<String, String>,
        #[serde(default = "default_true")]
        enabled: bool,
        #[serde(default)]
        timeout: Option<u64>,
    },
    Remote {
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
        #[serde(default = "default_true")]
        enabled: bool,
        #[serde(default)]
        timeout: Option<u64>,
    },
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    mcp: BTreeMap<String, RawServer>,
}

/// A validated upstream.
#[derive(Clone, Debug, PartialEq)]
pub struct ServerSpec {
    pub name: String,
    pub server: RawServer,
}

#[derive(Debug, PartialEq, Eq)]
pub struct McpConfigError(pub String);

impl std::fmt::Display for McpConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "mcp config: {}", self.0)
    }
}
impl std::error::Error for McpConfigError {}

/// An upstream name usable as a tool prefix: `[a-z][a-z0-9-]{0,31}`.
/// (Underscore is excluded so `<name>_<tool>` splits unambiguously on the first one.)
pub fn valid_server_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase())
        && name.len() <= 32
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// Parse and validate the upstream list. Order is by name.
pub fn parse_mcp_servers(json: &str) -> Result<Vec<ServerSpec>, McpConfigError> {
    let file: RawFile = serde_json::from_str(json)
        .map_err(|e| McpConfigError(format!("not a valid MCP server list ({e})")))?;
    let mut out = Vec::new();
    for (name, server) in file.mcp {
        if !valid_server_name(&name) {
            return Err(McpConfigError(format!(
                "server name {name:?} must match [a-z][a-z0-9-]{{0,31}} (it becomes the tool prefix)"
            )));
        }
        match &server {
            RawServer::Local {
                command, timeout, ..
            } => {
                if command.first().is_none_or(|c| c.trim().is_empty()) {
                    return Err(McpConfigError(format!(
                        "server {name:?}: command must be a non-empty argv"
                    )));
                }
                if timeout == &Some(0) {
                    return Err(McpConfigError(format!(
                        "server {name:?}: timeout must be positive"
                    )));
                }
            }
            RawServer::Remote { url, timeout, .. } => {
                if !(url.starts_with("https://") || url.starts_with("http://")) {
                    return Err(McpConfigError(format!(
                        "server {name:?}: url must be http(s)"
                    )));
                }
                if timeout == &Some(0) {
                    return Err(McpConfigError(format!(
                        "server {name:?}: timeout must be positive"
                    )));
                }
            }
        }
        out.push(ServerSpec { name, server });
    }
    Ok(out)
}

/// The tool name conduit exposes for `tool` of upstream `server`
/// (same rule as [`crate::federation::prefixed_name`]).
pub fn exposed_tool_name(server: &str, tool: &str) -> String {
    format!("{server}_{tool}")
}

#[cfg(test)]
mod tests {
    use super::*;

    const SRE: &str = r#"{ "mcp": { "sre": {
        "type": "local",
        "command": ["/usr/local/bin/sre-mcp", "--config", "/etc/sre/sre-mcp.toml"],
        "environment": { "SRE_CALLER": "conduit", "SRE_MCP_CONFIG": "/etc/sre/sre-mcp.toml" },
        "enabled": true,
        "timeout": 30000 } } }"#;

    #[test]
    fn the_sre_mcp_stdio_upstream_parses() {
        let specs = parse_mcp_servers(SRE).expect("parse");
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].name, "sre");
        match &specs[0].server {
            RawServer::Local {
                command,
                environment,
                enabled,
                timeout,
                cwd,
            } => {
                assert_eq!(
                    command,
                    &[
                        "/usr/local/bin/sre-mcp",
                        "--config",
                        "/etc/sre/sre-mcp.toml"
                    ]
                );
                assert_eq!(
                    environment.get("SRE_CALLER").map(String::as_str),
                    Some("conduit")
                );
                assert!(*enabled);
                assert_eq!(*timeout, Some(30000));
                assert_eq!(*cwd, None);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn tool_names_use_the_existing_prefix_scheme() {
        assert_eq!(
            exposed_tool_name("sre", "prometheus_query"),
            "sre_prometheus_query"
        );
        assert_eq!(exposed_tool_name("sre", "argocd_sync"), "sre_argocd_sync");
    }

    #[test]
    fn defaults_and_remote_entries() {
        let specs = parse_mcp_servers(
            r#"{"mcp": {"a": {"type": "local", "command": ["x"]}, "b": {"type": "remote", "url": "https://m.example.com/mcp"}}}"#,
        )
        .expect("parse");
        assert_eq!(
            specs.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert!(matches!(
            &specs[0].server,
            RawServer::Local {
                enabled: true,
                timeout: None,
                ..
            }
        ));
        assert!(matches!(
            &specs[1].server,
            RawServer::Remote { enabled: true, .. }
        ));
    }

    #[test]
    fn mistakes_are_errors_not_silent_defaults() {
        for bad in [
            "not json",
            r#"{"mcp": {"sre": {"type": "local", "command": []}}}"#,
            r#"{"mcp": {"sre": {"type": "local", "command": [""]}}}"#,
            r#"{"mcp": {"sre": {"type": "local"}}}"#,
            r#"{"mcp": {"sre": {"type": "local", "command": ["x"], "comand": ["y"]}}}"#,
            r#"{"mcp": {"sre": {"type": "stdio", "command": ["x"]}}}"#,
            r#"{"mcp": {"sre": {"type": "local", "command": ["x"], "timeout": 0}}}"#,
            r#"{"mcp": {"SRE": {"type": "local", "command": ["x"]}}}"#,
            r#"{"mcp": {"sre_prod": {"type": "local", "command": ["x"]}}}"#,
            r#"{"mcp": {"": {"type": "local", "command": ["x"]}}}"#,
            r#"{"mcp": {"s": {"type": "remote", "url": "ftp://x"}}}"#,
            r#"{"mcp": {"s": {"type": "local", "command": ["x"]}}, "extra": 1}"#,
            r#"{"servers": {}}"#,
        ] {
            assert!(parse_mcp_servers(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_documented_example_parses() {
        let doc = include_str!("../docs/SRE.md");
        let start = doc.find("<!-- example-mcp-config -->").expect("marker");
        let rest = &doc[start..];
        let from = rest.find("```json\n").expect("fence") + "```json\n".len();
        let to = from + rest[from..].find("```").expect("closing fence");
        let specs = parse_mcp_servers(&rest[from..to]).expect("documented example parses");
        assert!(specs.iter().any(|s| s.name == "sre"));
    }
}
