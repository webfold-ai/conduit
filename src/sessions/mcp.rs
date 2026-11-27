//! The MCP surface: three READ tools. Ingest is a CLI verb of `conduit-sessions`, not a tool, so an
//! agent holding this server can look at sessions but cannot write the record of what agents did.
//! The protocol (framing, lifecycle, error rules) is `conduit-mcp`; this supplies only the tools.

use std::path::PathBuf;

use conduit_mcp::{CallError, Describe, Handler, ServerInfo, Tool, ToolResult};
use serde_json::{json, Map, Value};

use super::query::{self, Filter};
use super::store::SessionStore;

pub struct SessionsServer {
    pub store_path: PathBuf,
}

fn text_arg(args: &Map<String, Value>, key: &str) -> Result<Option<String>, CallError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(CallError::InvalidArguments(format!("`{key}` must be a string"))),
    }
}

fn filter_of(args: &Map<String, Value>) -> Result<Filter, CallError> {
    Ok(Filter {
        project: text_arg(args, "project")?,
        source: text_arg(args, "source")?,
        since: text_arg(args, "since")?,
    })
}

fn done(v: Value) -> Result<ToolResult, CallError> {
    Ok(ToolResult::text(v.to_string()).with_structured(v))
}

impl Describe for SessionsServer {
    fn info(&self) -> ServerInfo {
        ServerInfo::new("conduit-sessions", env!("CARGO_PKG_VERSION"))
    }

    fn tools(&self) -> Vec<Tool> {
        let filters = json!({
            "project": {"type": "string", "description": "Keep sessions whose working directory starts with this path."},
            "source": {"type": "string", "description": "pi | claude-code | opencode"},
            "since": {"type": "string", "description": "RFC 3339 time or YYYY-MM-DD; keep sessions active at or after it."},
        });
        let mut list_props = filters.as_object().cloned().unwrap_or_default();
        list_props.insert("limit".into(), json!({"type": "integer", "minimum": 1, "maximum": 500, "default": 50}));
        let mut usage_props = filters.as_object().cloned().unwrap_or_default();
        usage_props.insert("group_by".into(), json!({"type": "string", "enum": ["day", "model", "source", "project"], "default": "day"}));
        vec![
            Tool::new(
                "sessions_list",
                "List recorded agent sessions, newest activity first: source, project, branch, model, token usage, checkpoint count and +/- lines. The Timeline's rows.",
                json!({"type": "object", "properties": list_props, "additionalProperties": false}),
            ),
            Tool::new(
                "session_get",
                "One recorded session in full (models, files touched, usage by model and by day) with its checkpoints: the commits whose Session-Id trailer names it.",
                json!({"type": "object", "properties": {"id": {"type": "string", "description": "`{source}:{session}` as returned by sessions_list"}}, "required": ["id"], "additionalProperties": false}),
            ),
            Tool::new(
                "usage_summary",
                "Token usage (input, output, cache read, cache write, cache hit rate) grouped by day, model, source or project. cost_usd is null: no price table is wired yet.",
                json!({"type": "object", "properties": usage_props, "additionalProperties": false}),
            ),
        ]
    }
}

impl Handler for SessionsServer {
    fn call(&self, name: &str, arguments: Value) -> Result<ToolResult, CallError> {
        let args = arguments.as_object().cloned().unwrap_or_default();
        if !matches!(name, "sessions_list" | "session_get" | "usage_summary") {
            return Err(CallError::UnknownTool(name.to_string()));
        }
        let store = SessionStore::open(&self.store_path)
            .map_err(|e| CallError::Internal(format!("cannot open {}: {e}", self.store_path.display())))?;
        let state = store.state();
        match name {
            "sessions_list" => {
                let limit = match args.get("limit") {
                    None | Some(Value::Null) => 50,
                    Some(v) => v
                        .as_u64()
                        .filter(|n| (1..=500).contains(n))
                        .ok_or_else(|| CallError::InvalidArguments("`limit` must be an integer from 1 to 500".into()))?
                        as usize,
                };
                done(query::list(state, &filter_of(&args)?, limit))
            }
            "session_get" => {
                let id = text_arg(&args, "id")?.ok_or_else(|| CallError::InvalidArguments("`id` is required".into()))?;
                match query::get(state, &id) {
                    Some(v) => done(v),
                    None => Ok(ToolResult::error(format!("no session {id:?}; call sessions_list for the ids"))),
                }
            }
            _ => {
                let group = text_arg(&args, "group_by")?.unwrap_or_else(|| "day".into());
                match query::usage_summary(state, &filter_of(&args)?, &group) {
                    Ok(v) => done(v),
                    Err(e) => Err(CallError::InvalidArguments(e)),
                }
            }
        }
    }
}
