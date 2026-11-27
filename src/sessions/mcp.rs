//! The MCP surface. Read tools always; worktree MUTATIONS only when the server is started with
//! `--allow-worktree-write`. Ingest and event writes are not tools at all (CLI and the authenticated HTTP
//! service only), so an agent holding this server can look at the record of what agents did but cannot
//! write it. The protocol (framing, lifecycle, error rules) is `conduit-mcp`; this supplies only tools.

use std::path::PathBuf;

use conduit_mcp::{CallError, Describe, Handler, ServerInfo, Tool, ToolResult};
use serde_json::{json, Map, Value};

use super::query::{self, Filter};
use super::store::SessionStore;
use super::worktree::Worktrunk;

pub struct SessionsServer {
    pub store_path: PathBuf,
    pub worktrunk: Worktrunk,
    pub allow_worktree_write: bool,
}

impl SessionsServer {
    pub fn new(store_path: PathBuf) -> Self {
        Self {
            store_path,
            worktrunk: Worktrunk::from_env(),
            allow_worktree_write: false,
        }
    }
}

fn text_arg(args: &Map<String, Value>, key: &str) -> Result<Option<String>, CallError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(CallError::InvalidArguments(format!(
            "`{key}` must be a string"
        ))),
    }
}

fn required(args: &Map<String, Value>, key: &str) -> Result<String, CallError> {
    text_arg(args, key)?.ok_or_else(|| CallError::InvalidArguments(format!("`{key}` is required")))
}

pub fn filter_of(args: &Map<String, Value>) -> Result<Filter, CallError> {
    Ok(Filter {
        project: text_arg(args, "project")?,
        source: text_arg(args, "source")?,
        since: text_arg(args, "since")?,
        org: text_arg(args, "org")?,
        fleet: text_arg(args, "fleet")?,
        device: text_arg(args, "device")?,
        key_id: text_arg(args, "key_id")?,
    })
}

fn done(v: Value) -> Result<ToolResult, CallError> {
    Ok(ToolResult::text(v.to_string()).with_structured(v))
}

fn limit_of(args: &Map<String, Value>) -> Result<usize, CallError> {
    match args.get("limit") {
        None | Some(Value::Null) => Ok(50),
        Some(v) => v
            .as_u64()
            .filter(|n| (1..=500).contains(n))
            .map(|n| n as usize)
            .ok_or_else(|| {
                CallError::InvalidArguments("`limit` must be an integer from 1 to 500".into())
            }),
    }
}

fn wt_result(r: Result<Value, String>) -> Result<ToolResult, CallError> {
    match r {
        Ok(v) => done(v),
        Err(e) => Ok(ToolResult::error(e)),
    }
}

impl Describe for SessionsServer {
    fn info(&self) -> ServerInfo {
        ServerInfo::new("conduit-sessions", env!("CARGO_PKG_VERSION"))
    }

    fn tools(&self) -> Vec<Tool> {
        let filters = json!({
            "project": {"type": "string", "description": "Working-directory prefix, or the project tag."},
            "source": {"type": "string", "description": "pi | claude-code | opencode | codex"},
            "since": {"type": "string", "description": "RFC 3339 time or YYYY-MM-DD; keep records active at or after it."},
            "org": {"type": "string"}, "fleet": {"type": "string"}, "device": {"type": "string"},
            "key_id": {"type": "string", "description": "An API key IDENTIFIER, never the key."},
        });
        let with = |extra: Value| {
            let mut p = filters.as_object().cloned().unwrap_or_default();
            p.extend(extra.as_object().cloned().unwrap_or_default());
            Value::Object(p)
        };
        let repo = json!({"repo": {"type": "string", "description": "A repository under CONDUIT_WORKTREE_ROOTS."}});
        let mut tools = vec![
            Tool::new("sessions_list", "List recorded agent sessions, newest activity first: source, project, branch, model, token usage, estimated cost, checkpoints and +/- lines.",
                json!({"type": "object", "properties": with(json!({"limit": {"type": "integer", "minimum": 1, "maximum": 500, "default": 50}})), "additionalProperties": false})),
            Tool::new("sessions_timeline", "The Timeline: sessions grouped by UTC day, newest day first, each day with token and cost totals.",
                json!({"type": "object", "properties": with(json!({"limit": {"type": "integer", "minimum": 1, "maximum": 500, "default": 50}})), "additionalProperties": false})),
            Tool::new("session_get", "One recorded session in full (models, files touched, usage by model/day, cost) with its checkpoints.",
                json!({"type": "object", "properties": {"id": {"type": "string", "description": "`{source}:{session}` from sessions_list"}}, "required": ["id"], "additionalProperties": false})),
            Tool::new("usage_summary", "Token usage and ESTIMATED cost (models.dev list prices; unpriced models are reported as unpriced_tokens, never guessed), grouped by day, model, source, project, org, fleet, device or key_id.",
                json!({"type": "object", "properties": with(json!({"group_by": {"type": "string", "enum": ["day", "model", "source", "project", "org", "fleet", "device", "key_id"], "default": "day"}})), "additionalProperties": false})),
            Tool::new("events_summary", "Roll up OTel-shaped events (requests, tool calls, model responses) by key_id, org, fleet, device, project, agent, name, tool, model or day: count, errors, duration p50/p95, usage, cost.",
                json!({"type": "object", "properties": with(json!({"group_by": {"type": "string", "enum": super::events::DIMENSIONS, "default": "day"}})), "additionalProperties": false})),
            Tool::new("worktrees_list", "List the git worktrees of a repository (worktrunk `wt list --format=json`).",
                json!({"type": "object", "properties": repo, "required": ["repo"], "additionalProperties": false})),
        ];
        if self.allow_worktree_write {
            tools.push(Tool::new("worktree_create", "Create a branch and its worktree (`wt switch --create`, hooks off).",
                json!({"type": "object", "properties": {"repo": {"type": "string"}, "branch": {"type": "string"}}, "required": ["repo", "branch"], "additionalProperties": false})));
            tools.push(Tool::new("worktree_merge", "Merge the branch checked out at `path` into `target` (`wt merge`, hooks off).",
                json!({"type": "object", "properties": {"path": {"type": "string"}, "target": {"type": "string", "default": "main"}}, "required": ["path"], "additionalProperties": false})));
            tools.push(Tool::new("worktree_remove", "Remove a branch's worktree (`wt remove`, hooks off).",
                json!({"type": "object", "properties": {"repo": {"type": "string"}, "branch": {"type": "string"}}, "required": ["repo", "branch"], "additionalProperties": false})));
        }
        tools
    }
}

impl Handler for SessionsServer {
    fn call(&self, name: &str, arguments: Value) -> Result<ToolResult, CallError> {
        let args = arguments.as_object().cloned().unwrap_or_default();
        let known = self.tools().iter().any(|t| t.name == name);
        if !known {
            return Err(CallError::UnknownTool(name.to_string()));
        }
        match name {
            "worktrees_list" => return wt_result(self.worktrunk.list(&required(&args, "repo")?)),
            "worktree_create" => {
                return wt_result(
                    self.worktrunk
                        .create(&required(&args, "repo")?, &required(&args, "branch")?),
                )
            }
            "worktree_merge" => {
                let target = text_arg(&args, "target")?.unwrap_or_else(|| "main".into());
                return wt_result(self.worktrunk.merge(&required(&args, "path")?, &target));
            }
            "worktree_remove" => {
                return wt_result(
                    self.worktrunk
                        .remove(&required(&args, "repo")?, &required(&args, "branch")?),
                )
            }
            _ => {}
        }
        let store = SessionStore::open(&self.store_path).map_err(|e| {
            CallError::Internal(format!("cannot open {}: {e}", self.store_path.display()))
        })?;
        let state = store.state();
        let f = filter_of(&args)?;
        match name {
            "sessions_list" => done(query::list(state, &f, limit_of(&args)?)),
            "sessions_timeline" => done(query::timeline(state, &f, limit_of(&args)?)),
            "session_get" => {
                let id = required(&args, "id")?;
                match query::get(state, &id) {
                    Some(v) => done(v),
                    None => Ok(ToolResult::error(format!(
                        "no session {id:?}; call sessions_list for the ids"
                    ))),
                }
            }
            "usage_summary" => {
                let g = text_arg(&args, "group_by")?.unwrap_or_else(|| "day".into());
                query::usage_summary(state, &f, &g)
                    .map_err(CallError::InvalidArguments)
                    .and_then(done)
            }
            _ => {
                let g = text_arg(&args, "group_by")?.unwrap_or_else(|| "day".into());
                query::events_summary(state, &f, &g)
                    .map_err(CallError::InvalidArguments)
                    .and_then(done)
            }
        }
    }
}
