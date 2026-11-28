//! OTel-shaped usage and trace events, stored on `iotadb-log` beside the session record.
//!
//! One event is one request, tool call or model response. The names follow what `shinzo-ts` emits for
//! MCP (`mcp.tools/call` with `mcp.tool.name`, `mcp.session.id`, `error.type`, a duration) and the
//! OpenTelemetry GenAI usage attributes, tagged with the five dimensions the owner asked to roll up by:
//! `key_id`, `fleet`, `org`, `device`, `project` (and `agent`). conduit is the one hop every federated
//! call crosses, so it is where these are emitted; shinzo's TypeScript SDK is not used.
//!
//! `key_id` is an identifier, never a key: a value that looks like a secret is refused, not stored.

use serde::{Deserialize, Serialize};

use super::canonical::Usage;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Event {
    /// RFC 3339, required.
    pub ts: String,
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    /// `mcp.tools/call`, `gen_ai.response`, `gateway.request`, ...
    pub name: String,
    pub duration_ms: f64,
    /// `ok` | `error`
    pub status: String,
    pub error_type: String,
    pub key_id: String,
    pub org: String,
    pub fleet: String,
    pub device: String,
    pub project: String,
    pub agent: String,
    /// `{source}:{session}` when the event belongs to a recorded session.
    pub session: String,
    /// `mcp.tool.name`
    pub tool: String,
    /// `gen_ai.request.model`
    pub model: String,
    pub usage: Option<Usage>,
}

const MAX_FIELD: usize = 200;

/// Validate and normalise one event. Errors name the field, never echo the value of a rejected one.
pub fn check(mut e: Event) -> Result<Event, String> {
    if e.ts.len() < 10 || !e.ts.as_bytes()[..4].iter().all(u8::is_ascii_digit) {
        return Err("ts must be an RFC 3339 time".into());
    }
    if e.name.is_empty() {
        return Err("name is required".into());
    }
    if e.status.is_empty() {
        e.status = "ok".into();
    }
    if e.status != "ok" && e.status != "error" {
        return Err("status must be ok or error".into());
    }
    if !e.duration_ms.is_finite() || e.duration_ms < 0.0 {
        return Err("duration_ms must be a finite number >= 0".into());
    }
    for (field, v) in [
        ("trace_id", &e.trace_id),
        ("span_id", &e.span_id),
        ("parent_span_id", &e.parent_span_id),
        ("name", &e.name),
        ("error_type", &e.error_type),
        ("key_id", &e.key_id),
        ("org", &e.org),
        ("fleet", &e.fleet),
        ("device", &e.device),
        ("project", &e.project),
        ("agent", &e.agent),
        ("session", &e.session),
        ("tool", &e.tool),
        ("model", &e.model),
    ] {
        if v.chars().count() > MAX_FIELD {
            return Err(format!("{field} is longer than {MAX_FIELD} characters"));
        }
        if crate::privacy::redact_text(v) != *v {
            return Err(format!(
                "{field} looks like a secret or personal data; send an identifier"
            ));
        }
    }
    Ok(e)
}

/// The tag dimensions an event or a session can be rolled up by.
pub fn dimension<'a>(e: &'a Event, by: &str) -> Option<String> {
    let v: &'a str = match by {
        "key_id" => &e.key_id,
        "org" => &e.org,
        "fleet" => &e.fleet,
        "device" => &e.device,
        "project" => &e.project,
        "agent" => &e.agent,
        "name" => &e.name,
        "tool" => &e.tool,
        "model" => &e.model,
        "day" => return e.ts.get(..10).map(str::to_string),
        _ => return None,
    };
    Some(if v.is_empty() {
        "(none)".to_string()
    } else {
        v.to_string()
    })
}

pub const DIMENSIONS: &[&str] = &[
    "key_id", "org", "fleet", "device", "project", "agent", "name", "tool", "model", "day",
];
