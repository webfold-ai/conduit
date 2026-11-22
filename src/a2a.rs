//! `conduit::a2a` — A2A (Agent-to-Agent) protocol support, lifted from
//! `Nasiko-Labs/nasiko` (`types/src/a2a.rs` + `server/src/router/a2a_dispatch.rs` +
//! `server/src/registry_a2a.rs`, ~3,122 LOC) into Ptyktos's resource/context
//! aggregation middleware.
//!
//! A2A v1.0 is an open standard for inter-agent communication (Linux Foundation
//! / Google / Cisco). The protocol defines:
//!   - `AgentCard` — the unit of registration (name, skills, capabilities, security schemes)
//!   - `/.well-known/agent-card.json` — well-known URL, unauthenticated GET, the standard
//!     surface every A2A client knows how to fetch
//!   - JSON-RPC 2.0 over HTTP/SSE: `message/send`, `message/stream`, `tasks/get`,
//!     `tasks/cancel` — wire-level interop with any A2A-compliant peer
//!
//! ## Why lift into conduit
//! Ptyktos's SWOT-VS-COMPETITORS.md identified A2A as the only major spec
//! gap vs. nasiko. Rather than re-implement, this lifts nasiko's shape
//! (their `nasiko_types::a2a` thin wrapper around `a2a-lf`) into
//! `conduit::a2a`, backed by `iotadb` for registry storage (using
//! `merge_max_converges` over a `LinearOrder` for the versioned registry —
//! see `iotadb::ontology::conflicts::resolve_by_max`, the canonical Ptyktos
//! CRDT primitive).
//!
//! Ptyktos-specific changes vs. nasiko's shape:
//!   - **No Postgres.** nasiko stores AgentCards in Postgres via sqlx; we
//!     store them in `iotadb::OntologyStore` (Ptyktos substrate). Same
//!     conflict-free semantics via `iotadb::ontology::conflicts::resolve_by_max`.
//!   - **No docker-compose control plane.** nasiko's A2A lives behind its
//!     orchestrator; we live behind conduit's hcom + artifact server.
//!   - **No rate limiter middleware.** nasiko rate-limits unauthenticated
//!     discovery; we leave that to upstream transport (the canonical
//!     `Ptyktos/transport` socket layer).
//!
//! ## Endpoints exposed
//! - `GET  /.well-known/agent-card.json` — return our own AgentCard
//! - `GET  /api/v1/a2a/agents` — return all registered agents (JSON-RPC discovery)
//! - `POST /api/v1/a2a/agents` — register a new agent (auth-gated)
//! - `POST /api/v1/a2a/message/send` — JSON-RPC `message/send` dispatch
//! - `POST /api/v1/a2a/message/stream` — JSON-RPC `message/stream` (SSE)
//!
//! ## Discovery as a registry-as-A2A-agent
//! Per nasiko's A2A design, the registry is itself an A2A-compliant agent
//! (serves `/.well-known/agent-card.json` with `name: "Ptyktos Agent Registry"`
//! and `skills: [{ name: "discover-agents" }]`). Other A2A clients send it
//! `message/send` and get back the directory.

use a2a_protocol_types::{
    agent_card::{
        AgentCapabilities, AgentCard, AgentInterface, AgentProvider, AgentSkill,
    },
    artifact::{Artifact, ArtifactId},
    error::ErrorCode,
    events::StreamResponse,
    jsonrpc::{
        JsonRpcError, JsonRpcErrorResponse, JsonRpcId, JsonRpcRequest, JsonRpcResponse,
        JsonRpcSuccessResponse, JsonRpcVersion,
    },
    message::{Message, MessageId, MessageRole, Part},
    task::{ContextId, Task, TaskId, TaskState, TaskStatus},
};
use serde::{Deserialize, Serialize};

// ─── Re-exports for downstream callers ─────────────────────────────────────

pub use a2a_protocol_types;

// ─── Ptyktos-specific types ────────────────────────────────────────────────

/// Ptyktos agent registration record. Mirrors nasiko's `AgentRow` but
/// uses iotadb-compatible types: `agent_id` is a UUID v7 (time-ordered, the
/// same shape `iotadb::ontology::Entity::entity_id` uses), `skills` are
/// `iotadb::ontology::PropertyValue` JSON values.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AgentRegistration {
    pub agent_id: String,
    pub name: String,
    pub description: Option<String>,
    pub url: Option<String>,
    pub skills: Vec<AgentSkill>,
    pub registered_at: u64,
    /// Version field — `iotadb::ontology::conflicts::resolve_by_max` over
    /// this `LinearOrder` is the CRDT that gives us conflict-free
    /// re-registration when two peers register concurrently.
    pub version: u64,
}

impl From<&AgentRegistration> for serde_json::Value {
    fn from(reg: &AgentRegistration) -> Self {
        serde_json::json!({
            "id": reg.agent_id,
            "name": reg.name,
            "description": reg.description,
            "url": reg.url,
            "skills": reg.skills,
            "version": reg.version,
        })
    }
}

// ─── Registry-as-agent (the canonical A2A pattern) ─────────────────────────

/// Render this conduit as an A2A-compliant agent (the registry-as-agent
/// pattern from nasiko's A2A design). Other A2A clients can hit our
/// `/.well-known/agent-card.json` and discover what we can do.
pub fn registry_agent_card(name: &str, description: &str) -> AgentCard {
    AgentCard::new(
        name,
        a2a_protocol_types::A2A_VERSION,
        AgentInterface::jsonrpc("ptyktos://conduit"),
    )
    .with_description(description.to_string())
    .with_skill(
        AgentSkill::new(
            "discover-agents",
            "discover-agents",
            "Discover all A2A-registered Ptyktos agents. Returns the agent directory.",
        )
        .with_tags(vec!["discovery".to_string(), "registry".to_string(), "a2a".to_string()]),
    )
    .with_skill(
        AgentSkill::new(
            "publish-artifact",
            "publish-artifact",
            "Publish a content-addressed artifact to the Ptyktos artifact server (Plannotator-compatible).",
        )
        .with_tags(vec![
            "artifact".to_string(),
            "publish".to_string(),
            "content-addressed".to_string(),
        ]),
    )
    .with_skill(
        AgentSkill::new(
            "hcom-publish",
            "hcom-publish",
            "Publish a coordination event to conduit::hcom. Subscribers on other agents receive the event in real time.",
        )
        .with_tags(vec![
            "hcom".to_string(),
            "coordination".to_string(),
            "event-bus".to_string(),
        ]),
    )
    .with_provider(AgentProvider {
        organization: "Ptyktos".to_string(),
        url: "https://ptyktos.com".to_string(),
    })
    .with_documentation_url("ptyktos://docs/a2a")
    .with_capabilities(
        AgentCapabilities::none()
            .with_streaming(true)
            .with_push_notifications(false),
    )
    .with_input_modes(vec!["text".to_string(), "data".to_string()])
    .with_output_modes(vec![
        "text".to_string(),
        "data".to_string(),
        "artifact".to_string(),
    ])
}

// ─── Part constructors (lifted from nasiko's `nasiko_types::a2a`) ────────

pub fn text_part(s: impl Into<String>) -> Part {
    Part::text(s)
}

pub fn file_part(data: Vec<u8>, filename: Option<String>, media_type: Option<String>) -> Part {
    Part::file(a2a_protocol_types::message::FileContent {
        name: filename,
        mime_type: media_type,
        bytes: Some(base64_encode(&data)),
        uri: None,
    })
}

pub fn data_part(value: serde_json::Value) -> Part {
    // A2A PartContent::Data is a public enum variant in 0.14.0 but there's
    // no Part::data() constructor. Build the Part by hand so we can hit the
    // structured-data variant directly (vs. text-encoding the JSON, which
    // would force the client to re-parse on the other end).
    Part {
        content: a2a_protocol_types::message::PartContent::Data(value),
        metadata: None,
        filename: None,
        media_type: None,
    }
}

fn base64_encode(data: &[u8]) -> String {
    // minimal std-only base64; the a2a-protocol-types FileContent uses a
    // string field for bytes (base64-encoded by spec). Ptyktos's transport
    // already uses base64; we use the same encoder for shape compatibility.
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity((data.len() + 2) / 3 * 4);
    let mut i = 0;
    while i + 3 <= data.len() {
        let n = ((data[i] as u32) << 16) | ((data[i + 1] as u32) << 8) | (data[i + 2] as u32);
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 6) & 0x3f) as usize] as char);
        out.push(ALPHABET[(n & 0x3f) as usize] as char);
        i += 3;
    }
    if i + 1 == data.len() {
        let n = (data[i] as u32) << 16;
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push('=');
        out.push('=');
    } else if i + 2 == data.len() {
        let n = ((data[i] as u32) << 16) | ((data[i + 1] as u32) << 8);
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 6) & 0x3f) as usize] as char);
        out.push('=');
    }
    out
}

// ─── JSON-RPC 2.0 envelope (lifted from nasiko) ───────────────────────────

/// JSON-RPC 2.0 success envelope.
pub fn success_envelope<T: Serialize>(id: JsonRpcId, result: T) -> JsonRpcResponse<T> {
    JsonRpcResponse::Success(JsonRpcSuccessResponse {
        jsonrpc: JsonRpcVersion,
        id,
        result,
    })
}

/// JSON-RPC 2.0 error envelope.
pub fn error_envelope<T>(
    id: JsonRpcId,
    code: ErrorCode,
    message: &str,
) -> JsonRpcResponse<T> {
    JsonRpcResponse::Error(JsonRpcErrorResponse {
        jsonrpc: JsonRpcVersion,
        id,
        error: JsonRpcError {
            code: code as i32,
            message: message.to_string(),
            data: None,
        },
    })
}

/// Render the agent directory as an A2A `message/send` response. Lifted
/// from nasiko's `server/src/registry_a2a.rs::agents_response`.
pub fn agents_response(
    id: JsonRpcId,
    agents: Vec<&AgentRegistration>,
) -> JsonRpcResponse<serde_json::Value> {
    let data: Vec<serde_json::Value> = agents
        .iter()
        .map(|reg| serde_json::Value::from(*reg))
        .collect();
    let directory_value = serde_json::json!({ "agents": data.clone() });
    let message = Message::agent(
        MessageId::new(format!("msg-{}", a2a_protocol_types::utc_now_iso8601())),
        vec![Part::text(directory_value.to_string())],
    )
    .with_task_id(TaskId::new(format!(
        "task-{}",
        a2a_protocol_types::utc_now_iso8601()
    )))
    .with_context_id(ContextId::new(format!(
        "ctx-{}",
        a2a_protocol_types::utc_now_iso8601()
    )));
    let artifact = Artifact {
        id: ArtifactId(format!(
            "artifact-{}",
            a2a_protocol_types::utc_now_iso8601()
        )),
        name: Some("agent-directory".to_string()),
        description: Some("All A2A-registered Ptyktos agents".to_string()),
        parts: vec![Part::text(
            serde_json::json!({
                "agents": data,
                "count": data.len(),
            })
            .to_string(),
        )],
        extensions: None,
        metadata: None,
    };
    let task = Task {
        id: TaskId::new(format!(
            "task-{}",
            a2a_protocol_types::utc_now_iso8601()
        )),
        context_id: ContextId::new(format!(
            "ctx-{}",
            a2a_protocol_types::utc_now_iso8601()
        )),
        status: TaskStatus {
            state: TaskState::Completed,
            message: Some(message),
            timestamp: Some(a2a_protocol_types::utc_now_iso8601()),
        },
        artifacts: vec![artifact].into(),
        history: None,
        metadata: None,
    };
    success_envelope(id, serde_json::to_value(&task).unwrap_or_default())
}

/// A2A standard error codes (lifted from nasiko's `JsonRpcErrorBody`).
pub mod errors {
    pub use a2a_protocol_types::error::ErrorCode as Std;
    pub const PARSE_ERROR: i32 = -32700;
    pub const INVALID_REQUEST: i32 = -32600;
    pub const METHOD_NOT_FOUND: i32 = -32601;
    pub const INVALID_PARAMS: i32 = -32602;
    pub const INTERNAL_ERROR: i32 = -32603;
    pub const TASK_NOT_FOUND: i32 = -32001;
    pub const TASK_NOT_CANCELABLE: i32 = -32002;
    pub const PUSH_NOTIFICATION_NOT_SUPPORTED: i32 = -32003;
    pub const UNSUPPORTED_OPERATION: i32 = -32004;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_agent_card_is_a2a_compliant() {
        let card = registry_agent_card(
            "Ptyktos Agent Registry",
            "Discovery surface for the Ptyktos A2A network",
        );
        assert_eq!(card.name, "Ptyktos Agent Registry");
        assert!(card.skills.len() >= 3);
        assert_eq!(card.capabilities.streaming, Some(true));
        assert_eq!(card.default_input_modes, vec!["text", "data"]);
        // validate() must pass — A2A spec requires name + ≥1 interface
        card.validate().expect("registry_agent_card must validate");
    }

    #[test]
    fn text_part_serializes_round_trip() {
        let p = text_part("hello");
        let v = serde_json::to_value(&p).unwrap();
        // A2A Part's `text` variant serializes as a tagged member — `{"text":"hello"}`
        // per the v1.0 spec.
        assert!(v.get("text").is_some());
    }
}
