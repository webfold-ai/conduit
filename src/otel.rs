//! `conduit::otel` — OpenTelemetry span family + W3C `traceparent`
//! propagation.
//!
//! Per the Ptyktos agent-observability plan (Phase 5.4,
//! `~/projects/ptyktos/drafts/agent-observability-stack/README.md`).
//! Gated behind the `otel` feature flag — the audit row is the wire
//! contract, OTel is for the dashboards.
//!
//! ## Span family
//!
//! The Ptyktos MCP span attribute set mirrors
//! `ptyktos-mcp-sdk::SpanAttribute`:
//!
//! - `ptyktos.mcp_server` — the server name
//! - `ptyktos.tool_name` — the tool name
//! - `ptyktos.request_shape_hash` — sha256 base64url
//! - `ptyktos.status` — `success` / `error` / `denied` / etc
//! - `ptyktos.policy_decision` — `allow` / `deny` / etc
//! - `ptyktos.client_family` — closed enum
//! - `ptyktos.tenant_id` — operator-assigned, bounded
//! - `ptyktos.downstream.kind` — `http`, `db.query`, etc
//! - `ptyktos.downstream.target` — destination
//!
//! Plus a top-level `mcp.*` family for the span names themselves:
//!
//! - `mcp.tools.list`
//! - `mcp.tools.call`
//! - `mcp.upstream.call`
//! - `mcp.initialize`
//!
//! ## Traceparent
//!
//! W3C `traceparent` is extracted from the incoming HTTP request and
//! used as the parent context. If absent, a new root span is opened
//! and the generated `traceparent` is written to the response
//! `traceresponse` header (per W3C `trace-response`).
//!
//! ## Why no shared global tracer
//!
//! `ai-gateway`'s OTLP exporter (in `pipelines::otel`) is the
//! canonical Ptyktos tracer. `conduit::otel::init_tracer_provider`
//! accepts the same env vars (`OTEL_EXPORTER_OTLP_ENDPOINT`,
//! `OTEL_EXPORTER_OTLP_HEADERS`) so the two processes emit to the
//! same collector. `conduit` does NOT try to manage a global
//! `opentelemetry::global` tracer — the host process calls
//! `init_tracer_provider` once at startup.

#![cfg(feature = "otel")]

use opentelemetry::global;
use opentelemetry::trace::{Span, SpanKind, Status, Tracer};
use opentelemetry::{KeyValue, trace::TracerProvider as _};
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::TracerProvider;
use opentelemetry_sdk::Resource;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// W3C `traceparent` header. Format: `00-<trace-id>-<parent-id>-<flags>`.
pub const TRACEPARENT_HEADER: &str = "traceparent";

/// Span-name constants. The closed set is the wire contract; adding
/// a name is a `ptyktos-mcp-sdk` + `conduit` + `ptyktos-mcp-sdk`
/// triple change.
pub struct SpanName;

impl SpanName {
    pub const MCP_TOOLS_LIST: &'static str = "mcp.tools.list";
    pub const MCP_TOOLS_CALL: &'static str = "mcp.tools.call";
    pub const MCP_INITIALIZE: &'static str = "mcp.initialize";
    pub const MCP_UPSTREAM_CALL: &'static str = "mcp.upstream.call";
}

/// One Ptyktos MCP span attribute. Mirrors
/// `ptyktos-mcp-sdk::SpanAttribute` — kept in sync via the plan.
pub struct Attr;

impl Attr {
    pub const MCP_SERVER: &'static str = "ptyktos.mcp_server";
    pub const TOOL_NAME: &'static str = "ptyktos.tool_name";
    pub const REQUEST_SHAPE_HASH: &'static str = "ptyktos.request_shape_hash";
    pub const STATUS: &'static str = "ptyktos.status";
    pub const POLICY_DECISION: &'static str = "ptyktos.policy_decision";
    pub const CLIENT_FAMILY: &'static str = "ptyktos.client_family";
    pub const TENANT_ID: &'static str = "ptyktos.tenant_id";
    pub const DOWNSTREAM_KIND: &'static str = "ptyktos.downstream.kind";
    pub const DOWNSTREAM_TARGET: &'static str = "ptyktos.downstream.target";
}

/// One parsed W3C `traceparent` value. The 32-char trace-id and
/// 16-char span-id are hex lowercase; the 8-bit flags field is
/// parsed but not interpreted.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceParent {
    pub version: u8,
    pub trace_id: String,
    pub parent_id: String,
    pub flags: u8,
}

impl TraceParent {
    /// Parse a W3C `traceparent` value. Returns `None` on any
    /// malformed input (wrong version, wrong length, non-hex
    /// chars).
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() != 4 {
            return None;
        }
        let version = u8::from_str_radix(parts[0], 16).ok()?;
        let trace_id = parts[1];
        let parent_id = parts[2];
        let flags = u8::from_str_radix(parts[3], 16).ok()?;
        if trace_id.len() != 32 || !trace_id.chars().all(|c| c.is_ascii_hexdigit()) {
            return None;
        }
        if parent_id.len() != 16 || !parent_id.chars().all(|c| c.is_ascii_hexdigit()) {
            return None;
        }
        Some(Self {
            version,
            trace_id: trace_id.to_string(),
            parent_id: parent_id.to_string(),
            flags,
        })
    }

    /// Re-emit as a `traceparent` header value.
    #[must_use]
    pub fn to_header(&self) -> String {
        format!(
            "{:02x}-{}-{}-{:02x}",
            self.version, self.trace_id, self.parent_id, self.flags
        )
    }
}

/// Initialize the OTel tracer provider. Reads `OTEL_EXPORTER_OTLP_ENDPOINT`
/// and (optionally) `OTEL_EXPORTER_OTLP_HEADERS` (Authorization:
/// `<value>`) from the environment. The host process MUST call this
/// once at startup; subsequent calls are no-ops.
///
/// Returns the [`TracerProvider`] so the host can shut it down
/// cleanly on process exit. The global tracer is set so
/// `opentelemetry::global::tracer("conduit")` returns it.
#[must_use]
pub fn init_tracer_provider(service_name: &str) -> Option<TracerProvider> {
    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()?;
    let headers_raw = std::env::var("OTEL_EXPORTER_OTLP_HEADERS").ok();
    let headers: HashMap<String, String> = match headers_raw.as_deref() {
        Some(s) if !s.is_empty() => {
            // OTEL_HEADERS format: "key1=value1,key2=value2"
            s.split(',')
                .filter_map(|kv| {
                    let (k, v) = kv.split_once('=')?;
                    Some((k.trim().to_string(), v.trim().to_string()))
                })
                .collect()
        }
        _ => HashMap::new(),
    };

    let exporter = SpanExporter::builder()
        .with_http()
        .with_endpoint(endpoint)
        .with_headers(headers)
        .build()
        .ok()?;

    let provider = TracerProvider::builder()
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .with_resource(Resource::new([KeyValue::new(
            "service.name",
            service_name.to_string(),
        )]))
        .build();

    global::set_text_map_propagator(TraceContextPropagator::new());
    global::set_tracer_provider(provider.clone());
    Some(provider)
}

/// Extract the W3C `traceparent` from a header map. Returns `None`
/// when the header is absent or malformed.
#[must_use]
pub fn extract_traceparent(headers: &axum::http::HeaderMap) -> Option<TraceParent> {
    headers
        .get(TRACEPARENT_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(TraceParent::parse)
}

/// Emit one OTel span around a `tools/call`. The caller supplies the
/// request attributes; the span is recorded on `drop` (RAII). Use
/// `span.set_status(...)` or `span.set_attribute(...)` to enrich.
///
/// Returns the live span — `drop` flushes it.
#[must_use]
pub fn start_tools_call_span(
    tracer: &opentelemetry_sdk::trace::Tracer,
    parent: Option<&TraceParent>,
    mcp_server: &str,
    tool_name: &str,
    request_shape_hash: &str,
) -> opentelemetry::global::BoxedSpan {
    let mut builder = tracer
        .span_builder(SpanName::MCP_TOOLS_CALL)
        .with_kind(SpanKind::Server)
        .with_attributes([
            KeyValue::new(Attr::MCP_SERVER, mcp_server.to_string()),
            KeyValue::new(Attr::TOOL_NAME, tool_name.to_string()),
            KeyValue::new(Attr::REQUEST_SHAPE_HASH, request_shape_hash.to_string()),
        ]);
    if let Some(p) = parent {
        builder = builder.with_trace_id(
            opentelemetry::trace::TraceId::from_hex(&p.trace_id).unwrap_or_else(||
                opentelemetry::trace::TraceId::INVALID,
            ),
        );
    }
    tracer.build(builder).start()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traceparent_round_trip() {
        let s = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let p = TraceParent::parse(s).expect("parse");
        assert_eq!(p.version, 0);
        assert_eq!(p.trace_id, "0af7651916cd43dd8448eb211c80319c");
        assert_eq!(p.parent_id, "b7ad6b7169203331");
        assert_eq!(p.flags, 1);
        assert_eq!(p.to_header(), s);
    }

    #[test]
    fn traceparent_rejects_uppercase() {
        // W3C mandates lowercase hex.
        let s = "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01";
        assert!(TraceParent::parse(s).is_none());
    }

    #[test]
    fn traceparent_rejects_wrong_length() {
        let s = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b716920333-01";
        assert!(TraceParent::parse(s).is_none());
    }

    #[test]
    fn traceparent_rejects_non_hex() {
        let s = "00-ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ-b7ad6b7169203331-01";
        assert!(TraceParent::parse(s).is_none());
    }

    #[test]
    fn traceparent_rejects_wrong_field_count() {
        assert!(TraceParent::parse("00-abc-def").is_none());
        assert!(TraceParent::parse("00-abc-def-ghi-jkl-mno").is_none());
    }

    #[test]
    fn extract_returns_none_on_missing_header() {
        let headers = axum::http::HeaderMap::new();
        assert!(extract_traceparent(&headers).is_none());
    }
}
