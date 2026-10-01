//! `conduit::identity` — typed caller identity on every tool call.
//!
//! Per the Ptyktos agent-observability plan
//! (`~/projects/ptyktos/drafts/agent-observability-stack/README.md`
//! Phase 5.1). Wraps `aim_core::CallerIdentity` for the request-side
//! metadata (headers, transport, protocol) so `conduit::federation`
//! and `conduit::telos_gate` can carry the typed record through
//! every hook-fire.
//!
//! ## Why this lives in `conduit` (not just `aim-core`)
//!
//! `aim-core::CallerIdentity::with_headers` takes a closure `|name|
//! -> Option<String>` so it stays HTTP-framework-agnostic. The
//! `conduit` wrapper adapts that closure to axum's
//! `HeaderMap::get(name)` so the dispatcher code reads as:
//!
//! ```ignore
//! let identity = CallerIdentity::with_headers(claims, |name| {
//!     headers.get(name).and_then(|v| v.to_str().ok()).map(String::from)
//! });
//! ```
//!
//! without each call site hand-rolling the header lookup.

use aim_core::{CallerIdentity, Claims, HeaderSource, IDENTITY_HEADERS};
use axum::http::HeaderMap;

/// Build a [`CallerIdentity`] from a verified [`Claims`] and the
/// incoming axum [`HeaderMap`].
///
/// Returns a `CallerIdentity` whose `sources` field reflects which
/// header signals the gateway relied on. Callers can use that to
/// decide whether to deny an unauthenticated `agent` request — an
/// identity whose only source is `Inferred` (no headers, no client
/// name) is the standard "anonymous AI agent" signal.
///
/// See `aim_core::IDENTITY_HEADERS` for the canonical header set.
#[must_use]
pub fn identity_from_headers(claims: Claims, headers: &HeaderMap) -> CallerIdentity {
    CallerIdentity::with_headers(claims, |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(String::from)
    })
}

/// Convenience extractor: returns the [`HeaderSource`] set the
/// [`identity_from_headers`] call recorded, so the dispatcher can
/// log it as an "agent self-declared?" boolean without re-parsing.
#[must_use]
pub fn sources_of(identity: &CallerIdentity) -> &[HeaderSource] {
    &identity.sources
}

/// The Ptyktos canonical header names, exposed here so callers
/// don't need to take a separate dep on `aim-core` for the constants.
pub const HEADERS: HeaderNames = HeaderNames {
    client_name: IDENTITY_HEADERS.client_name,
    client_version: IDENTITY_HEADERS.client_version,
    ptyktos_agent: IDENTITY_HEADERS.ptyktos_agent,
    user_agent: IDENTITY_HEADERS.user_agent,
    protocol_hint: IDENTITY_HEADERS.protocol_hint,
    transport_hint: IDENTITY_HEADERS.transport_hint,
};

/// Mirror of `aim_core::IdentityHeaders` exposed at the conduit
/// boundary so downstream code reads as `conduit::identity::HEADERS`
/// without taking aim-core directly.
#[derive(Clone, Copy, Debug)]
pub struct HeaderNames {
    pub client_name: &'static str,
    pub client_version: &'static str,
    pub ptyktos_agent: &'static str,
    pub user_agent: &'static str,
    pub protocol_hint: &'static str,
    pub transport_hint: &'static str,
}

/// Convenience: was the identity constructed from any header
/// signal, or only the inferred default? Used by the dispatcher to
/// flag requests that arrive with no `MCP-Client-Name`, no
/// `User-Agent`, no `x-p-ptyktos-agent` — those are the requests
/// most likely to be anonymous scraping.
#[must_use]
pub fn is_self_declared(identity: &CallerIdentity) -> bool {
    identity
        .sources
        .iter()
        .any(|s| !matches!(s, HeaderSource::Inferred))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aim_core::Claims;
    use axum::http::HeaderValue;
    use std::time::Duration;

    fn agent_claims() -> Claims {
        Claims::new(
            "https://aim.example",
            "spiffe://example/agent/abc",
            vec!["https://gateway.example".into()],
            Duration::from_secs(60),
        )
        .unwrap()
    }

    #[test]
    fn empty_headers_keeps_unknown_family() {
        let claims = agent_claims();
        let headers = HeaderMap::new();
        let id = identity_from_headers(claims, &headers);
        assert_eq!(id.client_family, aim_core::ClientFamily::Unknown);
        assert!(!is_self_declared(&id));
    }

    #[test]
    fn claude_code_user_agent_classifies() {
        let claims = agent_claims();
        let mut headers = HeaderMap::new();
        headers.insert(
            IDENTITY_HEADERS.user_agent,
            HeaderValue::from_static("claude-code/1.0.41"),
        );
        let id = identity_from_headers(claims, &headers);
        assert_eq!(id.client_family, aim_core::ClientFamily::ClaudeCode);
        assert!(is_self_declared(&id));
    }

    #[test]
    fn ptyktos_native_flag_overrides_user_agent() {
        let claims = agent_claims();
        let mut headers = HeaderMap::new();
        headers.insert(
            IDENTITY_HEADERS.ptyktos_agent,
            HeaderValue::from_static("syndesi/0.1.0"),
        );
        headers.insert(
            IDENTITY_HEADERS.user_agent,
            HeaderValue::from_static("claude-code/1.0.41"),
        );
        let id = identity_from_headers(claims, &headers);
        assert_eq!(id.client_family, aim_core::ClientFamily::Ptyktos);
    }

    #[test]
    fn header_constants_match_aim_core() {
        // The Ptyktos standard library guarantees these strings; if
        // aim-core changes any of them, the gateway stops classifying
        // that header. Pin the contract here.
        assert_eq!(HEADERS.client_name, "MCP-Client-Name");
        assert_eq!(HEADERS.client_version, "MCP-Client-Version");
        assert_eq!(HEADERS.ptyktos_agent, "x-p-ptyktos-agent");
        assert_eq!(HEADERS.user_agent, "User-Agent");
        assert_eq!(HEADERS.protocol_hint, "x-p-protocol");
        assert_eq!(HEADERS.transport_hint, "x-p-transport");
    }
}
