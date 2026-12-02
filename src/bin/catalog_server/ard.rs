//! ARD publication and search for the HTTP tools already registered in this catalog.
use super::{authorized, member_policy, member_sees_tool, AppState, HttpTool};
use axum::extract::{rejection::JsonRejection, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use reqwest::Url;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

const CONTEXT: &str = "https://agenticresourcediscovery.org/context/v1";

#[derive(Clone)]
pub(super) struct Publisher {
    domain: String,
    origin: String,
}

impl Publisher {
    pub(super) fn parse(raw: &str) -> Option<Self> {
        let url = Url::parse(raw).ok()?;
        let domain = url.domain()?;
        if url.scheme() != "https"
            || !domain.contains('.')
            || domain.ends_with('.')
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return None;
        }
        Some(Self {
            domain: domain.into(),
            origin: url.origin().ascii_serialization(),
        })
    }

    fn manifest(&self) -> Value {
        json!({"entries": [{
            "@context": CONTEXT,
            "identifier": format!("urn:air:{}:conduit/registry", self.domain),
            "type": "application/ai-registry+json",
            "displayName": "Conduit tool registry",
            "representativeQueries": ["Find a tool available in my workspace", "Search the Conduit tool catalog"],
            "url": format!("{}/v1/ard", self.origin)
        }]})
    }

    fn identifier(&self, tool: &HttpTool) -> String {
        format!(
            "urn:air:{}:conduit/tool/{}",
            self.domain,
            conduit::tool_registry::encode_path_segment(&tool.id)
        )
    }

    fn result(&self, id: String, tool: &HttpTool, score: usize) -> Value {
        json!({
            "identifier": id, "displayName": tool.name, "description": tool.description,
            "type": "application/json", "capabilities": tool.capability.iter().collect::<Vec<_>>(),
            "tags": [tool.category, tool.provider], "score": score,
            "data": {"method": "POST", "url": format!("{}/v1/catalog/{}/call", self.origin,
                conduit::tool_registry::encode_path_segment(&tool.id))}
        })
    }
}

fn response(status: StatusCode, body: Value) -> Response {
    (status, [("cache-control", "private, no-store")], Json(body)).into_response()
}

fn failure(status: StatusCode, code: &str, message: &str) -> Response {
    response(status, json!({"error": {"code": code, "message": message}}))
}

fn unavailable() -> Response {
    failure(
        StatusCode::SERVICE_UNAVAILABLE,
        "UNAVAILABLE",
        "Registry publisher is not configured",
    )
}

pub(super) async fn manifest(State(state): State<AppState>) -> Response {
    match &state.ard {
        Some(publisher) => Json(publisher.manifest()).into_response(),
        None => unavailable(),
    }
}

#[derive(Deserialize)]
pub(super) struct Search {
    query: Query,
    federation: Option<String>,
    #[serde(rename = "pageSize")]
    page_size: Option<usize>,
    #[serde(rename = "pageToken")]
    page_token: Option<String>,
}

#[derive(Deserialize)]
struct Query {
    text: String,
    #[serde(rename = "@context")]
    context: Option<Value>,
    #[serde(default)]
    filter: BTreeMap<String, Value>,
}

impl Search {
    fn run<'a>(
        &self,
        publisher: &Publisher,
        tools: impl Iterator<Item = &'a HttpTool>,
    ) -> Result<Value, &'static str> {
        let size = self.page_size.unwrap_or(10);
        if !(1..=100).contains(&size)
            || self.query.text.len() > 1024
            || self.query.text.trim().is_empty()
        {
            return Err("Supply query.text and a pageSize from 1 through 100");
        }
        if !matches!(
            self.federation.as_deref(),
            None | Some("auto" | "none" | "referrals")
        ) {
            return Err("Unknown federation mode");
        }
        if self
            .query
            .context
            .as_ref()
            .is_some_and(|c| c.as_str() != Some(CONTEXT))
        {
            return Err("Only the ARD base context is indexed");
        }
        let mut filters = Vec::new();
        for (key, value) in &self.query.filter {
            if !matches!(
                key.as_str(),
                "type" | "identifier" | "publisher" | "tags" | "capabilities" | "displayName"
            ) {
                return Err("Unsupported filter term");
            }
            let values = value
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or(std::slice::from_ref(value));
            let strings = values
                .iter()
                .map(|v| v.as_str().ok_or("Expected string filter values"))
                .collect::<Result<Vec<_>, _>>()?;
            filters.push((key.as_str(), strings));
        }
        let text = self.query.text.to_lowercase();
        let terms: std::collections::BTreeSet<_> = text.split_whitespace().collect();
        let mut matches = Vec::new();
        for tool in tools {
            let id = publisher.identifier(tool);
            if !filters.iter().all(|(key, values)| {
                values.iter().any(|v| match *key {
                    "type" => *v == "application/json",
                    "identifier" => *v == id,
                    "displayName" => *v == tool.name,
                    "publisher" => *v == publisher.domain,
                    "tags" => *v == tool.category || *v == tool.provider,
                    "capabilities" => tool.capability.as_deref() == Some(*v),
                    _ => false,
                })
            }) {
                continue;
            }
            let searchable = format!(
                "{} {} {} {} {} {}",
                tool.id,
                tool.name,
                tool.description,
                tool.provider,
                tool.category,
                tool.capability.as_deref().unwrap_or("")
            )
            .to_lowercase();
            let hits = terms
                .iter()
                .filter(|term| searchable.contains(**term))
                .count();
            if hits > 0 {
                matches.push((100 * hits / terms.len(), id, tool));
            }
        }
        matches.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let offset = match &self.page_token {
            None => 0,
            Some(cursor) => {
                matches
                    .iter()
                    .position(|(_, id, _)| id == cursor)
                    .ok_or("Invalid pageToken for this result set")?
                    + 1
            }
        };
        let mut page = matches.into_iter().skip(offset);
        let results: Vec<_> = page
            .by_ref()
            .take(size)
            .map(|(score, id, tool)| publisher.result(id, tool, score))
            .collect();
        let next = page
            .next()
            .and_then(|_| results.last())
            .map(|last| last["identifier"].clone());
        let mut body = json!({"results": results});
        if let Some(token) = next {
            body["pageToken"] = token;
        }
        Ok(body)
    }
}

pub(super) async fn search(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Result<Json<Search>, JsonRejection>,
) -> Response {
    if !authorized(&headers, &state.service_token) {
        return failure(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "Service authentication required",
        );
    }
    let policy = match member_policy(&headers, &state, false, None).await {
        Ok(policy) => policy,
        Err((status, _)) => return failure(status, "PERMISSION_DENIED", "Catalog access denied"),
    };
    let Some(publisher) = &state.ard else {
        return unavailable();
    };
    let request = match request {
        Ok(Json(request)) => request,
        Err(e) => {
            return failure(
                e.status(),
                "INVALID_ARGUMENT",
                "Expected an ARD search request",
            )
        }
    };
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let registry = state.registry.read().await;
    let visible = registry
        .list_for(tenant)
        .into_iter()
        .filter(|tool| member_sees_tool(policy.as_ref(), &tool.id));
    match request.run(publisher, visible) {
        Ok(result) => response(StatusCode::OK, result),
        Err(reason) => failure(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", reason),
    }
}

/// A publisher approved by the host. The fixed peer prevents DNS rebinding and leaves
/// the canonical hostname in TLS verification. Caller input never supplies a URL.
#[derive(Deserialize)]
struct SourceConfig {
    origin: String,
    peer: std::net::IpAddr,
    tenant: String,
}

#[derive(Clone)]
pub(super) struct Source {
    publisher: Publisher,
    client: reqwest::Client,
    tenant: String,
}

pub(super) fn sources(raw: &str) -> Result<BTreeMap<String, Source>, &'static str> {
    let configs: Vec<SourceConfig> =
        serde_json::from_str(raw).map_err(|_| "expected an array of ARD sources")?;
    if configs.len() > 64 {
        return Err("too many ARD sources");
    }
    let mut sources = BTreeMap::new();
    for config in configs {
        let publisher = Publisher::parse(&config.origin).ok_or("invalid publisher origin")?;
        let port = Url::parse(&publisher.origin)
            .map_err(|_| "invalid origin")?
            .port_or_known_default();
        if port != Some(443)
            || config.tenant.trim().is_empty()
            || config.peer.is_unspecified()
            || config.peer.is_loopback()
            || config.peer.is_multicast()
        {
            return Err("invalid ARD source binding");
        }
        let client = reqwest::Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(5))
            .resolve(
                &publisher.domain,
                std::net::SocketAddr::new(config.peer, 443),
            )
            .build()
            .map_err(|_| "could not configure ARD source")?;
        let domain = publisher.domain.clone();
        if sources
            .insert(
                domain,
                Source {
                    publisher,
                    client,
                    tenant: config.tenant,
                },
            )
            .is_some()
        {
            return Err("duplicate ARD source");
        }
    }
    Ok(sources)
}

impl Source {
    async fn fetch(&self) -> Result<Value, &'static str> {
        const LIMIT: usize = 256 * 1024;
        let url = format!("{}/.well-known/ard.json", self.publisher.origin);
        let mut remote = self
            .client
            .get(url)
            .header("accept", "application/json")
            .send()
            .await
            .map_err(|_| "Publisher unavailable")?;
        if remote.status() != reqwest::StatusCode::OK
            || remote.content_length().is_some_and(|n| n > LIMIT as u64)
        {
            return Err("Publisher did not supply a bounded manifest");
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = remote.chunk().await.map_err(|_| "Incomplete manifest")? {
            if chunk.len() > LIMIT - bytes.len() {
                return Err("Manifest exceeds byte limit");
            }
            bytes.extend_from_slice(&chunk);
        }
        let manifest: Value = serde_json::from_slice(&bytes).map_err(|_| "Malformed manifest")?;
        validate_manifest(&self.publisher.domain, manifest)
    }
}

fn validate_manifest(domain: &str, manifest: Value) -> Result<Value, &'static str> {
    let entries = manifest["entries"].as_array().ok_or("Missing entries")?;
    if entries.len() > 256 {
        return Err("Too many manifest entries");
    }
    let prefix = format!("urn:air:{domain}:");
    let mut seen = std::collections::BTreeSet::new();
    for entry in entries {
        let id = entry["identifier"]
            .as_str()
            .and_then(|id| id.strip_prefix(&prefix))
            .ok_or("Entry has a foreign publisher")?;
        static NAME: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
            regex::Regex::new(r"^(?:[A-Za-z0-9._~!$&'()*+,;=@/-]|%[0-9A-Fa-f]{2})+(?::(?:[A-Za-z0-9._~!$&'()*+,;=@/-]|%[0-9A-Fa-f]{2})+)?$").unwrap()
        });
        if !NAME.is_match(id) || !seen.insert(id) {
            return Err("Invalid or duplicate identifier");
        }
        if entry["displayName"]
            .as_str()
            .is_none_or(|s| s.trim().is_empty())
            || entry["type"].as_str().is_none_or(|s| !s.contains('/'))
            || entry.get("data").is_some_and(|v| !v.is_object())
            || (entry.get("url").is_some() == entry.get("data").is_some())
        {
            return Err("Incomplete ARD entry");
        }
        if entry.get("trustManifest").is_some() {
            return Err("This resolver does not verify trust attestations");
        }
        if let Some(url) = entry.get("url") {
            let url = url
                .as_str()
                .and_then(|s| Url::parse(s).ok())
                .ok_or("Invalid artifact URL")?;
            if url.scheme() != "https"
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err("Expected an HTTPS artifact URL");
            }
        }
    }
    Ok(json!({"entries": entries}))
}

pub(super) async fn resolve(
    State(state): State<AppState>,
    headers: HeaderMap,
    axum::extract::Path(domain): axum::extract::Path<String>,
) -> Response {
    if !authorized(&headers, &state.service_token) {
        return failure(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "Service authentication required",
        );
    }
    let capability = format!("ard:source:{domain}");
    if let Err((status, _)) = member_policy(&headers, &state, false, Some(&capability)).await {
        return failure(status, "PERMISSION_DENIED", "Catalog access denied");
    }
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let Some(source) = state
        .ard_sources
        .get(&domain)
        .filter(|s| Some(s.tenant.as_str()) == tenant)
    else {
        return failure(StatusCode::NOT_FOUND, "NOT_FOUND", "Unknown publisher");
    };
    match source.fetch().await {
        Ok(manifest) => response(StatusCode::OK, manifest),
        Err(message) => failure(StatusCode::BAD_GATEWAY, "INVALID_MANIFEST", message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publication_binds_only_the_configured_https_origin() {
        for raw in [
            "https://127.0.0.1",
            "http://publisher.example",
            "https://user@publisher.example",
            "https://publisher.example/path",
            "https://publisher.example/?token=1",
        ] {
            assert!(Publisher::parse(raw).is_none(), "{raw}");
        }
        let publisher = Publisher::parse("https://tools.example").unwrap();
        let manifest = validate_manifest("tools.example", publisher.manifest()).unwrap();
        assert_eq!(
            manifest["entries"][0]["url"],
            "https://tools.example/v1/ard"
        );
    }

    #[test]
    fn resolution_preserves_entries_and_refuses_unbound_or_ambiguous_claims() {
        let publisher = Publisher::parse("https://tools.example").unwrap();
        let manifest = publisher.manifest();
        assert_eq!(
            validate_manifest("tools.example", manifest.clone()).unwrap(),
            manifest
        );
        assert!(validate_manifest("other.example", manifest.clone()).is_err());
        for (key, value) in [
            ("data", json!({})),
            ("url", json!("file:///x")),
            ("trustManifest", json!({"identity":"unverified"})),
        ] {
            let mut invalid = manifest.clone();
            invalid["entries"][0][key] = value;
            assert!(validate_manifest("tools.example", invalid).is_err());
        }
        let duplicate = &manifest["entries"][0];
        assert!(
            validate_manifest("tools.example", json!({"entries":[duplicate,duplicate]})).is_err()
        );
    }
}
