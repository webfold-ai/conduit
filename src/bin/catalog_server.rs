#[path = "catalog_server/ard.rs"]
mod ard;

#[path = "catalog_server/http.rs"]
mod http;

use conduit::tool_registry::{HttpTool, PiiEgress, RegistryError, ToolCallReceipt, ToolRegistry};
use http::Routes;
use http::{CatalogReply, Json};
use reqwest::StatusCode;
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use servelet_core::{HeaderMap, Method, Request, Response};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use std::time::Instant;
use tokio::sync::{Mutex, Notify, RwLock};

const MAX_SKILL_BYTES: usize = 1_048_576;
static NEXT_TXN_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Serialize, Deserialize)]
struct SkillDocument {
    name: String,
    description: String,
    content: String,
    #[serde(default)]
    tenant_id: Option<String>,
}

#[derive(Clone)]
struct AppState {
    ard: Option<ard::Publisher>,
    ard_sources: Arc<BTreeMap<String, ard::Source>>,
    registry: Arc<RwLock<ToolRegistry>>,
    skills: Arc<RwLock<BTreeMap<String, SkillDocument>>>,
    catalog_path: PathBuf,
    skills_path: PathBuf,
    credentials_path: PathBuf,
    pending_oauth_path: PathBuf,
    memberships_path: PathBuf,
    memberships: Arc<RwLock<BTreeMap<String, MemberPolicy>>>,
    cli_tools: Arc<RwLock<BTreeMap<String, CliTool>>>,
    cli_path: PathBuf,
    cli_allowlist: Arc<BTreeMap<String, PathBuf>>,
    run_receipts: Arc<RwLock<Vec<RunReceipt>>>,
    runs_path: PathBuf,
    call_audits: Arc<RwLock<Vec<CallAudit>>>,
    calls_path: PathBuf,
    master_key: Option<[u8; 32]>,
    service_token: Arc<String>,
    admin_token: Arc<String>,
    started: Instant,
    calls: Arc<AtomicU64>,
    failures: Arc<AtomicU64>,
    pending_oauth: Arc<tokio::sync::Mutex<BTreeMap<String, PendingOAuth>>>,
    mcp_sessions: Arc<RwLock<BTreeMap<String, McpSession>>>,
    /// Counters of the Operately outbox driver (state `disabled` when the
    /// driver is not configured). Counts only; see `conduit::outbox_driver`.
    outbox: Arc<conduit::outbox_driver::DriverStats>,
}

#[derive(Clone)]
struct McpSession {
    tenant_id: Option<String>,
    member_id: Option<String>,
    events: Arc<Mutex<Vec<(u64, String)>>>,
    next_event_id: Arc<AtomicU64>,
    notify: Arc<Notify>,
    last_activity_unix: Arc<AtomicU64>,
    closed: Arc<AtomicBool>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PendingOAuth {
    tool_id: String,
    tenant_id: Option<String>,
    credential_name: String,
    code_verifier: String,
    created_unix: i64,
}

#[derive(Deserialize)]
struct OAuthStartInput {
    tool_id: String,
    credential_name: String,
}

#[derive(Deserialize)]
struct OAuthCallbackQuery {
    state: String,
    code: Option<String>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct CatalogImport {
    tools: Vec<HttpTool>,
}

#[derive(Deserialize)]
struct CredentialProbeInput {
    tool_id: String,
    #[serde(default)]
    tenant_id: Option<String>,
}

#[derive(Deserialize)]
struct OpenApiImport {
    provider: String,
    #[serde(default)]
    category: String,
    #[serde(default)]
    tenant_id: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    credential: Option<conduit::tool_registry::CredentialBinding>,
    #[serde(default)]
    additional_credentials: Vec<conduit::tool_registry::CredentialBinding>,
    #[serde(default)]
    spec: Option<Value>,
}

#[derive(Deserialize)]
struct ApiGuruImport {
    api_id: String,
    version: String,
    #[serde(default)]
    category: String,
    #[serde(default)]
    tenant_id: Option<String>,
    #[serde(default)]
    credential: Option<conduit::tool_registry::CredentialBinding>,
    #[serde(default)]
    additional_credentials: Vec<conduit::tool_registry::CredentialBinding>,
}

#[derive(Deserialize)]
struct ApiGuruSearch {
    #[serde(default)]
    q: String,
    #[serde(default = "api_guru_limit")]
    limit: usize,
}

fn api_guru_limit() -> usize {
    25
}

async fn api_guru_index() -> Result<Value, (StatusCode, Json<Value>)> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(20))
        .build()
        .map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
    let response = client
        .get("https://api.apis.guru/v2/list.json")
        .send()
        .await
        .map_err(|e| error(StatusCode::BAD_GATEWAY, format!("APIs.guru index: {e}")))?;
    if !response.status().is_success() {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "APIs.guru index unavailable",
        ));
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
    if bytes.len() > 32 * 1024 * 1024 {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "APIs.guru index exceeds 32 MiB",
        ));
    }
    serde_json::from_slice(&bytes).map_err(|e| {
        error(
            StatusCode::BAD_GATEWAY,
            format!("invalid APIs.guru index: {e}"),
        )
    })
}

async fn api_guru_search(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let query: ApiGuruSearch = http::query(&req)?;
    let headers = req.headers;
    // This is a public-source directory; admin auth is still required so catalogue operators
    // control which upstream inventory is exposed to their tenants.
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if query.limit == 0 || query.limit > 100 {
        return Err(error(StatusCode::BAD_REQUEST, "limit must be 1..100"));
    }
    let index = api_guru_index().await?;
    let needle = query.q.trim().to_lowercase();
    let mut entries = Vec::new();
    if let Some(apis) = index.as_object() {
        for (id, entry) in apis {
            let info = &entry["versions"][entry["preferred"].as_str().unwrap_or("")]["info"];
            let title = info["title"].as_str().unwrap_or(id);
            let description = info["description"].as_str().unwrap_or("");
            let categories = info["x-apisguru-categories"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if !needle.is_empty()
                && !format!("{id} {title} {description} {categories:?}")
                    .to_lowercase()
                    .contains(&needle)
            {
                continue;
            }
            entries.push(json!({"id":id,"title":title,"description":description,"preferred_version":entry["preferred"],"versions":entry["versions"].as_object().map(|v|v.keys().cloned().collect::<Vec<_>>()).unwrap_or_default(),"categories":categories,"license":info["license"],"source":"APIs.guru OpenAPI Directory"}));
            if entries.len() == query.limit {
                break;
            }
        }
    }
    Ok(Json(
        json!({"source":"https://api.apis.guru/v2/list.json","count":entries.len(),"apis":entries}),
    ))
}

async fn api_guru_import(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let input: ApiGuruImport = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if input.api_id.trim().is_empty()
        || input.version.trim().is_empty()
        || input.api_id.contains('/')
        || input.version.contains('/')
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "api_id and version are required directory identifiers",
        ));
    }
    let index = api_guru_index().await?;
    let metadata = index
        .get(&input.api_id)
        .and_then(|v| v.get("versions"))
        .and_then(|v| v.get(&input.version))
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "API/version not found in APIs.guru"))?;
    let spec_url = metadata["swaggerUrl"].as_str().ok_or_else(|| {
        error(
            StatusCode::BAD_GATEWAY,
            "directory entry has no OpenAPI document",
        )
    })?;
    let parsed =
        reqwest::Url::parse(spec_url).map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
    if parsed.scheme() != "https"
        || parsed.host_str() != Some("api.apis.guru")
        || !parsed.path().starts_with("/v2/specs/")
    {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "directory returned an untrusted document URL",
        ));
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
    let response = client
        .get(parsed)
        .send()
        .await
        .map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
    if !response.status().is_success() {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "OpenAPI document unavailable",
        ));
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
    if bytes.len() > 32 * 1024 * 1024 {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "OpenAPI document exceeds 32 MiB",
        ));
    }
    let spec: Value = serde_json::from_slice(&bytes).map_err(|e| {
        error(
            StatusCode::BAD_GATEWAY,
            format!("invalid OpenAPI JSON: {e}"),
        )
    })?;
    let license = spec["info"]["license"]["name"]
        .as_str()
        .unwrap_or("")
        .to_ascii_lowercase();
    if !["cc0", "cc0 1.0", "cc0-1.0", "cc0 1.0 universal"].contains(&license.trim()) {
        return Err(error(
            StatusCode::FORBIDDEN,
            "automatic import requires an OpenAPI spec explicitly licensed CC0; use the inline importer for sources you are authorized to publish",
        ));
    }
    let provider = input
        .api_id
        .chars()
        .map(|c| if c == '.' || c == ':' { '_' } else { c })
        .collect::<String>();
    let forwarded_headers = headers;
    import_openapi(
        state,
        forwarded_headers,
        OpenApiImport {
            provider,
            category: input.category,
            tenant_id: input.tenant_id,
            base_url: None,
            credential: input.credential,
            additional_credentials: input.additional_credentials,
            spec: Some(spec),
        },
    )
    .await
}

#[derive(Deserialize)]
struct BundleInput {
    skill: SkillDocument,
    #[serde(default)]
    tools: Vec<HttpTool>,
    #[serde(default)]
    credentials: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CliTool {
    id: String,
    #[serde(default)]
    tenant_id: Option<String>,
    provider: String,
    name: String,
    description: String,
    binary_id: String,
    #[serde(default)]
    prefix_args: Vec<String>,
    allowed_arg_prefixes: Vec<Vec<String>>,
    #[serde(default)]
    credential_env: Vec<CliCredentialBinding>,
    #[serde(default = "default_cli_timeout")]
    timeout_secs: u64,
}

fn default_cli_timeout() -> u64 {
    30
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CliCredentialBinding {
    credential_name: String,
    env_var: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RunReceipt {
    run_id: String,
    tool_id: String,
    tenant_id: Option<String>,
    member_id: Option<String>,
    started_at: String,
    duration_ms: u64,
    exit_code: Option<i32>,
    timed_out: bool,
    stdout: String,
    stderr: String,
    truncated: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CallAudit {
    tenant_id: Option<String>,
    member_id: Option<String>,
    receipt: ToolCallReceipt,
}

#[derive(Deserialize)]
struct CliRunInput {
    #[serde(default)]
    args: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct MemberPolicy {
    tenant_id: String,
    member_id: String,
    role: String,
    /// `None` means all tenant tools for member/admin/owner, as in Treg.
    #[serde(default)]
    tool_ids: Option<Vec<String>>,
}

fn member_sees_tool(policy: Option<&MemberPolicy>, id: &str) -> bool {
    policy.is_none_or(|p| {
        matches!(p.role.as_str(), "owner" | "admin")
            || p.tool_ids
                .as_ref()
                .is_none_or(|ids| ids.iter().any(|v| v == id))
    })
}

fn membership_key(tenant: &str, member: &str) -> String {
    format!("{tenant}\0{member}")
}

async fn member_policy(
    headers: &HeaderMap,
    state: &AppState,
    write: bool,
    tool: Option<&str>,
) -> Result<Option<MemberPolicy>, (StatusCode, Json<Value>)> {
    let enforced = std::env::var("CONDUIT_ENFORCE_MEMBERSHIP")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(false);
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let member = headers
        .get("x-ptyktos-member")
        .and_then(|v| v.to_str().ok());
    let (Some(tenant), Some(member)) = (tenant, member) else {
        if enforced {
            return Err(error(
                StatusCode::FORBIDDEN,
                "tenant member identity required",
            ));
        }
        return Ok(None);
    };
    let policy = state
        .memberships
        .read()
        .await
        .get(&membership_key(tenant, member))
        .cloned();
    let Some(policy) = policy else {
        if enforced {
            return Err(error(
                StatusCode::FORBIDDEN,
                "tenant membership is not provisioned",
            ));
        }
        return Ok(None);
    };
    if write && !matches!(policy.role.as_str(), "owner" | "admin" | "member") {
        return Err(error(
            StatusCode::FORBIDDEN,
            "viewer membership cannot call tools",
        ));
    }
    if let Some(id) = tool {
        if !matches!(policy.role.as_str(), "owner" | "admin")
            && policy
                .tool_ids
                .as_ref()
                .is_some_and(|ids| !ids.iter().any(|v| v == id))
        {
            return Err(error(
                StatusCode::FORBIDDEN,
                "tool is not allowed for this member",
            ));
        }
    }
    Ok(Some(policy))
}

#[derive(Deserialize)]
struct SearchQuery {
    q: Option<String>,
    category: Option<String>,
    provider: Option<String>,
}

#[derive(Deserialize)]
struct CredentialInput {
    value: String,
}

fn authorized(headers: &HeaderMap, expected: &str) -> bool {
    let Some(provided) = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
    else {
        return false;
    };
    constant_time_eq(provided.as_bytes(), expected.as_bytes())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        diff |= usize::from(a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0));
    }
    diff == 0
}

fn error(status: StatusCode, message: impl Into<String>) -> (StatusCode, Json<Value>) {
    (status, Json(json!({"error": message.into()})))
}

fn registry_status(err: RegistryError) -> (StatusCode, Json<Value>) {
    match err {
        RegistryError::UnknownTool(_) => error(StatusCode::NOT_FOUND, err.to_string()),
        RegistryError::Invalid(_) | RegistryError::InvalidArguments(_) => {
            error(StatusCode::BAD_REQUEST, err.to_string())
        }
        RegistryError::MissingCredential(_) => {
            error(StatusCode::FAILED_DEPENDENCY, err.to_string())
        }
        // The call was refused before any provider request was made: the
        // arguments carry PII the tool is not cleared to egress (or unscanned
        // multipart bytes). That is a client-input problem, not a provider one.
        RegistryError::SensitiveInput | RegistryError::UnscreenedMedia => {
            error(StatusCode::BAD_REQUEST, err.to_string())
        }
        RegistryError::OAuth(_) => error(StatusCode::FAILED_DEPENDENCY, err.to_string()),
        RegistryError::ResponseTooLarge(_) => error(StatusCode::BAD_GATEWAY, err.to_string()),
        RegistryError::Request(_) => error(StatusCode::BAD_GATEWAY, err.to_string()),
    }
}

fn has_oauth(tool: &HttpTool) -> bool {
    tool.credential
        .iter()
        .chain(tool.additional_credentials.iter())
        .any(|b| b.injector == "oauth")
}

async fn catalog(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let q: SearchQuery = http::query(&req)?;
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let policy = member_policy(&headers, &state, false, None).await?;
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let registry = state.registry.read().await;
    let tools = match (q.q.as_deref(), q.category.as_deref()) {
        (Some(query), category) => registry.search_for(query, category, tenant),
        (None, Some(category)) => registry.search_for("", Some(category), tenant),
        (None, None) => registry.list_for(tenant),
    };
    let tools: Vec<_> = tools
        .into_iter()
        .filter(|tool| {
            q.provider
                .as_deref()
                .is_none_or(|provider| tool.provider.eq_ignore_ascii_case(provider))
        })
        .filter(|tool| member_sees_tool(policy.as_ref(), &tool.id))
        .collect();
    Ok(Json(json!({"tools": tools})))
}

async fn providers(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let policy = member_policy(&headers, &state, false, None).await?;
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let registry = state.registry.read().await;
    let mut grouped: BTreeMap<String, (usize, BTreeMap<String, usize>)> = BTreeMap::new();
    for tool in registry.list_for(tenant).into_iter().filter(|tool| {
        policy.as_ref().is_none_or(|p| {
            matches!(p.role.as_str(), "owner" | "admin")
                || p.tool_ids
                    .as_ref()
                    .is_none_or(|ids| ids.iter().any(|id| id == &tool.id))
        })
    }) {
        let (count, categories) = grouped.entry(tool.provider.clone()).or_default();
        *count += 1;
        *categories.entry(tool.category.clone()).or_default() += 1;
    }
    let providers: Vec<_> = grouped
        .into_iter()
        .map(|(name, (tool_count, categories))| {
            json!({"name":name,"tool_count":tool_count,"categories":categories})
        })
        .collect();
    Ok(Json(json!({"providers":providers})))
}

async fn tool_get(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let id = http::param(&req, "id")?;
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    member_policy(&headers, &state, false, Some(&id)).await?;
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let registry = state.registry.read().await;
    match registry.get_for(&id, tenant) {
        Some(tool) => Ok(Json(json!({"tool": tool}))),
        None => Err(error(StatusCode::NOT_FOUND, "tool not found")),
    }
}

async fn tool_call(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let id = http::param(&req, "id")?;
    let args: Value = http::json(&req, http::LARGE_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    member_policy(&headers, &state, true, Some(&id)).await?;
    let tenant_owned = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let tenant = tenant_owned.as_deref();
    let member_id = headers
        .get("x-ptyktos-member")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let registry = state.registry.read().await;
    state.calls.fetch_add(1, Ordering::Relaxed);
    let generation = registry.credential_generation();
    let result = registry.call_for(&id, args, tenant).await;
    let refreshed = registry.credential_generation() != generation;
    let updated_credentials = if refreshed {
        Some(registry.credential_entries())
    } else {
        None
    };
    drop(registry);
    if let Some(entries) = updated_credentials {
        if let Some(key) = state.master_key.as_ref() {
            persist_credentials(&entries, key, &state.credentials_path).map_err(|e| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("credential refresh succeeded but persistence failed: {e}"),
                )
            })?;
        } else {
            return Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "OAuth token refresh requires encrypted credential storage; configure CONDUIT_MASTER_KEY_HEX",
            ));
        }
    }
    match result {
        Ok((result, receipt)) => {
            let audit = CallAudit {
                tenant_id: tenant_owned,
                member_id,
                receipt: receipt.clone(),
            };
            let mut audits = state.call_audits.write().await;
            audits.push(audit);
            if audits.len() > 10_000 {
                let excess = audits.len() - 10_000;
                audits.drain(0..excess);
            }
            persist_json(&state.calls_path, &*audits)
                .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
            Ok(Json(json!({"result": result, "receipt": receipt})))
        }
        Err(err) => {
            state.failures.fetch_add(1, Ordering::Relaxed);
            Err(registry_status(err))
        }
    }
}

async fn mcp(req: Request) -> Result<Response, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let request: Value = http::json(&req, http::LARGE_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let session_id = headers.get("mcp-session-id").and_then(|v| v.to_str().ok());
    if method != "initialize" {
        if let Some(session_id) = session_id {
            validate_mcp_session(&state, &headers, session_id).await?;
        }
    }
    // JSON-RPC notifications have no `id`; MCP clients expect an empty 202
    // response rather than a JSON-RPC result object.
    if request.get("id").is_none() {
        return Ok(StatusCode::ACCEPTED.into_response());
    }
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    match method {
        "initialize" => {
            let mut random = [0u8; 24];
            SystemRandom::new().fill(&mut random).map_err(|_| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "MCP session id generation failed",
                )
            })?;
            let session_id = hex(&random);
            let now = chrono::Utc::now().timestamp() as u64;
            let mut sessions = state.mcp_sessions.write().await;
            sessions.retain(|_, session| {
                session.last_activity_unix.load(Ordering::Relaxed) + 86_400 > now
            });
            sessions.insert(
                session_id.clone(),
                McpSession {
                    tenant_id: headers
                        .get("x-ptyktos-tenant")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned),
                    member_id: headers
                        .get("x-ptyktos-member")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned),
                    events: Arc::new(Mutex::new(Vec::new())),
                    next_event_id: Arc::new(AtomicU64::new(1)),
                    notify: Arc::new(Notify::new()),
                    last_activity_unix: Arc::new(AtomicU64::new(now)),
                    closed: Arc::new(AtomicBool::new(false)),
                },
            );
            let mut response = Json(json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-03-26","capabilities":{"tools":{"listChanged":false}},"serverInfo":{"name":"conduit-catalog","version":env!("CARGO_PKG_VERSION")}}})).into_response();
            response
                .headers_mut()
                .insert("mcp-session-id", session_id.as_str());
            Ok(response)
        }
        "notifications/initialized" => Ok(StatusCode::ACCEPTED.into_response()),
        "ping" => Ok(Json(json!({"jsonrpc":"2.0","id":id,"result":{}})).into_response()),
        "tools/list" => {
            let tenant = headers
                .get("x-ptyktos-tenant")
                .and_then(|v| v.to_str().ok());
            let policy = member_policy(&headers, &state, false, None).await?;
            let registry = state.registry.read().await;
            let mut tools: Vec<Value> = registry.list_for(tenant).into_iter().filter(|tool| member_sees_tool(policy.as_ref(), &tool.id))
                .map(|tool| json!({"name":tool.id,"title":tool.name,"description":tool.description,"inputSchema":if tool.input_schema.is_object() { tool.input_schema.clone() } else { json!({"type":"object","properties":{"query":{"type":"object"},"body":{}}}) },"annotations":{"readOnlyHint":tool.method == "GET","destructiveHint":tool.method == "DELETE","openWorldHint":true},"_meta":{"provider":tool.provider,"category":tool.category,"price_micros":tool.price_micros}})).collect();
            // Plannotator-shaped artifact tools — native to conduit::artifact (kleis::kvlog backed),
            // NOT HTTP-backed. Exposed so any MCP client (codex, claude, pi, oh-my-pi) can publish/read
            // artifacts via the same /mcp endpoint they use for everything else.
            let artifact_tools = vec![
                (
                    "artifact_capabilities",
                    "Discover Plannotator artifact server capabilities",
                ),
                ("project_list", "List artifact projects"),
                ("project_create", "Create an artifact project"),
                ("project_rename", "Rename an artifact project"),
                ("project_archive", "Archive an artifact project"),
                ("project_unarchive", "Unarchive an artifact project"),
                (
                    "artifact_create_upload",
                    "Stage a new artifact upload (returns upload URLs)",
                ),
                (
                    "artifact_commit_upload",
                    "Commit a staged upload to a new/immutable artifact version",
                ),
                (
                    "artifact_list",
                    "List artifacts, optionally filtered by project",
                ),
                ("artifact_get", "Get artifact metadata + current version"),
                (
                    "artifact_open",
                    "Read raw artifact content (single version)",
                ),
                ("artifact_version_list", "List all versions of an artifact"),
                ("artifact_diff", "Diff two versions of an artifact"),
                ("artifact_set_visibility", "Change artifact access setting"),
                ("artifact_set_tags", "Replace artifact tags"),
                (
                    "artifact_restore_version",
                    "Restore a previous artifact version as current",
                ),
                ("artifact_delete", "Delete an artifact"),
                (
                    "comment_list",
                    "List comment threads on an artifact version",
                ),
                ("comment_get", "Get a single comment thread"),
                (
                    "comment_create",
                    "Create a comment thread on an artifact version",
                ),
                ("comment_reply", "Reply to a comment thread"),
                ("comment_update", "Edit a comment thread or reply"),
                ("comment_resolve", "Mark a comment thread as resolved"),
                ("comment_delete", "Delete a comment thread or reply"),
            ];
            for (name, description) in artifact_tools {
                tools.push(json!({
                    "name": name,
                    "title": name,
                    "description": description,
                    "inputSchema": {"type":"object","properties":{"arguments":{"type":"object"}}},
                    "annotations": {"readOnlyHint": matches!(name, "artifact_capabilities" | "project_list" | "artifact_list" | "artifact_get" | "artifact_open" | "artifact_version_list" | "artifact_diff" | "comment_list" | "comment_get"), "destructiveHint": matches!(name, "artifact_delete" | "comment_delete" | "project_archive"), "openWorldHint": true},
                    "_meta": {"provider": "ptyktos-artifact", "category": "artifact", "price_micros": 0}
                }));
            }
            Ok(Json(json!({"jsonrpc":"2.0","id":id,"result":{"tools":tools}})).into_response())
        }
        "tools/call" => {
            let params = request.get("params").cloned().unwrap_or(Value::Null);
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| error(StatusCode::BAD_REQUEST, "tools/call requires params.name"))?;
            // Route Plannotator-shaped artifact tools (artifact_*, project_*, comment_*) directly
            // to conduit::artifact — these aren't HTTP-backed tools, they're native
            // Plannotator-API calls against the local kleis::kvlog-backed artifact store.
            if conduit::artifact::is_artifact_tool(name)
                || name.starts_with("artifact_")
                || name.starts_with("project_")
                || name.starts_with("comment_")
            {
                let arguments = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let args_str = serde_json::to_string(&arguments).unwrap_or_else(|_| "{}".into());
                return match conduit::artifact::call_json(name, &args_str) {
                    Ok(result) => {
                        let text = result.clone();
                        Ok(Json(json!({
                            "jsonrpc":"2.0","id":id,
                            "result":{"content":[{"type":"text","text":text}],
                                      "structuredContent":serde_json::from_str::<Value>(&result).unwrap_or(Value::Null),
                                      "isError":false}
                        })).into_response())
                    }
                    Err(e) => Ok(Json(json!({
                        "jsonrpc":"2.0","id":id,
                        "result":{"content":[{"type":"text","text":e}],"isError":true}
                    }))
                    .into_response()),
                };
            }
            member_policy(&headers, &state, true, Some(name)).await?;
            let tenant = headers
                .get("x-ptyktos-tenant")
                .and_then(|v| v.to_str().ok());
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let registry = state.registry.read().await;
            state.calls.fetch_add(1, Ordering::Relaxed);
            let generation = registry.credential_generation();
            let result = registry.call_for(name, arguments, tenant).await;
            let refreshed = registry.credential_generation() != generation;
            let entries = if refreshed {
                Some(registry.credential_entries())
            } else {
                None
            };
            drop(registry);
            if let Some(entries) = entries {
                if let Some(key) = state.master_key.as_ref() {
                    persist_credentials(&entries, key, &state.credentials_path)
                        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
                }
            }
            match result {
                Ok((result, receipt)) => {
                    let audit = CallAudit {
                        tenant_id: tenant.map(str::to_owned),
                        member_id: headers
                            .get("x-ptyktos-member")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned),
                        receipt: receipt.clone(),
                    };
                    let mut audits = state.call_audits.write().await;
                    audits.push(audit);
                    if audits.len() > 10_000 {
                        let excess = audits.len() - 10_000;
                        audits.drain(0..excess);
                    }
                    persist_json(&state.calls_path, &*audits)
                        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
                    let is_error = !(200..300).contains(&receipt.status);
                    let text = serde_json::to_string(&result).unwrap_or_else(|_| "null".into());
                    let response = json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":text}],"structuredContent":result,"isError":is_error}});
                    if let Some(session_id) = session_id {
                        publish_mcp_event(&state, session_id, &response).await;
                    }
                    Ok(Json(response).into_response())
                }
                Err(err) => {
                    state.failures.fetch_add(1, Ordering::Relaxed);
                    let response = json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":err.to_string()}],"isError":true}});
                    if let Some(session_id) = session_id {
                        publish_mcp_event(&state, session_id, &response).await;
                    }
                    Ok(Json(response).into_response())
                }
            }
        }
        _ => Ok(Json(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"method not found"}}),
        )
        .into_response()),
    }
}

async fn validate_mcp_session(
    state: &AppState,
    headers: &HeaderMap,
    session_id: &str,
) -> Result<McpSession, (StatusCode, Json<Value>)> {
    let session = state
        .mcp_sessions
        .read()
        .await
        .get(session_id)
        .cloned()
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "unknown or closed MCP session"))?;
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let member = headers
        .get("x-ptyktos-member")
        .and_then(|v| v.to_str().ok());
    if session.tenant_id.as_deref() != tenant || session.member_id.as_deref() != member {
        return Err(error(
            StatusCode::FORBIDDEN,
            "MCP session identity does not match",
        ));
    }
    let now = chrono::Utc::now().timestamp() as u64;
    if session.last_activity_unix.load(Ordering::Relaxed) + 86_400 <= now {
        state.mcp_sessions.write().await.remove(session_id);
        return Err(error(StatusCode::NOT_FOUND, "MCP session expired"));
    }
    session.last_activity_unix.store(now, Ordering::Relaxed);
    Ok(session)
}

async fn publish_mcp_event(state: &AppState, session_id: &str, value: &Value) {
    if let Some(session) = state.mcp_sessions.read().await.get(session_id).cloned() {
        let id = session.next_event_id.fetch_add(1, Ordering::Relaxed);
        let data = serde_json::to_string(value).unwrap_or_else(|_| "null".into());
        let mut events = session.events.lock().await;
        events.push((id, data));
        if events.len() > 1000 {
            let excess = events.len() - 1000;
            events.drain(0..excess);
        }
        drop(events);
        session.notify.notify_waiters();
    }
}

async fn mcp_stream(req: Request) -> Result<Response, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let session_id = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "Mcp-Session-Id is required"))?;
    let session = validate_mcp_session(&state, &headers, session_id).await?;
    let cursor = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let (send, receive) = tokio::sync::mpsc::channel(1);
    tokio::spawn(async move {
        let mut cursor = cursor;
        loop {
            if session.closed.load(Ordering::Relaxed) {
                break;
            }
            session
                .last_activity_unix
                .store(chrono::Utc::now().timestamp() as u64, Ordering::Relaxed);
            let next = session
                .events
                .lock()
                .await
                .iter()
                .find(|(id, _)| *id > cursor)
                .cloned();
            if let Some((id, data)) = next {
                let mut frame = format!("id: {id}\n");
                for line in data.lines() {
                    frame.push_str("data: ");
                    frame.push_str(line);
                    frame.push('\n');
                }
                frame.push('\n');
                if send.send(Ok(frame.into_bytes())).await.is_err() {
                    break;
                }
                cursor = id;
                continue;
            }
            tokio::select! {
                _ = send.closed() => break,
                _ = session.notify.notified() => {},
                _ = tokio::time::sleep(std::time::Duration::from_secs(20)) => {},
            }
        }
    });
    Ok(servelet_h1::streaming(
        Response::ok(Vec::new())
            .with_header("content-type", "text/event-stream")
            .with_header("cache-control", "no-cache"),
        receive,
    ))
}

async fn mcp_close(req: Request) -> Result<StatusCode, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let session_id = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "Mcp-Session-Id is required"))?;
    let session = validate_mcp_session(&state, &headers, session_id).await?;
    session.closed.store(true, Ordering::Relaxed);
    session.notify.notify_waiters();
    state.mcp_sessions.write().await.remove(session_id);
    Ok(StatusCode::OK)
}

async fn catalog_import(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let input: CatalogImport = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if input.tools.len() > 5000 {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "import limited to 5000 tools",
        ));
    }
    if state.master_key.is_none() && input.tools.iter().any(has_oauth) {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "OAuth credentials require CONDUIT_MASTER_KEY_HEX",
        ));
    }
    // Validate the complete batch before mutating the live catalogue.
    let mut validation = ToolRegistry::new();
    for tool in &input.tools {
        validation.register(tool.clone()).map_err(registry_status)?;
    }
    let mut registry = state.registry.write().await;
    for tool in input.tools {
        registry.register(tool).map_err(registry_status)?;
    }
    persist_tools(&registry, &state.catalog_path)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(
        json!({"ok":true,"imported":validation.definitions().len()}),
    ))
}

async fn bundle_register(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let input: BundleInput = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if input.skill.name.trim().is_empty()
        || input.skill.content.is_empty()
        || input.skill.content.len() > MAX_SKILL_BYTES
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "bundle skill needs a name and content no larger than 1 MiB",
        ));
    }
    if input.tools.len() > 500 || input.credentials.len() > 100 {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "bundle limit is 500 tools and 100 credentials",
        ));
    }
    if !input.credentials.is_empty() && state.master_key.is_none() {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "bundle credentials require CONDUIT_MASTER_KEY_HEX",
        ));
    }
    let mut validation = ToolRegistry::new();
    let mut ids = std::collections::BTreeSet::new();
    for tool in &input.tools {
        if tool.tenant_id != input.skill.tenant_id {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "all bundle tools must share the skill tenant scope",
            ));
        }
        if !ids.insert(tool.id.clone()) {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "bundle contains duplicate tool ids",
            ));
        }
        if state.master_key.is_none() && has_oauth(tool) {
            return Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "OAuth credentials require CONDUIT_MASTER_KEY_HEX",
            ));
        }
        validation.register(tool.clone()).map_err(registry_status)?;
    }
    if input
        .credentials
        .values()
        .any(|v| v.is_empty() || v.len() > 16 * 1024)
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "each bundle credential must be 1 byte to 16 KiB",
        ));
    }
    let mut registry = state.registry.write().await;
    let mut skills = state.skills.write().await;
    let existing_credentials = registry.credential_entries();
    for tool in &input.tools {
        for binding in tool
            .credential
            .iter()
            .chain(tool.additional_credentials.iter())
        {
            let scoped_key = input
                .skill
                .tenant_id
                .as_deref()
                .map(|t| format!("tenant:{t}:{}", binding.name));
            if !input.credentials.contains_key(&binding.name)
                && !scoped_key
                    .as_ref()
                    .is_some_and(|key| existing_credentials.contains_key(key))
                && !existing_credentials.contains_key(&binding.name)
            {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "bundle tool {} references missing credential {}",
                        tool.id, binding.name
                    ),
                ));
            }
            for extra in [
                &binding.client_id_credential,
                &binding.client_secret_credential,
            ]
            .into_iter()
            .flatten()
            {
                let scoped = input
                    .skill
                    .tenant_id
                    .as_deref()
                    .map(|t| format!("tenant:{t}:{extra}"));
                if !input.credentials.contains_key(extra)
                    && !scoped
                        .as_ref()
                        .is_some_and(|key| existing_credentials.contains_key(key))
                    && !existing_credentials.contains_key(extra)
                {
                    return Err(error(
                        StatusCode::BAD_REQUEST,
                        format!(
                            "bundle OAuth binding references missing client credential {extra}"
                        ),
                    ));
                }
            }
        }
    }
    let mut next_tools = registry.definitions();
    next_tools.extend(input.tools.clone());
    let mut next_skills = skills.clone();
    next_skills.insert(input.skill.name.clone(), input.skill.clone());
    let mut next_credentials = registry.credential_entries();
    for (name, secret) in &input.credentials {
        let key = input
            .skill
            .tenant_id
            .as_deref()
            .map(|tenant| format!("tenant:{tenant}:{name}"))
            .unwrap_or_else(|| name.clone());
        next_credentials.insert(key, secret.clone());
    }
    let catalog_bytes = serde_json::to_vec_pretty(&next_tools)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let skills_bytes = serde_json::to_vec_pretty(&next_skills)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let mut files = vec![
        (state.catalog_path.clone(), catalog_bytes),
        (state.skills_path.clone(), skills_bytes),
    ];
    if !input.credentials.is_empty() {
        let key = state.master_key.as_ref().expect("validated master key");
        let encrypted = encrypted_credentials(&next_credentials, key)
            .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        files.push((
            state.credentials_path.clone(),
            serde_json::to_vec_pretty(&encrypted)
                .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?,
        ));
    }
    persist_files_atomic(files).map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    for tool in input.tools {
        registry.register(tool).expect("validated tool");
    }
    if !input.credentials.is_empty() {
        registry.replace_credentials(next_credentials);
    }
    *skills = next_skills;
    Ok(Json(
        json!({"ok":true,"skill":input.skill.name,"tools":ids.len(),"credentials":input.credentials.len()}),
    ))
}

async fn openapi_import(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let input: OpenApiImport = http::json(&req, http::LARGE_BODY)?;
    let headers = req.headers;
    import_openapi(state, headers, input).await
}

async fn import_openapi(
    state: AppState,
    headers: HeaderMap,
    input: OpenApiImport,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if input.provider.trim().is_empty() {
        return Err(error(StatusCode::BAD_REQUEST, "provider is required"));
    }
    let spec = input
        .spec
        .as_ref()
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "spec is required"))?;
    let base = input
        .base_url
        .or_else(|| {
            input
                .spec
                .as_ref()
                .expect("validated OpenAPI spec")
                .get("servers")
                .and_then(Value::as_array)
                .and_then(|v| v.first())
                .and_then(|v| v.get("url"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .ok_or_else(|| {
            error(
                StatusCode::BAD_REQUEST,
                "OpenAPI spec needs servers[0].url or base_url",
            )
        })?;
    let parsed = reqwest::Url::parse(&base)
        .map_err(|e| error(StatusCode::BAD_REQUEST, format!("invalid base URL: {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "base URL must be absolute HTTP(S)",
        ));
    }
    let paths = spec
        .get("paths")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            error(
                StatusCode::BAD_REQUEST,
                "OpenAPI spec paths must be an object",
            )
        })?;
    let mut tools = Vec::new();
    let skipped_path_parameters = 0usize;
    let mut skipped_request_media_operations = 0usize;
    for (path, path_item) in paths {
        let Some(ops) = path_item.as_object() else {
            continue;
        };
        for method in ["get", "post", "put", "patch", "delete"] {
            let Some(operation) = ops.get(method) else {
                continue;
            };
            let Some(operation) = operation.as_object() else {
                continue;
            };
            let op_id = operation
                .get("operationId")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    format!("{}-{}", method, path.trim_matches('/').replace('/', "-"))
                });
            let id = format!("{}.{}", input.provider, op_id);
            let parameters = operation
                .get("parameters")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .chain(
                    ops.get("parameters")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten(),
                );
            let query_parameters: Vec<String> = parameters
                .filter(|p| p.get("in").and_then(Value::as_str) == Some("query"))
                .filter_map(|p| p.get("name").and_then(Value::as_str).map(str::to_owned))
                .collect();
            let path_parameters: Vec<String> = operation
                .get("parameters")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .chain(
                    ops.get("parameters")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten(),
                )
                .filter(|p| p.get("in").and_then(Value::as_str) == Some("path"))
                .filter_map(|p| p.get("name").and_then(Value::as_str).map(str::to_owned))
                .collect();
            let request_content = operation
                .get("requestBody")
                .and_then(|v| v.get("content"))
                .and_then(Value::as_object);
            let supported_media = [
                "application/json",
                "application/x-www-form-urlencoded",
                "multipart/form-data",
                "text/plain",
                "application/xml",
                "text/xml",
            ]
            .into_iter()
            .find(|media| request_content.is_some_and(|content| content.contains_key(*media)));
            if request_content.is_some_and(|content| !content.is_empty())
                && supported_media.is_none()
            {
                skipped_request_media_operations += 1;
                continue;
            }
            let body_schema = supported_media
                .and_then(|media| request_content.and_then(|content| content.get(media)))
                .and_then(|v| v.get("schema"))
                .cloned()
                .unwrap_or(Value::Null);
            let mut query_schema = json!({"type":"object","properties":{}});
            let mut path_schema = json!({"type":"object","properties":{}});
            if let Some(props) = query_schema
                .get_mut("properties")
                .and_then(Value::as_object_mut)
            {
                for param in operation
                    .get("parameters")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .chain(
                        ops.get("parameters")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten(),
                    )
                {
                    if param.get("in").and_then(Value::as_str) != Some("query") {
                        continue;
                    }
                    if let (Some(name), Some(spec)) = (
                        param.get("name").and_then(Value::as_str),
                        param.get("schema"),
                    ) {
                        props.insert(name.to_owned(), spec.clone());
                    }
                }
            }
            if let Some(props) = path_schema
                .get_mut("properties")
                .and_then(Value::as_object_mut)
            {
                for param in operation
                    .get("parameters")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .chain(
                        ops.get("parameters")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten(),
                    )
                {
                    if param.get("in").and_then(Value::as_str) != Some("path") {
                        continue;
                    }
                    if let (Some(name), Some(spec)) = (
                        param.get("name").and_then(Value::as_str),
                        param.get("schema"),
                    ) {
                        props.insert(name.to_owned(), spec.clone());
                    }
                }
            }
            let mut schema =
                json!({"type":"object","properties":{"query":query_schema,"path":path_schema}});
            if !body_schema.is_null() {
                schema["properties"]["body"] = body_schema;
            }
            let summary = operation
                .get("summary")
                .and_then(Value::as_str)
                .or_else(|| operation.get("description").and_then(Value::as_str))
                .unwrap_or(&op_id);
            let description = operation
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or(summary);
            let tags_category = operation
                .get("tags")
                .and_then(Value::as_array)
                .and_then(|v| v.first())
                .and_then(Value::as_str)
                .unwrap_or(&input.category);
            let url = format!("{}{}", base.trim_end_matches('/'), path);
            tools.push(HttpTool {
                id,
                tenant_id: input.tenant_id.clone(),
                provider: input.provider.clone(),
                name: summary.to_owned(),
                description: description.to_owned(),
                category: tags_category.to_owned(),
                method: method.to_uppercase(),
                url,
                query_parameters,
                path_parameters,
                input_schema: schema,
                request_content_type: supported_media.map(str::to_owned),
                price_micros: operation
                    .get("x-price-micros")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                credential: input.credential.clone(),
                additional_credentials: input.additional_credentials.clone(),
                capability: operation
                    .get("x-capability")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                // Fail closed: an imported tool is not cleared to send PII to
                // its provider unless the spec says so via `x-pii-egress`.
                pii_egress: match operation.get("x-pii-egress").and_then(Value::as_str) {
                    Some("redact") => PiiEgress::Redact,
                    _ => PiiEgress::Deny,
                },
            });
        }
    }
    if tools.is_empty() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "no supported GET/POST/PUT/PATCH/DELETE operations found",
        ));
    }
    if state.master_key.is_none() && tools.iter().any(has_oauth) {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "OAuth credentials require CONDUIT_MASTER_KEY_HEX",
        ));
    }
    if tools.len() > 5000 {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "OpenAPI import limited to 5000 operations",
        ));
    }
    let mut validation = ToolRegistry::new();
    for tool in &tools {
        validation.register(tool.clone()).map_err(registry_status)?;
    }
    let count = tools.len();
    let mut registry = state.registry.write().await;
    for tool in tools {
        registry.register(tool).map_err(registry_status)?;
    }
    persist_tools(&registry, &state.catalog_path)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(
        json!({"ok":true,"imported":count,"skipped_path_parameter_operations":skipped_path_parameters,"skipped_request_media_operations":skipped_request_media_operations}),
    ))
}

async fn membership_set(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let policy: MemberPolicy = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if policy.tenant_id.trim().is_empty()
        || policy.member_id.trim().is_empty()
        || !matches!(
            policy.role.as_str(),
            "owner" | "admin" | "member" | "viewer"
        )
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "tenant_id, member_id and role owner/admin/member/viewer are required",
        ));
    }
    let key = membership_key(&policy.tenant_id, &policy.member_id);
    let mut members = state.memberships.write().await;
    members.insert(key, policy);
    persist_json(&state.memberships_path, &*members)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok":true})))
}

async fn membership_remove(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let tenant = http::param(&req, "tenant")?;
    let member = http::param(&req, "member")?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let mut members = state.memberships.write().await;
    if members.remove(&membership_key(&tenant, &member)).is_none() {
        return Err(error(StatusCode::NOT_FOUND, "membership not found"));
    }
    persist_json(&state.memberships_path, &*members)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok":true})))
}

async fn cli_register(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let tool: CliTool = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if tool.id.trim().is_empty()
        || tool.name.trim().is_empty()
        || !state.cli_allowlist.contains_key(&tool.binary_id)
        || !(1..=300).contains(&tool.timeout_secs)
        || tool.allowed_arg_prefixes.is_empty()
        || tool.allowed_arg_prefixes.iter().any(Vec::is_empty)
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "id/name, an allowlisted binary_id, nonempty allowed_arg_prefixes, and timeout_secs 1..300 are required",
        ));
    }
    for binding in &tool.credential_env {
        let env = binding.env_var.as_bytes();
        if env.is_empty()
            || env.len() > 128
            || !env
                .iter()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || *b == b'_')
            || matches!(
                binding.env_var.as_str(),
                "PATH" | "HOME" | "LD_PRELOAD" | "LD_LIBRARY_PATH" | "RUST_LOG"
            )
        {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "credential env names must be uppercase identifiers and cannot override protected runtime variables",
            ));
        }
    }
    let mut tools = state.cli_tools.write().await;
    tools.insert(tool.id.clone(), tool);
    persist_json(&state.cli_path, &*tools)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok":true})))
}

async fn cli_remove(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let id = http::param(&req, "id")?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let mut tools = state.cli_tools.write().await;
    if tools.remove(&id).is_none() {
        return Err(error(StatusCode::NOT_FOUND, "CLI tool not found"));
    }
    persist_json(&state.cli_path, &*tools)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok":true})))
}

async fn cli_list(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let policy = member_policy(&headers, &state, false, None).await?;
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let tools = state.cli_tools.read().await;
    let visible: Vec<_> = tools.values().filter(|tool| tool.tenant_id.as_deref().is_none_or(|owner| Some(owner) == tenant))
        .filter(|tool| policy.as_ref().is_none_or(|p| matches!(p.role.as_str(), "owner" | "admin") || p.tool_ids.as_ref().is_none_or(|ids| ids.contains(&tool.id))))
        .map(|tool| json!({"id":tool.id,"tenant_id":tool.tenant_id,"provider":tool.provider,"name":tool.name,"description":tool.description,"binary_id":tool.binary_id,"prefix_args":tool.prefix_args,"allowed_arg_prefixes":tool.allowed_arg_prefixes,"timeout_secs":tool.timeout_secs})).collect();
    Ok(Json(json!({"tools":visible})))
}

async fn read_bounded<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    limit: usize,
) -> (Vec<u8>, bool) {
    use tokio::io::AsyncReadExt;
    let mut kept = Vec::new();
    let mut buf = [0u8; 8192];
    let mut truncated = false;
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let remaining = limit.saturating_sub(kept.len());
                let take = remaining.min(n);
                kept.extend_from_slice(&buf[..take]);
                truncated |= take < n;
            }
        }
    }
    (kept, truncated)
}

async fn cli_run(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let id = http::param(&req, "id")?;
    let input: CliRunInput = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    member_policy(&headers, &state, true, Some(&id)).await?;
    if input.args.len() > 128
        || input
            .args
            .iter()
            .any(|arg| arg.len() > 4096 || arg.contains('\0'))
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "CLI run accepts at most 128 arguments of at most 4096 bytes each",
        ));
    }
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let member = headers
        .get("x-ptyktos-member")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let tool = state
        .cli_tools
        .read()
        .await
        .get(&id)
        .cloned()
        .filter(|tool| {
            tool.tenant_id
                .as_deref()
                .is_none_or(|owner| Some(owner) == tenant.as_deref())
        })
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "CLI tool not found"))?;
    let binary = state.cli_allowlist.get(&tool.binary_id).ok_or_else(|| {
        error(
            StatusCode::FAILED_DEPENDENCY,
            "CLI binary is not allowlisted",
        )
    })?;
    let full_args: Vec<String> = tool
        .prefix_args
        .iter()
        .cloned()
        .chain(input.args.iter().cloned())
        .collect();
    if !tool
        .allowed_arg_prefixes
        .iter()
        .any(|prefix| full_args.starts_with(prefix))
    {
        return Err(error(
            StatusCode::FORBIDDEN,
            "CLI subcommand is not allowed",
        ));
    }
    let entries = state.registry.read().await.credential_entries();
    let mut command = tokio::process::Command::new(binary);
    command
        .args(&full_args)
        .current_dir(std::env::temp_dir())
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", std::env::temp_dir())
        .env("LANG", "C.UTF-8")
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    for binding in &tool.credential_env {
        let value = tenant
            .as_deref()
            .and_then(|t| entries.get(&format!("tenant:{t}:{}", binding.credential_name)))
            .or_else(|| entries.get(&binding.credential_name))
            .ok_or_else(|| {
                error(
                    StatusCode::FAILED_DEPENDENCY,
                    format!("missing credential {}", binding.credential_name),
                )
            })?;
        command.env(&binding.env_var, value);
    }
    let started_at = chrono::Utc::now().to_rfc3339();
    let timer = Instant::now();
    let mut child = command.spawn().map_err(|e| {
        error(
            StatusCode::FAILED_DEPENDENCY,
            format!("could not start allowlisted CLI: {e}"),
        )
    })?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| error(StatusCode::INTERNAL_SERVER_ERROR, "stdout unavailable"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| error(StatusCode::INTERNAL_SERVER_ERROR, "stderr unavailable"))?;
    let out_task = tokio::spawn(read_bounded(stdout, 1_048_576));
    let err_task = tokio::spawn(read_bounded(stderr, 1_048_576));
    let (status, timed_out) = match tokio::time::timeout(
        std::time::Duration::from_secs(tool.timeout_secs),
        child.wait(),
    )
    .await
    {
        Ok(Ok(status)) => (Some(status), false),
        Ok(Err(e)) => {
            let _ = child.kill().await;
            return Err(error(
                StatusCode::BAD_GATEWAY,
                format!("CLI wait failed: {e}"),
            ));
        }
        Err(_) => {
            let _ = child.kill().await;
            (child.wait().await.ok(), true)
        }
    };
    let (stdout, out_cut) = out_task.await.unwrap_or_default();
    let (stderr, err_cut) = err_task.await.unwrap_or_default();
    let receipt = RunReceipt {
        run_id: format!(
            "{}-{}",
            chrono::Utc::now().timestamp_millis(),
            hex(&{
                let mut b = [0u8; 8];
                let _ = SystemRandom::new().fill(&mut b);
                b
            })
        ),
        tool_id: id,
        tenant_id: tenant,
        member_id: member,
        started_at,
        duration_ms: timer.elapsed().as_millis() as u64,
        exit_code: status.and_then(|s| s.code()),
        timed_out,
        stdout: String::from_utf8_lossy(&stdout).into_owned(),
        stderr: String::from_utf8_lossy(&stderr).into_owned(),
        truncated: out_cut || err_cut,
    };
    let mut receipts = state.run_receipts.write().await;
    let mut audit = receipt.clone();
    audit.stdout.clear();
    audit.stderr.clear();
    receipts.push(audit);
    if receipts.len() > 10_000 {
        let excess = receipts.len() - 10_000;
        receipts.drain(0..excess);
    }
    persist_json(&state.runs_path, &*receipts)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    state.calls.fetch_add(1, Ordering::Relaxed);
    if receipt.exit_code != Some(0) || timed_out {
        state.failures.fetch_add(1, Ordering::Relaxed);
    }
    Ok(Json(json!({"run":receipt})))
}

async fn cli_runs(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let runs = state.run_receipts.read().await;
    Ok(Json(json!({"runs":*runs})))
}

async fn tool_register(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let tool: HttpTool = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if state.master_key.is_none() && has_oauth(&tool) {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "OAuth credentials require CONDUIT_MASTER_KEY_HEX",
        ));
    }
    let mut registry = state.registry.write().await;
    registry.register(tool).map_err(registry_status)?;
    persist_tools(&registry, &state.catalog_path)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok": true})))
}

async fn tool_remove(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let id = http::param(&req, "id")?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let mut registry = state.registry.write().await;
    if !registry.remove(&id) {
        return Err(error(StatusCode::NOT_FOUND, "tool not found"));
    }
    persist_tools(&registry, &state.catalog_path)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok": true})))
}

async fn list_skills(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let q: SearchQuery = http::query(&req)?;
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    member_policy(&headers, &state, false, None).await?;
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let query = q.q.unwrap_or_default().to_lowercase();
    let skills = state.skills.read().await;
    let items: Vec<_> = skills
        .values()
        .filter(|s| {
            s.tenant_id
                .as_deref()
                .is_none_or(|owner| Some(owner) == tenant)
        })
        .filter(|s| {
            query.is_empty()
                || format!("{} {}", s.name, s.description)
                    .to_lowercase()
                    .contains(&query)
        })
        .map(|s| json!({"name": s.name, "description": s.description, "tenant_id": s.tenant_id}))
        .collect();
    Ok(Json(json!({"skills": items})))
}

async fn skill_get(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let name = http::param(&req, "name")?;
    let headers = req.headers;
    if !authorized(&headers, &state.service_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    member_policy(&headers, &state, false, None).await?;
    let tenant = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok());
    let skills = state.skills.read().await;
    match skills.get(&name).filter(|s| {
        s.tenant_id
            .as_deref()
            .is_none_or(|owner| Some(owner) == tenant)
    }) {
        Some(skill) => Ok(Json(json!({"skill": skill}))),
        None => Err(error(StatusCode::NOT_FOUND, "skill not found")),
    }
}

async fn skill_register(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let skill: SkillDocument = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if skill.name.trim().is_empty() || skill.content.is_empty() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "name and content are required",
        ));
    }
    if skill.content.len() > MAX_SKILL_BYTES {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "skill content exceeds 1 MiB",
        ));
    }
    let mut skills = state.skills.write().await;
    skills.insert(skill.name.clone(), skill);
    persist_skills(&skills, &state.skills_path)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok": true})))
}

async fn skill_remove(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let name = http::param(&req, "name")?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let mut skills = state.skills.write().await;
    if skills.remove(&name).is_none() {
        return Err(error(StatusCode::NOT_FOUND, "skill not found"));
    }
    persist_skills(&skills, &state.skills_path)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok": true})))
}

async fn credential_set(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let tenant = http::param(&req, "tenant")?;
    let name = http::param(&req, "name")?;
    let input: CredentialInput = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if input.value.is_empty() || input.value.len() > 16 * 1024 {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "credential must be 1 byte to 16 KiB",
        ));
    }
    let Some(key) = state.master_key.as_ref() else {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "CONDUIT_MASTER_KEY_HEX is required for credential storage",
        ));
    };
    let mut registry = state.registry.write().await;
    if tenant == "_shared" {
        registry.set_credential(&name, input.value);
    } else {
        registry.set_tenant_credential(&tenant, &name, input.value);
    }
    persist_credentials(&registry.credential_entries(), key, &state.credentials_path)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok":true})))
}

async fn oauth_start(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let input: OAuthStartInput = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    if state.master_key.is_none() {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "OAuth requires encrypted credential storage",
        ));
    }
    let tenant_id = headers
        .get("x-ptyktos-tenant")
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            error(
                StatusCode::BAD_REQUEST,
                "verified tenant header is required",
            )
        })?;
    let redirect_uri = std::env::var("CONDUIT_OAUTH_REDIRECT_URI").map_err(|_| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "CONDUIT_OAUTH_REDIRECT_URI is not configured",
        )
    })?;
    let redirect = reqwest::Url::parse(&redirect_uri).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid OAuth redirect URI",
        )
    })?;
    if redirect.scheme() != "https" && redirect.host_str() != Some("localhost") {
        return Err(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "OAuth redirect URI must use HTTPS (localhost is allowed for development)",
        ));
    }

    let registry = state.registry.read().await;
    let tool = registry
        .get_for(&input.tool_id, Some(&tenant_id))
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "tool not found for tenant"))?;
    let binding = tool
        .credential
        .iter()
        .chain(tool.additional_credentials.iter())
        .find(|binding| binding.name == input.credential_name && binding.injector == "oauth")
        .cloned()
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "OAuth credential binding not found"))?;
    let authorization_url = binding.authorization_url.as_deref().ok_or_else(|| {
        error(
            StatusCode::BAD_REQUEST,
            "OAuth authorization_url is not configured",
        )
    })?;
    let mut authorize = reqwest::Url::parse(authorization_url)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid OAuth authorization_url"))?;
    if authorize.scheme() != "https" {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "OAuth authorization_url must use HTTPS",
        ));
    }
    let id_name = binding.client_id_credential.as_deref().ok_or_else(|| {
        error(
            StatusCode::BAD_REQUEST,
            "OAuth client_id_credential is required",
        )
    })?;
    let credentials = registry.credential_entries();
    drop(registry);
    let client_id = tenant_credential(&credentials, &tenant_id, id_name).ok_or_else(|| {
        error(
            StatusCode::FAILED_DEPENDENCY,
            "OAuth client ID is not configured",
        )
    })?;

    let mut state_bytes = [0u8; 32];
    let mut verifier_bytes = [0u8; 32];
    SystemRandom::new().fill(&mut state_bytes).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "OAuth state generation failed",
        )
    })?;
    SystemRandom::new().fill(&mut verifier_bytes).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "OAuth verifier generation failed",
        )
    })?;
    let oauth_state = hex(&state_bytes);
    let code_verifier = hex(&verifier_bytes);
    let challenge = base64url_no_pad(
        ring::digest::digest(&ring::digest::SHA256, code_verifier.as_bytes()).as_ref(),
    );
    {
        let mut pending = state.pending_oauth.lock().await;
        pending.retain(|_, flow| flow.created_unix > chrono::Utc::now().timestamp() - 600);
        if pending.len() >= 10_000 {
            return Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "too many OAuth flows in progress",
            ));
        }
        pending.insert(
            oauth_state.clone(),
            PendingOAuth {
                tool_id: input.tool_id,
                tenant_id: Some(tenant_id),
                credential_name: input.credential_name,
                code_verifier,
                created_unix: chrono::Utc::now().timestamp(),
            },
        );
        let saved = pending
            .iter()
            .map(|(state, flow)| {
                (
                    state.clone(),
                    serde_json::to_string(flow).expect("OAuth state serializes"),
                )
            })
            .collect();
        if let Some(key) = state.master_key.as_ref() {
            persist_credentials(&saved, key, &state.pending_oauth_path).map_err(|e| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("persist OAuth state: {e}"),
                )
            })?;
        }
    }
    {
        let mut query = authorize.query_pairs_mut();
        query.append_pair("response_type", "code");
        query.append_pair("client_id", &client_id);
        query.append_pair("redirect_uri", &redirect_uri);
        if !binding.scopes.is_empty() {
            query.append_pair("scope", &binding.scopes.join(" "));
        }
        query.append_pair("state", &oauth_state);
        query.append_pair("code_challenge", &challenge);
        query.append_pair("code_challenge_method", "S256");
    }
    Ok(Json(
        json!({"authorization_url":authorize.as_str(),"expires_in":600}),
    ))
}

async fn oauth_callback(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let query: OAuthCallbackQuery = http::query(&req)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let flow = {
        let mut pending = state.pending_oauth.lock().await;
        let flow = pending.remove(&query.state);
        if let Some(key) = state.master_key.as_ref() {
            let saved = pending
                .iter()
                .map(|(state, flow)| {
                    (
                        state.clone(),
                        serde_json::to_string(flow).expect("OAuth state serializes"),
                    )
                })
                .collect();
            persist_credentials(&saved, key, &state.pending_oauth_path).map_err(|e| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("persist OAuth state: {e}"),
                )
            })?;
        }
        flow
    }
    .ok_or_else(|| {
        error(
            StatusCode::BAD_REQUEST,
            "OAuth state is unknown, expired, or already used",
        )
    })?;
    if flow.created_unix < chrono::Utc::now().timestamp() - 600 {
        return Err(error(StatusCode::BAD_REQUEST, "OAuth flow expired"));
    }
    if let Some(provider_error) = query.error {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!("OAuth provider declined authorization: {provider_error}"),
        ));
    }
    let code = query
        .code
        .filter(|code| !code.is_empty())
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "OAuth callback omitted code"))?;
    let redirect_uri = std::env::var("CONDUIT_OAUTH_REDIRECT_URI").map_err(|_| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "OAuth callback is not configured",
        )
    })?;
    let registry = state.registry.read().await;
    let tool = registry
        .get_for(&flow.tool_id, flow.tenant_id.as_deref())
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "tool or tenant no longer exists"))?;
    let binding = tool
        .credential
        .iter()
        .chain(tool.additional_credentials.iter())
        .find(|binding| binding.name == flow.credential_name && binding.injector == "oauth")
        .cloned()
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "OAuth binding no longer exists"))?;
    let token_url = binding
        .token_url
        .as_deref()
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "OAuth token_url is not configured"))?;
    let id_name = binding.client_id_credential.as_deref().ok_or_else(|| {
        error(
            StatusCode::BAD_REQUEST,
            "OAuth client_id_credential is required",
        )
    })?;
    let credentials = registry.credential_entries();
    drop(registry);
    let client_id = tenant_credential(&credentials, flow.tenant_id.as_deref().unwrap(), id_name)
        .ok_or_else(|| {
            error(
                StatusCode::FAILED_DEPENDENCY,
                "OAuth client ID is not configured",
            )
        })?;
    let mut form = vec![
        ("grant_type", "authorization_code".to_owned()),
        ("code", code),
        ("redirect_uri", redirect_uri),
        ("code_verifier", flow.code_verifier),
    ];
    let basic = binding.client_auth_method.as_deref() == Some("client_secret_basic");
    if !basic {
        form.push(("client_id", client_id.clone()));
    }
    let client_secret = if let Some(name) = binding.client_secret_credential.as_deref() {
        let secret = tenant_credential(&credentials, flow.tenant_id.as_deref().unwrap(), name)
            .ok_or_else(|| {
                error(
                    StatusCode::FAILED_DEPENDENCY,
                    "OAuth client secret is not configured",
                )
            })?;
        if !basic {
            form.push(("client_secret", secret.clone()));
        }
        Some(secret)
    } else {
        None
    };
    let mut token_request = reqwest::Client::new().post(token_url);
    if basic {
        let secret = client_secret.as_deref().ok_or_else(|| {
            error(
                StatusCode::BAD_REQUEST,
                "client_secret_basic requires a configured client secret",
            )
        })?;
        token_request = token_request.basic_auth(&client_id, Some(secret));
    }
    let response = token_request
        .timeout(std::time::Duration::from_secs(30))
        .form(&form)
        .send()
        .await
        .map_err(|e| {
            error(
                StatusCode::BAD_GATEWAY,
                format!("OAuth token exchange failed: {e}"),
            )
        })?;
    let status = response.status();
    let token: Value = response.json().await.map_err(|e| {
        error(
            StatusCode::BAD_GATEWAY,
            format!("OAuth token response was invalid: {e}"),
        )
    })?;
    if !status.is_success() {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            format!("OAuth token endpoint returned {status}"),
        ));
    }
    if token
        .get("access_token")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "OAuth token response omitted access_token",
        ));
    }
    let now = chrono::Utc::now().timestamp();
    let expires_in = token
        .get("expires_in")
        .and_then(Value::as_i64)
        .unwrap_or(3600)
        .clamp(1, 31_536_000);
    let mut token = token;
    token[&binding.secret_field] = token.get("access_token").cloned().unwrap_or(Value::Null);
    token["expires_at_unix"] = Value::from(now + expires_in);
    let token = serde_json::to_string(&token)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let key = state.master_key.as_ref().ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "encrypted credential storage is not configured",
        )
    })?;
    let mut registry = state.registry.write().await;
    if let Some(tenant) = flow.tenant_id.as_deref() {
        registry.set_tenant_credential(tenant, &flow.credential_name, token);
    } else {
        registry.set_credential(&flow.credential_name, token);
    }
    let entries = registry.credential_entries();
    drop(registry);
    persist_credentials(&entries, key, &state.credentials_path).map_err(|e| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not persist OAuth credentials: {e}"),
        )
    })?;
    Ok(Json(
        json!({"ok":true,"provider":binding.name,"tool_id":flow.tool_id,"connected":true}),
    ))
}

fn tenant_credential(
    entries: &BTreeMap<String, String>,
    tenant: &str,
    name: &str,
) -> Option<String> {
    entries
        .get(&format!("tenant:{tenant}:{name}"))
        .or_else(|| entries.get(name))
        .cloned()
}

fn base64url_no_pad(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((bytes.len() * 4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let n = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        }
    }
    out
}

async fn credential_remove(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let tenant = http::param(&req, "tenant")?;
    let name = http::param(&req, "name")?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let Some(key) = state.master_key.as_ref() else {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "CONDUIT_MASTER_KEY_HEX is required for credential storage",
        ));
    };
    let mut registry = state.registry.write().await;
    let removed = if tenant == "_shared" {
        registry.remove_credential(&name)
    } else {
        registry.remove_tenant_credential(&tenant, &name)
    };
    if !removed {
        return Err(error(StatusCode::NOT_FOUND, "credential not found"));
    }
    persist_credentials(&registry.credential_entries(), key, &state.credentials_path)
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(json!({"ok":true})))
}

async fn health(req: Request) -> Json<Value> {
    let state = http::state(&req);
    let tools = state.registry.read().await.definitions().len();
    let skills = state.skills.read().await.len();
    Json(
        json!({"status":"ok","service":"conduit-catalog","uptime_secs":state.started.elapsed().as_secs(),"tools":tools,"skills":skills,"calls":state.calls.load(Ordering::Relaxed),"failures":state.failures.load(Ordering::Relaxed)}),
    )
}

async fn metrics(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let tools = state.registry.read().await.definitions().len();
    let skills = state.skills.read().await.len();
    let o = state.outbox.snapshot();
    Ok(Json(
        json!({"service":"conduit-catalog","uptime_secs":state.started.elapsed().as_secs(),"calls_total":state.calls.load(Ordering::Relaxed),"failures_total":state.failures.load(Ordering::Relaxed),"tools":tools,"skills":skills,"credential_encryption":state.master_key.is_some(),
            "outbox_driver":{"state":o.state.as_str(),"passes":o.passes,"pass_errors":o.pass_errors,"created":o.created,"create_failed":o.create_failed,"adopted":o.adopted,"orphans_cooled":o.orphans_cooled,"status_set":o.status_set,"status_failed":o.status_failed,"acked":o.acked,"auth_rejected":o.auth_rejected,"consecutive_failures":o.consecutive_failures,"next_wait_ms":o.next_wait_ms}}),
    ))
}

async fn call_history(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let audits = state.call_audits.read().await;
    Ok(Json(json!({"calls":*audits})))
}

async fn credential_health(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let registry = state.registry.read().await;
    let entries = registry.credential_entries();
    let now = chrono::Utc::now().timestamp();
    let mut bindings = Vec::new();
    for tool in registry.definitions() {
        for binding in tool
            .credential
            .iter()
            .chain(tool.additional_credentials.iter())
        {
            let scoped = tool
                .tenant_id
                .as_deref()
                .map(|tenant| format!("tenant:{tenant}:{}", binding.name));
            let value = scoped
                .as_ref()
                .and_then(|key| entries.get(key))
                .or_else(|| entries.get(&binding.name));
            let (status, expires_at_unix) = match value {
                None => ("missing", None),
                Some(secret) if binding.injector == "oauth" => {
                    match serde_json::from_str::<Value>(secret) {
                        Ok(json) => {
                            let expiry = json.get("expires_at_unix").and_then(Value::as_i64);
                            (
                                if json.get("refresh_token").and_then(Value::as_str).is_some() {
                                    "refreshable"
                                } else if expiry.is_some_and(|exp| exp <= now) {
                                    "expired"
                                } else {
                                    "configured"
                                },
                                expiry,
                            )
                        }
                        Err(_) => ("invalid_token_json", None),
                    }
                }
                Some(_) => ("configured", None),
            };
            bindings.push(json!({"tool_id":tool.id,"credential_name":binding.name,"injector":binding.injector,"status":status,"expires_at_unix":expires_at_unix}));
        }
    }
    Ok(Json(
        json!({"bindings":bindings,"encrypted_store_configured":state.master_key.is_some()}),
    ))
}

/// Run an explicit, body-suppressed health check against a read-only GET tool.
/// This can make an upstream request (and may incur provider charges), so it is
/// deliberately admin-only and never probes POST/PUT/PATCH/DELETE operations.
async fn credential_probe(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let state = http::state(&req);
    let input: CredentialProbeInput = http::json(&req, http::DEFAULT_BODY)?;
    let headers = req.headers;
    if !authorized(&headers, &state.admin_token) {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    let registry = state.registry.read().await;
    let tool = registry
        .get_for(&input.tool_id, input.tenant_id.as_deref())
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "tool not found for tenant"))?;
    if tool.method != "GET" {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "credential probes require a read-only GET tool",
        ));
    }
    let generation = registry.credential_generation();
    state.calls.fetch_add(1, Ordering::Relaxed);
    let result = registry
        .call_for(&input.tool_id, json!({}), input.tenant_id.as_deref())
        .await;
    let refreshed = registry.credential_generation() != generation;
    let entries = refreshed.then(|| registry.credential_entries());
    drop(registry);
    if let Some(entries) = entries {
        let key = state.master_key.as_ref().ok_or_else(|| {
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "OAuth token refresh requires encrypted credential storage",
            )
        })?;
        persist_credentials(&entries, key, &state.credentials_path)
            .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    }
    match result {
        Ok((_body, receipt)) => {
            let passed = (200..300).contains(&receipt.status);
            let audit = CallAudit {
                tenant_id: input.tenant_id,
                member_id: None,
                receipt: receipt.clone(),
            };
            let mut audits = state.call_audits.write().await;
            audits.push(audit);
            if audits.len() > 10_000 {
                let excess = audits.len() - 10_000;
                audits.drain(0..excess);
            }
            persist_json(&state.calls_path, &*audits)
                .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
            Ok(Json(
                json!({"ok":passed,"tool_id":receipt.tool_id,"status":receipt.status,"duration_ms":receipt.duration_ms,"checked_at_unix_ms":receipt.started_unix_ms}),
            ))
        }
        Err(err) => {
            state.failures.fetch_add(1, Ordering::Relaxed);
            Err(registry_status(err))
        }
    }
}

async fn publish_dialkey(bind_addr: String, dialkey: String) {
    let Ok(addr) = bind_addr.parse::<std::net::SocketAddr>() else {
        eprintln!("Conduit dialkey skipped: CONDUIT_BIND must be a socket address");
        return;
    };
    let ip = std::env::var("CONDUIT_DIALKEY_IP")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(addr.ip());
    let client = transport::pkarr::RelayClient::new();
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("service".into(), "conduit-catalog".into());
    metadata.insert("path".into(), "/health".into());
    metadata.insert("api".into(), "ptyktos-api".into());
    let service = transport::dialkey::DialkeyServiceInfo {
        service: "_conduit-catalog._tcp".into(),
        port: addr.port(),
        metadata,
    };
    if let Err(e) = transport::dialkey::publish(&client, &dialkey, ip, &[service]).await {
        eprintln!("Conduit dialkey publish failed: {e}");
    }
}

async fn report_heartbeat(api: String, token: String, state: AppState) {
    let client = reqwest::Client::new();
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
    loop {
        interval.tick().await;
        let tools = state.registry.read().await.definitions().len();
        let skills = state.skills.read().await.len();
        let body = json!({"name":"conduit-catalog","version":env!("CARGO_PKG_VERSION"),"status":"healthy","message":"catalog service ready","checked_at":chrono::Utc::now().to_rfc3339(),"details":{"tools":tools.to_string(),"skills":skills.to_string(),"calls":state.calls.load(Ordering::Relaxed).to_string(),"failures":state.failures.load(Ordering::Relaxed).to_string()}});
        let url = format!("{}/v1/ops/gateway/heartbeat", api.trim_end_matches('/'));
        if let Err(e) = client
            .post(url)
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
        {
            eprintln!("Conduit OpsFold heartbeat failed: {e}");
        }
    }
}

fn persist_tools(registry: &ToolRegistry, path: &PathBuf) -> Result<(), String> {
    persist_json(path, &registry.definitions())
}

fn persist_skills(skills: &BTreeMap<String, SkillDocument>, path: &PathBuf) -> Result<(), String> {
    persist_json(path, skills)
}

fn persist_json(path: &PathBuf, value: &impl Serialize) -> Result<(), String> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = path.with_extension("tmp");
    std::fs::write(
        &tmp,
        serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    std::fs::rename(tmp, path).map_err(|e| e.to_string())
}

#[allow(clippy::explicit_counter_loop)]
fn persist_files_atomic(files: Vec<(PathBuf, Vec<u8>)>) -> Result<(), String> {
    let id = NEXT_TXN_ID.fetch_add(1, Ordering::Relaxed);
    let mut staged = Vec::new();
    let mut backups = Vec::new();
    for (path, bytes) in files {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        let temp = path.with_extension(format!("txn-{}-{id}", std::process::id()));
        std::fs::write(&temp, bytes).map_err(|e| e.to_string())?;
        let old = match std::fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.to_string()),
        };
        backups.push((path.clone(), old));
        staged.push((temp, path));
    }
    let mut committed = 0usize;
    for (temp, path) in &staged {
        if let Err(error) = std::fs::rename(temp, path) {
            for (restore_path, old) in backups.iter().take(committed) {
                match old {
                    Some(bytes) => {
                        let restore = restore_path
                            .with_extension(format!("rollback-{}-{id}", std::process::id()));
                        let _ = std::fs::write(&restore, bytes);
                        let _ = std::fs::rename(restore, restore_path);
                    }
                    None => {
                        let _ = std::fs::remove_file(restore_path);
                    }
                }
            }
            for (temp, _) in &staged {
                let _ = std::fs::remove_file(temp);
            }
            return Err(format!("bundle file commit failed: {error}"));
        }
        committed += 1;
    }
    Ok(())
}

fn load_json<T: for<'de> Deserialize<'de> + Default>(path: &PathBuf) -> Result<T, String> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

fn decode_hex_32(value: &str) -> Result<[u8; 32], String> {
    if value.len() != 64 {
        return Err("master key must be 64 hex characters".into());
    }
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[i * 2..i * 2 + 2], 16)
            .map_err(|_| "master key is not hex".to_string())?;
    }
    Ok(out)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn encrypted_credentials(
    entries: &BTreeMap<String, String>,
    key: &[u8; 32],
) -> Result<BTreeMap<String, String>, String> {
    let unbound = aead::UnboundKey::new(&aead::CHACHA20_POLY1305, key)
        .map_err(|_| "invalid master key".to_string())?;
    let key = aead::LessSafeKey::new(unbound);
    let rng = SystemRandom::new();
    entries
        .iter()
        .map(|(name, secret)| {
            let mut nonce_bytes = [0u8; 12];
            rng.fill(&mut nonce_bytes)
                .map_err(|_| "secure nonce generation failed".to_string())?;
            let nonce = aead::Nonce::assume_unique_for_key(nonce_bytes);
            let mut ciphertext = secret.as_bytes().to_vec();
            key.seal_in_place_append_tag(nonce, aead::Aad::from(name.as_bytes()), &mut ciphertext)
                .map_err(|_| "credential encryption failed".to_string())?;
            Ok((
                name.clone(),
                format!("{}:{}", hex(&nonce_bytes), hex(&ciphertext)),
            ))
        })
        .collect()
}

fn persist_credentials(
    entries: &BTreeMap<String, String>,
    key: &[u8; 32],
    path: &PathBuf,
) -> Result<(), String> {
    let encrypted = encrypted_credentials(entries, key)?;
    persist_json(path, &encrypted)
}

fn load_credentials(
    path: &PathBuf,
    master_key: Option<&[u8; 32]>,
) -> Result<BTreeMap<String, String>, String> {
    let encrypted: BTreeMap<String, String> = load_json(path)?;
    if encrypted.is_empty() {
        return Ok(BTreeMap::new());
    }
    let key_bytes = master_key
        .ok_or_else(|| "credential file exists but CONDUIT_MASTER_KEY_HEX is unset".to_string())?;
    let key = aead::LessSafeKey::new(
        aead::UnboundKey::new(&aead::CHACHA20_POLY1305, key_bytes)
            .map_err(|_| "invalid master key".to_string())?,
    );
    encrypted
        .into_iter()
        .map(|(name, value)| {
            let (nonce, ciphertext) = value
                .split_once(':')
                .ok_or_else(|| format!("invalid encrypted credential record {name}"))?;
            let nonce = decode_hex_vec(nonce)?;
            if nonce.len() != 12 {
                return Err(format!("invalid nonce for credential {name}"));
            }
            let mut nonce_bytes = [0u8; 12];
            nonce_bytes.copy_from_slice(&nonce);
            let mut ciphertext = decode_hex_vec(ciphertext)?;
            let plain = key
                .open_in_place(
                    aead::Nonce::assume_unique_for_key(nonce_bytes),
                    aead::Aad::from(name.as_bytes()),
                    &mut ciphertext,
                )
                .map_err(|_| format!("cannot decrypt credential {name}; verify the master key"))?;
            let secret = String::from_utf8(plain.to_vec())
                .map_err(|_| format!("credential {name} is not UTF-8"))?;
            Ok((name, secret))
        })
        .collect()
}

fn decode_hex_vec(value: &str) -> Result<Vec<u8>, String> {
    if !value.len().is_multiple_of(2) {
        return Err("invalid hex data".into());
    }
    (0..value.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&value[i..i + 2], 16).map_err(|_| "invalid hex data".into()))
        .collect()
}

/// Resolves on SIGINT or SIGTERM.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}

/// Start the Operately outbox driver if `CONDUIT_OUTBOX_PROVIDER_URL` is set.
/// A refusal (another driver holds the log's lease), a missing token or a bad
/// config leaves the catalog serving, with one count-free log line and the
/// state in `/metrics`.
fn start_outbox_driver(
    stats: &Arc<conduit::outbox_driver::DriverStats>,
) -> Option<conduit::outbox_driver::DriverHandle> {
    use conduit::outbox_driver::{spawn_operately, stderr_sink, DriverConfig, DriverState};
    let cfg = match DriverConfig::from_env() {
        Ok(Some(cfg)) => cfg,
        Ok(None) => {
            stats.set_state(DriverState::Disabled);
            return None;
        }
        Err(e) => {
            stats.set_state(DriverState::Misconfigured);
            eprintln!("conduit-outbox: driver NOT started: {e}");
            return None;
        }
    };
    let token = match cfg.resolve_token(&|k| std::env::var(k).ok()) {
        Ok(t) => t,
        Err(e) => {
            stats.set_state(DriverState::Misconfigured);
            eprintln!("conduit-outbox: driver NOT started: {e}");
            return None;
        }
    };
    match spawn_operately(&cfg, token, stats.clone(), stderr_sink()) {
        Ok(handle) => Some(handle),
        Err(e) => {
            // `spawn_operately` has already set the state (`refused` for a held
            // lease, `misconfigured` / `log_failed` otherwise).
            eprintln!("conduit-outbox: driver NOT started: {e}");
            None
        }
    }
}

#[tokio::main]
#[allow(clippy::explicit_counter_loop)]
async fn main() {
    let service_token =
        std::env::var("CONDUIT_SERVICE_TOKEN").expect("CONDUIT_SERVICE_TOKEN is required");
    let admin_token =
        std::env::var("CONDUIT_ADMIN_TOKEN").expect("CONDUIT_ADMIN_TOKEN is required");
    assert!(
        !service_token.trim().is_empty(),
        "CONDUIT_SERVICE_TOKEN cannot be empty"
    );
    assert!(
        !admin_token.trim().is_empty(),
        "CONDUIT_ADMIN_TOKEN cannot be empty"
    );
    assert_ne!(
        service_token, admin_token,
        "service/admin tokens must differ"
    );
    // Install caretaker-evidence sink - ED25519-signed audit log of every artifact publish.
    // Default location: $CONDUIT_EVIDENCE_PATH or ./data/evidence.jsonl
    // Key source: $CONDUIT_EVIDENCE_KEY_HEX (64-char hex = ed25519 32-byte seed)
    let evidence_path =
        std::env::var("CONDUIT_EVIDENCE_PATH").unwrap_or_else(|_| "./data/evidence.jsonl".into());
    if let Ok(key_hex) = std::env::var("CONDUIT_EVIDENCE_KEY_HEX") {
        if key_hex.len() == 64 {
            let mut seed = [0u8; 32];
            let mut idx = 0;
            let mut ok = true;
            for c in key_hex.as_bytes().chunks(2) {
                if idx >= 32 || c.len() != 2 {
                    ok = false;
                    break;
                }
                let hi = (c[0] as char).to_digit(16);
                let lo = (c[1] as char).to_digit(16);
                match (hi, lo) {
                    (Some(h), Some(l)) => seed[idx] = (h * 16 + l) as u8,
                    _ => {
                        ok = false;
                        break;
                    }
                }
                idx += 1;
            }
            if ok {
                // Create parent dir if needed (kvlog AOF opens for append)
                if let Some(parent) = std::path::Path::new(&evidence_path).parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                let kp = ed25519_compact::KeyPair::from_seed(ed25519_compact::Seed::from(seed));
                let signer = caretaker_evidence::Signer::from_keypair(kp);
                if let Ok(sink) = caretaker_evidence::JsonlFileSink::open(&evidence_path, signer) {
                    caretaker_evidence::install_sink(std::sync::Arc::new(sink));
                    eprintln!("caretaker-evidence: signing events to {}", evidence_path);
                } else {
                    eprintln!(
                        "caretaker-evidence: failed to open {}, evidence will be dropped",
                        evidence_path
                    );
                }
            }
        }
    }
    let catalog_path = PathBuf::from(
        std::env::var("CONDUIT_CATALOG_PATH").unwrap_or_else(|_| "./data/catalog.json".into()),
    );
    let skills_path = PathBuf::from(
        std::env::var("CONDUIT_SKILLS_PATH").unwrap_or_else(|_| "./data/skills.json".into()),
    );
    let memberships_path = PathBuf::from(
        std::env::var("CONDUIT_MEMBERSHIPS_PATH")
            .unwrap_or_else(|_| "./data/memberships.json".into()),
    );
    let memberships = load_json(&memberships_path).expect("load tenant memberships");
    let cli_path = PathBuf::from(
        std::env::var("CONDUIT_CLI_TOOLS_PATH").unwrap_or_else(|_| "./data/cli-tools.json".into()),
    );
    let runs_path = PathBuf::from(
        std::env::var("CONDUIT_RUNS_PATH").unwrap_or_else(|_| "./data/runs.json".into()),
    );
    let calls_path = PathBuf::from(
        std::env::var("CONDUIT_CALLS_PATH").unwrap_or_else(|_| "./data/calls.json".into()),
    );
    let allowlist_input: BTreeMap<String, String> = std::env::var("CONDUIT_CLI_ALLOWLIST_JSON")
        .ok()
        .map(|s| {
            serde_json::from_str(&s).expect(
                "CONDUIT_CLI_ALLOWLIST_JSON must be an object mapping ids to absolute binary paths",
            )
        })
        .unwrap_or_default();
    let mut cli_allowlist = BTreeMap::new();
    for (id, raw_path) in allowlist_input {
        assert!(!id.trim().is_empty(), "CLI allowlist ids cannot be empty");
        let path = std::fs::canonicalize(&raw_path)
            .unwrap_or_else(|e| panic!("invalid allowlisted CLI {id}: {e}"));
        assert!(
            path.is_absolute() && path.is_file(),
            "allowlisted CLI {id} must resolve to an executable file"
        );
        cli_allowlist.insert(id, path);
    }
    let cli_tools: BTreeMap<String, CliTool> = load_json(&cli_path).expect("load CLI tools");
    for tool in cli_tools.values() {
        assert!(
            cli_allowlist.contains_key(&tool.binary_id),
            "CLI tool {} references non-allowlisted binary {}",
            tool.id,
            tool.binary_id
        );
    }
    let run_receipts = load_json(&runs_path).expect("load CLI run receipts");
    let call_audits = load_json(&calls_path).expect("load HTTP call receipts");
    let credentials_path = PathBuf::from(
        std::env::var("CONDUIT_CREDENTIALS_PATH")
            .unwrap_or_else(|_| "./data/credentials.enc.json".into()),
    );
    let pending_oauth_path = PathBuf::from(
        std::env::var("CONDUIT_OAUTH_STATE_PATH")
            .unwrap_or_else(|_| "./data/oauth-state.enc.json".into()),
    );
    let master_key = std::env::var("CONDUIT_MASTER_KEY_HEX")
        .ok()
        .map(|s| decode_hex_32(&s).expect("CONDUIT_MASTER_KEY_HEX must be 32-byte hex"));
    let pending_oauth = load_credentials(&pending_oauth_path, master_key.as_ref())
        .expect("load encrypted pending OAuth flows")
        .into_iter()
        .filter_map(|(state, json)| {
            serde_json::from_str::<PendingOAuth>(&json)
                .ok()
                .map(|flow| (state, flow))
        })
        .filter(|(_, flow)| flow.created_unix > chrono::Utc::now().timestamp() - 600)
        .collect();
    let definitions: Vec<HttpTool> = load_json(&catalog_path).expect("load catalog definitions");
    let mut registry = ToolRegistry::new();
    for tool in definitions {
        registry
            .register(tool)
            .expect("invalid catalog tool definition");
    }
    assert!(
        master_key.is_some() || !registry.definitions().iter().any(has_oauth),
        "OAuth catalog bindings require CONDUIT_MASTER_KEY_HEX"
    );
    let mut credentials = load_credentials(&credentials_path, master_key.as_ref())
        .expect("load encrypted credentials");
    let env_credentials: BTreeMap<String, String> = std::env::var("CONDUIT_CREDENTIALS_JSON")
        .ok()
        .map(|s| serde_json::from_str(&s).expect("CONDUIT_CREDENTIALS_JSON must be a JSON object"))
        .unwrap_or_default();
    credentials.extend(env_credentials);
    for (name, value) in credentials {
        registry.set_credential(name, value);
    }
    let skills = load_json(&skills_path).expect("load skill catalog");
    let ard = std::env::var("CONDUIT_ARD_ORIGIN").ok().map(|origin| {
        ard::Publisher::parse(&origin)
            .expect("CONDUIT_ARD_ORIGIN must be a public HTTPS origin with a domain name")
    });
    let state = AppState {
        ard,
        ard_sources: Arc::new(
            ard::sources(&std::env::var("CONDUIT_ARD_SOURCES").unwrap_or_else(|_| "[]".into()))
                .expect("invalid CONDUIT_ARD_SOURCES"),
        ),
        registry: Arc::new(RwLock::new(registry)),
        skills: Arc::new(RwLock::new(skills)),
        catalog_path,
        skills_path,
        credentials_path,
        pending_oauth_path,
        memberships_path,
        memberships: Arc::new(RwLock::new(memberships)),
        cli_tools: Arc::new(RwLock::new(cli_tools)),
        cli_path,
        cli_allowlist: Arc::new(cli_allowlist),
        run_receipts: Arc::new(RwLock::new(run_receipts)),
        runs_path,
        call_audits: Arc::new(RwLock::new(call_audits)),
        calls_path,
        master_key,
        service_token: Arc::new(service_token),
        admin_token: Arc::new(admin_token),
        started: Instant::now(),
        calls: Arc::new(AtomicU64::new(0)),
        failures: Arc::new(AtomicU64::new(0)),
        pending_oauth: Arc::new(tokio::sync::Mutex::new(pending_oauth)),
        mcp_sessions: Arc::new(RwLock::new(BTreeMap::new())),
        outbox: Arc::new(conduit::outbox_driver::DriverStats::default()),
    };
    let outbox_driver = start_outbox_driver(&state.outbox);
    if let Ok(dialkey) = std::env::var("CONDUIT_DIALKEY") {
        tokio::spawn(publish_dialkey(
            std::env::var("CONDUIT_BIND").unwrap_or_else(|_| "127.0.0.1:8181".into()),
            dialkey,
        ));
    }
    if let (Ok(api), Ok(token)) = (
        std::env::var("PTYKTOS_API_URL"),
        std::env::var("PTYKTOS_OPS_TOKEN"),
    ) {
        tokio::spawn(report_heartbeat(api, token, state.clone()));
    }
    let app = Routes::new()
        .route(Method::GET, "/health", health)
        .route(Method::GET, "/metrics", metrics)
        .route(Method::GET, "/v1/admin/calls", call_history)
        .route(
            Method::GET,
            "/v1/admin/credentials/health",
            credential_health,
        )
        .route(
            Method::POST,
            "/v1/admin/credentials/probe",
            credential_probe,
        )
        .route(Method::POST, "/v1/admin/oauth/start", oauth_start)
        .route(Method::GET, "/oauth/callback", oauth_callback)
        .route(Method::GET, "/.well-known/ard.json", ard::manifest)
        .route(Method::GET, "/v1/ard/sources/:domain", ard::resolve)
        .route(Method::POST, "/v1/ard/search", ard::search)
        .route(Method::GET, "/v1/catalog", catalog)
        .route(Method::GET, "/v1/providers", providers)
        .route(Method::GET, "/mcp", mcp_stream)
        .route(Method::POST, "/mcp", mcp)
        .route(Method::DELETE, "/mcp", mcp_close)
        .route(Method::GET, "/v1/catalog/:id", tool_get)
        .route(Method::POST, "/v1/catalog/:id/call", tool_call)
        .route(Method::POST, "/v1/admin/catalog", tool_register)
        .route(Method::POST, "/v1/admin/catalog/import", catalog_import)
        .route(
            Method::GET,
            "/v1/admin/catalog/sources/apis-guru",
            api_guru_search,
        )
        .route(
            Method::POST,
            "/v1/admin/catalog/sources/apis-guru/import",
            api_guru_import,
        )
        .route(Method::POST, "/v1/admin/catalog/openapi", openapi_import)
        .route(Method::POST, "/v1/admin/bundles", bundle_register)
        .route(Method::DELETE, "/v1/admin/catalog/:id", tool_remove)
        .route(Method::POST, "/v1/admin/memberships", membership_set)
        .route(
            Method::DELETE,
            "/v1/admin/memberships/:tenant/:member",
            membership_remove,
        )
        .route(Method::GET, "/v1/cli", cli_list)
        .route(Method::POST, "/v1/cli/:id/run", cli_run)
        .route(Method::POST, "/v1/admin/cli", cli_register)
        .route(Method::DELETE, "/v1/admin/cli/:id", cli_remove)
        .route(Method::GET, "/v1/admin/runs", cli_runs)
        .route(
            Method::POST,
            "/v1/admin/credentials/:tenant/:name",
            credential_set,
        )
        .route(
            Method::DELETE,
            "/v1/admin/credentials/:tenant/:name",
            credential_remove,
        )
        .route(Method::GET, "/v1/skills", list_skills)
        .route(Method::POST, "/v1/skills", skill_register)
        .route(Method::GET, "/v1/skills/:name", skill_get)
        .route(Method::DELETE, "/v1/skills/:name", skill_remove)
        .route(Method::POST, "/v1/hcom/events", hcom_append)
        .route(Method::GET, "/v1/hcom/events", hcom_read)
        .route(
            Method::GET,
            "/v1/artifacts/capabilities",
            artifact_capabilities,
        )
        .route(
            Method::GET,
            "/v1/artifacts/projects",
            artifact_list_projects,
        )
        .route(
            Method::POST,
            "/v1/artifacts/projects",
            artifact_create_project,
        )
        .route(
            Method::GET,
            "/v1/artifacts/projects/:id",
            artifact_get_project,
        )
        .route(
            Method::DELETE,
            "/v1/artifacts/projects/:id",
            artifact_archive_project,
        )
        .route(
            Method::GET,
            "/v1/artifacts/projects/:id/artifacts",
            artifact_list,
        )
        .route(Method::GET, "/v1/artifacts/:id", artifact_get)
        .route(Method::GET, "/v1/artifacts/:id/raw", artifact_raw)
        .route(Method::GET, "/v1/artifacts/:id/versions", artifact_versions)
        .route(
            Method::GET,
            "/v1/artifacts/:id/versions/:v/raw",
            artifact_version_raw,
        )
        .route(
            Method::POST,
            "/v1/artifacts/uploads",
            artifact_create_upload,
        )
        .route(
            Method::POST,
            "/v1/artifacts/uploads/:id/bytes/:index",
            artifact_upload_bytes,
        )
        .route(
            Method::POST,
            "/v1/artifacts/uploads/:id/commit",
            artifact_commit_upload,
        )
        .with_state(state);
    let addr = std::env::var("CONDUIT_BIND").unwrap_or_else(|_| "127.0.0.1:8181".into());
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("bind Conduit catalog");
    eprintln!("Conduit catalog listening on {addr}");
    // Same HTTP semantics as before (no connection drain: /mcp SSE streams are
    // long-lived): on SIGINT/SIGTERM the server is dropped. The driver is then
    // stopped between passes, so an in-flight outbox pass is not cut short.
    tokio::select! {
        r = http::serve(listener, app) => r.expect("Conduit catalog server failed"),
        () = shutdown_signal() => eprintln!("Conduit catalog shutting down"),
    }
    // Wait for an in-flight outbox pass (bounded by the shutdown grace) before
    // the runtime tears down.
    if let Some(driver) = outbox_driver {
        let exit = driver.shutdown().await;
        eprintln!("conduit-outbox: driver exit={exit:?}");
    }

    // ============================================================================
    // Artifact server handlers (Plannotator-compatible, backed by kleis::kvlog)
    // ============================================================================

    // ============================================================================
    // hcom bus over HTTP: append an event, read the bus. Service-token auth, like the artifact routes.
    // ============================================================================

    /// The most one event body may carry. A bigger body is a 413, not a truncated event.
    const HCOM_MAX_BODY_BYTES: usize = 64 * 1024;
    const HCOM_MAX_LIMIT: usize = 1000;

    #[derive(Deserialize)]
    struct HcomAppend {
        session_id: String,
        agent_id: String,
        kind: String,
        body: String,
    }

    async fn hcom_append(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let ev: HcomAppend = http::json(&req, http::DEFAULT_BODY)?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        for (name, v) in [
            ("session_id", &ev.session_id),
            ("agent_id", &ev.agent_id),
            ("kind", &ev.kind),
        ] {
            if v.trim().is_empty() {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    format!("`{name}` cannot be empty"),
                ));
            }
        }
        if ev.body.len() > HCOM_MAX_BODY_BYTES {
            return Err(error(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!(
                    "`body` is {} bytes; the limit is {HCOM_MAX_BODY_BYTES}",
                    ev.body.len()
                ),
            ));
        }
        // The lake takes a lock and writes a file: keep it off the async workers.
        let next = tokio::task::spawn_blocking(move || {
            conduit::hcom::try_append_hcom_event(&ev.session_id, &ev.agent_id, &ev.kind, &ev.body)?;
            conduit::hcom::hcom_events_since(usize::MAX).map(|(_, next)| next)
        })
        .await
        .map_err(|e| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("hcom append task failed: {e}"),
            )
        })?
        .map_err(|e| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("hcom append failed: {e}"),
            )
        })?;
        Ok(Json(json!({"appended": true, "next": next})))
    }

    #[derive(Deserialize)]
    struct HcomRead {
        /// Events from this bus position on (the `next` of an earlier read). Absent: the last `limit` events.
        after: Option<usize>,
        /// Exact kind, or a prefix when it ends in `*` (`session.*`).
        kind: Option<String>,
        session_id: Option<String>,
        limit: Option<usize>,
    }

    async fn hcom_read(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let q: HcomRead = http::query(&req)?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        let limit = q.limit.unwrap_or(100).clamp(1, HCOM_MAX_LIMIT);
        let from = q.after.unwrap_or(0);
        let tail = q.after.is_none();
        let (events, next) =
            tokio::task::spawn_blocking(move || conduit::hcom::hcom_events_since(from))
                .await
                .map_err(|e| {
                    error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("hcom read task failed: {e}"),
                    )
                })?
                .map_err(|e| {
                    error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("hcom read failed: {e}"),
                    )
                })?;
        let mut rows: Vec<Value> = events
            .into_iter()
            .enumerate()
            .filter(|(_, e)| q.kind.as_deref().is_none_or(|k| k.strip_suffix('*').map_or(e.kind == k, |p| e.kind.starts_with(p))))
            .filter(|(_, e)| q.session_id.as_deref().is_none_or(|s| e.session_id == s))
            .map(|(i, e)| {
                json!({"position": from + i, "session_id": e.session_id, "agent_id": e.agent_id, "kind": e.kind, "body": e.body})
            })
            .collect();
        if tail {
            let skip = rows.len().saturating_sub(limit);
            rows.drain(..skip);
        } else {
            rows.truncate(limit);
        }
        // An incremental read that stopped at the limit resumes after its last row, not at the end of the bus.
        let resume = if tail || rows.len() < limit {
            next
        } else {
            rows.last()
                .and_then(|r| r["position"].as_u64())
                .map_or(next, |p| p as usize + 1)
        };
        Ok(Json(json!({"events": rows, "next": resume})))
    }

    async fn artifact_capabilities(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let headers = req.headers;
        let _ = headers;
        Ok(Json(json!({
            "capabilities": ["projects", "staged_uploads", "immutable_versions", "comments", "review_html", "raw_download"],
            "max_file_bytes": 64 * 1024 * 1024,
            "max_files_per_artifact": 256,
            "upload_ttl_seconds": 15 * 60,
            "storage": "kleis_kvlog",
            "versioning": "content_addressed_sha256"
        })))
    }

    async fn artifact_list_projects(_req: Request) -> Json<Value> {
        let s = conduit::artifact::project_list_json();
        Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))
    }

    async fn artifact_create_project(
        req: Request,
    ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let body: Value = http::json(&req, http::DEFAULT_BODY)?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        match conduit::artifact::project_create_json(&body.to_string()) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::BAD_REQUEST, e)),
        }
    }

    async fn artifact_get_project(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let id = http::param(&req, "id")?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        let body = json!({"id": id});
        match conduit::artifact::artifact_management_json("project_get", &body.to_string()) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::NOT_FOUND, e)),
        }
    }

    async fn artifact_archive_project(
        req: Request,
    ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let id = http::param(&req, "id")?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        let body = json!({"id": id});
        match conduit::artifact::artifact_management_json("project_archive", &body.to_string()) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::BAD_REQUEST, e)),
        }
    }

    async fn artifact_list(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let id = http::param(&req, "id")?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        let body = json!({"projectId": id});
        match conduit::artifact::artifact_list_json(&body.to_string()) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::INTERNAL_SERVER_ERROR, e)),
        }
    }

    async fn artifact_get(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let id = http::param(&req, "id")?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        let body = json!({"artifactId": id});
        match conduit::artifact::artifact_get_json(&body.to_string()) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::NOT_FOUND, e)),
        }
    }

    async fn artifact_raw(req: Request) -> Result<Response, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let id = http::param(&req, "id")?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        let body = json!({"artifactId": id});
        match conduit::artifact::artifact_open_json(&body.to_string()) {
            Ok(s) => {
                let v: Value = serde_json::from_str(&s).unwrap_or_default();
                let content = v.get("content").and_then(Value::as_str).unwrap_or("");
                Ok(Response::ok(content.as_bytes().to_vec())
                    .with_header("content-type", "application/octet-stream"))
            }
            Err(e) => Err(error(StatusCode::NOT_FOUND, e)),
        }
    }

    async fn artifact_versions(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let id = http::param(&req, "id")?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        let body = json!({"artifactId": id});
        match conduit::artifact::artifact_version_list_json(&body.to_string()) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::NOT_FOUND, e)),
        }
    }

    async fn artifact_version_raw(req: Request) -> Result<Response, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let id = http::param(&req, "id")?;
        let v = http::param(&req, "v")?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        let body = json!({"artifactId": id, "versionId": v});
        match conduit::artifact::artifact_open_json(&body.to_string()) {
            Ok(s) => {
                let v: Value = serde_json::from_str(&s).unwrap_or_default();
                let content = v.get("content").and_then(Value::as_str).unwrap_or("");
                Ok(Response::ok(content.as_bytes().to_vec())
                    .with_header("content-type", "application/octet-stream"))
            }
            Err(e) => Err(error(StatusCode::NOT_FOUND, e)),
        }
    }

    async fn artifact_create_upload(
        req: Request,
    ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let body: Value = http::json(&req, http::DEFAULT_BODY)?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        match conduit::artifact::create_upload_json(&body.to_string()) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::BAD_REQUEST, e)),
        }
    }

    async fn artifact_upload_bytes(req: Request) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let id = http::param(&req, "id")?;
        let index = http::param(&req, "index")?;
        let index: usize = index
            .parse()
            .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid index"))?;
        let body: Value = http::json(&req, http::DEFAULT_BODY)?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        // Body should be {"data": "<base64>"} or {"content": "<base64>"}
        let b64 = body
            .get("data")
            .or_else(|| body.get("content"))
            .and_then(Value::as_str)
            .unwrap_or("");
        use base64::Engine;
        let bytes = match base64::engine::general_purpose::STANDARD.decode(b64) {
            Ok(b) => b,
            Err(e) => {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    format!("base64 decode: {e}"),
                ))
            }
        };
        match conduit::artifact::upload_bytes(&id, index, &bytes) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::BAD_REQUEST, e)),
        }
    }

    async fn artifact_commit_upload(
        req: Request,
    ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
        let state = http::state(&req);
        let body: Value = http::json(&req, http::DEFAULT_BODY)?;
        let headers = req.headers;
        if !authorized(&headers, &state.service_token) {
            return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        match conduit::artifact::commit_upload_json(&body.to_string()) {
            Ok(s) => Ok(Json(serde_json::from_str(&s).unwrap_or(json!({"raw": s})))),
            Err(e) => Err(error(StatusCode::BAD_REQUEST, e)),
        }
    }
}
