//! Searchable HTTP tool catalog with server-side credential injection.
//!
//! This is the reusable registry/proxy core. The hosted server supplies
//! encrypted credential storage; callers own tenant identity, payment, and
//! outbound-network policy.

use reqwest::{Client, Method};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use std::time::Instant;

use crate::privacy;

/// How a tool handles detected PII in caller-supplied arguments.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PiiEgress {
    /// Refuse the call before URL construction or credential injection.
    #[default]
    Deny,
    /// Replace detected scalar spans before building the provider request.
    Redact,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HttpTool {
    pub id: String,
    /// `None` publishes a shared catalog entry; otherwise visible only to that tenant.
    #[serde(default)]
    pub tenant_id: Option<String>,
    pub provider: String,
    pub name: String,
    pub description: String,
    pub category: String,
    pub method: String,
    pub url: String,
    /// Names accepted in `arguments.query`; when present, undeclared names fail.
    #[serde(default)]
    pub query_parameters: Vec<String>,
    #[serde(default)]
    pub path_parameters: Vec<String>,
    /// Optional JSON body schema, exposed to catalog consumers.
    #[serde(default)]
    pub input_schema: Value,
    /// OpenAPI request media type. JSON is the default for existing manifests.
    #[serde(default)]
    pub request_content_type: Option<String>,
    /// Estimated price in millionths of the configured currency. Metadata only;
    /// callers decide whether and how to charge.
    #[serde(default)]
    pub price_micros: u64,
    /// Credential name looked up at call time. Secret values are never returned
    /// by catalog/search methods.
    #[serde(default)]
    pub credential: Option<CredentialBinding>,
    /// Extra bindings support APIs that require, for example, both an OAuth
    /// bearer token and a developer-token header.
    #[serde(default)]
    pub additional_credentials: Vec<CredentialBinding>,
    /// Normalized job/capability tag (e.g. `keyword_volume`), distinct from
    /// the free-text `category`. `None` opts a tool out of capability
    /// comparison entirely rather than grouping it under a guessed label.
    #[serde(default)]
    pub capability: Option<String>,
    #[serde(default)]
    pub pii_egress: PiiEgress,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CredentialBinding {
    pub name: String,
    /// env, cli_auth, secret_file, or oauth.
    #[serde(default = "default_injector")]
    pub injector: String,
    #[serde(default = "default_secret_field")]
    pub secret_field: String,
    #[serde(default)]
    pub token_url: Option<String>,
    #[serde(default)]
    pub authorization_url: Option<String>,
    #[serde(default)]
    pub scopes: Vec<String>,
    #[serde(default)]
    pub client_id_credential: Option<String>,
    #[serde(default)]
    pub client_secret_credential: Option<String>,
    #[serde(default)]
    pub client_auth_method: Option<String>,
    #[serde(default = "default_auth_header")]
    pub header: String,
    #[serde(default)]
    pub prefix: String,
    /// When set, inject into this query parameter instead of a header.
    #[serde(default)]
    pub query_parameter: Option<String>,
}

fn default_auth_header() -> String {
    "authorization".into()
}

fn default_injector() -> String {
    "env".into()
}
fn default_secret_field() -> String {
    "access_token".into()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolCallReceipt {
    pub tool_id: String,
    pub started_unix_ms: i64,
    pub duration_ms: u64,
    pub status: u16,
    pub estimated_price_micros: u64,
    /// Provider actually called, recorded independently of `tool_id` so a
    /// receipt is self-contained without a registry lookup.
    #[serde(default)]
    pub provider: Option<String>,
    /// Set only when the call was dispatched through an explicit
    /// `capability::NamedRoute`, never inferred for a direct tool-id call.
    #[serde(default)]
    pub via_named_route: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("invalid tool: {0}")]
    Invalid(String),
    #[error("unknown tool: {0}")]
    UnknownTool(String),
    #[error("missing credential: {0}")]
    MissingCredential(String),
    #[error("invalid arguments: {0}")]
    InvalidArguments(String),
    #[error("provider call refused: sensitive input detected")]
    SensitiveInput,
    #[error("provider call refused: multipart file bytes have not been screened")]
    UnscreenedMedia,
    #[error("request failed: {0}")]
    Request(String),
    #[error("OAuth refresh failed: {0}")]
    OAuth(String),
    #[error("response exceeded the {0} byte limit")]
    ResponseTooLarge(usize),
}

/// In-memory registry. Persist definitions, protect credentials, enforce tenant
/// access, and apply egress allowlists in the owning service.
pub struct ToolRegistry {
    client: Client,
    tools: BTreeMap<String, HttpTool>,
    credentials: std::sync::RwLock<BTreeMap<String, String>>,
    oauth_refresh: Arc<tokio::sync::Mutex<()>>,
    credential_generation: AtomicU64,
    receipts: Arc<Mutex<Vec<ToolCallReceipt>>>,
    max_response_bytes: usize,
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self {
            client: Client::new(),
            tools: BTreeMap::new(),
            credentials: std::sync::RwLock::new(BTreeMap::new()),
            oauth_refresh: Arc::new(tokio::sync::Mutex::new(())),
            credential_generation: AtomicU64::new(0),
            receipts: Arc::new(Mutex::new(Vec::new())),
            max_response_bytes: 8 * 1024 * 1024,
        }
    }

    pub fn with_max_response_bytes(mut self, limit: usize) -> Self {
        self.max_response_bytes = limit;
        self
    }

    pub fn register(&mut self, tool: HttpTool) -> Result<(), RegistryError> {
        if tool.id.trim().is_empty() || tool.name.trim().is_empty() {
            return Err(RegistryError::Invalid("id and name are required".into()));
        }
        let method = Method::from_bytes(tool.method.as_bytes())
            .map_err(|e| RegistryError::Invalid(format!("method: {e}")))?;
        if !matches!(
            method,
            Method::GET | Method::POST | Method::PUT | Method::PATCH | Method::DELETE
        ) {
            return Err(RegistryError::Invalid(
                "method must be GET, POST, PUT, PATCH, or DELETE".into(),
            ));
        }
        let probe = tool
            .path_parameters
            .iter()
            .fold(tool.url.clone(), |url, name| {
                url.replace(&format!("{{{name}}}"), "path-param")
            });
        if probe.contains('{') || probe.contains('}') {
            return Err(RegistryError::Invalid(
                "URL contains an undeclared path template parameter".into(),
            ));
        }
        if tool
            .path_parameters
            .iter()
            .any(|name| !tool.url.contains(&format!("{{{name}}}")))
        {
            return Err(RegistryError::Invalid(
                "declared path parameter does not appear in URL".into(),
            ));
        }
        let url =
            reqwest::Url::parse(&probe).map_err(|e| RegistryError::Invalid(format!("url: {e}")))?;
        if !matches!(url.scheme(), "https" | "http") || url.host_str().is_none() {
            return Err(RegistryError::Invalid(
                "url must be an absolute HTTP(S) URL".into(),
            ));
        }
        for binding in tool
            .credential
            .iter()
            .chain(tool.additional_credentials.iter())
        {
            if !matches!(
                binding.injector.as_str(),
                "env" | "cli_auth" | "secret_file" | "oauth"
            ) {
                return Err(RegistryError::Invalid(format!(
                    "unsupported credential injector: {}",
                    binding.injector
                )));
            }
            if binding.injector == "oauth" {
                let token_url = binding.token_url.as_deref().ok_or_else(|| {
                    RegistryError::Invalid("OAuth credential requires token_url".into())
                })?;
                let parsed = reqwest::Url::parse(token_url)
                    .map_err(|e| RegistryError::Invalid(format!("OAuth token_url: {e}")))?;
                let local_http = parsed
                    .host_str()
                    .is_some_and(|h| h == "localhost" || h == "127.0.0.1" || h == "::1");
                if parsed.scheme() != "https" && !(parsed.scheme() == "http" && local_http) {
                    return Err(RegistryError::Invalid(
                        "OAuth token_url must use HTTPS".into(),
                    ));
                }
                if let Some(authorization_url) = binding.authorization_url.as_deref() {
                    let authorization = reqwest::Url::parse(authorization_url).map_err(|e| {
                        RegistryError::Invalid(format!("OAuth authorization_url: {e}"))
                    })?;
                    if authorization.scheme() != "https" {
                        return Err(RegistryError::Invalid(
                            "OAuth authorization_url must use HTTPS".into(),
                        ));
                    }
                }
                if binding.client_auth_method.as_deref().is_some_and(|method| {
                    !matches!(method, "client_secret_post" | "client_secret_basic")
                }) {
                    return Err(RegistryError::Invalid(
                        "OAuth client_auth_method must be client_secret_post or client_secret_basic".into(),
                    ));
                }
                if binding.client_auth_method.as_deref() == Some("client_secret_basic")
                    && binding.client_secret_credential.is_none()
                {
                    return Err(RegistryError::Invalid(
                        "client_secret_basic requires client_secret_credential".into(),
                    ));
                }
            }
        }
        if let Some(content_type) = tool.request_content_type.as_deref() {
            if !matches!(
                content_type,
                "application/json"
                    | "application/x-www-form-urlencoded"
                    | "multipart/form-data"
                    | "text/plain"
                    | "application/xml"
                    | "text/xml"
            ) {
                return Err(RegistryError::Invalid(format!(
                    "unsupported request content type: {content_type}"
                )));
            }
        }
        self.tools.insert(tool.id.clone(), tool);
        Ok(())
    }

    /// Credentials remain private to the registry and are masked from catalog output.
    pub fn set_credential(&mut self, name: impl Into<String>, value: impl Into<String>) {
        if let Ok(mut credentials) = self.credentials.write() {
            credentials.insert(name.into(), value.into());
        }
        self.credential_generation.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_tenant_credential(&mut self, tenant: &str, name: &str, value: impl Into<String>) {
        if let Ok(mut credentials) = self.credentials.write() {
            credentials.insert(tenant_credential_key(tenant, name), value.into());
        }
        self.credential_generation.fetch_add(1, Ordering::Relaxed);
    }

    pub fn remove_credential(&mut self, name: &str) -> bool {
        let removed = self
            .credentials
            .write()
            .map(|mut c| c.remove(name).is_some())
            .unwrap_or(false);
        if removed {
            self.credential_generation.fetch_add(1, Ordering::Relaxed);
        }
        removed
    }

    pub fn remove_tenant_credential(&mut self, tenant: &str, name: &str) -> bool {
        let removed = self
            .credentials
            .write()
            .map(|mut c| c.remove(&tenant_credential_key(tenant, name)).is_some())
            .unwrap_or(false);
        if removed {
            self.credential_generation.fetch_add(1, Ordering::Relaxed);
        }
        removed
    }

    pub fn credential_entries(&self) -> BTreeMap<String, String> {
        self.credentials
            .read()
            .map(|c| c.clone())
            .unwrap_or_default()
    }

    pub fn replace_credentials(&mut self, entries: BTreeMap<String, String>) {
        if let Ok(mut credentials) = self.credentials.write() {
            *credentials = entries;
        }
        self.credential_generation.fetch_add(1, Ordering::Relaxed);
    }

    pub fn credential_generation(&self) -> u64 {
        self.credential_generation.load(Ordering::Relaxed)
    }

    pub fn list(&self) -> Vec<&HttpTool> {
        self.tools.values().collect()
    }

    pub fn definitions(&self) -> Vec<HttpTool> {
        self.tools.values().cloned().collect()
    }

    pub fn remove(&mut self, id: &str) -> bool {
        self.tools.remove(id).is_some()
    }

    pub fn get_for(&self, id: &str, tenant_id: Option<&str>) -> Option<&HttpTool> {
        self.tools
            .get(id)
            .filter(|tool| visible_to(tool, tenant_id))
    }

    pub fn list_for(&self, tenant_id: Option<&str>) -> Vec<&HttpTool> {
        self.tools
            .values()
            .filter(|tool| visible_to(tool, tenant_id))
            .collect()
    }

    /// Case-insensitive search over id, provider, name, description, and category.
    pub fn search(&self, query: &str, category: Option<&str>) -> Vec<&HttpTool> {
        self.search_for(query, category, None)
    }

    pub fn search_for(
        &self,
        query: &str,
        category: Option<&str>,
        tenant_id: Option<&str>,
    ) -> Vec<&HttpTool> {
        let query = query.to_lowercase();
        let category = category.map(str::to_lowercase);
        self.tools
            .values()
            .filter(|t| {
                let matches_category = category
                    .as_ref()
                    .is_none_or(|c| t.category.to_lowercase() == *c);
                let haystack = format!(
                    "{} {} {} {} {}",
                    t.id, t.provider, t.name, t.description, t.category
                )
                .to_lowercase();
                visible_to(t, tenant_id)
                    && matches_category
                    && (query.is_empty() || haystack.contains(&query))
            })
            .collect()
    }

    /// Call a registered HTTP endpoint. `arguments` supports `{query, body}`;
    /// strict parameter checking is applied whenever the tool declares a query list.
    pub async fn call(
        &self,
        id: &str,
        arguments: Value,
    ) -> Result<(Value, ToolCallReceipt), RegistryError> {
        self.call_for(id, arguments, None).await
    }

    pub async fn call_for(
        &self,
        id: &str,
        mut arguments: Value,
        tenant_id: Option<&str>,
    ) -> Result<(Value, ToolCallReceipt), RegistryError> {
        let tool = self
            .get_for(id, tenant_id)
            .ok_or_else(|| RegistryError::UnknownTool(id.into()))?;
        if privacy::has_unscanned_file(&arguments) {
            return Err(RegistryError::UnscreenedMedia);
        }
        if privacy::contains_sensitive(&arguments) {
            if tool.pii_egress == PiiEgress::Deny || privacy::has_sensitive_key(&arguments) {
                return Err(RegistryError::SensitiveInput);
            }
            privacy::redact_values(&mut arguments);
        }
        let mut raw_url = tool.url.clone();
        for name in &tool.path_parameters {
            let value = arguments
                .get("path")
                .and_then(|v| v.get(name))
                .ok_or_else(|| {
                    RegistryError::InvalidArguments(format!("missing path parameter: {name}"))
                })?;
            let scalar = match value {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => {
                    return Err(RegistryError::InvalidArguments(format!(
                        "path parameter {name} must be a string or number"
                    )))
                }
            };
            raw_url = raw_url.replace(&format!("{{{name}}}"), &encode_path_segment(&scalar));
        }
        let mut url =
            reqwest::Url::parse(&raw_url).map_err(|e| RegistryError::Invalid(e.to_string()))?;
        let query = arguments.get("query").and_then(Value::as_object);
        if !tool.query_parameters.is_empty() {
            if let Some(query) = query {
                if let Some(unknown) = query
                    .keys()
                    .find(|key| !tool.query_parameters.contains(key))
                {
                    return Err(RegistryError::InvalidArguments(format!(
                        "undeclared query parameter: {unknown}"
                    )));
                }
            }
        }
        if let Some(query) = query {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in query {
                let value = match value {
                    Value::String(s) => s.clone(),
                    _ => value.to_string(),
                };
                pairs.append_pair(key, &value);
            }
        }
        let method = Method::from_bytes(tool.method.as_bytes())
            .map_err(|e| RegistryError::Invalid(e.to_string()))?;
        let mut headers = reqwest::header::HeaderMap::new();
        for binding in tool
            .credential
            .iter()
            .chain(tool.additional_credentials.iter())
        {
            let secret = self
                .resolve_credential(binding, tenant_id.or(tool.tenant_id.as_deref()))
                .await?;
            let value = format!("{}{}", binding.prefix, secret);
            if let Some(parameter) = &binding.query_parameter {
                url.query_pairs_mut().append_pair(parameter, &value);
            } else {
                let header = reqwest::header::HeaderName::from_bytes(binding.header.as_bytes())
                    .map_err(|e| RegistryError::Invalid(format!("credential header: {e}")))?;
                let value = reqwest::header::HeaderValue::from_str(&value)
                    .map_err(|e| RegistryError::Invalid(format!("credential value: {e}")))?;
                headers.insert(header, value);
            }
        }
        let mut request = self.client.request(method, url).headers(headers);
        if let Some(body) = arguments.get("body") {
            match tool
                .request_content_type
                .as_deref()
                .unwrap_or("application/json")
            {
                "application/json" => request = request.json(body),
                "application/x-www-form-urlencoded" => {
                    let fields = body.as_object().ok_or_else(|| {
                        RegistryError::InvalidArguments("form body must be a JSON object".into())
                    })?;
                    let mut encoded_url =
                        reqwest::Url::parse("https://form.invalid/").expect("static URL");
                    {
                        let mut pairs = encoded_url.query_pairs_mut();
                        for (key, value) in fields {
                            for value in form_values(value)? {
                                pairs.append_pair(key, &value);
                            }
                        }
                    }
                    let encoded = encoded_url.query().unwrap_or_default().to_owned();
                    request = request
                        .header(
                            reqwest::header::CONTENT_TYPE,
                            "application/x-www-form-urlencoded",
                        )
                        .body(encoded);
                }
                "multipart/form-data" => {
                    let fields = body.as_object().ok_or_else(|| {
                        RegistryError::InvalidArguments(
                            "multipart body must be a JSON object".into(),
                        )
                    })?;
                    let mut random = [0u8; 16];
                    SystemRandom::new().fill(&mut random).map_err(|_| {
                        RegistryError::Request("multipart boundary generation failed".into())
                    })?;
                    let boundary = format!(
                        "conduit-{}",
                        random
                            .iter()
                            .map(|b| format!("{b:02x}"))
                            .collect::<String>()
                    );
                    let mut encoded = Vec::new();
                    let mut uploaded_bytes = 0usize;
                    for (key, value) in fields {
                        if key.chars().any(|c| c.is_control() || c == '"') {
                            return Err(RegistryError::InvalidArguments(
                                "multipart field names cannot contain quotes or controls".into(),
                            ));
                        }
                        if let Some(file) = value.get("$file") {
                            let file = file.as_object().ok_or_else(|| {
                                RegistryError::InvalidArguments(
                                    "multipart $file must be an object".into(),
                                )
                            })?;
                            let filename = file
                                .get("filename")
                                .and_then(Value::as_str)
                                .unwrap_or("upload.bin");
                            let content_type = file
                                .get("content_type")
                                .and_then(Value::as_str)
                                .unwrap_or("application/octet-stream");
                            let data =
                                file.get("base64").and_then(Value::as_str).ok_or_else(|| {
                                    RegistryError::InvalidArguments(
                                        "multipart $file requires base64".into(),
                                    )
                                })?;
                            if filename
                                .chars()
                                .any(|c| c.is_control() || c == '"' || c == '\\')
                                || content_type.chars().any(char::is_control)
                            {
                                return Err(RegistryError::InvalidArguments(
                                    "invalid multipart filename or content type".into(),
                                ));
                            }
                            let bytes = decode_base64(data).ok_or_else(|| {
                                RegistryError::InvalidArguments(
                                    "multipart $file contains invalid base64".into(),
                                )
                            })?;
                            uploaded_bytes = uploaded_bytes
                                .checked_add(bytes.len())
                                .filter(|size| *size <= 32 * 1024 * 1024)
                                .ok_or_else(|| {
                                    RegistryError::InvalidArguments(
                                        "multipart files exceed the 32 MiB total limit".into(),
                                    )
                                })?;
                            encoded.extend_from_slice(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"; filename=\"{filename}\"\r\nContent-Type: {content_type}\r\n\r\n").as_bytes());
                            encoded.extend_from_slice(&bytes);
                            encoded.extend_from_slice(b"\r\n");
                        } else {
                            for value in form_values(value)? {
                                if value.chars().any(|c| c.is_control()) {
                                    return Err(RegistryError::InvalidArguments(
                                        "multipart text fields cannot contain control characters"
                                            .into(),
                                    ));
                                }
                                encoded.extend_from_slice(format!(
                                    "--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"\r\n\r\n{value}\r\n"
                                ).as_bytes());
                            }
                        }
                    }
                    encoded.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
                    request = request
                        .header(
                            reqwest::header::CONTENT_TYPE,
                            format!("multipart/form-data; boundary={boundary}"),
                        )
                        .body(encoded);
                }
                "text/plain" | "application/xml" | "text/xml" => {
                    let text = body.as_str().ok_or_else(|| {
                        RegistryError::InvalidArguments(
                            "text and XML bodies must be JSON strings".into(),
                        )
                    })?;
                    request = request
                        .header(
                            reqwest::header::CONTENT_TYPE,
                            tool.request_content_type.as_deref().unwrap(),
                        )
                        .body(text.to_owned());
                }
                _ => unreachable!("request content types validated during registration"),
            }
        }
        let started = now_ms();
        let timer = Instant::now();
        let mut response = request
            .send()
            .await
            .map_err(|_| RegistryError::Request("provider request failed".into()))?;
        let status = response.status().as_u16();
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| RegistryError::Request("provider response read failed".into()))?
        {
            if bytes.len() + chunk.len() > self.max_response_bytes {
                return Err(RegistryError::ResponseTooLarge(self.max_response_bytes));
            }
            bytes.extend_from_slice(&chunk);
        }
        let mut value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"text": String::from_utf8_lossy(&bytes)}));
        privacy::redact_values(&mut value);
        let receipt = ToolCallReceipt {
            tool_id: id.into(),
            started_unix_ms: started,
            duration_ms: timer.elapsed().as_millis() as u64,
            status,
            estimated_price_micros: tool.price_micros,
            provider: Some(tool.provider.clone()),
            // Direct by-id calls are never route-mediated; a caller that
            // resolved a NamedRoute first is expected to stamp this itself.
            via_named_route: None,
        };
        if let Ok(mut receipts) = self.receipts.lock() {
            receipts.push(receipt.clone());
        }
        Ok((value, receipt))
    }

    pub fn receipts(&self) -> Vec<ToolCallReceipt> {
        self.receipts.lock().map(|r| r.clone()).unwrap_or_default()
    }

    fn credential_entry(
        &self,
        tenant_id: Option<&str>,
        name: &str,
    ) -> Result<(String, String), RegistryError> {
        let credentials = self
            .credentials
            .read()
            .map_err(|_| RegistryError::Invalid("credential lock poisoned".into()))?;
        if let Some(tenant) = tenant_id {
            let key = tenant_credential_key(tenant, name);
            if let Some(value) = credentials.get(&key) {
                return Ok((key, value.clone()));
            }
        }
        credentials
            .get(name)
            .cloned()
            .map(|value| (name.to_owned(), value))
            .ok_or_else(|| RegistryError::MissingCredential(name.into()))
    }

    async fn resolve_credential(
        &self,
        binding: &CredentialBinding,
        tenant_id: Option<&str>,
    ) -> Result<String, RegistryError> {
        let (entry_key, raw) = self.credential_entry(tenant_id, &binding.name)?;
        match binding.injector.as_str() {
            "env" | "cli_auth" => Ok(raw),
            "secret_file" => {
                let value: Value = serde_json::from_str(&raw).map_err(|e| {
                    RegistryError::Invalid(format!(
                        "credential {} is not a JSON token object: {e}",
                        binding.name
                    ))
                })?;
                value
                    .get(&binding.secret_field)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| {
                        RegistryError::Invalid(format!(
                            "credential {} has no string field {}",
                            binding.name, binding.secret_field
                        ))
                    })
            }
            "oauth" => {
                self.oauth_access_token(binding, tenant_id, &entry_key, raw)
                    .await
            }
            other => Err(RegistryError::Invalid(format!(
                "unknown credential injector {other}"
            ))),
        }
    }

    async fn oauth_access_token(
        &self,
        binding: &CredentialBinding,
        tenant_id: Option<&str>,
        entry_key: &str,
        raw: String,
    ) -> Result<String, RegistryError> {
        let token_url = binding
            .token_url
            .as_deref()
            .ok_or_else(|| RegistryError::Invalid("OAuth binding requires token_url".into()))?;
        let parsed = reqwest::Url::parse(token_url)
            .map_err(|e| RegistryError::Invalid(format!("OAuth token_url: {e}")))?;
        let local_http = parsed
            .host_str()
            .is_some_and(|h| h == "localhost" || h == "127.0.0.1" || h == "::1");
        if parsed.scheme() != "https" && !(parsed.scheme() == "http" && local_http) {
            return Err(RegistryError::Invalid(
                "OAuth token_url must use HTTPS (HTTP is allowed only on localhost)".into(),
            ));
        }
        let _single_flight = self.oauth_refresh.lock().await;
        let current = self
            .credentials
            .read()
            .map_err(|_| RegistryError::Invalid("credential lock poisoned".into()))?
            .get(entry_key)
            .cloned()
            .unwrap_or(raw);
        let mut token: Value = serde_json::from_str(&current).map_err(|e| {
            RegistryError::Invalid(format!(
                "OAuth credential {} must be a JSON token object: {e}",
                binding.name
            ))
        })?;
        let now = chrono::Utc::now().timestamp();
        if token
            .get("expires_at_unix")
            .and_then(Value::as_i64)
            .is_some_and(|expiry| expiry > now + 60)
        {
            return token
                .get(&binding.secret_field)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| {
                    RegistryError::Invalid(format!(
                        "OAuth credential missing {}",
                        binding.secret_field
                    ))
                });
        }
        let refresh_token = token
            .get("refresh_token")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                RegistryError::OAuth("credential has expired and contains no refresh_token".into())
            })?;
        let mut form = vec![
            ("grant_type", "refresh_token".to_owned()),
            ("refresh_token", refresh_token.to_owned()),
        ];
        let client_id = binding
            .client_id_credential
            .as_deref()
            .map(|name| {
                self.credential_entry(tenant_id, name)
                    .map(|(_, value)| value)
            })
            .transpose()?;
        let client_secret = binding
            .client_secret_credential
            .as_deref()
            .map(|name| {
                self.credential_entry(tenant_id, name)
                    .map(|(_, value)| value)
            })
            .transpose()?;
        let basic = binding.client_auth_method.as_deref() == Some("client_secret_basic");
        if !basic {
            if let Some(value) = &client_id {
                form.push(("client_id", value.clone()));
            }
            if let Some(value) = &client_secret {
                form.push(("client_secret", value.clone()));
            }
        }
        let mut request = reqwest::Client::new().post(parsed);
        if basic {
            if let (Some(id), Some(secret)) = (&client_id, &client_secret) {
                request = request.basic_auth(id, Some(secret));
            }
        }
        let response = request
            .form(&form)
            .send()
            .await
            .map_err(|e| RegistryError::OAuth(e.to_string()))?;
        let status = response.status();
        let body: Value = response
            .json()
            .await
            .map_err(|e| RegistryError::OAuth(e.to_string()))?;
        if !status.is_success() {
            return Err(RegistryError::OAuth(format!(
                "token endpoint returned {status}"
            )));
        }
        let access_token = body
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                RegistryError::OAuth("token endpoint response omitted access_token".into())
            })?
            .to_owned();
        let expires_in = body
            .get("expires_in")
            .and_then(Value::as_i64)
            .unwrap_or(3600)
            .clamp(1, 31_536_000);
        token[&binding.secret_field] = Value::String(access_token.clone());
        token["expires_at_unix"] = Value::from(now + expires_in);
        if let Some(rotated) = body.get("refresh_token").and_then(Value::as_str) {
            token["refresh_token"] = Value::String(rotated.to_owned());
        }
        let serialized =
            serde_json::to_string(&token).map_err(|e| RegistryError::OAuth(e.to_string()))?;
        self.credentials
            .write()
            .map_err(|_| RegistryError::Invalid("credential lock poisoned".into()))?
            .insert(entry_key.to_owned(), serialized);
        self.credential_generation.fetch_add(1, Ordering::Relaxed);
        Ok(access_token)
    }
}

fn form_values(value: &Value) -> Result<Vec<String>, RegistryError> {
    match value {
        Value::Null | Value::Object(_) => Err(RegistryError::InvalidArguments(
            "form values must be scalar values or arrays of scalars".into(),
        )),
        Value::Array(values) => values
            .iter()
            .map(|value| match value {
                Value::Null | Value::Array(_) | Value::Object(_) => {
                    Err(RegistryError::InvalidArguments(
                        "form arrays must contain scalar JSON values".into(),
                    ))
                }
                Value::String(s) => Ok(s.clone()),
                _ => Ok(value.to_string()),
            })
            .collect(),
        Value::String(s) => Ok(vec![s.clone()]),
        _ => Ok(vec![value.to_string()]),
    }
}

#[allow(clippy::nonminimal_bool)] // padding-rule conditions kept as written for readability
fn decode_base64(input: &str) -> Option<Vec<u8>> {
    fn digit(byte: u8) -> Option<u8> {
        match byte {
            b'A'..=b'Z' => Some(byte - b'A'),
            b'a'..=b'z' => Some(byte - b'a' + 26),
            b'0'..=b'9' => Some(byte - b'0' + 52),
            b'+' | b'-' => Some(62),
            b'/' | b'_' => Some(63),
            _ => None,
        }
    }
    let bytes = input.as_bytes();
    if bytes.len() > 44_739_244 || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for (index, chunk) in bytes.chunks_exact(4).enumerate() {
        let final_chunk = index + 1 == bytes.len() / 4;
        let a = digit(chunk[0])? as u32;
        let b = digit(chunk[1])? as u32;
        let c = if chunk[2] == b'=' && final_chunk {
            0
        } else {
            digit(chunk[2])? as u32
        };
        let d = if chunk[3] == b'=' && final_chunk {
            0
        } else {
            digit(chunk[3])? as u32
        };
        if (!final_chunk && (chunk[2] == b'=' || chunk[3] == b'='))
            || (chunk[2] == b'=' && chunk[3] != b'=')
            || (chunk[2] == b'=' && b & 0x0f != 0)
            || (chunk[3] == b'=' && chunk[2] != b'=' && c & 0x03 != 0)
        {
            return None;
        }
        let block = (a << 18) | (b << 12) | (c << 6) | d;
        out.push((block >> 16) as u8);
        if chunk[2] != b'=' {
            out.push((block >> 8) as u8);
        }
        if chunk[3] != b'=' {
            out.push(block as u8);
        }
    }
    Some(out)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub(crate) fn visible_to(tool: &HttpTool, tenant_id: Option<&str>) -> bool {
    tool.tenant_id
        .as_deref()
        .is_none_or(|owner| Some(owner) == tenant_id)
}

fn tenant_credential_key(tenant: &str, name: &str) -> String {
    format!("tenant:{tenant}:{name}")
}

/// Percent-encode one opaque tool or path identifier.
pub fn encode_path_segment(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod privacy_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn tool(url: String, pii_egress: PiiEgress) -> HttpTool {
        HttpTool {
            id: "test.send".into(),
            tenant_id: None,
            provider: "test".into(),
            name: "send".into(),
            description: String::new(),
            category: "test".into(),
            method: "POST".into(),
            url,
            query_parameters: vec![],
            path_parameters: vec![],
            input_schema: json!({}),
            request_content_type: None,
            price_micros: 0,
            credential: None,
            additional_credentials: vec![],
            capability: None,
            pii_egress,
        }
    }

    #[tokio::test]
    async fn denies_sensitive_input_before_network() {
        let mut registry = ToolRegistry::new();
        registry
            .register(tool("http://127.0.0.1:1/send".into(), PiiEgress::Deny))
            .unwrap();
        let result = registry
            .call("test.send", json!({"body":{"email":"alice@example.com"}}))
            .await;
        assert!(matches!(result, Err(RegistryError::SensitiveInput)));
        assert!(registry.receipts().is_empty());
    }

    #[tokio::test]
    async fn redacts_request_and_response_at_provider_boundary() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/send", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let n = stream.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                bytes.extend_from_slice(&chunk[..n]);
                if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&bytes[..end]);
                    let body_len = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(0);
                    if bytes.len() >= end + 4 + body_len {
                        break;
                    }
                }
            }
            let body = r#"{"email":"bob@example.com"}"#;
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            stream.write_all(response.as_bytes()).await.unwrap();
            String::from_utf8(bytes).unwrap()
        });
        let mut registry = ToolRegistry::new();
        registry.register(tool(url, PiiEgress::Redact)).unwrap();
        let (result, _) = registry
            .call("test.send", json!({"body":{"email":"alice@example.com"}}))
            .await
            .unwrap();
        let request = server.await.unwrap();
        assert!(!request.contains("alice@example.com"));
        assert!(request.contains("[email]"));
        assert_eq!(result["email"], "[email]");
    }
}
