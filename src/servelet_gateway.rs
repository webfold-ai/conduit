//! The gateway's HTTP face, on **servelet**, not axum.
//!
//! webfold already serves on `servelet` — `servelet-core` holds the request and
//! response types, `servelet-router` the routing table, `servelet-h1` the
//! framing, `servelet-client` the outbound call. Adding a second stack for this
//! one route would have meant two sets of `Request`/`Response` types in one
//! process and a conversion at every boundary, so the gateway binds to the
//! stack we already run.
//!
//! Two routes:
//!
//! * `POST /v1/chat/completions` — OpenAI-compatible. Resolve the account, let
//!   `gateway::plan` decide (policy, edition, key source), call the upstream,
//!   then `gateway::settle` the provider's own token counts into the ledger.
//! * `GET /v1/usage` — the same rows, aggregated per tenant, so a GUI reads a
//!   number instead of keeping a second ledger.
//!
//! Fail-closed at every step, and each refusal keeps its machine code:
//! unauthenticated, no request id, policy denial, unpriced model, an edition the
//! deployment does not offer, an upstream that failed. A 200 is never returned
//! for a call that was not both permitted and recorded.

use crate::gateway::{plan, settle, ChatRequest, GatewayError, ModelRow, RequestTerms};
use crate::meter::{KeySource, Ledger, MeterError, RateCard, Recorded, UsageEvent};
use crate::scope::{authorize, Decision, RequestAttrs, Rule, Scope};
use servelet_core::{HeaderName, Method, Request, Response, StatusCode};
use servelet_router::Router;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

/// What the upstream returned. Token counts are the provider's, never inferred:
/// a completion without them is a refusal, because a guessed token count is a
/// guessed bill.
#[derive(Clone, Debug)]
pub struct Completion {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub payload: serde_json::Value,
}

/// The outbound leg. In the deployment this is `servelet-client` talking to the
/// provider named by the route; in tests it is a counter and a fixture.
pub trait Upstream: Send + Sync {
    fn complete<'a>(
        &'a self,
        model: &'a str,
        keys: KeySource,
        body: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<Completion, GatewayError>> + Send + 'a>>;
}

/// Who is calling. Authentication is the deployment's business — a session
/// cookie, a bearer token, mTLS — and conduit refuses to invent one. Returning
/// `None` is `unauthenticated`, never an anonymous default.
pub trait Accounts: Send + Sync {
    fn resolve<'a>(
        &'a self,
        req: &'a Request,
    ) -> Pin<Box<dyn Future<Output = Option<(Scope, RequestAttrs)>> + Send + 'a>>;
}

/// The operator's configured accounts, read straight off the `Authorization`
/// header. `StaticAccounts` hashes every token at load and compares in constant
/// time; an absent, malformed or unknown credential all resolve to `None`, which
/// the handlers answer with `401` — never with an anonymous scope.
impl Accounts for crate::accounts::StaticAccounts {
    fn resolve<'a>(
        &'a self,
        req: &'a Request,
    ) -> Pin<Box<dyn Future<Output = Option<(Scope, RequestAttrs)>> + Send + 'a>> {
        let header = req
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        let resolved = match crate::accounts::Authorization::parse(header) {
            Some(crate::accounts::Authorization::Bearer(token)) => self
                .resolve_token(&token)
                .map(|account| (account.scope(), account.attrs())),
            _ => None,
        };
        Box::pin(async move { resolved })
    }
}

/// Per-tenant usage, folded as events land. The same map is the idempotency
/// store: an id that was recorded once is a `Duplicate`, not a second charge.
#[derive(Default, Debug)]
pub struct MeteringStore {
    seen: BTreeMap<String, i64>,
    tenants: BTreeMap<String, TenantUsage>,
}

/// What `GET /v1/usage` reports for one tenant.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct TenantUsage {
    pub calls: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub billable_micros: i64,
    pub cost_micros: i64,
    pub margin_micros: i64,
}

impl TenantUsage {
    fn absorb(&mut self, e: &UsageEvent) {
        self.calls += 1;
        self.input_tokens += e.tokens.input;
        self.output_tokens += e.tokens.output;
        self.billable_micros += e.charge.customer_micros;
        self.cost_micros += e.charge.provider_micros;
        self.margin_micros += e.charge.margin_micros;
    }
}

impl MeteringStore {
    /// The aggregate for a tenant, or zeros when nothing has been recorded.
    pub fn for_tenant(&self, tenant: &str) -> TenantUsage {
        self.tenants.get(tenant).cloned().unwrap_or_default()
    }

    pub fn recorded_rows(&self) -> usize {
        self.seen.len()
    }
}

impl Ledger for MeteringStore {
    fn record(&mut self, event: UsageEvent) -> Result<Recorded, MeterError> {
        match self.seen.get(&event.id) {
            Some(existing) if *existing == event.charge.customer_micros => Ok(Recorded::Duplicate),
            Some(_) => Err(MeterError::ConflictingReplay { id: event.id }),
            None => {
                self.seen
                    .insert(event.id.clone(), event.charge.customer_micros);
                self.tenants
                    .entry(event.tenant.clone())
                    .or_default()
                    .absorb(&event);
                Ok(Recorded::New)
            }
        }
    }
}

/// The gateway service. Everything the handlers need is behind `Arc` so the
/// router's closures are `'static` without a state extractor.
pub struct Gateway {
    pub card: RateCard,
    pub rows: Vec<ModelRow>,
    pub policy: Vec<Rule>,
    /// The rented-provider leg (platform keys).
    pub upstream: Arc<dyn Upstream>,
    /// Our own inference stack — `ai-gateway` in front of webtrainer / apeiron /
    /// modelfold. `None` means this deployment serves no local models, and a
    /// dispatch that resolves to `KeySource::Own` is refused rather than sent to
    /// a provider we would then pay for.
    pub local_upstream: Option<Arc<dyn Upstream>>,
    pub accounts: Arc<dyn Accounts>,
    pub store: Mutex<MeteringStore>,
    /// Does this deployment offer BYOK? A self-hosted operator turns it on; the
    /// hosted service may still allow it. Turning it off does not break a tenant
    /// who never asked for it.
    pub allow_byok: bool,
    pub allow_byo_inference: bool,
}

impl Gateway {
    /// The router for the two routes. `Router` is servelet's, so the same
    /// process can mount this beside the rest of webfold's servelet routes.
    pub fn router(self: Arc<Self>) -> Router {
        let chat = self.clone();
        let usage = self.clone();
        Router::new()
            .post("/v1/chat/completions", move |req: Request| {
                let gw = chat.clone();
                async move { gw.handle(req).await }
            })
            .get("/v1/usage", move |req: Request| {
                let gw = usage.clone();
                async move { gw.handle(req).await }
            })
    }

    /// Dispatch by method and path. Public so a test — and `servelet-h1` — can
    /// call it without the router in the way.
    pub async fn handle(&self, req: Request) -> Response {
        let is_post = req.method == Method::POST;
        let is_get = req.method == Method::GET;
        let path = req.uri.path().to_string();
        match (is_post, is_get, path.as_str()) {
            (true, _, "/v1/chat/completions") => self.chat(req).await,
            (_, true, "/v1/usage") => self.usage(req).await,
            _ => json_response(
                StatusCode::NOT_FOUND,
                &error_body("route_not_found", "no such route"),
            ),
        }
    }

    async fn chat(&self, req: Request) -> Response {
        let Some((scope, attrs)) = self.accounts.resolve(&req).await else {
            return json_response(
                StatusCode::UNAUTHORIZED,
                &error_body("unauthenticated", "no account resolved for this request"),
            );
        };

        // A request id is required, not generated: it is the idempotency key.
        // Generating one server-side would make every retry a new charge.
        let Some(request_id) = header(&req, "x-request-id") else {
            return json_response(
                StatusCode::BAD_REQUEST,
                &error_body("request_id_missing", "x-request-id header is required"),
            );
        };

        let terms = match RequestTerms::from_headers(
            header(&req, "x-billing-mode").as_deref(),
            header(&req, "x-key-source").as_deref(),
            self.allow_byok,
            self.allow_byo_inference,
        ) {
            Ok(t) => t,
            Err(e) => return refuse(e),
        };

        let chat_request: ChatRequest = match serde_json::from_slice(&req.body) {
            Ok(r) => r,
            Err(e) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &error_body("invalid_request_body", &e.to_string()),
                )
            }
        };

        let dispatch = match plan(
            &chat_request,
            &self.rows,
            &self.policy,
            &scope,
            &attrs,
            terms,
            &self.card,
        ) {
            Ok(d) => d,
            Err(e) => return refuse(e),
        };

        // Only now is anything sent upstream: permitted, priced and attributable.
        // Which upstream is decided by the key source policy chose, so a local
        // model never leaves for a rented provider by accident.
        let upstream: &Arc<dyn Upstream> = match dispatch.keys {
            KeySource::Own => match self.local_upstream.as_ref() {
                Some(u) => u,
                None => {
                    return refuse(GatewayError::Forbidden {
                        code: "local_inference_not_configured",
                    })
                }
            },
            _ => &self.upstream,
        };
        let completion = match upstream
            .complete(&dispatch.model, dispatch.keys, req.body.clone())
            .await
        {
            Ok(c) => c,
            Err(e) => return refuse(e),
        };

        let tokens = crate::meter::Tokens {
            input: completion.input_tokens,
            output: completion.output_tokens,
        };
        let now = now_unix_ms();
        let settled = {
            let mut store = self.store.lock().expect("metering store poisoned");
            match settle(&dispatch, &request_id, tokens, &self.card, &mut *store, now) {
                Ok(s) => s,
                Err(e) => return refuse(e),
            }
        };

        let mut body = completion.payload;
        if let Some(obj) = body.as_object_mut() {
            obj.insert(
                "usage".into(),
                serde_json::json!({
                    "prompt_tokens": completion.input_tokens,
                    "completion_tokens": completion.output_tokens,
                    "total_tokens": completion.input_tokens + completion.output_tokens,
                }),
            );
            obj.insert(
                "conduit".into(),
                serde_json::json!({
                    "usage_id": settled.event.id,
                    "billing_mode": format!("{:?}", dispatch.mode).to_lowercase(),
                    "billable_micros": settled.event.charge.customer_micros,
                }),
            );
        }
        let mut resp = json_response(StatusCode::OK, &body);
        resp.headers_mut().insert(
            HeaderName::from_static("x-conduit-usage-id"),
            servelet_core::HeaderValue::from(settled.event.id.clone()),
        );
        resp
    }

    async fn usage(&self, req: Request) -> Response {
        let Some((scope, attrs)) = self.accounts.resolve(&req).await else {
            return json_response(
                StatusCode::UNAUTHORIZED,
                &error_body("unauthenticated", "no account resolved for this request"),
            );
        };
        // Reading money is a capability like any other: one policy, one check.
        let reader = ModelRow::new("usage.read", "usage", 0, None);
        match authorize(&self.policy, &scope, &attrs, &reader.tool) {
            Decision::Allow { .. } => {}
            Decision::Deny { reason } => {
                return json_response(
                    StatusCode::FORBIDDEN,
                    &error_body(reason.code(), "may not read usage"),
                )
            }
        }
        let Some(tenant) = scope.tenant.clone() else {
            return json_response(
                StatusCode::FORBIDDEN,
                &error_body("attribution_missing", "no tenant to report usage for"),
            );
        };
        let usage = {
            let store = self.store.lock().expect("metering store poisoned");
            store.for_tenant(&tenant)
        };
        json_response(
            StatusCode::OK,
            &serde_json::json!({ "tenant": tenant, "usage": usage }),
        )
    }
}

// -- small helpers ------------------------------------------------------

fn header(req: &Request, name: &str) -> Option<String> {
    req.headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

fn json_response(status: StatusCode, body: &serde_json::Value) -> Response {
    let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    let mut resp = Response::new(status, bytes);
    resp.headers_mut().insert(
        HeaderName::from_static("content-type"),
        servelet_core::HeaderValue::from_static("application/json"),
    );
    resp
}

fn error_body(code: &str, message: &str) -> serde_json::Value {
    serde_json::json!({
        "error": { "type": "invalid_request_error", "code": code, "message": message }
    })
}

fn refuse(e: GatewayError) -> Response {
    let status = match &e {
        GatewayError::UnknownModel { .. } => StatusCode::NOT_FOUND,
        GatewayError::Forbidden { code } if *code == "unauthenticated" => StatusCode::UNAUTHORIZED,
        GatewayError::Forbidden { .. } => StatusCode::FORBIDDEN,
        GatewayError::Incoherent { .. } => StatusCode::BAD_REQUEST,
        GatewayError::Meter(_) => StatusCode::BAD_REQUEST,
    };
    json_response(status, &e.to_openai_error())
}

fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meter::Rate;
    use servelet_core::{HeaderValue as CoreHeaderValue, Uri};

    struct FakeUpstream {
        calls: Mutex<usize>,
        last_keys: Mutex<Vec<KeySource>>,
        tokens: (u64, u64),
        fail: bool,
    }

    impl FakeUpstream {
        fn new(input: u64, output: u64) -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(0),
                last_keys: Mutex::new(vec![]),
                tokens: (input, output),
                fail: false,
            })
        }
        fn failing() -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(0),
                last_keys: Mutex::new(vec![]),
                tokens: (0, 0),
                fail: true,
            })
        }
        fn calls(&self) -> usize {
            *self.calls.lock().unwrap()
        }
    }

    impl Upstream for FakeUpstream {
        fn complete<'a>(
            &'a self,
            _model: &'a str,
            keys: KeySource,
            _body: Vec<u8>,
        ) -> Pin<Box<dyn Future<Output = Result<Completion, GatewayError>> + Send + 'a>> {
            Box::pin(async move {
                *self.calls.lock().unwrap() += 1;
                self.last_keys.lock().unwrap().push(keys);
                if self.fail {
                    return Err(GatewayError::Meter(MeterError::Unattributable));
                }
                Ok(Completion {
                    input_tokens: self.tokens.0,
                    output_tokens: self.tokens.1,
                    payload: serde_json::json!({
                        "id": "chatcmpl-test",
                        "choices": [{ "message": { "role": "assistant", "content": "hi" } }]
                    }),
                })
            })
        }
    }

    struct FixedAccounts(Option<(Scope, RequestAttrs)>);

    impl Accounts for FixedAccounts {
        fn resolve<'a>(
            &'a self,
            _req: &'a Request,
        ) -> Pin<Box<dyn Future<Output = Option<(Scope, RequestAttrs)>> + Send + 'a>> {
            let resolved = self.0.clone();
            Box::pin(async move { resolved })
        }
    }

    fn card() -> RateCard {
        RateCard::default().with(
            "m",
            Rate {
                input_micros_per_mtok: 1_000_000,
                output_micros_per_mtok: 2_000_000,
                provider_input_micros_per_mtok: 700_000,
                provider_output_micros_per_mtok: 1_400_000,
            },
        )
    }

    fn policy() -> Vec<Rule> {
        vec![
            Rule::allow().for_capability("chat").for_role("chat:invoke"),
            Rule::allow().for_capability("usage").for_role("usage:read"),
        ]
    }

    fn scope() -> Scope {
        Scope::tenant("acme")
            .with_user("alice")
            .with_agent("intent-1")
            .with_roles(&["chat:invoke", "usage:read"])
    }

    fn gw(upstream: Arc<FakeUpstream>, allow_byok: bool) -> Arc<Gateway> {
        Arc::new(Gateway {
            card: card(),
            rows: vec![ModelRow::new("m", "chat", 0, None)],
            policy: policy(),
            upstream: upstream as Arc<dyn Upstream>,
            local_upstream: None,
            accounts: Arc::new(FixedAccounts(Some((scope(), RequestAttrs::default())))),
            store: Mutex::new(MeteringStore::default()),
            allow_byok,
            allow_byo_inference: false,
        })
    }

    fn post(path: &str, body: &str, headers: &[(&'static str, &'static str)]) -> Request {
        let mut req = Request::new(Method::POST, path.parse::<Uri>().unwrap());
        req.body = body.as_bytes().to_vec();
        for (k, v) in headers {
            req.headers
                .insert(HeaderName::from(*k), CoreHeaderValue::from_static(v));
        }
        req
    }

    fn chat_req(headers: &[(&'static str, &'static str)]) -> Request {
        let mut h = vec![("x-request-id", "req-1")];
        h.extend_from_slice(headers);
        post(
            "/v1/chat/completions",
            r#"{"model":"m","messages":[{"role":"user","content":"hi"}]}"#,
            &h,
        )
    }

    fn body_json(resp: &Response) -> serde_json::Value {
        serde_json::from_slice(&resp.body).unwrap_or(serde_json::Value::Null)
    }

    #[tokio::test]
    async fn resold_call_returns_usage_and_records_one_row() {
        let up = FakeUpstream::new(1_000_000, 500_000);
        let g = gw(up.clone(), false);
        let resp = g.handle(chat_req(&[])).await;
        assert_eq!(resp.status, StatusCode::OK);
        let j = body_json(&resp);
        assert_eq!(j["usage"]["total_tokens"], 1_500_000);
        assert_eq!(j["conduit"]["billable_micros"], 2_000_000);
        // 1M input at $1 + 0.5M output at $2 = $2.00 = 2_000_000 micros.
        let store = g.store.lock().unwrap();
        assert_eq!(store.recorded_rows(), 1);
        let t = store.for_tenant("acme");
        assert_eq!(t.calls, 1);
        assert_eq!(t.billable_micros, 2_000_000);
        assert_eq!(t.margin_micros, 2_000_000 - 700_000 - 700_000);
        assert_eq!(up.calls(), 1);
    }

    #[tokio::test]
    async fn retry_is_recorded_once_even_if_the_upstream_is_called_twice() {
        let up = FakeUpstream::new(100, 100);
        let g = gw(up.clone(), false);
        let first = g.handle(chat_req(&[])).await;
        let second = g.handle(chat_req(&[])).await;
        assert_eq!(first.status, StatusCode::OK);
        assert_eq!(second.status, StatusCode::OK);
        assert_eq!(up.calls(), 2, "the provider is called twice; that is the retry");
        let store = g.store.lock().unwrap();
        assert_eq!(store.recorded_rows(), 1, "but the ledger holds one row");
        assert_eq!(store.for_tenant("acme").calls, 1);
    }

    #[tokio::test]
    async fn missing_request_id_is_a_refusal_not_a_generated_id() {
        let up = FakeUpstream::new(1, 1);
        let g = gw(up.clone(), false);
        let req = post(
            "/v1/chat/completions",
            r#"{"model":"m","messages":[]}"#,
            &[],
        );
        let resp = g.handle(req).await;
        assert_eq!(resp.status, StatusCode::BAD_REQUEST);
        assert_eq!(body_json(&resp)["error"]["code"], "request_id_missing");
        assert_eq!(up.calls(), 0, "nothing is sent upstream");
    }

    #[tokio::test]
    async fn unauthenticated_is_401_and_never_an_anonymous_default() {
        let up = FakeUpstream::new(1, 1);
        let g = Arc::new(Gateway {
            card: card(),
            rows: vec![ModelRow::new("m", "chat", 0, None)],
            policy: policy(),
            upstream: up.clone() as Arc<dyn Upstream>,
            local_upstream: None,
            accounts: Arc::new(FixedAccounts(None)),
            store: Mutex::new(MeteringStore::default()),
            allow_byok: false,
            allow_byo_inference: false,
        });
        let resp = g.handle(chat_req(&[])).await;
        assert_eq!(resp.status, StatusCode::UNAUTHORIZED);
        assert_eq!(body_json(&resp)["error"]["code"], "unauthenticated");
        assert_eq!(up.calls(), 0);
    }

    #[tokio::test]
    async fn unknown_model_is_404_and_upstream_is_never_called() {
        let up = FakeUpstream::new(1, 1);
        let g = gw(up.clone(), false);
        let req = post(
            "/v1/chat/completions",
            r#"{"model":"nope","messages":[]}"#,
            &[("x-request-id", "req-2")],
        );
        let resp = g.handle(req).await;
        assert_eq!(resp.status, StatusCode::NOT_FOUND);
        assert_eq!(body_json(&resp)["error"]["code"], "model_not_found");
        assert_eq!(up.calls(), 0);
    }

    #[tokio::test]
    async fn a_disabled_edition_is_refused_before_dispatch() {
        let up = FakeUpstream::new(1, 1);
        let g = gw(up.clone(), false);
        let resp = g
            .handle(chat_req(&[
                ("x-billing-mode", "byok"),
                ("x-key-source", "tenant"),
            ]))
            .await;
        assert_eq!(resp.status, StatusCode::FORBIDDEN);
        assert_eq!(body_json(&resp)["error"]["code"], "byok_not_enabled");
        assert_eq!(up.calls(), 0);
    }

    #[tokio::test]
    async fn byok_routes_to_the_tenant_key_and_bills_nothing() {
        let up = FakeUpstream::new(1_000_000, 1_000_000);
        let g = gw(up.clone(), true);
        let resp = g
            .handle(chat_req(&[
                ("x-billing-mode", "byok"),
                ("x-key-source", "tenant"),
            ]))
            .await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(body_json(&resp)["conduit"]["billable_micros"], 0);
        assert_eq!(up.last_keys.lock().unwrap()[0], KeySource::Tenant);
        let t = g.store.lock().unwrap().for_tenant("acme");
        assert_eq!(t.billable_micros, 0);
        assert_eq!(t.cost_micros, 700_000 + 1_400_000, "cost still attributed");
        assert_eq!(t.input_tokens, 1_000_000);
    }

    #[tokio::test]
    async fn self_hosted_serves_and_bills_nothing() {
        let up = FakeUpstream::new(10, 10);
        let g = gw(up.clone(), false);
        let resp = g
            .handle(chat_req(&[("x-billing-mode", "self_hosted")]))
            .await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(body_json(&resp)["conduit"]["billable_micros"], 0);
        let t = g.store.lock().unwrap().for_tenant("acme");
        assert_eq!(t.billable_micros, 0);
        assert_eq!(t.margin_micros, 0);
    }

    #[tokio::test]
    async fn usage_endpoint_reports_the_same_rows_as_the_calls() {
        let up = FakeUpstream::new(1_000_000, 0);
        let g = gw(up, false);
        g.handle(chat_req(&[])).await;
        let mut req = Request::new(Method::GET, "/v1/usage".parse::<Uri>().unwrap());
        req.headers.insert(
            HeaderName::from_static("x-request-id"),
            CoreHeaderValue::from_static("u1"),
        );
        let resp = g.handle(req).await;
        assert_eq!(resp.status, StatusCode::OK);
        let j = body_json(&resp);
        assert_eq!(j["tenant"], "acme");
        assert_eq!(j["usage"]["calls"], 1);
        assert_eq!(j["usage"]["billable_micros"], 1_000_000);
        assert_eq!(j["usage"]["input_tokens"], 1_000_000);
    }

    #[tokio::test]
    async fn upstream_failure_is_not_a_success_and_records_nothing() {
        let up = FakeUpstream::failing();
        let g = gw(up.clone(), false);
        let resp = g.handle(chat_req(&[])).await;
        assert_ne!(resp.status, StatusCode::OK);
        assert_eq!(g.store.lock().unwrap().recorded_rows(), 0);
        assert_eq!(up.calls(), 1);
    }

    #[tokio::test]
    async fn a_bearer_token_from_the_accounts_file_authenticates_the_call() {
        let accounts = Arc::new(
            crate::accounts::StaticAccounts::from_json(
                r#"{"accounts":[{"token":"tok-1","tenant":"acme","user":"alice","agent":"intent-1",
                     "roles":["chat:invoke","usage:read"]}]}"#,
            )
            .unwrap(),
        );
        let up = FakeUpstream::new(1_000_000, 0);
        let g = Arc::new(Gateway {
            card: card(),
            rows: vec![ModelRow::new("m", "chat", 0, None)],
            policy: policy(),
            upstream: up.clone() as Arc<dyn Upstream>,
            local_upstream: None,
            accounts,
            store: Mutex::new(MeteringStore::default()),
            allow_byok: false,
            allow_byo_inference: false,
        });
        let ok = g
            .handle(chat_req(&[("authorization", "Bearer tok-1")]))
            .await;
        assert_eq!(ok.status, StatusCode::OK);
        assert_eq!(body_json(&ok)["conduit"]["billable_micros"], 1_000_000);

        // The same request with a wrong token, and with no token at all.
        for headers in [
            vec![("x-request-id", "req-1"), ("authorization", "Bearer wrong")],
            vec![("x-request-id", "req-1")],
            vec![("x-request-id", "req-1"), ("authorization", "Basic dXNlcjpwYXNz")],
        ] {
            let resp = g
                .handle(post(
                    "/v1/chat/completions",
                    r#"{"model":"m","messages":[]}"#,
                    &headers,
                ))
                .await;
            assert_eq!(resp.status, StatusCode::UNAUTHORIZED, "{headers:?}");
            assert_eq!(body_json(&resp)["error"]["code"], "unauthenticated");
        }
    }

    #[tokio::test]
    async fn a_local_model_goes_to_the_local_upstream_and_costs_us_nothing() {
        // Two upstreams: the rented provider must never be called for a local
        // model, and the local one must never be used for a rented model.
        let remote = FakeUpstream::new(1, 1);
        let local = FakeUpstream::new(1_000_000, 1_000_000);
        let mut card = card();
        card = card.with(
            "modelfold-local",
            crate::meter::Rate {
                input_micros_per_mtok: 50_000,
                output_micros_per_mtok: 80_000,
                provider_input_micros_per_mtok: 0,
                provider_output_micros_per_mtok: 0,
            },
        );
        let g = Arc::new(Gateway {
            card,
            rows: vec![
                ModelRow::new("m", "chat", 0, None),
                ModelRow::local("modelfold-local", "chat"),
            ],
            policy: policy(),
            upstream: remote.clone() as Arc<dyn Upstream>,
            local_upstream: Some(local.clone() as Arc<dyn Upstream>),
            accounts: Arc::new(FixedAccounts(Some((scope(), RequestAttrs::default())))),
            store: Mutex::new(MeteringStore::default()),
            allow_byok: false,
            allow_byo_inference: false,
        });

        let resp = g
            .handle(post(
                "/v1/chat/completions",
                r#"{"model":"modelfold-local","messages":[{"role":"user","content":"hi"}]}"#,
                &[("x-request-id", "local-1")],
            ))
            .await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(local.calls(), 1, "our own stack served it");
        assert_eq!(remote.calls(), 0, "no rented provider was touched");
        // 1M in at $0.05 + 1M out at $0.08 = 130_000 micros, all margin.
        let j = body_json(&resp);
        assert_eq!(j["conduit"]["billable_micros"], 130_000);
        let t = g.store.lock().unwrap().for_tenant("acme");
        assert_eq!(t.billable_micros, 130_000);
        assert_eq!(t.cost_micros, 0, "nothing is owed to a provider");
        assert_eq!(t.margin_micros, 130_000, "the whole line is ours");

        // And a rented model still goes the other way.
        let resp = g.handle(chat_req(&[])).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(remote.calls(), 1);
        assert_eq!(local.calls(), 1);
    }

    #[tokio::test]
    async fn a_local_model_with_no_local_upstream_is_refused() {
        let remote = FakeUpstream::new(1, 1);
        let mut card = card();
        card = card.with(
            "modelfold-local",
            crate::meter::Rate {
                input_micros_per_mtok: 50_000,
                output_micros_per_mtok: 80_000,
                provider_input_micros_per_mtok: 0,
                provider_output_micros_per_mtok: 0,
            },
        );
        let g = Arc::new(Gateway {
            card,
            rows: vec![ModelRow::local("modelfold-local", "chat")],
            policy: policy(),
            upstream: remote.clone() as Arc<dyn Upstream>,
            local_upstream: None,
            accounts: Arc::new(FixedAccounts(Some((scope(), RequestAttrs::default())))),
            store: Mutex::new(MeteringStore::default()),
            allow_byok: false,
            allow_byo_inference: false,
        });
        let resp = g
            .handle(post(
                "/v1/chat/completions",
                r#"{"model":"modelfold-local","messages":[]}"#,
                &[("x-request-id", "local-2")],
            ))
            .await;
        assert_eq!(resp.status, StatusCode::FORBIDDEN);
        assert_eq!(
            body_json(&resp)["error"]["code"],
            "local_inference_not_configured"
        );
        assert_eq!(remote.calls(), 0, "it must not fall back to a paid provider");
        assert_eq!(g.store.lock().unwrap().recorded_rows(), 0);
    }

    #[tokio::test]
    async fn the_servelet_router_dispatches_both_routes() {
        let g = gw(FakeUpstream::new(1_000_000, 0), false);
        let router = g.router();
        // Through servelet's own router, not the handler directly.
        let resp = router.handle(chat_req(&[])).await;
        assert_eq!(resp.status, StatusCode::OK);
        let mut req = Request::new(Method::GET, "/v1/usage".parse::<Uri>().unwrap());
        req.headers.insert(
            HeaderName::from_static("x-request-id"),
            CoreHeaderValue::from_static("u2"),
        );
        let resp = router.handle(req).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(body_json(&resp)["usage"]["calls"], 1);
        // An unknown path falls through to the router's own 404.
        let resp = router.handle(Request::new(Method::GET, "/nope".parse::<Uri>().unwrap())).await;
        assert_eq!(resp.status, StatusCode::NOT_FOUND);
    }
}
