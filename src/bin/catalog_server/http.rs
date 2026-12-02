//! Servelet transport for the catalog daemon. Authorization stays in the handlers.
use super::{error, AppState};
use reqwest::StatusCode;
use serde::de::DeserializeOwned;
use serde_json::Value;
use servelet_core::{Method, Request, Response};
use servelet_router::{PathParams, Router};
use std::future::Future;

pub(super) const DEFAULT_BODY: usize = 2 * 1024 * 1024;
pub(super) const LARGE_BODY: usize = 48 * 1024 * 1024;
pub(super) struct Json<T>(pub T);
type Error = (StatusCode, Json<Value>);

pub(super) trait CatalogReply {
    fn into_response(self) -> Response;
}

impl CatalogReply for Response {
    fn into_response(self) -> Response {
        self
    }
}

impl CatalogReply for StatusCode {
    fn into_response(self) -> Response {
        Response::new(
            servelet_core::StatusCode::from_u16(self.as_u16()).expect("valid HTTP status"),
            Vec::new(),
        )
    }
}

impl CatalogReply for Error {
    fn into_response(self) -> Response {
        let mut response = self.1.into_response();
        response.status =
            servelet_core::StatusCode::from_u16(self.0.as_u16()).expect("valid HTTP status");
        response
    }
}

impl CatalogReply for Json<Value> {
    fn into_response(self) -> Response {
        Response::ok(self.0.to_string().into_bytes())
            .with_header("content-type", "application/json")
    }
}

impl<T: CatalogReply> CatalogReply for Result<T, Error> {
    fn into_response(self) -> Response {
        match self {
            Ok(value) => value.into_response(),
            Err(error) => error.into_response(),
        }
    }
}

pub(super) fn state(req: &Request) -> AppState {
    req.app_data::<AppState>()
        .expect("catalog router state")
        .clone()
}

pub(super) fn query<T: DeserializeOwned>(req: &Request) -> Result<T, Error> {
    let query = req
        .uri
        .path_and_query()
        .split_once('?')
        .map_or("", |(_, q)| q);
    serde_urlencoded::from_str(query).map_err(|_| error(StatusCode::BAD_REQUEST, "invalid query"))
}

pub(super) fn param(req: &Request, key: &str) -> Result<String, Error> {
    let raw = req
        .extensions()
        .get::<PathParams>()
        .and_then(|params| params.get(key))
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "missing path parameter"))?;
    percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .map(|value| value.into_owned())
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid path encoding"))
}

pub(super) fn json<T: DeserializeOwned>(req: &Request, limit: usize) -> Result<T, Error> {
    let media_type = req
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !(media_type == "application/json"
        || media_type.starts_with("application/") && media_type.ends_with("+json"))
    {
        return Err(error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected a JSON content type",
        ));
    }
    if req.body.len() > limit {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request body too large",
        ));
    }
    serde_json::from_slice(&req.body).map_err(|err| {
        let status = if err.is_data() {
            StatusCode::UNPROCESSABLE_ENTITY
        } else {
            StatusCode::BAD_REQUEST
        };
        error(status, "invalid JSON body")
    })
}

#[derive(Default)]
pub(super) struct Routes {
    router: Router,
    // A second method-independent index lets Servelet return Allow on an existing path.
    methods: std::collections::BTreeMap<&'static str, Vec<Method>>,
}
impl Routes {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn route<F, Fut, T>(mut self, method: Method, path: &'static str, f: F) -> Self
    where
        F: Fn(Request) -> Fut + Send + Sync + Copy + 'static,
        Fut: Future<Output = T> + Send + 'static,
        T: CatalogReply,
    {
        let allowed = self.methods.entry(path).or_default();
        allowed.push(method.clone());
        if method == Method::GET {
            allowed.push(Method::HEAD);
            self.router = self
                .router
                .route(Method::HEAD, path, move |req| async move {
                    let result = f(req).await.into_response();
                    let mut head = Response::new(result.status, Vec::new());
                    head.headers = result.headers;
                    if !result.body.is_empty() {
                        head.headers
                            .insert("content-length", result.body.len().to_string());
                    }
                    head
                });
        }
        self.router = self.router.route(method, path, move |req| async move {
            f(req).await.into_response()
        });
        self
    }

    pub(super) fn with_state(self, state: AppState) -> Router {
        let mut allowed = Router::new();
        for (path, methods) in self.methods {
            let value = methods
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            allowed = allowed.route_sync(Method::GET, path, move |_| {
                Response::new(servelet_core::StatusCode::METHOD_NOT_ALLOWED, Vec::new())
                    .with_header("allow", value.clone())
            });
        }
        self.router.with_state(state).fallback(move |mut req| {
            let allowed = allowed.clone();
            req.method = Method::GET;
            async move { allowed.handle(req).await }
        })
    }
}

pub(super) async fn serve(
    listener: tokio::net::TcpListener,
    router: Router,
) -> std::io::Result<()> {
    let limits = servelet_h1::RequestLimits {
        max_body_bytes: LARGE_BODY,
        ..Default::default()
    };
    loop {
        let (socket, peer) = listener.accept().await?;
        tokio::spawn(servelet_h1::serve_connection_with_limits(
            socket,
            router.clone(),
            Some(peer),
            limits,
        ));
    }
}
