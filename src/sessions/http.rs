//! The HTTP service: the same queries as the MCP tools as JSON routes the GUI and saas-api call.
//!
//! ```text
//! GET  /health                           no auth
//! GET  /v1/sessions                      ?limit&project&source&since&org&fleet&device&key_id
//! GET  /v1/sessions/{id}
//! GET  /v1/sessions/{id}/checkpoints
//! GET  /v1/timeline                      sessions grouped by day
//! GET  /v1/usage                         ?group_by=day|model|source|project|org|fleet|device|key_id
//! GET  /v1/events/summary                ?group_by=key_id|org|fleet|device|project|agent|name|tool|model|day
//! POST /v1/ingest                        body: telos.session.v1 JSONL; ?org&fleet&device&key_id&project
//! POST /v1/events                        body: a JSON array or NDJSON of events
//! GET  /v1/worktrees?repo=               worktrunk list (read only; mutations are MCP-only, off by default)
//! ```
//!
//! Auth is one bearer token (`CONDUIT_SESSIONS_TOKEN`, put in the child's environment by the stack from a
//! generated slot). A server with no token does not start: there is no unauthenticated mode, because the
//! record holds who ran what where. The token is compared in constant time and never logged.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};

use super::events;
use super::fold::Attrs;
use super::query::{self, Filter};
use super::store::SessionStore;
use super::worktree::Worktrunk;

#[derive(Clone)]
pub struct App {
    store: Arc<Mutex<SessionStore>>,
    token: Arc<String>,
    wt: Arc<Worktrunk>,
}

type Q = Query<BTreeMap<String, String>>;

fn err(code: StatusCode, msg: impl Into<String>) -> Response {
    (code, Json(json!({ "error": msg.into() }))).into_response()
}

fn filter(q: &BTreeMap<String, String>) -> Filter {
    let g = |k: &str| q.get(k).filter(|v| !v.is_empty()).cloned();
    Filter {
        project: g("project"),
        source: g("source"),
        since: g("since"),
        org: g("org"),
        fleet: g("fleet"),
        device: g("device"),
        key_id: g("key_id"),
    }
}

fn limit(q: &BTreeMap<String, String>) -> Result<usize, Box<Response>> {
    match q.get("limit") {
        None => Ok(50),
        Some(v) => v
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=500).contains(n))
            .ok_or_else(|| {
                Box::new(err(
                    StatusCode::BAD_REQUEST,
                    "limit must be an integer from 1 to 500",
                ))
            }),
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut d = (a.len() ^ b.len()) as u8;
    for i in 0..a.len().max(b.len()) {
        d |= a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0);
    }
    d == 0
}

async fn auth(State(app): State<App>, req: Request, next: Next) -> Response {
    if req.uri().path() == "/health" {
        return next.run(req).await;
    }
    let ok = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|t| ct_eq(t.as_bytes(), app.token.as_bytes()));
    if ok {
        next.run(req).await
    } else {
        err(StatusCode::UNAUTHORIZED, "a bearer token is required")
    }
}

fn read<T>(app: &App, f: impl FnOnce(&super::store::State) -> T) -> Result<T, Box<Response>> {
    let mut s = app.store.lock().map_err(|_| {
        Box::new(err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "store lock poisoned",
        ))
    })?;
    s.refresh().map_err(|e| {
        Box::new(err(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("store: {e}"),
        ))
    })?;
    Ok(f(s.state()))
}

async fn sessions(State(app): State<App>, Query(q): Q) -> Response {
    let n = match limit(&q) {
        Ok(n) => n,
        Err(r) => return *r,
    };
    match read(&app, |st| query::list(st, &filter(&q), n)) {
        Ok(v) => Json(v).into_response(),
        Err(r) => *r,
    }
}

async fn timeline(State(app): State<App>, Query(q): Q) -> Response {
    let n = match limit(&q) {
        Ok(n) => n,
        Err(r) => return *r,
    };
    match read(&app, |st| query::timeline(st, &filter(&q), n)) {
        Ok(v) => Json(v).into_response(),
        Err(r) => *r,
    }
}

async fn session(State(app): State<App>, Path(id): Path<String>) -> Response {
    match read(&app, |st| query::get(st, &id)) {
        Ok(Some(v)) => Json(v).into_response(),
        Ok(None) => err(StatusCode::NOT_FOUND, "no such session"),
        Err(r) => *r,
    }
}

async fn checkpoints(State(app): State<App>, Path(id): Path<String>) -> Response {
    match read(&app, |st| query::checkpoints(st, &id)) {
        Ok(Some(v)) => Json(v).into_response(),
        Ok(None) => err(StatusCode::NOT_FOUND, "no such session"),
        Err(r) => *r,
    }
}

async fn usage(State(app): State<App>, Query(q): Q) -> Response {
    let g = q.get("group_by").cloned().unwrap_or_else(|| "day".into());
    match read(&app, |st| query::usage_summary(st, &filter(&q), &g)) {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err(e)) => err(StatusCode::BAD_REQUEST, e),
        Err(r) => *r,
    }
}

async fn events_summary(State(app): State<App>, Query(q): Q) -> Response {
    let g = q.get("group_by").cloned().unwrap_or_else(|| "day".into());
    match read(&app, |st| query::events_summary(st, &filter(&q), &g)) {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err(e)) => err(StatusCode::BAD_REQUEST, e),
        Err(r) => *r,
    }
}

async fn ingest(State(app): State<App>, Query(q): Q, body: String) -> Response {
    let g = |k: &str| q.get(k).cloned().unwrap_or_default();
    let attrs = Attrs {
        org: g("org"),
        fleet: g("fleet"),
        device: g("device"),
        key_id: g("key_id"),
        project: g("project"),
    };
    // The tags go through the same check as event tags: an identifier, never a secret.
    for (k, v) in [
        ("org", &attrs.org),
        ("fleet", &attrs.fleet),
        ("device", &attrs.device),
        ("key_id", &attrs.key_id),
        ("project", &attrs.project),
    ] {
        if v.chars().count() > 200 || crate::privacy::redact_text(v) != *v {
            return err(
                StatusCode::BAD_REQUEST,
                format!("{k} looks like a secret or is too long; send an identifier"),
            );
        }
    }
    let mut s = match app.store.lock() {
        Ok(s) => s,
        Err(_) => return err(StatusCode::INTERNAL_SERVER_ERROR, "store lock poisoned"),
    };
    match super::ingest(&mut s, &body, None, &attrs) {
        Ok(rep) => Json(rep).into_response(),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, format!("ingest: {e}")),
    }
}

async fn post_events(State(app): State<App>, body: String) -> Response {
    let t = body.trim_start();
    let raw: Vec<Result<events::Event, String>> = if t.starts_with('[') {
        match serde_json::from_str::<Vec<events::Event>>(t) {
            Ok(v) => v.into_iter().map(Ok).collect(),
            Err(e) => {
                return err(
                    StatusCode::BAD_REQUEST,
                    format!("not a JSON array of events: {e}"),
                )
            }
        }
    } else {
        t.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).map_err(|e| e.to_string()))
            .collect()
    };
    let mut s = match app.store.lock() {
        Ok(s) => s,
        Err(_) => return err(StatusCode::INTERNAL_SERVER_ERROR, "store lock poisoned"),
    };
    let (mut accepted, mut rejected) = (0u64, Vec::new());
    for (i, r) in raw.into_iter().enumerate() {
        match r.and_then(events::check) {
            Ok(e) => match s.put_event(e) {
                Ok(()) => accepted += 1,
                Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, format!("store: {e}")),
            },
            Err(e) => rejected.push(json!({ "index": i, "error": e })),
        }
    }
    Json(json!({ "accepted": accepted, "rejected": rejected })).into_response()
}

async fn worktrees(State(app): State<App>, Query(q): Q) -> Response {
    let Some(repo) = q.get("repo") else {
        return err(StatusCode::BAD_REQUEST, "repo is required");
    };
    let wt = app.wt.clone();
    let repo = repo.clone();
    match tokio::task::spawn_blocking(move || wt.list(&repo)).await {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err(e)) => err(StatusCode::BAD_REQUEST, e),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn health() -> Json<Value> {
    Json(json!({ "ok": true, "service": "conduit-sessions" }))
}

pub fn router(store: SessionStore, token: String) -> Result<Router, String> {
    if token.trim().len() < 16 {
        return Err("CONDUIT_SESSIONS_TOKEN must be set and at least 16 characters; there is no unauthenticated mode".into());
    }
    let app = App {
        store: Arc::new(Mutex::new(store)),
        token: Arc::new(token),
        wt: Arc::new(Worktrunk::from_env()),
    };
    Ok(Router::new()
        .route("/health", get(health))
        .route("/v1/sessions", get(sessions))
        .route("/v1/sessions/{id}", get(session))
        .route("/v1/sessions/{id}/checkpoints", get(checkpoints))
        .route("/v1/timeline", get(timeline))
        .route("/v1/usage", get(usage))
        .route("/v1/events/summary", get(events_summary))
        .route("/v1/events", post(post_events))
        .route("/v1/ingest", post(ingest))
        .route("/v1/worktrees", get(worktrees))
        .layer(DefaultBodyLimit::max(128 * 1024 * 1024))
        .layer(middleware::from_fn_with_state(app.clone(), auth))
        .with_state(app))
}
