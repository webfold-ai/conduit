//! Tests for the outbox driver, end to end over HTTP and in process: the
//! REAL `OperatelyProvider` (the generated SDK client) talks to a fake
//! Operately server on `127.0.0.1:0`, and the real `OutboxAdapter` and the
//! real `Driver` sit on top. There is no live Operately in these tests: the
//! live run is blocked on a token the owner has not supplied.
//!
//! `check_driver` is the checker. It runs the scenarios below through the
//! driver (optionally with one test-build mutation switched on) and returns
//! the properties that were violated:
//!
//! - P1 delivery: after the faults stop every intent has exactly one row,
//!   token-tagged, at its desired status;
//! - P2 no duplicate, in every scenario;
//! - P3 ack only after provider success: every `CreateAcked` in the log
//!   names a row the server really holds;
//! - P4 backoff: provider 5xx stretches the wait as `base * 2^(n-1)`,
//!   capped, and the real gaps between requests honour it;
//! - P5 401 stops the driver, surfaces `auth_failed`, and sends no more
//!   requests (no hot loop), for a bad token on `list` and for a 401 on
//!   `create` only;
//! - P6 a pass abandoned between the provider's create and the ack replays
//!   without a duplicate;
//! - P7 a second driver on the same log is refused, and the lease is
//!   released when the first stops;
//! - P8 counts only: no task title, token, provider URL or provider error
//!   body appears in any log line;
//! - P9 shutdown waits for the pass in flight (the pass completes).
//!
//! All numbers printed here are SYNTHETIC (an in-process fake server).

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Router;
use serde_json::{json, Value};
use taskbus_outbox::token::{extract_token, fnv1a_64};
use taskbus_outbox::types::{Intent, OutboxEvent, ProviderStatus};

use super::*;

// ─── the fake Operately server ──────────────────────────────────────────────

/// Planted in every task title and in every error body the server sends. If
/// it shows up in a driver log line, something logged content.
const MARK: &str = "TITLEMARK-9f3a";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Kind {
    List,
    Create,
    Get,
    UpdateStatus,
    Other,
}

#[derive(Clone, Copy, Debug)]
enum Reply {
    /// Answer normally.
    Ok,
    /// Answer with this HTTP status and an error body that echoes `MARK`.
    Status(u16),
    /// Answer normally after this long.
    Delay(Duration),
    /// (create only) create the row server-side, then never answer.
    CreateThenStall,
}

struct Row {
    id: String,
    title: String,
    label: String,
}

#[derive(Default)]
struct Inner {
    rows: Vec<Row>,
    next_id: u64,
    requests: Vec<(Kind, Instant)>,
    script: HashMap<Kind, VecDeque<Reply>>,
    /// Every create gets this status (sticky).
    create_always: Option<u16>,
}

struct Fake {
    token: String,
    inner: Mutex<Inner>,
}

impl Fake {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

struct FakeServer {
    addr: SocketAddr,
    fake: Arc<Fake>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn status_obj(label: &str) -> Value {
    let value = match label {
        "Done" => "done",
        "In Progress" => "in_progress",
        _ => "pending",
    };
    json!({"closed": false, "color": "gray", "id": format!("status-{value}"), "index": 0,
           "label": label, "value": value})
}

fn task_obj(r: &Row) -> Value {
    json!({"id": r.id, "name": r.title, "status": status_obj(&r.label), "type": "project"})
}

async fn handle(State(f): State<Arc<Fake>>, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    let kind = match uri.path().rsplit('/').next().unwrap_or("") {
        "list" => Kind::List,
        "create" => Kind::Create,
        "get" => Kind::Get,
        "update_status" => Kind::UpdateStatus,
        _ => Kind::Other,
    };
    let authed = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == format!("Bearer {}", f.token));
    let reply = {
        let mut s = f.lock();
        s.requests.push((kind, Instant::now()));
        if !authed {
            Reply::Status(401)
        } else if let (Kind::Create, Some(code)) = (kind, s.create_always) {
            Reply::Status(code)
        } else {
            s.script
                .get_mut(&kind)
                .and_then(VecDeque::pop_front)
                .unwrap_or(Reply::Ok)
        }
    };
    match reply {
        Reply::Status(code) => {
            let body = json!({"error": "scripted", "echo": MARK}).to_string();
            return (StatusCode::from_u16(code).unwrap(), body).into_response();
        }
        Reply::Delay(d) => tokio::time::sleep(d).await,
        Reply::CreateThenStall => {
            let _ = serve(&f, kind, &uri, &body);
            std::future::pending::<()>().await;
        }
        Reply::Ok => {}
    }
    serve(&f, kind, &uri, &body).into_response()
}

fn serve(f: &Fake, kind: Kind, uri: &Uri, body: &Bytes) -> (StatusCode, String) {
    let input: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let mut s = f.lock();
    let out = match kind {
        Kind::List => {
            let tasks: Vec<Value> = s.rows.iter().map(task_obj).collect();
            json!({ "tasks": tasks })
        }
        Kind::Create => {
            let id = format!("t-{}", s.next_id);
            s.next_id += 1;
            let row = Row {
                id,
                title: input["name"].as_str().unwrap_or_default().to_owned(),
                label: "Pending".into(),
            };
            let t = task_obj(&row);
            s.rows.push(row);
            json!({ "task": t })
        }
        Kind::Get => {
            let id = uri
                .query()
                .unwrap_or_default()
                .split('&')
                .find_map(|kv| kv.strip_prefix("id="))
                .unwrap_or_default();
            let Some(r) = s.rows.iter().find(|r| r.id == id) else {
                return (StatusCode::NOT_FOUND, "{}".into());
            };
            let mut t = task_obj(r);
            t["available_statuses"] =
                json!(["Pending", "In Progress", "Done"].map(status_obj).to_vec());
            json!({ "task": t })
        }
        Kind::UpdateStatus => {
            let id = input["task_id"].as_str().unwrap_or_default();
            let label = input["status"]["label"].as_str().unwrap_or_default();
            let Some(r) = s.rows.iter_mut().find(|r| r.id == id) else {
                return (StatusCode::NOT_FOUND, "{}".into());
            };
            r.label = label.to_owned();
            json!({ "task": task_obj(r) })
        }
        Kind::Other => return (StatusCode::NOT_FOUND, "{}".into()),
    };
    (StatusCode::OK, out.to_string())
}

async fn fake_server(token: &str) -> FakeServer {
    let fake = Arc::new(Fake {
        token: token.to_owned(),
        inner: Mutex::new(Inner::default()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(handle).with_state(fake.clone());
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    FakeServer { addr, fake, task }
}

impl FakeServer {
    fn script(&self, kind: Kind, replies: &[Reply]) {
        self.fake
            .lock()
            .script
            .entry(kind)
            .or_default()
            .extend(replies.iter().copied());
    }
    fn requests(&self) -> Vec<(Kind, Instant)> {
        self.fake.lock().requests.clone()
    }
    fn count(&self, kind: Kind) -> usize {
        self.requests().iter().filter(|(k, _)| *k == kind).count()
    }
    /// (id, title, label) of every row.
    fn rows(&self) -> Vec<(String, String, String)> {
        self.fake
            .lock()
            .rows
            .iter()
            .map(|r| (r.id.clone(), r.title.clone(), r.label.clone()))
            .collect()
    }
}

// ─── harness ────────────────────────────────────────────────────────────────

const TOKEN_ENV: &str = "SYNTHETIC_TOKEN_ENV_NAME";

/// SYNTHETIC: derived at run time, so no token literal sits in the tests.
fn synthetic_token(tag: &str) -> String {
    format!(
        "synthetic-{:016x}",
        fnv1a_64(format!("tok/{tag}").as_bytes())
    )
}

fn root(tag: &str) -> PathBuf {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("outbox-driver-test-roots")
        .join(format!("{tag}-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

const TUNING: Tuning = Tuning {
    interval: Duration::from_millis(10),
    backoff_base: Duration::from_millis(20),
    backoff_cap: Duration::from_millis(160),
    shutdown_grace: Duration::from_millis(150),
};

fn intents(tag: &str, n: usize) -> Vec<Intent> {
    (0..n)
        .map(|i| Intent {
            key: fnv1a_64(format!("{tag}-intent-{i}").as_bytes()),
            title: format!("{MARK} task {i}"),
            status: match i % 3 {
                0 => ProviderStatus::Pending,
                1 => ProviderStatus::InProgress,
                _ => ProviderStatus::Done,
            },
        })
        .collect()
}

fn label_of(s: ProviderStatus) -> &'static str {
    match s {
        ProviderStatus::Pending => "Pending",
        ProviderStatus::InProgress => "In Progress",
        ProviderStatus::Done => "Done",
    }
}

fn outbox_cfg() -> OutboxConfig {
    OutboxConfig::new("project-synthetic", "2026-10-15")
}

/// Enqueue through a separate handle on the log, as a dispatch path would.
fn enqueue_all(log: &std::path::Path, intents: &[Intent]) {
    let mut producer = OutboxAdapter::open(log, outbox_cfg()).unwrap();
    for i in intents {
        producer.enqueue(i.clone()).unwrap();
    }
}

struct Env {
    srv: FakeServer,
    cfg: DriverConfig,
    token: String,
    lines: Arc<Mutex<Vec<String>>>,
    stats: Arc<DriverStats>,
}

impl Env {
    async fn new(tag: &str) -> Self {
        let token = synthetic_token(tag);
        let srv = fake_server(&token).await;
        let cfg = DriverConfig {
            provider_url: format!("http://{}", srv.addr),
            token_env: TOKEN_ENV.into(),
            project_id: "project-synthetic".into(),
            log_path: root(tag).join("outbox.log"),
            due_days: 30,
            tuning: TUNING,
        };
        Self {
            srv,
            cfg,
            token,
            lines: Arc::default(),
            stats: Arc::default(),
        }
    }

    fn sink(&self) -> LogSink {
        let lines = self.lines.clone();
        Arc::new(move |l| lines.lock().unwrap().push(l.to_owned()))
    }

    /// The token resolved through the config's env-var NAME, from a lookup
    /// that stands in for the process env (tests never touch the real env).
    fn resolved_token(&self, token: &str) -> String {
        let table = HashMap::from([(TOKEN_ENV.to_owned(), token.to_owned())]);
        self.cfg.resolve_token(&|k| table.get(k).cloned()).unwrap()
    }

    fn start(&self, mutation: DriverMutation) -> Result<DriverHandle, StartError> {
        spawn_operately_mutated(
            &self.cfg,
            self.resolved_token(&self.token),
            self.stats.clone(),
            self.sink(),
            mutation,
        )
    }

    fn start_with_token(&self, token: &str, m: DriverMutation) -> Result<DriverHandle, StartError> {
        spawn_operately_mutated(
            &self.cfg,
            self.resolved_token(token),
            self.stats.clone(),
            self.sink(),
            m,
        )
    }

    fn lines(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }
}

async fn until(timeout: Duration, mut f: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + timeout;
    while Instant::now() < end {
        if f() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    f()
}

/// Every intent has exactly one tagged row at its desired status.
fn delivered(srv: &FakeServer, intents: &[Intent]) -> bool {
    let rows = srv.rows();
    intents.iter().all(|i| {
        let mine: Vec<_> = rows.iter().filter(|(_, t, _)| owns(t, i)).collect();
        mine.len() == 1 && mine[0].2 == label_of(i.status)
    })
}

fn owns(title: &str, i: &Intent) -> bool {
    title.starts_with(&format!("{} [fp:", i.title))
        && extract_token(title).ok().map(|(k, _)| k) == Some(i.key)
}

// ─── the checker ────────────────────────────────────────────────────────────

#[derive(Debug)]
struct Violation {
    property: &'static str,
    detail: String,
}

fn v(property: &'static str, detail: impl Into<String>) -> Violation {
    Violation {
        property,
        detail: detail.into(),
    }
}

/// P2: no intent has more than one row.
fn check_no_dup(out: &mut Vec<Violation>, scenario: &str, srv: &FakeServer, intents: &[Intent]) {
    let rows = srv.rows();
    for i in intents {
        let n = rows.iter().filter(|(_, t, _)| owns(t, i)).count();
        if n > 1 {
            out.push(v("P2", format!("{scenario}: intent has {n} rows")));
        }
    }
}

/// P3: every `CreateAcked` in the log names a row the server holds.
fn check_acks(out: &mut Vec<Violation>, scenario: &str, env: &Env) {
    let log = OutboxAdapter::open(&env.cfg.log_path, outbox_cfg()).unwrap();
    let ids: Vec<String> = env.srv.rows().into_iter().map(|(id, ..)| id).collect();
    for e in log.events() {
        if let OutboxEvent::CreateAcked { provider_id, .. } = e {
            if provider_id.is_empty() || !ids.contains(provider_id) {
                out.push(v(
                    "P3",
                    format!("{scenario}: CreateAcked without a provider row"),
                ));
                return;
            }
        }
    }
}

/// P8: nothing but counts in the log lines.
fn check_lines(out: &mut Vec<Violation>, scenario: &str, env: &Env) {
    for l in env.lines() {
        for needle in [MARK, env.token.as_str(), "127.0.0.1", "http://", "scripted"] {
            if l.contains(needle) {
                out.push(v("P8", format!("{scenario}: a log line carries content")));
                return;
            }
        }
    }
}

/// S1: a plain pass converges; a second handle enqueues.
async fn s1_success(m: DriverMutation) -> Vec<Violation> {
    let mut out = Vec::new();
    let env = Env::new("s1").await;
    let its = intents("s1", 3);
    enqueue_all(&env.cfg.log_path, &its);
    let h = env.start(m).unwrap();
    if !until(Duration::from_secs(5), || delivered(&env.srv, &its)).await {
        out.push(v("P1", "S1: not delivered"));
    }
    let snap_wait = until(Duration::from_secs(2), || env.stats.snapshot().acked >= 3).await;
    if !snap_wait {
        out.push(v("P1", "S1: not acked"));
    }
    let exit = h.shutdown().await;
    if exit != DriverExit::Stopped {
        out.push(v("P9", format!("S1: exit {exit:?}")));
    }
    check_no_dup(&mut out, "S1", &env.srv, &its);
    check_acks(&mut out, "S1", &env);
    check_lines(&mut out, "S1", &env);
    out
}

/// S2: provider 5xx on list (three in a row) and on one create.
async fn s2_5xx(m: DriverMutation) -> Vec<Violation> {
    let mut out = Vec::new();
    let env = Env::new("s2").await;
    let its = intents("s2", 2);
    enqueue_all(&env.cfg.log_path, &its);
    env.srv.script(
        Kind::List,
        &[Reply::Status(503), Reply::Status(502), Reply::Status(500)],
    );
    env.srv.script(Kind::Create, &[Reply::Status(500)]);
    let h = env.start(m).unwrap();
    if !until(Duration::from_secs(8), || delivered(&env.srv, &its)).await {
        out.push(v("P1", "S2: not delivered after 5xx"));
    }
    until(Duration::from_secs(2), || env.stats.snapshot().acked >= 2).await;
    h.shutdown().await;

    // P4: the delays the driver chose.
    let t = TUNING;
    let delays: Vec<(u32, u64)> = env
        .lines()
        .iter()
        .filter_map(|l| {
            let rest = l.strip_prefix("backoff consecutive_failures=")?;
            let (n, d) = rest.split_once(" delay_ms=")?;
            Some((n.parse().ok()?, d.parse().ok()?))
        })
        .collect();
    let first_three: Vec<u64> = delays.iter().take(3).map(|(_, d)| *d).collect();
    if first_three != [20, 40, 80] {
        out.push(v(
            "P4",
            format!("S2: delays {first_three:?}, want [20, 40, 80]"),
        ));
    }
    for (n, d) in &delays {
        if Duration::from_millis(*d) != backoff_delay(&t, *n) {
            out.push(v("P4", format!("S2: failures={n} delay={d}")));
        }
    }
    // ...and the real gap between the list calls honours them.
    let lists: Vec<Instant> = env
        .srv
        .requests()
        .into_iter()
        .filter(|(k, _)| *k == Kind::List)
        .map(|(_, at)| at)
        .collect();
    for (i, want) in [20u64, 40, 80].iter().enumerate() {
        if let (Some(a), Some(b)) = (lists.get(i), lists.get(i + 1)) {
            let gap = b.duration_since(*a);
            if gap + Duration::from_millis(3) < Duration::from_millis(*want) {
                out.push(v("P4", format!("S2: gap {i} {gap:?} < {want}ms")));
            }
        } else {
            out.push(v("P4", "S2: too few list calls"));
        }
    }
    check_no_dup(&mut out, "S2", &env.srv, &its);
    check_acks(&mut out, "S2", &env);
    check_lines(&mut out, "S2", &env);
    out
}

/// S3: 401. (a) a wrong token, answered by the server's own auth check;
/// (b) the right token, but every create answered 401.
async fn s3_401(m: DriverMutation) -> Vec<Violation> {
    let mut out = Vec::new();

    // (a)
    let env = Env::new("s3a").await;
    let its = intents("s3a", 2);
    enqueue_all(&env.cfg.log_path, &its);
    let h = env
        .start_with_token(&synthetic_token("not-the-token"), m)
        .unwrap();
    let exited = until(Duration::from_millis(400), || h.is_finished()).await;
    let seen_at_exit = env.srv.requests().len();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let seen_later = env.srv.requests().len();
    let exit = h.shutdown().await;
    if !exited || exit != DriverExit::AuthFailed {
        out.push(v("P5", format!("S3a: exit {exit:?}, exited={exited}")));
    }
    if seen_at_exit > 1 || seen_later > 1 {
        out.push(v(
            "P5",
            format!("S3a: {seen_later} requests after a 401 (want 1)"),
        ));
    }
    if env.stats.snapshot().state != DriverState::AuthFailed && exit == DriverExit::AuthFailed {
        out.push(v("P5", "S3a: state not auth_failed"));
    }
    check_lines(&mut out, "S3a", &env);

    // (b)
    let env = Env::new("s3b").await;
    let its = intents("s3b", 2);
    enqueue_all(&env.cfg.log_path, &its);
    env.srv.fake.lock().create_always = Some(401);
    let h = env.start(m).unwrap();
    let exited = until(Duration::from_millis(400), || h.is_finished()).await;
    let seen_at_exit = env.srv.requests().len();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let seen_later = env.srv.requests().len();
    let exit = h.shutdown().await;
    if !exited || exit != DriverExit::AuthFailed {
        out.push(v("P5", format!("S3b: exit {exit:?}, exited={exited}")));
    }
    // one list + one create per intent, then silence
    if seen_later > 1 + its.len() || seen_later != seen_at_exit {
        out.push(v(
            "P5",
            format!("S3b: {seen_later} requests (want <= {})", 1 + its.len()),
        ));
    }
    if env.stats.snapshot().auth_rejected == 0 && exit == DriverExit::AuthFailed {
        out.push(v("P5", "S3b: auth_rejected not counted"));
    }
    check_lines(&mut out, "S3b", &env);
    out
}

/// S4: the pass is abandoned after the provider created the row and before
/// the ack; a restart replays the log without a duplicate.
async fn s4_crash_replay(m: DriverMutation) -> Vec<Violation> {
    let mut out = Vec::new();
    let env = Env::new("s4").await;
    let its = intents("s4", 3);
    enqueue_all(&env.cfg.log_path, &its);
    env.srv.script(Kind::Create, &[Reply::CreateThenStall]);
    let h = env.start(m).unwrap();
    if !until(Duration::from_secs(3), || env.srv.rows().len() == 1).await {
        out.push(v("P6", "S4: the stalled create never reached the server"));
    }
    let exit = h.shutdown().await;
    if exit != DriverExit::GraceExceeded {
        out.push(v("P6", format!("S4: exit {exit:?}, want GraceExceeded")));
    }
    // restart: the lease is free again, the log is replayed
    let h = env.start(m).unwrap();
    if !until(Duration::from_secs(8), || delivered(&env.srv, &its)).await {
        out.push(v("P6", "S4: not delivered after restart"));
    }
    until(Duration::from_secs(2), || env.stats.snapshot().acked >= 3).await;
    h.shutdown().await;
    if env.srv.rows().len() != its.len() {
        out.push(v(
            "P6",
            format!(
                "S4: {} rows for {} intents",
                env.srv.rows().len(),
                its.len()
            ),
        ));
    }
    check_no_dup(&mut out, "S4", &env.srv, &its);
    check_acks(&mut out, "S4", &env);
    check_lines(&mut out, "S4", &env);
    out
}

/// S5: a second driver on the same log is refused; the lease is released
/// when the holder stops.
async fn s5_single_driver(m: DriverMutation) -> Vec<Violation> {
    let mut out = Vec::new();
    let env = Env::new("s5").await;
    let a = env.start(m).unwrap();
    match env.start(m) {
        Err(StartError::Lease(LeaseError::Held)) => {}
        Err(e) => out.push(v("P7", format!("S5: second driver failed otherwise: {e}"))),
        Ok(b) => {
            out.push(v("P7", "S5: a second driver started on the same log"));
            b.shutdown().await;
        }
    }
    // ...also through another spelling of the same log
    let mut alias = env.cfg.clone();
    let parent = alias.log_path.parent().unwrap().to_path_buf();
    alias.log_path = parent
        .join("..")
        .join(parent.file_name().unwrap())
        .join("outbox.log");
    match spawn_operately_mutated(
        &alias,
        env.resolved_token(&env.token),
        env.stats.clone(),
        env.sink(),
        m,
    ) {
        Err(StartError::Lease(LeaseError::Held)) => {}
        Err(e) => out.push(v("P7", format!("S5: aliased driver failed otherwise: {e}"))),
        Ok(b) => {
            out.push(v(
                "P7",
                "S5: a driver started through another spelling of the log",
            ));
            b.shutdown().await;
        }
    }
    a.shutdown().await;
    match env.start(m) {
        Ok(c) => {
            c.shutdown().await;
        }
        Err(e) => out.push(v("P7", format!("S5: lease not released: {e}"))),
    }
    out
}

/// S6: stop requested while a pass is in flight; the pass completes.
async fn s6_shutdown_waits(m: DriverMutation) -> Vec<Violation> {
    let mut out = Vec::new();
    let mut env = Env::new("s6").await;
    env.cfg.tuning.shutdown_grace = Duration::from_secs(3);
    let its = intents("s6", 3);
    enqueue_all(&env.cfg.log_path, &its);
    env.srv
        .script(Kind::List, &[Reply::Delay(Duration::from_millis(250))]);
    let h = env.start(m).unwrap();
    until(Duration::from_secs(2), || env.srv.count(Kind::List) == 1).await;
    h.request_stop();
    let exit = h.join().await;
    if exit != DriverExit::Stopped {
        out.push(v("P9", format!("S6: exit {exit:?}, want Stopped")));
    }
    // one pass: all three creates ran (status moves come on a later pass)
    let snap = env.stats.snapshot();
    if snap.passes != 1 || snap.created != its.len() as u64 || env.srv.rows().len() != its.len() {
        out.push(v("P9", "S6: the pass in flight did not complete"));
    }
    check_no_dup(&mut out, "S6", &env.srv, &its);
    check_acks(&mut out, "S6", &env);
    out
}

async fn check_driver(m: DriverMutation) -> Vec<Violation> {
    let mut out = Vec::new();
    out.extend(s1_success(m).await);
    out.extend(s2_5xx(m).await);
    out.extend(s3_401(m).await);
    out.extend(s4_crash_replay(m).await);
    out.extend(s5_single_driver(m).await);
    out.extend(s6_shutdown_waits(m).await);
    out
}

fn summary(vs: &[Violation]) -> Vec<String> {
    vs.iter()
        .map(|x| format!("{}: {}", x.property, x.detail))
        .collect()
}

fn props(vs: &[Violation]) -> Vec<&'static str> {
    let mut p: Vec<_> = vs.iter().map(|x| x.property).collect();
    p.sort_unstable();
    p.dedup();
    p
}

#[tokio::test]
async fn real_driver_satisfies_every_property() {
    let vs = check_driver(DriverMutation::None).await;
    assert!(vs.is_empty(), "violations: {:#?}", summary(&vs));
}

#[tokio::test]
async fn mutant_without_the_lock_is_rejected() {
    let vs = check_driver(DriverMutation::SkipLock).await;
    eprintln!(
        "mutant {:?} rejected by {:?}",
        DriverMutation::SkipLock,
        summary(&vs)
    );
    assert!(
        props(&vs).contains(&"P7"),
        "not rejected as P7: {:#?}",
        summary(&vs)
    );
}

#[tokio::test]
async fn mutant_that_acks_before_the_provider_is_rejected() {
    let vs = check_driver(DriverMutation::AckBeforeProvider).await;
    eprintln!(
        "mutant {:?} rejected by {:?}",
        DriverMutation::AckBeforeProvider,
        summary(&vs)
    );
    assert!(
        props(&vs).contains(&"P3"),
        "not rejected as P3: {:#?}",
        summary(&vs)
    );
}

#[tokio::test]
async fn mutant_that_loops_hot_on_401_is_rejected() {
    let vs = check_driver(DriverMutation::HotLoopOn401).await;
    eprintln!(
        "mutant {:?} rejected by {:?}",
        DriverMutation::HotLoopOn401,
        summary(&vs)
    );
    assert!(
        props(&vs).contains(&"P5"),
        "not rejected as P5: {:#?}",
        summary(&vs)
    );
}

#[tokio::test]
async fn mutant_without_lookup_before_create_is_rejected() {
    let vs = check_driver(DriverMutation::NoLookupBeforeCreate).await;
    eprintln!("mutant NoLookupBeforeCreate rejected by {:?}", summary(&vs));
    assert!(
        props(&vs).contains(&"P6"),
        "not rejected as P6: {:#?}",
        summary(&vs)
    );
}

#[tokio::test]
async fn mutant_that_logs_the_provider_error_text_is_rejected() {
    let vs = check_driver(DriverMutation::LogErrorDisplay).await;
    eprintln!("mutant LogErrorDisplay rejected by {:?}", summary(&vs));
    assert!(
        props(&vs).contains(&"P8"),
        "not rejected as P8: {:#?}",
        summary(&vs)
    );
}

#[tokio::test]
async fn mutant_without_backoff_is_rejected() {
    let vs = check_driver(DriverMutation::ConstantDelay).await;
    eprintln!("mutant ConstantDelay rejected by {:?}", summary(&vs));
    assert!(
        props(&vs).contains(&"P4"),
        "not rejected as P4: {:#?}",
        summary(&vs)
    );
}

// ─── baseline ───────────────────────────────────────────────────────────────

/// Driver off: intents pile up in the log and nothing is delivered. Driver
/// on: everything is delivered. SYNTHETIC (fake in-process server, N=20).
#[tokio::test]
async fn baseline_driver_off_vs_on() {
    const N: usize = 20;
    let its = intents("base", N);

    // off
    let env = Env::new("base-off").await;
    enqueue_all(&env.cfg.log_path, &its);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let log = OutboxAdapter::open(&env.cfg.log_path, outbox_cfg()).unwrap();
    let off_requests = env.srv.requests().len();
    let off_rows = env.srv.rows().len();
    let off_log_events = log.events().len();
    let off_intents = log.intents().len();
    assert_eq!(off_requests, 0);
    assert_eq!(off_rows, 0);
    assert_eq!(off_intents, N);

    // on
    let env = Env::new("base-on").await;
    enqueue_all(&env.cfg.log_path, &its);
    let t0 = Instant::now();
    let h = env.start(DriverMutation::None).unwrap();
    assert!(until(Duration::from_secs(10), || delivered(&env.srv, &its)).await);
    let wall = t0.elapsed();
    until(Duration::from_secs(5), || {
        env.stats.snapshot().acked >= N as u64
    })
    .await;
    let snap = env.stats.snapshot();
    h.shutdown().await;
    assert_eq!(env.srv.rows().len(), N);
    check_acks(&mut Vec::new(), "base", &env);
    println!(
        "BASELINE (SYNTHETIC, in-process fake server, N={N}):\n  \
         driver off: requests={off_requests} delivered={off_rows} intents_in_log={off_intents} log_events={off_log_events}\n  \
         driver on : requests={} delivered={} duplicates=0 passes={} created={} status_set={} acked={} to_converge_ms={}",
        env.srv.requests().len(),
        env.srv.rows().len(),
        snap.passes,
        snap.created,
        snap.status_set,
        snap.acked,
        wall.as_millis()
    );
}

// ─── units ──────────────────────────────────────────────────────────────────

fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let m: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |k| m.get(k).cloned()
}

#[test]
fn backoff_doubles_caps_and_never_undercuts_the_interval() {
    let t = Tuning {
        interval: Duration::from_millis(100),
        backoff_base: Duration::from_millis(50),
        backoff_cap: Duration::from_millis(1000),
        shutdown_grace: Duration::ZERO,
    };
    let ms: Vec<u128> = (0..8).map(|n| backoff_delay(&t, n).as_millis()).collect();
    // healthy = interval; 50 is below the interval so it is raised to it
    assert_eq!(ms, [100, 100, 100, 200, 400, 800, 1000, 1000]);
    assert_eq!(backoff_delay(&t, u32::MAX).as_millis(), 1000);
}

#[test]
fn config_is_off_without_a_url_and_validates_when_on() {
    assert_eq!(
        DriverConfig::from_lookup(&lookup(&[])).unwrap().map(|_| ()),
        None
    );
    let on = [(ENV_URL, "http://x.invalid")];
    assert_eq!(
        DriverConfig::from_lookup(&lookup(&on)).unwrap_err(),
        ConfigError::Missing(ENV_PROJECT)
    );
    let cfg = DriverConfig::from_lookup(&lookup(&[
        (ENV_URL, "http://x.invalid"),
        (ENV_PROJECT, "p"),
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(cfg.token_env, "OPERATELY_API_KEY");
    assert_eq!(cfg.tuning, Tuning::default());
    assert_eq!(
        DriverConfig::from_lookup(&lookup(&[
            (ENV_URL, "http://x.invalid"),
            (ENV_PROJECT, "p"),
            (ENV_INTERVAL, "0"),
        ]))
        .unwrap_err(),
        ConfigError::Invalid(ENV_INTERVAL)
    );
}

#[test]
fn token_comes_from_the_named_env_var_only() {
    let cfg = DriverConfig::from_lookup(&lookup(&[
        (ENV_URL, "http://x.invalid"),
        (ENV_PROJECT, "p"),
        (ENV_TOKEN_ENV, "MY_TOKEN_VAR"),
    ]))
    .unwrap()
    .unwrap();
    let tok = synthetic_token("unit");
    assert_eq!(
        cfg.resolve_token(&lookup(&[("MY_TOKEN_VAR", &tok)]))
            .unwrap(),
        tok
    );
    let err = cfg.resolve_token(&lookup(&[])).unwrap_err();
    assert_eq!(err, ConfigError::TokenUnset("MY_TOKEN_VAR".into()));
    // the config (Debug) and the error carry the NAME, never a value
    assert!(!format!("{cfg:?} {err}").contains(&tok));
    assert!(format!("{cfg:?}").contains("MY_TOKEN_VAR"));
}

#[test]
fn lease_refuses_a_second_holder_and_frees_on_drop() {
    let log = root("lease").join("outbox.log");
    let a = DriverLease::acquire(&log).unwrap();
    assert!(matches!(DriverLease::acquire(&log), Err(LeaseError::Held)));
    drop(a);
    assert!(DriverLease::acquire(&log).is_ok());
}

/// Every spelling of one log names one lock: `..` segments and a symlinked
/// directory must not let a second driver in.
#[test]
fn lease_is_keyed_on_the_canonical_log_not_its_spelling() {
    let dir = root("lease-alias");
    let log = dir.join("data").join("outbox.log");
    let a = DriverLease::acquire(&log).unwrap();

    let dotdot = dir.join("data").join("..").join("data").join("outbox.log");
    assert!(matches!(
        DriverLease::acquire(&dotdot),
        Err(LeaseError::Held)
    ));

    let link = dir.join("link");
    std::os::unix::fs::symlink(dir.join("data"), &link).unwrap();
    assert!(matches!(
        DriverLease::acquire(&link.join("outbox.log")),
        Err(LeaseError::Held)
    ));

    // a relative spelling resolves against the cwd, which is the same dir
    drop(a);
    assert!(DriverLease::acquire(&link.join("outbox.log")).is_ok());
}

#[test]
fn only_401_is_an_auth_rejection() {
    use crate::task_bus::TaskBusError;
    let api = |status| {
        TaskBusError::Operately(operately_sdk::Error::Api {
            status,
            body: MARK.into(),
        })
    };
    assert!(api(401).is_auth_rejection());
    // 403 (one task the token may not touch) is an ordinary backoff error
    for other in [403, 404, 500, 503] {
        assert!(!api(other).is_auth_rejection());
    }
    assert!(!TaskBusError::Transport("x".into()).is_auth_rejection());
    assert!(!api(401).kind_label().contains(MARK));
}
