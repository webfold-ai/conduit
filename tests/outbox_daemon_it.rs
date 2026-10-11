//! The outbox driver inside the real daemon.
//!
//! Spawns the compiled `catalog_server` binary (the long-running conduit
//! daemon) with the driver configured through env, points it at an in-process
//! fake Operately server, and checks over the daemon's own `/metrics`:
//!
//! - intents enqueued through a separate handle on the log are delivered
//!   (the driver is wired, `run_once` is called by the daemon);
//! - a second daemon on the same outbox log keeps serving but refuses to
//!   drive it (`state: refused`);
//! - a daemon with the driver not configured reports `disabled` and never
//!   touches the provider (the baseline: nothing is delivered);
//! - SIGTERM shuts the daemon down cleanly and the driver reports `Stopped`;
//! - nothing but counts reaches the daemon's output.
//!
//! No live Operately: the token and the server are SYNTHETIC.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Router;
use conduit::task_bus_outbox::{OutboxAdapter, OutboxConfig};
use serde_json::{json, Value};
use taskbus_outbox::token::fnv1a_64;
use taskbus_outbox::types::{Intent, ProviderStatus};

const MARK: &str = "TITLEMARK-daemon-77c1";
const TOKEN_VAR: &str = "SYNTHETIC_OUTBOX_TOKEN_VAR";

#[derive(Default)]
struct Fake {
    token: String,
    rows: Mutex<Vec<(String, String)>>,
    requests: Mutex<usize>,
}

async fn handle(State(f): State<Arc<Fake>>, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    *f.requests.lock().unwrap() += 1;
    let ok = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == format!("Bearer {}", f.token));
    if !ok {
        return (StatusCode::UNAUTHORIZED, json!({"echo": MARK}).to_string()).into_response();
    }
    let task = |id: &str, name: &str| {
        json!({"id": id, "name": name, "type": "project",
               "status": {"closed": false, "color": "gray", "id": "s", "index": 0,
                          "label": "Pending", "value": "pending"}})
    };
    let mut rows = f.rows.lock().unwrap();
    let out = match uri.path().rsplit('/').next().unwrap_or("") {
        "list" => {
            json!({"tasks": rows.iter().map(|(i, t)| task(i, t)).collect::<Vec<_>>()})
        }
        "create" => {
            let input: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let id = format!("t-{}", rows.len());
            let name = input["name"].as_str().unwrap_or_default().to_owned();
            let t = task(&id, &name);
            rows.push((id, name));
            json!({ "task": t })
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (StatusCode::OK, out.to_string()).into_response()
}

async fn fake(token: &str) -> (SocketAddr, Arc<Fake>, tokio::task::JoinHandle<()>) {
    let f = Arc::new(Fake {
        token: token.to_owned(),
        ..Fake::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(handle).with_state(f.clone());
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, f, task)
}

/// A daemon process, killed on drop so a failed assertion leaves nothing behind.
struct Daemon {
    child: Option<Child>,
    port: u16,
    admin: String,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(c) = self.child.as_mut() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn root(tag: &str) -> PathBuf {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("outbox-daemon-it")
        .join(format!("{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

impl Daemon {
    /// `outbox` = (provider url, token, log path) to enable the driver.
    fn spawn(dir: &PathBuf, outbox: Option<(&str, &str, &PathBuf)>) -> Self {
        let port = free_port();
        let admin = format!(
            "synthetic-admin-{:x}",
            fnv1a_64(dir.to_string_lossy().as_bytes())
        );
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_catalog_server"));
        cmd.env_clear()
            .current_dir(dir)
            .env("CONDUIT_SERVICE_TOKEN", "synthetic-service")
            .env("CONDUIT_ADMIN_TOKEN", &admin)
            .env("CONDUIT_BIND", format!("127.0.0.1:{port}"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some((url, token, log)) = outbox {
            cmd.env("CONDUIT_OUTBOX_PROVIDER_URL", url)
                .env("CONDUIT_OUTBOX_PROJECT_ID", "project-synthetic")
                .env("CONDUIT_OUTBOX_TOKEN_ENV", TOKEN_VAR)
                .env(TOKEN_VAR, token)
                .env("CONDUIT_OUTBOX_LOG", log)
                .env("CONDUIT_OUTBOX_INTERVAL_MS", "50")
                .env("CONDUIT_OUTBOX_SHUTDOWN_GRACE_MS", "2000");
        }
        Self {
            child: Some(cmd.spawn().expect("spawn catalog_server")),
            port,
            admin,
        }
    }

    async fn metrics(&self) -> Option<Value> {
        let r = reqwest::Client::new()
            .get(format!("http://127.0.0.1:{}/metrics", self.port))
            .bearer_auth(&self.admin)
            .send()
            .await
            .ok()?;
        r.json().await.ok()
    }

    async fn driver(&self) -> Option<Value> {
        self.metrics().await.map(|m| m["outbox_driver"].clone())
    }

    /// SIGTERM, wait for exit, return (success, stderr).
    fn terminate(mut self) -> (bool, String) {
        let mut child = self.child.take().unwrap();
        let _ = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status();
        let end = Instant::now() + Duration::from_secs(15);
        let status = loop {
            if let Some(s) = child.try_wait().unwrap() {
                break Some(s);
            }
            if Instant::now() > end {
                let _ = child.kill();
                break None;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        let out = child.wait_with_output().unwrap();
        (
            status.is_some_and(|s| s.success()),
            format!(
                "{}{}",
                String::from_utf8_lossy(&out.stderr),
                String::from_utf8_lossy(&out.stdout)
            ),
        )
    }
}

async fn until<F, Fut>(timeout: Duration, mut f: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let end = Instant::now() + timeout;
    while Instant::now() < end {
        if f().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    f().await
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_drives_the_outbox_refuses_a_second_driver_and_stops_cleanly() {
    let token = format!("synthetic-{:016x}", fnv1a_64(b"daemon-it-token"));
    let (addr, srv, _task) = fake(&token).await;
    let url = format!("http://{addr}");
    let dir = root("main");
    let log = dir.join("outbox.log");

    // intents arrive through a separate handle, as a dispatch path would
    let intents: Vec<Intent> = (0..3)
        .map(|i| Intent {
            key: fnv1a_64(format!("daemon-it-{i}").as_bytes()),
            title: format!("{MARK} task {i}"),
            status: ProviderStatus::Pending,
        })
        .collect();
    let mut producer =
        OutboxAdapter::open(&log, OutboxConfig::new("project-synthetic", "2026-10-15")).unwrap();
    for i in &intents {
        producer.enqueue(i.clone()).unwrap();
    }

    // baseline: the daemon with the driver off delivers nothing
    let baseline_dir = root("baseline");
    let off = Daemon::spawn(&baseline_dir, None);
    assert!(
        until(Duration::from_secs(20), || async {
            off.driver().await.is_some_and(|d| d["state"] == "disabled")
        })
        .await,
        "daemon without the driver should report state=disabled"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (off_requests, off_rows) = (
        *srv.requests.lock().unwrap(),
        srv.rows.lock().unwrap().len(),
    );
    assert_eq!((off_requests, off_rows), (0, 0));
    let (ok, _) = off.terminate();
    assert!(ok, "baseline daemon exits 0 on SIGTERM");

    // daemon A drives the log
    let a = Daemon::spawn(&dir, Some((&url, &token, &log)));
    let delivered = until(Duration::from_secs(20), || async {
        a.driver()
            .await
            .is_some_and(|d| d["created"] == 3 && d["acked"] == 3)
    })
    .await;
    let a_metrics = a.driver().await;
    assert!(
        delivered,
        "driver should deliver 3 intents; metrics: {a_metrics:?}"
    );
    assert_eq!(
        srv.rows.lock().unwrap().len(),
        3,
        "exactly one row per intent"
    );

    // daemon B on the same log: still serves, does not drive
    let b_dir = root("second");
    let b = Daemon::spawn(&b_dir, Some((&url, &token, &log)));
    assert!(
        until(Duration::from_secs(20), || async {
            b.driver().await.is_some_and(|d| d["state"] == "refused")
        })
        .await,
        "second daemon should report state=refused"
    );
    let requests_before = *srv.requests.lock().unwrap();
    let (b_ok, b_err) = b.terminate();
    assert!(b_ok, "second daemon exits 0 on SIGTERM");
    assert!(b_err.contains("driver NOT started"), "refusal is logged");

    // SIGTERM A while a client holds a half-sent request open: the daemon must
    // not wait for connections to drain (as before this change), and the driver
    // still stops cleanly.
    let mut held = std::net::TcpStream::connect(("127.0.0.1", a.port)).unwrap();
    std::io::Write::write_all(&mut held, b"GET /health HTTP/1.1\r\nHost: x\r\n").unwrap();
    let t0 = Instant::now();
    let (a_ok, a_err) = a.terminate();
    let stop_took = t0.elapsed();
    assert!(
        stop_took < Duration::from_secs(5),
        "SIGTERM took {stop_took:?} with a held connection"
    );
    drop(held);
    assert!(a_ok, "daemon exits 0 on SIGTERM");
    assert!(
        a_err.contains("driver exit=Stopped"),
        "driver stopped between passes; stderr: {a_err}"
    );
    assert_eq!(
        srv.rows.lock().unwrap().len(),
        3,
        "no duplicate after the run"
    );
    assert!(*srv.requests.lock().unwrap() >= requests_before);

    // counts only: no title, token or provider URL in anything the daemons printed
    for needle in [MARK, token.as_str(), url.as_str()] {
        assert!(!a_err.contains(needle), "daemon output carries content");
        assert!(!b_err.contains(needle), "daemon output carries content");
    }

    println!(
        "DAEMON (SYNTHETIC, in-process fake server, N=3): driver off: requests={off_requests} delivered={off_rows}; \
         driver on: delivered=3 duplicates=0 metrics={a_metrics:?}; second daemon: refused; SIGTERM: exit 0, driver exit=Stopped"
    );
}
