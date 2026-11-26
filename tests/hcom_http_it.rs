//! The hcom bus over HTTP, against the real `catalog_server` binary: append, read, auth, refusals, a write that
//! cannot be made, and persistence across a restart. SYNTHETIC tokens and a temp ledger; nothing leaves the machine.

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

const SERVICE: &str = "synthetic-hcom-service";

struct Server {
    child: Child,
    port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn scratch(tag: &str) -> PathBuf {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("hcom-http-it")
        .join(format!("{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

async fn start(dir: &PathBuf, ledger: &PathBuf) -> Server {
    let port = free_port();
    let child = Command::new(env!("CARGO_BIN_EXE_catalog_server"))
        .env_clear()
        .current_dir(dir)
        .env("CONDUIT_SERVICE_TOKEN", SERVICE)
        .env("CONDUIT_ADMIN_TOKEN", "synthetic-hcom-admin")
        .env("CONDUIT_BIND", format!("127.0.0.1:{port}"))
        .env("HCOM_LEDGER", ledger)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn catalog_server");
    let server = Server { child, port };
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        if reqwest::get(format!("http://127.0.0.1:{port}/health")).await.is_ok_and(|r| r.status().is_success()) {
            return server;
        }
        assert!(Instant::now() < end, "catalog_server did not come up");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

impl Server {
    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.port)
    }

    async fn append(&self, token: Option<&str>, body: Value) -> (u16, Value) {
        let mut r = reqwest::Client::new().post(self.url("/v1/hcom/events")).json(&body);
        if let Some(t) = token {
            r = r.bearer_auth(t);
        }
        let res = r.send().await.unwrap();
        (res.status().as_u16(), res.json().await.unwrap_or(Value::Null))
    }

    async fn read(&self, token: Option<&str>, query: &str) -> (u16, Value) {
        let mut r = reqwest::Client::new().get(self.url(&format!("/v1/hcom/events?{query}")));
        if let Some(t) = token {
            r = r.bearer_auth(t);
        }
        let res = r.send().await.unwrap();
        (res.status().as_u16(), res.json().await.unwrap_or(Value::Null))
    }
}

fn ev(session: &str, kind: &str, body: &str) -> Value {
    json!({"session_id": session, "agent_id": "agent-a", "kind": kind, "body": body})
}

#[tokio::test]
async fn an_appended_event_is_read_back_filtered_and_resumable() {
    let dir = scratch("roundtrip");
    let s = start(&dir, &dir.join("lake")).await;
    for i in 0..5 {
        let kind = if i % 2 == 0 { "note" } else { "alert" };
        let (code, r) = s.append(Some(SERVICE), ev("s1", kind, &format!("event {i}"))).await;
        assert_eq!(code, 200, "{r}");
        assert_eq!(r["appended"], true);
    }
    s.append(Some(SERVICE), ev("s2", "note", "other session")).await;

    // tail: the last two of everything, in order
    let (code, r) = s.read(Some(SERVICE), "limit=2").await;
    assert_eq!(code, 200);
    let bodies: Vec<&str> = r["events"].as_array().unwrap().iter().map(|e| e["body"].as_str().unwrap()).collect();
    assert_eq!(bodies, ["event 4", "other session"], "{r}");

    // a trailing `*` is a prefix
    s.append(Some(SERVICE), ev("s3", "session.start", "a")).await;
    s.append(Some(SERVICE), ev("s3", "session.end", "b")).await;
    s.append(Some(SERVICE), ev("s3", "sessions", "not a session.* kind")).await;
    let (_, r) = s.read(Some(SERVICE), "kind=session.*&session_id=s3").await;
    let kinds: Vec<&str> = r["events"].as_array().unwrap().iter().map(|e| e["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["session.start", "session.end"], "{r}");
    let (_, r) = s.read(Some(SERVICE), "kind=session.start&session_id=s3").await;
    assert_eq!(r["events"].as_array().unwrap().len(), 1, "an exact kind stays exact: {r}");

    // filters
    let (_, r) = s.read(Some(SERVICE), "kind=alert").await;
    assert_eq!(r["events"].as_array().unwrap().len(), 2, "{r}");
    let (_, r) = s.read(Some(SERVICE), "session_id=s2").await;
    assert_eq!(r["events"][0]["body"], "other session");
    assert_eq!(r["events"][0]["agent_id"], "agent-a");

    // incremental: resume after a limited page loses nothing and repeats nothing
    let mut seen = Vec::new();
    let mut after = 0usize;
    loop {
        let (_, r) = s.read(Some(SERVICE), &format!("after={after}&limit=2")).await;
        let rows = r["events"].as_array().unwrap();
        if rows.is_empty() {
            break;
        }
        seen.extend(rows.iter().map(|e| e["position"].as_u64().unwrap()));
        after = r["next"].as_u64().unwrap() as usize;
    }
    assert_eq!(seen, (0..9).collect::<Vec<u64>>(), "every event exactly once");
}

#[tokio::test]
async fn auth_and_validation_refuse_and_a_refusal_writes_nothing() {
    let dir = scratch("refuse");
    let s = start(&dir, &dir.join("lake")).await;
    for token in [None, Some("wrong")] {
        assert_eq!(s.append(token, ev("s1", "note", "x")).await.0, 401);
        assert_eq!(s.read(token, "").await.0, 401);
    }
    assert_eq!(s.append(Some(SERVICE), ev("s1", "  ", "x")).await.0, 400, "blank kind");
    assert_eq!(s.append(Some(SERVICE), ev("", "note", "x")).await.0, 400, "blank session");
    assert_eq!(s.append(Some(SERVICE), json!({"kind": "note"})).await.0, 422, "missing fields");
    let big = "x".repeat(64 * 1024 + 1);
    assert_eq!(s.append(Some(SERVICE), ev("s1", "note", &big)).await.0, 413);
    let (_, r) = s.read(Some(SERVICE), "").await;
    assert_eq!(r["events"].as_array().unwrap().len(), 0, "nothing was written: {r}");
}

#[tokio::test]
async fn a_write_that_cannot_be_made_is_a_500_never_a_200() {
    let dir = scratch("unwritable");
    // the ledger path is a file, so no lake can be opened under it
    let ledger = dir.join("not-a-directory");
    std::fs::write(&ledger, "x").unwrap();
    let s = start(&dir, &ledger).await;
    let (code, r) = s.append(Some(SERVICE), ev("s1", "note", "lost?")).await;
    assert_eq!(code, 500, "{r}");
    assert!(r["error"].as_str().unwrap().contains("hcom append failed"), "{r}");
    assert_eq!(s.read(Some(SERVICE), "").await.0, 500);
}

#[tokio::test]
async fn events_survive_a_restart() {
    let dir = scratch("restart");
    let lake = dir.join("lake");
    {
        let s = start(&dir, &lake).await;
        assert_eq!(s.append(Some(SERVICE), ev("s1", "note", "kept")).await.0, 200);
    }
    let s = start(&dir, &lake).await;
    let (_, r) = s.read(Some(SERVICE), "").await;
    assert_eq!(r["events"][0]["body"], "kept", "{r}");
}
