//! The HTTP service, events roll-ups, pricing and the worktrunk wrapper, against real things: a real
//! listener, a real iotadb-log, the real price table and (when `WT_BIN` is set, as on the build box) a
//! real `wt` on a real git repository.

use std::path::PathBuf;

use conduit::sessions::SessionStore;
use conduit::sessions::{events, fold::Attrs, http, ingest, pricing, worktree, Usage};
use serde_json::{json, Value};

const FIXTURE: &str = include_str!("fixtures/sessions/SYNTHETIC-two-sessions.canonical.jsonl");
const TOKEN: &str = "test-token-0123456789abcdef";

fn scratch(tag: &str) -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("svc-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn serve(tag: &str) -> (String, PathBuf) {
    let log = scratch(tag).join("s.log");
    let app = http::router(SessionStore::open(&log).unwrap(), TOKEN.into()).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, log)
}

fn get(c: &reqwest::Client, url: &str) -> reqwest::RequestBuilder {
    c.get(url).bearer_auth(TOKEN)
}

#[test]
fn a_server_with_no_usable_token_does_not_start() {
    let log = scratch("notoken").join("s.log");
    for t in ["", "short"] {
        assert!(http::router(SessionStore::open(&log).unwrap(), t.into()).is_err());
    }
}

#[tokio::test]
async fn routes_require_a_token_and_serve_real_ingested_data() {
    let (url, _) = serve("routes").await;
    let c = reqwest::Client::new();
    assert_eq!(
        c.get(format!("{url}/health"))
            .send()
            .await
            .unwrap()
            .status(),
        200,
        "health is open"
    );
    for p in [
        "/v1/sessions",
        "/v1/usage",
        "/v1/timeline",
        "/v1/events/summary",
    ] {
        assert_eq!(
            c.get(format!("{url}{p}")).send().await.unwrap().status(),
            401,
            "{p} without a token"
        );
        assert_eq!(
            c.get(format!("{url}{p}"))
                .bearer_auth("wrong-token-0123456789")
                .send()
                .await
                .unwrap()
                .status(),
            401,
            "{p} wrong token"
        );
    }

    let r = c
        .post(format!(
            "{url}/v1/ingest?org=acme&fleet=f1&device=laptop-1&key_id=key_7f&project=app"
        ))
        .bearer_auth(TOKEN)
        .body(FIXTURE)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let rep: Value = r.json().await.unwrap();
    assert_eq!(
        (
            rep["sessions"].as_u64(),
            rep["malformed"].as_u64(),
            rep["wrong_schema"].as_u64()
        ),
        (Some(2), Some(1), Some(1))
    );

    let l: Value = get(&c, &format!("{url}/v1/sessions?org=acme"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(l["total"], 2);
    assert_eq!(
        get(&c, &format!("{url}/v1/sessions?org=other"))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["total"],
        0
    );
    assert_eq!(l["sessions"][0]["attrs"]["device"], "laptop-1");

    let t: Value = get(&c, &format!("{url}/v1/timeline"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(t["days"][0]["day"], "2026-11-27", "newest day first");

    let one: Value = get(&c, &format!("{url}/v1/sessions/claude-code:cc-1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(one["session"]["usage"]["output"], 46);
    assert_eq!(
        get(&c, &format!("{url}/v1/sessions/nope"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let cps: Value = get(
        &c,
        &format!("{url}/v1/sessions/claude-code:cc-1/checkpoints"),
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert!(cps["checkpoints"].as_array().unwrap().is_empty());

    let by_key: Value = get(&c, &format!("{url}/v1/usage?group_by=key_id"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_key["rows"][0]["key"], "key_7f");
    assert_eq!(
        get(&c, &format!("{url}/v1/usage?group_by=colour"))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );

    // A secret as a tag is refused, not stored.
    let secret = format!("ghp_{}", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8");
    let bad = c
        .post(format!("{url}/v1/ingest?key_id={secret}"))
        .bearer_auth(TOKEN)
        .body(FIXTURE)
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);
    assert!(
        !bad.text().await.unwrap().contains(&secret),
        "the error does not echo the secret"
    );
}

#[tokio::test]
async fn events_are_validated_stored_and_rolled_up_by_every_dimension() {
    let (url, log) = serve("events").await;
    let c = reqwest::Client::new();
    let ev = |key: &str, org: &str, dev: &str, tool: &str, ms: f64, status: &str, out: u64| {
        json!({"ts": "2026-11-27T01:00:00Z", "name": "mcp.tools/call", "duration_ms": ms, "status": status,
               "key_id": key, "org": org, "fleet": "f1", "device": dev, "project": "app", "agent": "claude-code",
               "tool": tool, "model": "claude-sonnet-5-5", "usage": {"input": 1000, "output": out, "cache_read": 0, "cache_write": 0}})
    };
    let batch = json!([
        ev("key_a", "acme", "d1", "search", 10.0, "ok", 500),
        ev("key_a", "acme", "d2", "search", 30.0, "error", 0),
        ev("key_b", "beta", "d1", "fetch", 20.0, "ok", 1000),
        {"ts": "not a time", "name": "x"},
        {"ts": "2026-11-27T01:00:00Z", "name": "x", "key_id": format!("ghp_{}", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8")},
    ]);
    let r: Value = c
        .post(format!("{url}/v1/events"))
        .bearer_auth(TOKEN)
        .body(batch.to_string())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["accepted"], 3);
    assert_eq!(r["rejected"].as_array().unwrap().len(), 2);
    let msg = r["rejected"].to_string();
    assert!(
        !msg.contains("ghp_"),
        "a rejected secret is not echoed: {msg}"
    );

    let by = |g: &str| {
        let c = c.clone();
        let u = format!("{url}/v1/events/summary?group_by={g}");
        async move {
            get(&c, &u)
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };
    let key = by("key_id").await;
    assert_eq!(key["rows"][0]["key"], "key_a");
    assert_eq!(key["rows"][0]["events"], 2);
    assert_eq!(key["rows"][0]["errors"], 1);
    assert_eq!(key["rows"][0]["duration_ms"]["max"], 30.0);
    // 2 events x (1000 in, 500/0 out) at claude-sonnet-5-5 list prices: priced from the table, not guessed.
    let p = pricing::price("claude-sonnet-5-5").unwrap();
    let want = (2.0 * 1000.0 * p.input + 500.0 * p.output) / 1e6;
    assert!((key["rows"][0]["cost"]["usd"].as_f64().unwrap() - want).abs() < 1e-9);
    assert_eq!(by("org").await["rows"].as_array().unwrap().len(), 2);
    assert_eq!(by("device").await["rows"].as_array().unwrap().len(), 2);
    assert_eq!(by("fleet").await["rows"][0]["events"], 3);
    assert_eq!(
        get(&c, &format!("{url}/v1/events/summary?group_by=bogus"))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );

    // Durable: a fresh handle on the same log sees all three, once each.
    let reopened = SessionStore::open(&log).unwrap();
    assert_eq!(reopened.state().events.len(), 3);
}

#[test]
fn event_check_rejects_bad_times_names_status_and_secret_shaped_tags() {
    let ok = events::Event {
        ts: "2026-11-27T00:00:00Z".into(),
        name: "n".into(),
        ..Default::default()
    };
    assert!(events::check(ok.clone()).is_ok());
    for bad in [
        events::Event {
            ts: "x".into(),
            ..ok.clone()
        },
        events::Event {
            name: String::new(),
            ..ok.clone()
        },
        events::Event {
            status: "maybe".into(),
            ..ok.clone()
        },
        events::Event {
            duration_ms: -1.0,
            ..ok.clone()
        },
        events::Event {
            device: "d".repeat(201),
            ..ok.clone()
        },
        events::Event {
            org: format!("AKIA{}", "IOSFODNN7EXAMPLE"),
            ..ok.clone()
        },
    ] {
        assert!(events::check(bad).is_err());
    }
}

#[test]
fn pricing_is_a_data_table_unknown_models_have_no_price_and_cache_is_priced_separately() {
    let t = pricing::table();
    assert_eq!(t.source, "https://models.dev/api.json");
    assert!(t.models.len() > 1000);
    assert!(pricing::price("no-such-model-xyz").is_none());
    assert!(pricing::cost(
        "no-such-model-xyz",
        &Usage {
            input: 1,
            ..Default::default()
        }
    )
    .is_none());
    let p = pricing::price("claude-sonnet-5-5").unwrap();
    let u = Usage {
        input: 1_000_000,
        output: 1_000_000,
        cache_read: 1_000_000,
        cache_write: 1_000_000,
        reasoning: 999,
    };
    let c = pricing::cost("claude-sonnet-5-5", &u).unwrap();
    let want = p.input + p.output + p.cache_read.unwrap() + p.cache_write.unwrap();
    assert!(
        (c - want).abs() < 1e-9,
        "reasoning is not added: {c} vs {want}"
    );
    assert!(
        pricing::price("anthropic/claude-sonnet-5-5").is_some(),
        "provider/model spelling resolves"
    );
}

#[test]
fn ingest_tags_survive_and_an_unchanged_reingest_writes_nothing() {
    let d = scratch("attrs");
    let mut s = SessionStore::open(&d.join("s.log")).unwrap();
    let a = Attrs {
        org: "acme".into(),
        device: "d1".into(),
        ..Default::default()
    };
    assert_eq!(
        ingest(&mut s, FIXTURE, None, &a).unwrap().sessions_written,
        2
    );
    assert_eq!(
        ingest(&mut s, FIXTURE, None, &a).unwrap().sessions_written,
        0
    );
    let b = Attrs {
        org: "beta".into(),
        ..a
    };
    assert_eq!(
        ingest(&mut s, FIXTURE, None, &b).unwrap().sessions_written,
        2,
        "a changed tag is a change"
    );
}

#[test]
fn worktree_names_are_validated_and_calls_are_confined_to_the_configured_roots() {
    for ok in ["feat/x", "a-b_c.d", "yokoszn/thing-1"] {
        assert!(worktree::valid_name(ok), "{ok}");
    }
    for bad in [
        "", "-rf", "--yes", "../x", "a..b", "/abs", "a b", "a;b", "a$(x)", "x/",
    ] {
        assert!(!worktree::valid_name(bad), "{bad:?}");
    }
    let root = scratch("wtroot");
    let wt = worktree::Worktrunk {
        bin: "wt".into(),
        roots: vec![std::fs::canonicalize(&root).unwrap()],
        timeout: std::time::Duration::from_secs(5),
    };
    assert_eq!(
        wt.list("/etc").unwrap_err(),
        "path is outside CONDUIT_WORKTREE_ROOTS"
    );
    assert!(wt.create(root.to_str().unwrap(), "--yes").is_err());
    let none = worktree::Worktrunk {
        bin: "wt".into(),
        roots: vec![],
        timeout: std::time::Duration::from_secs(5),
    };
    assert!(
        none.list(root.to_str().unwrap()).is_err(),
        "no roots configured means refuse"
    );
}

/// Runs only where a real `wt` exists (`WT_BIN`, built by the box script from webfold-ai/worktrunk).
#[test]
fn a_real_wt_lists_creates_and_removes_a_worktree() {
    if std::env::var_os("WT_BIN").is_none() {
        eprintln!("WT_BIN not set: real-wt test skipped (the confinement test above still ran)");
        return;
    }
    use conduit::sessions::mcp::SessionsServer;
    use conduit_mcp::Handler;
    use telos_harness::{HarnessKey, HarnessStore, KeyedLogStore, compile, repo_identity};

    // Scope the host identity and its keyed store to one process. Other service
    // tests in this binary keep their own configuration.
    let Some(root) = std::env::var_os("CONDUIT_TEST_WORKTREE_DIR") else {
        let root = std::fs::canonicalize(scratch("realwt")).unwrap();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_real_wt_lists_creates_and_removes_a_worktree",
                "--nocapture",
            ])
            .env("CONDUIT_TEST_WORKTREE_DIR", &root)
            .env("TELOS_TASK_ID", "service-worktree-test")
            .env("TELOS_HARNESS_DIR", root.join("harness"))
            .env("CONDUIT_WORKTREE_ROOTS", &root)
            .env("HOME", &root)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}{}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    };
    let root = PathBuf::from(root);
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let o = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args([
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@example.invalid",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    };
    git(&["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("a"), "a").unwrap();
    git(&["add", "."]);
    git(&["commit", "-q", "-m", "init"]);
    let mut server = SessionsServer::new(root.join("sessions"));
    let repo_path = repo.to_str().unwrap();
    let args = json!({"repo": repo_path, "branch":"feat/one"});
    let before = server
        .call("worktrees_list", json!({"repo": repo_path}))
        .unwrap()
        .structured
        .unwrap();
    assert_eq!(before["items"].as_array().unwrap().len(), 1);
    assert!(server.call("worktree_create", args.clone()).is_err());
    server.allow_worktree_write = true;
    let denied = server.call("worktree_create", args.clone()).unwrap();
    assert!(
        denied.is_error
            && denied.content[0]["text"]
                .as_str()
                .unwrap()
                .contains("no-harness")
    );
    let key = HarnessKey::new(repo_identity(&repo), "service-worktree-test");
    let harness = compile::generate(&key, &repo, "service worktree test", None, 1);
    KeyedLogStore::default_store()
        .put_harness(&key, &harness)
        .unwrap();

    let created = server.call("worktree_create", args.clone()).unwrap();
    assert!(!created.is_error, "{:?}", created.content);
    let after = created.structured.unwrap();
    let branches: Vec<&str> = after["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["branch"].as_str())
        .collect();
    assert!(branches.contains(&"feat/one"), "{branches:?}");
    let removed = server.call("worktree_remove", args).unwrap();
    assert!(!removed.is_error, "{:?}", removed.content);
    let gone = removed.structured.unwrap();
    assert_eq!(gone["items"].as_array().unwrap().len(), 1);
}
