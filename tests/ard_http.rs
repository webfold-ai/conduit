//! The normal catalog daemon, using synthetic membership and no provider calls.
use serde_json::{json, Value};
use std::process::{Child, Command};
use std::time::Duration;

struct Daemon(Child);
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn discover_visible_tools_over_http() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let tools: Vec<_> = [("public", None), ("a:read", Some("a")), ("hidden", Some("a")), ("foreign", Some("b"))]
        .into_iter().map(|(id, tenant)| json!({
            "id": id, "tenant_id": tenant, "name": id, "provider": "fixture", "method": "GET",
            "category": "reports", "description": "Read report", "url": "https://provider.invalid/private"
        })).collect();
    std::fs::write(
        dir.path().join("data/catalog.json"),
        serde_json::to_vec(&tools).unwrap(),
    )
    .unwrap();
    let members = json!({"a\u{0}reader": {
        "tenant_id":"a","member_id":"reader","role":"viewer","tool_ids":["a:read","public","foreign"]
    }});
    std::fs::write(
        dir.path().join("data/memberships.json"),
        serde_json::to_vec(&members).unwrap(),
    )
    .unwrap();

    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let _daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_catalog_server"))
            .env_clear()
            .current_dir(dir.path())
            .env("CONDUIT_BIND", addr.to_string())
            .env("CONDUIT_SERVICE_TOKEN", "synthetic-read")
            .env("CONDUIT_ADMIN_TOKEN", "synthetic-admin")
            .env("CONDUIT_ENFORCE_MEMBERSHIP", "1")
            .env("CONDUIT_ARD_ORIGIN", "https://tools.example")
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let root = format!("http://{addr}");
    let manifest = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(r) = client
                .get(format!("{root}/.well-known/ard.json"))
                .header("host", "wrong.example")
                .send()
                .await
            {
                break r.error_for_status().unwrap().json::<Value>().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(manifest["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        manifest["entries"][0]["url"],
        "https://tools.example/v1/ard"
    );
    let search = || client.post(format!("{root}/v1/ard/search"));
    let scoped = || {
        search()
            .bearer_auth("synthetic-read")
            .header("x-ptyktos-tenant", "a")
            .header("x-ptyktos-member", "reader")
    };
    let mut query = json!({"query":{"text":"report","filter":{"tags":["reports"]}},"pageSize":1});
    assert_eq!(search().json(&query).send().await.unwrap().status(), 401);
    assert_eq!(
        search()
            .bearer_auth("synthetic-read")
            .json(&query)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let first = scoped().json(&query).send().await.unwrap();
    assert_eq!(first.headers()["cache-control"], "private, no-store");
    let first: Value = first.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(
        first["results"][0]["identifier"],
        "urn:air:tools.example:conduit/tool/a%3Aread"
    );
    assert_eq!(
        first["results"][0]["data"]["url"],
        "https://tools.example/v1/catalog/a%3Aread/call"
    );
    assert!(!first.to_string().contains("provider.invalid"));
    query["pageToken"] = first["pageToken"].clone();
    let second: Value = scoped()
        .json(&query)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second["results"].as_array().unwrap().len(), 1);
    assert_eq!(second["results"][0]["displayName"], "public");
    assert!(second.get("pageToken").is_none());
    query["pageToken"] = json!("urn:air:tools.example:conduit/tool/foreign");
    assert_eq!(scoped().json(&query).send().await.unwrap().status(), 400);
    assert_eq!(
        scoped()
            .json(&json!({"query":{"text":"report","filter":{"unknown":"x"}}}))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
}
