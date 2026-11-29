//! Real artifact reads, not boolean claims or commands from task text.
use super::*;
fn run_binding() -> Binding {
    Binding {
        task_id: "run-task".into(),
        repo: "owner/repo".into(),
        pulls: vec![],
        required_paths: BTreeSet::new(),
        required_checks: BTreeSet::new(),
        run_revision: Some("measured-revision".into()),
        requirements: vec![Requirement {
            kind: "experiment".into(),
            artifact: "result.json".into(),
            run_id: "X-mix-1".into(),
            metric: "heldout_loss".into(),
            min: None,
            max: Some(0.5),
        }],
        allow_complete: true,
    }
}
fn result(n: f64) -> Value {
    json!({"task_id":"run-task","run_id":"X-mix-1","revision":"measured-revision","state":"finished","measurements":{"heldout_loss":n}})
}
#[tokio::test]
async fn existing_provider_reads_and_comments_on_a_space_task() {
    use axum::{
        extract::Query,
        routing::{get, post},
        Json, Router,
    };
    use std::{
        collections::HashMap,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
    };
    let calls = Arc::new(AtomicU64::new(0));
    let read = calls.clone();
    let write = calls.clone();
    let app=Router::new()
        .route("/api/external/v1/tasks/get",get(||async {Json(json!({"task":{"id":"space-task","name":"run","type":"space","status":{"label":"In progress"}}}))}))
        .route("/api/external/v1/comments/list",get(move |Query(q):Query<HashMap<String,String>>|{let c=read.clone();async move {assert_eq!(q["entity_type"],"space_task");c.fetch_add(1,Ordering::SeqCst);Json(json!({"comments":[]}))}}))
        .route("/api/external/v1/comments/create",post(move |Json(v):Json<Value>|{let c=write.clone();async move {assert_eq!(v["entity_type"],"space_task");let content:Value=serde_json::from_str(v["content"].as_str().expect("json scalar is an encoded string")).unwrap();assert_eq!(content["type"],"doc");c.fetch_add(1,Ordering::SeqCst);Json(json!({"comment":{"id":"comment-1"}}))}}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let provider = OperatelyProvider::new(format!("http://{addr}"), "synthetic-test-only");
    assert_eq!(
        provider.read_task("space-task").await.unwrap()["id"],
        "space-task"
    );
    provider.task_comments("space-task").await.unwrap();
    provider
        .add_comment("space-task", "measured result")
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    server.abort();
}

#[test]
fn run_only_is_first_class_without_pr_or_paths() {
    run_binding().validate().unwrap();
    assert_eq!(decide(&run_binding(), "", &[]).state, "delivered");
}
#[test]
fn actual_measurement_preserved_when_threshold_fails() {
    let d = tempfile::tempdir().unwrap();
    std::fs::write(d.path().join("result.json"), result(0.8).to_string()).unwrap();
    let e = measure_artifacts(&run_binding(), "measured-revision", d.path()).unwrap();
    assert_eq!(e[0].value, 0.8);
    assert!(!e[0].accepted);
    assert_eq!(e[0].output_sha256.len(), 64);
    std::fs::write(d.path().join("result.json"), result(0.4).to_string()).unwrap();
    assert!(measure_artifacts(&run_binding(), "measured-revision", d.path()).unwrap()[0].accepted);
}
#[test]
fn wrong_task_run_revision_unfinished_or_boolean_is_not_evidence() {
    let d = tempfile::tempdir().unwrap();
    for (key, value) in [
        ("task_id", json!("other")),
        ("run_id", json!("other")),
        ("revision", json!("other")),
        ("state", json!("running")),
        ("measurements", json!({"passed":true})),
    ] {
        let mut v = result(0.4);
        v[key] = value;
        std::fs::write(d.path().join("result.json"), v.to_string()).unwrap();
        assert!(measure_artifacts(&run_binding(), "measured-revision", d.path()).is_err());
    }
}
#[cfg(unix)]
#[test]
fn symlink_escape_and_executable_injection_rejected() {
    let d = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("result.json"), result(0.4).to_string()).unwrap();
    std::os::unix::fs::symlink(
        outside.path().join("result.json"),
        d.path().join("result.json"),
    )
    .unwrap();
    assert!(measure_artifacts(&run_binding(), "measured-revision", d.path()).is_err());
    let mut v = serde_json::to_value(run_binding()).unwrap();
    v["requirements"][0]["argv"] = json!(["sh", "-c", "gh auth token"]);
    assert!(serde_json::from_value::<Binding>(v).is_err());
}
#[test]
fn deployed_requires_real_url_and_current_revision() {
    let d = tempfile::tempdir().unwrap();
    let mut b = run_binding();
    b.requirements[0].kind = "deployed".into();
    std::fs::write(d.path().join("result.json"), result(0.4).to_string()).unwrap();
    assert!(measure_artifacts(&b, "measured-revision", d.path()).is_err());
    let mut v = result(0.4);
    v["deployment_url"] = json!("https://deployed.example");
    std::fs::write(d.path().join("result.json"), v.to_string()).unwrap();
    assert!(measure_artifacts(&b, "measured-revision", d.path()).unwrap()[0].accepted);
}
