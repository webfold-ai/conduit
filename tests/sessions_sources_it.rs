//! opencode and codex through the sessions service: the same canonical `telos.session.v1` records that
//! `telos-session import --from opencode|codex` writes, folded, filtered by source and summed.
//! SYNTHETIC fixtures (hand-written in the shape the importers emit; every number is invented); they pin
//! how each source folds and that the redaction layer applies to both, not real usage.

use std::path::PathBuf;

use conduit::sessions::query::{self, Filter};
use conduit::sessions::{ingest, SessionStore};
use serde_json::{json, Value};

fn scratch(tag: &str) -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("sources-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn rec(source: &str, session: &str, seq: u64, role: &str, kind: &str, text: &str, ts: &str) -> Value {
    json!({"schema":"telos.session.v1","seq":seq,"source":source,"role":role,"kind":kind,"text":text,
           "ts":ts,"session":session,"cwd":"/w","model":"m-x"})
}

fn usage(source: &str, session: &str, seq: u64, id: &str, ts: &str, model: &str, u: [u64; 5]) -> Value {
    json!({"schema":"telos.session.v1","seq":seq,"source":source,"role":"system","kind":"meta","text":"usage",
           "id":id,"ts":ts,"session":session,"cwd":"/w","model":model,
           "usage":{"input":u[0],"output":u[1],"cache_read":u[2],"cache_write":u[3],"reasoning":u[4]}})
}

fn canonical() -> String {
    let secret = format!("AKIA{}", "IOSFODNN7EXAMPLE");
    let lines = vec![
        // opencode: a user prompt carrying a key-shaped string, an assistant answer, two assistant usages
        rec("opencode", "ses_oc1", 0, "user", "text", &format!("use key {secret} please"), "2026-11-27T01:00:00Z"),
        rec("opencode", "ses_oc1", 1, "assistant", "text", "done", "2026-11-27T01:00:02Z"),
        usage("opencode", "ses_oc1", 2, "msg_a1", "2026-11-27T01:00:02Z", "glm-x", [13, 5, 18, 1, 2]),
        usage("opencode", "ses_oc1", 3, "msg_a2", "2026-11-27T01:00:09Z", "glm-x", [7, 3, 20, 0, 0]),
        // codex: usage ids as the importer makes them (response id, or `<session>#tcN` from token_count)
        rec("codex", "cx1", 0, "user", "text", "fix the build", "2026-11-27T02:00:00Z"),
        usage("codex", "cx1", 1, "resp-1", "2026-11-27T02:00:05Z", "gpt-x", [600, 50, 400, 0, 10]),
        usage("codex", "cx1", 2, "cx1#tc2", "2026-11-27T02:00:09Z", "gpt-x", [500, 70, 1500, 0, 0]),
    ];
    lines.iter().map(|l| l.to_string() + "\n").collect()
}

#[test]
fn opencode_and_codex_sessions_fold_with_their_usage_and_group_by_source() {
    let d = scratch("fold");
    let mut store = SessionStore::open(&d.join("s.log")).unwrap();
    let rep = ingest(&mut store, &canonical(), None, &Default::default()).unwrap();
    assert_eq!((rep.records, rep.malformed, rep.wrong_schema, rep.sessions), (7, 0, 0, 2));

    let oc = &store.state().sessions["opencode:ses_oc1"];
    assert_eq!((oc.usage.input, oc.usage.output, oc.usage.cache_read, oc.usage.cache_write, oc.usage.reasoning), (20, 8, 38, 1, 2));
    assert_eq!(oc.responses, 2);
    assert!(oc.models.iter().any(|m| m == "glm-x"), "{:?}", oc.models);
    let cx = &store.state().sessions["codex:cx1"];
    assert_eq!((cx.usage.input, cx.usage.output, cx.usage.cache_read), (1100, 120, 1900));
    assert_eq!(cx.responses, 2);

    let by = query::usage_summary(store.state(), &Filter::default(), "source").unwrap();
    let rows = by["rows"].as_array().unwrap();
    let keys: Vec<&str> = rows.iter().map(|r| r["key"].as_str().unwrap()).collect();
    assert_eq!(keys, vec!["codex", "opencode"]);
    assert_eq!(rows[0]["sessions"], 1);
    assert_eq!(rows[1]["usage"]["output"], 8);

    let only_codex = Filter { source: Some("codex".into()), ..Default::default() };
    let l = query::list(store.state(), &only_codex, 50);
    assert_eq!(l["total"], 1, "{l}");

    // idempotent: the same canonical again changes nothing
    let again = ingest(&mut store, &canonical(), None, &Default::default()).unwrap();
    assert_eq!((again.sessions_written, again.sessions_unchanged), (0, 2));
}

#[test]
fn the_redaction_layer_covers_an_opencode_prompt_in_the_store_and_on_disk() {
    let secret = format!("AKIA{}", "IOSFODNN7EXAMPLE");
    let d = scratch("redact");
    let log = d.join("s.log");
    let mut store = SessionStore::open(&log).unwrap();
    ingest(&mut store, &canonical(), None, &Default::default()).unwrap();
    let title = &store.state().sessions["opencode:ses_oc1"].title;
    assert!(title.starts_with("use key"), "over-redaction: {title}");
    assert!(!title.contains(&secret), "{title}");
    let raw = String::from_utf8_lossy(&std::fs::read(&log).unwrap()).into_owned();
    assert!(!raw.contains(&secret), "the secret is in the log file");
}
