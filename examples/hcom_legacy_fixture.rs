//! Writes `tests/fixtures/hcom-legacy-v1/` with the pre-taskq `conduit::hcom`
//! code: `hcom.kvlog` is the kleis AOF exactly as that code wrote it, and
//! `expected.tsv` is what that same code reported for it (its own
//! `hcom_tasks_pending()` and `replay_hcom()`), so the import test can assert
//! the taskq-backed shims report the same thing for the same bytes.
//!
//! Provenance only: this example exists at the commit that recorded the
//! fixture and is removed with the old implementation it drives.
//!
//! Run: `cargo run --example hcom_legacy_fixture -- <out-dir>`

#![allow(deprecated)]

use conduit::hcom::{
    append_hcom_event, hcom_task_add, hcom_task_done, hcom_task_result, hcom_tasks_pending,
    replay_hcom,
};
use std::fmt::Write as _;

fn hex(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.bytes() {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn pause() {
    // The old ids are `t{secs}-{micros}`; keep two adds out of one microsecond.
    std::thread::sleep(std::time::Duration::from_millis(2));
}

fn main() {
    let out = std::env::args().nth(1).expect("usage: hcom_legacy_fixture <out-dir>");
    let out = std::path::PathBuf::from(out);
    std::fs::create_dir_all(&out).expect("create out dir");
    std::env::set_var("HCOM_LEDGER", &out);

    let _plain = hcom_task_add("cli", "opencode", "plain task");
    pause();
    let _quoted = hcom_task_add("mcp", "claude:abc", r#"msg with "quotes" and a \ backslash"#);
    pause();
    let _unicode = hcom_task_add("cli", "opencode", "unicode: héllo — 世界 🚀\nnewline\ttab");
    pause();
    let done_once = hcom_task_add("cli", "codex", "will be done");
    pause();
    hcom_task_done("cli", &done_once);
    hcom_task_result("cli", &done_once, "output of the finished task");
    pause();
    let done_twice = hcom_task_add("live", "opencode", "done by two agents");
    pause();
    hcom_task_done("agent-a", &done_twice);
    hcom_task_done("agent-b", &done_twice);
    // A raw task event with its own id (syndesi's todos tests write these).
    append_hcom_event(
        "fleet",
        "test",
        "task",
        r#"{"id":"legacy-raw-1","ts":5,"target":"raw-target","msg":"raw \"body\" é"}"#,
    );
    // A task body that is not JSON: the old code surfaced it under a stub id.
    append_hcom_event("fleet", "test", "task", "this is not json at all");
    // Non-task traffic on the same bus.
    append_hcom_event("workspace", "syndesi", "session-link", "hello");
    append_hcom_event("workspace", "syndesi", "session-link", "hello"); // exact duplicate
    append_hcom_event("artifacts", "alice", "artifact.published", r#"{"sha256":"abc"}"#);
    append_hcom_event("fleet", "scheduler", "task-claimed", r#"{"id":"legacy-raw-1"}"#);
    append_hcom_event("slack", "user", "#general", "tab\tinside a body");

    let mut tsv = String::new();
    for t in hcom_tasks_pending() {
        let _ = writeln!(tsv, "P\t{}\t{}\t{}\t{}", hex(&t.id), t.ts, hex(&t.target), hex(&t.msg));
    }
    for (sid, kind, agent, body) in replay_hcom() {
        let _ = writeln!(tsv, "E\t{}\t{}\t{}\t{}", hex(&sid), hex(&kind), hex(&agent), hex(&body));
    }
    std::fs::write(out.join("expected.tsv"), tsv).expect("write expected.tsv");
    println!("wrote {}", out.display());
}
