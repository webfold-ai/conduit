//! Integration tests for the `conduit_serve` stdio MCP front.
//!
//! Each test spawns the real binary as a child, speaks newline-delimited
//! JSON-RPC to it over pipes, and points its config at either the real
//! `echo_mcp_fixture` stdio server or deliberately dead/hung commands. No
//! network. Scratch files live under this crate's git-ignored `target/`, and
//! the child gets `HOME` set inside that tree so `rules_for` never reads the
//! real home directory (and the walk up from a fixture dir stops there).

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

/// A fresh, empty fixture root under `target/`.
struct Root(PathBuf);

impl Root {
    fn new(tag: &str) -> Self {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target/conduit-serve-it")
            .join(format!("{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("home")).unwrap();
        Root(dir)
    }

    fn home(&self) -> PathBuf {
        self.0.join("home")
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Front {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: Receiver<Value>,
    next_id: u64,
}

impl Front {
    /// Spawn `conduit_serve` with `config` as its federation config.
    fn spawn(root: &Root, config: &Value) -> Self {
        let config_path = root.0.join("federation.json");
        std::fs::write(&config_path, config.to_string()).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_conduit_serve"))
            .env("CONDUIT_FEDERATION_CONFIG", &config_path)
            .env("HOME", root.home())
            .env_remove("CONDUIT_MEMORY_INDEX")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn conduit_serve");
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                    if tx.send(v).is_err() {
                        break;
                    }
                }
            }
        });
        Front {
            child,
            stdin,
            rx,
            next_id: 0,
        }
    }

    fn send(&mut self, v: &Value) {
        let stdin = self.stdin.as_mut().expect("stdin open");
        writeln!(stdin, "{v}").unwrap();
        stdin.flush().unwrap();
    }

    fn notify(&mut self, method: &str) {
        self.send(&json!({"jsonrpc": "2.0", "method": method}));
    }

    /// Send a request and return its response, skipping notifications and
    /// answers to other ids.
    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.rx.recv_timeout(left) {
                Ok(v) if v.get("id") == Some(&json!(id)) => return v,
                Ok(_) => continue,
                Err(RecvTimeoutError::Timeout) => panic!("no answer to {method} within 20s"),
                Err(RecvTimeoutError::Disconnected) => {
                    panic!("front exited before answering {method}")
                }
            }
        }
    }

    fn call(&mut self, name: &str, args: Value) -> Value {
        self.request("tools/call", json!({"name": name, "arguments": args}))
    }

    /// Text of the first content block of a successful tool result.
    fn call_text(&mut self, name: &str, args: Value) -> String {
        let resp = self.call(name, args);
        assert!(resp.get("error").is_none(), "{name} errored: {resp}");
        resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("{name}: no text in {resp}"))
            .to_string()
    }

    fn status(&mut self) -> Value {
        let text = self.call_text("conduit_status", json!({}));
        serde_json::from_str(&text).expect("conduit_status returns JSON text")
    }

    fn handshake(&mut self) -> Value {
        let init = self.request(
            "initialize",
            json!({"protocolVersion": "2025-03-26", "capabilities": {},
                   "clientInfo": {"name": "it", "version": "0"}}),
        );
        self.notify("notifications/initialized");
        init
    }

    fn tool_names(&mut self) -> Vec<String> {
        let list = self.request("tools/list", json!({}));
        list["result"]["tools"]
            .as_array()
            .unwrap_or_else(|| panic!("no tools array in {list}"))
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect()
    }
}

impl Drop for Front {
    fn drop(&mut self) {
        self.stdin.take(); // EOF: the front shuts down on its own
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if matches!(self.child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn server<'a>(status: &'a Value, name: &str) -> &'a Value {
    status["servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == name)
        .unwrap_or_else(|| panic!("no server {name} in {status}"))
}

fn agents_md(lines: usize) -> String {
    (1..=lines).map(|i| format!("agents line {i}\n")).collect()
}

#[test]
fn round_trip_through_a_real_stdio_upstream_and_native_tools() {
    let root = Root::new("round-trip");
    let proj = root.home().join("proj");
    let sub = proj.join("src/deep");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(proj.join("AGENTS.md"), agents_md(45)).unwrap();

    let mut front = Front::spawn(
        &root,
        &json!({"servers": {"echo": {
            "command": env!("CARGO_BIN_EXE_echo_mcp_fixture"), "args": [], "env": {}
        }}}),
    );

    let init = front.handshake();
    assert_eq!(init["result"]["serverInfo"]["name"], "conduit-serve");
    assert_eq!(init["result"]["protocolVersion"], "2025-03-26");
    assert!(init["result"]["capabilities"]["tools"].is_object());
    assert_eq!(front.request("ping", json!({}))["result"], json!({}));

    // First tools/list waits for the pending upstream, so it is already here.
    let list = front.request("tools/list", json!({}));
    let tools = list["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    for want in ["rules_for", "conduit_status", "echo_echo"] {
        assert!(names.contains(&want), "missing {want} in {names:?}");
    }
    let echo = tools.iter().find(|t| t["name"] == "echo_echo").unwrap();
    assert_eq!(echo["inputSchema"]["required"], json!(["text"]));

    // Federated call goes through to the real fixture subprocess.
    assert_eq!(
        front.call_text("echo_echo", json!({"text": "round trip"})),
        "round trip"
    );

    // Native rules_for sees the AGENTS.md above the working directory.
    let rules = front.call_text("rules_for", json!({"cwd": sub.display().to_string()}));
    assert!(
        rules.contains(&format!("AGENTS.md: {}", proj.join("AGENTS.md").display())),
        "{rules}"
    );
    assert!(rules.contains("agents line 1\n"), "{rules}");
    assert!(rules.contains("CLAUDE.md: none found"), "{rules}");

    let status = front.status();
    let echo = server(&status, "echo");
    assert_eq!(echo["state"], "ok");
    assert_eq!(echo["tools"], 1);

    // Errors are JSON-RPC errors, not panics, and the front keeps serving.
    let unknown_tool = front.call("no_such_tool", json!({}));
    assert_eq!(unknown_tool["error"]["code"], -32602, "{unknown_tool}");
    let unknown_method = front.request("no/such/method", json!({}));
    assert_eq!(unknown_method["error"]["code"], -32601, "{unknown_method}");
    assert_eq!(
        front.call_text("echo_echo", json!({"text": "still up"})),
        "still up"
    );
}

#[test]
fn dead_and_hung_upstreams_never_block_the_front() {
    let root = Root::new("dead-hung");
    let started = Instant::now();
    let mut front = Front::spawn(
        &root,
        &json!({"servers": {
            "ghost": {"command": "/nonexistent/conduit-serve-no-such-binary"},
            // Spawns fine, never answers: only the init limit can end this.
            "hang": {"command": "sleep", "args": ["60"]},
            "broken": {"args": ["no-command"]},
            "off": {"command": "sleep", "args": ["60"], "enabled": false}
        }}),
    );

    let init = front.handshake();
    assert!(init.get("result").is_some(), "{init}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "initialize took {:?}",
        started.elapsed()
    );

    // tools/list still answers (after at most the 3 s first-list wait).
    let listed = Instant::now();
    let names = front.tool_names();
    assert!(
        listed.elapsed() < Duration::from_secs(5),
        "first tools/list took {:?}",
        listed.elapsed()
    );
    assert!(names.contains(&"rules_for".to_string()), "{names:?}");
    assert!(names.contains(&"conduit_status".to_string()), "{names:?}");
    assert_eq!(names.len(), 2, "no federated tools exist: {names:?}");

    let status = front.status();
    let ghost = server(&status, "ghost");
    assert_eq!(ghost["state"], "failed", "{status}");
    assert!(
        ghost["reason"].as_str().unwrap().contains("spawn failed"),
        "{status}"
    );
    assert_eq!(server(&status, "broken")["state"], "failed", "{status}");
    let hang_state = server(&status, "hang")["state"].as_str().unwrap();
    assert!(
        hang_state == "pending" || hang_state == "failed",
        "hang is {hang_state}: {status}"
    );
    assert!(
        status["servers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|s| s["name"] != "off"),
        "disabled servers are not listed: {status}"
    );

    // The hung upstream is eventually given up on by the init limit.
    let deadline = Instant::now() + Duration::from_secs(15);
    let reason = loop {
        let status = front.status();
        let hang = server(&status, "hang");
        if hang["state"] == "failed" {
            break hang["reason"].as_str().unwrap().to_string();
        }
        assert!(Instant::now() < deadline, "hang never failed: {status}");
        std::thread::sleep(Duration::from_millis(250));
    };
    assert!(reason.contains("init limit"), "{reason}");

    // Native tools and error replies work throughout.
    let miss = front.call("hang_anything", json!({}));
    assert_eq!(miss["error"]["code"], -32602, "{miss}");
    assert!(front
        .call_text(
            "rules_for",
            json!({"cwd": root.home().display().to_string()})
        )
        .contains("AGENTS.md: none found"));
}

#[test]
fn rules_for_reports_path_and_head_or_none_found() {
    let root = Root::new("rules");
    let home = root.home();
    let with = home.join("with/dir");
    let without = home.join("without/dir");
    std::fs::create_dir_all(&with).unwrap();
    std::fs::create_dir_all(&without).unwrap();
    std::fs::write(with.join("AGENTS.md"), agents_md(45)).unwrap();
    std::fs::create_dir_all(home.join(".claude/hooks/specs")).unwrap();
    std::fs::write(
        home.join(".claude/hooks/specs/KB-INDEX.md"),
        "- R1 Read AGENTS.md first. => evidence text\nnot a rule\n",
    )
    .unwrap();

    let mut front = Front::spawn(&root, &json!({"servers": {}}));
    front.handshake();

    let found = front.call_text("rules_for", json!({"cwd": with.display().to_string()}));
    assert!(
        found.contains(&format!("AGENTS.md: {}", with.join("AGENTS.md").display())),
        "{found}"
    );
    assert!(found.contains("agents line 1\n"), "{found}");
    assert!(found.contains("agents line 40\n"), "{found}");
    assert!(!found.contains("agents line 41"), "{found}");
    assert!(found.contains("- R1 Read AGENTS.md first.\n"), "{found}");
    assert!(!found.contains("evidence text"), "{found}");

    let none = front.call_text("rules_for", json!({"cwd": without.display().to_string()}));
    assert!(none.contains("AGENTS.md: none found"), "{none}");
    assert!(none.contains("CLAUDE.md: none found"), "{none}");
    assert!(!none.contains("agents line"), "{none}");
}

#[test]
fn over_long_federated_names_are_not_advertised_and_are_reported() {
    let root = Root::new("long-name");
    // "<server>_echo" must stay within 50 chars (64 minus "mcp__conduit__").
    let long = "s".repeat(50);
    let mut front = Front::spawn(
        &root,
        &json!({"servers": {
            long.clone(): {"command": env!("CARGO_BIN_EXE_echo_mcp_fixture")},
            "ok": {"command": env!("CARGO_BIN_EXE_echo_mcp_fixture"), "timeout_ms": 8000}
        }}),
    );
    front.handshake();

    let names = front.tool_names();
    assert!(names.contains(&"ok_echo".to_string()), "{names:?}");
    assert!(
        names.iter().all(|n| n.len() <= 50),
        "no advertised name may exceed 50 chars: {names:?}"
    );

    let status = front.status();
    let long_server = server(&status, &long);
    assert_eq!(long_server["state"], "ok", "{status}");
    assert_eq!(long_server["tools"], 0, "{status}");
    assert_eq!(
        long_server["rejected_tools"],
        json!([format!("{long}_echo")]),
        "{status}"
    );
    assert!(
        long_server["reason"].as_str().unwrap().contains("50"),
        "{status}"
    );
    assert_eq!(server(&status, "ok")["reason"], Value::Null, "{status}");

    // The rejected tool is not callable either; the accepted one still is.
    let rejected = front.call(&format!("{long}_echo"), json!({"text": "x"}));
    assert_eq!(rejected["error"]["code"], -32602, "{rejected}");
    assert_eq!(front.call_text("ok_echo", json!({"text": "fine"})), "fine");

    // The upstream's whole result object is relayed, not a flattened string.
    let raw = front.call("ok_echo", json!({"text": "raw"}));
    assert_eq!(
        raw["result"],
        json!({"content": [{"type": "text", "text": "raw"}]}),
        "{raw}"
    );
}
