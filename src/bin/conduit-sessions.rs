//! conduit-sessions — the agent-session record, over `telos.session.v1`.
//!
//! ```text
//! conduit-sessions ingest FILE [--repo DIR] [--store LOG] [--org O] [--fleet F] [--device D] [--key-id K] [--project P]
//! conduit-sessions serve [--store LOG] [--allow-worktree-write]    MCP over stdio
//! conduit-sessions serve-http [--store LOG] [--bind ADDR]          HTTP; token in CONDUIT_SESSIONS_TOKEN
//! ```
//!
//! FILE comes from `telos-session import ... --out FILE` (webfold-ai/telos): this binary parses no
//! harness's own format. The store defaults to `$CONDUIT_SESSIONS_LOG`, else
//! `$HOME/.local/state/conduit/sessions.log`, outside every repository.

use std::path::PathBuf;
use std::process::ExitCode;

use conduit::sessions::{fold::Attrs, ingest, mcp::SessionsServer, SessionStore};

fn store_path(explicit: Option<String>) -> Result<PathBuf, String> {
    if let Some(p) = explicit.or_else(|| std::env::var("CONDUIT_SESSIONS_LOG").ok()) {
        return Ok(PathBuf::from(p));
    }
    let home = std::env::var("HOME")
        .map_err(|_| "set --store, CONDUIT_SESSIONS_LOG or HOME".to_string())?;
    Ok(PathBuf::from(home).join(".local/state/conduit/sessions.log"))
}

fn flag(args: &mut Vec<String>, name: &str) -> Result<Option<String>, String> {
    let Some(i) = args.iter().position(|a| a == name) else {
        return Ok(None);
    };
    if i + 1 >= args.len() {
        return Err(format!("{name} needs a value"));
    }
    let v = args.remove(i + 1);
    args.remove(i);
    Ok(Some(v))
}

fn switch(args: &mut Vec<String>, name: &str) -> bool {
    let n = args.len();
    args.retain(|a| a != name);
    args.len() != n
}

fn run(mut args: Vec<String>) -> Result<(), String> {
    let store = store_path(flag(&mut args, "--store")?)?;
    let repo = flag(&mut args, "--repo")?;
    let bind = flag(&mut args, "--bind")?;
    let attrs = Attrs {
        org: flag(&mut args, "--org")?.unwrap_or_default(),
        fleet: flag(&mut args, "--fleet")?.unwrap_or_default(),
        device: flag(&mut args, "--device")?.unwrap_or_default(),
        key_id: flag(&mut args, "--key-id")?.unwrap_or_default(),
        project: flag(&mut args, "--project")?.unwrap_or_default(),
    };
    let allow_write = switch(&mut args, "--allow-worktree-write");
    match args.first().map(String::as_str) {
        Some("ingest") => {
            for (k, v) in [("org", &attrs.org), ("fleet", &attrs.fleet), ("device", &attrs.device), ("key-id", &attrs.key_id), ("project", &attrs.project)] {
                if conduit::privacy::redact_text(v) != *v {
                    return Err(format!("--{k} looks like a secret; pass an identifier"));
                }
            }
            let file = args.get(1).ok_or("ingest needs a FILE")?;
            let text = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
            let mut s = SessionStore::open(&store).map_err(|e| format!("{}: {e}", store.display()))?;
            let rep = ingest(&mut s, &text, repo.as_deref().map(std::path::Path::new), &attrs).map_err(|e| e.to_string())?;
            println!("{}", serde_json::to_string(&rep).map_err(|e| e.to_string())?);
            Ok(())
        }
        Some("serve") => {
            let mut server = SessionsServer::new(store);
            server.allow_worktree_write = allow_write;
            let stdin = std::io::stdin();
            conduit_mcp::serve_stdio(&server, stdin.lock(), std::io::stdout()).map_err(|e| e.to_string())
        }
        Some("serve-http") => {
            let token = std::env::var("CONDUIT_SESSIONS_TOKEN").unwrap_or_default();
            let s = SessionStore::open(&store).map_err(|e| format!("{}: {e}", store.display()))?;
            let app = conduit::sessions::http::router(s, token)?;
            let addr = bind.unwrap_or_else(|| "127.0.0.1:18308".into());
            let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
            rt.block_on(async {
                let l = tokio::net::TcpListener::bind(&addr).await.map_err(|e| format!("bind {addr}: {e}"))?;
                eprintln!("conduit-sessions listening on {addr}");
                axum::serve(l, app).await.map_err(|e| e.to_string())
            })
        }
        _ => Err("usage: conduit-sessions ingest FILE [--repo DIR] [tags] | serve [--allow-worktree-write] | serve-http [--bind ADDR]".into()),
    }
}

fn main() -> ExitCode {
    match run(std::env::args().skip(1).collect()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("conduit-sessions: {e}");
            ExitCode::FAILURE
        }
    }
}
