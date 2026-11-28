//! conduit-sessions — the agent-session record, over `telos.session.v1`.
//!
//! ```text
//! conduit-sessions ingest FILE [--repo DIR] [--store LOG]   fold a canonical transcript into the record
//! conduit-sessions serve [--store LOG]                      MCP over stdio: sessions_list, session_get, usage_summary
//! ```
//!
//! FILE comes from `telos-session import ... --out FILE` (webfold-ai/telos): this binary parses no
//! harness's own format. The store defaults to `$CONDUIT_SESSIONS_LOG`, else
//! `$HOME/.local/state/conduit/sessions.log`, outside every repository.

use std::path::PathBuf;
use std::process::ExitCode;

use conduit::sessions::{ingest, mcp::SessionsServer, SessionStore};

fn store_path(explicit: Option<String>) -> Result<PathBuf, String> {
    if let Some(p) = explicit.or_else(|| std::env::var("CONDUIT_SESSIONS_LOG").ok()) {
        return Ok(PathBuf::from(p));
    }
    let home = std::env::var("HOME").map_err(|_| "set --store, CONDUIT_SESSIONS_LOG or HOME".to_string())?;
    Ok(PathBuf::from(home).join(".local/state/conduit/sessions.log"))
}

fn flag(args: &mut Vec<String>, name: &str) -> Result<Option<String>, String> {
    let Some(i) = args.iter().position(|a| a == name) else { return Ok(None) };
    if i + 1 >= args.len() {
        return Err(format!("{name} needs a value"));
    }
    let v = args.remove(i + 1);
    args.remove(i);
    Ok(Some(v))
}

fn run(mut args: Vec<String>) -> Result<(), String> {
    let store = store_path(flag(&mut args, "--store")?)?;
    let repo = flag(&mut args, "--repo")?;
    match args.first().map(String::as_str) {
        Some("ingest") => {
            let file = args.get(1).ok_or("ingest needs a FILE")?;
            let text = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
            let mut s = SessionStore::open(&store).map_err(|e| format!("{}: {e}", store.display()))?;
            let rep = ingest(&mut s, &text, repo.as_deref().map(std::path::Path::new)).map_err(|e| e.to_string())?;
            println!("{}", serde_json::to_string(&rep).map_err(|e| e.to_string())?);
            Ok(())
        }
        Some("serve") => {
            let server = SessionsServer { store_path: store };
            let stdin = std::io::stdin();
            conduit_mcp::serve_stdio(&server, stdin.lock(), std::io::stdout()).map_err(|e| e.to_string())
        }
        _ => Err("usage: conduit-sessions ingest FILE [--repo DIR] [--store LOG] | serve [--store LOG]".into()),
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
