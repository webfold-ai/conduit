//! Agent sessions as first-class records: ingest `telos.session.v1`, link commits as checkpoints,
//! store on `iotadb-log`, answer list / get / usage questions. The design is
//! `docs/architecture/agent-source-control.md`; this is its first slice (§8, stage 0).
//!
//! ```text
//! telos-session import --from claude-code|pi|opencode|codex ... --out X.jsonl     (the one parser, in telos)
//!        │ telos.session.v1 JSONL
//!        ▼
//! canonical::read ─▶ fold::fold_all ─▶ SessionRecord ─┐
//!                                                      ├─▶ store (iotadb-log) ─▶ query ─▶ MCP tools
//! checkpoint::by_session (git log, Session-Id trailer) ┘
//! ```

pub mod canonical;
pub mod checkpoint;
pub mod events;
pub mod fold;
pub mod http;
pub mod mcp;
pub mod pricing;
pub mod push_export;
pub mod query;
pub mod store;
pub mod worktree;

use std::io;
use std::path::Path;

pub use canonical::{Canonical, Usage};
pub use checkpoint::Checkpoint;
pub use fold::SessionRecord;
pub use store::SessionStore;

/// What one ingest did, so a caller can see a skipped or malformed line instead of a silent gap.
#[derive(Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct IngestReport {
    pub records: usize,
    pub malformed: usize,
    pub wrong_schema: usize,
    pub sessions: usize,
    pub sessions_written: usize,
    pub sessions_unchanged: usize,
    /// Checkpoint sets written because linking found something new (or something gone).
    pub checkpoint_sets_written: usize,
    pub checkpoints_linked: usize,
}

/// Ingest one canonical stream. With `repo`, commits carrying a matching `Session-Id` trailer
/// become the session's checkpoints; without it, checkpoints are left exactly as they were.
pub fn ingest(
    store: &mut SessionStore,
    canonical_jsonl: &str,
    repo: Option<&Path>,
    attrs: &fold::Attrs,
) -> io::Result<IngestReport> {
    let read = canonical::read(canonical_jsonl);
    let sessions = fold::fold_all(&read.records);
    let linked = match repo {
        Some(r) => Some(checkpoint::by_session(r)?),
        None => None,
    };
    let mut rep = IngestReport {
        records: read.records.len(),
        malformed: read.malformed,
        wrong_schema: read.wrong_schema,
        sessions: sessions.len(),
        ..IngestReport::default()
    };
    for mut s in sessions {
        s.attrs = attrs.clone();
        if let Some(map) = &linked {
            let cps = map.get(&s.session).cloned().unwrap_or_default();
            rep.checkpoints_linked += cps.len();
            if store.put_checkpoints(&s.id, cps)? {
                rep.checkpoint_sets_written += 1;
            }
        }
        if store.put_session(s)? {
            rep.sessions_written += 1;
        } else {
            rep.sessions_unchanged += 1;
        }
    }
    Ok(rep)
}
