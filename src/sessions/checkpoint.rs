//! Checkpoints: the commits a session produced.
//!
//! A checkpoint is the `(session, commit)` pair. The link is the `Session-Id` trailer that
//! `telos-hook` (webfold-ai/telos, `telos-hook/src/main.rs`) writes into the commit message at
//! `commit-msg` time from `TELOS_SESSION_ID`, `PI_SESSION_ID`, `CLAUDE_SESSION_ID` or
//! `CODEX_SESSION_ID`. The harness stamped it when the commit was made, so no inference is needed
//! and none is done: a commit without the trailer is not a checkpoint of any session, and a session
//! whose commits predate the hook has no checkpoints. That is the honest answer. Atlas, which has
//! no such trailer, infers the link by observing refs and refuses to infer for imported sessions
//! (`atlas-checkpoint/src/import.rs`, module docs); with the trailer present, the same imported
//! session can be linked exactly.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::process::Command;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub commit: String,
    pub committed_at: String,
    pub subject: String,
    /// The `Agent:` trailer: which runtime made the commit.
    pub agent: String,
    pub files: u64,
    pub insertions: u64,
    pub deletions: u64,
}

const REC: char = '\u{1e}';
const FLD: char = '\u{1f}';

/// Every commit in `repo` (all refs) that carries a `Session-Id` trailer, keyed by that id.
///
/// One `git log` runs, with `--numstat` for the diff stats. Binary files report `-` and count as
/// a file with no lines.
pub fn by_session(repo: &Path) -> io::Result<BTreeMap<String, Vec<Checkpoint>>> {
    let format = format!(
        "--format={REC}%H{FLD}%aI{FLD}%s{FLD}%(trailers:key=Session-Id,valueonly,unfold,separator=){FLD}%(trailers:key=Agent,valueonly,unfold,separator=)"
    );
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["log", "--all", "--numstat", &format])
        .output()?;
    if !out.status.success() {
        return Err(io::Error::other(format!(
            "git log failed in {}: {}",
            repo.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(parse(&String::from_utf8_lossy(&out.stdout)))
}

fn parse(log: &str) -> BTreeMap<String, Vec<Checkpoint>> {
    let mut map: BTreeMap<String, Vec<Checkpoint>> = BTreeMap::new();
    for block in log.split(REC).skip(1) {
        let (head, stats) = block.split_once('\n').unwrap_or((block, ""));
        let f: Vec<&str> = head.split(FLD).collect();
        if f.len() < 5 {
            continue;
        }
        let session = f[3].trim();
        if session.is_empty() {
            continue;
        }
        let (mut files, mut ins, mut del) = (0u64, 0u64, 0u64);
        for line in stats.lines().filter(|l| !l.trim().is_empty()) {
            let mut p = line.split('\t');
            let (Some(a), Some(d), Some(_path)) = (p.next(), p.next(), p.next()) else {
                continue;
            };
            files += 1;
            ins += a.parse::<u64>().unwrap_or(0);
            del += d.parse::<u64>().unwrap_or(0);
        }
        map.entry(session.to_string())
            .or_default()
            .push(Checkpoint {
                commit: f[0].to_string(),
                committed_at: f[1].to_string(),
                subject: crate::privacy::redact_text(f[2]),
                agent: f[4].trim().to_string(),
                files,
                insertions: ins,
                deletions: del,
            });
    }
    for v in map.values_mut() {
        // `git log` is newest first; a checkpoint list reads oldest first. Not sorted by timestamp:
        // two commits in the same second would then order by hash, not by history.
        v.reverse();
    }
    map
}
