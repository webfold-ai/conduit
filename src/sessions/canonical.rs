//! The READ side of `telos.session.v1`, the one canonical transcript.
//!
//! This module does not parse any harness's own file. `telos-session` (webfold-ai/telos,
//! `telos-agent/src/bin/telos-session.rs`) is the single importer for pi, Claude Code and
//! opencode; this crate consumes its output and nothing else. The struct below names only the
//! fields the session record needs, and ignores the rest, so a field added to the canonical record
//! later does not break the reader.

use std::ops::AddAssign;

use serde::{Deserialize, Serialize};

pub const SCHEMA: &str = "telos.session.v1";

/// Tokens of one model response, or a sum of them. `reasoning` is informational: every provider
/// that reports it already counts it inside `output`, so it is never added to a total.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    #[serde(default)]
    pub input: u64,
    #[serde(default)]
    pub output: u64,
    #[serde(default)]
    pub cache_read: u64,
    #[serde(default)]
    pub cache_write: u64,
    #[serde(default)]
    pub reasoning: u64,
}

impl AddAssign for Usage {
    fn add_assign(&mut self, o: Usage) {
        self.input += o.input;
        self.output += o.output;
        self.cache_read += o.cache_read;
        self.cache_write += o.cache_write;
        self.reasoning += o.reasoning;
    }
}

impl Usage {
    /// Input, output, cache read and cache write. Reasoning is inside output already.
    pub fn total(&self) -> u64 {
        self.input + self.output + self.cache_read + self.cache_write
    }

    /// Share of the prompt side served from cache: `cache_read / (input + cache_read + cache_write)`.
    /// `None` when there was no prompt side at all, never a made-up zero.
    pub fn cache_hit_rate(&self) -> Option<f64> {
        let prompt = self.input + self.cache_read + self.cache_write;
        (prompt > 0).then(|| self.cache_read as f64 / prompt as f64)
    }
}

/// One `telos.session.v1` line, reduced to what the session record folds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Canonical {
    pub schema: String,
    pub seq: u64,
    pub source: String,
    pub role: String,
    pub kind: String,
    /// Message text. Read only to derive the redacted title; never stored as is.
    pub text: String,
    pub tool_name: String,
    pub args: String,
    pub ts: String,
    pub id: String,
    pub session: String,
    pub source_path: String,
    pub cwd: String,
    pub model: String,
    pub branch: String,
    pub usage: Option<Usage>,
}

/// What reading a canonical stream found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Read {
    pub records: Vec<Canonical>,
    /// Lines that were not JSON. Counted, not fatal: a stream being appended to ends mid-object.
    pub malformed: usize,
    /// Lines that were JSON but not `telos.session.v1`. A reader that guessed would fold another
    /// schema's fields into a session, so they are skipped and counted.
    pub wrong_schema: usize,
}

pub fn read(text: &str) -> Read {
    let mut out = Read::default();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<Canonical>(line) {
            Ok(r) if r.schema == SCHEMA => out.records.push(r),
            Ok(_) => out.wrong_schema += 1,
            Err(_) => out.malformed += 1,
        }
    }
    out
}
