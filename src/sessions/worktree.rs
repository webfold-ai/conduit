//! A thin wrapper over worktrunk's `wt` (webfold-ai/worktrunk, MIT OR Apache-2.0): one worktree per
//! agent branch. It shells out with a FIXED argv and returns `wt`'s own JSON; it re-implements nothing.
//!
//! Safety decisions (each one is a deliberate narrowing):
//! - every call is confined to configured roots (`CONDUIT_WORKTREE_ROOTS`, colon separated): a `repo`
//!   or `path` that does not canonicalise under one is refused, so an agent cannot point `wt` at an
//!   arbitrary repository;
//! - mutations (`create`, `merge`, `remove`) always pass `--no-hooks --yes`: worktrunk hooks are
//!   project-defined shell commands, and running them on an agent's say-so is an execution path that
//!   belongs behind a telos gate, not in a tool default. `list` is read-only;
//! - branch and target names are validated (`[A-Za-z0-9._/-]`, no leading `-`, no `..`) so a name can
//!   never be read as a flag;
//! - every child has a timeout.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

pub struct Worktrunk {
    pub bin: PathBuf,
    pub roots: Vec<PathBuf>,
    pub timeout: Duration,
}

pub fn valid_name(n: &str) -> bool {
    !n.is_empty()
        && n.len() <= 200
        && !n.starts_with('-')
        && !n.starts_with('/')
        && !n.contains("..")
        && !n.ends_with('/')
        && n.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
}

impl Worktrunk {
    /// `WT_BIN` (default `wt`) and `CONDUIT_WORKTREE_ROOTS`. No roots configured means every call is refused.
    pub fn from_env() -> Self {
        Self {
            bin: std::env::var_os("WT_BIN")
                .map(PathBuf::from)
                .unwrap_or_else(|| "wt".into()),
            roots: std::env::var("CONDUIT_WORKTREE_ROOTS")
                .unwrap_or_default()
                .split(':')
                .filter(|s| !s.is_empty())
                .filter_map(|s| std::fs::canonicalize(s).ok())
                .collect(),
            timeout: Duration::from_secs(120),
        }
    }

    fn confine(&self, p: &str) -> Result<PathBuf, String> {
        let c = std::fs::canonicalize(p).map_err(|_| "path does not exist".to_string())?;
        if self.roots.iter().any(|r| c.starts_with(r)) {
            Ok(c)
        } else {
            Err("path is outside CONDUIT_WORKTREE_ROOTS".into())
        }
    }

    fn run(&self, dir: &Path, args: &[&str]) -> Result<String, String> {
        let mut child = Command::new(&self.bin)
            .arg("-C")
            .arg(dir)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("cannot run {}: {e}", self.bin.display()))?;
        let start = Instant::now();
        loop {
            match child.try_wait().map_err(|e| e.to_string())? {
                Some(_) => break,
                None if start.elapsed() > self.timeout => {
                    let _ = child.kill();
                    return Err(format!("wt timed out after {}s", self.timeout.as_secs()));
                }
                None => std::thread::sleep(Duration::from_millis(20)),
            }
        }
        let out = child.wait_with_output().map_err(|e| e.to_string())?;
        if out.status.success() {
            Ok(String::from_utf8_lossy(&out.stdout).into_owned())
        } else {
            Err(format!(
                "wt failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ))
        }
    }

    /// `wt list --format=json`, verbatim.
    pub fn list(&self, repo: &str) -> Result<Value, String> {
        let dir = self.confine(repo)?;
        let out = self.run(&dir, &["list", "--format=json"])?;
        serde_json::from_str(&out).map_err(|e| format!("wt list did not return JSON: {e}"))
    }

    pub fn create(&self, repo: &str, branch: &str) -> Result<Value, String> {
        if !valid_name(branch) {
            return Err("invalid branch name".into());
        }
        let dir = self.confine(repo)?;
        self.run(
            &dir,
            &[
                "switch",
                "--create",
                branch,
                "--no-cd",
                "--yes",
                "--no-hooks",
            ],
        )?;
        self.list(repo)
    }

    /// Merge the branch checked out at `path` into `target` and remove its worktree (wt's default).
    pub fn merge(&self, path: &str, target: &str) -> Result<Value, String> {
        if !valid_name(target) {
            return Err("invalid target name".into());
        }
        let dir = self.confine(path)?;
        self.run(&dir, &["merge", target, "--yes", "--no-hooks"])?;
        Ok(serde_json::json!({ "merged_into": target }))
    }

    pub fn remove(&self, repo: &str, branch: &str) -> Result<Value, String> {
        if !valid_name(branch) {
            return Err("invalid branch name".into());
        }
        let dir = self.confine(repo)?;
        self.run(&dir, &["remove", branch, "--yes", "--no-hooks"])?;
        self.list(repo)
    }
}
