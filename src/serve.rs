//! Pure pieces of the `conduit_serve` stdio front (`src/bin/conduit_serve.rs`):
//! the federation config file and the read-only native `rules_for` tool.
//!
//! Nothing here touches the network, a model, or a credential. The config file
//! is mapped onto the existing [`McpConfig::Local`]; the protocol loop and the
//! upstream bookkeeping live in the binary.

use crate::federation::{McpConfig, McpLocalConfig};
use hashtrinity::Table;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

/// Lines of the nearest `AGENTS.md` that `rules_for` returns.
pub const AGENTS_HEAD_LINES: usize = 40;
/// Memory-index lines `rules_for` returns at most.
pub const MEMORY_MATCH_LIMIT: usize = 6;
/// Longest single line (in chars) `rules_for` echoes from the memory index.
const MEMORY_LINE_CAP: usize = 400;
/// Bytes read from any one file; these are small text files, so this is a
/// guard against pointing the tool at something huge, not a tuning knob.
const READ_CAP: u64 = 1 << 20;

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// One server entry from the config file: either a ready [`McpConfig`] or the
/// reason it could not be built (reported by `conduit_status`, never fatal).
pub type ServerEntry = (String, Result<McpConfig, String>);

/// The result of reading the federation config file.
pub struct ConfigLoad {
    pub path: PathBuf,
    /// `loaded`, `missing`, or `error: <reason>`.
    pub status: String,
    pub servers: Vec<ServerEntry>,
}

#[derive(Deserialize)]
struct FileConfig {
    #[serde(default)]
    servers: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
struct FileServer {
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default = "enabled_default")]
    enabled: bool,
    /// Per-upstream init limit in milliseconds (default 5000).
    #[serde(default)]
    timeout_ms: Option<u64>,
}

fn enabled_default() -> bool {
    true
}

/// `$CONDUIT_FEDERATION_CONFIG`, else `~/.config/conduit/federation.json`.
pub fn config_path() -> PathBuf {
    if let Some(p) = std::env::var_os("CONDUIT_FEDERATION_CONFIG") {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let home = std::env::var_os("HOME").unwrap_or_default();
    Path::new(&home).join(".config/conduit/federation.json")
}

/// Read and map the config file. A missing file is zero servers (the native
/// tools still work); a malformed file is zero servers plus a status that says
/// why. A single malformed entry only fails that entry.
pub fn load_config(path: &Path) -> ConfigLoad {
    let (status, servers) = match std::fs::read_to_string(path) {
        Ok(text) => match parse_config(&text) {
            Ok(servers) => ("loaded".to_string(), servers),
            Err(e) => (format!("error: {e}"), Vec::new()),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => ("missing".to_string(), Vec::new()),
        Err(e) => (format!("error: {e}"), Vec::new()),
    };
    ConfigLoad {
        path: path.to_path_buf(),
        status,
        servers,
    }
}

/// Map `{"servers": {"<name>": {"command", "args", "env", "enabled", "timeout_ms"}}}` onto
/// [`McpConfig::Local`]. Servers come back sorted by name.
pub fn parse_config(text: &str) -> Result<Vec<ServerEntry>, String> {
    let file: FileConfig = serde_json::from_str(text).map_err(|e| e.to_string())?;
    Ok(file
        .servers
        .into_iter()
        .map(|(name, raw)| {
            let entry = serde_json::from_value::<FileServer>(raw)
                .map_err(|e| format!("invalid config: {e}"))
                .and_then(map_server);
            (name, entry)
        })
        .collect())
}

fn map_server(s: FileServer) -> Result<McpConfig, String> {
    if s.command.trim().is_empty() {
        return Err("invalid config: empty command".to_string());
    }
    let mut command = vec![s.command];
    command.extend(s.args);
    let mut environment = Table::new();
    for (k, v) in s.env {
        environment.insert(k, v);
    }
    Ok(McpConfig::Local(McpLocalConfig {
        command,
        cwd: None,
        environment,
        enabled: s.enabled,
        timeout: s.timeout_ms,
    }))
}

// ---------------------------------------------------------------------------
// rules_for
// ---------------------------------------------------------------------------

/// The filesystem anchors `rules_for` reads from. Explicit so tests can
/// point them at a fixture tree instead of the real home directory.
#[derive(Clone, Debug, Default)]
pub struct RulesEnv {
    /// Upper bound of the walk up from `cwd` (the directory itself is still
    /// checked). `None` walks to the filesystem root.
    pub home: Option<PathBuf>,
    /// Override for the memory index file (`$CONDUIT_MEMORY_INDEX`).
    pub memory_index: Option<PathBuf>,
}

impl RulesEnv {
    pub fn from_process_env() -> Self {
        let nonempty = |k: &str| std::env::var_os(k).filter(|v| !v.is_empty());
        Self {
            home: nonempty("HOME").map(PathBuf::from),
            memory_index: nonempty("CONDUIT_MEMORY_INDEX").map(PathBuf::from),
        }
    }

    fn kb_index(&self) -> Option<PathBuf> {
        self.home
            .as_ref()
            .map(|h| h.join(".claude/hooks/specs/KB-INDEX.md"))
    }
}

/// Resolve a caller-supplied `cwd` (absolute, `~/`-relative, or relative to
/// the front's own working directory).
pub fn resolve_cwd(cwd: Option<&str>, env: &RulesEnv) -> PathBuf {
    let base = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
    match cwd.map(str::trim).filter(|c| !c.is_empty()) {
        None => base,
        Some(c) => {
            if let (Some(rest), Some(home)) = (c.strip_prefix("~/"), env.home.as_ref()) {
                home.join(rest)
            } else if c == "~" && env.home.is_some() {
                env.home.clone().unwrap_or(base)
            } else {
                base.join(c)
            }
        }
    }
}

/// Read-only context for a working directory: the nearest `AGENTS.md` and
/// `CLAUDE.md` walking up from `cwd` (stopping at home), the head of that
/// `AGENTS.md`, the standing-rule lines of `KB-INDEX.md`, and the memory-index
/// lines that mention the repo name.
///
/// The repo name is the basename of the git root found on the walk, else of
/// the directory holding the nearest instruction file, else of `cwd`.
pub fn rules_for(cwd: &Path, env: &RulesEnv) -> String {
    let dirs = walk_up(cwd, env.home.as_deref());
    let agents = nearest(&dirs, "AGENTS.md");
    let claude = nearest(&dirs, "CLAUDE.md");
    let repo = repo_name(cwd, &dirs, agents.as_deref(), claude.as_deref());

    let mut out = String::new();
    out.push_str(&format!("cwd: {}\n", cwd.display()));
    out.push_str(&format!(
        "repo: {}\n",
        repo.as_deref().unwrap_or("(unknown)")
    ));
    out.push_str(&format!("AGENTS.md: {}\n", shown(agents.as_deref())));
    out.push_str(&format!("CLAUDE.md: {}\n", shown(claude.as_deref())));

    out.push_str(&format!(
        "\n== AGENTS.md (first {AGENTS_HEAD_LINES} lines) ==\n"
    ));
    match agents.as_deref().and_then(read_text) {
        Some(text) => {
            for line in text.lines().take(AGENTS_HEAD_LINES) {
                out.push_str(line);
                out.push('\n');
            }
        }
        None => out.push_str("none found\n"),
    }

    out.push_str("\n== Standing rules (KB-INDEX.md) ==\n");
    match env.kb_index().as_deref().and_then(read_text) {
        Some(text) => {
            let rules: Vec<&str> = text
                .lines()
                .filter(|l| l.starts_with("- R"))
                .map(|l| l.split(" =>").next().unwrap_or(l).trim_end())
                .collect();
            if rules.is_empty() {
                out.push_str("no '- R' lines in KB-INDEX.md\n");
            }
            for r in rules {
                out.push_str(r);
                out.push('\n');
            }
        }
        None => out.push_str("KB-INDEX.md not found\n"),
    }

    out.push_str(&format!(
        "\n== Memory index lines mentioning the repo (max {MEMORY_MATCH_LIMIT}) ==\n"
    ));
    match (repo.as_deref(), memory_index_path(cwd, env)) {
        (Some(repo), Some(path)) => match read_text(&path) {
            Some(text) => {
                let needle = repo.to_lowercase();
                let hits: Vec<String> = text
                    .lines()
                    .filter(|l| l.to_lowercase().contains(&needle))
                    .take(MEMORY_MATCH_LIMIT)
                    .map(|l| l.chars().take(MEMORY_LINE_CAP).collect())
                    .collect();
                if hits.is_empty() {
                    out.push_str(&format!("no lines mention \"{repo}\"\n"));
                }
                for h in hits {
                    out.push_str(&h);
                    out.push('\n');
                }
            }
            None => out.push_str(&format!("memory index unreadable: {}\n", path.display())),
        },
        (None, _) => out.push_str("no repo name to match\n"),
        (_, None) => out.push_str("memory index not found\n"),
    }
    out
}

fn shown(p: Option<&Path>) -> String {
    p.map(|p| p.display().to_string())
        .unwrap_or_else(|| "none found".to_string())
}

/// `cwd` and each ancestor, stopping after `home` (inclusive) if the walk
/// reaches it.
fn walk_up(cwd: &Path, home: Option<&Path>) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    for dir in cwd.ancestors() {
        dirs.push(dir.to_path_buf());
        if home == Some(dir) {
            break;
        }
    }
    dirs
}

fn nearest(dirs: &[PathBuf], file: &str) -> Option<PathBuf> {
    dirs.iter().map(|d| d.join(file)).find(|p| p.is_file())
}

fn repo_name(
    cwd: &Path,
    dirs: &[PathBuf],
    agents: Option<&Path>,
    claude: Option<&Path>,
) -> Option<String> {
    let base = |p: &Path| p.file_name().map(|n| n.to_string_lossy().into_owned());
    if let Some(root) = dirs.iter().find(|d| d.join(".git").exists()) {
        return base(root);
    }
    if let Some(dir) = agents.or(claude).and_then(Path::parent) {
        return base(dir);
    }
    base(cwd)
}

/// `$CONDUIT_MEMORY_INDEX` if set, else `MEMORY.md` under
/// `~/.claude/projects/<dir with / replaced by ->/memory/` for `cwd` or its
/// nearest ancestor that has one.
fn memory_index_path(cwd: &Path, env: &RulesEnv) -> Option<PathBuf> {
    if let Some(p) = &env.memory_index {
        return Some(p.clone());
    }
    let projects = env.home.as_ref()?.join(".claude/projects");
    cwd.ancestors()
        .filter(|d| d.parent().is_some())
        .map(|d| {
            projects
                .join(d.to_string_lossy().replace('/', "-"))
                .join("memory/MEMORY.md")
        })
        .find(|p| p.is_file())
}

fn read_text(path: &Path) -> Option<String> {
    let mut buf = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(READ_CAP)
        .read_to_end(&mut buf)
        .ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// A fresh fixture directory under this crate's git-ignored `target/`.
    fn fixture(tag: &str) -> PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target/conduit-serve-unit")
            .join(format!(
                "{}-{}-{tag}",
                std::process::id(),
                N.fetch_add(1, Ordering::SeqCst)
            ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn config_maps_onto_mcp_local() {
        let servers = parse_config(
            r#"{"servers":{
                "b":{"command":"b-mcp","args":["--stdio"],"env":{"K":"v"},"timeout_ms":1500},
                "a":{"command":"a-mcp","enabled":false},
                "bad":{"args":[]},
                "empty":{"command":" "}
            }}"#,
        )
        .unwrap();
        let names: Vec<&str> = servers.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["a", "b", "bad", "empty"]);

        match servers[0].1.as_ref().unwrap() {
            McpConfig::Local(l) => {
                assert_eq!(l.command, ["a-mcp"]);
                assert!(!l.enabled);
            }
            McpConfig::Remote(_) => panic!("expected Local"),
        }
        match servers[1].1.as_ref().unwrap() {
            McpConfig::Local(l) => {
                assert_eq!(l.command, ["b-mcp", "--stdio"]);
                assert!(l.enabled, "enabled defaults to true");
                assert_eq!(l.timeout, Some(1500));
                assert_eq!(l.environment.iter().count(), 1);
            }
            McpConfig::Remote(_) => panic!("expected Local"),
        }
        assert!(servers[2].1.as_ref().unwrap_err().contains("command"));
        assert!(servers[3].1.as_ref().unwrap_err().contains("empty command"));
    }

    #[test]
    fn config_missing_and_malformed_are_not_fatal() {
        let dir = fixture("cfg");
        let missing = load_config(&dir.join("nope.json"));
        assert_eq!(missing.status, "missing");
        assert!(missing.servers.is_empty());

        std::fs::write(dir.join("bad.json"), "{not json").unwrap();
        let bad = load_config(&dir.join("bad.json"));
        assert!(bad.status.starts_with("error:"), "{}", bad.status);
        assert!(bad.servers.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rules_for_reports_nearest_agents_head_rules_and_memory() {
        let home = fixture("rules");
        let proj = home.join("proj");
        let sub = proj.join("deep/er");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::create_dir_all(proj.join(".git")).unwrap();
        let agents: String = (1..=50).map(|i| format!("agents line {i}\n")).collect();
        std::fs::write(proj.join("AGENTS.md"), agents).unwrap();
        std::fs::create_dir_all(home.join(".claude/hooks/specs")).unwrap();
        std::fs::write(
            home.join(".claude/hooks/specs/KB-INDEX.md"),
            "# KB\n- R1 Read AGENTS.md first. => H A8: evidence\nnot a rule\n- R2 No scratch in /tmp.\n",
        )
        .unwrap();
        let memory = home.join("MEMORY.md");
        let mut mem = String::new();
        for i in 0..9 {
            mem.push_str(&format!("- [note {i}](n{i}.md) about PROJ things\n"));
        }
        mem.push_str("- [other](o.md) unrelated\n");
        std::fs::write(&memory, mem).unwrap();

        let env = RulesEnv {
            home: Some(home.clone()),
            memory_index: Some(memory),
        };
        let out = rules_for(&sub, &env);

        assert!(out.contains(&format!("AGENTS.md: {}", proj.join("AGENTS.md").display())));
        assert!(out.contains("CLAUDE.md: none found"));
        assert!(out.contains("repo: proj"));
        assert!(out.contains("agents line 40\n"));
        assert!(
            !out.contains("agents line 41"),
            "head is capped at 40 lines"
        );
        assert!(out.contains("- R1 Read AGENTS.md first.\n"));
        assert!(!out.contains("=> H A8"), "rule text stops at ' =>'");
        assert!(out.contains("- R2 No scratch in /tmp.\n"));
        assert!(!out.contains("not a rule"));
        assert_eq!(out.matches("about PROJ things").count(), MEMORY_MATCH_LIMIT);
        assert!(!out.contains("unrelated"));
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn rules_for_without_instruction_files_says_none_found() {
        let home = fixture("none");
        let dir = home.join("empty/dir");
        std::fs::create_dir_all(&dir).unwrap();
        let env = RulesEnv {
            home: Some(home.clone()),
            memory_index: None,
        };
        let out = rules_for(&dir, &env);
        assert!(out.contains("AGENTS.md: none found"));
        assert!(out.contains("CLAUDE.md: none found"));
        assert!(out.contains("KB-INDEX.md not found"));
        assert!(out.contains("memory index not found"));
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn walk_stops_at_home() {
        let home = fixture("stop");
        let dir = home.join("x");
        std::fs::create_dir_all(&dir).unwrap();
        let dirs = walk_up(&dir, Some(&home));
        assert_eq!(dirs, vec![dir.clone(), home.clone()]);
        let _ = std::fs::remove_dir_all(&home);
    }
}
