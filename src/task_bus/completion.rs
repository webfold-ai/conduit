//! Task-keyed completion reconciliation. Event payloads are wakeups, never evidence.
//! The CLI and lifecycle hook both call `reconcile`; it always observes current remote state.
use super::{OperatelyProvider, TaskProvider};
use crate::record_log::RecordLog;
use iotadb_log::FsyncPolicy;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeSet, fs::OpenOptions, path::Path};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
fn err(s: &str) -> Box<dyn std::error::Error + Send + Sync> {
    std::io::Error::other(s).into()
}
pub fn digest(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Pull {
    pub number: u64,
    /// Explicit owner decision, not inferred from a closed PR or webhook.
    pub superseded_by: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Requirement {
    pub kind: String,
    /// Relative artifact under the service-owned CONDUIT_COMPLETION_EVIDENCE_ROOT.
    /// Tracker text is never an executable command and never chooses the trusted root.
    pub artifact: String,
    pub run_id: String,
    pub metric: String,
    pub min: Option<f64>,
    pub max: Option<f64>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub task_id: String,
    pub repo: String,
    pub pulls: Vec<Pull>,
    pub required_paths: BTreeSet<String>,
    pub required_checks: BTreeSet<String>,
    pub requirements: Vec<Requirement>,
    /// Run-only tasks pin the revision actually measured, without inventing a PR.
    #[serde(default)]
    pub run_revision: Option<String>,
    /// Explicit owner authorization to close this named task after all gates pass.
    pub allow_complete: bool,
}
impl Binding {
    pub fn validate(&self) -> Result<()> {
        let parts: Vec<_> = self.repo.split('/').collect();
        if self.task_id.is_empty()
            || parts.len() != 2
            || parts.iter().any(|s| {
                s.is_empty()
                    || !s
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
            })
        {
            return Err(err("a named task and owner/repo are required"));
        }
        let ids: BTreeSet<_> = self.pulls.iter().map(|p| p.number).collect();
        if ids.len() != self.pulls.len()
            || ids.contains(&0)
            || (!ids.is_empty() && self.required_paths.is_empty())
            || (ids.is_empty()
                && (!self.required_paths.is_empty()
                    || !self.required_checks.is_empty()
                    || !self.requirements.iter().any(|r| r.kind == "experiment")
                    || !self.run_revision.as_ref().is_some_and(|r| !r.is_empty())))
        {
            return Err(err(
                "unique positive PRs and explicit delivered paths are required",
            ));
        }
        for p in &self.pulls {
            if let Some(n) = p.superseded_by {
                if n == p.number
                    || !self
                        .pulls
                        .iter()
                        .any(|q| q.number == n && q.superseded_by.is_none())
                {
                    return Err(err("supersession must name an active bound replacement"));
                }
            }
        }
        if self.required_checks.is_empty() && self.requirements.is_empty() {
            return Err(err("checks or measured acceptance evidence required"));
        }
        for r in &self.requirements {
            if !["acceptance", "deployed", "experiment"].contains(&r.kind.as_str())
                || r.artifact.is_empty()
                || Path::new(&r.artifact).is_absolute()
                || Path::new(&r.artifact)
                    .components()
                    .any(|c| !matches!(c, std::path::Component::Normal(_)))
                || r.run_id.is_empty()
                || r.metric.is_empty()
                || (r.min.is_none() && r.max.is_none())
                || r.min.is_some_and(|n| !n.is_finite())
                || r.max.is_some_and(|n| !n.is_finite())
                || matches!((r.min,r.max),(Some(a),Some(b)) if a>b)
            {
                return Err(err("invalid measured requirement"));
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub number: u64,
    pub state: String,
    pub merged: bool,
    pub base: String,
    pub merge_sha: String,
    pub on_default: bool,
    pub files: BTreeSet<String>,
    pub checks: BTreeSet<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Evidence {
    pub kind: String,
    pub metric: String,
    pub value: f64,
    pub output_sha256: String,
    pub accepted: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Decision {
    pub state: String,
    pub reasons: Vec<String>,
    pub pulls: Vec<(u64, String)>,
}
pub fn decide(b: &Binding, default: &str, pulls: &[Observation]) -> Decision {
    let mut d = Decision {
        state: "delivered".into(),
        reasons: vec![],
        pulls: vec![],
    };
    let mut files = BTreeSet::new();
    for p in &b.pulls {
        if p.superseded_by.is_some() {
            d.pulls.push((p.number, "superseded".into()));
            continue;
        }
        let Some(o) = pulls.iter().find(|o| o.number == p.number) else {
            d.reasons.push(format!("PR {} not observed", p.number));
            continue;
        };
        let state = if o.state == "open" {
            "open_follow_up"
        } else if !o.merged {
            "closed_unmerged"
        } else if o.base != default || !o.on_default {
            "open_follow_up"
        } else {
            "delivered"
        };
        d.pulls.push((p.number, state.into()));
        if state != "delivered" {
            d.reasons.push(format!("PR {}: {state}", p.number));
        } else {
            files.extend(o.files.iter().cloned());
            for c in b.required_checks.difference(&o.checks) {
                d.reasons
                    .push(format!("PR {} missing successful check {c}", p.number));
            }
        }
    }
    for p in b.required_paths.difference(&files) {
        d.reasons.push(format!("undelivered scope: {p}"));
    }
    if !d.reasons.is_empty() {
        d.state = "open_follow_up".into();
    }
    d
}

/// Implemented by the existing generated-SDK provider, not a second REST client.
#[allow(async_fn_in_trait)]
pub trait Tracker {
    async fn read(&self, id: &str) -> Result<Value>;
    async fn comments(&self, id: &str) -> Result<String>;
    async fn note(&self, id: &str, text: &str) -> Result<()>;
    async fn status(&self, id: &str, label: &str) -> Result<()>;
}
impl Tracker for OperatelyProvider {
    async fn read(&self, id: &str) -> Result<Value> {
        Ok(self.read_task(id).await?)
    }
    async fn comments(&self, id: &str) -> Result<String> {
        Ok(self.task_comments(id).await?)
    }
    async fn note(&self, id: &str, text: &str) -> Result<()> {
        Ok(self.add_comment(id, text).await?)
    }
    async fn status(&self, id: &str, label: &str) -> Result<()> {
        self.set_status(id, label).await?;
        Ok(())
    }
}
#[allow(async_fn_in_trait)]
pub trait Source {
    async fn observe(&self, b: &Binding) -> Result<(String, String, Vec<Observation>)>;
    async fn measure(&self, b: &Binding, revision: &str) -> Result<Vec<Evidence>>;
}

/// Current GitHub PR/default branch/files/checks, using the service's existing gh auth.
/// REST pages are followed by gh; arguments are not evaluated by a shell.
pub struct Github;
async fn gh(path: &str) -> Result<Value> {
    let out = tokio::time::timeout(
        std::time::Duration::from_secs(90),
        tokio::process::Command::new("gh")
            .args(["api", path])
            .env_remove("OPERATELY_API_KEY")
            .env_remove(
                std::env::var("CONDUIT_OUTBOX_TOKEN_ENV")
                    .unwrap_or_else(|_| "OPERATELY_API_KEY".into()),
            )
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    if !out.status.success() {
        return Err(err("GitHub observation failed (no remote write)"));
    }
    Ok(serde_json::from_slice(&out.stdout)?)
}
async fn pages(path: &str) -> Result<Vec<Value>> {
    let mut all = vec![];
    for page in 1..=100 {
        let sep = if path.contains('?') { '&' } else { '?' };
        let v = gh(&format!("{path}{sep}per_page=100&page={page}")).await?;
        let a = v.as_array().ok_or_else(|| err("expected GitHub page"))?;
        all.extend(a.iter().cloned());
        if a.len() < 100 {
            return Ok(all);
        }
    }
    Err(err("GitHub pagination limit; refusing incomplete evidence"))
}
impl Source for Github {
    async fn observe(&self, b: &Binding) -> Result<(String, String, Vec<Observation>)> {
        if b.pulls.is_empty() {
            return Ok((
                String::new(),
                b.run_revision
                    .clone()
                    .ok_or_else(|| err("run revision required"))?,
                vec![],
            ));
        }
        let root = format!("repos/{}", b.repo);
        let repo = gh(&root).await?;
        let default = repo["default_branch"]
            .as_str()
            .ok_or_else(|| err("missing default branch"))?
            .to_owned();
        let branch = gh(&format!("{root}/commits/{default}")).await?;
        let revision = branch["sha"]
            .as_str()
            .ok_or_else(|| err("missing default revision"))?
            .to_owned();
        let mut out = vec![];
        for p in &b.pulls {
            let pr = gh(&format!("{root}/pulls/{}", p.number)).await?;
            if pr["number"].as_u64() != Some(p.number)
                || pr["base"]["repo"]["full_name"].as_str() != Some(&b.repo)
            {
                return Err(err("PR identity mismatch"));
            }
            let merged = pr["merged"]
                .as_bool()
                .ok_or_else(|| err("missing PR merged state"))?;
            let sha = pr["merge_commit_sha"].as_str().unwrap_or("").to_owned();
            let mut on_default = false;
            if merged && !sha.is_empty() {
                let cmp = gh(&format!("{root}/compare/{sha}...{revision}")).await?;
                on_default = matches!(cmp["status"].as_str(), Some("ahead" | "identical"));
            }
            let files = pages(&format!("{root}/pulls/{}/files", p.number))
                .await?
                .iter()
                .filter_map(|f| f["filename"].as_str().map(str::to_owned))
                .collect();
            let mut checks = BTreeSet::new();
            let head = pr["head"]["sha"]
                .as_str()
                .ok_or_else(|| err("missing head SHA"))?;
            for page in 1..=100 {
                let runs = gh(&format!(
                    "{root}/commits/{head}/check-runs?per_page=100&page={page}&filter=latest"
                ))
                .await?;
                let a = runs["check_runs"]
                    .as_array()
                    .ok_or_else(|| err("missing check runs"))?;
                for c in a {
                    if c["status"] == "completed" && c["conclusion"] == "success" {
                        if let Some(n) = c["name"].as_str() {
                            checks.insert(n.into());
                        }
                    }
                }
                if a.len() < 100 {
                    break;
                }
                if page == 100 {
                    return Err(err("incomplete checks"));
                }
            }
            // Legacy status contexts count only when their latest state is success.
            let status = gh(&format!("{root}/commits/{head}/status?per_page=100")).await?;
            if status["total_count"].as_u64().unwrap_or(0) > 100 {
                return Err(err("incomplete legacy statuses"));
            }
            for c in status["statuses"]
                .as_array()
                .ok_or_else(|| err("missing statuses"))?
            {
                if c["state"] == "success" {
                    if let Some(n) = c["context"].as_str() {
                        checks.insert(n.into());
                    }
                }
            }
            out.push(Observation {
                number: p.number,
                state: pr["state"].as_str().unwrap_or("").into(),
                merged,
                base: pr["base"]["ref"].as_str().unwrap_or("").into(),
                merge_sha: sha,
                on_default,
                files,
                checks,
            });
        }
        Ok((default, revision, out))
    }
    async fn measure(&self, b: &Binding, revision: &str) -> Result<Vec<Evidence>> {
        if b.requirements.is_empty() {
            return Ok(vec![]);
        }
        let root = std::env::var_os("CONDUIT_COMPLETION_EVIDENCE_ROOT")
            .ok_or_else(|| err("trusted evidence root not configured"))?;
        measure_artifacts(b, revision, Path::new(&root))
    }
}

/// Read-only fixed adapter. No subprocess, shell, network or credential inheritance.
fn measure_artifacts(b: &Binding, revision: &str, root: &Path) -> Result<Vec<Evidence>> {
    let root = root.canonicalize()?;
    let mut evidence = vec![];
    for r in &b.requirements {
        let path = root.join(&r.artifact).canonicalize()?;
        if !path.starts_with(&root) {
            return Err(err("artifact escapes trusted root"));
        }
        let bytes = std::fs::read(&path)?;
        let v: Value = serde_json::from_slice(&bytes)?;
        if v["task_id"].as_str() != Some(&b.task_id)
            || v["revision"].as_str() != Some(revision)
            || v["run_id"].as_str() != Some(&r.run_id)
            || v["state"] != "finished"
        {
            return Err(err(
                "artifact is not a finished measurement for this task/run/revision",
            ));
        }
        if r.kind == "deployed"
            && !v["deployment_url"]
                .as_str()
                .is_some_and(|s| s.starts_with("https://"))
        {
            return Err(err("deployed acceptance requires deployment URL"));
        }
        let n = v["measurements"][&r.metric]
            .as_f64()
            .filter(|n| n.is_finite())
            .ok_or_else(|| err("missing actual measured result"))?;
        evidence.push(Evidence {
            kind: r.kind.clone(),
            metric: r.metric.clone(),
            value: n,
            output_sha256: digest(&bytes),
            accepted: !r.min.is_some_and(|min| n < min) && !r.max.is_some_and(|max| n > max),
        });
    }
    Ok(evidence)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "record")]
enum Record {
    Bound {
        binding: Binding,
        baseline: Value,
    },
    Intent {
        token: String,
        from: String,
        to: String,
    },
    Receipt {
        token: String,
        remote: Value,
    },
}
fn fingerprint(v: &Value) -> Value {
    json!({"name":v["name"],"description":v["description"],"status":v["status"]})
}
fn label(v: &Value) -> &str {
    v["status"]["label"].as_str().unwrap_or("")
}
fn record(log: &mut RecordLog, r: &Record) -> Result<()> {
    log.append(&serde_json::to_vec(r)?)?;
    log.sync()?;
    Ok(())
}
fn records(log: &mut RecordLog) -> Result<Vec<Record>> {
    log.read_new()?
        .iter()
        .map(|b| Ok(serde_json::from_slice(b)?))
        .collect()
}

/// An advisory lease covers bind, observation, remote write and fsynced receipt.
/// The log remains authoritative across process restarts and event reordering.
pub struct Session {
    log: RecordLog,
    _lease: std::fs::File,
    records: Vec<Record>,
}
impl Session {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let lease = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_extension("completion.lock"))?;
        lease
            .try_lock()
            .map_err(|_| err("completion key already leased"))?;
        let mut log = RecordLog::open(path, FsyncPolicy::EveryRecord)?;
        let mut records = records(&mut log)?;
        // An explicit owner amendment starts a new criteria generation; old generations remain in the log.
        if let Some(index) = records
            .iter()
            .rposition(|r| matches!(r, Record::Bound { .. }))
        {
            records.drain(..index);
        }
        Ok(Self {
            log,
            _lease: lease,
            records,
        })
    }
    pub async fn bind(&mut self, b: Binding, t: &impl Tracker) -> Result<()> {
        b.validate()?;
        if let Some(Record::Bound { binding, .. }) = self.records.first() {
            if binding == &b {
                return Ok(());
            }
            return Err(err(
                "binding immutable: use explicit owner-reviewed new key for changed criteria",
            ));
        }
        let baseline = t.read(&b.task_id).await?;
        if baseline["id"].as_str() != Some(&b.task_id) || label(&baseline).is_empty() {
            return Err(err("bound task readback missing identity/status"));
        }
        let r = Record::Bound {
            binding: b,
            baseline: fingerprint(&baseline),
        };
        record(&mut self.log, &r)?;
        self.records.push(r);
        Ok(())
    }
    /// Owner-only CLI operation for a new PR, changed run id or revised acceptance criteria.
    /// Normal events never amend a binding or infer approval from tracker text.
    pub async fn amend(&mut self, b: Binding, t: &impl Tracker) -> Result<()> {
        b.validate()?;
        let old = self.binding()?;
        if b.task_id != old.task_id || b.repo != old.repo {
            return Err(err("amend cannot change bound identity"));
        }
        if b == old {
            return Ok(());
        }
        let baseline = t.read(&b.task_id).await?;
        let r = Record::Bound {
            binding: b,
            baseline: fingerprint(&baseline),
        };
        record(&mut self.log, &r)?;
        self.records.clear();
        self.records.push(r);
        Ok(())
    }
    pub fn binding(&self) -> Result<Binding> {
        match self.records.first() {
            Some(Record::Bound { binding, .. }) => Ok(binding.clone()),
            _ => Err(err("no bound task")),
        }
    }
    /// Shared lifecycle/backfill path. Do not accept a terminal state from the caller.
    pub async fn reconcile(&mut self, t: &impl Tracker, s: &impl Source) -> Result<Value> {
        let (b, baseline) = match self.records.first() {
            Some(Record::Bound { binding, baseline }) => (binding.clone(), baseline.clone()),
            _ => return Err(err("no binding")),
        };
        let (default, revision, pulls) = s.observe(&b).await?;
        let mut decision = decide(&b, &default, &pulls);
        let evidence = if decision.state == "delivered" {
            match s.measure(&b, &revision).await {
                Ok(e) => e,
                Err(_) => {
                    decision.state = "open_follow_up".into();
                    decision
                        .reasons
                        .push("acceptance/deployment/experiment evidence missing or failed".into());
                    vec![]
                }
            }
        } else {
            vec![]
        };
        if evidence.iter().any(|e| !e.accepted) {
            decision.state = "open_follow_up".into();
            decision
                .reasons
                .push("measured result missed acceptance; corrective continuation required".into());
        }
        let payload = json!({"task_id":b.task_id,"repo":b.repo,"default":default,"revision":revision,"decision":decision,"observations":pulls,"evidence":evidence});
        let token = format!(
            "telos-completion:{}",
            digest(&serde_json::to_vec(&payload)?)
        );
        let current = t.read(&b.task_id).await?;
        let current_fp = fingerprint(&current);
        let last = self
            .records
            .iter()
            .rev()
            .find_map(|r| {
                if let Record::Receipt { remote, .. } = r {
                    Some(remote)
                } else {
                    None
                }
            })
            .unwrap_or(&baseline);
        let intended = self.records.iter().rev().find_map(|r| {
            if let Record::Intent {
                token: tok,
                from,
                to,
            } = r
            {
                Some((tok, from, to))
            } else {
                None
            }
        });
        // A remote status write followed by a crash can be adopted, never blindly repeated.
        let recovering = intended.is_some_and(|(tok, _, to)| {
            tok == &token
                && label(&current) == to
                && current["name"] == last["name"]
                && current["description"] == last["description"]
        });
        if current_fp != *last && !recovering {
            return Ok(json!({"state":"human_override","readback":current_fp,"decision":payload}));
        }
        if self
            .records
            .iter()
            .any(|r| matches!(r,Record::Receipt{token:tok,..} if tok==&token))
        {
            return Ok(json!({"state":"duplicate","readback":current_fp,"decision":payload}));
        }
        let to = if decision.state == "delivered" && b.allow_complete {
            current["available_statuses"]
                .as_array()
                .and_then(|a| {
                    a.iter()
                        .find(|v| v["closed"] == true && v["value"] == "done")
                })
                .and_then(|v| v["label"].as_str())
                .ok_or_else(|| err("task has no configured done status"))?
                .to_owned()
        } else {
            label(&current).to_owned()
        };
        if !self
            .records
            .iter()
            .any(|r| matches!(r,Record::Intent{token:tok,..} if tok==&token))
        {
            let r = Record::Intent {
                token: token.clone(),
                from: label(&current).into(),
                to: to.clone(),
            };
            record(&mut self.log, &r)?;
            self.records.push(r);
        }
        // Intent is durable before the first remote mutation; marker lookup recovers crash-after-note.
        let comments = t.comments(&b.task_id).await?;
        if comments.contains("telos-completion:hold") {
            return Ok(
                json!({"state":"human_override","reason":"completion hold comment","readback":current_fp}),
            );
        }
        if !comments.contains(&token) {
            t.note(
                &b.task_id,
                &format!("{token}\n{}", serde_json::to_string(&payload)?),
            )
            .await?;
        }
        let before = t.read(&b.task_id).await?;
        if fingerprint(&before) != current_fp {
            return Ok(json!({"state":"human_override","readback":fingerprint(&before)}));
        }
        if label(&before) != to {
            t.status(&b.task_id, &to).await?;
        }
        let after = t.read(&b.task_id).await?;
        if label(&after) != to
            || after["name"] != before["name"]
            || after["description"] != before["description"]
        {
            return Err(err(
                "remote task readback differs from intended result; receipt not acknowledged",
            ));
        }
        let r = Record::Receipt {
            token,
            remote: fingerprint(&after),
        };
        record(&mut self.log, &r)?;
        self.records.push(r);
        Ok(json!({"state":decision.state,"readback":fingerprint(&after),"decision":payload}))
    }
}

/// Provider config is the existing house service injection, never a copied token file.
pub fn provider_from_env() -> Result<OperatelyProvider> {
    let url = std::env::var("CONDUIT_OUTBOX_PROVIDER_URL")?;
    let name =
        std::env::var("CONDUIT_OUTBOX_TOKEN_ENV").unwrap_or_else(|_| "OPERATELY_API_KEY".into());
    let token = std::env::var(name).map_err(|_| err("service token not injected"))?;
    if url.trim().is_empty() || token.trim().is_empty() {
        return Err(err("empty service configuration"));
    }
    Ok(OperatelyProvider::new(url, token))
}

#[cfg(test)]
#[path = "completion_artifact_tests.rs"]
mod artifact_tests;
#[cfg(test)]
#[path = "completion_tests.rs"]
mod tests;
