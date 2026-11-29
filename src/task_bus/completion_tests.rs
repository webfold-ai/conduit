use super::*;
use std::cell::RefCell;
fn binding() -> Binding {
    Binding {
        task_id: "task-70".into(),
        repo: "owner/repo".into(),
        pulls: vec![Pull {
            number: 1,
            superseded_by: None,
        }],
        required_paths: BTreeSet::from(["src/fix.rs".into()]),
        required_checks: BTreeSet::from(["test".into()]),
        requirements: vec![],
        run_revision: None,
        allow_complete: true,
    }
}
fn observation() -> Observation {
    Observation {
        number: 1,
        state: "closed".into(),
        merged: true,
        base: "main".into(),
        merge_sha: "abc".into(),
        on_default: true,
        files: BTreeSet::from(["src/fix.rs".into()]),
        checks: BTreeSet::from(["test".into()]),
    }
}
fn task() -> Value {
    json!({"id":"task-70","name":"fix","description":"deliver fix","type":"space","status":{"label":"In progress","value":"in_progress","closed":false},"available_statuses":[{"label":"Done","value":"done","closed":true}]})
}
struct Fake {
    task: RefCell<Value>,
    notes: RefCell<Vec<String>>,
    writes: RefCell<usize>,
    crash_note: RefCell<bool>,
    crash_status: RefCell<bool>,
}
impl Fake {
    fn new() -> Self {
        Self {
            task: RefCell::new(task()),
            notes: RefCell::new(vec![]),
            writes: RefCell::new(0),
            crash_note: RefCell::new(false),
            crash_status: RefCell::new(false),
        }
    }
}
impl Tracker for Fake {
    async fn read(&self, _: &str) -> Result<Value> {
        Ok(self.task.borrow().clone())
    }
    async fn comments(&self, _: &str) -> Result<String> {
        Ok(self.notes.borrow().join("\n"))
    }
    async fn note(&self, _: &str, text: &str) -> Result<()> {
        self.notes.borrow_mut().push(text.into());
        if *self.crash_note.borrow() {
            *self.crash_note.borrow_mut() = false;
            return Err(err("crash after remote note"));
        }
        Ok(())
    }
    async fn status(&self, _: &str, label: &str) -> Result<()> {
        self.task.borrow_mut()["status"] = json!({"label":label,"value":"done","closed":true});
        *self.writes.borrow_mut() += 1;
        if *self.crash_status.borrow() {
            *self.crash_status.borrow_mut() = false;
            return Err(err("crash after remote status"));
        }
        Ok(())
    }
}
struct Observed {
    pulls: Vec<Observation>,
    bad_measurement: bool,
}
impl Observed {
    fn good() -> Self {
        Self {
            pulls: vec![observation()],
            bad_measurement: false,
        }
    }
}
impl Source for Observed {
    async fn observe(&self, _: &Binding) -> Result<(String, String, Vec<Observation>)> {
        Ok(("main".into(), "def".into(), self.pulls.clone()))
    }
    async fn measure(&self, _: &Binding, _: &str) -> Result<Vec<Evidence>> {
        if self.bad_measurement {
            return Err(err("missing experiment"));
        }
        Ok(vec![])
    }
}
struct LocalArtifact(std::path::PathBuf);
impl Source for LocalArtifact {
    async fn observe(&self, b: &Binding) -> Result<(String, String, Vec<Observation>)> {
        Github.observe(b).await // run-only: no GitHub call or fabricated PR
    }
    async fn measure(&self, b: &Binding, revision: &str) -> Result<Vec<Evidence>> {
        measure_artifacts(b, revision, &self.0)
    }
}
#[tokio::test]
async fn finished_run_without_pr_records_actual_failure_then_corrective_result() {
    let dir = tempfile::tempdir().unwrap();
    let mut b = binding();
    b.pulls.clear();
    b.required_paths.clear();
    b.required_checks.clear();
    b.run_revision = Some("abc".into());
    b.requirements = vec![Requirement {
        kind: "experiment".into(),
        artifact: "result.json".into(),
        run_id: "X-precond".into(),
        metric: "loss".into(),
        min: None,
        max: Some(0.5),
    }];
    let t = Fake::new();
    let mut s = Session::open(&dir.path().join("run.log")).unwrap();
    s.bind(b, &t).await.unwrap();
    let result = |loss: f64| json!({"task_id":"task-70","revision":"abc","run_id":"X-precond","state":"finished","measurements":{"loss":loss}});
    std::fs::write(dir.path().join("result.json"), result(0.8).to_string()).unwrap();
    let d = s
        .reconcile(&t, &LocalArtifact(dir.path().into()))
        .await
        .unwrap();
    assert_eq!(d["state"], "open_follow_up");
    assert_eq!(d["decision"]["evidence"][0]["value"], 0.8);
    assert_eq!(*t.writes.borrow(), 0);
    std::fs::write(dir.path().join("result.json"), result(0.4).to_string()).unwrap();
    let d = s
        .reconcile(&t, &LocalArtifact(dir.path().into()))
        .await
        .unwrap();
    assert_eq!(d["state"], "delivered");
    assert_eq!(d["decision"]["evidence"][0]["value"], 0.4);
    assert_eq!(*t.writes.borrow(), 1);
}

#[test]
fn closed_unmerged_never_delivers_or_cancels() {
    let mut o = observation();
    o.merged = false;
    let d = decide(&binding(), "main", &[o]);
    assert_eq!(d.state, "open_follow_up");
    assert_eq!(d.pulls[0].1, "closed_unmerged");
}
#[test]
fn side_branch_or_missing_ancestry_not_delivery() {
    for base in ["release", "main"] {
        let mut o = observation();
        o.base = base.into();
        o.on_default = false;
        assert_eq!(decide(&binding(), "main", &[o]).state, "open_follow_up");
    }
}
#[test]
fn scope_checks_and_all_prs_required() {
    let b = binding();
    let mut o = observation();
    o.files.clear();
    assert_eq!(decide(&b, "main", &[o]).state, "open_follow_up");
    let mut o = observation();
    o.checks.clear();
    assert_eq!(decide(&b, "main", &[o]).state, "open_follow_up");
    let mut b = b;
    b.pulls.push(Pull {
        number: 2,
        superseded_by: None,
    });
    assert_eq!(decide(&b, "main", &[observation()]).state, "open_follow_up");
}
#[test]
fn explicit_supersession_requires_bound_active_replacement() {
    let mut b = binding();
    b.pulls[0].superseded_by = Some(2);
    assert!(b.validate().is_err());
    b.pulls.push(Pull {
        number: 2,
        superseded_by: None,
    });
    b.validate().unwrap();
    let mut o = observation();
    o.number = 2;
    let d = decide(&b, "main", &[o]);
    assert_eq!(d.state, "delivered");
    assert_eq!(d.pulls[0].1, "superseded");
}
#[tokio::test]
async fn real_log_reopen_and_duplicate_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key.log");
    let t = Fake::new();
    {
        let mut s = Session::open(&path).unwrap();
        s.bind(binding(), &t).await.unwrap();
        assert_eq!(
            s.reconcile(&t, &Observed::good()).await.unwrap()["state"],
            "delivered"
        );
    }
    let mut s = Session::open(&path).unwrap();
    assert_eq!(
        s.reconcile(&t, &Observed::good()).await.unwrap()["state"],
        "duplicate"
    );
    assert_eq!(t.notes.borrow().len(), 1);
    assert_eq!(*t.writes.borrow(), 1);
}
#[tokio::test]
async fn crash_after_note_is_adopted_without_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key.log");
    let t = Fake::new();
    *t.crash_note.borrow_mut() = true;
    {
        let mut s = Session::open(&path).unwrap();
        s.bind(binding(), &t).await.unwrap();
        assert!(s.reconcile(&t, &Observed::good()).await.is_err());
    }
    let mut s = Session::open(&path).unwrap();
    s.reconcile(&t, &Observed::good()).await.unwrap();
    assert_eq!(t.notes.borrow().len(), 1);
    assert_eq!(*t.writes.borrow(), 1);
}
#[tokio::test]
async fn crash_after_status_is_adopted_without_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key.log");
    let t = Fake::new();
    *t.crash_status.borrow_mut() = true;
    {
        let mut s = Session::open(&path).unwrap();
        s.bind(binding(), &t).await.unwrap();
        assert!(s.reconcile(&t, &Observed::good()).await.is_err());
    }
    let mut s = Session::open(&path).unwrap();
    assert_eq!(
        s.reconcile(&t, &Observed::good()).await.unwrap()["state"],
        "delivered"
    );
    assert_eq!(t.notes.borrow().len(), 1);
    assert_eq!(*t.writes.borrow(), 1);
}
#[tokio::test]
async fn human_override_before_write_and_after_reopen_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Session::open(&dir.path().join("k.log")).unwrap();
    let t = Fake::new();
    s.bind(binding(), &t).await.unwrap();
    t.task.borrow_mut()["status"]["label"] = json!("On hold");
    assert_eq!(
        s.reconcile(&t, &Observed::good()).await.unwrap()["state"],
        "human_override"
    );
    assert!(t.notes.borrow().is_empty());
    assert_eq!(*t.writes.borrow(), 0);
}
#[tokio::test]
async fn failed_experiment_stays_open_and_reordered_wakeup_fetches_current() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Session::open(&dir.path().join("k.log")).unwrap();
    let t = Fake::new();
    s.bind(binding(), &t).await.unwrap();
    let mut source = Observed::good();
    source.bad_measurement = true;
    assert_eq!(
        s.reconcile(&t, &source).await.unwrap()["state"],
        "open_follow_up"
    );
    assert_eq!(*t.writes.borrow(), 0);
    source.bad_measurement = false;
    assert_eq!(
        s.reconcile(&t, &source).await.unwrap()["state"],
        "delivered"
    );
    assert_eq!(*t.writes.borrow(), 1);
    t.task.borrow_mut()["status"] = task()["status"].clone();
    assert_eq!(
        s.reconcile(&t, &source).await.unwrap()["state"],
        "human_override"
    );
    assert_eq!(*t.writes.borrow(), 1);
}
#[tokio::test]
async fn lease_and_binding_prevent_cross_task_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key.log");
    let mut s = Session::open(&path).unwrap();
    assert!(Session::open(&path).is_err());
    let t = Fake::new();
    s.bind(binding(), &t).await.unwrap();
    let mut b = binding();
    b.task_id = "other".into();
    assert!(s.bind(b, &t).await.is_err());
}
