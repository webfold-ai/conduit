//! The normal production driver must invoke the completion entry point, not only a CLI test.
use super::*;
use crate::task_bus::{TaskBusError, TaskRef};
struct Tick(Arc<AtomicU64>);
impl TaskProvider for Tick {
    async fn reconcile_bound(&self) -> Result<(), TaskBusError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn list(&self, _: &str) -> Result<Vec<TaskRef>, TaskBusError> {
        Ok(vec![])
    }
    async fn create(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: &str,
    ) -> Result<TaskRef, TaskBusError> {
        unreachable!()
    }
    async fn set_status(&self, _: &str, _: &str) -> Result<TaskRef, TaskBusError> {
        unreachable!()
    }
    async fn delete(&self, _: &str) -> Result<(), TaskBusError> {
        unreachable!()
    }
    async fn add_comment(&self, _: &str, _: &str) -> Result<(), TaskBusError> {
        unreachable!()
    }
}
#[tokio::test]
async fn normal_driver_pass_invokes_bound_completion_and_stops() {
    let dir = tempfile::tempdir().unwrap();
    let ticks = Arc::new(AtomicU64::new(0));
    let (stop, rx) = watch::channel(false);
    let driver = Driver::open(
        &dir.path().join("outbox.log"),
        OutboxConfig::new("project", "2026-12-31"),
        Tick(ticks.clone()),
        Tuning {
            interval: Duration::from_millis(5),
            ..Tuning::default()
        },
        Arc::default(),
        Arc::new(|_| {}),
        rx,
    )
    .unwrap();
    let join = tokio::spawn(driver.run());
    tokio::time::timeout(Duration::from_secs(2), async {
        while ticks.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    stop.send(true).unwrap();
    assert_eq!(join.await.unwrap(), DriverExit::Stopped);
}
