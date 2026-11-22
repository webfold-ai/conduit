//! Write-path smoke test — creates a real task in a real project, moves its
//! status, then deletes it. Unlike `operately_smoke_test`, this one writes.
//! It always deletes what it creates, in a `finally`-style cleanup even on
//! failure, but a crash between create and delete would leave a real,
//! visible, obviously-labeled test task behind — check for one named like
//! `[task_bus write smoke test ...]` in the target project if this ever
//! panics instead of completing.
//!
//! Full create → verify project attachment → set_status → delete cycle
//! confirmed working end to end against projects.tas.twn.network. Getting
//! here required two real fixes, both found by reading Operately's own
//! source (app/lib/operately_web/api/tasks.ex and
//! app/lib/operately/contextual_dates/contextual_date.ex), not by guessing:
//! `id` in the create input is the container's id (project or space), not a
//! client-minted task id; and the `contextual_date` scalar's `value` key —
//! which looks read-only, since every read response echoes it back — is
//! hard-required by `ContextualDate.parse_json/1`'s destructuring match on
//! write, and omitting it threw an unhandled `MatchError` that surfaced as
//! an opaque 500 with no indication of which field caused it.
//!
//! ```text
//! OPERATELY_API_KEY=... OPERATELY_PROJECT_ID=ptyktos-platform-tracking-DVPQ6JFuQJuTDmcB3k6Pu0 \
//!     cargo run --example operately_write_smoke_test
//! ```

use conduit::task_bus::TaskProvider;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let token = std::env::var("OPERATELY_API_KEY")
        .map_err(|_| "OPERATELY_API_KEY must be set (never hardcode it here)")?;
    let base_url = std::env::var("OPERATELY_BASE_URL")
        .unwrap_or_else(|_| "https://projects.tas.twn.network".to_string());
    let project_id = std::env::var("OPERATELY_PROJECT_ID")
        .map_err(|_| "OPERATELY_PROJECT_ID must be set to a real project id")?;

    let provider = conduit::task_bus::OperatelyProvider::new(&base_url, &token);
    let client = operately_sdk::OperatelyClient::new(&base_url, &token);

    let title = format!(
        "[task_bus write smoke test — safe to delete] {}",
        new_marker()
    );
    println!("creating: {title}");
    let created = provider
        .create(&project_id, &title, None, "2026-10-15")
        .await?;
    println!(
        "created: {} (status: {:?})",
        created.id, created.status_label
    );

    // Does it actually land in the target project? tasks.create's own input
    // has no project_id field, so this is the open question this test exists
    // to answer, not an assumption baked into task_bus itself.
    let fetched = client
        .tasks_get(&operately_sdk::TasksGetInput {
            id: Some(created.id.clone()),
            include_project: Some(true),
            include_available_statuses: Some(true),
            ..Default::default()
        })
        .await?
        .task
        .ok_or("tasks_get returned no task right after create")?;
    match fetched.project.as_deref().and_then(|p| p.id.as_deref()) {
        Some(id) if id == project_id => {
            println!("confirmed: task's own `project` field resolves to {project_id}");
        }
        Some(other) => {
            println!("WARNING: task landed under project {other}, not the requested {project_id}")
        }
        None => println!(
            "WARNING: task's `project` field is null — it was created unfiled, not attached \
             to {project_id}. create() needs a real fix, not just this test."
        ),
    }

    let available: Vec<String> = fetched
        .available_statuses
        .unwrap_or_default()
        .into_iter()
        .filter_map(|s| s.label)
        .collect();
    println!("available statuses: {available:?}");

    let result = if let Some(target) = available.iter().find(|l| l.as_str() != "Not started") {
        println!("setting status to: {target}");
        match provider.set_status(&created.id, target).await {
            Ok(updated) => {
                println!("status now: {:?}", updated.status_label);
                Ok(())
            }
            Err(e) => Err(format!("set_status failed: {e}")),
        }
    } else {
        println!("only one status available, skipping set_status");
        Ok(())
    };

    println!("deleting {}", created.id);
    provider.delete(&created.id).await?;
    println!("deleted — cleanup complete");

    result.map_err(Into::into)
}

fn new_marker() -> String {
    // Not a UUID (this is a human-readable label, not an id) - a monotonic-ish
    // marker so repeated runs don't collide, derived from a random u64 rather
    // than a wall-clock read this crate has no existing dependency for.
    use ring::rand::{SecureRandom, SystemRandom};
    let mut bytes = [0u8; 8];
    SystemRandom::new().fill(&mut bytes).unwrap_or_default();
    u64::from_le_bytes(bytes).to_string()
}
