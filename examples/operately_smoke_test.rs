//! Read-only smoke test against a real Operately deployment. Exercises the
//! same generated client `task_bus::OperatelyProvider` wraps, without going
//! through the trait — this is here to answer "does auth + the wire shape
//! actually work end to end", not to test `task_bus` itself (see its own
//! unit tests for that).
//!
//! Deliberately does not call `create` or `set_status`: those write a real,
//! visible object into a live Operately org other people use. Run this to
//! prove the read path; only exercise the write paths with an explicit
//! go-ahead against a disposable project.
//!
//! ```text
//! OPERATELY_API_KEY=... OPERATELY_BASE_URL=https://projects.tas.twn.network \
//!     cargo run --example operately_smoke_test
//! ```

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let token = std::env::var("OPERATELY_API_KEY")
        .map_err(|_| "OPERATELY_API_KEY must be set (never hardcode it here)")?;
    let base_url = std::env::var("OPERATELY_BASE_URL")
        .unwrap_or_else(|_| "https://projects.tas.twn.network".to_string());

    let client = operately_sdk::OperatelyClient::new(&base_url, &token);

    let companies = client
        .companies_list(&operately_sdk::CompaniesListInput::default())
        .await?
        .companies
        .unwrap_or_default();
    println!("companies visible to this token: {}", companies.len());
    for c in &companies {
        println!("  - {}", c.name.as_deref().unwrap_or("<unnamed>"));
    }

    let projects = client
        .projects_list(&operately_sdk::ProjectsListInput::default())
        .await?
        .projects
        .unwrap_or_default();
    println!("projects visible to this token: {}", projects.len());
    for p in &projects {
        println!(
            "  - {} ({})",
            p.name.as_deref().unwrap_or("<unnamed>"),
            p.id.as_deref().unwrap_or("<no id>")
        );
    }

    let Some(project_id) = projects.iter().find_map(|p| p.id.clone()) else {
        println!("no project with an id visible to this token — stopping before task_bus::list");
        return Ok(());
    };

    use conduit::task_bus::TaskProvider;
    let provider = conduit::task_bus::OperatelyProvider::new(&base_url, &token);
    let tasks = provider.list(&project_id).await?;
    println!("task_bus::list on {project_id}: {} task(s)", tasks.len());
    for t in &tasks {
        println!(
            "  - {} [{}] {}",
            t.id,
            t.status_label.as_deref().unwrap_or("<no status>"),
            t.title
        );
    }

    Ok(())
}
