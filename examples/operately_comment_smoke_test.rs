//! Verifies `TaskProvider::add_comment` end to end: creates a real task,
//! posts a progress note, confirms it's really there via a direct
//! comments.list call, then deletes the task. Cleans up after itself.

use conduit::task_bus::TaskProvider;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let token = std::env::var("OPERATELY_API_KEY")?;
    let base_url = std::env::var("OPERATELY_BASE_URL")
        .unwrap_or_else(|_| "https://projects.tas.twn.network".to_string());
    let project_id = std::env::var("OPERATELY_PROJECT_ID")?;

    let provider = conduit::task_bus::OperatelyProvider::new(&base_url, &token);
    let client = operately_sdk::OperatelyClient::new(&base_url, &token);

    let created = provider
        .create(
            &project_id,
            "[task_bus add_comment smoke test - safe to delete]",
            None,
            "2026-10-15",
        )
        .await?;
    println!("created: {}", created.id);

    let result = run_body(&provider, &client, &created.id).await;

    println!("deleting {}", created.id);
    provider.delete(&created.id).await?;
    println!("deleted - cleanup complete");

    result?;
    Ok(())
}

async fn run_body(
    provider: &conduit::task_bus::OperatelyProvider,
    client: &operately_sdk::OperatelyClient,
    task_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    provider
        .add_comment(
            task_id,
            "pi agent progress note: started work, ~15m elapsed",
        )
        .await?;
    println!("comment posted");

    let comments = client
        .comments_list(&operately_sdk::CommentsListInput {
            entity_id: Some(task_id.to_string()),
            entity_type: Some(operately_sdk::CommentListEntityType::ProjectTask),
        })
        .await?
        .comments
        .unwrap_or_default();
    println!("comments on task: {}", comments.len());
    for c in &comments {
        println!("  - {:?}", c.content);
    }

    if comments.is_empty() {
        return Err("expected at least one comment after add_comment".into());
    }
    Ok(())
}
