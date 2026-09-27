//! A provider-abstracted task bus. Operately is the first, real backend
//! (`github.com/TWN-Systems/operately-rs`'s generated client) — the natural home
//! for this given conduit already federates external systems for `hub` (see
//! ARCHITECTURE.md, which names `operatelymcp` integration explicitly). Linear
//! and Jira are the reason [`TaskProvider`] is a trait and not a bare struct:
//! this is the seam for them, not a claim they already work. Nothing in this
//! module fakes a Linear/Jira implementation to look complete — there isn't
//! one, and there won't be until someone writes it against their own API.
//!
//! This intentionally does not replace `gateway::meta::company::Company`'s
//! local `Ticket`/`Agent`/`Budget`/`RunRecord` state machine (syndesi's own
//! `meta.rs`) — that state machine enforces agent-pause and budget-cap checks
//! and owns ticket locking, which have no external-provider equivalent and no
//! clean abstraction shape yet. This module is where a local ticket gets
//! *mirrored* to an external tracker, not a replacement for the local one.

/// A task as seen through the bus, independent of which provider holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRef {
    pub id: String,
    pub title: String,
    pub status_label: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum TaskBusError {
    #[error("operately api error: {0}")]
    Operately(#[from] operately_sdk::Error),
    #[error("task {task_id} has no status matching {wanted:?} in its available_statuses")]
    NoMatchingStatus { task_id: String, wanted: String },
    #[error("provider returned no task for this call")]
    EmptyResponse,
}

/// A tracker that can create, list, and move tasks. Operately is the only
/// real implementation ([`OperatelyProvider`]). A Linear or Jira provider
/// means implementing this trait against their own API from scratch — there
/// is no shared plumbing here beyond the trait shape itself.
#[allow(async_fn_in_trait)]
pub trait TaskProvider {
    /// `due_date` is required (the live server rejects a create call missing
    /// it with a 400 `"Missing required fields: due_date"`, confirmed
    /// against a real call) — a plain `YYYY-MM-DD` string; the provider
    /// wraps it into Operately's real `contextual_date` shape
    /// (`{date, date_type}`), confirmed against a live response.
    async fn create(
        &self,
        project_id: &str,
        title: &str,
        assignee_id: Option<&str>,
        due_date: &str,
    ) -> Result<TaskRef, TaskBusError>;

    async fn list(&self, project_id: &str) -> Result<Vec<TaskRef>, TaskBusError>;

    /// Moves a task to the status whose label matches `status_label`
    /// case-insensitively, among that task's own `available_statuses`.
    /// Never guesses or creates a new status — a project's status set is
    /// operator-configured in Operately, not something this bus invents.
    async fn set_status(&self, task_id: &str, status_label: &str) -> Result<TaskRef, TaskBusError>;

    async fn delete(&self, task_id: &str) -> Result<(), TaskBusError>;
}

/// Real Operately backend, over `operately_sdk::OperatelyClient`.
pub struct OperatelyProvider {
    client: operately_sdk::OperatelyClient,
}

impl OperatelyProvider {
    #[must_use]
    pub fn new(base_url: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            client: operately_sdk::OperatelyClient::new(base_url, token),
        }
    }
}

fn task_ref_from(task: operately_sdk::Task) -> Result<TaskRef, TaskBusError> {
    Ok(TaskRef {
        id: task.id.ok_or(TaskBusError::EmptyResponse)?,
        title: task.name.unwrap_or_default(),
        status_label: task.status.and_then(|s| s.label),
    })
}

impl TaskProvider for OperatelyProvider {
    async fn create(
        &self,
        project_id: &str,
        title: &str,
        assignee_id: Option<&str>,
        due_date: &str,
    ) -> Result<TaskRef, TaskBusError> {
        let input = operately_sdk::TasksCreateInput {
            r#type: Some(operately_sdk::TaskType::Project),
            // Confirmed against the real resolver (app/lib/operately_web/api/tasks.ex,
            // `Create.call/2`): for `type: :project` this is looked up via
            // `Steps.find_project(inputs.id)` — it's the PROJECT id, not a client-minted
            // task id. The task's own id is assigned server-side inside `create_task/2`;
            // nothing in this input ever supplies one. `milestone_id` is a real, separate,
            // genuinely-optional sub-scope within that project, validated by
            // `validate_milestone_belongs_to_project` and left unset here (an unfiled
            // project-level task) — not a required container reference.
            id: Some(project_id.to_string()),
            milestone_id: None,
            name: Some(title.to_string()),
            assignee_id: assignee_id.map(str::to_string),
            assignee_ids: None,
            description: None,
            due_date: Some(Box::new(serde_json::json!({
                "date": due_date,
                "date_type": "day",
            }))),
            status: None,
        };
        let output = self.client.tasks_create(&input).await?;
        task_ref_from(*output.task.ok_or(TaskBusError::EmptyResponse)?)
    }

    async fn list(&self, project_id: &str) -> Result<Vec<TaskRef>, TaskBusError> {
        let input = operately_sdk::TasksListInput {
            project_id: Some(project_id.to_string()),
        };
        let output = self.client.tasks_list(&input).await?;
        output
            .tasks
            .unwrap_or_default()
            .into_iter()
            .map(task_ref_from)
            .collect()
    }

    async fn set_status(&self, task_id: &str, status_label: &str) -> Result<TaskRef, TaskBusError> {
        let current = self
            .client
            .tasks_get(&operately_sdk::TasksGetInput {
                id: Some(task_id.to_string()),
                include_available_statuses: Some(true),
                ..Default::default()
            })
            .await?
            .task
            .ok_or(TaskBusError::EmptyResponse)?;

        let matched = current
            .available_statuses
            .unwrap_or_default()
            .into_iter()
            .find(|s| {
                s.label
                    .as_deref()
                    .is_some_and(|l| l.eq_ignore_ascii_case(status_label))
            })
            .ok_or_else(|| TaskBusError::NoMatchingStatus {
                task_id: task_id.to_string(),
                wanted: status_label.to_string(),
            })?;

        let output = self
            .client
            .tasks_update_status(&operately_sdk::TasksUpdateStatusInput {
                task_id: Some(task_id.to_string()),
                status: Some(Box::new(matched)),
                r#type: Some(operately_sdk::TaskType::Project),
            })
            .await?;
        task_ref_from(*output.task.ok_or(TaskBusError::EmptyResponse)?)
    }

    async fn delete(&self, task_id: &str) -> Result<(), TaskBusError> {
        self.client
            .tasks_delete(&operately_sdk::TasksDeleteInput {
                task_id: Some(task_id.to_string()),
                r#type: Some(operately_sdk::TaskType::Project),
            })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_ref_from_missing_id_is_rejected() {
        let task = operately_sdk::Task {
            id: None,
            ..Default::default()
        };
        assert!(matches!(
            task_ref_from(task),
            Err(TaskBusError::EmptyResponse)
        ));
    }

    #[test]
    fn task_ref_from_maps_name_and_status_label() {
        let task = operately_sdk::Task {
            id: Some("task-1".to_string()),
            name: Some("Ship the thing".to_string()),
            status: Some(Box::new(operately_sdk::TaskStatus {
                label: Some("In Progress".to_string()),
                ..Default::default()
            })),
            ..Default::default()
        };
        let task_ref = task_ref_from(task).unwrap();
        assert_eq!(task_ref.id, "task-1");
        assert_eq!(task_ref.title, "Ship the thing");
        assert_eq!(task_ref.status_label.as_deref(), Some("In Progress"));
    }
}
