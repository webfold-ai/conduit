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

use ring::rand::{SecureRandom, SystemRandom};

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
    #[error("could not generate a random task id")]
    IdGeneration,
}

/// A tracker that can create, list, and move tasks. Operately is the only
/// real implementation ([`OperatelyProvider`]). A Linear or Jira provider
/// means implementing this trait against their own API from scratch — there
/// is no shared plumbing here beyond the trait shape itself.
#[allow(async_fn_in_trait)]
pub trait TaskProvider {
    async fn create(
        &self,
        project_id: &str,
        title: &str,
        assignee_id: Option<&str>,
    ) -> Result<TaskRef, TaskBusError>;

    async fn list(&self, project_id: &str) -> Result<Vec<TaskRef>, TaskBusError>;

    /// Moves a task to the status whose label matches `status_label`
    /// case-insensitively, among that task's own `available_statuses`.
    /// Never guesses or creates a new status — a project's status set is
    /// operator-configured in Operately, not something this bus invents.
    async fn set_status(&self, task_id: &str, status_label: &str) -> Result<TaskRef, TaskBusError>;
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

/// A fresh RFC 4122 v4 UUID string. Operately's `tasks.create` endpoint takes
/// a client-minted id rather than assigning one server-side (confirmed
/// against the generated `TasksCreateInput`) — this hand-rolls the sixteen
/// random bytes via `ring` (already a conduit dependency; no new crate for
/// sixteen bytes and two bit-twiddles) rather than reaching for the `uuid`
/// crate for one function.
fn new_task_id() -> Result<String, TaskBusError> {
    let mut bytes = [0u8; 16];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| TaskBusError::IdGeneration)?;
    bytes[6] = (bytes[6] & 0x0F) | 0x40; // version 4
    bytes[8] = (bytes[8] & 0x3F) | 0x80; // variant 10
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3],
        bytes[4], bytes[5],
        bytes[6], bytes[7],
        bytes[8], bytes[9],
        bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    ))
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
    ) -> Result<TaskRef, TaskBusError> {
        let input = operately_sdk::TasksCreateInput {
            r#type: Some(operately_sdk::TaskType::Project),
            id: Some(new_task_id()?),
            milestone_id: None,
            name: Some(title.to_string()),
            assignee_id: assignee_id.map(str::to_string),
            assignee_ids: None,
            description: None,
            due_date: None,
            status: None,
        };
        let _ = project_id; // Operately's tasks.create takes no project_id directly — a task
                             // attaches to a project via `milestone_id`, which this first slice
                             // leaves unset (an unfiled project-level task). Kept as a parameter
                             // on the trait so callers don't need to know that yet, and so a
                             // future milestone-aware create doesn't change the trait's shape.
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_ids_are_well_formed_v4_uuids_and_unique() {
        let a = new_task_id().unwrap();
        let b = new_task_id().unwrap();
        assert_ne!(a, b);
        for id in [&a, &b] {
            let parts: Vec<&str> = id.split('-').collect();
            assert_eq!(parts.len(), 5, "{id} should have 5 hyphen-separated groups");
            assert_eq!(
                [parts[0].len(), parts[1].len(), parts[2].len(), parts[3].len(), parts[4].len()],
                [8, 4, 4, 4, 12]
            );
            assert!(parts[2].starts_with('4'), "{id} must be version 4");
            let variant_nibble = u8::from_str_radix(&parts[3][0..1], 16).unwrap();
            assert!(
                (0x8..=0xB).contains(&variant_nibble),
                "{id} must have an RFC 4122 variant nibble"
            );
        }
    }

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
