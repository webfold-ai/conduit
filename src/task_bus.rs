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
    #[error("{0:?} is not a valid YYYY-MM-DD date")]
    InvalidDate(String),
    /// The call failed below the API (timeout, connection reset, 5xx) — the
    /// caller cannot tell whether the provider applied it.
    #[error("provider transport error: {0}")]
    Transport(String),
}

impl TaskBusError {
    /// The HTTP status of an API-level failure, if this is one.
    #[must_use]
    pub fn http_status(&self) -> Option<u16> {
        match self {
            Self::Operately(operately_sdk::Error::Api { status, .. }) => Some(*status),
            _ => None,
        }
    }

    /// The provider rejected the credential (401).
    /// Only 401 counts: a 403 (one task or project the token may not touch) is
    /// an ordinary backoff-and-retry error, not a reason to halt all delivery.
    /// Retrying a 401 with the same token cannot succeed.
    #[must_use]
    pub fn is_auth_rejection(&self) -> bool {
        self.http_status() == Some(401)
    }

    /// A fixed label for counts-only logging. Unlike `Display`, it can never
    /// carry the provider's response body (which may echo task content).
    #[must_use]
    pub fn kind_label(&self) -> &'static str {
        match self {
            Self::Operately(operately_sdk::Error::Api { .. }) => "http",
            Self::Operately(operately_sdk::Error::Transport(_)) | Self::Transport(_) => "transport",
            Self::Operately(operately_sdk::Error::Decode(_)) => "decode",
            Self::NoMatchingStatus { .. } => "no_matching_status",
            Self::EmptyResponse => "empty_response",
            Self::InvalidDate(_) => "invalid_date",
        }
    }
}

/// A tracker that can create, list, and move tasks. Operately is the only
/// real implementation ([`OperatelyProvider`]). A Linear or Jira provider
/// means implementing this trait against their own API from scratch — there
/// is no shared plumbing here beyond the trait shape itself.
#[allow(async_fn_in_trait)]
pub trait TaskProvider {
    /// Normal daemon lifecycle. Providers without completion support have no bound work.
    async fn reconcile_bound(&self) -> Result<(), TaskBusError> {
        Ok(())
    }

    /// `due_date` is required (the live server rejects a create call missing
    /// it with a 400 `"Missing required fields: due_date"`, confirmed
    /// against a real call) — a plain `YYYY-MM-DD` string; the provider
    /// wraps it into Operately's real `contextual_date` shape.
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

    /// Posts a plain-text progress note on a task — the closest thing
    /// Operately has to a per-task activity log. There is no dedicated
    /// time-tracking/timesheet concept anywhere in Operately's external API
    /// (checked the full endpoint catalog: no `time_entries`/`timesheets`
    /// namespace, nothing task-scoped beyond comments and status) — a
    /// worklog-style update is a comment, same as a human would post one.
    async fn add_comment(&self, task_id: &str, text: &str) -> Result<(), TaskBusError>;
}

/// Real Operately backend, over `operately_sdk::OperatelyClient`.
pub struct OperatelyProvider {
    client: operately_sdk::OperatelyClient,
}

#[path = "task_bus/completion.rs"]
pub mod completion;

impl OperatelyProvider {
    /// Current task, including its configured status set. Completion must read before and after writes.
    pub async fn read_task(&self, task_id: &str) -> Result<serde_json::Value, TaskBusError> {
        let output = self
            .client
            .tasks_get(&operately_sdk::TasksGetInput {
                id: Some(task_id.into()),
                include_available_statuses: Some(true),
                ..Default::default()
            })
            .await?;
        serde_json::to_value(output.task.ok_or(TaskBusError::EmptyResponse)?)
            .map_err(|_| TaskBusError::EmptyResponse)
    }

    /// Full task comment history; lookup-before-write recovers an unacknowledged remote note.
    pub async fn task_comments(&self, task_id: &str) -> Result<String, TaskBusError> {
        let task = self.read_task(task_id).await?;
        let entity_type = if task["type"] == "space" {
            operately_sdk::CommentListEntityType::SpaceTask
        } else {
            operately_sdk::CommentListEntityType::ProjectTask
        };
        let output = self
            .client
            .comments_list(&operately_sdk::CommentsListInput {
                entity_id: Some(task_id.into()),
                entity_type: Some(entity_type),
            })
            .await?;
        serde_json::to_string(&output).map_err(|_| TaskBusError::EmptyResponse)
    }

    #[must_use]
    pub fn new(base_url: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            client: operately_sdk::OperatelyClient::new(base_url, token),
        }
    }
}

/// Operately's `contextual_date` scalar, as it must be sent on write.
/// `Operately.ContextualDates.ContextualDate.parse_json/1` (the real server
/// code) hard-destructures `%{"date" => _, "date_type" => _, "value" => _}`
/// — all three keys, unconditionally. `value` looks read-only (it's a
/// display string other endpoints echo back), but omitting it throws an
/// unhandled `MatchError` server-side that surfaces as an opaque 500
/// `"Internal server error"`, confirmed by adding it and watching a create
/// call that 500'd every time succeed. For `date_type: "day"` the value's
/// exact format isn't validated (`validate_value_format` no-ops for `:day`),
/// but this matches their own convention (`Calendar.strftime(date, "%b
/// %-d, %Y")`, e.g. "Oct 15, 2026") rather than relying on that leniency.
fn contextual_date_day(date: &str) -> Result<serde_json::Value, TaskBusError> {
    let parsed = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d")
        .map_err(|_| TaskBusError::InvalidDate(date.to_string()))?;
    Ok(serde_json::json!({
        "date": date,
        "date_type": "day",
        "value": parsed.format("%b %-d, %Y").to_string(),
    }))
}

/// Wraps plain text in the minimal TipTap document, encoded as a string for
/// Operately's `json` scalar (`Types.Json.decode/1`). Document shape confirmed two ways: a real task's own
/// `description` value looks exactly like this
/// (`{"content":[{"content":[{"text":"...","type":"text"}],"type":
/// "paragraph"}],"type":"doc"}`), and `Operately.RichContent`'s own
/// `Builder.doc`/`paragraph`/`text` helpers
/// (app/lib/operately/rich_content.ex) build this identical shape for
/// "messages, comments, etc" generically — one content type, not a
/// per-endpoint format.
fn rich_text_paragraph(text: &str) -> serde_json::Value {
    let doc = serde_json::json!({
        "type": "doc",
        "content": [{
            "type": "paragraph",
            "content": [{ "type": "text", "text": text }],
        }],
    });
    // The API's :json scalar is a JSON-encoded string (Types.Json.decode/1),
    // not an object. Sending an object can surface as HTTP 500 on the deployed server.
    serde_json::Value::String(doc.to_string())
}

fn task_ref_from(task: operately_sdk::Task) -> Result<TaskRef, TaskBusError> {
    Ok(TaskRef {
        id: task.id.ok_or(TaskBusError::EmptyResponse)?,
        title: task.name.unwrap_or_default(),
        status_label: task.status.and_then(|s| s.label),
    })
}

fn completion_error(error: Box<dyn std::error::Error + Send + Sync>) -> TaskBusError {
    match error.downcast::<TaskBusError>() {
        Ok(provider) => *provider, // Preserve 401 so the existing driver stops instead of retrying auth.
        Err(_) => TaskBusError::Transport("completion pass failed".into()),
    }
}

impl TaskProvider for OperatelyProvider {
    async fn reconcile_bound(&self) -> Result<(), TaskBusError> {
        let Some(paths) = std::env::var_os("CONDUIT_COMPLETION_LOGS") else {
            return Ok(());
        };
        // Explicit service allowlist, never scan other agents' stores or arbitrary tasks.
        for path in std::env::split_paths(&paths) {
            let mut session = completion::Session::open(&path)
                .map_err(|_| TaskBusError::Transport("completion log unavailable".into()))?;
            session
                .reconcile(self, &completion::Github)
                .await
                .map_err(completion_error)?;
        }
        Ok(())
    }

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
            due_date: Some(Box::new(contextual_date_day(due_date)?)),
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

        let task_type = current.r#type;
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
                r#type: task_type,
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

    async fn add_comment(&self, task_id: &str, text: &str) -> Result<(), TaskBusError> {
        let task = self.read_task(task_id).await?;
        let entity_type = if task["type"] == "space" {
            operately_sdk::CommentParentType::SpaceTask
        } else {
            operately_sdk::CommentParentType::ProjectTask
        };
        self.client
            .comments_create(&operately_sdk::CommentsCreateInput {
                entity_id: Some(task_id.to_string()),
                entity_type: Some(entity_type),
                content: Some(rich_text_paragraph(text)),
            })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completion_preserves_provider_auth_rejection() {
        let error = TaskBusError::Operately(operately_sdk::Error::Api {
            status: 401,
            body: "synthetic".into(),
        });
        assert!(completion_error(Box::new(error)).is_auth_rejection());
        assert_eq!(
            completion_error(Box::new(std::io::Error::other("evidence unavailable"))).kind_label(),
            "transport"
        );
    }

    #[test]
    fn contextual_date_day_includes_all_three_required_keys() {
        let value = contextual_date_day("2026-10-15").unwrap();
        assert_eq!(value["date"], "2026-10-15");
        assert_eq!(value["date_type"], "day");
        assert_eq!(value["value"], "Oct 15, 2026");
    }

    #[test]
    fn contextual_date_day_rejects_malformed_input() {
        assert!(matches!(
            contextual_date_day("not-a-date"),
            Err(TaskBusError::InvalidDate(_))
        ));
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
