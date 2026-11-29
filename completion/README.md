# Task-keyed completion

Operately task: `reconcile-closed-pull-and-GVer9eLuEoa1dSSTz7DRmQ` (Orca 70).

This is a targeted executable over **the existing** `src/task_bus.rs` OperatelyProvider/generated SDK and `record_log.rs` iotadb-log adapter. No alternative tracker client or credential file. Its tests also compile the production outbox driver and adapter, rather than a second implementation. Root workspace/lock are unchanged.

## Ingress and installation

* `telos-hook harness phase` (CLI and MCP) and successful `verify` reconcile an already-bound key through `conduit-completion`. `TELOS_COMPLETION_BIN` selects the installed binary. No binding = no remote writes.
* The normal conduit outbox driver also reconciles `CONDUIT_COMPLETION_LOGS` (platform path-list separator) each pass. It uses its existing provider. Only explicitly allowlisted, previously bound logs are touched. Driver shutdown grace/backoff cover completion too.
* `conduit-completion reconcile` and `backfill` call **the identical** `Session::reconcile`. Reordered/duplicate webhook payloads never supply terminal state: a wakeup fetches current GitHub PRs, default branch SHA, comparison ancestry, changed paths, and current required checks/statuses.
* No bot GitHub webhook connector existed in this deployment. These lifecycle/polling entry points are real code, not an assertion that a daemon has been installed. Installing the binary, updating telos-hook and enabling the service log allowlist are operator deployment steps.

Build the leaf with the house Crane/Nix Rust shell and one admitted build slot:

```
cargo test --manifest-path completion/Cargo.toml --locked
cargo build --manifest-path completion/Cargo.toml --locked
```

Final verification: **50 targeted tests passed** (including production driver/outbox suites) and strict all-target clippy passed in the house Crane/Nix shell under the admitted single build slot. A real authorized-task phase exercise through telos PR #52 returned `open_follow_up`; backfill returned `duplicate` with identical live task readback. Independent comment readback found two distinct decisions (main advanced between exercises), each with exactly one note. The initial live 500s exposed and fixed the legacy provider's space-task comment parent and JSON-scalar wire encoding. Production installation is still outstanding; see the companion telos PR's `docs/HARNESS-COMPLETION-EVIDENCE.md` for measured source SHA, binary hashes, test counts and limitations.

The leaf has its own lock, like `taskbus-outbox`; it avoids compiling unrelated conduit/model runtimes. It reuses sources by path, including the real driver/outbox regression suites under tests.

## Bind once, observe many times

Use the harness's existing `(task, repo)` identity and its sidecar log; never infer an association from arbitrary tracker text or a PR title. A service/operator binds owner-reviewed criteria **once**, not on every event. The manifest can come from the task's existing structured association; events need only its key. Explicit `amend` is for owner changes (new follow-up PR, a new run, or revised acceptance), not event-driven reapproval. An amendment preserves old log generations and cannot change task/repo identity.

```
conduit-completion bind --task-id TASK --repo owner/repo --log KEY.completion.log --binding binding.json
conduit-completion reconcile --task-id TASK --repo owner/repo --log KEY.completion.log
# backfill is an alias for the same path
```

PR binding example (no status write unless explicitly authorized):

```json
{"task_id":"TASK","repo":"owner/repo","pulls":[{"number":123,"superseded_by":null}],"required_paths":["src/fix.rs"],"required_checks":["test"],"requirements":[],"allow_complete":false}
```

All active PRs must be merged into the **current default branch**, with merge SHA reachable from its current tip; a merge into a side branch is not delivery. Every required path must be covered by delivered active PRs, every required check must succeed. All required checks are applied to each active PR. A discarded PR alone **never cancels** a task. PR dispositions are `delivered`, `open_follow_up`, `superseded` (explicit bound active replacement only) and `closed_unmerged`; missing delivery/acceptance leaves the task open with a progress note. There is no cancellation endpoint here.

## Run-only, deployed and other measured acceptance

A run task needs **no PR or changed path**. Use `pulls:[]`, `required_paths:[]`, `required_checks:[]`, a pinned `run_revision`, and an `experiment` requirement. A code task can add `acceptance`, `deployed` or `experiment` requirements to its PR gates. Each requirement is:

```json
{"kind":"experiment","artifact":"runs/X-mix.json","run_id":"X-mix-1","metric":"heldout_loss","min":null,"max":0.5}
```

Only the fixed **read-only artifact adapter** runs. No tracker/user-supplied argv is accepted (unknown fields are rejected); no task-supplied code gets gh/Operately credentials. The service sets `CONDUIT_COMPLETION_EVIDENCE_ROOT` to a directory writable only by trusted local runners/adapters. Relative artifacts and resolved symlinks must stay inside that root. Those trusted adapters, not tracker text, produce:

```json
{"task_id":"TASK","run_id":"X-mix-1","revision":"FULL_MEASURED_SHA","state":"finished","measurements":{"heldout_loss":0.4}}
```

For `deployed`, also supply `deployment_url` (HTTPS); the artifact must measure the current delivered default revision, not just report a successful build. A boolean `passed` or a task status is not a measurement. The numeric result, acceptance comparison and artifact SHA256 are written into the completion note. Failed thresholds retain the **actual number** and demand corrective continuation instead of marking done. Non-finished/wrong-task/wrong-run/wrong-revision artifacts do not complete anything. The artifact root is a trust boundary, not a signature verification mechanism; deployment operators must protect it.

## Auth, receipts, human overrides

Use the house service injection: `CONDUIT_OUTBOX_PROVIDER_URL`, `CONDUIT_OUTBOX_TOKEN_ENV` (default `OPERATELY_API_KEY`). The CLI does not need a project id and never creates a task. gh uses the service's existing GitHub configuration; its subprocess does not inherit the named Operately token. Errors are fixed labels, not remote response bodies or credential values.

One advisory lease covers each key. Fsynced iotadb records contain binding + baseline, intent before remote mutation, and read-back receipt. A stable decision SHA marker is looked up in the complete remote comment list before note creation. Crash-after-note adopts that note; crash-after-status adopts the intended remote status; duplicate replay reads the current task and writes nothing. Status labels come from that task's own configured done status, and writes use the task's actual space/project type.

Changed task name/description/status relative to the last acknowledged readback is a human override: no further write. A comment containing `telos-completion:hold` also suspends automation. Human reopen is never overwritten by duplicate replay. Only explicitly authorized `allow_complete:true` bindings can change status. The server has **no conditional status-write/CAS endpoint**: read-before-write/read-after-write detect overrides, but cannot eliminate a human write racing inside the remote status request itself. Do not claim linearizable human-vs-automation writes; use hold/disable automation when editing during reconciliation.
