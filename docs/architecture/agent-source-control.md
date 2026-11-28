# Agent source control: sessions, checkpoints, diffs, usage, comments

Status legend: **SHIPPED** = in this PR or already merged, with evidence. **PROPOSAL** = designed here, not built.
Nothing marked PROPOSAL exists.

## 0. Answer first

The owner's goal: run workflows around source control for agents; a Timeline of sessions; an Atlas-style Usage
dashboard; across keys, fleet, org and devices. The existing pieces already cover most of it, and the brief had
two wrong premises:

1. **grit is NOT in telos or peregrine-agent.** `git grep -w grit` in telos: zero hits; in peregrine-agent the
   only hits are tokenizer vocab files. It is a separate Rust tool (rtk-ai/grit, Apache-2.0, last push
   2026-06-14). Section 5 proposes where it plugs in. **PROPOSAL.**
2. **Atlas's importer reads Claude Code only.** `atlas-checkpoint/src/import.rs` reads `~/.claude/projects/*.jsonl`
   (module doc: "Reading agent transcripts that already exist on disk"); other agents arrive through ACP inside the
   Atlas app. And "Atlas-recorded usage" (`CONTEXT.md`) covers only sessions Atlas ran. Our version ingests
   through `telos-session`, which already reads pi, Claude Code and opencode.

Headroom and compaction are real and shipped: `peregrine-agent/headroom/` (Rust CCR port, `headroom-core`
smart_crusher compaction), `peregrine-agent/docs/compaction.md` + `crates/snapcompact`,
`telos-agent/src/model_loop/compaction.rs`, `telos-window` (one derivation of the compaction threshold).

**Shipped in this PR (stage 0):** a session/checkpoint/usage record on `iotadb-log`, fed only by `telos-session`'s
canonical transcript, with redact-on-write, queried through three read-only conduit MCP tools. Proven on this
machine's real sessions (section 11).

## 1. What exists (evidence)

| Piece | What it is | Licence | Evidence |
|---|---|---|---|
| atlas | Tauri+TS app, ~30 Rust crates; fork of tryatlas/atlas | Apache-2.0 | webfold-ai/atlas `crates/`, `LICENSE`, `CONTEXT.md` |
| atlas-checkpoint | 24.6k LOC: SQLite `sessions.db` (agent_session, agent_message, tool_call, file_touch, agent_edit, checkpoint, usage_delta), redact-on-write, commit linkage by watching refs, `timeline.rs`, Claude JSONL importer, sync outbox | Apache-2.0 | `src/lib.rs` module doc; `src/schema.rs` CREATE TABLEs |
| atlas-redact | 6.3k LOC, pure, deps regex+serde_json: entropy, ~312 betterleaks rules (MIT), provider prefixes, credentialed URIs, DSNs, KEY=value | Apache-2.0 (+MIT data) | `crates/atlas-redact/src/lib.rs` |
| atlas-comms / atlas-artifacts | team chat and remote sessions/comments against Atlas's cloud API | Apache-2.0 | `Cargo.toml` descriptions; need their server |
| worktrunk | Rust CLI `wt`: worktree per branch, hooks (post-start, pre-merge, post-merge), merge+cleanup, list/status | MIT OR Apache-2.0 | `README.md` |
| grit | function-level (tree-sitter, 13 languages) claims in SQLite/S3/Azure, one worktree per agent, serialized rebase+merge | Apache-2.0 | `README.md`, `Cargo.toml` (rusqlite, aws-sdk-s3) |
| telos-session | canonical `telos.session.v1` import/export for pi, Claude Code, opencode | Apache-2.0 | `telos-agent/src/bin/telos-session.rs`; telos #31 |
| telos-hook | `commit-msg` trailer `Session-Id` / `Agent` from `TELOS_/PI_/CLAUDE_/CODEX_SESSION_ID` | Apache-2.0 | `telos-hook/src/main.rs` |
| telos-gate / telos-receipt / telos-workorder | policy gate (Cedar+ZEN), digest-chained decision receipts, work orders | Apache-2.0 | crate descriptions |
| conduit-mcp | the one MCP server protocol core | Apache-2.0 | conduit #34/#35 (merged) |
| zeron | zeronsh/zeron, MIT (c) Wing, vendored at `peregrine-agent/crates/zeron`; gpui multi-device agent controller | MIT | its `ARCHITECTURE.md` **excludes token-usage display** |
| shinzo-ts | OTel instrumentation for MCP servers | MIT | section 9 |
| webgui #44 | diffs-island: our diff renderer vs @pierre/diffs (real 777-line patch 119 ms vs 414 ms) | Apache-2.0 | webfold-webgui PR #44 body |

## 2. Findings that change the design

- **The PII redactor is not a secret scanner.** Measured through `conduit::privacy` with fake keys: a GitHub-token
  shape is stored verbatim; an AWS key id makes the engine return an error. `conduit::privacy::contains_sensitive`
  and `redact_values` read that error as "nothing found" (`labels(..)` and `.unwrap_or_default()`), so on the
  **egress** path a refused secret is not refused. Not changed here (different behaviour, own PR); flagged.
  On the write path this PR uses atlas-redact first, and treats an engine error as "withhold" (`redact_text`).
- **Atlas's rule: imported sessions get no checkpoints**, because it infers links from ref movement and cannot
  know `existed_before` retroactively. We do not infer: `telos-hook` stamps the `Session-Id` trailer at commit
  time, so the link is exact for any session, imported or live. Commits without the trailer link to nothing.
- **Atlas "Tokens" excludes cache.** In `ref-atlas-usage.png`: Tokens 6.8M = input 169.3K + output 6.7M;
  cache read 2.2B and cache write 27.6M are separate tiles. Our `usage_json` carries `tokens` (input+output),
  `total` (all four) and `cache_hit_rate` = cache_read / (input+cache_read+cache_write).
- **Claude Code writes one line per content block**, repeating `message.id` and a usage that grows while it
  streams. Naive summing multiplies tokens. `telos-session` now keeps one usage record per message id, last wins
  (telos PR in this series); validated exactly against an independent `jq` sum (section 11).

## 3. Model: first-class objects

```
Session ──< Checkpoint (commit) >── Diff
   │  ╰──< Comment (anchored to a record seq or a diff line)
   ├──< Usage (per response; rolls up by day/model/key/device/org)
   ├──> Worktree (branch, path)           [worktrunk]
   ╰──> Run ── WorkOrder ── DecisionReceipt [telos]
```

| Object | Fields | Status |
|---|---|---|
| Session | id `{source}:{session}`, source, session, source_path, title (redacted, ≤120), cwd, branch, models, model, started_at, last_activity_at, messages{user,assistant}, tool_calls, tool_results, compactions, files_touched, responses, usage, usage_by_model, usage_by_day | SHIPPED (`src/sessions/fold.rs`) |
| Checkpoint | commit, committed_at, subject (redacted), agent, files, insertions, deletions; keyed by session via the trailer | SHIPPED (`checkpoint.rs`) |
| Usage | input, output, cache_read, cache_write, reasoning (informational, inside output) | SHIPPED; cost = PROPOSAL (needs a price table) |
| Comment | id, session, anchor{record seq | commit+path+line}, author, body (redacted), ts | PROPOSAL |
| Worktree | path, branch, session?, state | PROPOSAL (wrap `wt`) |
| Run / WorkOrder / Receipt | exist in telos | SHIPPED in telos; the link Session↔Run is PROPOSAL |
| Event (OTel-shaped) | section 9 | PROPOSAL |

Storage: append-only `iotadb-log` entries `{"t":"session"|"checkpoints",...}` via `crate::record_log`
(CRC-framed, torn-tail recovery); current view = fold, last entry wins; an unchanged record is not appended.
No SQLite. Future entry kinds (`comment`, `event`) are skipped by older readers, not fatal. SHIPPED.

## 4. Atlas: lifted vs rewritten

| Atlas module | Decision | Why |
|---|---|---|
| `atlas-redact` | **LIFTED** whole as `redact/` (`conduit-redact`), source untouched apart from the rename; 65+ lifted tests pass. `LIFTED-FROM.md` records source commit, licences (Apache-2.0; betterleaks MIT data) | pure, deps regex+serde_json; nothing to rewrite. SHIPPED |
| `atlas-checkpoint` schema (agent_session, checkpoint, usage_delta fields) | **REWRITTEN** on iotadb-log, same field semantics, `TokenTotals` ↔ `Usage` | SQLite is the wrong store (owner rule: durable state is iotaDB). SHIPPED (subset) |
| `atlas-checkpoint::timeline` | **REWRITTEN** as `query::list` / `usage_summary` | needs our record. SHIPPED (subset) |
| `atlas-checkpoint::import` (Claude JSONL, resume cache, dedupe) | **NOT TAKEN** | `telos-session` is the one parser. Its idea of a per-file resume offset is worth copying when files reach 60 MB (largest on this machine: 69 MB). PROPOSAL |
| `atlas-checkpoint::git` / `checkpoint.rs` (ref walking, patch-id rewrite reconcile) | **PROPOSAL, partial lift**: needed for sessions with no trailer and for squash/rebase survival (`link_state: orphaned`). Trailer linkage ships first | |
| `atlas-checkpoint::{sync,artifacts}`, `atlas-comms`, `atlas-artifacts` | **NOT TAKEN** | Atlas cloud API; replaced by conduit federation |
| `atlas-security` (scans a checkpoint's diff) | **NOT TAKEN**; caretaker owns review | one home per capability |
| `atlas-memory`, `atlas-native-agent`, `atlas-skills`, UI crates | **NOT TAKEN** | out of scope |

## 5. Worktrees, parallel agents, governance

- **worktrunk (PROPOSAL).** Wrap `wt` as a tool, not a library: `worktrees_list`, `worktree_create`,
  `worktree_merge`, `worktree_remove`, each shelling out to `wt` with a fixed argv and returning its JSON.
  The Session record already holds `cwd` and `branch`, so a worktree row joins to its session with no new state.
  `wt` hooks (post-start, pre-merge, post-merge) are where a telos gate check runs.
- **grit (PROPOSAL, not shipped, not in telos/peregrine).** Plugs in below worktrunk: before an agent edits,
  `grit claim <symbols>` for its worktree; a refused claim surfaces as a tool error and a Timeline event.
  Open: grit is tree-sitter at function granularity, keeps claims in SQLite/S3/Azure (we would want them on
  iotadb), and has had no push since 2026-06-14. Evaluate on a two-agent run before committing to it; the
  README's "0 of 50 lost" table is the vendor's own, SYNTHETIC from our point of view.
- **telos (SHIPPED pieces, wiring PROPOSAL).** A `Run` binds a Session id to a work order; every gated tool call
  already yields a digest-chained receipt. The Timeline row would link `session → run → receipts`. Imported
  sessions carry no receipts: `telos-session` states they did not happen under supervision.
- **peregrine ingest (SHIPPED path, hooks PROPOSAL).** pi sessions import today via `telos-session` (29 real pi
  sessions in section 11). `compaction` entries become `kind:"compaction"` records and are counted
  (`compactions`). A checkpoint-on-compaction marker is PROPOSAL.

## 6. Redaction

Write path (SHIPPED): `conduit::privacy::redact_text` = `conduit-redact` (secrets) then `ptyktos-redact` (PII);
an engine error stores `[unscannable: withheld]`. Applied to: session title, commit subject. No transcript body
or tool args are stored in stage 0. Test: a prompt with an AWS-shaped key, a GitHub-token shape and an email
stores `deploy with key [REDACTED] and token [REDACTED], mail [email]` and the raw bytes are absent from the log
file. Known over-redaction on real data: an Operately task id in a title became `[REDACTED]` (entropy layer).
Bodies (stage 2) go through the same function and `conduit_redact::redact_json` for tool args.

## 7. Surface

**MCP (SHIPPED, read-only; `conduit-sessions serve`)**

| Tool | Input | Output |
|---|---|---|
| `sessions_list` | `project?` (cwd prefix), `source?`, `since?`, `limit?` (1-500, 50) | `{total, returned, sessions:[{id, source, session, title, cwd, branch, model, models, day, started_at, last_activity_at, messages, tool_calls, files_touched, usage{input,output,cache_read,cache_write,reasoning,tokens,total,cache_hit_rate}, checkpoints, insertions, deletions}]}` |
| `session_get` | `id` | `{session, usage, checkpoints:[...]}`; unknown id is a tool error |
| `usage_summary` | filters + `group_by` day\|model\|source\|project | `{group_by, sessions, responses, usage, cost_usd:null, rows:[{key, sessions, usage}]}` |

Ingest is a CLI verb (`conduit-sessions ingest FILE [--repo DIR] [--store LOG]`), deliberately not a tool: an
agent holding the MCP server can read the record of what agents did but cannot write it. Unknown tools and bad
arguments are protocol errors (tested).

**Proposed tools:** `session_comment_add/list`, `worktrees_list`, `worktree_create/merge/remove`,
`session_diff` (checkpoint → patch), `events_query`.

**Proposed HTTP (saas-api style, JSON, same handlers):**
`GET /v1/sessions?project&source&since&limit`, `GET /v1/sessions/{id}`, `GET /v1/sessions/{id}/checkpoints`,
`GET /v1/usage?group_by=day|model|source|project|key|device|org&since`, `POST /v1/sessions/{id}/comments`,
`GET /v1/worktrees`. Auth by the existing bearer + org scope; the response shapes equal the MCP structured
content so the GUI and agents see the same thing.

## 8. GUI (PROPOSAL; routes first)

Design source: the two Atlas references, OpenPencil pages 20-28/70-76 (**not read**, see section 12), tokens from
webfold-website `brand/tokens.css`. Rust stays in the service; Svelte only renders.

| View | Data | Mapping |
|---|---|---|
| Timeline | `sessions_list`, grouped by `day` client-side | day header + total tokens; row: agent, model, project, title, checkpoints, +/- lines; open pane: transcript body (stage 2), tool calls collapsed, comments |
| Usage | `usage_summary` | tiles: Tokens=`tokens`, Sessions, Messages, Cache hit=`cache_hit_rate`; Input/Output/Cache read/Cache write split; tokens by day per project = `group_by=day` + `project`; table = `sessions_list`; Cost/Efficiency strip needs the price table (cost_usd is null, never a guess) |
| Session review + comments | `session_get`, comments | anchored comment on a tool call (Atlas's "bump.sh" example) |
| Diff review | checkpoint patch → #44 renderer | |
| Worktree board | `worktrees_list` + sessions | extends the #38 Agents board |

## 9. Observability across keys, fleet, org, devices

**shinzo-ts decision.** MIT, TypeScript, last push 2025-12-08. It wraps an MCP server and emits OTel: a span per
`tools/call` with `mcp.session.id`, `mcp.method.name`, `mcp.tool.name`, `mcp.request.id`, `error.type`;
histograms `mcp.server.operation.duration` and `mcp.server.session.duration`; a PII sanitizer; sampling; OTLP
export (`src/telemetry.ts`, `src/instrumentation.ts`). **Take the attribute vocabulary, not the code.**
conduit is the one hop every federated call crosses, so the instrumentation belongs there in Rust, with no
per-server SDK.

**Event model (PROPOSAL).** One OTel-shaped event per request, tool call and model response, as an `iotadb-log`
entry `{"t":"event", ...}`:

```
ts, trace_id, span_id, parent_span_id, name (mcp.tools/call | gen_ai.response | gateway.request),
duration_ms, status, error_type,
key_id, org, project, device, agent, fleet, session ("{source}:{session}"),
mcp.tool.name, mcp.method.name, gen_ai.request.model,
usage{input,output,cache_read,cache_write}, cost_usd?
```

`key_id` is an id, never the key. Roll-ups are folds keyed by any subset of `(key_id, fleet, org, device,
project, agent, model, day)`; they are the same `usage_summary` with more `group_by` values. Where the event
and a session record disagree on tokens, the gateway event (the billed hop) wins and the session record is the
agent-side view; the doc's join with Webfold billing (OpenMeter usage + wallet, once item 9 lands) is by
`key_id` and day. Join is PROPOSAL; nothing here is built.

## 10. Deployment (PROPOSAL; not done)

The dev stack (webfold-saas-api #103: `deploy/dev/stack.json`, `webfold-devstack`, meshd dialkeys, 0600 slots,
conduit on 18306) is an open PR owned by another agent, so this PR does not edit it. Plan: register
`conduit-sessions serve` as a **stdio upstream of the conduit service** (conduit federation already launches
stdio upstreams), with `CONDUIT_SESSIONS_LOG` pointing at a file under the stack's state dir, and ingestion as
a stack job (`telos-session import --out - | conduit-sessions ingest /dev/stdin --repo <dir>`). No secrets are
needed. Add the HTTP routes to saas-api behind the same handlers.

## 11. Evidence for stage 0

Tests (box-run, `cargo test -p conduit --test sessions_it`): 5 pass (fold + idempotence + durability; trailer
checkpoints with exact +/- lines against a real git repo; MCP list/get/usage over the real protocol incl. no
write tool; redaction in title and raw log bytes; secret layer vs PII engine). `conduit-redact`: all lifted
tests pass. telos: 13 pass in `telos-session` (3 new, SYNTHETIC fixtures, labelled). Fixture:
`tests/fixtures/sessions/SYNTHETIC-two-sessions.canonical.jsonl`.

Real run on this machine (read-only; the 61 newest sessions under 15 MB from the last 10 days, piped
`telos-session import --out - | conduit-sessions ingest /dev/stdin`, no intermediate file; 60 ingested, 0 failed):

| | value |
|---|---|
| sessions | 60 (31 claude-code, 29 pi) |
| model responses with usage | 17,134 |
| input / output | 180,559,990 / 12,738,390 |
| cache read / write | 5,395,094,240 / 6,622,238 |
| cache hit rate | 96.6% (claude-code 98.8%, pi 96.4%) |

Quality check against an independent `jq` computation (group by `message.id`, last usage) on one real Claude
Code session snapshot: responses 73, input 146, output 65,674, cache_read 10,450,691, cache_write 211,456;
store: identical on all four. Speed: the full 60-session pipeline ran in well under a minute (not timed
separately). Baseline for tokens-per-session: the jq computation above. Atlas has no number to compare against
(it cannot ingest pi sessions).

## 12. Not read / not verified

- OpenPencil pages 20-28 and 70-76 and webfold-website#14: not opened (no fetch attempted in this run).
- Operately (projects-tas MCP): not used; no tasks created or commented.
- webgui Agents board/canvas (#38) and the Annotations & replay page: only #44's body was read.
- `ref-atlas-timeline.png`: not viewed in this run (usage screenshot was). Timeline mapping in section 8 is
  from the task text and Atlas's `CONTEXT.md`, not the picture.
- Not built: comments, worktree tools, HTTP routes, events/observability, cost, GUI, deployment. No screenshots exist.
- Nix/crane gates, clippy and `cargo fmt` were not run on conduit.
- `Cargo.lock` is gitignored in conduit; the lock the box generated is not committed.
