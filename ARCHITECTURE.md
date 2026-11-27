# conduit (working name — rename before this ships)

Status: **MCP client + federation** and **hcom** both landed and wired into
syndesi. **Artifact server landed**, wired into **ai-gateway**
(`webfold-ai/ai-gateway#1`, merged) as new axum routes. **Not yet wired into
syndesi** — see the open blocker below. This document exists to pin down
scope before any extraction starts, after several false starts in the same
conversation that moved code before the shape was settled.

## Build status of this crate

`cargo check --all-targets` and `cargo test` are green on the build box with
every dependency a rev-pinned GitHub git dep (no path deps, no private mirror). Known
limits, all upstream of conduit:

- `memoryfold::git_history` is not a dependency: every memoryfold rev that has
  it declares sibling path deps (`../aim-core`, `../modelfold`, ...) that can't
  resolve from a git dependency. `artifact` therefore exposes
  `artifact::set_checkpoint_hook` instead of calling it; until a host installs
  a hook, commits create no `refs/memoryfold/checkpoints/*` ref.
- `telos_gate` depends on `telos-policy` (webfold-ai/telos@e2aed4b, the newest rev
  without sibling/absolute path deps), not `telos-client`, whose `memoryfold`
  dependency is on a private mirror.
- `conduit::tools` (the `ptyktos.tree_search` types) is behind the
  `tree-search` feature; the default build does not compile it.
- `Cargo.lock` is committed so transitive git deps don't float.

## Open blocker: syndesi's main is currently unbuildable

`Webfold/syndesi`'s `origin/main` (as of `a614f2b`, the just-merged Telos
Phase 1 PR) cannot build at all — lib or bin — because `telos-client`
(`github.com/webfold-ai/telos`, an unconditional dependency added in that PR)
pulls in a broken transitive `bedrock` fork (`github.com/webfold-ai/bedrock` —
a different source than syndesi's own pinned fold-monorepo `bedrock`):
298 compile errors, missing `tokio`/`rustls` in scope, looks like an
incomplete extraction. This is unrelated to conduit and blocks verifying
`Webfold/syndesi` branch `feat/conduit-artifact-wiring` (pushed, not
merged — see that branch's commit message for the full note). Fix the
telos-client/bedrock break first, then merge that branch.

## What this is

The resource/context aggregation layer that sits between Syndesi (and other
agent runtimes) and the model. It is middleware, not an app: things call into
it to get tools, context, and coordination primitives; it does not itself run
business logic or policy (that's `hub` and `telos`).

```
                    ┌─────────────┐
   agents/harness → │   conduit   │ → model (model-serving / harness level)
  (syndesi, others) │ (this repo) │
                    └──────┬──────┘
                           │ used by
                           ▼
                    ┌─────────────┐      ┌─────────┐
                    │     hub     │──────│  telos  │
                    │ (product)   │      │(policy) │
                    └─────────────┘      └─────────┘
```

`hub` is the product surface (model serving, work orders, CRM/webfold/
OpenMAIC/operatelymcp integration, cactusmodel/needle, autofold). `telos` is
the policy/business-logic engine (security, gate/guardrail decisions, receipts).
`conduit` feeds both, and is also directly usable by syndesi as a client —
mirroring how syndesi already consumes `memoryfold` as a dependency rather
than owning memory storage itself.

## What moves here

| Piece | From | Current state |
|---|---|---|
| MCP client + upstream federation | `syndesi/src/mcp.rs` (`mod core`, `Upstream`/`spawn_upstreams`/`build_catalog`) | **Landed and wired.** `src/client.rs` (`McpStdioClient`, rewritten against `serde_json` instead of syndesi's hand-rolled `meta::json`, so this crate has zero syndesi dependency) + `src/federation.rs` (`McpConfig`/`Upstream`/`spawn_upstreams`/`build_catalog`/`call_federated`). syndesi's `mcp.rs`/`meta.rs` now import these instead of defining their own copies (`Webfold/syndesi#14`, merged `7c74529`). The native-tool-serving / Gate-Guardrail-wired half of `mcp.rs` stays in syndesi. |
| Artifact server | `syndesi/src/artifact.rs` (1,286 lines) | **Landed** (`src/artifact.rs`). Capabilities, projects, staged uploads, immutable versions, review/raw links, comment threads — all on `bedrock::iotadb`'s `Lorelake`. It had almost no syndesi coupling: `crate::session::append_hcom_event` → `crate::hcom::append_hcom_event` (lives alongside hcom now) and a test-only env-lock helper, given its own small local lock rather than sharing hcom's (different env vars, no reason to entangle). **Wired into ai-gateway** as new axum routes (`webfold-ai/ai-gateway#1`, merged) — deliberately *not* mounted under `/api/v1` there (that's a pipeline-forwarding catch-all in that codebase; would panic on the route overlap). **syndesi wiring pushed but not merged** — blocked on the unrelated main-is-unbuildable issue above; `web_router.rs` (~15 call sites) and `mcp.rs` (`is_artifact_tool`/`tool_is_read`/`call_json`) need zero changes since the replacement is a `pub use conduit::artifact::*` re-export. |
| hcom | `syndesi/src/session.rs` (task queue, event ledger, session-linking: `hcom_task_add/_pending/_done/_result`, `append_hcom_event`/`replay_hcom`) | **Landed and wired** (`src/hcom.rs`; `Webfold/syndesi#15`, merged `074f0f7`). Correction from the earlier cut-line research: storage is **not** a standalone `iotadb` crate — it's `bedrock::iotadb::{Lorelake, Note}`. Depended on via `bedrock`'s `native` feature only (`default-features = false`), which does **not** pull in `serve` (modelfold, 900+ files) or `textfold` — confirmed against `bedrock`'s own `Cargo.toml` feature comments and syndesi's own manifest, which documents this exact split. session.rs now re-exports `conduit::hcom::*`, so all ~20 existing call sites resolve unchanged with zero edits. Not ported: `migrate_legacy_kvlog` (one-time ingestion of syndesi's pre-2026-08-05 `hcom.kvlog` file — a caller runs that itself, once, before switching to this module). Stays in syndesi: `main.rs`/`web_router.rs`'s wire-line→web-event decoder. **Since C2b (G4):** storage is no longer kleis/bedrock: tasks live in the `taskq` leased queue (`taskq/`, path dependency) and bus events in a iotadb-log, both under `<lake>/taskq-v1/`; `hcom_task_*`, `hcom_tasks_pending` and `replay_hcom*` are `#[deprecated]` shims with unchanged signatures, the fenced `hcom_lease_*` API is the replacement, and a pre-taskq `hcom.kvlog` in the lake is imported once on first open (`import_legacy_ledger`). |

## What's new here (nothing exists yet — greenfield, informed by)

- **Skills links** — `agent-skill` already has its own repo (`github.com/webfold-ai/agent-skill`); conduit indexes/links to it rather than re-hosting it.
- **Wiki** — no existing syndesi code. Design fresh.
- **Context (incl. pruning)** — no existing syndesi code. Design fresh.
- **ARD (agentic resource discovery)** — no existing syndesi code. Informed by:
  - https://github.com/ards-project/ard-spec
  - https://agenticresourcediscovery.org/
  - https://github.com/igrigorik/MCProxy
  - https://github.com/DeusData/codebase-memory-mcp
  - https://github.com/cocoindex-io/cocoindex (indexing)

## Explicit non-goals for this pass

- No code has moved yet. This doc is the only artifact.
- hcom's cut line (minimal surface vs. what stays syndesi-local) is undesigned.
- The MCP aggregator extraction is a separately-scoped task (whole `mcp.rs`,
  full rewire, syndesi depends on the result) — not yet started.
- `memoryfold` is not moving — it stays the shared memory/rooms backend that
  both syndesi and (eventually) conduit/hub consume as a dependency.
- Identity (`webfold-ai/aim`, Logto/Kanidm) is `hub`'s concern for tying agent
  actions to real users, not conduit's.

## Open questions

1. Real name (this doc uses "conduit" as a placeholder only).
2. Whether conduit is a library other repos depend on (like memoryfold), a
   standalone service agents call over a protocol (MCP itself, or HTTP), or both.

## Next steps

1. ~~Wire syndesi's `mcp.rs` to depend on this crate~~ — done.
2. ~~Move hcom's primitives into `conduit::hcom` and wire syndesi's
   `session.rs`~~ — done.
3. ~~Move the artifact server into conduit~~ — done.
   ~~Wire it into ai-gateway~~ — done.
   Wire it into syndesi — pushed (`feat/conduit-artifact-wiring`), blocked
   on the telos-client/bedrock break above.
