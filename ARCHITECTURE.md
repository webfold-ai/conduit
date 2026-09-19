# conduit (working name — rename before this ships)

Status: **MCP client + federation** and **hcom** both landed and wired into
syndesi. **Artifact server landed** in conduit, **not yet wired** — syndesi's
`src/artifact.rs` still has its own copy. This document exists to pin down
scope before any extraction starts, after several false starts in the same
conversation that moved code before the shape was settled.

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
| MCP client + upstream federation | `syndesi/src/mcp.rs` (`mod core`, `Upstream`/`spawn_upstreams`/`build_catalog`) | **Landed and wired.** `src/client.rs` (`McpStdioClient`, rewritten against `serde_json` instead of syndesi's hand-rolled `meta::json`, so this crate has zero syndesi dependency) + `src/federation.rs` (`McpConfig`/`Upstream`/`spawn_upstreams`/`build_catalog`/`call_federated`). syndesi's `mcp.rs`/`meta.rs` now import these instead of defining their own copies (`Ptyktos/syndesi#14`, merged `7c74529`). The native-tool-serving / Gate-Guardrail-wired half of `mcp.rs` stays in syndesi. |
| Artifact server | `syndesi/src/artifact.rs` (1,286 lines) | **Landed** (`src/artifact.rs`), **not yet wired** into syndesi. Capabilities, projects, staged uploads, immutable versions, review/raw links, comment threads — all on `bedrock::sangdb`'s `Lorelake`. It had almost no syndesi coupling: `crate::session::append_hcom_event` → `crate::hcom::append_hcom_event` (lives alongside hcom now) and a test-only env-lock helper, given its own small local lock rather than sharing hcom's (different env vars, no reason to entangle). syndesi's `web_router.rs` (its HTTP routing layer, ~15 call sites) and `mcp.rs` (`is_artifact_tool`/`tool_is_read`/`call_json`) are the real callers that need repointing when this gets wired. |
| hcom | `syndesi/src/session.rs` (task queue, event ledger, session-linking: `hcom_task_add/_pending/_done/_result`, `append_hcom_event`/`replay_hcom`) | **Landed and wired** (`src/hcom.rs`; `Ptyktos/syndesi#15`, merged `074f0f7`). Correction from the earlier cut-line research: storage is **not** a standalone `sangdb` crate — it's `bedrock::sangdb::{Lorelake, Note}`. Depended on via `bedrock`'s `native` feature only (`default-features = false`), which does **not** pull in `serve` (modelfold, 900+ files) or `textfold` — confirmed against `bedrock`'s own `Cargo.toml` feature comments and syndesi's own manifest, which documents this exact split. session.rs now re-exports `conduit::hcom::*`, so all ~20 existing call sites resolve unchanged with zero edits. Not ported: `migrate_legacy_kvlog` (one-time ingestion of syndesi's pre-2026-08-05 `hcom.kvlog` file — a caller runs that itself, once, before switching to this module). Stays in syndesi: `main.rs`/`web_router.rs`'s wire-line→web-event decoder. |

## What's new here (nothing exists yet — greenfield, informed by)

- **Skills links** — `agent-skill` already has its own repo (`github.com/Ptyktos/agent-skill`); conduit indexes/links to it rather than re-hosting it.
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
- Identity (`Ptyktos/aim`, Logto/Kanidm) is `hub`'s concern for tying agent
  actions to real users, not conduit's.

## Open questions

1. Real name (this doc uses "conduit" as a placeholder only).
2. Whether conduit is a library other repos depend on (like memoryfold), a
   standalone service agents call over a protocol (MCP itself, or HTTP), or both.

## Next steps

1. ~~Wire syndesi's `mcp.rs` to depend on this crate~~ — done.
2. ~~Move hcom's primitives into `conduit::hcom` and wire syndesi's
   `session.rs`~~ — done.
3. ~~Move the artifact server into conduit~~ — done. Wire syndesi's
   `web_router.rs` (~15 call sites) and `mcp.rs` (`is_artifact_tool`/
   `tool_is_read`/`call_json`) to it, deleting `syndesi/src/artifact.rs`.
