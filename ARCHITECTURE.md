# conduit (working name — rename before this ships)

Status: **MCP client + federation landed and wired into syndesi.** **hcom
landed** (`src/hcom.rs`), not yet wired — syndesi's `session.rs` still has its
own copy. Artifact server not yet moved. This document exists to pin down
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
| Artifact server | `syndesi/src/artifact.rs` (1,286 lines) | Not yet moved. Only touches `crate::meta` and `crate::session` (the latter is its hcom eventing) — already naturally coupled to hcom, so it travels with it. |
| hcom | `syndesi/src/session.rs` (task queue, event ledger, session-linking: `hcom_task_add/_pending/_done/_result`, `append_hcom_event`/`replay_hcom`) | **Landed** (`src/hcom.rs`), **not yet wired** — syndesi's `session.rs` still has its own copy; no PR yet repointing its ~20 call sites. Correction from the earlier cut-line research: storage is **not** a standalone `sangdb` crate — it's `bedrock::sangdb::{Lorelake, Note}`. Depended on via `bedrock`'s `native` feature only (`default-features = false`), which does **not** pull in `serve` (modelfold, 900+ files) or `textfold` — confirmed against `bedrock`'s own `Cargo.toml` feature comments and syndesi's own manifest, which documents this exact split. Every call site reduces to the same primitive functions called with different opaque strings, so the whole module moved as-is. Not ported: `migrate_legacy_kvlog` (one-time ingestion of syndesi's pre-2026-08-05 `hcom.kvlog` file — a caller runs that itself, once, before switching to this module). Stays in syndesi: `main.rs`/`web_router.rs`'s wire-line→web-event decoder. |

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
2. ~~Move hcom's primitives into `conduit::hcom`~~ — done. Repoint syndesi's
   `session.rs` (and the ~20 call sites across the rest of the crate) to it,
   deleting the local copy.
3. Move the artifact server alongside hcom.
