# conduit (working name — rename before this ships)

Status: **MCP client + federation landed** (`src/client.rs`, `src/federation.rs`).
Everything else below is still not moved. This document exists to pin down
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
| MCP client + upstream federation | `syndesi/src/mcp.rs` (`mod core`, `Upstream`/`spawn_upstreams`/`build_catalog`) | **Landed** — `src/client.rs` (`McpStdioClient`, rewritten against `serde_json` instead of syndesi's hand-rolled `meta::json`, so this crate has zero syndesi dependency) + `src/federation.rs` (`McpConfig`/`Upstream`/`spawn_upstreams`/`build_catalog`/`call_federated`). syndesi itself is not wired to consume this yet — its `mcp.rs` still has its own inline copy. The native-tool-serving / Gate-Guardrail-wired half of `mcp.rs` stays in syndesi regardless. |
| Artifact server | `syndesi/src/artifact.rs` (1,286 lines) | Not yet moved. Only touches `crate::meta` and `crate::session` (the latter is its hcom eventing) — already naturally coupled to hcom, so it travels with it. |
| hcom (slimmed) | `syndesi/src/session.rs` (task queue, event ledger, session-linking: `hcom_task_add/_pending/_done/_result`, `append_hcom_event`/`replay_hcom`) | **Cut line drawn, not yet moved.** Storage is `sangdb::{Lorelake, Note}` — already an independent Ptyktos git dependency (`github.com/Ptyktos/sangdb`), not memoryfold- or syndesi-internal, so conduit depends on it directly with no circular risk. Every one of the ~20 call sites reduces to the same ~8 primitive functions (below) called with different opaque string arguments — there's no syndesi-coupled logic in the call sites themselves, so the whole primitive module moves as-is; callers just repoint their import. Stays in syndesi: `main.rs`/`web_router.rs`'s wire-line→web-event decoder (a private consumer of the public wire format, not the format itself), and `migrate_legacy_kvlog` (one-time ingestion of syndesi's pre-2026-08-05 file, not a generic capability). Proposed API: `append_hcom_event`, `replay_hcom`, `replay_hcom_kind`, `set_hcom_broadcast`, `hcom_task_add/_done/_result/_pending`, `hcom_lake_dir`, `hcom_test_lock` — `session_id`/`kind`/`agent_id`/`body` stay plain opaque `&str`, deliberately schema-blind. |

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

1. Wire syndesi's `mcp.rs` to depend on this crate for `mod core` +
   `Upstream`/`spawn_upstreams`/`build_catalog`, deleting its inline copies.
2. Move hcom's ~8 primitive functions into a `conduit::hcom` module per the
   cut line above, repointing syndesi's ~20 call sites to it.
3. Move the artifact server alongside hcom.
