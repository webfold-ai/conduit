# conduit (working name — rename before this ships)

Status: **draft, no code moved yet.** This document exists to pin down scope
before any extraction starts, after several false starts in the same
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
| MCP client + upstream federation | `syndesi/src/mcp.rs` (`mod core`, `Upstream`/`spawn_upstreams`/`build_catalog`) | Fully scoped, not yet extracted — see the separate MCP extraction task. The native-tool-serving / Gate-Guardrail-wired half of `mcp.rs` stays in syndesi. |
| Artifact server | `syndesi/src/artifact.rs` (1,286 lines) | Not yet moved. Only touches `crate::meta` and `crate::session` (the latter is its hcom eventing) — already naturally coupled to hcom, so it travels with it. |
| hcom (slimmed) | `syndesi/src/session.rs` (task queue, event ledger, session-linking: `hcom_task_add/_pending/_done/_result`, `append_hcom_event`/`replay_hcom`) | **Not yet slimmed or moved.** Currently woven through ~20 syndesi files (`memory.rs`, `activity.rs`, `room.rs`, `live_fleet.rs`, `loop_/*`, `mcp.rs`, `main.rs`, `security.rs`, `agent.rs`, `web_router.rs`, `web_backend.rs`, `cli.rs`, `token_fold.rs`, `graph.rs`, `infra.rs`). Repositioning it as middleware near `telos` (per direction) means finding the minimal real surface (task queue + event ledger + session-link primitives) and leaving the rest as syndesi-local plumbing — that cut line has not been drawn yet. This is its own design pass, not a copy-paste. |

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
2. hcom's minimal surface — which of the ~20 current call sites are load-bearing
   vs. incidental convenience calls that can just go away.
3. Whether conduit is a library other repos depend on (like memoryfold), a
   standalone service agents call over a protocol (MCP itself, or HTTP), or both.
