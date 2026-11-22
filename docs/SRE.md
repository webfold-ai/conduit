# SRE tools through conduit

peregrine (the investigation harness) reaches the OpenSRE-derived tools in
`sre-core` **through conduit** instead of spawning `sre-mcp` itself, and every
non-read tool call is decided by telos with a receipt. This page is the conduit
half; the investigator half (gateway config, `--check-config`) is in
`wachd-rust/sre/docs/GATEWAY.md`, section "Reaching the tools through conduit".

```
 peregrine ──MCP (http, bearer)──> conduit ──┬─ federation: stdio ──> sre-mcp ──> Prometheus, Argo CD, ...
 (read tier runs unprompted;       telos_gate │                         └ [telos] action gate (second line)
  everything else is denied or     (annotations)
  prompted by its approval tier)       │
                                       └─ telos decision service  POST /v1/gate  -> allow | deny | needs_approval + receipt
```

Two gates, on purpose: conduit asks telos before it forwards a non-read call
(`telos_gate`, this repo), and `sre-mcp` asks telos again before it executes one
(`[telos]` in the `sre-mcp` file, `sre-core`'s `ActionGate`). The first covers
every upstream conduit federates; the second keeps `sre-mcp` safe when it is
reached some other way (it fails closed on its own).

## 1. Registering `sre-mcp` as an upstream (stdio)

`conduit::mcp_config::parse_mcp_servers` reads the upstream list;
`conduit::federation::servers_from_specs` turns it into the table
`spawn_upstreams` takes. The key is the upstream name and becomes the tool
prefix (`federation::prefixed_name`): upstream `sre` exposing
`prometheus_query` is `sre_prometheus_query`.

<!-- example-mcp-config -->
```json
{
  "mcp": {
    "sre": {
      "type": "local",
      "command": ["/usr/local/bin/sre-mcp", "--config", "/etc/sre/sre-mcp.toml"],
      "environment": { "SRE_CALLER": "conduit" },
      "enabled": true,
      "timeout": 30000
    }
  }
}
```

```rust
let specs = conduit::mcp_config::parse_mcp_servers(&std::fs::read_to_string(path)?)?;
let servers = conduit::federation::servers_from_specs(specs);
let (mut upstreams, skipped) = conduit::federation::spawn_upstreams(&servers).await;
let catalog = conduit::federation::build_catalog(&mut upstreams).await;
```

* The peregrine-facing server key should also be `sre`: peregrine mints
  `mcp__<server>_<tool>` and strips a redundant server-name prefix from the tool
  name, so conduit's `sre_prometheus_query` under a peregrine server named `sre`
  is `mcp__sre_prometheus_query`, the same name as with a direct `sre-mcp`
  (derived from peregrine's `docs/approval-mode.md`; not run against a real peregrine).
* `sre-mcp` keeps its default read-only ceiling unless its own file raises it.
  conduit does not change that: write tools are simply not in the catalog.
* `environment` is passed to the child as is. `SRE_CALLER` is the identity the
  action gate reports (default `sre-mcp`). Secrets belong in files named by the
  `sre-mcp` file (`{ file = ... }`), not here.
* `sre-mcp` advertises MCP annotations (`readOnlyHint`, `destructiveHint`, ...)
  mapped from its `SideEffect`; conduit now keeps them on `McpTool::annotations`
  so peregrine's approval tiers and the gate see the same classification.

## 2. How `telos_gate` uses the annotations

`ToolGate::evaluate_tool(name, annotations, tenant)` (module
`conduit::telos_gate`; rules in `conduit::tool_annotations`):

| server declares | class | what happens |
| --- | --- | --- |
| `readOnlyHint: true`, `destructiveHint` not true | read-only | `Allow` at once, the engine is **not** asked (unless `trust_read_only_hint = false`) |
| `destructiveHint: true` (even with `readOnlyHint: true`) | destructive | always asked; capability side effects `tool_call, write, external_state, irreversible` |
| anything else (none, non-boolean hints, `openWorldHint` alone) | write | always asked; `tool_call, write, external_state` (no `external_state` when `openWorldHint: false`) |

Contradictory or malformed declarations never lower the class. The tags reuse
telos' own capability vocabulary, so a Cedar rule such as
`forbid(...) when { resource.side_effects.contains("irreversible") }` works.
`ToolGateConfig::trust_read_only_hint` (default `true`) lets an operator send
read-only claims to the engine too, for an upstream not trusted to describe
itself. `federation::call_federated_gated` is the dispatcher: read the
annotations from the catalog entry, ask the gate, and only on `Allow` call the
upstream (optionally inside the hook bus, with an MCP `_meta` carrying
`sre-core/investigation_id` and `sre-core/caller`). A denial, an
approval-required answer or a gate error returns `Err` and the upstream is not
called.

The pinned engine (`telos-policy`) answers allow or deny only; there is no
approval outcome, so `ApprovalRequired` is never produced by it today.

## 3. In-process `sre` tool provider: not done

`sre-core` could be a library dependency (it is a standalone crate with
crates.io dependencies only), but adding it to conduit's `Cargo.toml` is not
safe: cargo resolves optional and feature-gated dependencies into `Cargo.lock`
whether or not the feature is on, so a git dependency on the private
`wachd-rust` repository, or a path dependency on a sibling checkout, would make
every plain `cargo build` of conduit fail wherever that source is unreachable.
conduit also does not build in the environment this was written in (below), so
the lock file could not be regenerated or the result checked. The stdio upstream
above needs no new dependency and is the supported path. An in-process provider
is worth doing once `sre-core` is published to a registry conduit can reach.

## 4. What was and was not verified

See the commit message and the report that accompanied it: the pure modules
(`tool_annotations`, `mcp_config`, the `tools/list` parsing in `client`) were
compiled and tested in a scratch crate; the parts that touch `telos-policy`,
`hashtrinity` and the rest of conduit's git dependencies were written but not
built, because those repositories cannot be fetched without credentials here.
