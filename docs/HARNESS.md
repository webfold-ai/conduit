# The keyed harness, through conduit

`conduit::harness` federates the per-task harness that `telos-harness` owns
(`webfold-ai/telos#34`). This file is the wiring: what to put in a runtime's config,
what the agent sees, and what it replaces.

Operately task: `retire-harness-harness-md-D8wBFlkQJrwChxevsilHEG`.

## What is being replaced

The harness used to be a file in the repository — `<repo>/.harness/harness.json` —
written by `syndesi harness generate` and enforced by
`~/.claude/hooks/harness-gate.sh`. One slot per checkout meant two concurrent tasks
overwrote each other, a merged branch could carry a second divergent slot
(`peregrine-agent` held `.harness/` *and* `.harness.merged/`), and every `generate`
dirtied a working tree.

It is now keyed by `(task_id | session_id, repo)` and stored in `iotadb-log` outside
every repository, one durable log per key.

## Wiring: the upstream

`conduit::harness::config_json(&binary)` emits the fragment a host's MCP config
takes (`src/mcp_config.rs` shape, server name `telos`):

```json
{
  "mcp": {
    "telos": {
      "type": "local",
      "command": ["/home/ctown/.local/bin/telos-hook", "harness-mcp"],
      "enabled": true,
      "timeout": 30000
    }
  }
}
```

The entry deliberately names no `environment`: the server inherits the runtime's own
environment, which is how it learns *whose* harness to read. Export
`TELOS_TASK_ID` (the Operately task id) — or run inside a session that exports a
session id — in the environment that launches the agent. With neither, the server
refuses to key a harness and says so, because an unkeyed harness is the shared slot
this replaces.

Federated through `conduit`, the runtime sees:

| federated tool | what it answers |
|---|---|
| `telos_harness_state` | this task's harness: phase, counts, `FRESH` / `STALE` / `ABSENT` |
| `telos_harness_generate` | compile the constraint list for this task and file it under its key |
| `telos_harness_phase` | move this task's phase (a record, not an overwrite) |
| `telos_harness_verify` | run the verification steps, record a receipt per step |
| `telos_harness_authorize` | whether one `edit` or `bash` action is authorised |

The protocol is `conduit-mcp`'s — the same core `telos-runtime`'s `intent-mcp` uses
(telos#32) — so framing, `initialize` version negotiation, `ping`, `tools/list`,
`tools/call` validation and the JSON-RPC error codes are not re-implemented per
server.

## Wiring: the gate

`conduit::harness::gate_hook_command(&binary)` is the `PreToolUse` command:

```json
{ "hooks": { "PreToolUse": [ { "matcher": "Bash|Edit|Write|NotebookEdit",
  "hooks": [ { "type": "command", "command": "/home/ctown/.local/bin/telos-hook gate", "timeout": 10 } ] } ] } }
```

`telos-hook gate` reads the hook payload on stdin and answers with the engine's own
decision: exit `0` allows, exit `2` refuses and puts the reason on stderr. It is the
same binary and the same function (`telos_harness::authorize`) that
`telos_harness_authorize` calls, so the tool an agent can ask and the gate that
enforces it cannot disagree.

## Why federation and not a `telos-harness` dependency

* `conduit-mcp` — this repository's protocol core — is consumed **by** telos
  (`telos-runtime` pins it). This repository already consumes `telos-policy` for
  `conduit::telos_gate`. A `conduit -> telos-harness` edge would make the two
  repositories compile-dependent in both directions for a surface that is
  protocol, not policy, and would put the harness's durable store into every
  conduit build.
* The defect being retired is a second implementation of the policy. Federation
  keeps one.

## Deliberately not cut over here

`conduit::telos_gate` is a *different* gate (Cedar + GoRules over `tools/call`,
money and blast-radius policy). It does not read harness state, it is not the
`PreToolUse` hook, and it is untouched by this change.

## Cutover checklist for a host

1. `telos-hook harness generate "<task>" --task-id <id> --repo "$PWD"` once per task.
2. Put the upstream fragment above in the host's MCP config; restart conduit.
3. Point `PreToolUse` at `telos-hook gate`; delete `harness-gate.sh` and
   `harness-isolate-post.sh` (the latter existed only to hide `.harness/` from
   `git status`).
4. `git rm -r .harness .harness.merged` in any repository that still tracks one.
5. Verify: `telos-hook harness state --task-id <id> --repo "$PWD"` says `FRESH`, and
   `git status --porcelain` shows nothing the harness wrote.
