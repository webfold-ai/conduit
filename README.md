# Conduit

Conduit is the Rust integration layer between agent runtimes and tools, skills,
and context services. It combines the former `agent-skill` adapter crate with
MCP federation, a generic HTTP tool registry, code mode, hooks, and the existing
Webfold artifact/context surfaces.

## Capabilities

| Capability | Module | State |
|---|---|---|
| Local MCP tools over stdio | `federation`, `client` | Implemented |
| HTTP tool endpoints, searchable catalog, credential injection, call receipts | `tool_registry`, `catalog_server` | Hosted service |
| Webfold skill/schema adapters (Addy Osmani, Hallmark, Matt Pocock, ECC, System Design Primer) | `agent_skill` | Folded into this crate |
| TypeScript code mode over a tool catalog | `codemode` | Implemented |
| Caller-side hooks, audit records, redaction examples | `hooks` | Implemented |
| Artifact server | `artifact` | Implemented (kleis kvlog storage) |
| hcom bus and leased task queue | `hcom` (on `taskq/`) | Implemented: tasks in a `taskq` leased queue, bus events in a iotadb-log; legacy `hcom_task_*` functions are deprecated shims; a pre-taskq `hcom.kvlog` is imported once on first open |

## Hosted catalog

Run the hosted Conduit catalogue with `cargo run --release --bin catalog_server`.
Use the `conduit` binary as the API-facing CLI after setting
`PTYKTOS_API_URL` and `PTYKTOS_API_KEY`; it supports catalog and provider
discovery, catalog calls,
skills, server CLI runs, and usage lookup.
`conduit discover` lists common agent CLIs found on `PATH`; `conduit local <binary> [args...]`
runs a local executable directly without a shell or API key.
It serves tool definitions and skill documents on `CONDUIT_BIND` (default
`127.0.0.1:8181`). `ptyktos-api` aggregates the service at `/v1/catalog` and
`/v1/skills`, authenticates callers, applies its plan gate, and records usage.

Set `CONDUIT_SERVICE_TOKEN` for the API-to-catalog read/call surface and a
different `CONDUIT_ADMIN_TOKEN` for catalog management. Definitions persist in
`CONDUIT_CATALOG_PATH`; skill documents persist in `CONDUIT_SKILLS_PATH`.
Upstream credentials are encrypted with ChaCha20-Poly1305 and persisted in
`CONDUIT_CREDENTIALS_PATH`; configure `CONDUIT_MASTER_KEY_HEX` as 32 random
bytes encoded in hex. Back up that key with the encrypted credential file.
Generate a key with `openssl rand -hex 32`.
`CONDUIT_CREDENTIALS_JSON` remains available for environment-managed shared
credentials. Keep the service on a private network behind `ptyktos-api`; the API
process needs matching `CONDUIT_CATALOG_URL` and `CONDUIT_SERVICE_TOKEN`.

Admin API:

- `POST /v1/admin/catalog` with one `HttpTool` JSON object; `DELETE /v1/admin/catalog/{id}`.
- `POST /v1/admin/catalog/import` with `{"tools":[...]}` to validate and load up to 5,000 provider tools atomically.
- `POST /v1/admin/catalog/openapi` with `{provider, category, tenant_id?, base_url?, credential?, additional_credentials?, spec}` to import OpenAPI operations.
- `GET /v1/admin/catalog/sources/apis-guru?q=...&limit=25` to search the maintained APIs.guru directory, and `POST /v1/admin/catalog/sources/apis-guru/import` with `{api_id, version, category?, tenant_id?, credential?, additional_credentials?}` to import a selected version. Automatic directory imports require the OpenAPI document to declare a CC0 license.
  Imports JSON, URL-encoded forms, multipart, plain text, and XML request bodies. Represent a multipart upload inside `body` as `{ "$file": { "filename": "report.pdf", "content_type": "application/pdf", "base64": "JVBERi0..." } }`; decoded files total at most 32 MiB per call.
- OAuth bindings can be connected by an authenticated customer through
  `POST /v1/catalog/oauth/start` on Webfold API, which returns an authorization
  URL. Configure `CONDUIT_OAUTH_REDIRECT_URI` as the public
  `https://<api-host>/v1/catalog/oauth/callback`; the callback is proxied back to
  Conduit and stores returned tokens in the encrypted tenant credential store.
  The CLI `conduit login <tool-id> <credential-name>` starts this flow and opens
  the provider authorization URL in the system browser when available.
- `POST /v1/admin/bundles` with `{skill, tools, credentials}` to register a skill and its tools/credentials as one transaction.
- `POST /v1/admin/memberships` with `{tenant_id, member_id, role, tool_ids}`; delete with `DELETE /v1/admin/memberships/{tenant}/{member}`.
- `POST /v1/admin/cli` with a `CliTool` JSON object; `DELETE /v1/admin/cli/{id}`.
- `POST /v1/skills` with `{name, description, content, tenant_id}`; `DELETE /v1/skills/{name}`.
- The coordination bus (`conduit::hcom`), service-token auth: `POST /v1/hcom/events` with `{session_id, agent_id, kind, body}` (body up to 64 KiB; a write that cannot be made is a 500, never a 200) and `GET /v1/hcom/events?after=<n>&kind=&session_id=&limit=` (no `after`: the last `limit` events; with it, a resumable page and the `next` position to pass back). There are no `/api/v1/hcom/*` routes.
- `POST /v1/admin/credentials/{tenant}/{name}` with `{"value":"..."}`; use `_shared` for a shared provider key. `DELETE` the same path to revoke it.

Internal read/call API:

- `POST /mcp` supports MCP initialize, ping, tools/list, and tools/call. Initialize returns `Mcp-Session-Id`; subsequent requests can use it to bind a session to the authenticated tenant/member.
- `GET /mcp` opens the session event stream and replays events after `Last-Event-ID`; `DELETE /mcp` closes that session. The stream retains the latest 1,000 events per live session.
- OAuth authorization handoffs persist encrypted in `CONDUIT_OAUTH_STATE_PATH` (default `./data/oauth-state.enc.json`) and survive service restarts.
- `GET /v1/catalog?q=...&category=...&provider=...`, `GET /v1/catalog/{id}`,
  `POST /v1/catalog/{id}/call` with `{query, body}`.
- `GET /v1/providers` lists providers visible to the authenticated tenant with
  tool counts and categories.
- `GET /v1/cli`, `POST /v1/cli/{id}/run` with `{args:[...]}`; admin-authenticated
  `GET /v1/admin/runs` returns bounded server-run receipts.
- Admin-authenticated `GET /v1/admin/calls` returns persisted HTTP call receipts;
  `GET /v1/admin/credentials/health` reports configured/missing/expired bindings
  without returning secret values or making provider calls. `POST
  /v1/admin/credentials/probe` explicitly probes a read-only GET tool, suppresses
  its response body, and persists any OAuth refresh; upstream requests may incur
  provider charges.
- `GET /v1/skills?q=...`, `GET /v1/skills/{name}`.

Server CLI tools are disabled until `CONDUIT_CLI_ALLOWLIST_JSON` maps operator
approved IDs to absolute executable paths (for example
`{"stripe":"/usr/local/bin/stripe"}`). A tool references an allowlisted ID,
never an arbitrary path, and must declare `allowed_arg_prefixes` for the
permitted subcommands. Runs avoid a shell, clear inherited environment,
inject only named encrypted credentials, cap arguments/output, enforce a
timeout, and persist an audit receipt.

OpenAPI ingestion supports GET/POST/PUT/PATCH/DELETE operations, including
declared path parameters. Their call arguments use `{path:{...},query:{...},body:...}`.
Set `x-price-micros` on operations for price metadata, and provide credential
bindings during import when the provider requires authentication. This imports
operator-provided OpenAPI documents and the APIs.guru directory. Directory search is live; import is restricted to specs declaring CC0 so catalogue operators can publish the resulting tools.

Credential bindings support `env`, `cli_auth`, `secret_file`, and `oauth`.
OAuth credentials are JSON objects containing `refresh_token` and may include
`access_token` plus `expires_at_unix`. An `oauth` binding names a `token_url`
and optional stored client ID/secret credential names. Expired access tokens
refresh under a single-flight lock; rotated refresh tokens and expiry are
written back to the encrypted credential store. OAuth registration requires
`CONDUIT_MASTER_KEY_HEX`.

Tenant-owned entries use `tenant_id`; the API derives the tenant from the
verified Webfold API key and forwards tenant and account identity in
`x-ptyktos-tenant` and `x-ptyktos-member`. Entries without a tenant are shared.
Membership roles are `owner`, `admin`, `member`, and `viewer`; optional
`tool_ids` restrict non-owner/admin members to named tools. Set
`CONDUIT_ENFORCE_MEMBERSHIP=true` to reject members that have not been
provisioned. Without it, existing API deployments retain compatibility.

Conduit publishes a Transport dialkey record when `CONDUIT_DIALKEY` is set.
Set `CONDUIT_DIALKEY_IP` when the bind address is not the externally reachable
address. `/health` reports service readiness and catalogue counts; admin-authenticated
`/metrics` exposes uptime, call/failure totals, and credential-encryption status.
To surface Conduit in Webfold OpsFold, set `PTYKTOS_API_URL` and
`PTYKTOS_OPS_TOKEN` in Conduit, and the same `PTYKTOS_OPS_TOKEN` in the API.
The API heartbeat receiver enforces the token whenever it is configured.

### Operately outbox driver

`conduit::task_bus_outbox::OutboxAdapter::run_once` is only a pass; the
catalog daemon runs it in the background through `conduit::outbox_driver`.
The driver is off unless `CONDUIT_OUTBOX_PROVIDER_URL` is set (intents enqueued
to the outbox log are then never delivered). It is configured by env:

| variable | meaning | default |
|---|---|---|
| `CONDUIT_OUTBOX_PROVIDER_URL` | Operately base URL; enables the driver | off |
| `CONDUIT_OUTBOX_TOKEN_ENV` | the **name** of the env var holding the API token (the token itself is never configured here) | `OPERATELY_API_KEY` |
| `CONDUIT_OUTBOX_PROJECT_ID` | Operately project to mirror into | required |
| `CONDUIT_OUTBOX_LOG` | outbox log path | `./data/outbox.log` |
| `CONDUIT_OUTBOX_DUE_DAYS` | due date sent on create = today + N days | 30 |
| `CONDUIT_OUTBOX_INTERVAL_MS` | wait between healthy passes | 30000 |
| `CONDUIT_OUTBOX_BACKOFF_BASE_MS` / `_CAP_MS` | provider-error backoff, doubling from base to cap | 1000 / 300000 |
| `CONDUIT_OUTBOX_SHUTDOWN_GRACE_MS` | how long shutdown waits for a pass in flight | 10000 |

One driver per outbox log: the driver holds an advisory lock on
`<log>.driver.lock`; a second daemon on the same log keeps serving and reports
`refused`. A 401 from the provider stops the driver (`auth_failed`), it is
not retried. SIGINT/SIGTERM stops the driver between passes. Admin
`/metrics` carries an `outbox_driver` object of counters and a state label;
log lines carry counts only, never task content or the token.

The hosted service persists tool/skill definitions and encrypts managed
credentials at rest. The Webfold API verifies caller identity, chooses the tenant from verified API-key
metadata, enforces plan gates, and bills calls. Keep the service private: its
tenant header is trusted from that authenticated API boundary. Tool definitions
must come from trusted administrators and the deployment must enforce outbound
network policy for registered URLs. The catalog ships with no vendor inventory;
providers are added as `HttpTool` definitions.

## Further documentation

- [Hooks](docs/HOOKS.md)
- [Remote (HTTP) MCP upstreams: status and design](docs/REMOTE-MCP.md)

## Example

```rust
use conduit::tool_registry::{CredentialBinding, HttpTool, ToolRegistry};
use serde_json::json;

let mut registry = ToolRegistry::new();
registry.set_credential("search-key", "secret-value");
registry.register(HttpTool {
    id: "search.web".into(), tenant_id: None, provider: "example".into(),
    name: "Web search".into(), description: "Search public web pages".into(),
    category: "research".into(), method: "GET".into(),
    url: "https://api.example.test/search".into(),
    query_parameters: vec!["q".into()], path_parameters: vec![], input_schema: json!({"type":"object"}),
    request_content_type: None,
    price_micros: 0,
    credential: Some(CredentialBinding {
        name: "search-key".into(), injector: "env".into(), secret_field: "access_token".into(),
        token_url: None, authorization_url: None, scopes: vec![],
        client_id_credential: None, client_secret_credential: None,
        client_auth_method: None,
        header: "authorization".into(), prefix: "Bearer ".into(), query_parameter: None,
    }),
    additional_credentials: vec![],
})?;
let matches = registry.search("web search", None);
```

## Build

```sh
cargo build --release
```

The skill adapter source now lives at `src/agent_skill/`; use
`conduit::agent_skill` instead of the former standalone `agent_skill` package.
The old checkout remains available as source history; remove it only after
downstream imports are migrated.

SPDX: `Apache-2.0` for Conduit, including the folded adapter crate (it was `MIT OR Apache-2.0`) and `taskq` (it was `MIT`). Code
ported from other projects keeps its own notice: see [`NOTICE`](NOTICE) (`src/codemode.rs` is ported from `assimelha/cmcp`, MIT;
`src/a2a.rs` is lifted from `Nasiko-Labs/nasiko`, Apache-2.0).
