# conduit

![conduit](assets/social-card.png)

A Rust library and service that gives AI agents one place to find and call tools: local MCP servers, HTTP APIs and command-line programs.

## Status

Version 0.1.0, in development. Not published on crates.io. The library and the `catalog_server` binary are in this repository. The commands below come from the code and the previous README. They were not run for this README, so treat them as not verified here.

## What it does

An agent runtime talks to Conduit instead of to each tool. Conduit can start local MCP servers over stdio and merge their tools into one list (`federation`, `client`). It also keeps a catalog of HTTP tools. Each entry names a URL, a method, an input schema and, if needed, a credential. Callers can search the catalog and call a tool. Conduit adds the credential and records a receipt of the call (`tool_registry`, `catalog_server`).

The hosted catalog server stores tool and skill definitions on disk. It encrypts stored credentials with ChaCha20-Poly1305 and a master key you supply. It has an admin API to add tools, import OpenAPI documents, set tenants and memberships, and manage credentials. Command-line tools run only if an operator lists their absolute paths. Runs use no shell, a cleared environment, a timeout and output limits, and each run leaves an audit receipt.

Other modules include a TypeScript "code mode" over the tool catalog (`codemode`), caller-side hooks with audit records and redaction (`hooks`, see `docs/HOOKS.md`), an artifact server, and a message bus with a leased task queue (`hcom`, with the `taskq` crate). Adapters for several skill collections now live in `src/agent_skill/`. An optional background driver copies queued task intents to a project-tracker API when you configure it.

## Quick start

```sh
cargo build --release
cargo run --release --bin catalog_server
```

The catalog server listens on `CONDUIT_BIND`, which defaults to `127.0.0.1:8181`. Set `CONDUIT_SERVICE_TOKEN` for read and call access and a different `CONDUIT_ADMIN_TOKEN` for catalog changes. Generate the master key with `openssl rand -hex 32` and set it as `CONDUIT_MASTER_KEY_HEX`. Back the key up with the credential file. The other bins are `conduit`, `gateway_server` and `conduit-sessions`. The full list of environment variables and admin endpoints is in the source and in `docs/`.

See `examples/` for Rust examples. Keep the service on a private network. It trusts the tenant header set by the API in front of it.

## Scope and non-goals

- It routes tool calls and stores definitions. It is not a model host or an agent.
- The catalog ships with no tool inventory. You add providers yourself.
- Tool definitions must come from trusted administrators. You must set outbound network rules for the URLs they name.

## Licence

Apache-2.0. See `LICENSE`.

## Attribution

See `NOTICE`. `src/codemode.rs` is ported from `assimelha/cmcp` (MIT). `src/a2a.rs` is lifted from `Nasiko-Labs/nasiko` (Apache-2.0). Other code keeps the notices listed there.

## Security contact

There is no `SECURITY.md` in this repository yet. Report vulnerabilities privately to the repository owners. Do not open a public issue.

### ARD discovery

Set `CONDUIT_ARD_ORIGIN` to the catalog's externally routed HTTPS origin. Agents can read
`/.well-known/ard.json` anonymously, find the registry base URL in its entry and append
`/search`. The manifest publishes only the registry. Search uses the existing service
authentication, trusted tenant identity and membership policy of `/v1/catalog`.

For example, post `{"query":{"text":"read report","filter":{"tags":["reports"]}},"pageSize":10}`
to `/v1/ard/search`. Results describe visible registered HTTP tools and carry the governed
catalog call URL. Search ranks keyword matches, accepts identifier, displayName, type,
publisher, tags and capabilities filters, and returns a pageToken when more results exist.
A discovery result grants no invocation rights.

To resolve a partner's well-known manifest, configure `CONDUIT_ARD_SOURCES` as an array
of objects with `origin` (HTTPS), `peer` (the operator-approved IP for TLS on port 443) and
`tenant`. An authorized caller can then read `GET /v1/ard/sources/{domain}` in that tenant.
A member with a tool allowlist also needs `ard:source:{domain}`. Conduit sends a fresh
credential-free request to the pinned peer, verifies TLS for the configured domain, refuses
redirects, and enforces a five-second deadline and 256 KiB limit. Returned entries are
discovery metadata. Conduit does not register or execute remote tools automatically.
Currently supported entry sources are well-known JSON manifests. HTML link discovery,
in-page JSON-LD ingestion and attestation verification remain open.
