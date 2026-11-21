# Remote (HTTP) MCP upstreams: status and the design to build

**Status, checked 2026-11-22 at db542e6: not implemented on main.** `federation::spawn_upstreams` records every
`McpConfig::Remote` entry as skipped with "remote (HTTP/SSE) MCP transport not implemented yet" (`src/federation.rs`,
the `McpConfig::Remote(_)` arm), and `Upstream.client` is a `McpStdioClient` only. This is the thing that blocks
federating a remote-hosted MCP endpoint such as the Operately/projects board MCP server: a remote endpoint is not a
spawnable local binary.

A working-note from 2026-09-22 reported that a real implementation had been written (a `src/http_client.rs` with an
`McpHttpClient`, an enum `federation::McpClient` with `Stdio` and `Http` variants, a fixture server and an integration test).
No such file or symbol exists on main or in its history (`git grep McpHttpClient origin/main` is empty;
`git log --all -S http_client -- src` finds nothing), so treat that work as not landed. Check the other branches and local
worktrees before rewriting it. The design below is what that note describes; it is a specification for the implementer,
not a description of code that exists.

## Design

- Transport: the MCP "Streamable HTTP" transport (specification revision 2025-03-26). JSON-RPC 2.0 over HTTP POST. The
  response is either `application/json` (parse it directly) or `text/event-stream` (SSE).
- Session: track the `Mcp-Session-Id` header the server returns and send it on later requests, per the specification.
- Same method surface as `client::McpStdioClient` (`initialize`, `list_tools`, `call_tool`, `shutdown`), behind one
  `McpClient` enum, so `build_catalog`, `call_federated` and the hooks path need no change.
- Known limit to state in the code and the tests: taking the LAST parseable `data:` line of an SSE body as the reply is not an
  incremental multi-message reader. It is wrong for a server that streams several JSON-RPC messages (notifications) in one
  response body. Check this against the real target server before claiming "it works".
- Registration: `McpConfig::Remote { url, headers, enabled, timeout }`, the same way local upstreams are registered; the real
  endpoint URL and its auth headers have to come from the operator (never commit them). Live access to the board's MCP tools
  in an agent session is a separate connection mechanism and does not by itself supply a raw endpoint and credentials for
  conduit.
- HTTP client choice: the workspace has a rule of preferring the in-house HTTP client over a general third-party client for
  small wire clients. At db542e6 the manifest already carries `reqwest` (used by `src/tool_registry.rs`), so decide
  deliberately and record why.

## How to prove it (the pattern the earlier note used)

A genuine raw-socket HTTP/1.1 fixture server in `src/bin/` that mirrors the existing stdio echo fixture, an integration test
that spawns it as a real subprocess on an OS-assigned port and drives `spawn_upstreams` to `build_catalog` to
`call_federated` over a real TCP socket (no mock), and a test that the old "not implemented" assertion now proves the
transport is attempted, via a deterministic invalid-URL failure rather than a live network dependency. The test counts in
that note (19 unit, 2 integration) are history and will not match today.
