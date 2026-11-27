# conduit-mcp

The one MCP **server** protocol core for this ecosystem: JSON-RPC 2.0 framing, the lifecycle (`initialize`, `ping`,
`notifications/*`), `tools/list` and `tools/call` dispatch, and the spec's error rules. It does no I/O and needs no async
runtime, so a blocking stdio server, a tokio server and an HTTP server all call the same functions.

A server supplies its tools and nothing else:

```rust
use conduit_mcp::{handle_line, serve_stdio, CallError, Describe, Handler, ServerInfo, Tool, ToolResult};
// synchronous tools: implement Describe + Handler, then serve_stdio(&server, stdin.lock(), stdout)
// async tools: implement Describe, call `route(&server, &line)`, await the Routed::Call yourself, reply with `call_response`
```

Why one copy: the hand-rolled copies disagreed (every failure `-32000`, malformed JSON dropped without a reply, no
protocol-version negotiation). The rules and the tests that pin them are in `src/lib.rs` and `src/tests.rs`.

This is the server half. The client half (stdio and Streamable HTTP transports) is the next extraction; see
`../docs/REMOTE-MCP.md`.
