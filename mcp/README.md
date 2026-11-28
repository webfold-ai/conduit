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

## The client (feature `client`)

A blocking, runtime-free MCP client with the two transports MCP defines for tool servers: a spawned process speaking
newline-delimited JSON (`StdioSession`) and a remote endpoint speaking Streamable HTTP (`HttpSession`, which tracks
`Mcp-Session-Id` and sends `MCP-Protocol-Version`). Both implement `McpTransport` (`initialize`, `list_tools`, `call_tool`).
Every failure is a typed `Err`; lines and bodies are bounded; a deadline is the configured `timeout_ms`. It was written and
tested in `telos-agent`; it lives here so there is one implementation. An async caller wraps a call in `spawn_blocking`.

```toml
conduit-mcp = { git = "https://github.com/webfold-ai/conduit", package = "conduit-mcp", features = ["client"] }
```
