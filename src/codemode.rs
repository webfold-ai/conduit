//! Code-mode MCP execution: instead of one tool-call per model turn against a
//! flat federated catalog, agent-written TypeScript runs inside a sandboxed
//! QuickJS engine and calls tools as typed async functions — `search()` to
//! filter the catalog, `execute()` to call across servers, chaining or
//! `Promise.all`-ing calls in a single round trip.
//!
//! Ported from github.com/assimelha/cmcp (MIT License, Copyright (c) 2026
//! Assim ElHammouti) and adapted to this crate's `federation::{Upstream,
//! CatalogEntry, prefixed_name}` instead of cmcp's `rmcp`-based `ClientPool`.
//! cmcp's own `ClientPool::call_tool` locks one upstream at a time (a
//! `Mutex` per server), so concurrent `Promise.all` calls to different
//! servers run in parallel; `federation::call_federated` instead takes
//! `&mut [Upstream]` (single-caller use in syndesi), which would serialize
//! all calls behind one lock if used as-is. To preserve that concurrency
//! property, `dispatch_call` below locks only the one `Upstream` a call
//! targets rather than going through `call_federated`.
//!
//! Not ported: cmcp's config/CLI/install layer (`config.rs`, `main.rs`,
//! `import.rs`) — server configuration here is `federation::McpConfig`, and
//! hot-reload / CLI installation are product concerns for whatever wires
//! this in (syndesi's `mcp.rs`), not this crate. Also not ported: image
//! content extraction — `McpStdioClient::call_tool` already collapses a
//! tool's response to concatenated text blocks, so there is no binary image
//! data left by the time it reaches this module.

use std::sync::Arc;

use hashtrinity::Error;
use oxc::allocator::Allocator;
use oxc::codegen::Codegen;
use oxc::parser::Parser;
use oxc::semantic::SemanticBuilder;
use oxc::span::SourceType;
use oxc::transformer::{TransformOptions, Transformer};
use rquickjs::context::EvalOptions;
use rquickjs::prelude::Async;
use rquickjs::{async_with, AsyncContext, AsyncRuntime, CatchResultExt, Function, Promise, Value};
use tokio::sync::Mutex;

use crate::federation::{prefixed_name, CatalogEntry, Upstream};

/// Default max response length in characters (~10k tokens).
const DEFAULT_MAX_LENGTH: usize = 40_000;

#[derive(Error, Debug)]
pub enum CodeModeError {
    #[error("TypeScript transpile error: {0}")]
    Transpile(String),
    #[error("JS eval error: {0}")]
    Eval(String),
    #[error("JSON error: {0}")]
    Json(String),
}

/// Sandboxed engine over an already-spawned catalog. Construct upstreams and
/// the catalog with `federation::spawn_upstreams`/`build_catalog`, same as
/// any other federation caller — this module only adds a code-execution path
/// on top, it doesn't change how servers are discovered or connected.
pub struct CodeModeEngine {
    #[allow(dead_code)]
    rt: AsyncRuntime,
    ctx: AsyncContext,
    upstream_names: Arc<Vec<String>>,
    upstreams: Arc<Vec<Mutex<Upstream>>>,
    catalog: Arc<Vec<CatalogEntry>>,
}

fn eval_opts() -> EvalOptions {
    let mut opts = EvalOptions::default();
    opts.global = true;
    opts.strict = false;
    // Agent code is already wrapped in `(async () => { ... })()`, which
    // returns a Promise. `promise = true` would add JS_EVAL_FLAG_ASYNC on
    // top of that, double-wrapping the result as Promise<Promise<T>>.
    opts.promise = false;
    opts
}

const CONSOLE_SHIM: &str = r#"
const console = {
  _write(level, args) {
    const msg = args.map(a => {
      if (typeof a === 'string') return a;
      try { return JSON.stringify(a); } catch { return String(a); }
    }).join(' ');
    __stderr(level + ': ' + msg);
  },
  log(...args)   { this._write('LOG', args); },
  info(...args)  { this._write('INFO', args); },
  warn(...args)  { this._write('WARN', args); },
  error(...args) { this._write('ERROR', args); },
  debug(...args) { this._write('DEBUG', args); },
};
"#;

impl CodeModeEngine {
    pub async fn new(
        upstreams: Vec<Upstream>,
        catalog: Vec<CatalogEntry>,
    ) -> Result<Self, CodeModeError> {
        let upstream_names = upstreams.iter().map(|u| u.name.clone()).collect();
        let upstreams: Vec<Mutex<Upstream>> = upstreams.into_iter().map(Mutex::new).collect();

        let rt = AsyncRuntime::new().map_err(|e| CodeModeError::Eval(e.to_string()))?;
        rt.set_memory_limit(64 * 1024 * 1024).await; // 64 MB
        let ctx = AsyncContext::full(&rt)
            .await
            .map_err(|e| CodeModeError::Eval(e.to_string()))?;

        async_with!(ctx => |ctx| {
            let stderr_fn = Function::new(ctx.clone(), |msg: String| {
                eprintln!("[js] {msg}");
            })
            .map_err(|e| CodeModeError::Eval(format!("failed to create __stderr: {e}")))?;

            ctx.globals().set("__stderr", stderr_fn)
                .map_err(|e| CodeModeError::Eval(format!("failed to set __stderr: {e}")))?;

            ctx.eval::<(), _>(CONSOLE_SHIM)
                .catch(&ctx)
                .map_err(|e| CodeModeError::Eval(format!("failed to install console shim: {e}")))?;

            Ok::<_, CodeModeError>(())
        })
        .await?;

        Ok(Self {
            rt,
            ctx,
            upstream_names: Arc::new(upstream_names),
            upstreams: Arc::new(upstreams),
            catalog: Arc::new(catalog),
        })
    }

    /// `search()` — agent TypeScript that filters the tool catalog. The
    /// global `tools` array carries `{ server, name, description,
    /// input_schema }` per entry.
    pub async fn search(
        &self,
        code: &str,
        max_length: Option<usize>,
    ) -> Result<serde_json::Value, CodeModeError> {
        let max_len = max_length.unwrap_or(DEFAULT_MAX_LENGTH);
        let catalog_json_str =
            serde_json::to_string(&catalog_tools_json(&self.catalog, &self.upstream_names))
                .map_err(|e| CodeModeError::Json(e.to_string()))?;
        let code = transpile_agent_code(
            code,
            &type_declarations(&self.catalog, &self.upstream_names),
        )?;

        let result = async_with!(self.ctx => |ctx| {
            let tools_val: Value = ctx.json_parse(catalog_json_str)
                .catch(&ctx)
                .map_err(|e| CodeModeError::Eval(format!("failed to parse catalog: {e}")))?;

            ctx.globals().set("tools", tools_val)
                .map_err(|e| CodeModeError::Eval(format!("failed to set tools: {e}")))?;

            let wrapped = format!("(async () => {{ {code} }})()");

            let promise: Promise = ctx.eval_with_options(wrapped, eval_opts())
                .catch(&ctx)
                .map_err(|e| CodeModeError::Eval(format!("JS eval error: {e}")))?;

            let result: Value = promise.into_future::<Value>()
                .await
                .catch(&ctx)
                .map_err(|e| CodeModeError::Eval(format!("JS promise rejected: {e}")))?;

            stringify_result(&ctx, result)
        })
        .await?;

        let text = serde_json::to_string_pretty(&result)
            .map_err(|e| CodeModeError::Json(e.to_string()))?;
        let truncated = truncate_response(text, max_len);
        Ok(serde_json::from_str(&truncated).unwrap_or(serde_json::Value::String(truncated)))
    }

    /// `execute()` — agent TypeScript that calls tools across servers. Each
    /// server is a global proxy object: `await github.create_issue({ ... })`.
    pub async fn execute(
        &self,
        code: &str,
        max_length: Option<usize>,
    ) -> Result<serde_json::Value, CodeModeError> {
        let max_len = max_length.unwrap_or(DEFAULT_MAX_LENGTH);
        let upstreams = self.upstreams.clone();
        let catalog = self.catalog.clone();
        let code = transpile_agent_code(
            code,
            &type_declarations(&self.catalog, &self.upstream_names),
        )?;

        let result = async_with!(self.ctx => |ctx| {
            let call_tool_fn = Function::new(
                ctx.clone(),
                Async(move |server: String, tool: String, params_json: String| {
                    let upstreams = upstreams.clone();
                    let catalog = catalog.clone();
                    async move {
                        let params: serde_json::Value = serde_json::from_str(&params_json)
                            .unwrap_or(serde_json::Value::Object(serde_json::Map::new()));
                        dispatch_call(&upstreams, &catalog, &server, &tool, params).await
                    }
                }),
            )
            .map_err(|e| CodeModeError::Eval(format!("failed to create __call_tool: {e}")))?;

            ctx.globals().set("__call_tool", call_tool_fn)
                .map_err(|e| CodeModeError::Eval(format!("failed to set __call_tool: {e}")))?;

            let mut setup = String::new();
            let mut server_names: Vec<&str> = self.upstream_names.iter().map(|s| s.as_str()).collect();
            server_names.sort();
            server_names.dedup();

            for name in &server_names {
                let js_name = name.replace('-', "_");
                setup.push_str(&format!(
                    r#"const {js_name} = new Proxy({{}}, {{
  get(_, tool) {{
    return async (args = {{}}) => {{
      const resultJson = await __call_tool("{name}", tool, JSON.stringify(args));
      try {{ return JSON.parse(resultJson); }} catch {{ return resultJson; }}
    }};
  }}
}});
"#
                ));
            }

            let catalog_json_str = serde_json::to_string(&catalog_tools_json(&self.catalog, &self.upstream_names))
                .unwrap_or_else(|_| "[]".to_owned());
            setup.push_str(&format!("const tools = {catalog_json_str};"));

            let wrapped = format!("(async () => {{ {setup}\n{code} }})()");

            let promise: Promise = ctx.eval_with_options(wrapped, eval_opts())
                .catch(&ctx)
                .map_err(|e| CodeModeError::Eval(format!("JS eval error: {e}")))?;

            let result: Value = promise.into_future::<Value>()
                .await
                .catch(&ctx)
                .map_err(|e| CodeModeError::Eval(format!("JS promise rejected: {e}")))?;

            stringify_result(&ctx, result)
        })
        .await?;

        let text = serde_json::to_string_pretty(&result)
            .map_err(|e| CodeModeError::Json(e.to_string()))?;
        let truncated = truncate_response(text, max_len);
        Ok(serde_json::from_str(&truncated).unwrap_or(serde_json::Value::String(truncated)))
    }
}

/// Look up the catalog entry for `server`.`tool` and call it, locking only
/// that one upstream — see the module doc comment for why this doesn't go
/// through `federation::call_federated`.
async fn dispatch_call(
    upstreams: &[Mutex<Upstream>],
    catalog: &[CatalogEntry],
    server: &str,
    tool: &str,
    arguments: serde_json::Value,
) -> String {
    let prefixed = prefixed_name(server, tool);
    let Some(entry) = catalog.iter().find(|e| e.prefixed_name == prefixed) else {
        return format!(r#"{{"error":"no such tool: {server}.{tool}"}}"#);
    };
    let mut upstream = upstreams[entry.upstream_idx].lock().await;
    match upstream.client.call_tool(&entry.tool.name, arguments).await {
        Ok(text) => text,
        Err(e) => format!(r#"{{"error":"{}"}}"#, e.to_string().replace('"', "\\\"")),
    }
}

/// Convert a JS Value back to serde_json::Value via JSON.stringify.
fn stringify_result<'js>(
    ctx: &rquickjs::Ctx<'js>,
    value: Value<'js>,
) -> Result<serde_json::Value, CodeModeError> {
    let json_rq_str = ctx
        .json_stringify(value)
        .catch(ctx)
        .map_err(|e| CodeModeError::Eval(format!("failed to stringify: {e}")))?;

    let json_std_str = match json_rq_str {
        Some(s) => s
            .to_string()
            .map_err(|e| CodeModeError::Eval(format!("string conversion: {e}")))?,
        None => "null".to_owned(),
    };

    serde_json::from_str(&json_std_str).map_err(|e| CodeModeError::Json(e.to_string()))
}

/// Prepend type declarations, wrap in an async function, and transpile
/// TypeScript to JavaScript. Wrapping in a function makes bare `return`
/// statements in agent code valid during transpilation; afterward the
/// function body is extracted for the sandbox to re-wrap in its own IIFE.
fn transpile_agent_code(code: &str, type_decls: &str) -> Result<String, CodeModeError> {
    let ts_source = format!("{type_decls}\nasync function __agent__() {{\n{code}\n}}");
    let js = ts_to_js(&ts_source).map_err(CodeModeError::Transpile)?;

    let body = if let Some(start) = js.find("async function __agent__()") {
        let after_fn = &js[start..];
        if let Some(open) = after_fn.find('{') {
            let inner = &after_fn[open + 1..];
            if let Some(close) = inner.rfind('}') {
                inner[..close].trim().to_string()
            } else {
                inner.trim().to_string()
            }
        } else {
            js
        }
    } else {
        js
    };

    Ok(body)
}

/// Transpile TypeScript to JavaScript by stripping type annotations (oxc).
fn ts_to_js(source: &str) -> Result<String, String> {
    let allocator = Allocator::default();
    let path = std::path::Path::new("input.ts");
    let source_type = SourceType::from_path(path).map_err(|e| format!("{e}"))?;

    let parser_ret = Parser::new(&allocator, source, source_type).parse();
    if !parser_ret.errors.is_empty() {
        let msgs: Vec<String> = parser_ret.errors.iter().map(|e| format!("{e}")).collect();
        return Err(format!("parse error: {}", msgs.join("; ")));
    }
    let mut program = parser_ret.program;

    let semantic_ret = SemanticBuilder::new()
        .with_excess_capacity(2.0)
        .build(&program);
    if !semantic_ret.errors.is_empty() {
        let msgs: Vec<String> = semantic_ret.errors.iter().map(|e| format!("{e}")).collect();
        return Err(format!("semantic error: {}", msgs.join("; ")));
    }
    let scoping = semantic_ret.semantic.into_scoping();

    let options = TransformOptions::default();
    let transform_ret =
        Transformer::new(&allocator, path, &options).build_with_scoping(scoping, &mut program);
    if !transform_ret.errors.is_empty() {
        let msgs: Vec<String> = transform_ret
            .errors
            .iter()
            .map(|e| format!("{e}"))
            .collect();
        return Err(format!("transform error: {}", msgs.join("; ")));
    }

    Ok(Codegen::new().build(&program).code)
}

/// All catalog entries as `{ server, name, description, input_schema }`, for
/// injection into the JS sandbox as the global `tools` array.
fn catalog_tools_json(catalog: &[CatalogEntry], upstream_names: &[String]) -> serde_json::Value {
    let entries: Vec<serde_json::Value> = catalog
        .iter()
        .map(|e| {
            serde_json::json!({
                "server": upstream_names.get(e.upstream_idx).cloned().unwrap_or_default(),
                "name": e.tool.name,
                "description": e.tool.description,
                "input_schema": e.tool.input_schema,
            })
        })
        .collect();
    serde_json::Value::Array(entries)
}

/// Generate `declare const <server>: { tool(params): Promise<any>; ... }`
/// blocks from each server's JSON-Schema tool definitions, so agent code
/// gets typed autocomplete in `execute()`.
fn type_declarations(catalog: &[CatalogEntry], upstream_names: &[String]) -> String {
    let mut servers: std::collections::BTreeMap<&str, Vec<&CatalogEntry>> =
        std::collections::BTreeMap::new();
    for entry in catalog {
        let server = upstream_names
            .get(entry.upstream_idx)
            .map(|s| s.as_str())
            .unwrap_or("");
        servers.entry(server).or_default().push(entry);
    }

    let mut out = String::new();
    out.push_str("declare const tools: Array<{ server: string; name: string; description: string; input_schema: any }>;\n\n");

    for (server, tools) in &servers {
        let js_name = server.replace('-', "_");
        if !is_valid_js_ident(&js_name) {
            continue;
        }

        out.push_str(&format!("declare const {js_name}: {{\n"));
        for entry in tools {
            let params_type = schema_to_ts_params(&entry.tool.input_schema);
            let desc = entry
                .tool
                .description
                .replace('\n', " ")
                .replace("*/", "* /");
            if !desc.is_empty() {
                out.push_str(&format!("  /** {desc} */\n"));
            }
            let name_str = if is_valid_js_ident(&entry.tool.name) {
                format!(
                    "{name}(params: {{ {params_type} }}): Promise<any>;",
                    name = entry.tool.name
                )
            } else {
                format!(
                    "\"{name}\"(params: {{ {params_type} }}): Promise<any>;",
                    name = entry.tool.name
                )
            };
            out.push_str(&format!("  {name_str}\n"));
        }
        out.push_str("};\n\n");
    }

    out
}

/// Convert a JSON Schema `input_schema` to a TypeScript-style parameter
/// string, e.g. `title: string; width?: number`.
fn schema_to_ts_params(schema: &serde_json::Value) -> String {
    let Some(properties) = schema.get("properties").and_then(|v| v.as_object()) else {
        return String::new();
    };

    let required: Vec<&str> = schema
        .get("required")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|v| v.as_str()).collect())
        .unwrap_or_default();

    let mut params = Vec::new();
    for (name, prop) in properties {
        let ts_type = json_type_to_ts(prop);
        let optional = if required.contains(&name.as_str()) {
            ""
        } else {
            "?"
        };
        let name_str = if is_valid_js_ident(name) {
            format!("{name}{optional}")
        } else {
            format!("\"{name}\"{optional}")
        };
        params.push(format!("{name_str}: {ts_type}"));
    }

    params.join("; ")
}

fn json_type_to_ts(schema: &serde_json::Value) -> String {
    if let Some(enum_vals) = schema.get("enum").and_then(|v| v.as_array()) {
        let literals: Vec<String> = enum_vals
            .iter()
            .map(|v| match v {
                serde_json::Value::String(s) => format!("\"{s}\""),
                other => other.to_string(),
            })
            .collect();
        return literals.join(" | ");
    }

    let type_str = schema.get("type").and_then(|v| v.as_str()).unwrap_or("any");

    match type_str {
        "string" => "string".to_string(),
        "number" | "integer" => "number".to_string(),
        "boolean" => "boolean".to_string(),
        "null" => "null".to_string(),
        "array" => {
            if let Some(items) = schema.get("items") {
                format!("{}[]", json_type_to_ts(items))
            } else {
                "any[]".to_string()
            }
        }
        "object" => {
            if let Some(props) = schema.get("properties").and_then(|v| v.as_object()) {
                if props.is_empty() {
                    "Record<string, any>".to_string()
                } else {
                    format!("{{ {} }}", schema_to_ts_params(schema))
                }
            } else {
                "Record<string, any>".to_string()
            }
        }
        _ => "any".to_string(),
    }
}

fn is_valid_js_ident(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let mut chars = s.chars();
    let first = chars.next().unwrap();
    if !first.is_ascii_alphabetic() && first != '_' && first != '$' {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// Truncate a response to `max_len` characters, appending a notice if truncated.
pub fn truncate_response(text: String, max_len: usize) -> String {
    if max_len == 0 || text.len() <= max_len {
        return text;
    }
    let cut = text[..max_len].rfind('\n').unwrap_or(max_len);
    let truncated = &text[..cut];
    let remaining = text.len() - cut;
    format!(
        "{truncated}\n\n[truncated — {remaining} chars omitted. Use your code to extract only the data you need, or increase max_length.]"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::McpTool;

    fn make_entry(
        server_idx: usize,
        name: &str,
        desc: &str,
        schema: serde_json::Value,
    ) -> CatalogEntry {
        CatalogEntry {
            prefixed_name: prefixed_name(&server_idx.to_string(), name),
            upstream_idx: server_idx,
            tool: McpTool {
                name: name.to_string(),
                description: desc.to_string(),
                input_schema: schema,
                annotations: None,
            },
        }
    }

    #[test]
    fn type_declarations_basic() {
        let catalog = vec![make_entry(
            0,
            "navigate",
            "Navigate to URL",
            serde_json::json!({
                "type": "object",
                "properties": { "url": {"type": "string"} },
                "required": ["url"]
            }),
        )];
        let names = vec!["my-server".to_string()];

        let decls = type_declarations(&catalog, &names);
        assert!(decls.contains("declare const my_server:"), "decls: {decls}");
        assert!(decls.contains("navigate(params:"), "decls: {decls}");
        assert!(decls.contains("url: string"), "decls: {decls}");
    }

    #[test]
    fn type_declarations_quotes_hyphenated_params() {
        let catalog = vec![make_entry(
            0,
            "set_header",
            "Set a header",
            serde_json::json!({
                "type": "object",
                "properties": {
                    "content-type": {"type": "string"},
                    "user-agent": {"type": "string"}
                },
                "required": ["content-type"]
            }),
        )];
        let names = vec!["browser".to_string()];

        let decls = type_declarations(&catalog, &names);
        assert!(decls.contains("\"content-type\":"), "decls: {decls}");
        assert!(decls.contains("\"user-agent\"?:"), "decls: {decls}");
    }

    #[test]
    fn type_declarations_transpile_roundtrip() {
        let catalog = vec![make_entry(
            0,
            "take_screenshot",
            "Capture screenshot",
            serde_json::json!({
                "type": "object",
                "properties": { "format": {"type": "string", "enum": ["png", "jpeg"]} }
            }),
        )];
        let names = vec!["chrome-devtools".to_string()];
        let type_decls = type_declarations(&catalog, &names);

        let agent_code = "return tools.filter(t => t.name.includes(\"screenshot\"))";
        let ts_source = format!("{type_decls}\nasync function __agent__() {{\n{agent_code}\n}}");

        let result = ts_to_js(&ts_source);
        assert!(result.is_ok(), "transpile failed: {:?}", result.err());
        assert!(result.unwrap().contains("return tools.filter"));
    }

    async fn empty_engine() -> CodeModeEngine {
        CodeModeEngine::new(vec![], vec![]).await.unwrap()
    }

    #[tokio::test]
    async fn execute_basic_arithmetic() {
        let engine = empty_engine().await;
        let result = engine.execute("return 1 + 2;", None).await.unwrap();
        assert_eq!(result, serde_json::json!(3));
    }

    #[tokio::test]
    async fn execute_promise_all() {
        let engine = empty_engine().await;
        let result = engine
            .execute(
                r#"
                const results = await Promise.all([
                    Promise.resolve("a"),
                    Promise.resolve("b"),
                ]);
                return results;
                "#,
                None,
            )
            .await
            .unwrap();
        assert_eq!(result, serde_json::json!(["a", "b"]));
    }

    #[tokio::test]
    async fn execute_call_tool_nonexistent_server_returns_error() {
        let engine = empty_engine().await;
        let result = engine
            .execute(
                r#"
                const r = await __call_tool("no_such_server", "some_tool", "{}");
                return JSON.parse(r);
                "#,
                None,
            )
            .await
            .unwrap();
        assert!(result.get("error").is_some());
    }

    #[tokio::test]
    async fn search_filters_catalog() {
        let engine = empty_engine().await;
        let result = engine.search("return tools.length;", None).await.unwrap();
        assert_eq!(result, serde_json::json!(0));
    }
}
