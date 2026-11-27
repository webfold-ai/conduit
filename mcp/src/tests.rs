use super::*;
use std::cell::Cell;

struct Fake {
    calls: Cell<u32>,
    last_args: std::cell::RefCell<Option<Value>>,
}

impl Fake {
    fn new() -> Self {
        Self { calls: Cell::new(0), last_args: std::cell::RefCell::new(None) }
    }
}

impl Describe for Fake {
    fn info(&self) -> ServerInfo {
        let mut i = ServerInfo::new("fake", "9.9.9");
        i.instructions = Some("use the tools".into());
        i
    }
    fn tools(&self) -> Vec<Tool> {
        let mut t = Tool::new("echo", "echoes", json!({"type": "object", "properties": {"s": {"type": "string"}}}));
        t.extra.insert("annotations".into(), json!({"readOnlyHint": true}));
        vec![t, Tool::new("boom", "fails", json!({"type": "object"}))]
    }
}

impl Handler for Fake {
    fn call(&self, name: &str, arguments: Value) -> Result<ToolResult, CallError> {
        self.calls.set(self.calls.get() + 1);
        *self.last_args.borrow_mut() = Some(arguments.clone());
        match name {
            "echo" => Ok(ToolResult::text(arguments["s"].as_str().unwrap_or("").to_string()).with_structured(json!({"n": 1}))),
            "boom" => Ok(ToolResult::error("it broke")),
            "bad" => Err(CallError::InvalidArguments("s must be a string".into())),
            "crash" => Err(CallError::Internal("disk full".into())),
            other => Err(CallError::UnknownTool(other.into())),
        }
    }
}

fn reply(server: &Fake, line: &str) -> Value {
    serde_json::from_str(&handle_line(server, line).expect("a reply")).unwrap()
}

fn err_code(v: &Value) -> i64 {
    v["error"]["code"].as_i64().unwrap_or_else(|| panic!("not an error reply: {v}"))
}

#[test]
fn initialize_echoes_a_supported_version_and_falls_back_to_the_latest() {
    let s = Fake::new();
    for v in SUPPORTED_PROTOCOLS {
        let r = reply(&s, &format!(r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"{v}"}}}}"#));
        assert_eq!(r["result"]["protocolVersion"], *v);
    }
    for params in [r#"{"protocolVersion":"1999-01-01"}"#, r#"{}"#, "null"] {
        let r = reply(&s, &format!(r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{params}}}"#));
        assert_eq!(r["result"]["protocolVersion"], LATEST_PROTOCOL, "{params}");
    }
    let r = reply(&s, r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#);
    assert_eq!(r["result"]["serverInfo"], json!({"name": "fake", "version": "9.9.9"}));
    assert_eq!(r["result"]["capabilities"], json!({"tools": {"listChanged": false}}));
    assert_eq!(r["result"]["instructions"], "use the tools");
}

#[test]
fn instructions_are_omitted_when_the_server_has_none() {
    struct Plain;
    impl Describe for Plain {
        fn info(&self) -> ServerInfo {
            ServerInfo::new("plain", "1")
        }
        fn tools(&self) -> Vec<Tool> {
            vec![]
        }
    }
    let Routed::Reply(r) = route(&Plain, r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#) else { panic!() };
    assert!(r["result"].get("instructions").is_none());
}

#[test]
fn ping_and_tools_list() {
    let s = Fake::new();
    assert_eq!(reply(&s, r#"{"jsonrpc":"2.0","id":7,"method":"ping"}"#)["result"], json!({}));
    let r = reply(&s, r#"{"jsonrpc":"2.0","id":8,"method":"tools/list"}"#);
    let tools = r["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0]["name"], "echo");
    assert_eq!(tools[0]["description"], "echoes");
    assert_eq!(tools[0]["inputSchema"]["type"], "object");
    assert_eq!(tools[0]["annotations"], json!({"readOnlyHint": true}), "extra fields ride along");
}

#[test]
fn a_tool_that_ran_is_a_result_a_failed_tool_is_a_result_with_is_error_and_a_missing_tool_is_a_protocol_error() {
    let s = Fake::new();
    let ok = reply(&s, r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{"s":"hi"}}}"#);
    assert_eq!(ok["result"]["content"][0], json!({"type": "text", "text": "hi"}));
    assert_eq!(ok["result"]["isError"], false);
    assert_eq!(ok["result"]["structuredContent"], json!({"n": 1}));

    let failed = reply(&s, r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"boom"}}"#);
    assert_eq!(failed["result"]["isError"], true, "the model must see a tool failure");
    assert!(failed.get("error").is_none());

    assert_eq!(err_code(&reply(&s, r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nope"}}"#)), code::INVALID_PARAMS);
    assert_eq!(err_code(&reply(&s, r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"bad"}}"#)), code::INVALID_PARAMS);
    assert_eq!(err_code(&reply(&s, r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"crash"}}"#)), code::INTERNAL_ERROR);
}

#[test]
fn tools_call_validates_its_params_before_running_anything() {
    let s = Fake::new();
    for line in [
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call"}"#,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}"#,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":5}}"#,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":[1]}}"#,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":"x"}}"#,
    ] {
        assert_eq!(err_code(&reply(&s, line)), code::INVALID_PARAMS, "{line}");
    }
    assert_eq!(s.calls.get(), 0, "no tool ran on bad params");
    reply(&s, r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo"}}"#);
    assert_eq!(*s.last_args.borrow(), Some(json!({})), "absent arguments reach the tool as an empty object");
}

#[test]
fn a_notification_never_gets_a_reply_and_a_notified_tool_call_never_runs() {
    let s = Fake::new();
    for line in [
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        r#"{"jsonrpc":"2.0","method":"no/such/method"}"#,
        r#"{"jsonrpc":"1.0","method":"ping"}"#,
        r#"{"jsonrpc":"2.0","method":"tools/call","params":{"name":"echo"}}"#,
        r#"{"jsonrpc":"2.0","params":{}}"#,
    ] {
        assert_eq!(handle_line(&s, line), None, "{line}");
    }
    assert_eq!(s.calls.get(), 0, "a notification cannot run a tool");
}

#[test]
fn malformed_messages_are_answered_not_dropped() {
    let s = Fake::new();
    let parse = reply(&s, "{not json");
    assert_eq!((err_code(&parse), &parse["id"]), (code::PARSE_ERROR, &Value::Null));
    let batch = reply(&s, r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#);
    assert_eq!((err_code(&batch), &batch["id"]), (code::INVALID_REQUEST, &Value::Null));
    assert_eq!(err_code(&reply(&s, r#"42"#)), code::INVALID_REQUEST);
    let no_method = reply(&s, r#"{"jsonrpc":"2.0","id":9}"#);
    assert_eq!((err_code(&no_method), &no_method["id"]), (code::INVALID_REQUEST, &json!(9)));
    let wrong_ver = reply(&s, r#"{"jsonrpc":"1.0","id":"a","method":"ping"}"#);
    assert_eq!((err_code(&wrong_ver), &wrong_ver["id"]), (code::INVALID_REQUEST, &json!("a")));
}

#[test]
fn an_unknown_method_is_method_not_found_and_the_id_comes_back_as_it_was_sent() {
    let s = Fake::new();
    for id in [json!(1), json!("abc"), json!(0), json!(null)] {
        let line = json!({"jsonrpc": "2.0", "id": id, "method": "sampling/createMessage"}).to_string();
        let r = reply(&s, &line);
        assert_eq!(err_code(&r), code::METHOD_NOT_FOUND);
        assert_eq!(r["id"], id);
        assert!(r["error"]["message"].as_str().unwrap().contains("sampling/createMessage"));
    }
}

#[test]
fn the_async_path_gives_the_same_answer_as_the_sync_path() {
    let s = Fake::new();
    let line = r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{"s":"x"}}}"#;
    let sync = reply(&s, line);
    let Routed::Call { id, name, arguments } = route(&s, line) else { panic!("a tools/call is routed to the caller") };
    assert_eq!((id.clone(), name.as_str(), arguments.clone()), (json!(3), "echo", json!({"s": "x"})));
    assert_eq!(call_response(id, s.call(&name, arguments)), sync);
    assert_eq!(s.calls.get(), 2, "route itself ran nothing");
}

#[test]
fn serve_stdio_answers_line_by_line_skips_blanks_and_stays_quiet_for_notifications() {
    let s = Fake::new();
    let input = "\n{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n\n{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\nnot json\n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n";
    let mut out = Vec::new();
    serve_stdio(&s, input.as_bytes(), &mut out).unwrap();
    let text = String::from_utf8(out).unwrap();
    let lines: Vec<Value> = text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(lines.len(), 3, "ping, the parse error and tools/list; the notification is silent: {text}");
    assert_eq!(lines[0]["id"], 1);
    assert_eq!(lines[1]["error"]["code"], code::PARSE_ERROR);
    assert_eq!(lines[2]["id"], 2);
    assert!(text.ends_with('\n'));
}

#[test]
fn an_existing_descriptor_and_result_are_adopted_as_they_are() {
    let d = json!({"name": "t", "description": "d", "inputSchema": {"type": "object", "required": ["x"]}, "title": "T"});
    let t = Tool::from_json(&d).unwrap();
    assert_eq!((t.name.as_str(), t.description.as_str()), ("t", "d"));
    assert_eq!(t.input_schema["required"], json!(["x"]));
    assert_eq!(t.extra.get("title"), Some(&json!("T")));
    assert_eq!(t.to_json(), d, "a descriptor survives the round trip");
    let bare = Tool::from_json(&json!({"name": "b"})).unwrap();
    assert_eq!((bare.description.as_str(), bare.input_schema.clone()), ("", json!({"type": "object"})));
    assert!(Tool::from_json(&json!({"description": "no name"})).is_none());
    assert!(Tool::from_json(&json!("nope")).is_none());

    let r = ToolResult::from_json(&json!({"content": [{"type": "text", "text": "x"}], "isError": true, "structuredContent": {"k": 1}})).unwrap();
    assert!(r.is_error);
    assert_eq!(r.structured, Some(json!({"k": 1})));
    assert!(!ToolResult::from_json(&json!({"content": []})).unwrap().is_error);
    assert!(ToolResult::from_json(&json!({"isError": false})).is_err(), "no content is a server bug, not a result");
    assert!(ToolResult::from_json(&json!({"content": "text"})).is_err());
}

#[test]
fn a_clients_response_is_ignored_and_optional_capabilities_answer_empty() {
    let s = Fake::new();
    for line in [
        r#"{"jsonrpc":"2.0","id":5,"result":{"roots":[]}}"#,
        r#"{"jsonrpc":"2.0","id":"x","error":{"code":-1,"message":"no"}}"#,
    ] {
        assert_eq!(handle_line(&s, line), None, "{line}");
    }
    assert_eq!(reply(&s, r#"{"jsonrpc":"2.0","id":1,"method":"resources/list"}"#)["result"], json!({"resources": []}));
    assert_eq!(reply(&s, r#"{"jsonrpc":"2.0","id":1,"method":"resources/templates/list"}"#)["result"], json!({"resourceTemplates": []}));
    assert_eq!(reply(&s, r#"{"jsonrpc":"2.0","id":1,"method":"prompts/list"}"#)["result"], json!({"prompts": []}));
    // an id with neither a method nor a result/error is still an invalid request
    assert_eq!(err_code(&reply(&s, r#"{"jsonrpc":"2.0","id":9}"#)), code::INVALID_REQUEST);
}

#[test]
fn route_value_is_route_without_the_parse() {
    let s = Fake::new();
    let line = r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"echo","arguments":{"s":"q"}}}"#;
    assert_eq!(route_value(&s, &serde_json::from_str(line).unwrap()), route(&s, line));
    assert_eq!(route_value(&s, &json!([1])), route(&s, "[1]"));
}
