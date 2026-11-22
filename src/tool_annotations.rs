//! MCP tool annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`,
//! `openWorldHint`, MCP spec 2025-06-18) and what the telos gate does with them.
//!
//! This module is deliberately free of any other conduit or telos type so its
//! rules are unit-testable on their own. The mapping is the same one peregrine's
//! approval tiers use (`docs/approval-mode.md`, "MCP tool annotations"), so a
//! tool is treated the same way by the harness and by the gate:
//!
//! | server declares                                              | [`GateClass`]  |
//! |--------------------------------------------------------------|----------------|
//! | `readOnlyHint: true` and `destructiveHint` not true          | `ReadOnly`     |
//! | `destructiveHint: true` (even with `readOnlyHint: true`)     | `Destructive`  |
//! | anything else: none, `openWorldHint` alone, non-boolean hints | `Write`        |
//!
//! A contradictory or malformed declaration never lowers the class: the
//! fail-safe is always the stricter reading. Annotations are hints a server
//! makes about itself; whether a `ReadOnly` hint may skip the policy engine is
//! the operator's decision (`ToolGateConfig::trust_read_only_hint`).

use serde_json::Value;

/// Annotations as advertised in `tools/list`. `None` = not declared or not a boolean.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolAnnotations {
    pub read_only_hint: Option<bool>,
    pub destructive_hint: Option<bool>,
    pub idempotent_hint: Option<bool>,
    pub open_world_hint: Option<bool>,
}

impl ToolAnnotations {
    /// Read the `annotations` object of one `tools/list` entry (the entry itself
    /// is passed). Missing or non-object annotations give `None`; a hint that is
    /// not a JSON boolean is treated as not declared.
    pub fn from_tool_entry(entry: &Value) -> Option<ToolAnnotations> {
        let a = entry.get("annotations")?.as_object()?;
        let hint = |k: &str| a.get(k).and_then(Value::as_bool);
        Some(ToolAnnotations {
            read_only_hint: hint("readOnlyHint"),
            destructive_hint: hint("destructiveHint"),
            idempotent_hint: hint("idempotentHint"),
            open_world_hint: hint("openWorldHint"),
        })
    }
}

/// How the gate treats a tool call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum GateClass {
    /// Reads only.
    ReadOnly,
    /// May change state.
    Write,
    /// May destroy or irreversibly alter state.
    Destructive,
}

/// Classify a tool. `None` annotations (a server that declares none) are `Write`.
pub fn classify(annotations: Option<&ToolAnnotations>) -> GateClass {
    let Some(a) = annotations else {
        return GateClass::Write;
    };
    if a.destructive_hint == Some(true) {
        GateClass::Destructive
    } else if a.read_only_hint == Some(true) {
        GateClass::ReadOnly
    } else {
        GateClass::Write
    }
}

/// Whether a call of this class may skip the policy engine. Only `ReadOnly`,
/// and only when the operator trusts read-only hints.
pub fn short_circuits(class: GateClass, trust_read_only_hint: bool) -> bool {
    class == GateClass::ReadOnly && trust_read_only_hint
}

/// The `Capability::side_effects` tags sent to the engine for a call that is
/// not short-circuited. `tool_call` is always first (it is what the engine's
/// bundles already key on); `write` says state may change; `external_state`
/// unless the server declared `openWorldHint: false`; `irreversible` for a
/// destructive tool. These reuse the tags telos' own capabilities use.
pub fn side_effect_tags(class: GateClass, annotations: Option<&ToolAnnotations>) -> Vec<String> {
    let mut tags = vec!["tool_call".to_string()];
    if class == GateClass::ReadOnly {
        return tags;
    }
    tags.push("write".to_string());
    if annotations.and_then(|a| a.open_world_hint) != Some(false) {
        tags.push("external_state".to_string());
    }
    if class == GateClass::Destructive {
        tags.push("irreversible".to_string());
    }
    tags
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ann(ro: Option<bool>, d: Option<bool>, ow: Option<bool>) -> ToolAnnotations {
        ToolAnnotations {
            read_only_hint: ro,
            destructive_hint: d,
            idempotent_hint: None,
            open_world_hint: ow,
        }
    }

    #[test]
    fn classification_follows_the_peregrine_tier_table() {
        assert_eq!(
            classify(Some(&ann(Some(true), Some(false), None))),
            GateClass::ReadOnly
        );
        assert_eq!(
            classify(Some(&ann(Some(true), None, None))),
            GateClass::ReadOnly
        );
        assert_eq!(
            classify(Some(&ann(Some(false), Some(true), None))),
            GateClass::Destructive
        );
        assert_eq!(
            classify(Some(&ann(Some(true), Some(true), None))),
            GateClass::Destructive
        );
        assert_eq!(
            classify(Some(&ann(Some(false), Some(false), None))),
            GateClass::Write
        );
        assert_eq!(
            classify(Some(&ann(None, None, Some(true)))),
            GateClass::Write
        );
        assert_eq!(classify(Some(&ann(None, None, None))), GateClass::Write);
        assert_eq!(classify(None), GateClass::Write);
    }

    #[test]
    fn parsing_reads_the_annotations_of_a_tools_list_entry() {
        let e = json!({"name": "prometheus_query", "annotations": {
            "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true, "openWorldHint": true, "title": "x"}});
        let a = ToolAnnotations::from_tool_entry(&e).expect("annotations");
        assert_eq!(
            a,
            ToolAnnotations {
                read_only_hint: Some(true),
                destructive_hint: Some(false),
                idempotent_hint: Some(true),
                open_world_hint: Some(true)
            }
        );
        assert_eq!(classify(Some(&a)), GateClass::ReadOnly);
    }

    #[test]
    fn missing_or_malformed_annotations_never_look_read_only() {
        assert_eq!(
            ToolAnnotations::from_tool_entry(&json!({"name": "x"})),
            None
        );
        assert_eq!(
            ToolAnnotations::from_tool_entry(&json!({"name": "x", "annotations": "readOnly"})),
            None
        );
        assert_eq!(
            ToolAnnotations::from_tool_entry(&json!({"name": "x", "annotations": null})),
            None
        );
        for hint in [
            json!("true"),
            json!(1),
            json!(null),
            json!([true]),
            json!({"v": true}),
        ] {
            let e = json!({"name": "x", "annotations": {"readOnlyHint": hint}});
            let a = ToolAnnotations::from_tool_entry(&e);
            assert_eq!(classify(a.as_ref()), GateClass::Write, "{e}");
        }
        // A read-only claim next to a non-boolean destructive hint is still only read-only
        // by what was understood; a boolean destructive hint always wins.
        let e =
            json!({"name": "x", "annotations": {"readOnlyHint": true, "destructiveHint": true}});
        assert_eq!(
            classify(ToolAnnotations::from_tool_entry(&e).as_ref()),
            GateClass::Destructive
        );
    }

    #[test]
    fn only_trusted_read_only_calls_skip_the_engine() {
        assert!(short_circuits(GateClass::ReadOnly, true));
        assert!(!short_circuits(GateClass::ReadOnly, false));
        assert!(!short_circuits(GateClass::Write, true));
        assert!(!short_circuits(GateClass::Destructive, true));
    }

    #[test]
    fn side_effect_tags_describe_the_blast_radius() {
        assert_eq!(
            side_effect_tags(GateClass::ReadOnly, None),
            vec!["tool_call"]
        );
        assert_eq!(
            side_effect_tags(GateClass::Write, None),
            vec!["tool_call", "write", "external_state"]
        );
        assert_eq!(
            side_effect_tags(GateClass::Write, Some(&ann(Some(false), None, Some(false)))),
            vec!["tool_call", "write"],
            "a closed-world write is local state only"
        );
        assert_eq!(
            side_effect_tags(
                GateClass::Destructive,
                Some(&ann(None, Some(true), Some(true)))
            ),
            vec!["tool_call", "write", "external_state", "irreversible"]
        );
        assert_eq!(
            side_effect_tags(GateClass::Destructive, None)
                .last()
                .map(String::as_str),
            Some("irreversible")
        );
    }
}
