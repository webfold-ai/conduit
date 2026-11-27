//! PII screening at the HTTP provider boundary. The engine is built once and
//! never loads a remote model; callers choose whether sensitive input is
//! refused or redacted before a provider sees it.
//!
//! Detection and redaction are owned by `ptyktos-redact` (D07 — one redactor).
//! This module is a `serde_json` adapter over it: MCP tool arguments are JSON,
//! and the redactor is a byte-span API, so the traversal lives here.

use ptyktos_redact::{Redacted, Redactor};
use serde_json::Value;
use std::sync::OnceLock;

/// Render `text` with each detected span replaced by its kind label. The
/// redactor returns sorted, non-overlapping spans, so a single forward cursor
/// is enough.
fn render(text: &str, spans: &[Redacted]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for span in spans {
        if span.start > cursor {
            out.push_str(&text[cursor..span.start]);
        }
        out.push_str(&span.kind.label());
        cursor = span.end;
    }
    out.push_str(&text[cursor..]);
    out
}

fn engine() -> &'static Redactor {
    static ENGINE: OnceLock<Redactor> = OnceLock::new();
    ENGINE.get_or_init(Redactor::with_default_classifier)
}

/// Labels for the spans found in `text`. Empty when nothing matched or when the
/// redactor refused the input (fail-closed on secret kinds without a seed).
fn labels(text: &str) -> Vec<String> {
    engine()
        .redact(text.as_bytes())
        .map(|spans| spans.iter().map(|s| s.kind.label()).collect())
        .unwrap_or_default()
}

/// Redact-on-write for text that is about to be stored: every detected span is replaced by its kind
/// label, and a refusal by the redactor stores a fixed placeholder rather than the text. Unlike
/// [`labels`], which reads a refusal as "nothing found" (right for screening a request that is
/// going to be refused anyway), a refusal here means the text could not be scanned, and unscanned
/// text is not written.
pub fn redact_text(text: &str) -> String {
    // Secrets first (`conduit-redact`, lifted from atlas-redact: entropy, ~310 provider rules, prefixes,
    // credentialed URIs, DSNs, KEY=value), then PII (`ptyktos-redact`). The PII engine does not detect a
    // GitHub token at all and refuses an AWS key id, so it cannot be the only layer on a write path.
    let text = conduit_redact::redact(text).text;
    match engine().redact(text.as_bytes()) {
        Ok(spans) => render(&text, &spans),
        Err(_) => "[unscannable: withheld]".to_string(),
    }
}

/// Returns true if any key or scalar value contains a detected span.
pub fn contains_sensitive(value: &Value) -> bool {
    match value {
        Value::String(s) => !labels(s).is_empty(),
        Value::Number(n) => !labels(&n.to_string()).is_empty(),
        Value::Array(items) => items.iter().any(contains_sensitive),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| !labels(key).is_empty() || contains_sensitive(value)),
        Value::Null | Value::Bool(_) => false,
    }
}

/// Redact scalar values and object keys. Request callers reject sensitive keys
/// before invoking this, because changing a provider's parameter names is unsafe.
pub fn redact_values(value: &mut Value) {
    match value {
        Value::String(s) => {
            let spans = engine().redact(s.as_bytes()).unwrap_or_default();
            *s = render(s, &spans);
        }
        Value::Number(n) => {
            let source = n.to_string();
            let spans = engine().redact(source.as_bytes()).unwrap_or_default();
            let redacted = render(&source, &spans);
            if redacted != source {
                *value = Value::String(redacted);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(redact_values),
        Value::Object(fields) => {
            let original = std::mem::take(fields);
            for (key, mut child) in original {
                redact_values(&mut child);
                let spans = engine().redact(key.as_bytes()).unwrap_or_default();
                fields.insert(render(&key, &spans), child);
            }
        }
        Value::Null | Value::Bool(_) => {}
    }
}

pub fn has_sensitive_key(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| !labels(key).is_empty() || has_sensitive_key(value)),
        Value::Array(items) => items.iter().any(has_sensitive_key),
        _ => false,
    }
}

pub fn has_unscanned_file(value: &Value) -> bool {
    match value {
        Value::Object(fields) => {
            fields
                .get("$file")
                .is_some_and(|file| file.get("base64").is_some())
                || fields.values().any(has_unscanned_file)
        }
        Value::Array(items) => items.iter().any(has_unscanned_file),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn redacts_nested_values_and_keys() {
        let mut value = json!({"contact": ["alice@example.com", {"bob@example.com": "ok"}]});
        assert!(contains_sensitive(&value));
        assert!(has_sensitive_key(&value));
        redact_values(&mut value);
        let rendered = value.to_string();
        assert!(!rendered.contains("alice@example.com"));
        assert!(!rendered.contains("bob@example.com"));
        assert!(rendered.contains("[email]"));
    }

    #[test]
    fn identifies_unscanned_file_payloads() {
        assert!(has_unscanned_file(
            &json!({"body":{"image":{"$file":{"base64":"AA=="}}}})
        ));
    }
}
