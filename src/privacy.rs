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

/// Is anything sensitive in `text`, or was it impossible to tell? FAIL CLOSED: the PII engine
/// is seedless here, so it returns an error for every secret kind it recognises (an AWS key id,
/// a bearer token, a private key) rather than a span. An error is therefore the strongest
/// signal it gives, and is read as sensitive; reading it as "nothing found" let a refused secret
/// egress. The secret layer (`conduit-redact`) runs first and does not depend on the seed.
fn is_sensitive(text: &str) -> bool {
    if conduit_redact::redact(text).counts.total() > 0 {
        return true;
    }
    match engine().redact(text.as_bytes()) {
        Ok(spans) => !spans.is_empty(),
        Err(_) => true,
    }
}

/// Redact-on-write for text that is about to be stored: every detected span is replaced by its kind
/// label, and a refusal by the redactor stores a fixed placeholder rather than the text: text that
/// could not be scanned is neither stored nor sent.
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
        Value::String(s) => is_sensitive(s),
        Value::Number(n) => is_sensitive(&n.to_string()),
        Value::Array(items) => items.iter().any(contains_sensitive),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| is_sensitive(key) || contains_sensitive(value)),
        Value::Null | Value::Bool(_) => false,
    }
}

/// Redact scalar values and object keys. Request callers reject sensitive keys
/// before invoking this, because changing a provider's parameter names is unsafe.
pub fn redact_values(value: &mut Value) {
    match value {
        Value::String(s) => {
            *s = redact_text(s);
        }
        Value::Number(n) => {
            let source = n.to_string();
            let redacted = redact_text(&source);
            if redacted != source {
                *value = Value::String(redacted);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(redact_values),
        Value::Object(fields) => {
            let original = std::mem::take(fields);
            for (key, mut child) in original {
                redact_values(&mut child);
                fields.insert(redact_text(&key), child);
            }
        }
        Value::Null | Value::Bool(_) => {}
    }
}

pub fn has_sensitive_key(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| is_sensitive(key) || has_sensitive_key(value)),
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
