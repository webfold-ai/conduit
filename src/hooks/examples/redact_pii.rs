//! `redact_pii` — a transformation hook that redacts PII-shaped
//! strings from the `HookContext::payload` before the bus writes its
//! record. Walks every string leaf of the JSON value and replaces
//! anything that looks like an email, a phone number, or a
//! credit-card-shaped number with the literal string `"[REDACTED]"`.
//!
//! Redaction happens IN PLACE on the shared `ctx.payload` — by the
//! time any subsequent hook runs (or the bus writes the record),
//! the redacted payload is what's there. Register this hook BEFORE
//! audit-logging hooks so the audit line sees the redacted form.
//!
//! Match shapes (intentionally conservative — false positives beat
//! false negatives for an audit path; a noisy redact-on-everything
//! is better than a leak):
//!
//! - **Email**: `<local>@<domain>.<tld>` where `local` is
//!   1+ chars of `[A-Za-z0-9._%+-]` and `domain` is
//!   1+ chars of `[A-Za-z0-9.-]`. No regex; simple char-classes
//!   to avoid pulling a regex dep into the crate.
//! - **Phone**: 10+ digits, optionally separated by spaces, dashes,
//!   parens, or prefixed with `+`. The first digit may be `+`.
//! - **Credit-card-shaped**: 13-19 digits, optionally separated by
//!   spaces or dashes (the standard PAN format).

use crate::hooks::{Hook, HookContext, HookError};
use serde_json::Value;

/// The placeholder written in place of every redacted string. Stable
/// — `docs/HOOKS.md` declares it.
pub const REDACTED: &str = "[REDACTED]";

/// Walk `payload` and replace every PII-shaped string with `REDACTED`.
/// In place. No allocation beyond the rewritten strings.
pub fn redact_in_place(payload: &mut Value) {
    match payload {
        Value::String(s) => {
            if looks_like_pii(s) {
                *s = REDACTED.to_string();
            }
        }
        Value::Array(a) => {
            for v in a.iter_mut() {
                redact_in_place(v);
            }
        }
        Value::Object(m) => {
            for (_, v) in m.iter_mut() {
                redact_in_place(v);
            }
        }
        _ => {}
    }
}

/// True if `s` looks like an email, phone, or credit-card-shaped
/// string. Conservative — better to over-redact than under.
pub fn looks_like_pii(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    looks_like_email(s) || looks_like_phone(s) || looks_like_credit_card(s)
}

fn looks_like_email(s: &str) -> bool {
    // Local part: letters/digits/._%+-. 1+ chars.
    // @ once.
    // Domain: letters/digits/.-. 1+ chars, then a '.', then 2+ letters.
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'@' {
            // i is at '@'; must have content on both sides.
            if i == 0 {
                return false;
            }
            // Domain part:
            let rest = &s[i + 1..];
            if rest.is_empty() || !rest.contains('.') {
                return false;
            }
            // TLD = last dot-segment, must be 2+ letters.
            let tld = match rest.rsplit('.').next() {
                Some(t) => t,
                None => return false,
            };
            if tld.len() < 2 || !tld.bytes().all(|b| b.is_ascii_alphabetic()) {
                return false;
            }
            // The part before the last dot must be non-empty and contain
            // only letters/digits/dots/hyphens.
            let domain = &rest[..rest.len() - tld.len() - 1];
            if domain.is_empty() {
                return false;
            }
            return domain
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-');
        }
        // Local-part char only — anything else fails the email shape.
        let is_local = b.is_ascii_alphanumeric()
            || matches!(b, b'.' | b'_' | b'%' | b'+' | b'-');
        if !is_local {
            return false;
        }
        i += 1;
    }
    false
}

fn looks_like_phone(s: &str) -> bool {
    // Optional leading +.
    // 10+ digits total, possibly separated by space/dash/paren.
    let s = s.trim();
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let mut i = 0;
    if bytes[0] == b'+' {
        i = 1;
    }
    let mut digit_count = 0;
    let mut saw_separator = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_digit() {
            digit_count += 1;
        } else if matches!(b, b' ' | b'-' | b'(' | b')' | b'.') {
            saw_separator = true;
        } else {
            return false;
        }
        i += 1;
    }
    // Suppress this warning when a string is just digits — phones that
    // never actually were phones (a 13-digit ISBN, a long random ID)
    // would still match. Require at least one separator OR an explicit
    // `+` prefix to count as "phone-shaped". Bare-digit strings of 10-15
    // digits are ambiguous with credit cards, so let the credit-card
    // shape win. Phone-shape needs EITHER a separator OR `+`.
    let has_plus = bytes[0] == b'+';
    digit_count >= 10 && (saw_separator || has_plus)
}

fn looks_like_credit_card(s: &str) -> bool {
    // 13-19 digits total, optionally separated by single spaces or dashes.
    // We don't do Luhn — that's "validate" not "shape-detect", and the
    // hook here wants to be conservative about either raising or
    // suppressing matches. Shape-only.
    let bytes = s.as_bytes();
    let mut digits = 0;
    let mut last_was_sep = true; // Require digits to start (no leading sep).
    for &b in bytes {
        if b.is_ascii_digit() {
            digits += 1;
            last_was_sep = false;
        } else if matches!(b, b' ' | b'-') && !last_was_sep {
            last_was_sep = true;
        } else {
            return false;
        }
    }
    digits >= 13 && digits <= 19 && !last_was_sep
}

/// The hook. Holds no state — `redact_in_place` is a pure walk.
pub struct RedactPii;

impl Hook for RedactPii {
    fn name(&self) -> &'static str {
        "redact_pii"
    }
    fn before(&self, ctx: &mut HookContext) -> Result<(), HookError> {
        redact_in_place(&mut ctx.payload);
        Ok(())
    }
    fn after(&self, ctx: &mut HookContext) -> Result<(), HookError> {
        redact_in_place(&mut ctx.payload);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hooks::{HookBus, HookPoint, HookSink};
    use serde_json::json;

    #[test]
    fn redacts_email_in_object() {
        let mut v = json!({ "email": "alice@example.com" });
        redact_in_place(&mut v);
        assert_eq!(v["email"], "[REDACTED]");
    }

    #[test]
    fn redacts_email_in_array() {
        let mut v = json!({ "to": ["a@b.co", "safe"] });
        redact_in_place(&mut v);
        assert_eq!(v["to"][0], "[REDACTED]");
        assert_eq!(v["to"][1], "safe");
    }

    #[test]
    fn redacts_phone_with_country_code() {
        let mut v = json!({ "phone": "+1 (415) 555-2671" });
        redact_in_place(&mut v);
        assert_eq!(v["phone"], "[REDACTED]");
    }

    #[test]
    fn redacts_credit_card_pan_shape() {
        let mut v = json!({ "card": "4111 1111 1111 1111" });
        redact_in_place(&mut v);
        assert_eq!(v["card"], "[REDACTED]");
    }

    #[test]
    fn leaves_short_numbers_alone() {
        let mut v = json!({ "qty": 42, "id": "abc-123" });
        redact_in_place(&mut v);
        // Numbers (json Number) aren't strings — the hook only touches
        // strings.
        assert_eq!(v["qty"], 42);
        assert_eq!(v["id"], "abc-123");
    }

    #[test]
    fn leaves_unrelated_strings_alone() {
        let mut v = json!({ "name": "agent-7", "msg": "hello" });
        redact_in_place(&mut v);
        assert_eq!(v["name"], "agent-7");
        assert_eq!(v["msg"], "hello");
    }

    #[test]
    fn short_id_not_redacted_as_credit_card() {
        // 9 digits — under the 13-19 credit-card range.
        let mut v = json!({ "id": "123456789" });
        redact_in_place(&mut v);
        assert_eq!(v["id"], "123456789");
    }

    #[test]
    fn hook_rewrites_payload_before_sink() {
        // End-to-end: register RedactPii on a bus with a real JSONL sink;
        // fire a MemoryFoldAdd whose payload contains an email; assert
        // the email is REDACTED in the sink line.
        let path = std::env::temp_dir()
            .join("conduit-hooks-redact-test")
            .join(format!(
                "{}-{}-redact.jsonl",
                std::process::id(),
                std::sync::atomic::AtomicU64::new(0)
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst),
            ));
        let _ = std::fs::remove_file(&path);

        let mut bus = HookBus::with_actor(HookSink::Jsonl(path.clone()), "syndesi.mcp");
        bus.register(std::sync::Arc::new(RedactPii));

        bus.fire_before(
            HookPoint::MemoryFoldAdd,
            json!({ "email": "alice@example.com", "ops": "ok" }),
        );

        let s = std::fs::read_to_string(&path).expect("read jsonl");
        let line = s.lines().find(|l| !l.trim().is_empty()).expect("one line");
        let v: serde_json::Value = serde_json::from_str(line).expect("parse jsonl line");

        assert_eq!(
            v["payload"]["email"], "[REDACTED]",
            "the email must be redacted before the sink writes it",
        );
        assert_eq!(
            v["payload"]["ops"], "ok",
            "unrelated fields must be preserved",
        );

        let _ = std::fs::remove_file(&path);
    }
}
