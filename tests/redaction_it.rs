//! Redaction fails CLOSED, per token family. Every secret is assembled at run time from pieces so no
//! key-shaped literal sits in the source; none is a real credential.

use conduit::privacy::{contains_sensitive, has_sensitive_key, redact_text, redact_values};
use serde_json::json;

/// A deterministic high-entropy alphanumeric run of `n` characters.
fn rnd(n: usize, seed: u64) -> String {
    const A: &[u8] = b"aZ3kQ9xW2mB7vN4cL8dT5pR1sY6hJ0fGeHuIoKqMnVbXzCyAtDrSwEgFlPj";
    let mut s = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (0..n)
        .map(|_| {
            s = s
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            A[(s >> 33) as usize % A.len()] as char
        })
        .collect()
}

fn families() -> Vec<(&'static str, String)> {
    let jwt = format!("eyJ{}.eyJ{}.{}", rnd(20, 1), rnd(40, 2), rnd(43, 3));
    let pem = format!(
        "-----BEGIN {} PRIVATE KEY-----\n{}\n{}\n-----END {} PRIVATE KEY-----",
        "RSA",
        rnd(64, 4),
        rnd(64, 5),
        "RSA"
    );
    vec![
        ("github ghp_", format!("ghp_{}", rnd(36, 10))),
        (
            "github github_pat_",
            format!("github_pat_{}_{}", rnd(22, 11), rnd(59, 12)),
        ),
        ("github gho_", format!("gho_{}", rnd(36, 13))),
        ("github ghs_", format!("ghs_{}", rnd(36, 14))),
        (
            "aws access key id (the engine-error case)",
            format!("AKIA{}", "IOSFODNN7EXAMPLE"),
        ),
        ("anthropic", format!("sk-ant-api03-{}", rnd(93, 15))),
        ("openai project", format!("sk-proj-{}", rnd(48, 16))),
        ("openai legacy", format!("sk-{}", rnd(48, 17))),
        ("stripe live", format!("sk_live_{}", rnd(24, 18))),
        (
            "slack bot",
            format!("xoxb-{}-{}-{}", "1234567890", "1234567890123", rnd(24, 19)),
        ),
        ("jwt", jwt),
        ("pem private key", pem),
    ]
}

#[test]
fn every_family_is_detected_blocked_and_stripped() {
    for (name, secret) in families() {
        let wrapped = format!("use {secret} for the call");
        assert!(
            contains_sensitive(&json!({ "arg": wrapped })),
            "{name}: not detected"
        );
        let mut v = json!({ "arg": wrapped, "nested": [wrapped.clone()] });
        redact_values(&mut v);
        let out = v.to_string();
        let head = secret.lines().nth(1).unwrap_or(&secret);
        assert!(!out.contains(head), "{name}: survived redact_values: {out}");
        let t = redact_text(&wrapped);
        assert!(!t.contains(head), "{name}: survived redact_text: {t}");
    }
}

#[test]
fn a_secret_in_an_object_key_is_a_sensitive_key() {
    for (name, secret) in families().into_iter().take(6) {
        assert!(has_sensitive_key(&json!({ secret.clone(): 1 })), "{name}");
    }
}

#[test]
fn an_engine_refusal_is_sensitive_never_nothing_found() {
    // The AWS key id is the case the PII engine REFUSES (returns Err) rather than reports. It used
    // to read as "nothing found"; it must read as sensitive, and the text must be withheld or replaced.
    let aws = format!("AKIA{}", "IOSFODNN7EXAMPLE");
    assert!(contains_sensitive(&json!(aws.clone())));
    let mut v = json!({ "k": aws.clone() });
    redact_values(&mut v);
    assert!(!v.to_string().contains(&aws), "{v}");
}

#[test]
fn ordinary_text_is_untouched() {
    for s in [
        "hello world",
        "token_count is 42",
        "see src/main.rs line 10",
        "a1b2c3",
    ] {
        assert!(!contains_sensitive(&json!(s)), "{s}");
        let mut v = json!(s);
        redact_values(&mut v);
        assert_eq!(v, json!(s));
    }
}
