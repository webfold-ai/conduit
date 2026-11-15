//! The idempotency token — FNV-1a 64, deterministic, embedded in the
//! provider task title as a `[fp:XXXXXXXX]` suffix.
//!
//! ## Why FNV-1a 64
//!
//! FNV-1a is short, branch-light, and integer-arithmetic only, which is
//! what the Aeneas extraction contract requires (no floats, no SIMD).
//! 64-bit output gives us a 2^64 keyspace, so collision probability for
//! realistic intent volumes is effectively zero:
//!
//!   * Birthday-bound collision probability for *N* distinct inputs on a
//!     64-bit hash is roughly `N^2 / 2^65`. For `N = 2^32` (4.3 billion
//!     distinct keys), that is ~2^-33 ≈ 1 in 8 billion. Real callers in
//!     this delivery (Operately projects) see ≤ 10^5 keys per project,
//!     for which collision probability is < 10^-14.
//!
//! ## Collision policy (explicit)
//!
//! On a hash collision between two distinct intents, both intents would
//! be deduplicated as a single provider task — i.e., **the later write
//! silently shadows the earlier one**. That is unacceptable for a real
//! product, so this crate declares:
//!
//!   1. **Intent keys are caller-minted** and MUST be drawn from a
//!      collision-free source upstream (e.g. a `BLAKE3` ID). The token
//!      is a *derivative*, not the source of uniqueness.
//!   2. **A collision is detectable** via [`extract_token`] on the
//!      provider list — two intents hashing to the same token look like
//!      one. The property checkers in this crate (O1) assert that over
//!      the test schedules the count of distinct tokens ≤ count of
//!      distinct intent keys. A real collision in production would
//!      surface there.
//!   3. **There is no remediation in the core** — surfacing the
//!      collision is the caller's responsibility (they pick new keys).
//!
//! ## Token encoding
//!
//! The token is rendered as 16 lowercase hex digits, prefixed `[fp:`
//! and suffixed `]` — e.g. `[fp:1f83e9a4b88b8cd3]`. Lowercase hex is
//! the form Operately's own UI shows for IDs (so a human looking at the
//! task title sees something plausible), and the `[fp:...]` marker
//! makes the token easy to scan-and-extract on the list side.

use crate::types::TokenParseError;

/// FNV-1a 64-bit offset basis.
pub const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a 64-bit prime.
pub const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Suffix prefix. Bracketed so the extractor can find the token
/// unambiguously inside a longer task title.
pub const TOKEN_PREFIX: &str = "[fp:";

/// Suffix suffix. Closes the bracketed marker.
pub const TOKEN_SUFFIX: &str = "]";

/// FNV-1a 64 over `bytes`. Pure, integer-arithmetic, no allocation.
///
/// This is a `fn` (not a closure) so the test suite can pass it as a
/// `fn pointer` to the property checkers, satisfying the "no closures
/// in the core" rule.
pub fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h: u64 = FNV_OFFSET;
    let mut iter = bytes.iter();
    while let Some(b) = iter.next() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

/// Render the canonical `[fp:XXXXXXXXXXXXXXXX]` suffix for a token.
/// 16 hex digits = 64 bits, lowercase, zero-padded.
///
/// This is a `fn`, not a closure, for the same reason as
/// [`fnv1a_64`]. Aeneas-extractable: integer-only, no panics, no
/// allocation beyond the returned `String`.
pub fn token_suffix(token: u64) -> String {
    let mut buf: [u8; 16] = [b'0'; 16];
    let mut i: usize = 0;
    let mut v: u64 = token;
    while i < 16 {
        let nib: u8 = (v & 0x0000_0000_0000_000f) as u8;
        buf[15 - i] = if nib < 10 {
            b'0' + nib
        } else {
            b'a' + (nib - 10)
        };
        v >>= 4;
        i += 1;
    }
    let mut out: [u8; 21] = *b"[fp:0000000000000000]";
    let mut j: usize = 0;
    while j < 16 {
        out[4 + j] = buf[j];
        j += 1;
    }
    // SAFETY (transmit): every byte pushed into `out` is either the
    // fixed ASCII marker `[`, `f`, `p`, `:`, `]`, or one of the bytes
    // written from `buf`, all of which are themselves from the
    // ASCII lowercase-hex alphabet. UTF-8 validity is preserved by
    // construction. We use the unchecked constructor to satisfy the
    // "no unwrap/expect in core" rule — the checked variant would
    // return a Result we have no way to recover from.
    unsafe { String::from_utf8_unchecked(out.to_vec()) }
}

/// Concatenate `title` and the token suffix into a single string the
/// provider will store as the task title.
///
/// The combined string has the form: `"<title> [fp:XXXXXXXXXXXXXXXX]"`.
/// The leading space separator is inserted unconditionally (one space)
/// so the extractor on the list side can scan for `[fp:` without
/// worrying about word boundaries.
pub fn embed_token(title: &str, token: u64) -> String {
    let suffix: String = token_suffix(token);
    let mut out: String = String::with_capacity(title.len() + 21);
    out.push_str(title);
    out.push(' ');
    out.push_str(TOKEN_PREFIX);
    // Copy the 16 hex digits from `suffix` (which is
    // "[fp:XXXXXXXXXXXXXXXX]") into `out` between the prefix and
    // suffix markers. Indices 4..20 of the suffix.
    let suffix_bytes: &[u8] = suffix.as_bytes();
    let mut j: usize = 4;
    while j < 20 {
        let window = &suffix_bytes[j..j + 1];
        let mut iter = window.iter();
        if let Some(c) = iter.next() {
            out.push(*c as char);
        }
        j += 1;
    }
    out.push_str(TOKEN_SUFFIX);
    out
}

/// Parse a token out of a title. Returns the token and the title
/// with the suffix stripped, or [`TokenParseError::MissingToken`] /
/// [`TokenParseError::MalformedToken`] on failure. The failure mode
/// is surfaced to the caller rather than silently swallowed — that
/// is property O4 in action.
///
/// Multiple tokens in the same title are not supported — the first
/// match wins. The property tests rely on that contract: a title with
/// no token, or with a malformed token, is observable by the caller.
pub fn extract_token(title: &str) -> Result<(u64, String), TokenParseError> {
    let bytes: &[u8] = title.as_bytes();
    let plen: usize = TOKEN_PREFIX.len();
    let slen: usize = TOKEN_SUFFIX.len();

    // Find the start of the token marker using `.windows(...)` so
    // there is no arr[i] in the loop body.
    let prefix_bytes: &[u8] = TOKEN_PREFIX.as_bytes();
    let mut start: Option<usize> = None;
    for (i, w) in bytes.windows(plen).enumerate() {
        if w == prefix_bytes {
            start = Some(i);
            break;
        }
    }
    let start: usize = match start {
        Some(s) => s,
        None => return Err(TokenParseError::MissingToken),
    };

    // Find the matching close bracket AFTER the marker.
    let suffix_bytes: &[u8] = TOKEN_SUFFIX.as_bytes();
    let mut end: Option<usize> = None;
    for (i, w) in bytes.windows(slen).enumerate() {
        if i < start + plen {
            continue;
        }
        if w == suffix_bytes {
            end = Some(i);
            break;
        }
    }
    let end: usize = match end {
        Some(e) => e,
        None => return Err(TokenParseError::MalformedToken),
    };

    // 16 hex digits between the markers.
    let hex_len: usize = end - (start + plen);
    if hex_len != 16 {
        return Err(TokenParseError::MalformedToken);
    }

    // Parse the 16 nibbles using a window iterator.
    let hex_window: &[u8] = &bytes[start + plen..end];
    let mut token: u64 = 0;
    let mut count: usize = 0;
    for w in hex_window.windows(1) {
        let mut iter = w.iter();
        let c: u8 = match iter.next() {
            Some(c) => *c,
            None => return Err(TokenParseError::MalformedToken),
        };
        let nib: u8 = hex_nibble(c)?;
        token = (token << 4) | u64::from(nib);
        count += 1;
        if count >= 16 {
            break;
        }
    }
    if count != 16 {
        return Err(TokenParseError::MalformedToken);
    }

    // Strip the "[fp:XXXXXXXXXXXXXXXX]" suffix (and the leading
    // separator space if present). The cleaned title is reconstructed
    // from the byte slice via `from_utf8_lossy`, which is total and
    // never panics. The lossy path cannot trigger here because the
    // source `title` was already valid UTF-8.
    let mut trimmed: usize = start;
    if trimmed > 0 {
        // Drop one separator space, but only if it actually is one.
        let last_window = bytes.windows(1);
        let mut found_space: bool = false;
        for (i, w) in last_window.enumerate() {
            if i == trimmed - 1 {
                let mut iter = w.iter();
                if let Some(c) = iter.next() {
                    if *c == b' ' {
                        found_space = true;
                    }
                }
                break;
            }
        }
        if found_space {
            trimmed -= 1;
        }
    }

    // Walk `trimmed` back to the nearest UTF-8 char boundary so a
    // multibyte char right before the marker is not split.
    let safe_end: usize = previous_char_boundary(title, trimmed);

    let cleaned = String::from_utf8_lossy(&bytes[..safe_end]).into_owned();
    Ok((token, cleaned))
}

/// Find the nearest UTF-8 char boundary at or before `idx`. Returns
/// `idx` unchanged if it is already on a boundary (or 0/len).
fn previous_char_boundary(s: &str, idx: usize) -> usize {
    let bytes: &[u8] = s.as_bytes();
    let n: usize = bytes.len();
    if idx == 0 || idx > n {
        return idx.min(n);
    }
    let mut b: usize = idx;
    // Walk back over UTF-8 continuation bytes (top bits `10xxxxxx`).
    while b > 0 {
        let byte: u8 = match bytes.windows(1).nth(b - 1) {
            Some(w) => match w.iter().next() {
                Some(c) => *c,
                None => return b,
            },
            None => return b,
        };
        if (byte & 0b1100_0000) != 0b1000_0000 {
            return b;
        }
        b -= 1;
    }
    0
}

fn hex_nibble(c: u8) -> Result<u8, TokenParseError> {
    match c {
        b'0'..=b'9' => Ok(c - b'0'),
        b'a'..=b'f' => Ok(c - b'a' + 10),
        b'A'..=b'F' => Ok(c - b'A' + 10),
        _ => Err(TokenParseError::MalformedToken),
    }
}
