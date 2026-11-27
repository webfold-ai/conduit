# Lifted from atlas-redact

| | |
|---|---|
| Source | `crates/atlas-redact` in https://github.com/webfold-ai/atlas (a fork of https://github.com/tryatlas/atlas), commit `4612e37` |
| Licence | Apache-2.0 (Atlas `LICENSE`); this crate is Apache-2.0 |
| Vendored data | `src/vendor_rules.rs` is generated from the betterleaks v1.3.0 default config, MIT, (c) 2026 Zachary Rice. Its licence text is `LICENSE-betterleaks`. |

## What changed

- The package is `conduit-redact` and the library `conduit_redact` (was `atlas-redact` / `atlas_redact`); every
  reference in `src/` and `tests/` was renamed, nothing else in the source was edited.
- Dropped: `scripts/gen_vendor_rules.py` (Python; the generated `vendor_rules.rs` is kept as data, and a
  regeneration should be a Rust tool, not a script here) and `tests/parity_memory_delta.rs` (it tests
  against `atlas-memory`, which is not lifted).
- Dropped: `[lints] workspace = true` (Atlas's workspace lint table does not exist here).

## Why lifted, not rewritten

On the write path, the redactor `conduit::privacy` already uses (`ptyktos-redact`) is a PII engine: measured
here, it does not detect a GitHub-token-shaped string and refuses (returns an error on) an AWS key id.
`atlas-redact` is a secrets scanner with negative cases that guard against over-redaction. The two are layered
in `conduit::privacy::redact_text`: secrets first, then PII.
