//! Adapter for mattpocock/skills.
//!
//! The upstream skills are TypeScript-test patterns. The Rust port
//! translates them into Rust test patterns. The upstream content is
//! skipped; only the patterns are kept.
//!
//! ## Mapping
//!
//! - `engineering/test-failing-cases` → Rust pattern: `#[test]`
//!   with `assert!(matches!(...))` for failing-case coverage.
//! - `engineering/snapshot-testing` → Rust pattern: `insta::assert_snapshot`
//!   (or `expect-test` if the consumer prefers).
//! - `engineering/property-testing` → Rust pattern: `proptest::proptest!`
//!   macro.
//! - `engineering/test-pyramid` → Rust pattern: doctest + unit + integration
//!   layering (cargo's test directory layout).
//! - `engineering/avoid-mocking` → Rust pattern: dependency injection
//!   via trait, no mock library required.
//!
//! The result is a `PocockPattern` that can be emitted into a TWN agent's
//! `memory/test-patterns.md` for the harness to read.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PocockPattern {
    FailingCases,
    SnapshotTesting,
    PropertyTesting,
    TestPyramid,
    AvoidMocking,
}

impl PocockPattern {
    pub fn rust_string(&self) -> &'static str {
        match self {
            Self::FailingCases => {
                r#"// Failing-case coverage. Every test that calls a function with
// a "happy path" must also call the failing-input variant.
#[test]
fn parse_invalid_input_returns_err() {
    let input = b"!@#$ not base64";
    let result = base64::decode(input);
    assert!(result.is_err(), "expected error for invalid input");
}
"#
            }
            Self::SnapshotTesting => {
                r#"// Snapshot testing via `insta`. Run with `cargo insta accept`.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_matches_snapshot() {
        let svg = render(input);
        insta::assert_snapshot!(svg);
    }
}
"#
            }
            Self::PropertyTesting => {
                r#"// Property testing via `proptest`.
use proptest::proptest;

proptest! {
    #[test]
    fn roundtrip_preserves_value(x in any::<u32>()) {
        let encoded = encode(x);
        let decoded = decode(&encoded).unwrap();
        prop_assert_eq!(x, decoded);
    }
}
"#
            }
            Self::TestPyramid => {
                r#"// Test pyramid:
//   - doctest in source (foo -> runs)
//   - unit tests in src/<module>.rs (#[cfg(test)] mod tests)
//   - integration tests in tests/<module>.rs (one file per public surface)
//   - end-to-end tests in tests/e2e/<flow>.rs
//
// Rust's cargo layout enforces this. The agent's harness reads
// target/doc/, tests/<file>.rs, and tests/e2e/<file>.rs for the
// three layers.
"#
            }
            Self::AvoidMocking => {
                r#"// Avoid mocking. Use trait abstractions and pass in real
// implementations. Type system enforces the contract.
trait Clock {
    fn now(&self) -> std::time::Duration;
}

struct RealClock;
impl Clock for RealClock {
    fn now(&self) -> std::time::Duration {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
    }
}

#[cfg(test)]
struct FakeClock(std::time::Duration);
#[cfg(test)]
impl Clock for FakeClock {
    fn now(&self) -> std::time::Duration { self.0 }
}
"#
            }
        }
    }

    pub fn doc_path(&self) -> &'static str {
        match self {
            Self::FailingCases => "memory/test-patterns/failing-cases.md",
            Self::SnapshotTesting => "memory/test-patterns/snapshot-testing.md",
            Self::PropertyTesting => "memory/test-patterns/property-testing.md",
            Self::TestPyramid => "memory/test-patterns/test-pyramid.md",
            Self::AvoidMocking => "memory/test-patterns/avoid-mocking.md",
        }
    }
}

/// Emit the doc content for a given pattern. The agent harness writes
/// the result to the agent's `memory/test-patterns/<file>.md` so the
/// SOUL/AGENTS/HEARTBEAT/TOOLS files can reference it.
pub fn pocock_to_rust_pattern(p: PocockPattern) -> String {
    format!(
        "# test pattern: {}\n\n{}\n",
        match p {
            PocockPattern::FailingCases => "failing-cases",
            PocockPattern::SnapshotTesting => "snapshot-testing",
            PocockPattern::PropertyTesting => "property-testing",
            PocockPattern::TestPyramid => "test-pyramid",
            PocockPattern::AvoidMocking => "avoid-mocking",
        },
        p.rust_string()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_patterns_emit_non_empty_string() {
        for p in [
            PocockPattern::FailingCases,
            PocockPattern::SnapshotTesting,
            PocockPattern::PropertyTesting,
            PocockPattern::TestPyramid,
            PocockPattern::AvoidMocking,
        ] {
            let s = pocock_to_rust_pattern(p);
            assert!(!s.is_empty());
            assert!(s.contains("test"));
        }
    }
}
