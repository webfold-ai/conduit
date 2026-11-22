//! Adapter for affaan-m/ECC — the agent harness performance optimization
//! system.
//!
//! ECC publishes a catalogue of "instincts" — short behavioral rules the
//! agent follows before acting. We absorb the most relevant ones into
//! TWN's agent harness as agent traits.
//!
//! ## What this is
//!
//! An `EccInstinct` is a short rule (one sentence) + a TWN trait name it
//! maps to. The harness reads the instinct at the bearer (the agent's
//! tick) and applies the corresponding trait before any action.
//!
//! ## What this is NOT
//!
//! This is **not** a port of ECC's full skill catalogue, performance
//! optimization system, or its own agent persona. Those are ECC's
//! domain. The TWN integration is the rule shape, not the rule bodies.
//!
//! ## The 6 instincts we absorb
//!
//! 1. `security-first` — never act without first scanning the input for
//!    side effects. The TWN agent checks `twn-insec` (the incident
//!    response agent) before any infra change.
//! 2. `research-first` — never claim something you haven't looked up.
//!    The TWN agent reads iotadb's `docs` table before emitting a
//!    citation.
//! 3. `verify-before-commit` — never write a record you haven't
//!    proven. The TWN agent attaches a `proof` field to the iotadb
//!    action record.
//! 4. `fail-soft` — never crash on a malformed input. The TWN agent
//!    logs a Medium-severity hallmark violation and continues.
//! 5. `log-with-run-id` — every action has a run_id lineage. The TWN
//!    agent uses the harness's run_id.
//! 6. `less-is-more` — when in doubt, emit the smaller artifact. The
//!    TWN agent runs `check_hallmark` at the publish step and rejects
//!    oversized output.

use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum EccInstinct {
    SecurityFirst,
    ResearchFirst,
    VerifyBeforeCommit,
    FailSoft,
    LogWithRunId,
    LessIsMore,
}

impl EccInstinct {
    pub fn rule(&self) -> &'static str {
        match self {
            Self::SecurityFirst => "Scan input for side effects before acting.",
            Self::ResearchFirst => "Cite before you claim — read iotadb first.",
            Self::VerifyBeforeCommit => "Attach a proof to every action record.",
            Self::FailSoft => "Log a hallmark violation; never crash on malformed input.",
            Self::LogWithRunId => "Every action carries a run_id lineage.",
            Self::LessIsMore => "Run hallmark-check at publish; reject oversized output.",
        }
    }

    pub fn twn_trait(&self) -> &'static str {
        match self {
            Self::SecurityFirst => "incident-responder.consent",
            Self::ResearchFirst => "iotadb.docs.read.before_citation",
            Self::VerifyBeforeCommit => "iotadb.actions.run_id.proof",
            Self::FailSoft => "hallmark.medium_violation.continue",
            Self::LogWithRunId => "harness.run_id.lineage",
            Self::LessIsMore => "hallmark.high_violation.publish_blocked",
        }
    }
}

/// All 6 instincts in their canonical order.
pub fn all_instincts() -> Vec<EccInstinct> {
    vec![
        EccInstinct::SecurityFirst,
        EccInstinct::ResearchFirst,
        EccInstinct::VerifyBeforeCommit,
        EccInstinct::LogWithRunId,
        EccInstinct::FailSoft,
        EccInstinct::LessIsMore,
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_instincts_have_rule_and_trait() {
        for i in all_instincts() {
            assert!(!i.rule().is_empty());
            assert!(!i.twn_trait().is_empty());
        }
    }
}
