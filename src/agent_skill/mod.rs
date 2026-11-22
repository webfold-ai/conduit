//! `agent-skill` — adapters for upstream SKILL.md schemas to the TWN agent
//! workspace.
//!
//! Three adapters, each absorbing one upstream skills repo. The skill
//! content stays in the upstream repo; this crate is the integration
//! surface — pure-Rust functions that turn an upstream artifact into a
//! TWN-shaped record.
//!
//! ## Adapters
//!
//! - [`adapter::hallmark`] — port of Nutlope/hallmark's 58-gate slop test
//!   + 6-axis pre-emit critique into a Rust function
//!     `check_hallmark(&str) -> Vec<HallmarkViolation>`. The 18 agents run
//!     this at the publish step of every artifact.
//!
//! - [`adapter::addyosmani`] — schema adapter for addyosmani/agent-skills +
//!   .agents/ + .claude/ + .codex/ + .opencode/ + .gemini/ + plugin.json.
//!   Reads the upstream SKILL.md frontmatter, produces a `TwnSkill` record
//!   the harness reads.
//!
//! - [`adapter::pocock`] — pattern adapter for mattpocock/skills. The
//!   TypeScript-test patterns are emitted as Rust test patterns (no_std,
//!   doctest, prop-testing, integration-test). The skill content is skipped.
//!
//! ## Why these are adapters, not installers
//!
//! A skills-repo install commits a copy of the upstream. When the upstream
//! updates, the copy is stale. Each adapter here reads the upstream schema
//! but emits a TWN shape — the upstream evolution is reflected immediately
//! the next time we re-ingest. The adapter is the boundary.

pub mod adapter;
pub mod case_studies;

pub use adapter::addyosmani::{to_twn_skill, TwnSkill, TwnSkillStep};
pub use adapter::hallmark::{check_hallmark, HallmarkSeverity, HallmarkViolation};
pub use adapter::pocock::{pocock_to_rust_pattern, PocockPattern};
pub use case_studies::{case_study_list, CaseStudy, Category};
