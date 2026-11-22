//! Case-study list — the recipes the autonoma team uses to back-up
//! agents' reflexive knowledge with hands-on tutorials.
//!
//! Pattern: each entry is (a) a one-line summary in the agent's word
//! about a thing the agent *will* be built to recreate, (b) a link to
//! the upstream repo, and (c) the TWN-aligned reason it's a case study.
//!
//! The list is split into three categories: skills to absorb (the
//! upstream skill is read once, adapted, not installed), reference
//! patterns (the upstream shape is normalized into fold), and case
//! studies (the upstream is a tutorial the agent can self-improve via).

use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct CaseStudy {
    pub name: String,
    pub url: String,
    pub category: Category,
    pub reason: String,
    pub twn_use: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Category {
    /// Upstream skill repo. Read once, adapt to TWN, never install.
    SkillToAdapt,
    /// Upstream pattern reference. Re-shape into a TWN pattern.
    PatternReference,
    /// Upstream tutorial. Recreate as a project for an agent.
    CaseStudy,
}

pub fn case_study_list() -> Vec<CaseStudy> {
    vec![
        // ===== Skills to adapt =====
        CaseStudy {
            name: "addyosmani/agent-skills".into(),
            url: "https://github.com/addyosmani/agent-skills".into(),
            category: Category::SkillToAdapt,
            reason: "Engineering-process discipline (test-first, baseline regression, evidence-first).".into(),
            twn_use: "Adapter in `conduit/src/agent_skill/adapter/addyosmani.rs`. Reads SKILL.md frontmatter, emits TwnSkill. The skill content stays in the upstream repo; the adapter is the boundary.".into(),
        },
        CaseStudy {
            name: "mattpocock/skills".into(),
            url: "https://github.com/mattpocock/skills".into(),
            category: Category::SkillToAdapt,
            reason: "TypeScript-test patterns adapted to Rust (no_std, doctest, prop-test, integration-test).".into(),
            twn_use: "Adapter in `conduit/src/agent_skill/adapter/pocock.rs`. The 5 patterns emit Rust doc strings; the test-pattern content stays in the upstream repo.".into(),
        },
        CaseStudy {
            name: "Nutlope/hallmark".into(),
            url: "https://github.com/Nutlope/hallmark".into(),
            category: Category::SkillToAdapt,
            reason: "Anti-AI-slop design. 58 gates + 6-axis pre-emit critique as a deterministic Rust function.".into(),
            twn_use: "Adapter in `conduit/src/agent_skill/adapter/hallmark.rs`. The 18 agents run `check_hallmark(artifact)` at the publish step. The catalog (21 themes) and the `study` verb stay in the upstream repo; the deterministic gates are ported.".into(),
        },
        CaseStudy {
            name: "affaan-m/ECC".into(),
            url: "https://github.com/affaan-m/ECC".into(),
            category: Category::SkillToAdapt,
            reason: "Agent harness performance optimization system with skills, instincts, memory, security, research-first development.".into(),
            twn_use: "Read once, adapt the `security` and `research-first` instincts into the TWN agent harness persona. The performance optimization discipline maps to the agent tick-budget in `fold/iotadb/agent-skill/src/agent-harness`.".into(),
        },

        // ===== Pattern references =====
        CaseStudy {
            name: "donnemartin/system-design-primer".into(),
            url: "https://github.com/donnemartin/system-design-primer".into(),
            category: Category::PatternReference,
            reason: "Anki-flashcard catalog of large-scale system design patterns. The primer is the canonical list of what to know.".into(),
            twn_use: "The `solutions/` and `resources/` directories become the **architecture-patterns** table in the agent-workspace. Each agent's TOOLS.md references the relevant pattern. The patterns are the language the autonoma team uses to describe itself.".into(),
        },

        // ===== Case studies (build-your-own-x) =====
        CaseStudy {
            name: "codecrafters-io/build-your-own-x".into(),
            url: "https://github.com/codecrafters-io/build-your-own-x".into(),
            category: Category::CaseStudy,
            reason: "Build-your-own tutorials: 30+ categories from shell to OS to database to neural network.".into(),
            twn_use: "The catalog of *what* the agent can do if it has time. Each entry is a *recreation project* an agent can self-train on. **'Build your own X' is the agent's continuing-education curriculum.** First picks for TWN: build-your-own-database, build-your-own-shell, build-your-own-os, build-your-own-git, build-your-own-docker, build-your-own-regex-engine, build-your-own-text-editor, build-your-own-web-server, build-your-own-network-stack, build-your-own-blockchain.".into(),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_has_all_three_categories() {
        let list = case_study_list();
        let has_skill = list.iter().any(|c| c.category == Category::SkillToAdapt);
        let has_pattern = list
            .iter()
            .any(|c| c.category == Category::PatternReference);
        let has_case = list.iter().any(|c| c.category == Category::CaseStudy);
        assert!(has_skill);
        assert!(has_pattern);
        assert!(has_case);
    }

    #[test]
    fn all_entries_have_url_and_reason() {
        let list = case_study_list();
        for c in &list {
            assert!(c.url.starts_with("https://"));
            assert!(!c.reason.is_empty());
            assert!(!c.twn_use.is_empty());
        }
    }
}
