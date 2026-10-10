//! Adapter for addyosmani/agent-skills.
//!
//! Reads the upstream .agents/, .claude/, .codex/, .gemini/, .opencode/
//! SKILL.md files and emits a `TwnSkill` record the harness reads.
//!
//! The upstream installs as a copy. The adapter reads the schema and
//! emits a TWN shape — the upstream evolution is reflected immediately
//! the next time we re-ingest, no copy to update.
//!
//! ## Frontmatter shape (canonical, addyosmani/agent-skills/CLAUDE.md)
//!
//! ```yaml
//! ---
//! name: <kebab-case-name>
//! description: <one-line description>
//! ---
//! <body — markdown, the skill itself>
//! ```
//!
//! The TwnSkill shape mirrors that, with a TWN-specific `twn_id`
//! (the agent that owns this skill) and `twn_wake` (the alert the skill
//! reacts to).

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("addyosmani: missing '---' frontmatter delimiter")]
    NoFrontmatter,
    #[error("addyosmani: missing 'name' in frontmatter")]
    NoName,
    #[error("addyosmani: missing 'description' in frontmatter")]
    NoDescription,
}

/// A single step in a TwnSkill. Mapped from the upstream's numbered
/// `## Step N:` headings.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TwnSkillStep {
    pub index: usize,
    pub title: String,
    pub body: String,
}

/// A TWN-shaped skill produced by the adapter.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TwnSkill {
    pub name: String,
    pub description: String,
    pub steps: Vec<TwnSkillStep>,
    pub pitfalls: Vec<String>,
    pub verification: Option<String>,
    /// TWN-specific: the agent that owns this skill (e.g. "network-engineer").
    pub twn_id: Option<String>,
    /// TWN-specific: the alert class that wakes this skill.
    pub twn_wake: Option<String>,
}

/// Parse an upstream SKILL.md and emit a TwnSkill.
///
/// The upstream skill is well-formed if the frontmatter follows
/// `name: <kebab>` + `description: <text>`. The body is split on
/// `## Step N:` headings; the content between headings is the body
/// of each step. `### Pitfalls` and `### Verification` are extracted
/// out of the body into the TwnSkill shape.
pub fn to_twn_skill(s: &str) -> Result<TwnSkill, AdapterError> {
    let (front, body) = split_frontmatter(s)?;
    let name = front
        .lines()
        .find(|l| l.starts_with("name:"))
        .ok_or(AdapterError::NoName)?
        .trim_start_matches("name:")
        .trim()
        .to_string();
    let description = front
        .lines()
        .find(|l| l.starts_with("description:"))
        .ok_or(AdapterError::NoDescription)?
        .trim_start_matches("description:")
        .trim()
        .trim_matches('"')
        .to_string();
    let (steps, pitfalls, verification) = split_body(body);
    Ok(TwnSkill {
        name,
        description,
        steps,
        pitfalls,
        verification,
        twn_id: None,
        twn_wake: None,
    })
}

fn split_frontmatter(s: &str) -> Result<(&str, &str), AdapterError> {
    let s = s.trim_start();
    if !s.starts_with("---") {
        return Err(AdapterError::NoFrontmatter);
    }
    let rest = s.trim_start_matches("---").trim_start();
    let end = rest.find("\n---").ok_or(AdapterError::NoFrontmatter)?;
    let front = &rest[..end];
    let body = &rest[end + 4..];
    Ok((front, body))
}

fn split_body(body: &str) -> (Vec<TwnSkillStep>, Vec<String>, Option<String>) {
    let mut steps: Vec<TwnSkillStep> = Vec::new();
    let mut pitfalls: Vec<String> = Vec::new();
    let mut verification: Option<String> = None;
    let mut in_pitfalls = false;
    let mut in_verification = false;
    let mut current_title: Option<String> = None;
    let mut current_body: Vec<String> = Vec::new();
    let mut step_index: usize = 0;
    // The H2 heading carries the canonical step number ("## Step 1: ...").
    // We use it; the formula `step_index = h2_number - 1` is what the
    // upstream TwnSkill expects.

    let commit_step = |title: &str, body: &str, index: usize| -> TwnSkillStep {
        TwnSkillStep {
            index,
            title: title.trim().to_string(),
            body: body.trim().to_string(),
        }
    };

    for line in body.lines() {
        let h2_step = RegexLite::new(line).step();
        let h3 = RegexLite::new(line).h3();
        if let Some((idx, title)) = h2_step {
            // Commit previous step
            if let Some(t) = current_title.take() {
                let body = current_body.join("\n");
                steps.push(TwnSkillStep {
                    index: step_index,
                    title: t,
                    body,
                });
            }
            current_title = Some(title.to_string());
            current_body.clear();
            // Use the H2 heading's number as the canonical index.
            // idx is 1-based; TwnSkill.step.index is 1-based.
            step_index = idx;
        } else if let Some(h3_title) = h3 {
            // Commit the current step (its body lines belong to the H2),
            // then enter the H3's bucket (pitfalls / verification).
            if let Some(t) = current_title.take() {
                let body = current_body.join("\n");
                steps.push(TwnSkillStep {
                    index: step_index,
                    title: t,
                    body,
                });
            }
            current_body.clear();
            in_pitfalls = h3_title.eq_ignore_ascii_case("pitfalls");
            in_verification = h3_title.eq_ignore_ascii_case("verification");
        } else if in_pitfalls
            && (line.starts_with("- ") || line.starts_with("* ") || line.starts_with("1. "))
        {
            pitfalls.push(
                line.trim_start_matches("- ")
                    .trim_start_matches("* ")
                    .trim_start_matches("1. ")
                    .to_string(),
            );
        } else if in_verification {
            if let Some(v) = verification.as_mut() {
                v.push('\n');
                v.push_str(line);
            } else {
                verification = Some(line.to_string());
            }
        } else if current_title.is_some() {
            current_body.push(line.to_string());
        }
    }

    // Final commit
    if let Some(t) = current_title.take() {
        let body = current_body.join("\n");
        if !in_pitfalls && !in_verification {
            steps.push(TwnSkillStep {
                index: step_index,
                title: t,
                body,
            });
        }
    }

    let _ = commit_step;
    (steps, pitfalls, verification)
}

/// Tiny regex-free helper to recognise `## Step N:` and `### Title`.
struct RegexLite<'a> {
    line: &'a str,
}

impl<'a> RegexLite<'a> {
    fn new(line: &'a str) -> Self {
        Self { line }
    }
    fn step(&self) -> Option<(usize, String)> {
        let stripped = self.line.strip_prefix("## Step ")?;
        let (idx, rest) = stripped.split_once(':')?;
        let idx: usize = idx.trim().parse().ok()?;
        let title = rest.trim().to_string();
        Some((idx, title))
    }
    fn h3(&self) -> Option<String> {
        let stripped = self.line.strip_prefix("### ")?;
        Some(stripped.trim().to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UPSTREAM: &str = r#"---
name: api-and-interface-design
description: Build API + UI contract with consistent typography, motion, and accessibility.
license: MIT
---

# API + UI Design

## Step 1: Read the contract doc.

The contract doc is the source of truth.

## Step 2: Draft the schema.

Use the upstream JSON schema.

## Step 3: Verify with the matrix.

Verify with the API matrix.

### Pitfalls

- Don't skip the body style.
- Don't forget the focus ring.

### Verification

Run the matrix, expect 0 errors.
"#;

    #[test]
    fn parses_upstream_skill() {
        let s = to_twn_skill(UPSTREAM).unwrap();
        assert_eq!(s.name, "api-and-interface-design");
        assert!(s.description.contains("API"));
        assert_eq!(s.steps.len(), 3);
        assert_eq!(s.steps[0].title, "Read the contract doc.");
        assert_eq!(s.steps[0].index, 1);
        assert_eq!(s.pitfalls.len(), 2);
        assert!(s.verification.is_some());
    }
}
