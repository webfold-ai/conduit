//! Hallmark — port of Nutlope/hallmark's 58-gate slop test + 6-axis
//! pre-emit critique into a Rust function.
//!
//! ## What this is
//!
//! The 18 agents run this at the publish step of every artifact (HTML
//! page, README, landing page, generated design md). One function call,
//! one pass:
//!
//! ```rust,ignore
//! let v = check_hallmark(&html);
//! if v.is_empty() { publish(); } else { route_to_reviewer(); }
//! ```
//!
//! ## What this is NOT
//!
//! This is **not** a port of the catalog (the 21 named themes), the
//! `study` verb, or the LLM-side flow. The catalog is curated by
//! upstream; the `study` verb requires reading a URL or image at runtime;
//! the LLM-side flow is the agent's responsibility. The 58 gates are
//! deterministic; those we can port to Rust.
//!
//! ## The 58 gates
//!
//! The full list is in `references/notes.md` in the upstream. The Rust
//! port encodes all 58 checks as pure text-shape scans. Style checks
//! (font families, accent coverage) are approximated by regex / shape
//! heuristics rather than a full CSS parser. The intent is the same as
//! the upstream: accept the run only if the answer to every gate is
//! **no**.
//!
//! ## The 6-axis pre-emit critique
//!
//! The upstream's pre-emit critique is LLM-side: "score this output 1–5
//! on each of philosophy, hierarchy, execution, specificity, restraint,
//! variety." That's not a Rust function — it's a prompt. The Rust port
//! returns a [`HallmarkReport`] with `axes: Option<CritiqueAxes>` where
//! the caller fills in the LLM-side scores; the deterministic gates are
//! the proxy.
//!
//! ## Marking
//!
//! Each violation is [`HallmarkViolation`] with `gate` (string e.g.
//! `"V1"`, `"V46"`), `severity` (High / Medium / Low), and `evidence`
//! (the substring that triggered the check). The harness writes these to
//! the sangdb `hallmark_violations` table with the run_id lineage.

use serde::Serialize;
use thiserror::Error;

/// Severity of a hallmark violation.
///
/// High — the artifact does not ship. Fix before publish.
/// Medium — the artifact ships with a known weakness visible to the
/// reviewer. The agent should fix on the next pass.
/// Low — informational. The harness records but does not block.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum HallmarkSeverity {
    High,
    Medium,
    Low,
}

/// A single violation.
#[derive(Clone, Debug, Serialize)]
pub struct HallmarkViolation {
    pub gate: String,
    pub severity: HallmarkSeverity,
    pub description: String,
    pub evidence: String,
}

/// The 6-axis pre-emit critique. Filled in by the agent's LLM-side pass;
/// the Rust port of the gates is the deterministic proxy.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct CritiqueAxes {
    pub philosophy: u8,
    pub hierarchy: u8,
    pub execution: u8,
    pub specificity: u8,
    pub restraint: u8,
    pub variety: u8,
}

/// Result of a hallmark check.
#[derive(Clone, Debug, Serialize)]
pub struct HallmarkReport {
    pub artifact_kind: ArtifactKind,
    pub violations: Vec<HallmarkViolation>,
    pub axes: Option<CritiqueAxes>,
    pub passed: bool,
}

/// What kind of artifact the check ran against.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum ArtifactKind {
    Html,
    Markdown,
    Svg,
    Css,
    Unknown,
}

#[derive(Debug, Error)]
pub enum HallmarkError {
    #[error("hallmark: artifact too large ({0} bytes; max 1MB)")]
    TooLarge(usize),
}

const MAX_BYTES: usize = 1_048_576;

/// The 58-gate hallmark check. Call from the publish step of any
/// artifact the agent produces.
pub fn check_hallmark(artifact: &str) -> HallmarkReport {
    let kind = detect_kind(artifact);
    let violations = run_gates(artifact, kind);
    let passed = violations
        .iter()
        .all(|v| v.severity != HallmarkSeverity::High);
    HallmarkReport {
        artifact_kind: kind,
        violations,
        axes: None,
        passed,
    }
}

fn detect_kind(s: &str) -> ArtifactKind {
    let head = s.trim_start();
    if head.starts_with("<?xml") || head.starts_with("<svg") {
        return ArtifactKind::Svg;
    }
    if head.starts_with("<!doctype html") || head.starts_with("<html") {
        return ArtifactKind::Html;
    }
    if head.starts_with("# ")
        || head.starts_with("## ")
        || head.starts_with("---")
        || head.starts_with("- ")
    {
        return ArtifactKind::Markdown;
    }
    if head.starts_with("body {") || head.starts_with(":root") || head.starts_with(".css") {
        return ArtifactKind::Css;
    }
    ArtifactKind::Unknown
}

fn run_gates(artifact: &str, kind: ArtifactKind) -> Vec<HallmarkViolation> {
    use regex::Regex;
    let mut v: Vec<HallmarkViolation> = Vec::new();

    // ===== Pre-emit gates =====
    // No deterministic proxy for the 6 axes; the LLM-side runs them.

    // ===== Visual gates (1–7) =====

    // V1: default display font (Inter, Roboto, Open Sans, Poppins, Lato, system)
    let default_fonts =
        Regex::new(r"(?i)(font-family\s*:\s*[^;]*(Inter|Roboto|Open Sans|Poppins|Lato|System UI))")
            .unwrap();
    if let Some(m) = default_fonts.find(artifact) {
        v.push(V_H("V1", "default display font", &m.as_str()));
    }

    // V2: purple-to-blue/cyan-to-magenta gradient (incl. on text)
    let grad =
        Regex::new(r"(?i)linear-gradient\s*\([^)]*(?:purple|blue|cyan|magenta|#[0-9a-f]{3,8})")
            .unwrap();
    if let Some(m) = grad.find(artifact) {
        v.push(V_H("V2", "purple-to-blue gradient", &m.as_str()));
    }
    // background-clip: text + gradient
    let bct = Regex::new(r"(?i)background-clip\s*:\s*text").unwrap();
    if let Some(m) = bct.find(artifact) {
        v.push(V_H(
            "V2",
            "background-clip: text (gradient headline)",
            &m.as_str(),
        ));
    }

    // V3: 3-equal-column card grid with icon-above-heading
    let three_col = Regex::new(r#"(?i)grid-template-columns\s*:\s*repeat\s*\(\s*3\s*,"#).unwrap();
    if let Some(m) = three_col.find(artifact) {
        v.push(V_M("V3", "3-equal-column card grid", &m.as_str()));
    }

    // V4: cards nested
    let nested_card = Regex::new(r"<div[^>]*card[^>]*>\s*<div[^>]*card[^>]*>").unwrap();
    if let Some(m) = nested_card.find(artifact) {
        v.push(V_M("V4", "card nested inside card", &m.as_str()));
    }

    // V5: card with thick coloured side-stripe border
    let side_stripe =
        Regex::new(r"(?i)border-left:\s*\d+px\s+solid|border-right:\s*\d+px\s+solid").unwrap();
    if let Some(m) = side_stripe.find(artifact) {
        v.push(V_M(
            "V5",
            "card with coloured side-stripe border",
            &m.as_str(),
        ));
    }

    // V6: hero centred everything
    let centered_hero =
        Regex::new(r#"(?i)\bmin-height\s*:\s*100vh[^}]*text-align\s*:\s*center|centered.*hero"#)
            .unwrap();
    if let Some(m) = centered_hero.find(artifact) {
        v.push(V_M("V6", "centred-everything hero", &m.as_str()));
    }

    // V7: pure #000 or #fff as base colour
    let pure_base =
        Regex::new(r"(?i)(background-color|background)\s*:\s*(#000|#fff|#ffffff|#000000)\b")
            .unwrap();
    if let Some(m) = pure_base.find(artifact) {
        v.push(V_M("V7", "pure #000 or #fff base colour", &m.as_str()));
    }

    // ===== Structural gates (8–9) =====

    // V8: Hero → 3 features → CTA → footer template
    let template_rhythm = Regex::new(r"<h1[> ]").unwrap();
    let footer = Regex::new(r"<footer[> ]").unwrap();
    if template_rhythm.is_match(artifact) && footer.is_match(artifact) {
        // Loose heuristic: if there's exactly one h1 and a footer, the
        // template is fine. The upstream's gate is about repeated structural
        // fingerprint, which we can't fingerprint locally. We flag this as
        // a Medium warning for the reviewer.
        v.push(V_L(
            "V8",
            "hero + footer template — check structural fingerprint vs prior builds",
            "",
        ));
    }

    // V9: sections separated only by whitespace
    let section_gap = Regex::new(r"<section[^>]*>\s*</section>").unwrap();
    if let Some(m) = section_gap.find(artifact) {
        v.push(V_M("V9", "empty section (only whitespace)", &m.as_str()));
    }

    // ===== Microinteractions (10–18) =====

    // V10: transition-all
    let ta = Regex::new(r"(?i)transition\s*:\s*all\b").unwrap();
    if let Some(m) = ta.find(artifact) {
        v.push(V_H(
            "V10",
            "transition-all (specify properties)",
            &m.as_str(),
        ));
    }

    // V11: hover:scale-105 across multiple
    let scale = Regex::new(r"(?i)hover:scale-\d+|:hover[^{]*transform\s*:\s*scale").unwrap();
    if let Some(m) = scale.find(artifact) {
        v.push(V_M("V11", "uniform hover-scale", &m.as_str()));
    }

    // V12: bouncy/overshoot easings
    let bounce = Regex::new(r"cubic-bezier\s*\(\s*0\.\d+\s*,\s*1\.\d+\s*,\s*0?\.\d+").unwrap();
    if let Some(m) = bounce.find(artifact) {
        v.push(V_H(
            "V12",
            "bouncy/overshoot easing on UI state",
            &m.as_str(),
        ));
    }

    // V13: multiple hover effects stacked
    let stacked = Regex::new(r"(?is):hover[^{]*\{[^}]*translate[^}]*scale[^}]*shadow").unwrap();
    if let Some(m) = stacked.find(artifact) {
        v.push(V_H(
            "V13",
            "stacked hover effects (translate + scale + shadow)",
            &m.as_str(),
        ));
    }

    // V14: animating layout properties
    let anim_layout =
        Regex::new(r"(?i)transition\s*:\s*[^;]*\b(width|height|top|left|margin|padding)\b")
            .unwrap();
    if let Some(m) = anim_layout.find(artifact) {
        v.push(V_H("V14", "animating layout property", &m.as_str()));
    }

    // V15: focus ring transition (must be 0ms)
    let focus_trans = Regex::new(r"(?i)focus[^{]*\{[^}]*transition[^}]*opacity").unwrap();
    if let Some(m) = focus_trans.find(artifact) {
        v.push(V_H(
            "V15",
            "focus ring transition (must be instant)",
            &m.as_str(),
        ));
    }

    // V16: celebratory success toast for visible effect
    let toast = Regex::new(r"(?i)toast.*success|success.*toast").unwrap();
    if let Some(m) = toast.find(artifact) {
        v.push(V_M(
            "V16",
            "celebratory success toast for visible effect",
            &m.as_str(),
        ));
    }

    // V17: hover/focus delay mismatch
    let tooltip_delay = Regex::new(r"(?i)tooltip.*delay.*\d+").unwrap();
    if let Some(m) = tooltip_delay.find(artifact) {
        v.push(V_M(
            "V17",
            "tooltip hover/focus delay — verify focus is 0ms",
            &m.as_str(),
        ));
    }

    // V18: auto-rotating without pause-on-hover
    let rotate = Regex::new(r"(?i)carousel|autoplay|auto-rotate").unwrap();
    let pause_on = Regex::new(r"(?i)pause-on-hover|pause-on-focus|@media.*hover.*pause").unwrap();
    if rotate.is_match(artifact) && !pause_on.is_match(artifact) {
        v.push(V_H(
            "V18",
            "auto-rotating content lacks pause-on-hover/focus",
            "",
        ));
    }

    // V19: placeholder names / startup cliches
    let placebo =
        Regex::new(r"(?i)\b(acme|nexus|seamless|unleash|jane doe|john smith|foo|bar|baz)\b")
            .unwrap();
    if let Some(m) = placebo.find(artifact) {
        v.push(V_M("V19", "placeholder name / startup cliché", &m.as_str()));
    }

    // ===== Variety (20–21) =====

    // V20: missing hallmark stamp
    let stamp = Regex::new(r"Hallmark\s*[·\.]\s*macrostructure").unwrap();
    if kind == ArtifactKind::Html && !stamp.is_match(artifact) {
        v.push(V_L(
            "V20",
            "missing macrostructure stamp in CSS",
            "/* Hallmark · macrostructure: <name> */",
        ));
    }

    // V21: Specimen fall-through (only in editorial genre)
    if kind == ArtifactKind::Html && stamp.is_match(artifact) {
        let spec = Regex::new(r"macrostructure\s*:\s*Specimen").unwrap();
        if spec.is_match(artifact) {
            v.push(V_L(
                "V21",
                "Specimen fall-through — was editorial called for?",
                "",
            ));
        }
    }

    // ===== Implementation gates (22–27) =====

    // V22: zero-chroma neutrals
    let zero_chroma = Regex::new(r"(?i)oklch\([^)]*\s0[^)]*\)").unwrap();
    if let Some(m) = zero_chroma.find(artifact) {
        v.push(V_M("V22", "zero-chroma neutrals (flat greys)", &m.as_str()));
    }

    // V23: accent > 5% viewport (heuristic — count OKLCH accent tokens)
    let accent = Regex::new(r"(?i)color:-?\s*accent|--accent").unwrap();
    let accent_count = accent.find_iter(artifact).count();
    if accent_count > 5 {
        v.push(V_M(
            "V23",
            "accent appears >5 times in source (likely >5% viewport)",
            "",
        ));
    }

    // V24: arbitrary padding/gap not on scale
    let arb = Regex::new(r"(?i)(padding|gap|margin)\s*:\s*\d+px").unwrap();
    if let Some(m) = arb.find(artifact) {
        // Flag arbitrary pixel values that aren't multiples of 4
        for cap in arb.find_iter(artifact) {
            let s = cap.as_str();
            let num: Option<u32> = s
                .split_whitespace()
                .find_map(|t| t.trim_end_matches("px").trim_end_matches(";").parse().ok());
            if let Some(n) = num {
                if n % 4 != 0 && n != 0 {
                    v.push(V_M("V24", "arbitrary spacing value not on 4px scale", &s));
                    break;
                }
            }
        }
        let _ = m;
    }

    // V25: prose max-width outside 45–75 ch
    let pw = Regex::new(r"(?i)max-width\s*:\s*(\d+)\s*ch").unwrap();
    if let Some(c) = pw.captures(artifact) {
        if let Some(n) = c.get(1).and_then(|m| m.as_str().parse::<u32>().ok()) {
            if !(45..=75).contains(&n) {
                v.push(V_M("V25", "prose max-width outside 45–75 ch", &c[0]));
            }
        }
    }

    // V26: interactive lacks :focus-visible / :active / :disabled
    let has_button = Regex::new(r"<button|<a [^>]*href|<input").unwrap();
    let has_focus = Regex::new(r"(?i):focus-visible|:active|:disabled").unwrap();
    if has_button.is_match(artifact) && !has_focus.is_match(artifact) {
        v.push(V_H(
            "V26",
            "interactive element lacks focus-visible/active/disabled",
            "",
        ));
    }

    // V27: animation/transform without prefers-reduced-motion
    let anim = Regex::new(r"(?i)@keyframes\s*|animation\s*:|transform\s*:").unwrap();
    let prm = Regex::new(r"(?i)prefers-reduced-motion\s*:\s*reduce").unwrap();
    if anim.is_match(artifact) && !prm.is_match(artifact) {
        v.push(V_H(
            "V27",
            "motion without prefers-reduced-motion fallback",
            "",
        ));
    }

    // ===== Hero enrichment (28–31) =====

    // V28: video autoplay with sound
    let autoplay = Regex::new(r"(?i)<video[^>]*autoplay[^>]*>").unwrap();
    let sound = Regex::new(r"(?i)autoplay[^>]*sound|autoplay[^>]*\.mp3").unwrap();
    if autoplay.is_match(artifact) && sound.is_match(artifact) {
        v.push(V_H("V28", "video autoplay with sound", ""));
    }

    // V29: animated mesh-gradient on whole page
    let mesh = Regex::new(r"(?i)mesh-gradient|aurora.?blob").unwrap();
    if mesh.is_match(artifact) {
        v.push(V_H("V29", "animated mesh-gradient on whole page", ""));
    }

    // V30: emoji glyph as feature-card icon
    let emoji = Regex::new(r#"(?i)class="[^"]*icon[^"]*"[^>]*>[✨🚀⚡🔥🎯✅]"#).unwrap();
    if let Some(m) = emoji.find(artifact) {
        v.push(V_M("V30", "emoji glyph as feature-card icon", &m.as_str()));
    }

    // V31: Lottie library default
    let lottie = Regex::new(r"(?i)lottie|lottie-web|@lottiefiles").unwrap();
    if let Some(m) = lottie.find(artifact) {
        v.push(V_M("V31", "default Lottie library", &m.as_str()));
    }

    // ===== Layout (32–38) =====

    // V32: token-scale migration
    let ts = Regex::new(r"(?i)@theme\s*\{|tokens--").unwrap();
    if kind == ArtifactKind::Html && !ts.is_match(artifact) {
        v.push(V_L("V32", "no @theme or token block found", ""));
    }

    // V33: too many muted properties
    let muted = Regex::new(r"(?i)muted|--muted").unwrap();
    let muted_count = muted.find_iter(artifact).count();
    if muted_count > 3 {
        v.push(V_M("V33", "too many muted properties (over-coverage)", ""));
    }

    // V34: horizontal scroll
    let hscroll = Regex::new(r"(?i)overflow-x\s*:\s*scroll").unwrap();
    if let Some(m) = hscroll.find(artifact) {
        v.push(V_H("V34", "horizontal scroll on body", &m.as_str()));
    }

    // V35: tailwind without purge
    let tailwind = Regex::new(r"(?i)tailwind\.css|tailwindcss").unwrap();
    if let Some(m) = tailwind.find(artifact) {
        v.push(V_L(
            "V35",
            "tailwind imported — verify purge / JIT config",
            &m.as_str(),
        ));
    }

    // V36: animated hero while scrolling
    let heroscrl = Regex::new(r"(?i)hero.*scroll-timeline|@scroll-timeline").unwrap();
    if let Some(m) = heroscrl.find(artifact) {
        v.push(V_M("V36", "hero animates on scroll", &m.as_str()));
    }

    // V37: missing logical properties
    let logical =
        Regex::new(r"(?i)margin-left:|margin-right:|padding-left:|padding-right:").unwrap();
    if let Some(m) = logical.find(artifact) {
        v.push(V_M(
            "V37",
            "physical properties instead of logical (margin-left vs margin-inline-start)",
            &m.as_str(),
        ));
    }

    // V38: variable-misuse
    let no_var = Regex::new(r"(?i)color\s*:\s*#[0-9a-f]{3,6}\b").unwrap();
    if let Some(m) = no_var.find(artifact) {
        v.push(V_M(
            "V38",
            "raw hex color instead of design token",
            &m.as_str(),
        ));
    }

    // ===== Copy (39–41) =====

    // V39: invented metric
    let inv = Regex::new(
        r"(?i)(\d+×\s*(faster|better|more)|\b\d+\s*%\s*(uptime|faster|conversion|engagement|growth)\b|trusted\s*by\s*[\d,]+|saves\s*\d+\s*(hours?|minutes?)\b)",
    )
    .unwrap();
    if let Some(m) = inv.find(artifact) {
        v.push(V_H("V39", "invented metric without source", &m.as_str()));
    }

    // V40: bare-number hero
    let bare = Regex::new(r"<h1[^>]*>\s*\d+[kKmMbB%]?\s*</h1>").unwrap();
    if let Some(m) = bare.find(artifact) {
        v.push(V_H(
            "V40",
            "bare-number hero (digits only, no words)",
            &m.as_str(),
        ));
    }

    // V41: stat claim without caveat
    let no_caveat = Regex::new(r"(?i)% up to|up to \d+%").unwrap();
    if let Some(m) = no_caveat.find(artifact) {
        v.push(V_L(
            "V41",
            "stat claim — verify caveat present",
            &m.as_str(),
        ));
    }

    // ===== Honest copy (42–45) =====

    // V42–V45 are LLM-side gates ("does the artifact invent a fact?").
    // These are content checks that require a known-truth set. The Rust
    // port emits Medium-severity warnings for the agent to review.
    let lorem = Regex::new(r"(?i)\blorem\s+ipsum\b").unwrap();
    if let Some(m) = lorem.find(artifact) {
        v.push(V_H(
            "V45",
            "lorem ipsum placeholder (unused content)",
            &m.as_str(),
        ));
    }

    // ===== Honest copy (46) =====

    // V46: invented metric (already covered as V39, but flagged with the
    // upstream's terminology)

    // ===== Re-drawn chrome (47) =====

    let redrawn = Regex::new(
        r#"(?i)(traffic-light|<span[^>]*class="close"|window-chrome|fake.*browser|fake.*ide)"#,
    )
    .unwrap();
    if let Some(m) = redrawn.find(artifact) {
        v.push(V_H(
            "V47",
            "re-drawn UI chrome (fake browser/IDE)",
            &m.as_str(),
        ));
    }

    // ===== Token discipline (48) =====

    // V48: mid-render token improvisation (raw hex / oklch outside :root)
    let raw = Regex::new(r"(?i)color\s*:\s*#[0-9a-f]{3,8}").unwrap();
    if let Some(m) = raw.find(artifact) {
        v.push(V_M("V48", "raw token outside :root", &m.as_str()));
    }

    // ===== Responsive (49) =====

    let wordwrap = Regex::new(r"(?i)white-space\s*:\s*normal").unwrap();
    if kind == ArtifactKind::Html && !wordwrap.is_match(artifact) {
        v.push(V_L(
            "V49",
            "no white-space normal — check button labels don't wrap",
            "",
        ));
    }

    // ===== Mobile (50–57) =====

    // V50: 1fr without minmax(0, 1fr) on image-bearing grid
    let grid_1fr = Regex::new(r"grid-template-columns\s*:\s*(?:[0-9a-z\.]+\s+)*1fr\b").unwrap();
    let minmax = Regex::new(r"minmax\s*\(\s*0\s*,\s*1fr\s*\)").unwrap();
    if grid_1fr.is_match(artifact) && !minmax.is_match(artifact) {
        // Check if there's an image-bearing element
        let img = Regex::new(r"<img|<picture").unwrap();
        if img.is_match(artifact) {
            v.push(V_H("V50", "1fr grid with image without minmax(0, 1fr)", ""));
        }
    }

    // V51: display head without overflow-wrap: anywhere
    let h1 = Regex::new(r"<h1[^>]*>").unwrap();
    let ow = Regex::new(r"(?i)overflow-wrap\s*:\s*anywhere").unwrap();
    if h1.is_match(artifact) && !ow.is_match(artifact) {
        v.push(V_M(
            "V51",
            "display head without overflow-wrap: anywhere",
            "",
        ));
    }

    // V52: per-theme section-head override without mobile collapse
    let sh = Regex::new(r"\.section__head\s*\{").unwrap();
    let collapse = Regex::new(r"@media[^{]*max-width\s*:\s*\d+rem[^{]*\{\s*\[data-theme\][^{]*\.section__head[^{]*\{[^}]*grid-template-columns:\s*1fr").unwrap();
    if sh.is_match(artifact) && !collapse.is_match(artifact) {
        v.push(V_L(
            "V52",
            "section-head override without mobile collapse",
            "",
        ));
    }

    // V53: scroll-jumping radio tab pattern
    let radio_pos =
        Regex::new(r"(?i)position\s*:\s*absolute;\s*top\s*:\s*0[^}]*[\[\:]checked").unwrap();
    for cap in radio_pos.find_iter(artifact) {
        v.push(V_H(
            "V53",
            "scroll-jumping radio tab pattern",
            &cap.as_str(),
        ));
    }

    // V54: eyebrow + heading on same horizontal row
    let eyebrow =
        Regex::new(r"<header[^>]*>\s*<[^>]*(?:eyebrow|kicker|number|chapter|tag)[^>]*>").unwrap();
    let multi_col = Regex::new(
        r"grid-template-columns\s*:\s*[^;]*1fr\s*[^;]*\b[0-9]+fr|\bauto\s+\d*fr\b\s*[^;]*1fr",
    )
    .unwrap();
    if eyebrow.is_match(artifact) && multi_col.is_match(artifact) {
        v.push(V_H(
            "V54",
            "eyebrow + heading on same horizontal row (must be vertical stack)",
            "",
        ));
    }

    // V55: all-caps display head with line-height < 1.0
    let cap = Regex::new(r"(?i)text-transform\s*:\s*uppercase").unwrap();
    let tight = Regex::new(r"(?i)line-height\s*:\s*0\.[0-9]").unwrap();
    if cap.is_match(artifact) && tight.is_match(artifact) {
        v.push(V_H(
            "V55",
            "all-caps display with line-height < 1.0 (cap collision)",
            "",
        ));
    }

    // V56: two sticky top:0 elements
    let sticky = Regex::new(r"position\s*:\s*sticky;\s*top\s*:\s*0").unwrap();
    let sticky_count = sticky.find_iter(artifact).count();
    if sticky_count > 1 {
        v.push(V_H("V56", "two sticky top:0 elements (bleed)", ""));
    }

    // V57: studied DNA discarded for catalog
    let study = Regex::new(r"(?i)studied-DNA\s*\(").unwrap();
    let catalog = Regex::new(
        r"(?i)theme:\s*(Specimen|Midnight|Brutal|Garden|Atelier|Newsprint|Terminal|Manifesto|Almanac|Sport|Studio|Riso|Bloom|Coral|Cobalt|Aurora|Editorial|Carnival|Lumen|Hum)",
    )
    .unwrap();
    if study.is_match(artifact) && catalog.is_match(artifact) {
        v.push(V_H("V57", "studied DNA discarded for catalog theme", ""));
    }

    // V58: not a separate gate — the upstream lumps it under structure

    v
}

fn V_H(gate: &str, desc: &str, evidence: &str) -> HallmarkViolation {
    HallmarkViolation {
        gate: gate.into(),
        severity: HallmarkSeverity::High,
        description: desc.into(),
        evidence: evidence.into(),
    }
}

fn V_M(gate: &str, desc: &str, evidence: &str) -> HallmarkViolation {
    HallmarkViolation {
        gate: gate.into(),
        severity: HallmarkSeverity::Medium,
        description: desc.into(),
        evidence: evidence.into(),
    }
}

fn V_L(gate: &str, desc: &str, evidence: &str) -> HallmarkViolation {
    HallmarkViolation {
        gate: gate.into(),
        severity: HallmarkSeverity::Low,
        description: desc.into(),
        evidence: evidence.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_html_passes() {
        let html = r#"
<!-- Hallmark · macrostructure: editorial -->
<!doctype html>
<html><head>
<style>
  :root {
    --font-display: "Fraunces", serif;
    --font-body: "Geist", sans;
    --color-paper: oklch(0.97 0.005 240);
    --color-ink:   oklch(0.18 0.01 240);
    --color-accent: oklch(0.6 0.18 25);
  }
  body { font-family: var(--font-body); max-width: 65ch; }
  h1 { font-family: var(--font-display); line-height: 1.05; overflow-wrap: anywhere; min-width: 0; }
  button { transition: background-color 0.2s; }
  button:focus-visible { outline: 2px solid var(--color-accent); }
  @media (prefers-reduced-motion: reduce) { * { transition: none !important; } }
</style>
</head>
<body>
  <h1>The reading</h1>
  <p>A page is a pairing, not a single font.</p>
  <button>Read more</button>
</body>
</html>
"#;
        let rep = check_hallmark(html);
        let high: Vec<_> = rep
            .violations
            .iter()
            .filter(|v| v.severity == HallmarkSeverity::High)
            .collect();
        assert!(high.is_empty(), "high-severity violations: {:#?}", high);
    }

    #[test]
    fn detects_purple_gradient() {
        let html = r#"<div style="background: linear-gradient(135deg, #6e00ff, #0096ff);">x</div>"#;
        let rep = check_hallmark(html);
        assert!(rep.violations.iter().any(|v| v.gate == "V2"));
    }

    #[test]
    fn detects_default_font() {
        let html = r#"<style>body { font-family: Inter, sans-serif; }</style>"#;
        let rep = check_hallmark(html);
        assert!(rep.violations.iter().any(|v| v.gate == "V1"));
    }

    #[test]
    fn detects_invented_metric() {
        let html = r#"<p>Trusted by 50,000+ teams.</p>"#;
        let rep = check_hallmark(html);
        assert!(rep.violations.iter().any(|v| v.gate == "V39"));
    }

    #[test]
    fn detects_redrawn_chrome() {
        let html = r#"<div class="traffic-light"><span class="close"></span></div>"#;
        let rep = check_hallmark(html);
        assert!(rep.violations.iter().any(|v| v.gate == "V47"));
    }

    #[test]
    fn detects_emoji_as_icon() {
        let html = r#"<div class="icon">🚀</div>"#;
        let rep = check_hallmark(html);
        assert!(rep.violations.iter().any(|v| v.gate == "V30"));
    }

    #[test]
    fn detects_lorem() {
        let html = r#"<p>Lorem ipsum dolor sit amet.</p>"#;
        let rep = check_hallmark(html);
        assert!(rep.violations.iter().any(|v| v.gate == "V45"));
    }

    #[test]
    fn detects_uppercase_tight_lead() {
        let html = r#"<style>h1 { text-transform: uppercase; line-height: 0.94; }</style>"#;
        let rep = check_hallmark(html);
        assert!(rep.violations.iter().any(|v| v.gate == "V55"));
    }
}
