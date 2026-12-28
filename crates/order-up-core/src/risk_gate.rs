//! Per-repository semantic merge risk gate domain model, rubric, and fail-closed
//! policy evaluation (`[targets.<id>.merge.risk_gate]`, OUOSS-71).
//!
//! Runs a dedicated read-only assessment agent in a separate context window to score
//! a PR across five risk dimensions (`impact`, `verification`, `alignment`,
//! `error_detection`, `rollback_cost`), semantic security surfaces outside static
//! `exclude_paths`, UI verification coverage, and concrete rollback steps.
//!
//! Defaults to `mode = "off"` so `merge = "review"` targets continue to auto-merge
//! with zero extra latency or model cost unless a repository explicitly opts in.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{OrderUpError, Result};

/// HTML comment marker embedded in PR comments posted by the merge risk gate.
pub const RISK_GATE_COMMENT_MARKER: &str = "<!-- order-up:merge-risk-gate -->";

/// Default timeout for a read-only merge risk gate assessment session.
const DEFAULT_RISK_GATE_TIMEOUT: &str = "8m";

/// Default path globs considered UI surfaces when `require_ui_verification = true`.
const DEFAULT_UI_PATH_PATTERNS: &[&str] = &[
    "**/*.tsx",
    "**/*.jsx",
    "**/*.vue",
    "**/*.svelte",
    "**/*.css",
    "**/*.scss",
    "**/ui/**",
    "**/web/**",
    "**/frontend/**",
    "plugin/**",
];

fn default_true() -> bool {
    true
}

fn default_ui_path_patterns() -> Vec<String> {
    DEFAULT_UI_PATH_PATTERNS
        .iter()
        .map(|pat| (*pat).to_owned())
        .collect()
}

/// Operating mode for `[targets.<id>.merge.risk_gate]`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RiskGateMode {
    /// Disabled (default): `merge = "review"` auto-merges directly without running a risk gate.
    #[default]
    Off,
    /// Observe-only shadow mode: runs the risk-gate agent, persists the verdict, and
    /// optionally comments on the PR without blocking Land Queue enrollment or merge.
    Observe,
    /// Fail-closed enforcement: only PRs assessed as eligible (`effective_risk <= max_auto_merge_risk`
    /// with no blocking signals) auto-merge; all others stay Open for human merge.
    Enforce,
}

impl RiskGateMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Observe => "observe",
            Self::Enforce => "enforce",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "off" => Some(Self::Off),
            "observe" => Some(Self::Observe),
            "enforce" => Some(Self::Enforce),
            _ => None,
        }
    }

    pub const fn is_active(self) -> bool {
        !matches!(self, Self::Off)
    }

    pub const fn is_enforcing(self) -> bool {
        matches!(self, Self::Enforce)
    }
}

/// Ordered risk tier assigned to a PR or individual rubric criterion.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RiskLevel {
    Low,
    Medium,
    High,
}

impl RiskLevel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "low" => Some(Self::Low),
            "medium" => Some(Self::Medium),
            "high" => Some(Self::High),
            _ => None,
        }
    }
}

/// Maximum risk tier eligible for unattended auto-merge when `mode = "enforce"`.
///
/// `High` is intentionally excluded so high-risk changes can never be configured
/// for unattended auto-merge.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MaxAutoMergeRisk {
    #[default]
    Low,
    Medium,
}

impl MaxAutoMergeRisk {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
        }
    }

    const fn allows(self, risk: RiskLevel) -> bool {
        match self {
            Self::Low => matches!(risk, RiskLevel::Low),
            Self::Medium => matches!(risk, RiskLevel::Low | RiskLevel::Medium),
        }
    }
}

/// Adequacy rating for the `verification` rubric dimension.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VerificationAdequacy {
    Strong,
    Decent,
    Weak,
    Missing,
}

impl VerificationAdequacy {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Strong => "strong",
            Self::Decent => "decent",
            Self::Weak => "weak",
            Self::Missing => "missing",
        }
    }

    const fn is_acceptable(self) -> bool {
        matches!(self, Self::Strong | Self::Decent)
    }
}

/// Alignment rating for the `alignment` rubric dimension.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AlignmentLevel {
    Good,
    Partial,
    Drift,
}

impl AlignmentLevel {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Good => "good",
            Self::Partial => "partial",
            Self::Drift => "drift",
        }
    }

    const fn is_acceptable(self) -> bool {
        matches!(self, Self::Good | Self::Partial)
    }
}

/// Error-detection rating for the `error_detection` rubric dimension.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ErrorDetectionLevel {
    Strong,
    Adequate,
    Weak,
    Na,
}

impl ErrorDetectionLevel {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Strong => "strong",
            Self::Adequate => "adequate",
            Self::Weak => "weak",
            Self::Na => "na",
        }
    }

    const fn is_acceptable(self) -> bool {
        !matches!(self, Self::Weak)
    }
}

/// Whether UI/browser verification evidence covered UI changes in the PR.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UiVerificationStatus {
    Passed,
    Missing,
    Na,
}

/// Per-repository semantic merge risk gate configuration (`[targets.<id>.merge.risk_gate]`).
///
/// When omitted or `mode = "off"`, the target auto-merges directly once required CI,
/// independent review, and any enabled `auto_bounds` pass.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MergeRiskGateConfig {
    pub mode: RiskGateMode,
    pub max_auto_merge_risk: MaxAutoMergeRisk,
    #[serde(default = "default_true")]
    pub require_ui_verification: bool,
    #[serde(default = "default_true")]
    pub block_security_surfaces: bool,
    #[serde(default = "default_true")]
    pub post_pr_comment: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,
    #[serde(default = "default_ui_path_patterns")]
    pub ui_path_patterns: Vec<String>,
}

impl Default for MergeRiskGateConfig {
    fn default() -> Self {
        Self {
            mode: RiskGateMode::Off,
            max_auto_merge_risk: MaxAutoMergeRisk::Low,
            require_ui_verification: true,
            block_security_surfaces: true,
            post_pr_comment: true,
            provider: None,
            model: None,
            timeout: None,
            ui_path_patterns: default_ui_path_patterns(),
        }
    }
}

impl MergeRiskGateConfig {
    pub const fn is_active(&self) -> bool {
        self.mode.is_active()
    }

    pub const fn is_enforcing(&self) -> bool {
        self.mode.is_enforcing()
    }

    pub fn effective_timeout(&self) -> &str {
        self.timeout
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_RISK_GATE_TIMEOUT)
    }

    pub fn validate(&self) -> Result<()> {
        match (&self.provider, &self.model) {
            (Some(p), Some(m)) => {
                if p.trim().is_empty()
                    || p.contains(char::is_control)
                    || m.trim().is_empty()
                    || m.contains(char::is_control)
                {
                    return Err(OrderUpError::Config(
                        "risk_gate.provider and risk_gate.model must be non-empty strings".into(),
                    ));
                }
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(OrderUpError::Config(
                    "risk_gate.provider and risk_gate.model must be configured together".into(),
                ));
            }
            (None, None) => {}
        }
        if let Some(raw_timeout) = &self.timeout {
            validate_timeout_spec(raw_timeout)?;
        }
        for pat in &self.ui_path_patterns {
            if pat.trim().is_empty()
                || pat.starts_with('/')
                || pat.contains(char::is_control)
                || pat.split('/').any(|seg| seg == "..")
            {
                return Err(OrderUpError::Config(format!(
                    "risk_gate.ui_path_patterns contains invalid glob `{pat}`"
                )));
            }
        }
        Ok(())
    }
}

fn validate_timeout_spec(raw: &str) -> Result<()> {
    let trimmed = raw.trim();
    let (digits, mult) = if let Some(v) = trimmed.strip_suffix('s') {
        (v, 1u64)
    } else if let Some(v) = trimmed.strip_suffix('m') {
        (v, 60u64)
    } else {
        return Err(OrderUpError::Config(format!(
            "risk_gate.timeout `{raw}` must end in `s` or `m` (e.g. `8m`, `120s`)"
        )));
    };
    let n: u64 = digits.parse().map_err(|_| {
        OrderUpError::Config(format!(
            "risk_gate.timeout `{raw}` must be a positive integer duration"
        ))
    })?;
    let secs = n.saturating_mul(mult);
    if !(10..=1800).contains(&secs) {
        return Err(OrderUpError::Config(format!(
            "risk_gate.timeout `{raw}` must be between 10s and 30m"
        )));
    }
    Ok(())
}

/// Rating + concise rationale for one rubric criterion.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CriterionScore<T> {
    pub rating: T,
    pub rationale: String,
}

/// Five-dimension risk breakdown produced by the read-only `merge_gate` agent.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RiskBreakdown {
    pub impact: CriterionScore<RiskLevel>,
    pub verification: CriterionScore<VerificationAdequacy>,
    pub alignment: CriterionScore<AlignmentLevel>,
    pub error_detection: CriterionScore<ErrorDetectionLevel>,
    pub rollback_cost: CriterionScore<RiskLevel>,
}

/// Detail attached when the risk-gate agent detects a semantic security surface.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SecuritySurfaceDetail {
    pub reason: String,
    #[serde(default)]
    pub paths: Vec<String>,
}

/// Semantic security-surface finding (catches risks outside static `exclude_paths` globs).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SecuritySurfaceFinding {
    None,
    Touched(SecuritySurfaceDetail),
}

/// Validated structured output returned by the separate `merge_gate` agent.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RiskGateAssessment {
    pub overall_risk: RiskLevel,
    pub summary: String,
    pub breakdown: RiskBreakdown,
    pub security_surface: SecuritySurfaceFinding,
    pub ui_verification: UiVerificationStatus,
    pub how_to_revert: String,
}

/// Raw wire format matching `risk_gate_output_schema()` for strict boundary parsing.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRiskGateAssessment {
    overall_risk: RiskLevel,
    summary: String,
    impact: CriterionScore<RiskLevel>,
    verification: CriterionScore<VerificationAdequacy>,
    alignment: CriterionScore<AlignmentLevel>,
    error_detection: CriterionScore<ErrorDetectionLevel>,
    rollback_cost: CriterionScore<RiskLevel>,
    security_surface_touched: bool,
    #[serde(default)]
    security_surface_reason: Option<String>,
    #[serde(default)]
    security_surface_paths: Vec<String>,
    ui_verification: UiVerificationStatus,
    how_to_revert: String,
}

fn require_non_empty(field: &str, value: String) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(OrderUpError::Config(format!(
            "merge risk gate output field `{field}` must not be empty"
        )));
    }
    Ok(trimmed.to_owned())
}

/// Parse and validate untrusted JSON returned by the `merge_gate` agent.
pub fn parse_risk_gate_assessment(value: &Value) -> Result<RiskGateAssessment> {
    let raw: RawRiskGateAssessment = serde_json::from_value(value.clone()).map_err(|err| {
        OrderUpError::Config(format!("invalid merge risk gate JSON output: {err}"))
    })?;
    let summary = require_non_empty("summary", raw.summary)?;
    let how_to_revert = require_non_empty("how_to_revert", raw.how_to_revert)?;
    let breakdown = RiskBreakdown {
        impact: CriterionScore {
            rating: raw.impact.rating,
            rationale: require_non_empty("impact.rationale", raw.impact.rationale)?,
        },
        verification: CriterionScore {
            rating: raw.verification.rating,
            rationale: require_non_empty("verification.rationale", raw.verification.rationale)?,
        },
        alignment: CriterionScore {
            rating: raw.alignment.rating,
            rationale: require_non_empty("alignment.rationale", raw.alignment.rationale)?,
        },
        error_detection: CriterionScore {
            rating: raw.error_detection.rating,
            rationale: require_non_empty(
                "error_detection.rationale",
                raw.error_detection.rationale,
            )?,
        },
        rollback_cost: CriterionScore {
            rating: raw.rollback_cost.rating,
            rationale: require_non_empty("rollback_cost.rationale", raw.rollback_cost.rationale)?,
        },
    };
    let security_surface = if raw.security_surface_touched {
        let reason = require_non_empty(
            "security_surface_reason",
            raw.security_surface_reason.unwrap_or_default(),
        )?;
        let paths = raw
            .security_surface_paths
            .into_iter()
            .map(|p| p.trim().to_owned())
            .filter(|p| !p.is_empty())
            .collect();
        SecuritySurfaceFinding::Touched(SecuritySurfaceDetail { reason, paths })
    } else {
        SecuritySurfaceFinding::None
    };

    Ok(RiskGateAssessment {
        overall_risk: raw.overall_risk,
        summary,
        breakdown,
        security_surface,
        ui_verification: raw.ui_verification,
        how_to_revert,
    })
}

/// JSON Schema passed to the read-only `merge_gate` session.
pub fn risk_gate_output_schema() -> Value {
    let criterion = |enum_values: &[&str]| {
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["rating", "rationale"],
            "properties": {
                "rating": { "type": "string", "enum": enum_values },
                "rationale": { "type": "string", "minLength": 1 }
            }
        })
    };
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": [
            "overall_risk",
            "summary",
            "impact",
            "verification",
            "alignment",
            "error_detection",
            "rollback_cost",
            "security_surface_touched",
            "security_surface_reason",
            "security_surface_paths",
            "ui_verification",
            "how_to_revert"
        ],
        "properties": {
            "overall_risk": { "type": "string", "enum": ["low", "medium", "high"] },
            "summary": { "type": "string", "minLength": 1 },
            "impact": criterion(&["low", "medium", "high"]),
            "verification": criterion(&["strong", "decent", "weak", "missing"]),
            "alignment": criterion(&["good", "partial", "drift"]),
            "error_detection": criterion(&["strong", "adequate", "weak", "na"]),
            "rollback_cost": criterion(&["low", "medium", "high"]),
            "security_surface_touched": { "type": "boolean" },
            "security_surface_reason": { "type": ["string", "null"] },
            "security_surface_paths": {
                "type": "array",
                "items": { "type": "string" }
            },
            "ui_verification": { "type": "string", "enum": ["passed", "missing", "na"] },
            "how_to_revert": { "type": "string", "minLength": 1 }
        }
    })
}

/// Specific deterministic policy rule that prevented auto-merge eligibility.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "rule", rename_all = "snake_case")]
pub enum RiskGateBlockReason {
    RiskExceedsThreshold {
        effective_risk: RiskLevel,
        max_allowed: MaxAutoMergeRisk,
    },
    SecuritySurface {
        reason: String,
    },
    WeakVerification {
        rating: VerificationAdequacy,
    },
    AlignmentDrift,
    WeakErrorDetection,
    MissingUiVerification,
}

impl RiskGateBlockReason {
    fn describe(&self) -> String {
        match self {
            Self::RiskExceedsThreshold {
                effective_risk,
                max_allowed,
            } => format!(
                "effective risk `{}` exceeds auto-merge limit `{}`",
                effective_risk.as_str(),
                max_allowed.as_str()
            ),
            Self::SecuritySurface { reason } => format!("security surface touched ({reason})"),
            Self::WeakVerification { rating } => {
                format!("verification rated `{}`", rating.as_str())
            }
            Self::AlignmentDrift => "alignment rated `drift`".to_owned(),
            Self::WeakErrorDetection => "error detection rated `weak`".to_owned(),
            Self::MissingUiVerification => {
                "UI files changed without UI verification evidence".to_owned()
            }
        }
    }
}

/// Eligible verdict payload.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EligibleVerdict {
    pub effective_risk: RiskLevel,
}

/// Ineligible verdict payload.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IneligibleVerdict {
    pub effective_risk: RiskLevel,
    pub reasons: Vec<RiskGateBlockReason>,
}

impl IneligibleVerdict {
    fn summary_reason(&self) -> String {
        let joined = self
            .reasons
            .iter()
            .map(RiskGateBlockReason::describe)
            .collect::<Vec<_>>()
            .join("; ");
        format!(
            "Auto-merge skipped [risk_gate]: risk={} ({joined}).",
            self.effective_risk.as_str()
        )
    }
}

/// Deterministic policy decision computed by the controller over a parsed [`RiskGateAssessment`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RiskGateVerdict {
    Eligible(EligibleVerdict),
    Ineligible(IneligibleVerdict),
}

impl RiskGateVerdict {
    pub const fn is_eligible(&self) -> bool {
        matches!(self, Self::Eligible(_))
    }

    pub const fn effective_risk(&self) -> RiskLevel {
        match self {
            Self::Eligible(v) => v.effective_risk,
            Self::Ineligible(v) => v.effective_risk,
        }
    }

    pub fn decision_reason(&self) -> String {
        match self {
            Self::Eligible(v) => format!(
                "Risk gate eligible (effective risk: {}).",
                v.effective_risk.as_str()
            ),
            Self::Ineligible(v) => v.summary_reason(),
        }
    }
}

/// Fail-closed controller evaluation of a parsed [`RiskGateAssessment`].
///
/// The controller never blindly trusts `assessment.overall_risk`: `effective_risk` is
/// elevated to at least `max(overall_risk, impact, rollback_cost)` (and at least `Medium`
/// if a security surface was flagged), and every configured guardrail is enforced.
pub fn evaluate_risk_gate_policy(
    config: &MergeRiskGateConfig,
    assessment: &RiskGateAssessment,
    diff_touches_ui: bool,
    has_browser_verification: bool,
) -> RiskGateVerdict {
    let mut effective_risk = assessment
        .overall_risk
        .max(assessment.breakdown.impact.rating)
        .max(assessment.breakdown.rollback_cost.rating);

    let mut reasons = Vec::new();

    if config.block_security_surfaces {
        if let SecuritySurfaceFinding::Touched(detail) = &assessment.security_surface {
            effective_risk = effective_risk.max(RiskLevel::Medium);
            reasons.push(RiskGateBlockReason::SecuritySurface {
                reason: detail.reason.clone(),
            });
        }
    }

    if !config.max_auto_merge_risk.allows(effective_risk) {
        reasons.push(RiskGateBlockReason::RiskExceedsThreshold {
            effective_risk,
            max_allowed: config.max_auto_merge_risk,
        });
    }

    if !assessment.breakdown.verification.rating.is_acceptable() {
        reasons.push(RiskGateBlockReason::WeakVerification {
            rating: assessment.breakdown.verification.rating,
        });
    }

    if !assessment.breakdown.alignment.rating.is_acceptable() {
        reasons.push(RiskGateBlockReason::AlignmentDrift);
    }

    if !assessment.breakdown.error_detection.rating.is_acceptable() {
        reasons.push(RiskGateBlockReason::WeakErrorDetection);
    }

    if config.require_ui_verification {
        let missing_by_agent = assessment.ui_verification == UiVerificationStatus::Missing;
        let missing_by_diff = diff_touches_ui
            && !has_browser_verification
            && assessment.ui_verification != UiVerificationStatus::Passed;
        if missing_by_agent || missing_by_diff {
            reasons.push(RiskGateBlockReason::MissingUiVerification);
        }
    }

    if reasons.is_empty() {
        RiskGateVerdict::Eligible(EligibleVerdict { effective_risk })
    } else {
        RiskGateVerdict::Ineligible(IneligibleVerdict {
            effective_risk,
            reasons,
        })
    }
}

/// Render a concise, structured GitHub PR comment summarizing the merge risk gate verdict,
/// five-dimension breakdown, security surface note, and rollback steps.
pub fn render_risk_gate_comment(
    mode: RiskGateMode,
    verdict: &RiskGateVerdict,
    assessment: &RiskGateAssessment,
) -> String {
    let status_label = match (mode, verdict.is_eligible()) {
        (RiskGateMode::Observe, true) => "Observe-only: eligible",
        (RiskGateMode::Observe, false) => "Observe-only: ineligible",
        (RiskGateMode::Enforce, true) => "Eligible for auto-merge",
        (RiskGateMode::Enforce, false) => "Human merge required",
        (RiskGateMode::Off, _) => "Disabled",
    };
    let mut out = format!(
        "{RISK_GATE_COMMENT_MARKER}\n### Merge gate: {status_label} · Risk: {}\n\n{}\n",
        verdict.effective_risk().as_str(),
        assessment.summary
    );

    if let RiskGateVerdict::Ineligible(ineligible) = verdict {
        out.push_str("\n**Gate triggers:**\n");
        for reason in &ineligible.reasons {
            out.push_str(&format!("- {}\n", reason.describe()));
        }
    }

    let b = &assessment.breakdown;
    out.push_str(&format!(
        "\n**Risk breakdown:**\n\
         - **Impact:** `{}` — {}\n\
         - **Verification:** `{}` — {}\n\
         - **Alignment:** `{}` — {}\n\
         - **Error detection:** `{}` — {}\n\
         - **Rollback cost:** `{}` — {}\n",
        b.impact.rating.as_str(),
        b.impact.rationale,
        b.verification.rating.as_str(),
        b.verification.rationale,
        b.alignment.rating.as_str(),
        b.alignment.rationale,
        b.error_detection.rating.as_str(),
        b.error_detection.rationale,
        b.rollback_cost.rating.as_str(),
        b.rollback_cost.rationale,
    ));

    if let SecuritySurfaceFinding::Touched(detail) = &assessment.security_surface {
        if detail.paths.is_empty() {
            out.push_str(&format!("\n**Security surface:** {}\n", detail.reason));
        } else {
            out.push_str(&format!(
                "\n**Security surface:** {} (`{}`)\n",
                detail.reason,
                detail.paths.join("`, `")
            ));
        }
    }

    out.push_str(&format!(
        "\n**How to revert:** {}\n",
        assessment.how_to_revert
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn low_risk_json() -> Value {
        json!({
            "overall_risk": "low",
            "summary": "Small CSS spacing fix with verified build and browser check.",
            "impact": { "rating": "low", "rationale": "Single button margin tweak." },
            "verification": { "rating": "strong", "rationale": "Unit and browser checks passed." },
            "alignment": { "rating": "good", "rationale": "Matches ticket verbatim." },
            "error_detection": { "rating": "na", "rationale": "Pure style adjustment." },
            "rollback_cost": { "rating": "low", "rationale": "Single isolated commit." },
            "security_surface_touched": false,
            "security_surface_reason": null,
            "security_surface_paths": [],
            "ui_verification": "passed",
            "how_to_revert": "Revert the squash commit on main."
        })
    }

    #[test]
    fn config_defaults_to_off_and_validates_overrides() {
        let cfg = MergeRiskGateConfig::default();
        assert_eq!(cfg.mode, RiskGateMode::Off);
        assert!(!cfg.is_active());
        assert!(!cfg.is_enforcing());
        assert_eq!(cfg.max_auto_merge_risk, MaxAutoMergeRisk::Low);
        assert_eq!(cfg.effective_timeout(), DEFAULT_RISK_GATE_TIMEOUT);
        cfg.validate().unwrap();

        let partial = MergeRiskGateConfig {
            provider: Some("anthropic".into()),
            model: None,
            ..Default::default()
        };
        assert!(partial.validate().is_err());

        let bad_timeout = MergeRiskGateConfig {
            timeout: Some("2h".into()),
            ..Default::default()
        };
        assert!(bad_timeout.validate().is_err());

        let bad_glob = MergeRiskGateConfig {
            ui_path_patterns: vec!["../escape".into()],
            ..Default::default()
        };
        assert!(bad_glob.validate().is_err());
    }

    #[test]
    fn parser_rejects_empty_fields_and_missing_security_reason() {
        let mut missing_reason = low_risk_json();
        missing_reason["security_surface_touched"] = json!(true);
        assert!(parse_risk_gate_assessment(&missing_reason).is_err());

        let mut empty_revert = low_risk_json();
        empty_revert["how_to_revert"] = json!("   ");
        assert!(parse_risk_gate_assessment(&empty_revert).is_err());
    }

    #[test]
    fn policy_evaluator_enforces_all_guardrails_fail_closed() {
        let cfg = MergeRiskGateConfig {
            mode: RiskGateMode::Enforce,
            ..Default::default()
        };
        let low = parse_risk_gate_assessment(&low_risk_json()).unwrap();
        assert_eq!(
            evaluate_risk_gate_policy(&cfg, &low, true, true),
            RiskGateVerdict::Eligible(EligibleVerdict {
                effective_risk: RiskLevel::Low
            })
        );

        // Even if agent reports overall_risk=low, security surface elevates to medium and blocks.
        let mut sec_json = low_risk_json();
        sec_json["security_surface_touched"] = json!(true);
        sec_json["security_surface_reason"] =
            json!("Adds shared prompt fixtures under tasks/*.yaml");
        sec_json["security_surface_paths"] = json!(["benchmarks/tasks/case1.yaml"]);
        let sec = parse_risk_gate_assessment(&sec_json).unwrap();
        let verdict = evaluate_risk_gate_policy(&cfg, &sec, false, false);
        assert!(!verdict.is_eligible());
        assert_eq!(verdict.effective_risk(), RiskLevel::Medium);
        let comment = render_risk_gate_comment(RiskGateMode::Observe, &verdict, &sec);
        assert!(comment.contains(RISK_GATE_COMMENT_MARKER));
        assert!(comment.contains("Observe-only: ineligible · Risk: medium"));
        assert!(comment.contains("**How to revert:**"));

        // UI file touched without browser verification or passed UI check blocks.
        let mut ui_na = low_risk_json();
        ui_na["ui_verification"] = json!("na");
        let ui_assessment = parse_risk_gate_assessment(&ui_na).unwrap();
        let ui_verdict = evaluate_risk_gate_policy(&cfg, &ui_assessment, true, false);
        assert!(matches!(
            ui_verdict,
            RiskGateVerdict::Ineligible(IneligibleVerdict { ref reasons, .. })
                if reasons.contains(&RiskGateBlockReason::MissingUiVerification)
        ));

        // High rollback cost overrides overall_risk=low.
        let mut high_rb = low_risk_json();
        high_rb["rollback_cost"]["rating"] = json!("high");
        let rb_assessment = parse_risk_gate_assessment(&high_rb).unwrap();
        let rb_verdict = evaluate_risk_gate_policy(&cfg, &rb_assessment, false, false);
        assert!(!rb_verdict.is_eligible());
        assert_eq!(rb_verdict.effective_risk(), RiskLevel::High);

        // Weak verification blocks even when overall_risk=low.
        let mut weak_v = low_risk_json();
        weak_v["verification"]["rating"] = json!("weak");
        let weak_assessment = parse_risk_gate_assessment(&weak_v).unwrap();
        let weak_verdict = evaluate_risk_gate_policy(&cfg, &weak_assessment, false, false);
        assert!(matches!(
            weak_verdict,
            RiskGateVerdict::Ineligible(IneligibleVerdict { ref reasons, .. })
                if reasons.contains(&RiskGateBlockReason::WeakVerification {
                    rating: VerificationAdequacy::Weak
                })
        ));
    }
}
