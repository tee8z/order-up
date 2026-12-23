//! Non-blocking, sampled post-run quality scorers (LLM-as-a-judge) domain model (`LAB-114`).
//!
//! Distinct from blocking pre-PR Sous Chef review, post-run quality scorers evaluate
//! sampled completed and stopped runs asynchronously outside the merge path using
//! declarative rubrics with discrete scored labels (`0.0..=1.0`), `passing_score`
//! thresholds, and `sampling_rate` (`0..=100%`).
//!
//! ## Contract invariants
//! - **Stable sampling across retries**: sampling buckets hash `(target_id, run_id,
//!   scorer_id, scorer_version)` and deliberately exclude attempt/retry counts.
//! - **Idempotency**: persisted rows are uniquely keyed by `(target_id, run_id,
//!   attempt, role, source_event, scorer_id, scorer_version)`.
//! - **Explicit non-failure states**: `Invalid`, `Unavailable`, and `Skipped` remain
//!   strictly distinct from failing rubric grades (`Scored` with `passed == false`)
//!   and never inflate failure counts or block PR readiness.
//! - **Separate usage accounting**: judge token and reported USD usage are tracked
//!   separately from coding spend and missing prices are never fabricated.

#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::digest::repo_allowed;
use crate::{OrderUpError, Result};

/// Schema version for persisted post-run quality score records and summaries.
pub const QUALITY_SCORE_SCHEMA_VERSION: u32 = 1;

/// Default sampling rate percentage (`0..=100`) when a target opts into scorers.
pub const DEFAULT_SCORER_SAMPLING_RATE: u8 = 20;

/// Default per-target daily USD spend cap for post-run quality scorers.
pub const DEFAULT_SCORER_MAX_SPEND_USD_PER_DAY: f64 = 2.0;

/// Default maximum scored judge invocations per target per UTC day.
pub const DEFAULT_SCORER_MAX_RUNS_PER_DAY: u32 = 25;

/// Hard upper bound for `max_runs_per_day`.
pub const MAX_SCORER_RUNS_PER_DAY: u32 = 500;

/// Default timeout (seconds) for one read-only judge invocation.
pub const DEFAULT_SCORER_TIMEOUT_SECS: u64 = 90;

/// Minimum allowed timeout (seconds) for one read-only judge invocation.
pub const MIN_SCORER_TIMEOUT_SECS: u64 = 5;

/// Maximum allowed timeout (seconds) for one read-only judge invocation.
pub const MAX_SCORER_TIMEOUT_SECS: u64 = 600;

/// Default read-only session mode passed to Paseo for judge turns.
pub const DEFAULT_SCORER_JUDGE_MODE: &str = "read-only";

/// Strict allowlist of read-only Paseo session modes permitted for post-run quality scorers.
pub const ALLOWED_READ_ONLY_JUDGE_MODES: &[&str] = &["read-only", "plan"];

/// Default enforceable per-turn USD reservation used to bound spend under `max_spend_usd_per_day`.
pub const DEFAULT_SCORER_MAX_COST_PER_TURN_USD: f64 = 0.25;

/// Returns `true` iff `mode` is an explicitly allowlisted canonical read-only mode.
pub fn is_allowed_read_only_judge_mode(mode: &str) -> bool {
    ALLOWED_READ_ONLY_JUDGE_MODES.contains(&mode)
}

/// Parsed forge authority (`host[:port]`) and `<owner>/<repo>` identity extracted from a PR/MR URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrUrlIdentity {
    pub authority: String,
    pub repository: String,
}

/// Extracts the normalized lowercase forge authority (`host[:port]`), `<owner>/<repo>`
/// repository slug, and scheme-/route-spelling-independent canonical PR/MR identity key
/// (`<authority>/<owner>/<repo>/<pull|mr>/<n>`) from a forge PR/MR URL.
/// Rejects embedded NULs, userinfo (`@`), empty/malformed authorities, and non-PR routes.
pub fn extract_pr_url_canonical(raw: &str) -> Option<(PrUrlIdentity, String)> {
    if raw.contains('\0') {
        return None;
    }
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))?;
    let before_qf = without_scheme.split(['?', '#']).next()?;
    let (host, path) = before_qf.split_once('/')?;
    if host.is_empty()
        || host.contains('@')
        || host
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return None;
    }
    let valid_part = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    };
    let mut segs = path.split('/');
    let owner = segs.next()?;
    let name = segs.next()?;
    if owner.is_empty() || name.is_empty() || !valid_part(owner) || !valid_part(name) {
        return None;
    }
    let (kind, num) = match segs.next()? {
        "pull" | "pulls" => ("pull", segs.next()?),
        "-" => {
            if segs.next()? != "merge_requests" {
                return None;
            }
            ("mr", segs.next()?)
        }
        _ => return None,
    };
    if num.is_empty() || num.starts_with('0') || !num.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let authority = host.to_ascii_lowercase();
    let repository = format!(
        "{}/{}",
        owner.to_ascii_lowercase(),
        name.to_ascii_lowercase()
    );
    let canonical = format!("{authority}/{repository}/{kind}/{num}");
    Some((
        PrUrlIdentity {
            authority,
            repository,
        },
        canonical,
    ))
}

/// Extracts the normalized lowercase forge authority (`host[:port]`) and `<owner>/<repo>`
/// repository slug from a forge PR/MR URL (`https://<host>/<owner>/<repo>/pull/<n>`,
/// `/pulls/<n>`, or `/-/merge_requests/<n>`). Rejects embedded NULs, userinfo (`@`),
/// empty/malformed authorities, and non-PR routes.
pub fn extract_pr_url_identity(raw: &str) -> Option<PrUrlIdentity> {
    extract_pr_url_canonical(raw).map(|(ident, _)| ident)
}

/// Extracts the normalized lowercase `<owner>/<repo>` repository slug from a forge
/// PR/MR URL (`https://<host>/<owner>/<repo>/pull/<n>`, `/pulls/<n>`, or
/// `/-/merge_requests/<n>`). Returns `None` if the URL cannot be parsed cleanly.
pub fn extract_pr_url_repository(raw: &str) -> Option<String> {
    extract_pr_url_identity(raw).map(|ident| ident.repository)
}

/// Extracts the trusted lowercase forge authority (`host[:port]`) from a configured Git
/// remote URL (`https://`, `http://`, `ssh://`, or SCP-style `user@host:owner/repo.git`).
/// Returns `None` for local filesystem paths, `file://` URLs, non-default SSH ports, or
/// unparseable remotes so callers fail closed and require durable run provenance.
pub fn extract_remote_forge_authority(raw: &str) -> Option<String> {
    if raw.contains('\0') {
        return None;
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let clean_host = |authority: &str, allow_port: bool| -> Option<String> {
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        if host.is_empty()
            || host.contains('@')
            || host
                .bytes()
                .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return None;
        }
        if !allow_port && host.contains(':') {
            // Allow stripping default SSH port `:22` only; fail closed on custom SSH ports
            // since web PR URLs do not share an arbitrary SSH port.
            if let Some(stripped) = host.strip_suffix(":22") {
                if stripped.is_empty() || stripped.contains(':') {
                    return None;
                }
                return Some(stripped.to_ascii_lowercase());
            }
            return None;
        }
        Some(host.to_ascii_lowercase())
    };
    if let Some(rest) = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
    {
        let before_qf = rest.split(['?', '#']).next()?;
        let (authority, _path) = before_qf.split_once('/')?;
        return clean_host(authority, true);
    }
    if let Some(rest) = trimmed.strip_prefix("ssh://") {
        let before_qf = rest.split(['?', '#']).next()?;
        let (authority, _path) = before_qf.split_once('/')?;
        return clean_host(authority, false);
    }
    if trimmed.contains("://") || trimmed.starts_with('/') || trimmed.starts_with('.') {
        return None;
    }
    if let Some((lhs, path)) = trimmed.split_once(':') {
        if !lhs.is_empty() && !lhs.contains('/') && !path.is_empty() {
            return clean_host(lhs, false);
        }
    }
    None
}

/// Maximum number of declarative rubrics per target.
pub const MAX_SCORER_RUBRICS: usize = 16;

/// Maximum number of discrete labels per rubric.
pub const MAX_RUBRIC_LABELS: usize = 12;

/// Maximum retained length (characters) of a sanitized judge reason.
pub const MAX_SCORE_REASON_CHARS: usize = 512;

/// Maximum retained safe evidence references per score record.
pub const MAX_SCORE_EVIDENCE_REFS: usize = 16;

/// Maximum length of an individual evidence reference field.
pub const MAX_EVIDENCE_FIELD_CHARS: usize = 160;

/// Default lookback window (days) when summarizing quality scores.
pub const DEFAULT_QUALITY_SCORE_WINDOW_DAYS: u32 = 30;

const fn default_scorers_enabled() -> bool {
    false
}

const fn default_sampling_rate() -> u8 {
    DEFAULT_SCORER_SAMPLING_RATE
}

const fn default_max_cost_per_turn_usd() -> f64 {
    DEFAULT_SCORER_MAX_COST_PER_TURN_USD
}

const fn default_max_runs_per_day() -> u32 {
    DEFAULT_SCORER_MAX_RUNS_PER_DAY
}

const fn default_timeout_secs() -> u64 {
    DEFAULT_SCORER_TIMEOUT_SECS
}

fn default_judge_mode() -> String {
    DEFAULT_SCORER_JUDGE_MODE.to_owned()
}

const fn default_true() -> bool {
    true
}

const fn default_passing_score() -> f64 {
    0.7
}

fn default_rubric_version() -> String {
    "v1".to_owned()
}

/// One discrete scored label in a declarative post-run quality rubric (`0.0..=1.0`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScorerLabel {
    pub label: String,
    pub score: f64,
    #[serde(default)]
    pub description: String,
}

impl ScorerLabel {
    pub fn validate(&self, rubric_id: &str) -> Result<()> {
        let label = self.label.as_str();
        if label != label.trim()
            || label.is_empty()
            || label.len() > 48
            || !label
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        {
            return Err(OrderUpError::Config(format!(
                "scorers rubric `{rubric_id}` label `{}` must be 1..=48 canonical lowercase ASCII [a-z0-9_-] chars without surrounding whitespace",
                self.label
            )));
        }
        if !self.score.is_finite() || !(0.0..=1.0).contains(&self.score) {
            return Err(OrderUpError::Config(format!(
                "scorers rubric `{rubric_id}` label `{label}` score must be finite in 0.0..=1.0"
            )));
        }
        Ok(())
    }
}

/// Declarative post-run quality rubric with discrete scored labels (`0.0..=1.0`),
/// a `passing_score` threshold, and optional per-rubric `sampling_rate` override.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualityScorerRubric {
    pub id: String,
    #[serde(default = "default_rubric_version")]
    pub version: String,
    pub description: String,
    #[serde(default = "default_passing_score")]
    pub passing_score: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampling_rate: Option<u8>,
    #[serde(default = "default_true")]
    pub include_failed_runs: bool,
    pub labels: Vec<ScorerLabel>,
}

impl QualityScorerRubric {
    /// Returns the effective sampling rate (`0..=100`) for this rubric, falling back
    /// to the target's default `sampling_rate`.
    pub fn effective_sampling_rate(&self, target_default: u8) -> u8 {
        self.sampling_rate.unwrap_or(target_default)
    }

    /// Looks up a declared discrete label (case-insensitive ASCII trim) and returns
    /// its canonical label and configured `0.0..=1.0` score.
    pub fn lookup_label(&self, raw: &str) -> Option<(&str, f64)> {
        let needle = raw.trim();
        self.labels
            .iter()
            .find(|entry| entry.label.eq_ignore_ascii_case(needle))
            .map(|entry| (entry.label.as_str(), entry.score))
    }

    /// Looks up a declared discrete label using exact JSON Schema enum equality
    /// (no whitespace trimming or case folding).
    pub fn lookup_label_exact(&self, raw: &str) -> Option<(&str, f64)> {
        self.labels
            .iter()
            .find(|entry| entry.label == raw)
            .map(|entry| (entry.label.as_str(), entry.score))
    }

    pub fn validate(&self) -> Result<()> {
        validate_slug(&self.id, "rubric.id")?;
        validate_slug(&self.version, "rubric.version")?;
        if self.description.trim().is_empty() {
            return Err(OrderUpError::Config(format!(
                "scorers rubric `{}` description must not be empty",
                self.id
            )));
        }
        if !self.passing_score.is_finite() || !(0.0..=1.0).contains(&self.passing_score) {
            return Err(OrderUpError::Config(format!(
                "scorers rubric `{}` passing_score must be finite in 0.0..=1.0",
                self.id
            )));
        }
        if let Some(rate) = self.sampling_rate {
            if rate > 100 {
                return Err(OrderUpError::Config(format!(
                    "scorers rubric `{}` sampling_rate must be in 0..=100",
                    self.id
                )));
            }
        }
        if self.labels.is_empty() || self.labels.len() > MAX_RUBRIC_LABELS {
            return Err(OrderUpError::Config(format!(
                "scorers rubric `{}` must declare 1..={MAX_RUBRIC_LABELS} labels",
                self.id
            )));
        }
        let mut seen = BTreeSet::new();
        let mut any_passing = false;
        for entry in &self.labels {
            entry.validate(&self.id)?;
            let key = entry.label.trim().to_ascii_lowercase();
            if !seen.insert(key) {
                return Err(OrderUpError::Config(format!(
                    "scorers rubric `{}` contains duplicate label `{}`",
                    self.id, entry.label
                )));
            }
            if entry.score >= self.passing_score {
                any_passing = true;
            }
        }
        if !any_passing {
            return Err(OrderUpError::Config(format!(
                "scorers rubric `{}` has no label meeting passing_score {}",
                self.id, self.passing_score
            )));
        }
        Ok(())
    }
}

fn default_five_band_labels() -> Vec<ScorerLabel> {
    vec![
        ScorerLabel {
            label: "excellent".to_owned(),
            score: 1.0,
            description: "Minimal, focused, well-verified execution with no avoidable churn."
                .to_owned(),
        },
        ScorerLabel {
            label: "good".to_owned(),
            score: 0.75,
            description: "Solid execution with only minor, bounded inefficiencies.".to_owned(),
        },
        ScorerLabel {
            label: "mixed".to_owned(),
            score: 0.5,
            description: "Noticeable churn, scope drift, or avoidable gaps.".to_owned(),
        },
        ScorerLabel {
            label: "poor".to_owned(),
            score: 0.25,
            description: "Substantial unnecessary diff, weak tests, or avoidable escalation."
                .to_owned(),
        },
        ScorerLabel {
            label: "failing".to_owned(),
            score: 0.0,
            description: "Severe violation of rubric expectations.".to_owned(),
        },
    ]
}

/// Built-in Phase 2 default rubrics covering efficiency, test quality, and prompt adherence.
pub fn default_quality_rubrics() -> Vec<QualityScorerRubric> {
    vec![
        QualityScorerRubric {
            id: "efficiency".to_owned(),
            version: "v1".to_owned(),
            description: "Grade diff minimality, attempt/rework proportionality, and avoidance of unnecessary escalations.".to_owned(),
            passing_score: 0.7,
            sampling_rate: None,
            include_failed_runs: true,
            labels: default_five_band_labels(),
        },
        QualityScorerRubric {
            id: "test_quality".to_owned(),
            version: "v1".to_owned(),
            description: "Grade whether verification and regression tests cover the changed behavior deterministically without brittle or tautological checks.".to_owned(),
            passing_score: 0.7,
            sampling_rate: None,
            include_failed_runs: true,
            labels: default_five_band_labels(),
        },
        QualityScorerRubric {
            id: "prompt_adherence".to_owned(),
            version: "v1".to_owned(),
            description: "Grade adherence to task scope, instructions, and whether any NEEDS_OWNER escalation was genuinely required.".to_owned(),
            passing_score: 0.7,
            sampling_rate: None,
            include_failed_runs: true,
            labels: default_five_band_labels(),
        },
    ]
}

/// Per-target non-blocking post-run quality scorer configuration (`[targets.<id>.scorers]`).
///
/// Disabled by default so targets opt in explicitly for shadow scoring with a spend cap.
/// Changing this configuration never alters `TargetProfile::verification_digest()`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetScorersConfig {
    #[serde(default = "default_scorers_enabled")]
    pub enabled: bool,
    #[serde(default = "default_sampling_rate")]
    pub sampling_rate: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge_model: Option<String>,
    #[serde(default = "default_judge_mode")]
    pub judge_mode: String,
    /// Explicitly opt into running without a hard daily USD spend cap (bounded only by
    /// `max_runs_per_day`) when the execution backend cannot enforce per-turn USD ceilings
    /// (such as local Paseo CLI). Defaults to `false` (fail-closed USD cap).
    #[serde(default)]
    pub allow_uncapped_spend: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_spend_usd_per_day: Option<f64>,
    #[serde(default = "default_max_cost_per_turn_usd")]
    pub max_cost_per_turn_usd: f64,
    #[serde(default = "default_max_runs_per_day")]
    pub max_runs_per_day: u32,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default)]
    pub rubrics: Vec<QualityScorerRubric>,
}

impl Default for TargetScorersConfig {
    fn default() -> Self {
        Self {
            enabled: default_scorers_enabled(),
            sampling_rate: default_sampling_rate(),
            judge_provider: None,
            judge_model: None,
            judge_mode: default_judge_mode(),
            allow_uncapped_spend: false,
            max_spend_usd_per_day: None,
            max_cost_per_turn_usd: default_max_cost_per_turn_usd(),
            max_runs_per_day: default_max_runs_per_day(),
            timeout_secs: default_timeout_secs(),
            rubrics: Vec::new(),
        }
    }
}

impl TargetScorersConfig {
    /// Returns the effective daily USD spend cap, or `None` when `allow_uncapped_spend` is
    /// explicitly enabled (bounded by `max_runs_per_day`). When neither field is set in TOML,
    /// defaults to `Some(DEFAULT_SCORER_MAX_SPEND_USD_PER_DAY)` so capped dispatch fails closed.
    pub fn effective_max_spend_usd_per_day(&self) -> Option<f64> {
        if self.allow_uncapped_spend {
            None
        } else {
            Some(
                self.max_spend_usd_per_day
                    .unwrap_or(DEFAULT_SCORER_MAX_SPEND_USD_PER_DAY),
            )
        }
    }

    /// Returns the configured rubrics, or [`default_quality_rubrics`] when omitted.
    pub fn effective_rubrics(&self) -> Vec<QualityScorerRubric> {
        if self.rubrics.is_empty() {
            default_quality_rubrics()
        } else {
            self.rubrics.clone()
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.sampling_rate > 100 {
            return Err(OrderUpError::Config(
                "scorers.sampling_rate must be between 0 and 100".to_owned(),
            ));
        }
        if !is_allowed_read_only_judge_mode(&self.judge_mode) {
            return Err(OrderUpError::Config(format!(
                "scorers.judge_mode `{}` is not permitted; must be one of {:?}",
                self.judge_mode, ALLOWED_READ_ONLY_JUDGE_MODES
            )));
        }
        if !self.max_cost_per_turn_usd.is_finite() || self.max_cost_per_turn_usd <= 0.0 {
            return Err(OrderUpError::Config(
                "scorers.max_cost_per_turn_usd must be finite and > 0.0".to_owned(),
            ));
        }
        if self.allow_uncapped_spend && self.max_spend_usd_per_day.is_some() {
            return Err(OrderUpError::Config(
                "scorers.allow_uncapped_spend = true cannot be combined with scorers.max_spend_usd_per_day"
                    .to_owned(),
            ));
        }
        if let Some(cap) = self.max_spend_usd_per_day {
            if !cap.is_finite() || cap < 0.0 {
                return Err(OrderUpError::Config(
                    "scorers.max_spend_usd_per_day must be finite and >= 0.0".to_owned(),
                ));
            }
        }
        if !(1..=MAX_SCORER_RUNS_PER_DAY).contains(&self.max_runs_per_day) {
            return Err(OrderUpError::Config(format!(
                "scorers.max_runs_per_day must be between 1 and {MAX_SCORER_RUNS_PER_DAY}"
            )));
        }
        if !(MIN_SCORER_TIMEOUT_SECS..=MAX_SCORER_TIMEOUT_SECS).contains(&self.timeout_secs) {
            return Err(OrderUpError::Config(format!(
                "scorers.timeout_secs must be between {MIN_SCORER_TIMEOUT_SECS} and {MAX_SCORER_TIMEOUT_SECS}"
            )));
        }
        if self.rubrics.len() > MAX_SCORER_RUBRICS {
            return Err(OrderUpError::Config(format!(
                "scorers.rubrics may declare at most {MAX_SCORER_RUBRICS} rubrics"
            )));
        }
        let mut seen = BTreeSet::new();
        for rubric in &self.rubrics {
            rubric.validate()?;
            let key = (rubric.id.clone(), rubric.version.clone());
            if !seen.insert(key) {
                return Err(OrderUpError::Config(format!(
                    "scorers.rubrics contains duplicate ({}, {})",
                    rubric.id, rubric.version
                )));
            }
        }
        Ok(())
    }
}

fn validate_slug(raw: &str, field: &str) -> Result<()> {
    if raw != raw.trim()
        || raw.is_empty()
        || raw.len() > 64
        || !raw
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
    {
        return Err(OrderUpError::Config(format!(
            "scorers {field} `{raw}` must be 1..=64 canonical lowercase ASCII [a-z0-9_-] chars without surrounding whitespace"
        )));
    }
    Ok(())
}

/// Deterministic sampling bucket in `0..100` derived from `(target_id, run_id,
/// scorer_id, scorer_version)`.
///
/// Attempt and retry counts are intentionally excluded so sampling decisions stay
/// stable across retries and controller restarts.
pub fn sampling_bucket(target_id: &str, run_id: &str, scorer_id: &str, scorer_version: &str) -> u8 {
    let mut hasher = Sha256::new();
    hasher.update(b"order-up:post-run-scorer:v1\0");
    hasher.update(target_id.trim().as_bytes());
    hasher.update(b"\0");
    hasher.update(run_id.trim().as_bytes());
    hasher.update(b"\0");
    hasher.update(scorer_id.trim().as_bytes());
    hasher.update(b"\0");
    hasher.update(scorer_version.trim().as_bytes());
    let digest = hasher.finalize();
    let sample = u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ]);
    (sample % 100) as u8
}

/// Returns `true` when `(target_id, run_id, scorer_id, scorer_version)` is selected
/// under `sampling_rate` (`0..=100%`).
pub fn should_sample_run(
    target_id: &str,
    run_id: &str,
    scorer_id: &str,
    scorer_version: &str,
    sampling_rate: u8,
) -> bool {
    if sampling_rate == 0 {
        return false;
    }
    if sampling_rate >= 100 {
        return true;
    }
    sampling_bucket(target_id, run_id, scorer_id, scorer_version) < sampling_rate
}

/// Outcome status of one post-run quality scorer evaluation.
///
/// `Invalid`, `Unavailable`, and `Skipped` are strictly distinct from failing rubric
/// grades (`Scored` with `passed == Some(false)`) and never count as run failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QualityScoreStatus {
    Scored,
    Skipped,
    Invalid,
    Unavailable,
}

impl QualityScoreStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Scored => "scored",
            Self::Skipped => "skipped",
            Self::Invalid => "invalid",
            Self::Unavailable => "unavailable",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "scored" => Some(Self::Scored),
            "skipped" => Some(Self::Skipped),
            "invalid" => Some(Self::Invalid),
            "unavailable" => Some(Self::Unavailable),
            _ => None,
        }
    }
}

/// Availability state of the evidence bundle supplied to a post-run quality scorer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceState {
    Complete,
    Partial,
    Missing,
}

impl EvidenceState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Partial => "partial",
            Self::Missing => "missing",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "complete" => Some(Self::Complete),
            "partial" => Some(Self::Partial),
            "missing" => Some(Self::Missing),
            _ => None,
        }
    }
}

/// Safe, sanitized reference connecting a quality score back to its source run,
/// attempt, role, scoped turn, or trace artifact (never raw private transcripts).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QualityEvidenceRef {
    pub kind: String,
    pub ref_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl QualityEvidenceRef {
    /// Returns a sanitized, bounded copy, or `None` if `kind` or `ref_id` is empty.
    pub fn sanitized(&self) -> Option<Self> {
        let kind = sanitize_bounded(&self.kind, 48);
        let ref_id = sanitize_bounded(&self.ref_id, MAX_EVIDENCE_FIELD_CHARS);
        if kind.is_empty() || ref_id.is_empty() {
            return None;
        }
        Some(Self {
            kind,
            ref_id,
            attempt: self.attempt.filter(|a| *a >= 0),
            role: self
                .role
                .as_deref()
                .map(|s| sanitize_bounded(s, 48))
                .filter(|s| !s.is_empty()),
            turn_id: self
                .turn_id
                .as_deref()
                .map(|s| sanitize_bounded(s, MAX_EVIDENCE_FIELD_CHARS))
                .filter(|s| !s.is_empty()),
            note: self
                .note
                .as_deref()
                .map(|s| sanitize_bounded(s, MAX_EVIDENCE_FIELD_CHARS))
                .filter(|s| !s.is_empty()),
        })
    }
}

/// Strips ASCII control characters (normalizing newlines/tabs to spaces) and bounds
/// length to `max_chars` Unicode scalar values.
pub fn sanitize_bounded(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut prev_space = false;
    let mut count = 0usize;
    for ch in raw.trim().chars() {
        let mapped = if ch.is_control() {
            if ch == '\n' || ch == '\r' || ch == '\t' {
                ' '
            } else {
                continue;
            }
        } else {
            ch
        };
        if mapped == ' ' {
            if prev_space || out.is_empty() {
                continue;
            }
            prev_space = true;
        } else {
            prev_space = false;
        }
        if count >= max_chars {
            break;
        }
        out.push(mapped);
        count += 1;
    }
    while out.ends_with(' ') {
        out.pop();
    }
    out
}

/// Validated result of parsing an untrusted judge JSON payload against a [`QualityScorerRubric`].
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedJudgeVerdict {
    Scored(ScoredJudgeVerdict),
    Invalid(InvalidJudgeVerdict),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScoredJudgeVerdict {
    pub label: String,
    pub score: f64,
    pub passed: bool,
    pub reason: Option<String>,
    pub evidence_refs: Vec<QualityEvidenceRef>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InvalidJudgeVerdict {
    pub reason: String,
}

/// Validates an untrusted structured JSON response from a post-run judge against
/// the declared [`QualityScorerRubric`] and strict local output schema.
///
/// Expected schema (`additionalProperties: false`):
/// `{ "label": "<declared label>", "score": <optional matching f64|null>, "reason": "<non-empty bounded string>", "evidence_refs": <optional array of strict QualityEvidenceRef objects> }`
pub fn parse_judge_response(rubric: &QualityScorerRubric, payload: &Value) -> ParsedJudgeVerdict {
    let Some(obj) = payload.as_object() else {
        return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
            reason: "judge response must be a JSON object".to_owned(),
        });
    };
    for key in obj.keys() {
        if !matches!(key.as_str(), "label" | "score" | "reason" | "evidence_refs") {
            let clipped = sanitize_bounded(key, 48);
            return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                reason: format!("judge response contains unexpected property `{clipped}`"),
            });
        }
    }
    let Some(raw_label) = obj.get("label").and_then(Value::as_str) else {
        return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
            reason: "judge response missing string `label` field".to_owned(),
        });
    };
    let Some((canonical_label, rubric_score)) = rubric.lookup_label_exact(raw_label) else {
        let clipped = sanitize_bounded(raw_label, 64);
        return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
            reason: format!("judge returned undeclared or non-canonical label `{clipped}`"),
        });
    };
    if let Some(raw_score_val) = obj.get("score") {
        if !raw_score_val.is_null() {
            let Some(reported_score) = raw_score_val.as_f64() else {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: "judge `score` field must be numeric when present".to_owned(),
                });
            };
            if !reported_score.is_finite() || !(0.0..=1.0).contains(&reported_score) {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: "judge `score` field out of 0.0..=1.0 bounds".to_owned(),
                });
            }
            if (reported_score - rubric_score).abs() > 1e-6 {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: format!(
                        "judge score {reported_score} disagrees with rubric score {rubric_score} for label `{canonical_label}`"
                    ),
                });
            }
        }
    }
    let Some(raw_reason) = obj.get("reason").and_then(Value::as_str) else {
        return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
            reason: "judge response missing required string `reason` field".to_owned(),
        });
    };
    if raw_reason.chars().count() > MAX_SCORE_REASON_CHARS {
        return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
            reason: format!("judge `reason` exceeds maxLength ({MAX_SCORE_REASON_CHARS} chars)"),
        });
    }
    let clean_reason = sanitize_bounded(raw_reason, MAX_SCORE_REASON_CHARS);
    if clean_reason.is_empty() {
        return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
            reason: "judge `reason` field must be non-empty".to_owned(),
        });
    }

    let mut evidence_refs = Vec::new();
    if let Some(ev_val) = obj.get("evidence_refs") {
        let Some(arr) = ev_val.as_array() else {
            return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                reason: "judge `evidence_refs` field must be an array when present".to_owned(),
            });
        };
        if arr.len() > MAX_SCORE_EVIDENCE_REFS {
            return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                reason: format!(
                    "judge `evidence_refs` exceeds maxItems ({MAX_SCORE_EVIDENCE_REFS})"
                ),
            });
        }
        for item in arr {
            let Some(item_obj) = item.as_object() else {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: "judge `evidence_refs` item must be an object".to_owned(),
                });
            };
            for k in item_obj.keys() {
                if !matches!(
                    k.as_str(),
                    "kind" | "ref_id" | "attempt" | "role" | "turn_id" | "note"
                ) {
                    let clipped = sanitize_bounded(k, 48);
                    return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                        reason: format!(
                            "judge `evidence_refs` item has unexpected property `{clipped}`"
                        ),
                    });
                }
            }
            let Some(raw_kind) = item_obj.get("kind").and_then(Value::as_str) else {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: "judge `evidence_refs` item missing string `kind`".to_owned(),
                });
            };
            if raw_kind.is_empty() || raw_kind.chars().count() > 48 {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: "judge `evidence_refs.kind` must be 1..=48 chars".to_owned(),
                });
            }
            let Some(raw_ref_id) = item_obj.get("ref_id").and_then(Value::as_str) else {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: "judge `evidence_refs` item missing string `ref_id`".to_owned(),
                });
            };
            if raw_ref_id.is_empty() || raw_ref_id.chars().count() > MAX_EVIDENCE_FIELD_CHARS {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: format!(
                        "judge `evidence_refs.ref_id` must be 1..={MAX_EVIDENCE_FIELD_CHARS} chars"
                    ),
                });
            }
            if let Some(role_val) = item_obj.get("role") {
                if !role_val.is_null() {
                    let Some(s) = role_val.as_str() else {
                        return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                            reason: "judge `evidence_refs.role` must be string or null".to_owned(),
                        });
                    };
                    if s.chars().count() > 48 {
                        return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                            reason: "judge `evidence_refs.role` exceeds maxLength (48)".to_owned(),
                        });
                    }
                }
            }
            for field in ["turn_id", "note"] {
                if let Some(val) = item_obj.get(field) {
                    if !val.is_null() {
                        let Some(s) = val.as_str() else {
                            return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                                reason: format!(
                                    "judge `evidence_refs.{field}` must be string or null"
                                ),
                            });
                        };
                        if s.chars().count() > MAX_EVIDENCE_FIELD_CHARS {
                            return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                                reason: format!(
                                    "judge `evidence_refs.{field}` exceeds maxLength ({MAX_EVIDENCE_FIELD_CHARS})"
                                ),
                            });
                        }
                    }
                }
            }
            let Ok(parsed) = serde_json::from_value::<QualityEvidenceRef>(item.clone()) else {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: "judge `evidence_refs` item failed schema validation".to_owned(),
                });
            };
            let Some(clean) = parsed.sanitized() else {
                return ParsedJudgeVerdict::Invalid(InvalidJudgeVerdict {
                    reason: "judge `evidence_refs` item requires non-empty `kind` and `ref_id`"
                        .to_owned(),
                });
            };
            evidence_refs.push(clean);
        }
    }

    ParsedJudgeVerdict::Scored(ScoredJudgeVerdict {
        label: canonical_label.to_owned(),
        score: rubric_score,
        passed: rubric_score >= rubric.passing_score,
        reason: Some(clean_reason),
        evidence_refs,
    })
}

/// Separate usage telemetry for one post-run quality scorer judge call.
/// Missing values stay `None` — prices are never invented.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct JudgeUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

/// Resolves an optional caller `repos` allowlist into exact lowercase
/// `(repository, forge_authority)` pairs using the active [`crate::config::ProjectRegistry`].
///
/// - `None` preserves the unscoped owner view.
/// - `Some(empty)` fails closed (`Some(empty)`).
/// - An explicit forge-qualified grant (`<authority>/<owner>/<repo>`, e.g.
///   `gitlab.example.com/acme/beta`) resolves directly to `(owner/repo, authority)`.
/// - A bare `<owner>/<repo>` slug resolves ONLY when the active registry maps that slug
///   to a single unambiguous forge authority; unmapped or multi-forge ambiguous slugs
///   fail closed (omitted from the returned allowlist).
pub fn resolve_scoped_repository_identities(
    registry: &crate::config::ProjectRegistry,
    allowed_repos: Option<&std::collections::BTreeSet<String>>,
) -> Option<std::collections::BTreeSet<(String, String)>> {
    let raw_repos = allowed_repos?;
    let mut slug_authorities: BTreeMap<String, std::collections::BTreeSet<String>> =
        BTreeMap::new();
    for profile in registry.targets.values() {
        let repo_lc = profile.repository.trim().to_ascii_lowercase();
        if repo_lc.is_empty() {
            continue;
        }
        let auth_lc = profile
            .trusted_forge_authority()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        slug_authorities.entry(repo_lc).or_default().insert(auth_lc);
    }

    let valid_part = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    };

    let mut resolved = std::collections::BTreeSet::new();
    for raw in raw_repos {
        let entry = raw.trim().to_ascii_lowercase();
        if entry.is_empty() || entry.contains('\0') {
            continue;
        }
        let parts: Vec<&str> = entry.split('/').collect();
        match parts.as_slice() {
            [auth, owner, repo]
                if !auth.is_empty()
                    && !auth.contains('@')
                    && !auth
                        .bytes()
                        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
                    && valid_part(owner)
                    && valid_part(repo) =>
            {
                resolved.insert((format!("{owner}/{repo}"), (*auth).to_owned()));
            }
            [owner, repo] if valid_part(owner) && valid_part(repo) => {
                let slug = format!("{owner}/{repo}");
                if let Some(auths) = slug_authorities.get(&slug) {
                    if auths.len() == 1 {
                        if let Some(only_auth) = auths.iter().next() {
                            resolved.insert((slug, only_auth.clone()));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    Some(resolved)
}

/// Resolves a single run's verified lowercase `(repository, forge_authority)` identity
/// from creation-time `run_provenance` and/or its historical `pr_url` without falling
/// back to the target's *current* mapping.
///
/// - When `provenance` (`run_provenance`) is present, uses `(repo, forge_authority)`. If
///   `forge_authority` is non-empty (web forge) and `pr_url` is also non-empty, requires
///   `extract_pr_url_identity(pr_url)` to agree on both repository and authority.
/// - When `provenance` is absent (e.g. legacy pre-0031 run), falls back to
///   `extract_pr_url_identity(pr_url)` if `pr_url` is a valid forge PR/MR URL.
/// - Returns `None` when neither source establishes a consistent identity (failing closed
///   so scoped reports exclude ambiguous or unprovenanced historical runs).
pub fn resolve_run_scoped_identity(
    provenance: Option<&(String, String)>,
    pr_url: Option<&str>,
) -> Option<(String, String)> {
    let pr_ident = pr_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(extract_pr_url_identity);

    if let Some((prov_repo, prov_auth)) = provenance {
        let repo_lc = prov_repo.trim().to_ascii_lowercase();
        if repo_lc.is_empty() {
            return None;
        }
        let auth_lc = prov_auth.trim().to_ascii_lowercase();
        if !auth_lc.is_empty() {
            if let Some(maybe_ident) = pr_ident {
                let ident = maybe_ident?;
                if ident.repository != repo_lc || ident.authority != auth_lc {
                    return None;
                }
            }
        }
        return Some((repo_lc, auth_lc));
    }

    let ident = pr_ident??;
    Some((ident.repository, ident.authority))
}

/// Persisted post-run quality score row shared across local SQLite, HTTP APIs,
/// and external read-only judge transports (e.g. Ghost Kitchen).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QualityScoreRecord {
    pub id: String,
    pub target_id: String,
    pub repository: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub forge_authority: String,
    pub run_id: String,
    pub attempt: i64,
    pub role: String,
    pub source_event: String,
    pub scorer_id: String,
    pub scorer_version: String,
    pub status: QualityScoreStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    pub passing_score: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub evidence_state: EvidenceState,
    #[serde(default)]
    pub evidence_refs: Vec<QualityEvidenceRef>,
    pub run_stage: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coder_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coder_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_revision: Option<String>,
    #[serde(default)]
    pub judge_usage: JudgeUsage,
    pub created_at: String,
}

/// Write request for persisting one post-run quality score row idempotently.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordQualityScoreRequest {
    pub id: String,
    pub target_id: String,
    pub repository: String,
    #[serde(default)]
    pub forge_authority: String,
    pub run_id: String,
    pub attempt: i64,
    pub role: String,
    pub source_event: String,
    pub scorer_id: String,
    pub scorer_version: String,
    pub status: QualityScoreStatus,
    pub label: Option<String>,
    pub score: Option<f64>,
    pub passing_score: f64,
    pub passed: Option<bool>,
    pub reason: Option<String>,
    pub evidence_state: EvidenceState,
    pub evidence_refs: Vec<QualityEvidenceRef>,
    pub run_stage: String,
    pub work_type: Option<String>,
    pub coder_provider: Option<String>,
    pub coder_model: Option<String>,
    pub judge_provider: Option<String>,
    pub judge_model: Option<String>,
    pub prompt_version: Option<String>,
    pub checkout_sha: Option<String>,
    pub config_digest: Option<String>,
    pub worker_revision: Option<String>,
    pub judge_usage: JudgeUsage,
}

impl RecordQualityScoreRequest {
    /// Validates and normalizes fields prior to persistence.
    pub fn validate(&self) -> Result<()> {
        if self.target_id.trim().is_empty() || self.run_id.trim().is_empty() {
            return Err(OrderUpError::Config(
                "quality score requires non-empty target_id and run_id".to_owned(),
            ));
        }
        validate_slug(&self.scorer_id, "scorer_id")?;
        validate_slug(&self.scorer_version, "scorer_version")?;
        if !self.passing_score.is_finite() || !(0.0..=1.0).contains(&self.passing_score) {
            return Err(OrderUpError::Config(
                "quality score passing_score must be finite in 0.0..=1.0".to_owned(),
            ));
        }
        match self.status {
            QualityScoreStatus::Scored => {
                let Some(score) = self.score else {
                    return Err(OrderUpError::Config(
                        "scored quality record must include score".to_owned(),
                    ));
                };
                if !score.is_finite() || !(0.0..=1.0).contains(&score) {
                    return Err(OrderUpError::Config(
                        "scored quality record score must be finite in 0.0..=1.0".to_owned(),
                    ));
                }
                if self.label.as_deref().is_none_or(|l| l.trim().is_empty()) {
                    return Err(OrderUpError::Config(
                        "scored quality record must include label".to_owned(),
                    ));
                }
                if self.passed.is_none() {
                    return Err(OrderUpError::Config(
                        "scored quality record must include passed boolean".to_owned(),
                    ));
                }
            }
            QualityScoreStatus::Skipped
            | QualityScoreStatus::Invalid
            | QualityScoreStatus::Unavailable => {
                if self.score.is_some() || self.passed.is_some() {
                    return Err(OrderUpError::Config(
                        "non-scored quality record must not carry score or passed".to_owned(),
                    ));
                }
            }
        }
        if let Some(cost) = self.judge_usage.cost_usd {
            if !cost.is_finite() || cost < 0.0 {
                return Err(OrderUpError::Config(
                    "quality score judge_usage.cost_usd must be finite and >= 0.0".to_owned(),
                ));
            }
        }
        Ok(())
    }
}

/// Per-rubric trend rollup row surfaced in `/api/v1/digest`, `/api/v1/autonomy`,
/// and `/api/v1/quality-scores`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QualityScorerTrendRow {
    pub scorer_id: String,
    pub scorer_version: String,
    pub total_evaluated: u64,
    pub scored_count: u64,
    pub passed_count: u64,
    pub failed_count: u64,
    pub invalid_count: u64,
    pub unavailable_count: u64,
    pub skipped_count: u64,
    pub missing_evidence_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pass_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_score: Option<f64>,
    pub judge_total_tokens: u64,
    pub judge_reported_cost_usd: f64,
    pub scores_with_reported_cost: u64,
}

/// Per-target rollup row inside [`QualityScoreSummary`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TargetQualityScoreSummary {
    pub target_id: String,
    pub repository: String,
    pub scored_count: u64,
    pub passed_count: u64,
    pub failed_count: u64,
    pub invalid_count: u64,
    pub unavailable_count: u64,
    pub skipped_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pass_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_score: Option<f64>,
}

/// Aggregate summary of non-blocking post-run quality scores over a lookback window.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QualityScoreSummary {
    pub schema_version: u32,
    pub total_evaluated: u64,
    pub scored_count: u64,
    pub passed_count: u64,
    pub failed_count: u64,
    pub invalid_count: u64,
    pub unavailable_count: u64,
    pub skipped_count: u64,
    pub missing_evidence_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pass_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_score: Option<f64>,
    pub judge_total_tokens: u64,
    pub judge_reported_cost_usd: f64,
    pub scores_with_reported_cost: u64,
    #[serde(default)]
    pub by_scorer: Vec<QualityScorerTrendRow>,
    #[serde(default)]
    pub by_target: Vec<TargetQualityScoreSummary>,
}

#[derive(Default)]
struct ScoreAcc {
    total_evaluated: u64,
    scored_count: u64,
    passed_count: u64,
    failed_count: u64,
    invalid_count: u64,
    unavailable_count: u64,
    skipped_count: u64,
    missing_evidence_count: u64,
    score_sum: f64,
    judge_total_tokens: u64,
    judge_reported_cost_usd: f64,
    scores_with_reported_cost: u64,
}

impl ScoreAcc {
    fn observe(&mut self, row: &QualityScoreRecord) {
        self.total_evaluated = self.total_evaluated.saturating_add(1);
        if row.evidence_state == EvidenceState::Missing {
            self.missing_evidence_count = self.missing_evidence_count.saturating_add(1);
        }
        match row.status {
            QualityScoreStatus::Scored => {
                self.scored_count = self.scored_count.saturating_add(1);
                if row.passed == Some(true) {
                    self.passed_count = self.passed_count.saturating_add(1);
                } else {
                    self.failed_count = self.failed_count.saturating_add(1);
                }
                if let Some(score) = row.score.filter(|s| s.is_finite()) {
                    self.score_sum += score;
                }
            }
            QualityScoreStatus::Skipped => {
                self.skipped_count = self.skipped_count.saturating_add(1);
            }
            QualityScoreStatus::Invalid => {
                self.invalid_count = self.invalid_count.saturating_add(1);
            }
            QualityScoreStatus::Unavailable => {
                self.unavailable_count = self.unavailable_count.saturating_add(1);
            }
        }
        if let Some(tokens) = row.judge_usage.total_tokens {
            self.judge_total_tokens = self.judge_total_tokens.saturating_add(tokens);
        }
        if let Some(cost) = row
            .judge_usage
            .cost_usd
            .filter(|c| c.is_finite() && *c > 0.0)
        {
            self.judge_reported_cost_usd += cost;
            self.scores_with_reported_cost = self.scores_with_reported_cost.saturating_add(1);
        }
    }

    fn pass_rate(&self) -> Option<f64> {
        (self.scored_count > 0).then(|| self.passed_count as f64 / self.scored_count as f64)
    }

    fn mean_score(&self) -> Option<f64> {
        (self.scored_count > 0).then(|| self.score_sum / self.scored_count as f64)
    }
}

/// Aggregates persisted [`QualityScoreRecord`] rows into a [`QualityScoreSummary`],
/// applying fail-closed `allowed_repos` filtering when provided.
///
/// `Invalid`, `Unavailable`, and `Skipped` rows are tracked explicitly and excluded
/// from `scored_count`, `failed_count`, `pass_rate`, and `mean_score`.
pub fn summarize_quality_scores(
    records: &[QualityScoreRecord],
    allowed_repos: Option<&BTreeSet<String>>,
) -> QualityScoreSummary {
    let mut overall = ScoreAcc::default();
    let mut by_scorer: BTreeMap<(String, String), ScoreAcc> = BTreeMap::new();
    let mut by_target: BTreeMap<(String, String), ScoreAcc> = BTreeMap::new();

    for row in records {
        let repo = row.repository.trim();
        if !repo_allowed((!repo.is_empty()).then_some(repo), allowed_repos) {
            continue;
        }
        overall.observe(row);
        by_scorer
            .entry((row.scorer_id.clone(), row.scorer_version.clone()))
            .or_default()
            .observe(row);
        by_target
            .entry((row.target_id.clone(), row.repository.clone()))
            .or_default()
            .observe(row);
    }

    let by_scorer_rows = by_scorer
        .into_iter()
        .map(|((scorer_id, scorer_version), acc)| QualityScorerTrendRow {
            scorer_id,
            scorer_version,
            total_evaluated: acc.total_evaluated,
            scored_count: acc.scored_count,
            passed_count: acc.passed_count,
            failed_count: acc.failed_count,
            invalid_count: acc.invalid_count,
            unavailable_count: acc.unavailable_count,
            skipped_count: acc.skipped_count,
            missing_evidence_count: acc.missing_evidence_count,
            pass_rate: acc.pass_rate(),
            mean_score: acc.mean_score(),
            judge_total_tokens: acc.judge_total_tokens,
            judge_reported_cost_usd: acc.judge_reported_cost_usd,
            scores_with_reported_cost: acc.scores_with_reported_cost,
        })
        .collect();

    let by_target_rows = by_target
        .into_iter()
        .map(|((target_id, repository), acc)| TargetQualityScoreSummary {
            target_id,
            repository,
            scored_count: acc.scored_count,
            passed_count: acc.passed_count,
            failed_count: acc.failed_count,
            invalid_count: acc.invalid_count,
            unavailable_count: acc.unavailable_count,
            skipped_count: acc.skipped_count,
            pass_rate: acc.pass_rate(),
            mean_score: acc.mean_score(),
        })
        .collect();

    QualityScoreSummary {
        schema_version: QUALITY_SCORE_SCHEMA_VERSION,
        total_evaluated: overall.total_evaluated,
        scored_count: overall.scored_count,
        passed_count: overall.passed_count,
        failed_count: overall.failed_count,
        invalid_count: overall.invalid_count,
        unavailable_count: overall.unavailable_count,
        skipped_count: overall.skipped_count,
        missing_evidence_count: overall.missing_evidence_count,
        pass_rate: overall.pass_rate(),
        mean_score: overall.mean_score(),
        judge_total_tokens: overall.judge_total_tokens,
        judge_reported_cost_usd: overall.judge_reported_cost_usd,
        scores_with_reported_cost: overall.scores_with_reported_cost,
        by_scorer: by_scorer_rows,
        by_target: by_target_rows,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn default_config_and_rubrics_validate_cleanly() {
        let cfg = TargetScorersConfig::default();
        assert!(!cfg.enabled);
        cfg.validate().expect("default config validates");
        let rubrics = cfg.effective_rubrics();
        assert_eq!(rubrics.len(), 3);
        for rubric in &rubrics {
            rubric.validate().expect("built-in rubric validates");
        }
    }

    #[test]
    fn config_rejects_unsafe_judge_modes_and_invalid_bounds() {
        for bad_mode in [
            "bypassPermissions",
            "workspace-write",
            "auto",
            "auto-review",
            "full-access",
            "unknown-mode",
            " read-only ",
        ] {
            let cfg = TargetScorersConfig {
                enabled: true,
                judge_mode: bad_mode.to_owned(),
                ..Default::default()
            };
            assert!(
                cfg.validate().is_err(),
                "expected judge_mode `{bad_mode}` to be rejected"
            );
        }

        let mut cfg = TargetScorersConfig {
            enabled: true,
            judge_mode: "read-only".to_owned(),
            ..Default::default()
        };
        cfg.validate().expect("read-only accepted");
        cfg.judge_mode = "plan".to_owned();
        cfg.validate().expect("plan accepted");

        cfg.sampling_rate = 101;
        assert!(cfg.validate().is_err());

        cfg.sampling_rate = 50;
        cfg.max_spend_usd_per_day = Some(-0.1);
        assert!(cfg.validate().is_err());

        cfg.max_spend_usd_per_day = Some(1.0);
        cfg.max_cost_per_turn_usd = 0.0;
        assert!(cfg.validate().is_err());
        cfg.max_cost_per_turn_usd = 0.25;

        cfg.timeout_secs = 2;
        assert!(cfg.validate().is_err());
        cfg.timeout_secs = 30;

        // Padded rubric IDs, versions, and labels must be rejected so pre-launch keys match DB keys.
        let mut padded = default_quality_rubrics().remove(0);
        padded.id = " efficiency ".to_owned();
        cfg.rubrics = vec![padded];
        assert!(cfg.validate().is_err());

        let mut padded_ver = default_quality_rubrics().remove(0);
        padded_ver.version = " v1".to_owned();
        cfg.rubrics = vec![padded_ver];
        assert!(cfg.validate().is_err());

        let mut padded_lbl = default_quality_rubrics().remove(0);
        padded_lbl.labels[0].label = "excellent ".to_owned();
        cfg.rubrics = vec![padded_lbl];
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn sampling_is_deterministic_stable_across_retries_and_respects_edges() {
        let b1 = sampling_bucket("alpha", "run-123", "efficiency", "v1");
        let b2 = sampling_bucket("alpha", "run-123", "efficiency", "v1");
        assert_eq!(b1, b2);
        assert!(b1 < 100);

        assert!(!should_sample_run(
            "alpha",
            "run-123",
            "efficiency",
            "v1",
            0
        ));
        assert!(should_sample_run(
            "alpha",
            "run-123",
            "efficiency",
            "v1",
            100
        ));

        // Across 1000 runs at 25%, selection stays well-distributed and strictly deterministic.
        let mut selected = 0usize;
        for idx in 0..1000 {
            let run_id = format!("run-{idx}");
            let a = should_sample_run("alpha", &run_id, "efficiency", "v1", 25);
            let b = should_sample_run("alpha", &run_id, "efficiency", "v1", 25);
            assert_eq!(a, b);
            if a {
                selected += 1;
            }
        }
        assert!(
            (180..=320).contains(&selected),
            "unexpected 25% sample count: {selected}"
        );
    }

    #[test]
    fn parse_judge_response_enforces_declared_labels_and_rejects_mismatched_scores() {
        let rubric = default_quality_rubrics().remove(0);

        let ok = parse_judge_response(
            &rubric,
            &json!({
                "label": "good",
                "score": 0.75,
                "reason": "Clean minimal diff.\nNo unnecessary escalations.",
                "evidence_refs": [
                    { "kind": "round", "ref_id": "round-4", "attempt": 1, "role": "implement" }
                ]
            }),
        );
        match ok {
            ParsedJudgeVerdict::Scored(v) => {
                assert_eq!(v.label, "good");
                assert_eq!(v.score, 0.75);
                assert!(v.passed);
                assert_eq!(
                    v.reason.as_deref(),
                    Some("Clean minimal diff. No unnecessary escalations.")
                );
                assert_eq!(v.evidence_refs.len(), 1);
            }
            other => panic!("expected Scored, got {other:?}"),
        }

        // Unknown label -> Invalid, never Scored failure.
        let bad_label =
            parse_judge_response(&rubric, &json!({ "label": "superb", "reason": "ok" }));
        assert!(matches!(bad_label, ParsedJudgeVerdict::Invalid(_)));

        // Mismatched score -> Invalid.
        let mismatch = parse_judge_response(
            &rubric,
            &json!({ "label": "good", "score": 0.99, "reason": "ok" }),
        );
        assert!(matches!(mismatch, ParsedJudgeVerdict::Invalid(_)));

        // Missing or wrong-typed reason -> Invalid (strict schema parity).
        assert!(matches!(
            parse_judge_response(&rubric, &json!({ "label": "good" })),
            ParsedJudgeVerdict::Invalid(_)
        ));
        assert!(matches!(
            parse_judge_response(&rubric, &json!({ "label": "good", "reason": 123 })),
            ParsedJudgeVerdict::Invalid(_)
        ));
        assert!(matches!(
            parse_judge_response(&rubric, &json!({ "label": "good", "reason": "   " })),
            ParsedJudgeVerdict::Invalid(_)
        ));

        // Unknown top-level property -> Invalid (additionalProperties: false).
        assert!(matches!(
            parse_judge_response(
                &rubric,
                &json!({ "label": "good", "reason": "ok", "extra": true })
            ),
            ParsedJudgeVerdict::Invalid(_)
        ));

        // Malformed evidence_refs (non-array or bad item) -> Invalid.
        assert!(matches!(
            parse_judge_response(
                &rubric,
                &json!({ "label": "good", "reason": "ok", "evidence_refs": "bad" })
            ),
            ParsedJudgeVerdict::Invalid(_)
        ));
        assert!(matches!(
            parse_judge_response(
                &rubric,
                &json!({ "label": "good", "reason": "ok", "evidence_refs": [{"kind": "round"}] })
            ),
            ParsedJudgeVerdict::Invalid(_)
        ));

        // Non-object -> Invalid.
        let non_obj = parse_judge_response(&rubric, &json!(["good"]));
        assert!(matches!(non_obj, ParsedJudgeVerdict::Invalid(_)));

        // Strict raw schema parity before sanitization:
        // - overlong reason (> 512 chars) -> Invalid (not silently truncated)
        // - padded or non-canonical case label -> Invalid (exact JSON Schema enum match)
        // - explicit evidence_refs: null -> Invalid (schema requires array when present)
        let overlong_reason = "a".repeat(MAX_SCORE_REASON_CHARS + 1);
        assert!(matches!(
            parse_judge_response(
                &rubric,
                &json!({ "label": "good", "reason": overlong_reason })
            ),
            ParsedJudgeVerdict::Invalid(_)
        ));
        assert!(matches!(
            parse_judge_response(&rubric, &json!({ "label": " good ", "reason": "ok" })),
            ParsedJudgeVerdict::Invalid(_)
        ));
        assert!(matches!(
            parse_judge_response(&rubric, &json!({ "label": "GOOD", "reason": "ok" })),
            ParsedJudgeVerdict::Invalid(_)
        ));
        assert!(matches!(
            parse_judge_response(
                &rubric,
                &json!({ "label": "good", "reason": "ok", "evidence_refs": null })
            ),
            ParsedJudgeVerdict::Invalid(_)
        ));
    }

    #[test]
    fn summary_keeps_invalid_unavailable_skipped_out_of_pass_rate_and_filters_repos() {
        let mk = |id: &str,
                  repo: &str,
                  status: QualityScoreStatus,
                  score: Option<f64>,
                  passed: Option<bool>,
                  evidence_state: EvidenceState,
                  cost: Option<f64>| QualityScoreRecord {
            id: id.to_owned(),
            target_id: if repo.contains("secret") {
                "secret".to_owned()
            } else {
                "alpha".to_owned()
            },
            repository: repo.to_owned(),
            forge_authority: "github.com".to_owned(),
            run_id: format!("run-{id}"),
            attempt: 1,
            role: "implement".to_owned(),
            source_event: "terminal:merged".to_owned(),
            scorer_id: "efficiency".to_owned(),
            scorer_version: "v1".to_owned(),
            status,
            label: score.map(|_| "good".to_owned()),
            score,
            passing_score: 0.7,
            passed,
            reason: None,
            evidence_state,
            evidence_refs: Vec::new(),
            run_stage: "merged".to_owned(),
            work_type: Some("implement".to_owned()),
            coder_provider: Some("codex".to_owned()),
            coder_model: Some("gpt-5.4".to_owned()),
            judge_provider: Some("codex".to_owned()),
            judge_model: Some("gpt-5.4-mini".to_owned()),
            prompt_version: Some("v1".to_owned()),
            checkout_sha: None,
            config_digest: None,
            worker_revision: None,
            judge_usage: JudgeUsage {
                total_tokens: Some(100),
                cost_usd: cost,
                ..Default::default()
            },
            created_at: "2026-12-22T12:00:00+00:00".to_owned(),
        };

        let records = vec![
            mk(
                "1",
                "org/alpha",
                QualityScoreStatus::Scored,
                Some(1.0),
                Some(true),
                EvidenceState::Complete,
                Some(0.01),
            ),
            mk(
                "2",
                "org/alpha",
                QualityScoreStatus::Scored,
                Some(0.25),
                Some(false),
                EvidenceState::Partial,
                None,
            ),
            mk(
                "3",
                "org/alpha",
                QualityScoreStatus::Invalid,
                None,
                None,
                EvidenceState::Complete,
                Some(0.005),
            ),
            mk(
                "4",
                "org/alpha",
                QualityScoreStatus::Unavailable,
                None,
                None,
                EvidenceState::Missing,
                None,
            ),
            mk(
                "5",
                "org/alpha",
                QualityScoreStatus::Skipped,
                None,
                None,
                EvidenceState::Complete,
                None,
            ),
            mk(
                "6",
                "org/secret",
                QualityScoreStatus::Scored,
                Some(1.0),
                Some(true),
                EvidenceState::Complete,
                Some(0.50),
            ),
        ];

        let allowed: BTreeSet<String> = ["org/alpha".to_owned()].into_iter().collect();
        let summary = summarize_quality_scores(&records, Some(&allowed));
        assert_eq!(summary.total_evaluated, 5);
        assert_eq!(summary.scored_count, 2);
        assert_eq!(summary.passed_count, 1);
        assert_eq!(summary.failed_count, 1);
        assert_eq!(summary.invalid_count, 1);
        assert_eq!(summary.unavailable_count, 1);
        assert_eq!(summary.skipped_count, 1);
        assert_eq!(summary.missing_evidence_count, 1);
        assert_eq!(summary.pass_rate, Some(0.5));
        assert_eq!(summary.mean_score, Some(0.625));
        assert_eq!(summary.scores_with_reported_cost, 2);
        assert!((summary.judge_reported_cost_usd - 0.015).abs() < 1e-9);
        assert_eq!(summary.by_target.len(), 1);
        assert_eq!(summary.by_target[0].repository, "org/alpha");
    }

    #[test]
    fn extract_pr_url_repository_parses_forges_and_rejects_malformed() {
        assert_eq!(
            extract_pr_url_repository("https://github.com/Acme/Alpha/pull/42").as_deref(),
            Some("acme/alpha")
        );
        assert_eq!(
            extract_pr_url_repository("https://forge.example.com/org/repo/pulls/7?tab=files")
                .as_deref(),
            Some("org/repo")
        );
        assert_eq!(
            extract_pr_url_repository("https://gitlab.example.com/team/svc/-/merge_requests/19")
                .as_deref(),
            Some("team/svc")
        );
        assert_eq!(
            extract_pr_url_repository("https://github.com/acme/pulls/pull/42").as_deref(),
            Some("acme/pulls")
        );
        assert_eq!(
            extract_pr_url_repository("https://gitlab.example.com/acme/pulls/-/merge_requests/9")
                .as_deref(),
            Some("acme/pulls")
        );
        assert!(extract_pr_url_repository("https://github.com/acme/alpha/issues/42").is_none());
        assert!(extract_pr_url_repository("https://evil.example?x=/acme/beta/pull/1").is_none());
        assert!(extract_pr_url_repository("https://evil.example#/acme/beta/pull/1").is_none());
        assert!(extract_pr_url_repository("https://evil.example/?x=/acme/beta/pull/1").is_none());
        assert!(extract_pr_url_repository("https:///acme/beta/pull/1").is_none());
        assert!(extract_pr_url_repository("https://github.com/acme/beta/pull/1\0x").is_none());
        assert!(
            extract_pr_url_identity("https://github.com@evil.example/acme/beta/pull/1").is_none()
        );
        assert_eq!(
            extract_pr_url_identity("https://GitLab.Example.com:8443/Acme/Beta/-/merge_requests/9"),
            Some(PrUrlIdentity {
                authority: "gitlab.example.com:8443".to_owned(),
                repository: "acme/beta".to_owned(),
            })
        );
        assert_eq!(
            extract_remote_forge_authority("https://gitlab.example.com/acme/beta.git").as_deref(),
            Some("gitlab.example.com")
        );
        assert_eq!(
            extract_remote_forge_authority("https://token@forge.example.com:8443/acme/beta.git")
                .as_deref(),
            Some("forge.example.com:8443")
        );
        assert_eq!(
            extract_remote_forge_authority("git@codeberg.example.org:acme/beta.git").as_deref(),
            Some("codeberg.example.org")
        );
        assert_eq!(
            extract_remote_forge_authority("ssh://git@gitlab.example.com:22/acme/beta.git")
                .as_deref(),
            Some("gitlab.example.com")
        );
        assert!(extract_remote_forge_authority("/srv/git/acme-beta.git").is_none());
        assert!(extract_remote_forge_authority("file:///srv/git/acme-beta.git").is_none());
        assert!(
            extract_remote_forge_authority("ssh://git@gitlab.example.com:2222/a/b.git").is_none()
        );
        assert!(extract_pr_url_repository("not-a-url").is_none());
        assert!(extract_pr_url_repository("https://github.com/acme/alpha/pull/0").is_none());
    }
}
