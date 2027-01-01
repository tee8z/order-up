//! Typed domain models for persisted `rounds.detail` JSON payloads.
//!
//! Each round kind (`quick`, `full`, `regression_proof`, `bootstrap_verify`, `review`)
//! stores a JSON object in `rounds.detail`. [`RoundDetail`] provides a wrapped enum
//! over these payloads while preserving exact on-disk wire formats and unknown
//! forward-compatible extension fields.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::error::{OrderUpError, Result};

/// Wrapped typed representation of a `rounds.detail` JSON object, discriminated
/// by `rounds.kind`.
///
/// Intentionally does not derive untagged `Deserialize` so callers must always
/// parse through [`RoundDetail::parse_for_kind`] with an explicit round kind.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum RoundDetail {
    Quick(QuickRoundDetail),
    Full(FullRoundDetail),
    RegressionProof(Box<RegressionProofRoundDetail>),
    BootstrapVerify(BootstrapVerifyRoundDetail),
    LintProof(LintProofRoundDetail),
    Review(Box<ReviewRoundDetail>),
}

impl RoundDetail {
    /// Parse a `rounds.detail` JSON string using its accompanying `rounds.kind`.
    pub fn parse_for_kind(kind: &str, raw: &str) -> Result<Self> {
        let parse_err = |err: serde_json::Error| {
            OrderUpError::Config(format!("invalid `{kind}` round detail JSON: {err}"))
        };
        match kind {
            "quick" => serde_json::from_str::<QuickRoundDetail>(raw)
                .map(Self::Quick)
                .map_err(parse_err),
            "full" => serde_json::from_str::<FullRoundDetail>(raw)
                .map(Self::Full)
                .map_err(parse_err),
            "regression_proof" => serde_json::from_str::<RegressionProofRoundDetail>(raw)
                .map(|detail| Self::RegressionProof(Box::new(detail)))
                .map_err(parse_err),
            "bootstrap_verify" => serde_json::from_str::<BootstrapVerifyRoundDetail>(raw)
                .map(Self::BootstrapVerify)
                .map_err(parse_err),
            "lint_proof" => serde_json::from_str::<LintProofRoundDetail>(raw)
                .map(Self::LintProof)
                .map_err(parse_err),
            "review" => serde_json::from_str::<ReviewRoundDetail>(raw)
                .map(|detail| Self::Review(Box::new(detail)))
                .map_err(parse_err),
            other => Err(OrderUpError::Config(format!(
                "unsupported round detail kind `{other}`"
            ))),
        }
    }
}

fn deserialize_opt_string_tolerant<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    Ok(val.as_str().map(str::to_string))
}

fn deserialize_opt_u64_tolerant<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    Ok(val.as_u64())
}

fn deserialize_bool_tolerant<'de, D>(deserializer: D) -> std::result::Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    Ok(val.as_bool().unwrap_or(false))
}

fn deserialize_opt_tolerant<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let val = Value::deserialize(deserializer)?;
    if val.is_null() {
        return Ok(None);
    }
    Ok(serde_json::from_value::<T>(val).ok())
}

fn deserialize_opt_findings_tolerant<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Vec<ReviewFindingDetail>>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    let Some(arr) = val.as_array() else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if let Ok(finding) = serde_json::from_value::<ReviewFindingDetail>(item.clone()) {
            out.push(finding);
        }
    }
    Ok(Some(out))
}

/// Detail payload for `rounds.kind = "quick"`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QuickRoundDetail {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stages: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_stages: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Detail payload for `rounds.kind = "full"`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FullRoundDetail {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Detail payload for `rounds.kind = "regression_proof"`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RegressionProofRoundDetail {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlay_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_diff: Option<crate::runtime_trace::RuntimeTraceDiffEvidence>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Detail payload for `rounds.kind = "bootstrap_verify"`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BootstrapVerifyRoundDetail {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub browser_criteria: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skill_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pillars: Vec<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Detail payload for `rounds.kind = "lint_proof"`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LintProofRoundDetail {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rule_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rule_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub test_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clippy_disallowed_added: Vec<String>,
    #[serde(default)]
    pub ast_grep_tests_passed: bool,
    #[serde(default)]
    pub base_scan_clean: bool,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Actor reference (`provider` + `model`) embedded in a review round detail.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewActorRef {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub provider: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub model: Option<String>,
}

impl ReviewActorRef {
    pub fn as_pair(&self) -> Option<(&str, &str)> {
        Some((self.provider.as_deref()?, self.model.as_deref()?))
    }

    pub fn matches_actor(&self, provider: &str, model: &str) -> bool {
        self.provider.as_deref() == Some(provider) && self.model.as_deref() == Some(model)
    }
}

/// Review role recorded in `rounds.detail` (`"review"` or `"second-review"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReviewRole {
    Review,
    SecondReview,
}

impl ReviewRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Review => "review",
            Self::SecondReview => "second-review",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "review" => Some(Self::Review),
            "second-review" => Some(Self::SecondReview),
            _ => None,
        }
    }
}

/// Review independence tier recorded in `rounds.detail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReviewIndependenceLevel {
    OtherProvider,
    OtherModel,
    FreshSession,
}

impl ReviewIndependenceLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OtherProvider => "other-provider",
            Self::OtherModel => "other-model",
            Self::FreshSession => "fresh-session",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "other-provider" => Some(Self::OtherProvider),
            "other-model" => Some(Self::OtherModel),
            "fresh-session" => Some(Self::FreshSession),
            _ => None,
        }
    }
}

/// Review verdict decision recorded in `rounds.detail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewDecision {
    Pass,
    Changes,
    Escalate,
}

impl ReviewDecision {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Changes => "changes",
            Self::Escalate => "escalate",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "pass" => Some(Self::Pass),
            "changes" => Some(Self::Changes),
            "escalate" => Some(Self::Escalate),
            _ => None,
        }
    }
}

/// Severity of one review finding inside `rounds.detail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewFindingSeverity {
    Minor,
    Major,
    Blocker,
}

impl ReviewFindingSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Minor => "minor",
            Self::Major => "major",
            Self::Blocker => "blocker",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "minor" => Some(Self::Minor),
            "major" => Some(Self::Major),
            "blocker" => Some(Self::Blocker),
            _ => None,
        }
    }
}

/// One finding entry inside `verdict.findings` or `primary.findings`.
///
/// Each field is decoded independently so a malformed ancillary location field
/// (e.g., string-valued `line`) never hides a valid finding's `severity`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewFindingDetail {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub severity: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub file: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_u64_tolerant"
    )]
    pub line: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub summary: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl ReviewFindingDetail {
    pub fn parsed_severity(&self) -> Option<ReviewFindingSeverity> {
        self.severity
            .as_deref()
            .and_then(ReviewFindingSeverity::parse)
    }
}

/// Per-check verdict recorded for a triggered base-branch `[[review_checks]]` item.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewCheckOutcomeDetail {
    #[serde(default)]
    pub result: String,
    #[serde(default)]
    pub proof: String,
}

fn deserialize_opt_review_checks_tolerant<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<BTreeMap<String, ReviewCheckOutcomeDetail>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<Value>::deserialize(deserializer)?;
    let Some(Value::Object(map)) = raw else {
        return Ok(None);
    };
    let mut out = BTreeMap::new();
    for (k, v) in map {
        if let Some(obj) = v.as_object() {
            let result = obj
                .get("result")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let proof = obj
                .get("proof")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            if !result.is_empty() {
                out.insert(k, ReviewCheckOutcomeDetail { result, proof });
            }
        }
    }
    if out.is_empty() {
        Ok(None)
    } else {
        Ok(Some(out))
    }
}

/// `verdict` object inside a `review` round detail.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewVerdictDetail {
    #[serde(default, deserialize_with = "deserialize_bool_tolerant")]
    pub within_task_scope: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_findings_tolerant"
    )]
    pub findings: Option<Vec<ReviewFindingDetail>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_review_checks_tolerant"
    )]
    pub review_checks: Option<BTreeMap<String, ReviewCheckOutcomeDetail>>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// `primary` object inside a dual-review `review` round detail.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewPrimaryDetail {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub decision: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_findings_tolerant"
    )]
    pub findings: Option<Vec<ReviewFindingDetail>>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Finding location overlap counts between primary and secondary reviews.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewOverlap {
    pub first_only: u64,
    pub second_only: u64,
    pub both: u64,
}

/// Three-state representation of `prior_review_detail` when present on a carried
/// review record.
///
/// Keeping `Option<PriorReviewDetail>` distinguishes:
/// - key absent (`None`): outer record is the original assignment,
/// - key present as string (`Some(Encoded(s))`): unwrap recursively,
/// - key present as `null` or non-string (`Some(Invalid)`): reject carry-forward reuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PriorReviewDetail {
    Encoded(String),
    Invalid,
}

impl Serialize for PriorReviewDetail {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Encoded(raw) => serializer.serialize_str(raw),
            Self::Invalid => serializer.serialize_none(),
        }
    }
}

fn deserialize_opt_prior_review_detail<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<PriorReviewDetail>, D::Error>
where
    D: Deserializer<'de>,
{
    // This helper is only invoked when the `prior_review_detail` key is present.
    let val = Value::deserialize(deserializer)?;
    Ok(Some(match val {
        Value::String(s) => PriorReviewDetail::Encoded(s),
        _ => PriorReviewDetail::Invalid,
    }))
}

/// Detail payload for `rounds.kind = "review"` (including carried-forward wrappers).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewRoundDetail {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_u64_tolerant"
    )]
    pub assignment_version: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub role: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub independence: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_tolerant"
    )]
    pub coder: Option<ReviewActorRef>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_tolerant"
    )]
    pub reviewer: Option<ReviewActorRef>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_tolerant"
    )]
    pub decision: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "is_false",
        deserialize_with = "deserialize_bool_tolerant"
    )]
    pub carried_forward: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_prior_review_detail"
    )]
    pub prior_review_detail: Option<PriorReviewDetail>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_tolerant"
    )]
    pub verdict: Option<ReviewVerdictDetail>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_tolerant"
    )]
    pub primary: Option<ReviewPrimaryDetail>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_tolerant"
    )]
    pub second_review: Option<Box<ReviewRoundDetail>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_tolerant"
    )]
    pub overlap: Option<ReviewOverlap>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

fn is_false(v: &bool) -> bool {
    !*v
}

impl ReviewRoundDetail {
    /// Unwrap nested string-encoded `prior_review_detail` carries up to `limit` levels.
    ///
    /// Returns `(original_detail, was_carried)`. Explicit `prior_review_detail: null`
    /// or non-string values are rejected (`None`) rather than trusting the outer record.
    pub fn decode_assignment(raw: &str, limit: usize) -> Option<(Self, bool)> {
        let mut record: Self = serde_json::from_str(raw).ok()?;
        for depth in 0..limit {
            match record.prior_review_detail.as_ref() {
                None => return Some((record, depth > 0)),
                Some(PriorReviewDetail::Encoded(prior)) => {
                    record = serde_json::from_str(prior).ok()?;
                }
                Some(PriorReviewDetail::Invalid) => return None,
            }
        }
        None
    }

    pub fn parsed_role(&self) -> Option<ReviewRole> {
        self.role.as_deref().and_then(ReviewRole::parse)
    }

    pub fn parsed_independence(&self) -> Option<ReviewIndependenceLevel> {
        self.independence
            .as_deref()
            .and_then(ReviewIndependenceLevel::parse)
    }

    pub fn effective_decision(&self, fallback_outcome: Option<&str>) -> Option<ReviewDecision> {
        self.primary
            .as_ref()
            .and_then(|p| p.decision.as_deref())
            .or(self.decision.as_deref())
            .or(fallback_outcome)
            .and_then(ReviewDecision::parse)
    }

    pub fn effective_findings(&self) -> &[ReviewFindingDetail] {
        self.primary
            .as_ref()
            .and_then(|p| p.findings.as_deref())
            .or_else(|| self.verdict.as_ref().and_then(|v| v.findings.as_deref()))
            .unwrap_or(&[])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn round_detail_parses_all_known_kinds_and_preserves_extensions() {
        let quick = RoundDetail::parse_for_kind(
            "quick",
            r#"{"stages":["fmt","clippy"],"skipped_stages":["e2e"],"custom":1}"#,
        )
        .unwrap();
        let RoundDetail::Quick(q) = quick else {
            panic!("expected Quick");
        };
        assert_eq!(q.stages, vec!["fmt", "clippy"]);
        assert_eq!(q.skipped_stages, vec!["e2e"]);
        assert_eq!(q.extra["custom"], 1);

        let rp = RoundDetail::parse_for_kind(
            "regression_proof",
            r#"{"test":"t::a","baseline_outcome":"fail","candidate_outcome":"pass","overlay_paths":["a.rs"]}"#,
        )
        .unwrap();
        let RoundDetail::RegressionProof(r) = rp else {
            panic!("expected RegressionProof");
        };
        assert_eq!(r.test.as_deref(), Some("t::a"));
        assert_eq!(r.overlay_paths, vec!["a.rs"]);

        let bv = RoundDetail::parse_for_kind(
            "bootstrap_verify",
            r#"{"manifest_hash":"abcdef1234567890","stage_keys":["test"],"browser_criteria":[],"skill_paths":["s.md"],"pillars":["p1","p2"]}"#,
        )
        .unwrap();
        let RoundDetail::BootstrapVerify(b) = bv else {
            panic!("expected BootstrapVerify");
        };
        assert_eq!(b.manifest_hash.as_deref(), Some("abcdef1234567890"));
        assert_eq!(b.pillars.len(), 2);

        let rev = RoundDetail::parse_for_kind(
            "review",
            &json!({
                "assignment_version": 1,
                "role": "review",
                "independence": "other-model",
                "coder": {"provider": "codex", "model": "a"},
                "reviewer": {"provider": "codex", "model": "b"},
                "verdict": {"within_task_scope": true, "findings": [{"severity": "minor", "file": "lib.rs", "line": 7, "summary": "nit"}]}
            })
            .to_string(),
        )
        .unwrap();
        let RoundDetail::Review(review) = rev else {
            panic!("expected Review");
        };
        assert_eq!(review.parsed_role(), Some(ReviewRole::Review));
        assert_eq!(
            review.parsed_independence(),
            Some(ReviewIndependenceLevel::OtherModel)
        );
        assert_eq!(
            review.effective_findings()[0].parsed_severity(),
            Some(ReviewFindingSeverity::Minor)
        );

        assert!(RoundDetail::parse_for_kind("unknown_kind", "{}").is_err());
        assert!(RoundDetail::parse_for_kind("quick", "[1,2]").is_err());
    }

    #[test]
    fn review_decode_assignment_rejects_explicit_null_and_non_string_prior_review_detail() {
        let base = json!({
            "assignment_version": 1,
            "role": "review",
            "independence": "fresh-session",
            "coder": {"provider": "codex", "model": "a"},
            "reviewer": {"provider": "codex", "model": "a"}
        });
        let carried_once = json!({"prior_review_detail": base.to_string()}).to_string();
        let (decoded, carried) = ReviewRoundDetail::decode_assignment(&carried_once, 8).unwrap();
        assert!(carried);
        assert_eq!(decoded.parsed_role(), Some(ReviewRole::Review));
        assert!(ReviewRoundDetail::decode_assignment(&carried_once, 1).is_none());

        // Explicit `prior_review_detail: null` MUST NOT fall back to trusting the outer assignment.
        let explicit_null = json!({
            "assignment_version": 1,
            "role": "review",
            "independence": "fresh-session",
            "coder": {"provider": "codex", "model": "a"},
            "reviewer": {"provider": "codex", "model": "a"},
            "prior_review_detail": null
        })
        .to_string();
        assert!(ReviewRoundDetail::decode_assignment(&explicit_null, 8).is_none());

        // Non-string `prior_review_detail` must also be rejected.
        let non_string = json!({
            "assignment_version": 1,
            "role": "review",
            "prior_review_detail": 42
        })
        .to_string();
        assert!(ReviewRoundDetail::decode_assignment(&non_string, 8).is_none());
    }

    #[test]
    fn review_finding_decodes_severity_independently_of_malformed_location_fields_and_overlap() {
        let raw = json!({
            "overlap": {},
            "coder": "invalid-actor",
            "verdict": {
                "within_task_scope": true,
                "findings": [
                    {
                        "severity": "blocker",
                        "file": "src/lib.rs",
                        "line": "not-a-number",
                        "summary": "critical issue"
                    },
                    {
                        "severity": "minor",
                        "file": 123,
                        "line": 10,
                        "summary": "small nit"
                    }
                ]
            }
        })
        .to_string();
        let RoundDetail::Review(review) = RoundDetail::parse_for_kind("review", &raw).unwrap()
        else {
            panic!("expected Review");
        };
        assert_eq!(review.overlap, None);
        assert_eq!(review.coder, None);
        let findings = review.verdict.as_ref().unwrap().findings.as_ref().unwrap();
        assert_eq!(findings.len(), 2);
        assert_eq!(
            findings[0].parsed_severity(),
            Some(ReviewFindingSeverity::Blocker)
        );
        assert_eq!(findings[0].line, None);
        assert_eq!(
            findings[1].parsed_severity(),
            Some(ReviewFindingSeverity::Minor)
        );
        assert_eq!(findings[1].file, None);
        assert_eq!(findings[1].line, Some(10));
    }

    #[test]
    fn lint_proof_round_detail_parses_structured_evidence() {
        let raw = json!({
            "rule_ids": ["no-direct-unwrap"],
            "rule_files": [".ast-grep/rules/no-direct-unwrap.yml"],
            "test_files": [".ast-grep/tests/no-direct-unwrap.yml"],
            "clippy_disallowed_added": ["disallowed-methods:std::env::set_var"],
            "ast_grep_tests_passed": true,
            "base_scan_clean": true
        })
        .to_string();
        let RoundDetail::LintProof(lp) = RoundDetail::parse_for_kind("lint_proof", &raw).unwrap()
        else {
            panic!("expected LintProof");
        };
        assert_eq!(lp.rule_ids, vec!["no-direct-unwrap"]);
        assert_eq!(lp.rule_files, vec![".ast-grep/rules/no-direct-unwrap.yml"]);
        assert_eq!(lp.test_files, vec![".ast-grep/tests/no-direct-unwrap.yml"]);
        assert_eq!(
            lp.clippy_disallowed_added,
            vec!["disallowed-methods:std::env::set_var"]
        );
        assert!(lp.ast_grep_tests_passed);
        assert!(lp.base_scan_clean);
    }
}
