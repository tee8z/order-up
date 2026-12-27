//! Typed domain model for bounded coder pushback on review findings and
//! independent tie-breaker adjudication on deadlocks.
//!
//! All coder-authored claims (`evidence`, `rationale`, `note`) are treated as
//! untrusted data: parsed once at the boundary through private wire payloads
//! and validating constructors, secret-scrubbed, collapsed to a single line
//! with backticks stripped, and bounded in length before ever being shown to
//! a reviewer or tie-breaker.

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroU32;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::land_queue::scrub_secrets;

/// Upper bound on numbered review findings eligible for `F<n>` identifiers.
pub const MAX_FINDING_ID: u32 = 100;

/// Maximum coder review-response entries accepted per revision attempt.
pub const MAX_CODER_REVIEW_RESPONSES: usize = 20;

/// Maximum characters for coder-cited evidence (`file:line` or test name).
pub const MAX_DISPUTE_EVIDENCE_CHARS: usize = 240;

/// Maximum characters for a coder's dispute rationale or fixed note.
pub const MAX_DISPUTE_RATIONALE_CHARS: usize = 240;

/// Maximum characters for a reviewer or tie-breaker resolution rationale.
pub const MAX_RESOLUTION_RATIONALE_CHARS: usize = 400;

/// Maximum characters for a tie-breaker overall summary.
pub const MAX_TIE_BREAKER_SUMMARY_CHARS: usize = 600;

/// Concise prompt guidance describing the optional `order-up-review-responses`
/// fenced JSON array block on review revision rounds.
pub const REVIEW_RESPONSE_FIELDS: &str = "Fields per item: `finding_id` (e.g. `\"F1\"`), `disposition` (`\"fixed\"`|`\"disputed\"`). For `\"disputed\"`, include `reason` (`\"false_positive\"`|`\"out_of_scope\"`|`\"nitpick\"`|`\"would_regress\"`|`\"covered_by_invariant\"`), `evidence` (<=240 chars, concrete `file:line` or test name), and `rationale` (<=240 chars). Optional `note` (<=240 chars) for `\"fixed\"`. Never dispute `[non-disputable]` items.";

/// Sanitize untrusted coder or reviewer prose for safe inclusion in prompts and
/// persisted summaries: scrub secrets, collapse control chars and whitespace to
/// a single line, neutralize backticks so markdown fences cannot be forged, and
/// enforce an exact character ceiling.
pub fn sanitize_untrusted_text(raw: &str, max_chars: usize) -> String {
    fn single_pass(input: &str, max_chars: usize) -> String {
        // Normalize control characters and whitespace BEFORE scrubbing secrets so
        // tokens split across control-character separators (e.g. `Bearer\n<token>`)
        // are caught on pass 1. Scrub BEFORE replacing backticks (catches
        // ``Bearer `token` `` before `'` terminates the bearer scan) AND scrub AGAIN
        // AFTER replacing backticks (catches `` `token`=`value` `` once backticks
        // become apostrophes), ensuring strict first-pass redaction.
        let collapsed: String = input
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        let normalized = collapsed.split_whitespace().collect::<Vec<_>>().join(" ");
        let scrubbed_before = scrub_secrets(&normalized);
        let neutralized = scrubbed_before.replace('`', "'");
        let scrubbed_after = scrub_secrets(&neutralized);
        let canonical = scrubbed_after
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if canonical.chars().count() <= max_chars {
            canonical
        } else {
            canonical
                .chars()
                .take(max_chars)
                .collect::<String>()
                .trim_end()
                .to_owned()
        }
    }

    // Iterate to a fixed point so truncation at `max_chars` cannot split an
    // unredacted prose phrase (e.g. `bearer token` -> `bearer toke`) into a
    // noncanonical string that scrubs differently on deserialization.
    let mut current = single_pass(raw, max_chars);
    for _ in 0..4 {
        let next = single_pass(&current, max_chars);
        if next == current {
            break;
        }
        current = next;
    }
    current
}

/// Canonical 1-based identifier for a review finding (`F1`..=`F100`).
///
/// Enforces strict constructor/parser round-trip parity: only canonical
/// uppercase `F` followed by a base-10 integer in `1..=100` without leading
/// zeros, whitespace, or delimiters is valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FindingId(NonZeroU32);

impl FindingId {
    /// Construct from a 1-based [`NonZeroU32`] within `1..=MAX_FINDING_ID`.
    pub fn new(number: NonZeroU32) -> Option<Self> {
        (number.get() <= MAX_FINDING_ID).then_some(Self(number))
    }

    /// Construct from a 0-based finding slice index (`0` -> `F1`).
    pub fn from_zero_based(index: usize) -> Option<Self> {
        let one_based = u32::try_from(index).ok()?.checked_add(1)?;
        Self::new(NonZeroU32::new(one_based)?)
    }

    /// Strictly parse canonical `F1`..=`F100` strings.
    pub fn parse(raw: &str) -> Option<Self> {
        let rest = raw.strip_prefix('F')?;
        if rest.is_empty() || rest.starts_with('0') || !rest.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let parsed: u32 = rest.parse().ok()?;
        Self::new(NonZeroU32::new(parsed)?)
    }

    /// Return the 1-based numeric index (`1` for `F1`).
    pub const fn number(self) -> u32 {
        self.0.get()
    }

    /// Return the 0-based slice index (`0` for `F1`).
    pub const fn zero_based_index(self) -> usize {
        (self.0.get() - 1) as usize
    }
}

impl fmt::Display for FindingId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "F{}", self.0.get())
    }
}

impl Serialize for FindingId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for FindingId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid finding_id `{raw}`")))
    }
}

/// Structured category explaining why a coder disputes a review finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DisputeReason {
    FalsePositive,
    OutOfScope,
    Nitpick,
    WouldRegress,
    CoveredByInvariant,
}

impl DisputeReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FalsePositive => "false_positive",
            Self::OutOfScope => "out_of_scope",
            Self::Nitpick => "nitpick",
            Self::WouldRegress => "would_regress",
            Self::CoveredByInvariant => "covered_by_invariant",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "false_positive" => Some(Self::FalsePositive),
            "out_of_scope" => Some(Self::OutOfScope),
            "nitpick" => Some(Self::Nitpick),
            "would_regress" => Some(Self::WouldRegress),
            "covered_by_invariant" => Some(Self::CoveredByInvariant),
            _ => None,
        }
    }
}

impl fmt::Display for DisputeReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for DisputeReason {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for DisputeReason {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid dispute reason `{raw}`")))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireFixedFindingResponse {
    finding_id: FindingId,
    #[serde(default)]
    note: Option<String>,
}

/// Coder response confirming a prior finding was fixed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireFixedFindingResponse")]
pub struct FixedFindingResponse {
    finding_id: FindingId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

impl FixedFindingResponse {
    pub fn new(finding_id: FindingId, note: Option<&str>) -> Self {
        let clean_note = note
            .map(|n| sanitize_untrusted_text(n, MAX_DISPUTE_RATIONALE_CHARS))
            .filter(|n| !n.is_empty());
        Self {
            finding_id,
            note: clean_note,
        }
    }

    pub const fn finding_id(&self) -> FindingId {
        self.finding_id
    }

    pub fn note(&self) -> Option<&str> {
        self.note.as_deref()
    }
}

impl TryFrom<WireFixedFindingResponse> for FixedFindingResponse {
    type Error = &'static str;

    fn try_from(wire: WireFixedFindingResponse) -> Result<Self, Self::Error> {
        Ok(Self::new(wire.finding_id, wire.note.as_deref()))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireDisputedFindingResponse {
    finding_id: FindingId,
    reason: DisputeReason,
    evidence: String,
    rationale: String,
}

/// Coder pushback disputing a prior finding with concrete cited evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireDisputedFindingResponse")]
pub struct DisputedFindingResponse {
    finding_id: FindingId,
    reason: DisputeReason,
    evidence: String,
    rationale: String,
}

impl DisputedFindingResponse {
    pub fn new(
        finding_id: FindingId,
        reason: DisputeReason,
        evidence: &str,
        rationale: &str,
    ) -> Option<Self> {
        let clean_evidence = sanitize_untrusted_text(evidence, MAX_DISPUTE_EVIDENCE_CHARS);
        let clean_rationale = sanitize_untrusted_text(rationale, MAX_DISPUTE_RATIONALE_CHARS);
        if clean_evidence.is_empty() || clean_rationale.is_empty() {
            return None;
        }
        Some(Self {
            finding_id,
            reason,
            evidence: clean_evidence,
            rationale: clean_rationale,
        })
    }

    pub const fn finding_id(&self) -> FindingId {
        self.finding_id
    }

    pub const fn reason(&self) -> DisputeReason {
        self.reason
    }

    pub fn evidence(&self) -> &str {
        &self.evidence
    }

    pub fn rationale(&self) -> &str {
        &self.rationale
    }
}

impl TryFrom<WireDisputedFindingResponse> for DisputedFindingResponse {
    type Error = &'static str;

    fn try_from(wire: WireDisputedFindingResponse) -> Result<Self, Self::Error> {
        Self::new(
            wire.finding_id,
            wire.reason,
            &wire.evidence,
            &wire.rationale,
        )
        .ok_or("disputed finding requires non-empty evidence and rationale")
    }
}

/// Wrapped-struct enum for one coder response in an `order-up-review-responses` block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoderFindingResponse {
    Fixed(FixedFindingResponse),
    Disputed(DisputedFindingResponse),
}

impl CoderFindingResponse {
    pub const fn finding_id(&self) -> FindingId {
        match self {
            Self::Fixed(item) => item.finding_id(),
            Self::Disputed(item) => item.finding_id(),
        }
    }

    pub const fn as_disputed(&self) -> Option<&DisputedFindingResponse> {
        match self {
            Self::Fixed(_) => None,
            Self::Disputed(item) => Some(item),
        }
    }

    pub const fn disposition_str(&self) -> &'static str {
        match self {
            Self::Fixed(_) => "fixed",
            Self::Disputed(_) => "disputed",
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "disposition", rename_all = "snake_case")]
enum WireCoderFindingResponse {
    Fixed(FixedFindingResponse),
    Disputed(DisputedFindingResponse),
}

impl Serialize for CoderFindingResponse {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let wire = match self {
            Self::Fixed(item) => WireCoderFindingResponse::Fixed(item.clone()),
            Self::Disputed(item) => WireCoderFindingResponse::Disputed(item.clone()),
        };
        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for CoderFindingResponse {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match WireCoderFindingResponse::deserialize(deserializer)? {
            WireCoderFindingResponse::Fixed(item) => Ok(Self::Fixed(item)),
            WireCoderFindingResponse::Disputed(item) => Ok(Self::Disputed(item)),
        }
    }
}

/// Parse and sanitize an untrusted `order-up-review-responses` JSON array.
///
/// Uses the exact same strict tagged [`CoderFindingResponse`] deserializer as
/// direct boundary deserialization (rejecting unknown fields, malformed IDs,
/// or empty evidence/rationale). Malformed entries are skipped; duplicate
/// `finding_id` entries are ignored after the first valid entry; output is
/// capped at [`MAX_CODER_REVIEW_RESPONSES`].
pub fn parse_coder_review_responses(raw: &Value) -> Vec<CoderFindingResponse> {
    let Some(items) = raw.as_array() else {
        return Vec::new();
    };
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for item in items {
        if out.len() >= MAX_CODER_REVIEW_RESPONSES {
            break;
        }
        let Ok(entry) = serde_json::from_value::<CoderFindingResponse>(item.clone()) else {
            continue;
        };
        if seen.insert(entry.finding_id()) {
            out.push(entry);
        }
    }
    out
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireResolutionPayload {
    finding_id: FindingId,
    rationale: String,
}

fn validate_resolution_rationale(raw: &str) -> Option<String> {
    if raw.chars().count() > MAX_RESOLUTION_RATIONALE_CHARS {
        return None;
    }
    if raw.trim().is_empty() {
        return None;
    }
    let sanitized = sanitize_untrusted_text(raw, MAX_RESOLUTION_RATIONALE_CHARS);
    if sanitized.is_empty() {
        return None;
    }
    Some(sanitized)
}

/// Reviewer accepted a coder's dispute after verifying code/requirements.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireResolutionPayload")]
pub struct AcceptedDispute {
    finding_id: FindingId,
    rationale: String,
}

impl AcceptedDispute {
    pub fn new(finding_id: FindingId, rationale: &str) -> Option<Self> {
        Some(Self {
            finding_id,
            rationale: validate_resolution_rationale(rationale)?,
        })
    }

    pub const fn finding_id(&self) -> FindingId {
        self.finding_id
    }

    pub fn rationale(&self) -> &str {
        &self.rationale
    }
}

impl TryFrom<WireResolutionPayload> for AcceptedDispute {
    type Error = &'static str;

    fn try_from(wire: WireResolutionPayload) -> Result<Self, Self::Error> {
        Self::new(wire.finding_id, &wire.rationale)
            .ok_or("dispute resolution rationale must be 1..=400 chars")
    }
}

/// Reviewer upheld the original finding with concrete counter-evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireResolutionPayload")]
pub struct UpheldDispute {
    finding_id: FindingId,
    rationale: String,
}

impl UpheldDispute {
    pub fn new(finding_id: FindingId, rationale: &str) -> Option<Self> {
        Some(Self {
            finding_id,
            rationale: validate_resolution_rationale(rationale)?,
        })
    }

    pub const fn finding_id(&self) -> FindingId {
        self.finding_id
    }

    pub fn rationale(&self) -> &str {
        &self.rationale
    }
}

impl TryFrom<WireResolutionPayload> for UpheldDispute {
    type Error = &'static str;

    fn try_from(wire: WireResolutionPayload) -> Result<Self, Self::Error> {
        Self::new(wire.finding_id, &wire.rationale)
            .ok_or("dispute resolution rationale must be 1..=400 chars")
    }
}

/// Wrapped-struct enum for one primary/second reviewer adjudication of a coder dispute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisputeResolution {
    Accept(AcceptedDispute),
    Uphold(UpheldDispute),
}

impl DisputeResolution {
    pub const fn finding_id(&self) -> FindingId {
        match self {
            Self::Accept(item) => item.finding_id(),
            Self::Uphold(item) => item.finding_id(),
        }
    }

    pub fn rationale(&self) -> &str {
        match self {
            Self::Accept(item) => item.rationale(),
            Self::Uphold(item) => item.rationale(),
        }
    }

    pub const fn is_upheld(&self) -> bool {
        matches!(self, Self::Uphold(_))
    }

    pub const fn is_accepted(&self) -> bool {
        matches!(self, Self::Accept(_))
    }

    pub const fn decision_str(&self) -> &'static str {
        match self {
            Self::Accept(_) => "accept",
            Self::Uphold(_) => "uphold",
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
enum WireDisputeResolution {
    Accept(AcceptedDispute),
    Uphold(UpheldDispute),
}

impl Serialize for DisputeResolution {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let wire = match self {
            Self::Accept(item) => WireDisputeResolution::Accept(item.clone()),
            Self::Uphold(item) => WireDisputeResolution::Uphold(item.clone()),
        };
        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for DisputeResolution {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match WireDisputeResolution::deserialize(deserializer)? {
            WireDisputeResolution::Accept(item) => Ok(Self::Accept(item)),
            WireDisputeResolution::Uphold(item) => Ok(Self::Uphold(item)),
        }
    }
}

/// Tie-breaker sided with the coder on a deadlocked finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireResolutionPayload")]
pub struct TieBreakerAcceptCoder {
    finding_id: FindingId,
    rationale: String,
}

impl TieBreakerAcceptCoder {
    pub fn new(finding_id: FindingId, rationale: &str) -> Option<Self> {
        Some(Self {
            finding_id,
            rationale: validate_resolution_rationale(rationale)?,
        })
    }

    pub const fn finding_id(&self) -> FindingId {
        self.finding_id
    }

    pub fn rationale(&self) -> &str {
        &self.rationale
    }
}

impl TryFrom<WireResolutionPayload> for TieBreakerAcceptCoder {
    type Error = &'static str;

    fn try_from(wire: WireResolutionPayload) -> Result<Self, Self::Error> {
        Self::new(wire.finding_id, &wire.rationale)
            .ok_or("tie-breaker resolution rationale must be 1..=400 chars")
    }
}

/// Tie-breaker sided with the primary reviewer on a deadlocked finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireResolutionPayload")]
pub struct TieBreakerUpholdReviewer {
    finding_id: FindingId,
    rationale: String,
}

impl TieBreakerUpholdReviewer {
    pub fn new(finding_id: FindingId, rationale: &str) -> Option<Self> {
        Some(Self {
            finding_id,
            rationale: validate_resolution_rationale(rationale)?,
        })
    }

    pub const fn finding_id(&self) -> FindingId {
        self.finding_id
    }

    pub fn rationale(&self) -> &str {
        &self.rationale
    }
}

impl TryFrom<WireResolutionPayload> for TieBreakerUpholdReviewer {
    type Error = &'static str;

    fn try_from(wire: WireResolutionPayload) -> Result<Self, Self::Error> {
        Self::new(wire.finding_id, &wire.rationale)
            .ok_or("tie-breaker resolution rationale must be 1..=400 chars")
    }
}

/// Wrapped-struct enum for one tie-breaker ruling on a deadlocked finding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TieBreakerResolution {
    AcceptCoder(TieBreakerAcceptCoder),
    UpholdReviewer(TieBreakerUpholdReviewer),
}

impl TieBreakerResolution {
    pub const fn finding_id(&self) -> FindingId {
        match self {
            Self::AcceptCoder(item) => item.finding_id(),
            Self::UpholdReviewer(item) => item.finding_id(),
        }
    }

    pub fn rationale(&self) -> &str {
        match self {
            Self::AcceptCoder(item) => item.rationale(),
            Self::UpholdReviewer(item) => item.rationale(),
        }
    }

    pub const fn is_accept_coder(&self) -> bool {
        matches!(self, Self::AcceptCoder(_))
    }

    pub const fn is_uphold_reviewer(&self) -> bool {
        matches!(self, Self::UpholdReviewer(_))
    }

    pub const fn decision_str(&self) -> &'static str {
        match self {
            Self::AcceptCoder(_) => "accept_coder",
            Self::UpholdReviewer(_) => "uphold_reviewer",
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
enum WireTieBreakerResolution {
    AcceptCoder(TieBreakerAcceptCoder),
    UpholdReviewer(TieBreakerUpholdReviewer),
}

impl Serialize for TieBreakerResolution {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let wire = match self {
            Self::AcceptCoder(item) => WireTieBreakerResolution::AcceptCoder(item.clone()),
            Self::UpholdReviewer(item) => WireTieBreakerResolution::UpholdReviewer(item.clone()),
        };
        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TieBreakerResolution {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match WireTieBreakerResolution::deserialize(deserializer)? {
            WireTieBreakerResolution::AcceptCoder(item) => Ok(Self::AcceptCoder(item)),
            WireTieBreakerResolution::UpholdReviewer(item) => Ok(Self::UpholdReviewer(item)),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireTieBreakerVerdict {
    resolutions: Vec<TieBreakerResolution>,
    summary: String,
}

/// Validated structured verdict emitted by an independent tie-breaker reviewer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireTieBreakerVerdict")]
pub struct TieBreakerVerdict {
    resolutions: Vec<TieBreakerResolution>,
    summary: String,
}

impl TieBreakerVerdict {
    pub fn new(resolutions: Vec<TieBreakerResolution>, summary: &str) -> Option<Self> {
        if summary.chars().count() > MAX_TIE_BREAKER_SUMMARY_CHARS {
            return None;
        }
        if resolutions.is_empty() || summary.trim().is_empty() {
            return None;
        }
        let clean_summary = sanitize_untrusted_text(summary, MAX_TIE_BREAKER_SUMMARY_CHARS);
        if clean_summary.is_empty() {
            return None;
        }
        let mut seen = BTreeSet::new();
        for res in &resolutions {
            if !seen.insert(res.finding_id()) {
                return None;
            }
        }
        Some(Self {
            resolutions,
            summary: clean_summary,
        })
    }

    pub fn resolutions(&self) -> &[TieBreakerResolution] {
        &self.resolutions
    }

    pub fn summary(&self) -> &str {
        &self.summary
    }
}

impl TryFrom<WireTieBreakerVerdict> for TieBreakerVerdict {
    type Error = &'static str;

    fn try_from(wire: WireTieBreakerVerdict) -> Result<Self, Self::Error> {
        Self::new(wire.resolutions, &wire.summary)
            .ok_or("tie-breaker verdict requires unique resolutions and a 1..=600 char summary")
    }
}

/// Independence tier achieved by a selected tie-breaker actor relative to the
/// coder and every prior reviewer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TieBreakerIndependence {
    /// Model family differs from both the coder and every prior reviewer.
    ThirdPartyFamily,
    /// Model family differs from the coder, and exact model differs from every reviewer.
    OtherModelDifferentFamilyFromCoder,
    /// Exact model differs from both the coder and every prior reviewer.
    OtherModel,
}

impl TieBreakerIndependence {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ThirdPartyFamily => "third-party-family",
            Self::OtherModelDifferentFamilyFromCoder => "other-model-non-coder-family",
            Self::OtherModel => "other-model",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "third-party-family" => Some(Self::ThirdPartyFamily),
            "other-model-non-coder-family" => Some(Self::OtherModelDifferentFamilyFromCoder),
            "other-model" => Some(Self::OtherModel),
            _ => None,
        }
    }
}

impl Serialize for TieBreakerIndependence {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for TieBreakerIndependence {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).ok_or_else(|| {
            serde::de::Error::custom(format!("invalid tie-breaker independence `{raw}`"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn finding_id_enforces_constructor_and_parser_parity() {
        for idx in 0..MAX_FINDING_ID as usize {
            let id = FindingId::from_zero_based(idx).unwrap();
            assert_eq!(id.zero_based_index(), idx);
            assert_eq!(id.number(), (idx + 1) as u32);
            let encoded = id.to_string();
            assert_eq!(FindingId::parse(&encoded), Some(id));
            let json = serde_json::to_string(&id).unwrap();
            assert_eq!(serde_json::from_str::<FindingId>(&json).unwrap(), id);
        }
        assert!(FindingId::from_zero_based(MAX_FINDING_ID as usize).is_none());
        for invalid in [
            "", "F", "F0", "F01", "f1", "F101", "F1 ", " F1", "F1\n", "1",
        ] {
            assert!(
                FindingId::parse(invalid).is_none(),
                "expected `{invalid}` to be rejected"
            );
            assert!(
                serde_json::from_value::<FindingId>(json!(invalid)).is_err(),
                "expected JSON `{invalid}` to fail deserialization"
            );
        }
    }

    #[test]
    fn direct_deserialization_matches_validating_constructors() {
        // Direct DisputedFindingResponse rejects empty evidence/rationale and unknown fields,
        // and sanitizes control chars / backticks just like `DisputedFindingResponse::new`.
        assert!(serde_json::from_value::<DisputedFindingResponse>(json!({
            "finding_id": "F1",
            "reason": "false_positive",
            "evidence": "   ",
            "rationale": "ok"
        }))
        .is_err());
        assert!(serde_json::from_value::<DisputedFindingResponse>(json!({
            "finding_id": "F1",
            "reason": "false_positive",
            "evidence": "src/lib.rs:1",
            "rationale": "ok",
            "unexpected": true
        }))
        .is_err());
        let direct: DisputedFindingResponse = serde_json::from_value(json!({
            "finding_id": "F1",
            "reason": "false_positive",
            "evidence": "src/lib.rs:1\n```evil",
            "rationale": "Uses `Type::parse`\nline2"
        }))
        .unwrap();
        assert_eq!(
            direct,
            DisputedFindingResponse::new(
                FindingId::parse("F1").unwrap(),
                DisputeReason::FalsePositive,
                "src/lib.rs:1\n```evil",
                "Uses `Type::parse`\nline2",
            )
            .unwrap()
        );
        assert!(!direct.evidence().contains('\n'));
        assert!(!direct.evidence().contains('`'));

        // Direct resolution payloads reject empty/oversized (including whitespace-padded)
        // rationales and unknown fields.
        let too_long = "x".repeat(MAX_RESOLUTION_RATIONALE_CHARS + 1);
        let padded_too_long = format!(" {} ", "x".repeat(MAX_RESOLUTION_RATIONALE_CHARS));
        for bad_rationale in ["", "   ", too_long.as_str(), padded_too_long.as_str()] {
            let payload = json!({"finding_id": "F1", "rationale": bad_rationale});
            assert!(serde_json::from_value::<AcceptedDispute>(payload.clone()).is_err());
            assert!(serde_json::from_value::<UpheldDispute>(payload.clone()).is_err());
            assert!(serde_json::from_value::<TieBreakerAcceptCoder>(payload.clone()).is_err());
            assert!(serde_json::from_value::<TieBreakerUpholdReviewer>(payload).is_err());
        }
        let padded_summary = format!(" {} ", "s".repeat(MAX_TIE_BREAKER_SUMMARY_CHARS));
        assert!(serde_json::from_value::<TieBreakerVerdict>(json!({
            "resolutions": [{"finding_id": "F1", "decision": "accept_coder", "rationale": "ok"}],
            "summary": padded_summary
        }))
        .is_err());
        assert!(serde_json::from_value::<TieBreakerAcceptCoder>(json!({
            "finding_id": "F1",
            "rationale": "ok",
            "extra": 1
        }))
        .is_err());
        assert!(serde_json::from_value::<TieBreakerVerdict>(json!({
            "resolutions": [],
            "summary": "empty resolutions rejected"
        }))
        .is_err());
    }

    #[test]
    fn parse_coder_review_responses_matches_strict_deserializer_and_caps() {
        let raw = json!([
            {
                "finding_id": "F1",
                "disposition": "disputed",
                "reason": "false_positive",
                "evidence": "src/lib.rs:42\n```ignore\n",
                "rationale": "Caller already validates non-empty input via `Type::parse`.\nLine 2"
            },
            {
                "finding_id": "F1",
                "disposition": "fixed",
                "note": "duplicate id must be ignored"
            },
            {
                "finding_id": "F2",
                "disposition": "fixed",
                "note": "Added boundary check"
            },
            {
                "finding_id": "F3",
                "disposition": "fixed",
                "unknown_field": "must be rejected like tagged deserializer"
            },
            {
                "finding_id": "F4",
                "disposition": "disputed",
                "reason": "nitpick",
                "evidence": "   ",
                "rationale": "empty evidence skipped"
            },
            {
                "finding_id": "F0",
                "disposition": "fixed"
            }
        ]);
        let parsed = parse_coder_review_responses(&raw);
        assert_eq!(parsed.len(), 2);
        let disputed = parsed[0].as_disputed().expect("F1 is disputed");
        assert_eq!(disputed.finding_id().to_string(), "F1");
        assert_eq!(disputed.reason(), DisputeReason::FalsePositive);
        assert!(!disputed.evidence().contains('\n'));
        assert!(!disputed.evidence().contains('`'));
        assert!(!disputed.rationale().contains('\n'));
        assert!(!disputed.rationale().contains('`'));
        assert_eq!(parsed[1].finding_id().to_string(), "F2");
        assert!(parsed[1].as_disputed().is_none());

        let round_tripped: Vec<CoderFindingResponse> =
            serde_json::from_value(serde_json::to_value(&parsed).unwrap()).unwrap();
        assert_eq!(round_tripped, parsed);
    }

    #[test]
    fn parse_coder_review_responses_enforces_item_cap() {
        let items: Vec<Value> = (1..=30)
            .map(|n| json!({"finding_id": format!("F{n}"), "disposition": "fixed"}))
            .collect();
        let parsed = parse_coder_review_responses(&Value::Array(items));
        assert_eq!(parsed.len(), MAX_CODER_REVIEW_RESPONSES);
    }

    #[test]
    fn dispute_and_tie_breaker_resolutions_round_trip() {
        let f1 = FindingId::parse("F1").unwrap();
        let f2 = FindingId::parse("F2").unwrap();
        let rev = vec![
            DisputeResolution::Accept(AcceptedDispute::new(f1, "Verified in parser.").unwrap()),
            DisputeResolution::Uphold(UpheldDispute::new(f2, "Null still panics at L90.").unwrap()),
        ];
        let v = serde_json::to_value(&rev).unwrap();
        assert_eq!(v[0]["decision"], "accept");
        assert_eq!(v[1]["decision"], "uphold");
        let back: Vec<DisputeResolution> = serde_json::from_value(v).unwrap();
        assert_eq!(back, rev);

        let tb = TieBreakerVerdict::new(
            vec![
                TieBreakerResolution::AcceptCoder(
                    TieBreakerAcceptCoder::new(f1, "Checked invariant; unreachable.").unwrap(),
                ),
                TieBreakerResolution::UpholdReviewer(
                    TieBreakerUpholdReviewer::new(f2, "Confirmed crash path.").unwrap(),
                ),
            ],
            "Accepted F1 and upheld F2.",
        )
        .unwrap();
        let tv = serde_json::to_value(&tb).unwrap();
        assert_eq!(tv["resolutions"][0]["decision"], "accept_coder");
        assert_eq!(tv["resolutions"][1]["decision"], "uphold_reviewer");
        let tb_back: TieBreakerVerdict = serde_json::from_value(tv).unwrap();
        assert_eq!(tb_back, tb);
    }

    #[test]
    fn boundary_length_truncation_round_trips_losslessly() {
        // Place a space right at the exact char boundary (`MAX_DISPUTE_EVIDENCE_CHARS`).
        let mut raw_evidence = "a".repeat(MAX_DISPUTE_EVIDENCE_CHARS - 1);
        raw_evidence.push_str(" trailing-words-beyond-limit");
        let f1 = FindingId::parse("F1").unwrap();
        let disputed = DisputedFindingResponse::new(
            f1,
            DisputeReason::FalsePositive,
            &raw_evidence,
            &raw_evidence,
        )
        .unwrap();
        assert!(!disputed.evidence().ends_with(' '));
        assert!(!disputed.rationale().ends_with(' '));
        let wire = serde_json::to_value(&disputed).unwrap();
        let back: DisputedFindingResponse = serde_json::from_value(wire).unwrap();
        assert_eq!(back, disputed);

        let fixed = FixedFindingResponse::new(f1, Some(&raw_evidence));
        assert!(!fixed.note().unwrap().ends_with(' '));
        let fixed_back: FixedFindingResponse =
            serde_json::from_value(serde_json::to_value(&fixed).unwrap()).unwrap();
        assert_eq!(fixed_back, fixed);
    }

    #[test]
    fn sanitize_untrusted_text_scrubs_control_and_backtick_quoted_secrets_idempotently() {
        let token = "eyJhbGciOiJIUzI1NiJ9.supersecrettokenvalue1234567890";
        for raw in [
            format!("Authorization: Bearer\n{token}"),
            format!("Authorization:\tBearer\r\n{token}"),
            format!("Bearer\x0b{token}"),
            format!("Authorization: Bearer `{token}`"),
            format!("Authorization: Bearer ` {token}`"),
            format!("Authorization: Bearer \"{token}\""),
            format!("Authorization: Bearer '{token}'"),
            format!("Authorization: Basic \"{token}\""),
            format!("Authorization: Basic '{token}'"),
            format!("token: Bearer \"{token}\""),
            format!("token: Bearer \" {token}\""),
            format!("token: Bearer ' {token}'"),
            format!("token: Bearer ` {token}`"),
            format!("Authorization: Bearer \" {token}\""),
            format!("token: Bearer '{token}'"),
            format!("token: Bearer `{token}`"),
            format!("token=\"Bearer {token}\""),
            format!("`Bearer {token}`"),
            format!("token=`{token}`"),
            format!("`token`=`{token}`"),
            format!("`api_key`: `{token}`"),
        ] {
            let once = sanitize_untrusted_text(&raw, MAX_DISPUTE_RATIONALE_CHARS);
            assert!(
                !once.contains(token),
                "expected secret in `{raw}` to be scrubbed: {once:?}"
            );
            assert!(
                !once.contains('`'),
                "backticks must be neutralized: {once:?}"
            );
            let twice = sanitize_untrusted_text(&once, MAX_DISPUTE_RATIONALE_CHARS);
            assert_eq!(twice, once, "sanitization must be idempotent");

            let f1 = FindingId::parse("F1").unwrap();
            let disputed =
                DisputedFindingResponse::new(f1, DisputeReason::FalsePositive, &raw, &raw).unwrap();
            assert!(!disputed.evidence().contains(token));
            assert!(!disputed.rationale().contains(token));
            let wire = serde_json::to_value(&disputed).unwrap();
            let back: DisputedFindingResponse = serde_json::from_value(wire).unwrap();
            assert_eq!(back, disputed);

            // Reviewer dispute resolutions and tie-breaker verdicts must also scrub
            // secrets on construction and round-trip losslessly.
            let accepted = AcceptedDispute::new(f1, &raw).unwrap();
            let upheld = UpheldDispute::new(f1, &raw).unwrap();
            let tb_accept = TieBreakerAcceptCoder::new(f1, &raw).unwrap();
            let tb_uphold = TieBreakerUpholdReviewer::new(f1, &raw).unwrap();
            let tb_verdict = TieBreakerVerdict::new(
                vec![TieBreakerResolution::AcceptCoder(tb_accept.clone())],
                &raw,
            )
            .unwrap();
            for text in [
                accepted.rationale(),
                upheld.rationale(),
                tb_accept.rationale(),
                tb_uphold.rationale(),
                tb_verdict.summary(),
            ] {
                assert!(!text.contains(token), "credential leaked in `{text}`");
                assert!(!text.contains('`'), "backtick leaked in `{text}`");
            }
            let tb_back: TieBreakerVerdict =
                serde_json::from_value(serde_json::to_value(&tb_verdict).unwrap()).unwrap();
            assert_eq!(tb_back, tb_verdict);
        }
    }

    #[test]
    fn truncation_of_prose_bearer_phrase_is_idempotent_across_serialization() {
        let f1 = FindingId::parse("F1").unwrap();
        for prefix_len in 220..=236 {
            let note = format!("{} bearer token", "a".repeat(prefix_len));
            let once = sanitize_untrusted_text(&note, MAX_DISPUTE_RATIONALE_CHARS);
            let twice = sanitize_untrusted_text(&once, MAX_DISPUTE_RATIONALE_CHARS);
            assert_eq!(
                twice, once,
                "bounded sanitization must be idempotent at prefix_len={prefix_len}"
            );
            let fixed = FixedFindingResponse::new(f1, Some(&note));
            let wire = serde_json::to_value(CoderFindingResponse::Fixed(fixed.clone())).unwrap();
            let round_tripped: CoderFindingResponse = serde_json::from_value(wire).unwrap();
            assert_eq!(
                round_tripped,
                CoderFindingResponse::Fixed(fixed),
                "FixedFindingResponse must round-trip identically at prefix_len={prefix_len}"
            );
        }
    }
}
