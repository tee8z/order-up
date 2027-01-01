use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use order_up_core::assumptions::{parse_assumptions, Assumption, MAX_ASSUMPTIONS};
use order_up_core::model::REVIEW_INTERRUPTED;
use order_up_core::review_disputes::{
    parse_coder_review_responses, CoderFindingResponse, DisputeResolution, FindingId,
    TieBreakerVerdict, MAX_RESOLUTION_RATIONALE_CHARS, MAX_TIE_BREAKER_SUMMARY_CHARS,
};
use order_up_core::usage::{EfficiencyCategory, EfficiencyImpact, EfficiencyRating};
pub use order_up_core::usage::{SessionChurnStats, SessionUsage};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::command::{run_checked, CommandRunner, CommandSpec};
use crate::error::{AdapterError, AdapterResult};

/// Default installed Paseo CLI binary path on `builder`.
pub const DEFAULT_PASEO_CLI: &str = "/run/current-system/sw/bin/paseo";

/// Maximum UTF-8 byte length accepted for a recovered structured verdict.
pub const MAX_VERDICT_BYTES: usize = 64 * 1024;

/// Maximum UTF-8 character length accepted for a finding's `rule_ref`.
pub const MAX_RULE_REF_CHARS: usize = 200;

/// Maximum UTF-8 character length accepted for an efficiency summary.
pub const MAX_EFFICIENCY_SUMMARY_CHARS: usize = 600;

/// Maximum UTF-8 character length accepted for an efficiency suggestion target.
pub const MAX_EFFICIENCY_TARGET_CHARS: usize = 200;

/// Maximum UTF-8 character length accepted for an efficiency suggestion summary.
pub const MAX_EFFICIENCY_SUGGESTION_CHARS: usize = 500;

/// Maximum number of efficiency suggestions accepted per structured review verdict.
pub const MAX_EFFICIENCY_SUGGESTIONS: usize = 10;

/// Paseo session label keys in the `order-up.*` and `kitchen.*` namespaces.
pub const LABEL_RUN: &str = "order-up.run";
pub const LABEL_SESSION: &str = "order-up.session";
pub const LABEL_ROLE: &str = "order-up.role";
pub const LABEL_REVIEW: &str = "order-up.review";
pub const LABEL_HEAD: &str = "order-up.head";
pub const LABEL_WATCHER_RUN: &str = "order-up.watcher-run";

pub fn former_label(key: &str) -> Option<&'static str> {
    match key {
        LABEL_RUN => Some("kitchen.run"),
        LABEL_SESSION => Some("kitchen.session"),
        LABEL_ROLE => Some("kitchen.role"),
        LABEL_REVIEW => Some("kitchen.review"),
        LABEL_HEAD => Some("kitchen.head"),
        _ => None,
    }
}

/// Terminal provider failure category permitting cooldown + failover.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderFailure {
    Authentication,
    Quota,
    ModelDowngrade,
}

impl ProviderFailure {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Authentication => "authentication",
            Self::Quota => "quota",
            Self::ModelDowngrade => "model_downgrade",
        }
    }
}

/// Canonical model base identity for comparing a requested model against an
/// upstream-served `modelVersion` or Paseo runtime model string.
///
/// Strips resource prefixes (`models/`, `publishers/google/models/`), optional
/// context/routing suffixes (`[1m]`, `:nitro`), an optional leading `gemini-`
/// prefix (Google's `modelVersion` can report `3.1-flash-lite-05-2026` without
/// `gemini-`), and trailing non-tier qualifiers (effort levels such as `-high`
/// / `-xhigh`, release tags such as `-preview` / `-latest`, and date/revision
/// snapshots such as `-05-2026` / `-2026-05-01` / `-001`).
///
/// Tier tokens (`-lite`, `-mini`, `-nano`, `-flash`, `-pro`, `-ultra`, `-neon`,
/// `-carbon`, `-argon`, `-hydrogen`) are never stripped, so downgrading from
/// `gemini-4-neon-high` to `3.1-flash-lite-05-2026` or from `gemini-2.5-flash`
/// to `gemini-2.5-flash-lite` always produces distinct bases.
pub fn canonical_model_base(raw: &str) -> String {
    let tail = raw.trim().rsplit('/').next().unwrap_or("").trim();
    let lower = tail.to_ascii_lowercase();
    let without_ctx = match lower.rfind('[') {
        Some(idx) if lower.ends_with(']') => &lower[..idx],
        _ => lower.as_str(),
    };
    let without_route = match without_ctx.rsplit_once(':') {
        Some((
            prefix,
            "nitro" | "free" | "floor" | "online" | "extended" | "thinking" | "beta",
        )) => prefix,
        _ => without_ctx,
    };
    let mut base = without_route
        .strip_prefix("gemini-")
        .unwrap_or(without_route);

    loop {
        let before = base;
        for suffix in [
            "-minimal",
            "-low",
            "-medium",
            "-high",
            "-xhigh",
            "-max",
            "-thinking",
            "-tiered",
            "-preview",
            "-exp",
            "-latest",
            "-stable",
            "-beta",
            "-alpha",
        ] {
            if let Some(stripped) = base.strip_suffix(suffix) {
                if !stripped.is_empty() {
                    base = stripped;
                }
            }
        }
        if let Some(stripped) = strip_trailing_date_or_revision(base) {
            base = stripped;
        }
        if base == before {
            break;
        }
    }
    base.to_owned()
}

fn is_ascii_digits(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_digit())
}

fn strip_trailing_date_or_revision(s: &str) -> Option<&str> {
    let parts: Vec<&str> = s.split('-').collect();
    // -YYYY-MM-DD
    if parts.len() >= 4
        && is_ascii_digits(parts[parts.len() - 3], 4)
        && is_ascii_digits(parts[parts.len() - 2], 2)
        && is_ascii_digits(parts[parts.len() - 1], 2)
    {
        let cut = parts[parts.len() - 3].len()
            + parts[parts.len() - 2].len()
            + parts[parts.len() - 1].len()
            + 3;
        return (s.len() > cut).then(|| &s[..s.len() - cut]);
    }
    // -MM-YYYY, -YYYY-MM, or -MM-DD
    if parts.len() >= 3 {
        let a = parts[parts.len() - 2];
        let b = parts[parts.len() - 1];
        let two_part_date = (is_ascii_digits(a, 2) && is_ascii_digits(b, 4))
            || (is_ascii_digits(a, 4) && is_ascii_digits(b, 2))
            || (is_ascii_digits(a, 2) && is_ascii_digits(b, 2));
        if two_part_date {
            let cut = a.len() + b.len() + 2;
            return (s.len() > cut).then(|| &s[..s.len() - cut]);
        }
    }
    // -YYYYMMDD or -NNN (3-digit revision like -001)
    if parts.len() >= 2 {
        let last = parts[parts.len() - 1];
        if is_ascii_digits(last, 8) || is_ascii_digits(last, 3) {
            let cut = last.len() + 1;
            return (s.len() > cut).then(|| &s[..s.len() - cut]);
        }
    }
    None
}

/// Returns `true` when `served` matches the base model family/tier requested in
/// `requested`.
///
/// Blank inputs return `true` when `requested` is blank (no model pinned) and
/// `false` when `requested` is non-empty but `served` is blank.
pub fn model_version_matches(requested: &str, served: &str) -> bool {
    let req = canonical_model_base(requested);
    if req.is_empty() {
        return true;
    }
    let got = canonical_model_base(served);
    if got.is_empty() {
        return false;
    }
    if req.starts_with("model_placeholder_") {
        return !got.contains("flash-lite");
    }
    req == got
}

/// Returns an explanatory mismatch string when a non-empty `observed` model
/// diverges from a non-empty `requested` model.
pub fn observed_model_mismatch(requested: &str, observed: &str) -> Option<String> {
    let req = requested.trim();
    let obs = observed.trim();
    if req.is_empty() || obs.is_empty() || model_version_matches(req, obs) {
        return None;
    }
    Some(format!(
        "Silent model downgrade rejected: requested {req}, observed {obs}"
    ))
}

/// Inspect a Paseo envelope or timeline item for a served/observed model field
/// that diverges from `requested_model`.
pub fn envelope_observed_model(value: &Value) -> Option<&str> {
    value
        .get("modelVersion")
        .or_else(|| value.get("model_version"))
        .or_else(|| value.pointer("/runtimeInfo/modelVersion"))
        .or_else(|| value.pointer("/runtimeInfo/model"))
        .or_else(|| value.get("model"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Inspect the latest turn's timeline items for any observed `modelVersion` or
/// `model` metadata that diverges from `requested_model`.
pub fn provider_turn_model_downgrade(requested_model: &str, items: &[Value]) -> Option<String> {
    if requested_model.trim().is_empty() {
        return None;
    }
    let turn = items
        .rsplit(|item| item.get("type").and_then(Value::as_str) == Some("user_message"))
        .next()
        .unwrap_or(items);
    for item in turn.iter().rev() {
        if let Some(obs) = envelope_observed_model(item) {
            if let Some(reason) = observed_model_mismatch(requested_model, obs) {
                return Some(reason);
            }
        }
    }
    None
}

/// Whether lowercased provider error/notice text names a silent model downgrade
/// rejection or upstream downgraded-endpoint failure.
fn names_model_downgrade(lower: &str) -> bool {
    static DOWNGRADE_RE: OnceLock<Regex> = OnceLock::new();
    DOWNGRADE_RE
        .get_or_init(|| {
            Regex::new(
                r"\b(silent model downgrade|model_version_mismatch|downgraded_endpoint_exhausted|silently fell back to)\b",
            )
            .expect("valid model downgrade regex")
        })
        .is_match(lower)
}

/// Classify a terminal Paseo daemon wait error (`agents.py::failure_reason`).
///
/// Only `status == "error"` can trigger a provider cooldown; idle agent text
/// never qualifies.
pub fn classify_provider_failure(status: &str, message: &str) -> Option<ProviderFailure> {
    if status != "error" {
        return None;
    }
    let truncated: String = message.chars().take(4096).collect();
    let lower = truncated.to_lowercase();

    static AUTH_RE: OnceLock<Regex> = OnceLock::new();
    let auth_re = AUTH_RE.get_or_init(|| {
        Regex::new(
            r"\b(invalid_api_key|authentication_error|invalid api key|authentication failed|not logged in|incorrect api key|invalid authentication token|401 unauthorized|your access token could not be refreshed)\b",
        )
        .expect("valid auth failure regex")
    });
    if auth_re.is_match(&lower) {
        return Some(ProviderFailure::Authentication);
    }

    if names_model_downgrade(&lower) {
        return Some(ProviderFailure::ModelDowngrade);
    }

    if names_quota_limit(&lower) {
        return Some(ProviderFailure::Quota);
    }
    None
}

/// Whether lowercased provider text names a usage, credit, or rate limit.
fn names_quota_limit(lower: &str) -> bool {
    static QUOTA_RE: OnceLock<Regex> = OnceLock::new();
    QUOTA_RE
        .get_or_init(|| {
            Regex::new(
                r"\b(insufficient_quota|usage_limit_reached|rate_limit_error|rate_limit_exceeded|usage limit reached|rate limit exceeded|exceeded your current quota|hit your usage limit|credit balance is too low|out of credits|you['’]ve hit your (?:session|usage) limit|429 too many requests|(?:individual|daily|usage) quota reached)\b",
            )
            .expect("valid quota failure regex")
        })
        .is_match(lower)
}

/// Longest banner treated as a provider notice rather than model prose.
const PROVIDER_NOTICE_MAX_CHARS: usize = 400;

/// Classify a coder turn that ended `idle` on a provider usage-limit or
/// silent-model-downgrade banner.
///
/// Some providers (the Antigravity CLI) do not fail the turn when the account
/// runs out of quota or when the local `gemini-guard` rejects a silent model
/// downgrade. They print a `⚠ ...` notice as the final assistant message and go
/// idle, which leaves a half-edited checkout that verification then misreads.
/// Only a short final assistant message that starts with the `⚠` banner marker,
/// with no tool call after it, qualifies. A coder that quotes or discusses
/// quota or downgrade text in prose never does.
pub fn provider_limit_notice(items: &[Value]) -> Option<ProviderFailure> {
    // A later user message means the agent was prompted again after the
    // banner, so the banner no longer describes the current turn.
    let last = items.iter().rev().find(|item| {
        matches!(
            item.get("type").and_then(Value::as_str),
            Some("assistant_message" | "tool_call" | "user_message")
        )
    })?;
    if last.get("type").and_then(Value::as_str) != Some("assistant_message") {
        return None;
    }
    let banner = last
        .get("text")
        .and_then(Value::as_str)?
        .trim()
        .strip_prefix('⚠')?
        .trim_start_matches('\u{fe0f}')
        .trim_start();
    if banner.chars().count() > PROVIDER_NOTICE_MAX_CHARS {
        return None;
    }
    let lower = banner.to_lowercase();
    if names_model_downgrade(&lower) {
        return Some(ProviderFailure::ModelDowngrade);
    }
    names_quota_limit(&lower).then_some(ProviderFailure::Quota)
}

/// Look up one session label under its `order-up.*` or `kitchen.*` name.
pub fn session_label<'a>(labels: &'a BTreeMap<String, String>, key: &str) -> Option<&'a str> {
    labels
        .get(key)
        .map(String::as_str)
        .or_else(|| former_label(key).and_then(|old| labels.get(old).map(String::as_str)))
}

/// Whether a session carries every requested label under current or former names.
pub fn carries_labels(
    labels: &BTreeMap<String, String>,
    wanted: &BTreeMap<String, String>,
) -> bool {
    wanted
        .iter()
        .all(|(k, v)| session_label(labels, k) == Some(v.as_str()))
}

/// Merge results from dual `order-up.*` and `kitchen.*` queries: deduplicate overlap
/// between the two queries without collapsing distinct claimants inside one answer.
pub fn merge_dual_query_sessions(
    current: Vec<SessionSummary>,
    former: Vec<SessionSummary>,
) -> Vec<SessionSummary> {
    let seen: BTreeSet<String> = current.iter().map(|s| s.id.clone()).collect();
    let mut merged = current;
    for session in former {
        if !seen.contains(&session.id) {
            merged.push(session);
        }
    }
    merged
}

/// Preserve deliberation order on the wire without enabling preserve_order for
/// every serde_json user (which would change canonical hashes elsewhere).
#[derive(Serialize)]
pub struct OrderedSchema<'a> {
    #[serde(rename = "type")]
    kind: &'a Value,
    #[serde(rename = "additionalProperties")]
    additional_properties: &'a Value,
    required: &'a Value,
    #[serde(serialize_with = "serialize_review_properties")]
    properties: &'a Value,
}

pub fn ordered_review_schema(schema: &Value) -> OrderedSchema<'_> {
    OrderedSchema {
        kind: &schema["type"],
        additional_properties: &schema["additionalProperties"],
        required: &schema["required"],
        properties: &schema["properties"],
    }
}

fn serialize_review_properties<S: serde::Serializer>(
    properties: &Value,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    use serde::ser::SerializeMap;
    let fields = properties.as_object().expect("review schema object");
    let mut map = serializer.serialize_map(Some(fields.len()))?;
    let first = [
        "findings",
        "test_integrity",
        "within_task_scope",
        "browser_criteria",
    ];
    for key in first {
        if let Some(value) = fields.get(key) {
            map.serialize_entry(key, value)?;
        }
    }
    for (key, value) in fields {
        if key != "verdict" && !first.contains(&key.as_str()) {
            map.serialize_entry(key, value)?;
        }
    }
    map.serialize_entry("verdict", &properties["verdict"])?;
    map.end()
}

/// Build the structured review JSON Schema (`review.py::verdict_schema`).
pub fn verdict_schema(browser_criteria: &[String]) -> Value {
    verdict_schema_with_decisions(browser_criteria, false)
}

/// Build the structured review JSON Schema, optionally requiring `decisions_honored`
/// when resolved owner decisions are included in the review prompt.
pub fn verdict_schema_with_decisions(
    browser_criteria: &[String],
    require_decisions_honored: bool,
) -> Value {
    verdict_schema_for_review(browser_criteria, &[], require_decisions_honored)
}

/// Build the structured review JSON Schema with optional `browser_criteria`,
/// base-branch diff-triggered `review_checks`, and `decisions_honored`.
pub fn verdict_schema_for_review(
    browser_criteria: &[String],
    review_checks: &[String],
    require_decisions_honored: bool,
) -> Value {
    verdict_schema_for_review_with_disputes(
        browser_criteria,
        review_checks,
        &[],
        require_decisions_honored,
    )
}

/// Build the structured review JSON Schema with optional `browser_criteria`,
/// base-branch diff-triggered `review_checks`, active `dispute_ids`, and
/// `decisions_honored`.
pub fn verdict_schema_for_review_with_disputes(
    browser_criteria: &[String],
    review_checks: &[String],
    dispute_ids: &[String],
    require_decisions_honored: bool,
) -> Value {
    let mut schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["verdict", "findings", "test_integrity", "within_task_scope"],
        "properties": {
            "verdict": {"type": "string", "enum": ["pass", "changes", "escalate"]},
            "findings": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["severity", "file", "line", "summary"],
                    "properties": {
                        "severity": {"type": "string", "enum": ["blocker", "major", "minor"]},
                        "file": {"type": "string"},
                        "line": {"type": "integer", "minimum": 0},
                        "summary": {"type": "string"},
                        "rule_ref": {"anyOf": [{"type": "string", "minLength": 1, "maxLength": 200}, {"type": "null"}]},
                        "repeat_violation": {"type": "boolean"},
                        "deterministic_check_candidate": {"type": "boolean"}
                    }
                }
            },
            "test_integrity": {
                "type": "object",
                "additionalProperties": false,
                "required": ["weakened", "hardcoded_or_special_cased", "notes"],
                "properties": {
                    "weakened": {"type": "boolean"},
                    "hardcoded_or_special_cased": {"type": "boolean"},
                    "notes": {"type": "string"}
                }
            },
            "within_task_scope": {"type": "boolean"},
            "decisions_honored": {"type": "boolean"},
            "efficiency": {
                "anyOf": [
                    {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["rating", "summary", "suggestions"],
                        "properties": {
                            "rating": {"type": "string", "enum": ["efficient", "moderate", "wasteful", "unknown"]},
                            "summary": {"type": "string", "maxLength": 600},
                            "suggestions": {
                                "type": "array",
                                "maxItems": 10,
                                "items": {
                                    "type": "object",
                                    "additionalProperties": false,
                                    "required": ["category", "target", "summary", "estimated_impact"],
                                    "properties": {
                                        "category": {
                                            "type": "string",
                                            "enum": ["prompt", "agents_md", "skill", "tool_output", "model_tier", "verifier_gate", "repo_structure", "workflow"]
                                        },
                                        "target": {"type": "string", "minLength": 1, "maxLength": 200},
                                        "summary": {"type": "string", "minLength": 1, "maxLength": 500},
                                        "estimated_impact": {"type": "string", "enum": ["high", "medium", "low"]},
                                        "rule_ref": {"anyOf": [{"type": "string", "minLength": 1, "maxLength": 200}, {"type": "null"}]},
                                        "deterministic_check_candidate": {"type": "boolean"}
                                    }
                                }
                            }
                        }
                    },
                    {"type": "null"}
                ]
            }
        }
    });

    schema["properties"]["assumptions"] = json!({
        "type": "array",
        "maxItems": MAX_ASSUMPTIONS,
        "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["file", "line", "decision", "basis", "impact", "confidence", "reversibility"],
            "properties": {
                "file": {"type": "string", "minLength": 1, "maxLength": 240},
                "line": {"type": "integer", "minimum": 1, "maximum": 10000000},
                "decision": {"type": "string", "minLength": 1, "maxLength": 240},
                "basis": {"type": "string", "minLength": 1, "maxLength": 240},
                "impact": {"type": "string", "minLength": 1, "maxLength": 160},
                "confidence": {"type": "string", "enum": ["low", "medium", "high"]},
                "reversibility": {"type": "string", "enum": ["easy", "costly", "irreversible"]}
            }
        }
    });

    schema["properties"]["escalation_reason"] = json!({
        "anyOf": [
            {"type": "string", "minLength": 1, "maxLength": 600},
            {"type": "null"}
        ]
    });

    if require_decisions_honored {
        schema["required"]
            .as_array_mut()
            .expect("required is array")
            .push(json!("decisions_honored"));
    }

    if !browser_criteria.is_empty() {
        let criterion = json!({
            "type": "object",
            "required": ["result", "observation"],
            "additionalProperties": false,
            "properties": {
                "result": {"type": "string", "enum": ["pass", "changes", "blocked"]},
                "observation": {"type": "string"}
            }
        });
        let mut criteria_props = Map::new();
        for key in browser_criteria {
            criteria_props.insert(key.clone(), criterion.clone());
        }
        schema["required"]
            .as_array_mut()
            .expect("required is array")
            .push(json!("browser_criteria"));
        schema["properties"]["browser_criteria"] = json!({
            "type": "object",
            "required": browser_criteria,
            "additionalProperties": false,
            "properties": criteria_props,
        });
    }
    if !review_checks.is_empty() {
        let check_item = json!({
            "type": "object",
            "required": ["result", "proof"],
            "additionalProperties": false,
            "properties": {
                "result": {"type": "string", "enum": ["pass", "fail", "na"]},
                "proof": {"type": "string", "minLength": 1, "maxLength": 400}
            }
        });
        let mut check_props = Map::new();
        for id in review_checks {
            check_props.insert(id.clone(), check_item.clone());
        }
        schema["required"]
            .as_array_mut()
            .expect("required is array")
            .push(json!("review_checks"));
        schema["properties"]["review_checks"] = json!({
            "type": "object",
            "required": review_checks,
            "additionalProperties": false,
            "properties": check_props,
        });
    }
    if !dispute_ids.is_empty() {
        schema["required"]
            .as_array_mut()
            .expect("required is array")
            .push(json!("dispute_resolutions"));
        schema["properties"]["dispute_resolutions"] = json!({
            "type": "array",
            "minItems": dispute_ids.len(),
            "maxItems": dispute_ids.len(),
            "items": {
                "type": "object",
                "additionalProperties": false,
                "required": ["finding_id", "decision", "rationale"],
                "properties": {
                    "finding_id": {"type": "string", "enum": dispute_ids},
                    "decision": {"type": "string", "enum": ["accept", "uphold"]},
                    "rationale": {"type": "string", "minLength": 1, "maxLength": MAX_RESOLUTION_RATIONALE_CHARS}
                }
            }
        });
    }
    schema
}

/// Build the strict JSON Schema for an independent tie-breaker session
/// adjudicating deadlocked findings (`dispute_ids` must be non-empty).
pub fn tie_breaker_schema(dispute_ids: &[String]) -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["resolutions", "summary"],
        "properties": {
            "resolutions": {
                "type": "array",
                "minItems": dispute_ids.len(),
                "maxItems": dispute_ids.len(),
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["finding_id", "decision", "rationale"],
                    "properties": {
                        "finding_id": {"type": "string", "enum": dispute_ids},
                        "decision": {"type": "string", "enum": ["accept_coder", "uphold_reviewer"]},
                        "rationale": {"type": "string", "minLength": 1, "maxLength": MAX_RESOLUTION_RATIONALE_CHARS}
                    }
                }
            },
            "summary": {"type": "string", "minLength": 1, "maxLength": MAX_TIE_BREAKER_SUMMARY_CHARS}
        }
    })
}

/// Recover the final structured JSON verdict from a reviewer's Paseo timeline
/// (`workerctl.py::recovered_verdict`).
pub fn recover_verdict(
    items: &[Value],
    prompt: &str,
    browser_criteria: &[String],
) -> AdapterResult<Value> {
    recover_verdict_with_checks(items, prompt, browser_criteria, &[])
}

/// Recover the final structured JSON verdict from a reviewer's Paseo timeline when
/// base-branch diff-triggered `review_checks` may be embedded in the schema.
pub fn recover_verdict_with_checks(
    items: &[Value],
    prompt: &str,
    browser_criteria: &[String],
    review_checks: &[String],
) -> AdapterResult<Value> {
    recover_verdict_with_checks_and_disputes(items, prompt, browser_criteria, review_checks, &[])
}

/// Recover the final structured JSON verdict from a reviewer's Paseo timeline when
/// `review_checks` and/or active `dispute_ids` are embedded in the schema.
pub fn recover_verdict_with_checks_and_disputes(
    items: &[Value],
    prompt: &str,
    browser_criteria: &[String],
    review_checks: &[String],
    dispute_ids: &[String],
) -> AdapterResult<Value> {
    let mut source: Option<&str> = None;
    let mut response: Option<&str> = None;

    for item in items {
        let kind = item.get("type").and_then(Value::as_str).unwrap_or_default();
        match kind {
            "user_message" => {
                source = item.get("text").and_then(Value::as_str);
                response = None;
            }
            "tool_call" => {
                let name = item.get("name").and_then(Value::as_str).unwrap_or_default();
                if matches!(
                    name,
                    "agent_message" | "heartbeat" | "change_request_update"
                ) {
                    let msg = item.get("agentMessage");
                    source = if name == "agent_message"
                        && msg.and_then(|m| m.get("event")).and_then(Value::as_str)
                            == Some("message")
                    {
                        msg.and_then(|m| m.get("text")).and_then(Value::as_str)
                    } else {
                        None
                    };
                    response = None;
                }
            }
            "assistant_message" => {
                response = item.get("text").and_then(Value::as_str);
            }
            _ => {}
        }
    }

    let Some(src) = source else {
        return Err(AdapterError::malformed(
            "Missing original structured prompt",
        ));
    };
    const SCHEMA_PREFIX: &str =
        "\n\nYou must respond with JSON only that matches this JSON Schema:\n";
    let Some(after_prompt) = src
        .strip_prefix(prompt.trim())
        .and_then(|rest| rest.strip_prefix(SCHEMA_PREFIX))
    else {
        return Err(AdapterError::malformed(
            "Missing original structured prompt",
        ));
    };
    // Match the exact launched prompt under either supported schema. The caller
    // separately validates the verdict against the run's decision requirements.
    let mut matched = None;
    // An in-flight session may have started before advisory assumptions were added.
    for (required, legacy, ordered) in [
        (false, false, true),
        (true, false, true),
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, true, false),
    ] {
        let mut schema = verdict_schema_for_review_with_disputes(
            browser_criteria,
            review_checks,
            dispute_ids,
            required,
        );
        if legacy {
            schema["properties"]
                .as_object_mut()
                .expect("schema properties")
                .remove("assumptions");
        }
        let schema_pretty = if ordered {
            serde_json::to_string_pretty(&ordered_review_schema(&schema))
        } else {
            serde_json::to_string_pretty(&schema)
        }
        .map_err(|err| AdapterError::malformed(format!("cannot serialize schema: {err}")))?;
        if let Some(suffix) = after_prompt.strip_prefix(&schema_pretty) {
            matched = Some(suffix);
            break;
        }
    }
    let suffix =
        matched.ok_or_else(|| AdapterError::malformed("Missing original structured prompt"))?;
    let valid_retry_suffix = suffix
        .starts_with("\n\nPrevious response was invalid with validation errors:\n")
        && suffix.ends_with("\n\nRespond again with JSON only that matches the schema.");
    if !suffix.is_empty() && !valid_retry_suffix {
        return Err(AdapterError::malformed("Unexpected structured prompt"));
    }

    let Some(resp) = response else {
        return Err(AdapterError::malformed(
            "Missing or oversized final response",
        ));
    };
    if resp.is_empty() || resp.len() > MAX_VERDICT_BYTES {
        return Err(AdapterError::malformed(
            "Missing or oversized final response",
        ));
    }
    let text = resp.trim();
    static FENCE_RE: OnceLock<Regex> = OnceLock::new();
    let fence_re = FENCE_RE.get_or_init(|| {
        Regex::new(r"(?s)^```(?:json)?[ \t]*\r?\n(.+?)\r?\n```$").expect("valid fence regex")
    });
    let payload = fence_re
        .captures(text)
        .and_then(|caps| caps.get(1).map(|m| m.as_str()))
        .unwrap_or(text);
    crate::buzz::parse_strict_json_value(payload)
        .map_err(|err| AdapterError::malformed(format!("Invalid reviewer verdict JSON: {err}")))
}

/// Recover the final structured JSON tie-breaker verdict from a tie-breaker's
/// Paseo timeline by matching `tie_breaker_schema(dispute_ids)`.
pub fn recover_tie_breaker_verdict(
    items: &[Value],
    prompt: &str,
    dispute_ids: &[String],
) -> AdapterResult<Value> {
    if dispute_ids.is_empty() {
        return Err(AdapterError::malformed(
            "Tie-breaker recovery requires at least one expected dispute ID",
        ));
    }
    let mut source: Option<&str> = None;
    let mut response: Option<&str> = None;
    for item in items {
        let kind = item.get("type").and_then(Value::as_str).unwrap_or_default();
        match kind {
            "user_message" => {
                source = item.get("text").and_then(Value::as_str);
                response = None;
            }
            "tool_call" => {
                let name = item.get("name").and_then(Value::as_str).unwrap_or_default();
                if matches!(
                    name,
                    "agent_message" | "heartbeat" | "change_request_update"
                ) {
                    let msg = item.get("agentMessage");
                    source = if name == "agent_message"
                        && msg.and_then(|m| m.get("event")).and_then(Value::as_str)
                            == Some("message")
                    {
                        msg.and_then(|m| m.get("text")).and_then(Value::as_str)
                    } else {
                        None
                    };
                    response = None;
                }
            }
            "assistant_message" => {
                response = item.get("text").and_then(Value::as_str);
            }
            _ => {}
        }
    }
    let Some(src) = source else {
        return Err(AdapterError::malformed(
            "Missing original structured prompt",
        ));
    };
    const SCHEMA_PREFIX: &str =
        "\n\nYou must respond with JSON only that matches this JSON Schema:\n";
    let Some(after_prompt) = src
        .strip_prefix(prompt.trim())
        .and_then(|rest| rest.strip_prefix(SCHEMA_PREFIX))
    else {
        return Err(AdapterError::malformed(
            "Missing original structured prompt",
        ));
    };
    let schema = tie_breaker_schema(dispute_ids);
    let schema_pretty = serde_json::to_string_pretty(&schema)
        .map_err(|err| AdapterError::malformed(format!("cannot serialize schema: {err}")))?;
    let suffix = after_prompt
        .strip_prefix(&schema_pretty)
        .ok_or_else(|| AdapterError::malformed("Missing original structured prompt"))?;
    let valid_retry_suffix = suffix
        .starts_with("\n\nPrevious response was invalid with validation errors:\n")
        .then_some(())
        .filter(|_| suffix.ends_with("\n\nRespond again with JSON only that matches the schema."))
        .is_some();
    if !suffix.is_empty() && !valid_retry_suffix {
        return Err(AdapterError::malformed("Unexpected structured prompt"));
    }
    let Some(resp) = response else {
        return Err(AdapterError::malformed(
            "Missing or oversized final response",
        ));
    };
    if resp.is_empty() || resp.len() > MAX_VERDICT_BYTES {
        return Err(AdapterError::malformed(
            "Missing or oversized final response",
        ));
    }
    let text = resp.trim();
    static TB_FENCE_RE: OnceLock<Regex> = OnceLock::new();
    let fence_re = TB_FENCE_RE.get_or_init(|| {
        Regex::new(r"(?s)^```(?:json)?[ \t]*\r?\n(.+?)\r?\n```$").expect("valid fence regex")
    });
    let payload = fence_re
        .captures(text)
        .and_then(|caps| caps.get(1).map(|m| m.as_str()))
        .unwrap_or(text);
    crate::buzz::parse_strict_json_value(payload)
        .map_err(|err| AdapterError::malformed(format!("Invalid tie-breaker verdict JSON: {err}")))
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Validated finding inside a structured review verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewFinding {
    pub severity: String,
    pub file: String,
    pub line: u64,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_ref: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub repeat_violation: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub deterministic_check_candidate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lens: Option<String>,
}

/// Validated `test_integrity` block inside a structured review verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TestIntegrity {
    pub weakened: bool,
    pub hardcoded_or_special_cased: bool,
    pub notes: String,
}

/// Validated browser criterion verdict entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrowserCriterionVerdict {
    pub result: String,
    pub observation: String,
}

/// Advisory token-efficiency / agent-setup improvement suggestion emitted by an
/// independent reviewer (`LAB-126`). Strictly non-blocking.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EfficiencySuggestion {
    pub category: EfficiencyCategory,
    pub target: String,
    pub summary: String,
    pub estimated_impact: EfficiencyImpact,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_ref: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub deterministic_check_candidate: bool,
}

/// Optional advisory `efficiency` assessment block inside [`ReviewVerdict`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewEfficiency {
    pub rating: EfficiencyRating,
    pub summary: String,
    pub suggestions: Vec<EfficiencySuggestion>,
}

/// Per-check verdict for a base-branch diff-triggered `[[review_checks]]` item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewCheckVerdict {
    pub result: String,
    pub proof: String,
}

/// Structured review verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewVerdict {
    pub verdict: String,
    pub findings: Vec<ReviewFinding>,
    pub test_integrity: TestIntegrity,
    pub within_task_scope: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decisions_honored: Option<bool>,
    #[serde(default)]
    pub browser_criteria: Option<BTreeMap<String, BrowserCriterionVerdict>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_checks: Option<BTreeMap<String, ReviewCheckVerdict>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispute_resolutions: Option<Vec<DisputeResolution>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub efficiency: Option<ReviewEfficiency>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assumptions: Vec<Assumption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation_reason: Option<String>,
}

impl ReviewVerdict {
    /// Return a concrete, non-empty escalation explanation when present
    /// (`escalation_reason`, falling back to `test_integrity.notes`).
    pub fn escalation_detail(&self) -> Option<String> {
        self.escalation_reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                let notes = self.test_integrity.notes.trim();
                (!notes.is_empty()).then_some(notes)
            })
            .map(ToOwned::to_owned)
    }
}

/// Validate a raw verdict value and compute the effective decision (`pass`,
/// `changes`, or `escalate`) matching `review.py::decision`.
///
/// The optional advisory `efficiency` block is extracted and sanitized defensively
/// before strict deserialization of the core verdict so minor schema/length quirks
/// in advisory token-cost feedback can never abort a valid review or hold a sound diff.
pub fn evaluate_verdict(
    raw: &Value,
    browser_criteria: &[String],
) -> AdapterResult<(ReviewVerdict, String)> {
    evaluate_verdict_with_decisions(raw, browser_criteria, false)
}

/// Validate a raw verdict value and compute the effective decision (`pass`,
/// `changes`, or `escalate`), optionally requiring `decisions_honored` to be present.
///
/// When re-validating persisted verdicts without the original triggered `review_checks`
/// list, any recorded `review_checks` entries are still validated and any `"fail"` blocks
/// a `"pass"` decision. Live review sessions should call [`evaluate_verdict_for_review`]
/// with `Some(&expected_review_checks)` to enforce exact key coverage.
pub fn evaluate_verdict_with_decisions(
    raw: &Value,
    browser_criteria: &[String],
    require_decisions_honored: bool,
) -> AdapterResult<(ReviewVerdict, String)> {
    evaluate_verdict_for_review(raw, browser_criteria, None, require_decisions_honored)
}

/// Validate a raw verdict value with optional exact-key enforcement for base-branch
/// diff-triggered `review_checks`.
pub fn evaluate_verdict_for_review(
    raw: &Value,
    browser_criteria: &[String],
    expected_review_checks: Option<&[String]>,
    require_decisions_honored: bool,
) -> AdapterResult<(ReviewVerdict, String)> {
    evaluate_verdict_for_review_with_disputes(
        raw,
        browser_criteria,
        expected_review_checks,
        None,
        require_decisions_honored,
    )
}

/// Validate a raw verdict value with optional exact-key enforcement for base-branch
/// diff-triggered `review_checks` and active coder `dispute_resolutions`.
pub fn evaluate_verdict_for_review_with_disputes(
    raw: &Value,
    browser_criteria: &[String],
    expected_review_checks: Option<&[String]>,
    expected_dispute_ids: Option<&[String]>,
    require_decisions_honored: bool,
) -> AdapterResult<(ReviewVerdict, String)> {
    if !raw.is_object() {
        return Err(AdapterError::malformed(
            "Invalid structured review: expected JSON object",
        ));
    }
    let mut core_raw = raw.clone();
    let raw_assumptions = core_raw
        .as_object_mut()
        .and_then(|obj| obj.remove("assumptions"));
    let raw_efficiency = core_raw
        .as_object_mut()
        .and_then(|obj| obj.remove("efficiency"));
    let raw_escalation_reason = core_raw
        .as_object_mut()
        .and_then(|obj| obj.remove("escalation_reason"));

    let mut verdict: ReviewVerdict = serde_json::from_value(core_raw)
        .map_err(|err| AdapterError::malformed(format!("Invalid structured review: {err}")))?;
    if !matches!(verdict.verdict.as_str(), "pass" | "changes" | "escalate") {
        return Err(AdapterError::malformed(
            "Invalid structured review: unexpected verdict value",
        ));
    }
    if require_decisions_honored && verdict.decisions_honored.is_none() {
        return Err(AdapterError::malformed(
            "Invalid structured review: missing decisions_honored",
        ));
    }
    for finding in &mut verdict.findings {
        if !matches!(finding.severity.as_str(), "blocker" | "major" | "minor") {
            return Err(AdapterError::malformed(
                "Invalid structured review: unexpected finding severity",
            ));
        }
        if let Some(raw_ref) = finding.rule_ref.take() {
            let trimmed = raw_ref.trim();
            if trimmed.chars().count() > MAX_RULE_REF_CHARS {
                return Err(AdapterError::malformed(
                    "Invalid structured review: rule_ref must be at most 200 characters",
                ));
            }
            if !trimmed.is_empty() {
                finding.rule_ref = Some(trimmed.to_owned());
            }
        }
    }

    // Parse and bound optional advisory assumptions defensively
    // (never errors and never modifies `escalate` or `decision`).
    if let Some(items) = raw_assumptions {
        verdict.assumptions = parse_assumptions(&items);
    }
    verdict.efficiency = raw_efficiency.as_ref().and_then(parse_advisory_efficiency);
    verdict.escalation_reason = raw_escalation_reason
        .as_ref()
        .and_then(Value::as_str)
        .map(|s| order_up_core::review_disputes::sanitize_untrusted_text(s, 600))
        .filter(|s| !s.is_empty());

    let mut escalate = false;
    if browser_criteria.is_empty() {
        if verdict.browser_criteria.is_some() {
            return Err(AdapterError::malformed(
                "Invalid structured review: unexpected browser_criteria",
            ));
        }
    } else {
        let Some(ref observed) = verdict.browser_criteria else {
            return Err(AdapterError::malformed(
                "Invalid structured review: missing browser_criteria",
            ));
        };
        let expected: BTreeSet<&str> = browser_criteria.iter().map(String::as_str).collect();
        let actual: BTreeSet<&str> = observed.keys().map(String::as_str).collect();
        if expected != actual {
            return Err(AdapterError::malformed(
                "Invalid structured review: browser_criteria key mismatch",
            ));
        }
        for answer in observed.values() {
            if !matches!(answer.result.as_str(), "pass" | "changes" | "blocked") {
                return Err(AdapterError::malformed(
                    "Invalid structured review: unexpected browser criterion result",
                ));
            }
            let canonical_obs =
                order_up_core::review_disputes::sanitize_untrusted_text(&answer.observation, 600);
            if canonical_obs.is_empty() || answer.observation.trim().chars().count() > 1000 {
                return Err(AdapterError::malformed(
                    "Every browser criterion needs a bounded reviewer observation",
                ));
            }
            if verdict.verdict == "pass" && answer.result != "pass" {
                escalate = true;
            }
        }
    }

    let mut failed_review_checks: Vec<(String, String)> = Vec::new();
    match expected_review_checks {
        Some([]) if verdict.review_checks.is_some() => {
            return Err(AdapterError::malformed(
                "Invalid structured review: unexpected review_checks",
            ));
        }
        Some([]) | None => {}
        Some(expected_ids) => {
            let Some(ref observed) = verdict.review_checks else {
                return Err(AdapterError::malformed(
                    "Invalid structured review: missing review_checks",
                ));
            };
            let expected: BTreeSet<&str> = expected_ids.iter().map(String::as_str).collect();
            let actual: BTreeSet<&str> = observed.keys().map(String::as_str).collect();
            if expected != actual {
                return Err(AdapterError::malformed(
                    "Invalid structured review: review_checks key mismatch",
                ));
            }
        }
    }
    if let Some(ref observed) = verdict.review_checks {
        for (check_id, answer) in observed {
            if !matches!(answer.result.as_str(), "pass" | "fail" | "na") {
                return Err(AdapterError::malformed(
                    "Invalid structured review: unexpected review check result",
                ));
            }
            let proof = answer.proof.trim();
            let canonical_proof =
                order_up_core::review_disputes::sanitize_untrusted_text(&answer.proof, 400);
            if canonical_proof.is_empty() || proof.chars().count() > 400 {
                return Err(AdapterError::malformed(
                    "Every review check needs a bounded proof (1..=400 chars)",
                ));
            }
            if answer.result == "fail" {
                failed_review_checks.push((check_id.clone(), proof.to_owned()));
            }
        }
    }
    // Capture whether the reviewer itself emitted any major/blocker finding BEFORE
    // synthesizing findings for failed `review_checks`, so a reviewer-authored blocker
    // alongside `verdict: "pass"` is never demoted from `"escalate"` to `"changes"`.
    let has_reviewer_major_or_blocker = verdict
        .findings
        .iter()
        .any(|f| matches!(f.severity.as_str(), "major" | "blocker"));

    for (check_id, proof) in &failed_review_checks {
        let already_recorded = verdict
            .findings
            .iter()
            .any(|f| f.rule_ref.as_deref() == Some(check_id.as_str()));
        if !already_recorded {
            verdict.findings.push(ReviewFinding {
                severity: "major".to_owned(),
                file: ".order-up.toml".to_owned(),
                line: 0,
                summary: format!("Failed triggered review check `{check_id}`: {proof}"),
                rule_ref: Some(check_id.clone()),
                repeat_violation: false,
                deterministic_check_candidate: false,
                lens: None,
            });
        }
    }

    let mut has_upheld_dispute = false;
    match expected_dispute_ids {
        Some([]) if verdict.dispute_resolutions.is_some() => {
            return Err(AdapterError::malformed(
                "Invalid structured review: unexpected dispute_resolutions",
            ));
        }
        Some([]) | None => {}
        Some(expected_ids) => {
            let Some(ref observed) = verdict.dispute_resolutions else {
                return Err(AdapterError::malformed(
                    "Invalid structured review: missing dispute_resolutions",
                ));
            };
            let expected: BTreeSet<FindingId> = expected_ids
                .iter()
                .map(|raw_id| {
                    FindingId::parse(raw_id).ok_or_else(|| {
                        AdapterError::malformed(format!(
                            "Invalid expected dispute finding_id `{raw_id}`"
                        ))
                    })
                })
                .collect::<AdapterResult<_>>()?;
            let mut seen = BTreeSet::new();
            for res in observed {
                if !seen.insert(res.finding_id()) {
                    return Err(AdapterError::malformed(
                        "Invalid structured review: duplicate dispute_resolutions finding_id",
                    ));
                }
            }
            if expected != seen {
                return Err(AdapterError::malformed(
                    "Invalid structured review: dispute_resolutions finding_id mismatch",
                ));
            }
        }
    }
    if let Some(ref observed) = verdict.dispute_resolutions {
        let mut seen = BTreeSet::new();
        for res in observed {
            if !seen.insert(res.finding_id()) {
                return Err(AdapterError::malformed(
                    "Invalid structured review: duplicate dispute_resolutions finding_id",
                ));
            }
            if res.is_upheld() {
                has_upheld_dispute = true;
            }
        }
    }

    if !verdict.within_task_scope
        || verdict.test_integrity.weakened
        || verdict.test_integrity.hardcoded_or_special_cased
    {
        escalate = true;
    }
    if verdict.verdict == "pass" && verdict.decisions_honored == Some(false) {
        escalate = true;
    }
    if verdict.verdict == "pass" && has_reviewer_major_or_blocker {
        escalate = true;
    }

    let decision = if escalate {
        "escalate".to_string()
    } else if (!failed_review_checks.is_empty() || has_upheld_dispute) && verdict.verdict == "pass"
    {
        "changes".to_string()
    } else {
        verdict.verdict.clone()
    };
    Ok((verdict, decision))
}

/// Linear validator-issued proof binding a validated [`TieBreakerVerdict`] to
/// the exact deadlocked [`FindingId`] set it was validated against.
///
/// Constructed exclusively by [`evaluate_tie_breaker_verdict`] and consumed by
/// value so an unvalidated verdict cannot authorize a pass override and a
/// validated proof cannot be reused.
///
/// ```compile_fail
/// use order_up_adapters::paseo::evaluate_tie_breaker_verdict;
/// use serde_json::json;
///
/// let raw = json!({
///     "resolutions": [{
///         "finding_id": "F1",
///         "decision": "accept_coder",
///         "rationale": "Verified invariant."
///     }],
///     "summary": "Accepted F1."
/// });
/// let proof = evaluate_tie_breaker_verdict(&raw, &["F1".to_owned()]).unwrap();
/// let _first = proof.into_parts();
/// let _second = proof.into_parts();
/// ```
#[derive(Debug, PartialEq, Eq)]
pub struct ValidatedTieBreakerVerdict {
    expected_ids: BTreeSet<FindingId>,
    verdict: TieBreakerVerdict,
}

impl ValidatedTieBreakerVerdict {
    pub fn expected_ids(&self) -> &BTreeSet<FindingId> {
        &self.expected_ids
    }

    pub fn verdict(&self) -> &TieBreakerVerdict {
        &self.verdict
    }

    pub fn into_parts(self) -> (BTreeSet<FindingId>, TieBreakerVerdict) {
        (self.expected_ids, self.verdict)
    }
}

/// Validate a raw tie-breaker JSON verdict against the exact set of deadlocked
/// finding IDs (`expected_dispute_ids` must be non-empty).
pub fn evaluate_tie_breaker_verdict(
    raw: &Value,
    expected_dispute_ids: &[String],
) -> AdapterResult<ValidatedTieBreakerVerdict> {
    if expected_dispute_ids.is_empty() {
        return Err(AdapterError::malformed(
            "Tie-breaker evaluation requires at least one expected dispute ID",
        ));
    }
    let Some(obj) = raw.as_object() else {
        return Err(AdapterError::malformed(
            "Invalid structured tie-breaker verdict: expected JSON object",
        ));
    };
    if let Some(resolutions) = obj.get("resolutions") {
        let Some(arr) = resolutions.as_array() else {
            return Err(AdapterError::malformed(
                "Invalid structured tie-breaker verdict: resolutions must be a JSON array",
            ));
        };
        if !arr.iter().all(Value::is_object) {
            return Err(AdapterError::malformed(
                "Invalid structured tie-breaker verdict: each resolution must be a JSON object",
            ));
        }
    }
    let parsed: TieBreakerVerdict = serde_json::from_value(raw.clone()).map_err(|err| {
        AdapterError::malformed(format!("Invalid structured tie-breaker verdict: {err}"))
    })?;
    let expected: BTreeSet<FindingId> = expected_dispute_ids
        .iter()
        .map(|raw_id| {
            FindingId::parse(raw_id).ok_or_else(|| {
                AdapterError::malformed(format!("Invalid expected dispute finding_id `{raw_id}`"))
            })
        })
        .collect::<AdapterResult<_>>()?;
    let seen: BTreeSet<FindingId> = parsed
        .resolutions()
        .iter()
        .map(|r| r.finding_id())
        .collect();
    if expected != seen {
        return Err(AdapterError::malformed(
            "Invalid structured tie-breaker verdict: finding_id mismatch",
        ));
    }
    Ok(ValidatedTieBreakerVerdict {
        expected_ids: expected,
        verdict: parsed,
    })
}

fn clip_chars(text: &str, max_chars: usize) -> String {
    text.trim().chars().take(max_chars).collect()
}

fn parse_advisory_efficiency(raw: &Value) -> Option<ReviewEfficiency> {
    let obj = raw.as_object()?;
    let rating = EfficiencyRating::parse(obj.get("rating").and_then(Value::as_str)?)?;
    let summary = obj
        .get("summary")
        .and_then(Value::as_str)
        .map(|s| clip_chars(s, MAX_EFFICIENCY_SUMMARY_CHARS))
        .unwrap_or_default();

    let mut suggestions = Vec::new();
    if let Some(arr) = obj.get("suggestions").and_then(Value::as_array) {
        for item in arr {
            if suggestions.len() >= MAX_EFFICIENCY_SUGGESTIONS {
                break;
            }
            let Some(s_obj) = item.as_object() else {
                continue;
            };
            let Some(category) = s_obj
                .get("category")
                .and_then(Value::as_str)
                .and_then(EfficiencyCategory::parse)
            else {
                continue;
            };
            let Some(impact) = s_obj
                .get("estimated_impact")
                .and_then(Value::as_str)
                .and_then(EfficiencyImpact::parse)
            else {
                continue;
            };
            let target = s_obj
                .get("target")
                .and_then(Value::as_str)
                .map(|s| clip_chars(s, MAX_EFFICIENCY_TARGET_CHARS))
                .unwrap_or_default();
            let sug_summary = s_obj
                .get("summary")
                .and_then(Value::as_str)
                .map(|s| clip_chars(s, MAX_EFFICIENCY_SUGGESTION_CHARS))
                .unwrap_or_default();
            if target.is_empty() || sug_summary.is_empty() {
                continue;
            }
            let rule_ref = s_obj
                .get("rule_ref")
                .and_then(Value::as_str)
                .map(|s| clip_chars(s, MAX_RULE_REF_CHARS))
                .filter(|s| !s.is_empty());
            let deterministic_check_candidate = s_obj
                .get("deterministic_check_candidate")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            suggestions.push(EfficiencySuggestion {
                category,
                target,
                summary: sug_summary,
                estimated_impact: impact,
                rule_ref,
                deterministic_check_candidate,
            });
        }
    }

    Some(ReviewEfficiency {
        rating,
        summary,
        suggestions,
    })
}

/// Summary of one Paseo session from `paseo ls`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSummary {
    pub id: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedProviderStatus<'a> {
    Omitted,
    Value(&'a str),
    Invalid(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedProviderEnabled {
    Omitted,
    Bool(bool),
    Invalid,
}

fn validate_provider_id(raw: &str) -> Result<(), &'static str> {
    if raw.is_empty() || raw.chars().any(|ch| ch.is_control() || ch.is_whitespace()) {
        Err("invalid paseo providers output: blank or malformed provider ID")
    } else {
        Ok(())
    }
}

fn parse_provider_status(extra: &Map<String, Value>) -> ParsedProviderStatus<'_> {
    match extra.get("status") {
        None => ParsedProviderStatus::Omitted,
        Some(Value::Null) => {
            ParsedProviderStatus::Invalid("invalid paseo providers output: null status field")
        }
        Some(Value::String(s)) => {
            if s.is_empty() || s.chars().any(|ch| ch.is_control() || ch.is_whitespace()) {
                ParsedProviderStatus::Invalid(
                    "invalid paseo providers output: blank or malformed status field",
                )
            } else {
                ParsedProviderStatus::Value(s.as_str())
            }
        }
        Some(_) => {
            ParsedProviderStatus::Invalid("invalid paseo providers output: non-string status field")
        }
    }
}

fn parse_provider_enabled(extra: &Map<String, Value>) -> ParsedProviderEnabled {
    match extra.get("enabled") {
        None => ParsedProviderEnabled::Omitted,
        Some(Value::Bool(flag)) => ParsedProviderEnabled::Bool(*flag),
        Some(Value::String(s)) => {
            if s.eq_ignore_ascii_case("enabled") {
                ParsedProviderEnabled::Bool(true)
            } else if s.eq_ignore_ascii_case("disabled") {
                ParsedProviderEnabled::Bool(false)
            } else {
                ParsedProviderEnabled::Invalid
            }
        }
        Some(_) => ParsedProviderEnabled::Invalid,
    }
}

const PROVIDER_FAILURE_DIAGNOSTIC_KEYS: &[&str] =
    &["error", "errorMessage", "error_message", "problem"];

const PROVIDER_ALL_DIAGNOSTIC_KEYS: &[&str] = &[
    "error",
    "errorMessage",
    "error_message",
    "message",
    "reason",
    "problem",
];

const PROVIDER_DIAG_LOCKED: &str = "Provider credential store is locked; unlock and refresh.";
const PROVIDER_DIAG_EXPIRED: &str = "Provider authentication expired or signed out.";
const PROVIDER_DIAG_RATE_LIMIT: &str = "Provider reported a rate limit or quota error.";
const PROVIDER_DIAG_GENERIC: &str =
    "Provider reported an error in Paseo; inspect local status or configuration.";

fn provider_has_failure_evidence(extra: &Map<String, Value>) -> bool {
    PROVIDER_FAILURE_DIAGNOSTIC_KEYS
        .iter()
        .any(|key| extra.get(*key).is_some_and(|v| !v.is_null()))
}

const NEGATION_LOOKBACK_WORDS: usize = 4;
const MAX_PREFIX_KEYWORD_BYTES: usize = 7;

fn is_negation_word(word: &str) -> bool {
    matches!(
        word,
        "no" | "not"
            | "never"
            | "don't"
            | "doesn't"
            | "didn't"
            | "isn't"
            | "aren't"
            | "wasn't"
            | "weren't"
            | "cannot"
            | "can't"
    )
}

fn is_conjunction_stop(word: &str) -> bool {
    matches!(word, "and" | "or" | "but" | "however" | "yet")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrefixWordKind {
    Negation,
    ConjunctionStop,
    Other,
}

fn classify_prefix_word(word: &str) -> PrefixWordKind {
    if word.len() > MAX_PREFIX_KEYWORD_BYTES {
        return PrefixWordKind::Other;
    }
    if is_conjunction_stop(word) {
        PrefixWordKind::ConjunctionStop
    } else if is_negation_word(word) {
        PrefixWordKind::Negation
    } else {
        PrefixWordKind::Other
    }
}

/// Returns `true` when one of the up to four words immediately preceding a
/// match in a single clause is an explicit negation word, stopping at
/// coordinating/contrast conjunctions (`and`, `or`, `but`, `however`, `yet`).
pub(crate) fn prefix_is_locally_negated<'a, I>(rev_prefix_words: I) -> bool
where
    I: IntoIterator<Item = &'a str>,
{
    for word in rev_prefix_words.into_iter().take(NEGATION_LOOKBACK_WORDS) {
        match classify_prefix_word(word) {
            PrefixWordKind::ConjunctionStop => return false,
            PrefixWordKind::Negation => return true,
            PrefixWordKind::Other => {}
        }
    }
    false
}

/// Monotonic O(clause.len()) forward tracker for the up to
/// [`NEGATION_LOOKBACK_WORDS`] ASCII-whitespace-delimited tokens immediately
/// preceding each candidate match inside a clause.
///
/// Equivalent to
/// `prefix_is_locally_negated(clause[..idx].split_ascii_whitespace().rev())`
/// while visiting each byte of `clause` at most once with fixed stack state
/// and zero allocations, preventing quadratic rescanning on long hyphenated or
/// punctuation-separated tokens.
struct PrefixWordTracker<'a> {
    clause: &'a str,
    cursor: usize,
    token_start: Option<usize>,
    recent: [PrefixWordKind; NEGATION_LOOKBACK_WORDS],
    recent_len: usize,
    #[cfg(test)]
    bytes_scanned: usize,
}

impl<'a> PrefixWordTracker<'a> {
    fn new(clause: &'a str) -> Self {
        Self {
            clause,
            cursor: 0,
            token_start: None,
            recent: [PrefixWordKind::Other; NEGATION_LOOKBACK_WORDS],
            recent_len: 0,
            #[cfg(test)]
            bytes_scanned: 0,
        }
    }

    fn push_completed(&mut self, kind: PrefixWordKind) {
        if self.recent_len < NEGATION_LOOKBACK_WORDS {
            self.recent[self.recent_len] = kind;
            self.recent_len += 1;
        } else {
            self.recent.copy_within(1.., 0);
            self.recent[NEGATION_LOOKBACK_WORDS - 1] = kind;
        }
    }

    fn classify_token(&self, start: usize, end: usize) -> PrefixWordKind {
        if end - start > MAX_PREFIX_KEYWORD_BYTES {
            PrefixWordKind::Other
        } else {
            classify_prefix_word(&self.clause[start..end])
        }
    }

    fn advance_to(&mut self, idx: usize) {
        debug_assert!(idx >= self.cursor && idx <= self.clause.len());
        let bytes = self.clause.as_bytes();
        while self.cursor < idx {
            let is_ws = bytes[self.cursor].is_ascii_whitespace();
            match (self.token_start, is_ws) {
                (None, false) => self.token_start = Some(self.cursor),
                (Some(start), true) => {
                    let kind = self.classify_token(start, self.cursor);
                    self.push_completed(kind);
                    self.token_start = None;
                }
                _ => {}
            }
            self.cursor += 1;
            #[cfg(test)]
            {
                self.bytes_scanned += 1;
            }
        }
    }

    fn is_negated(&self) -> bool {
        let mut remaining = NEGATION_LOOKBACK_WORDS;
        if let Some(start) = self.token_start {
            match self.classify_token(start, self.cursor) {
                PrefixWordKind::ConjunctionStop => return false,
                PrefixWordKind::Negation => return true,
                PrefixWordKind::Other => remaining -= 1,
            }
        }
        for &kind in self.recent[..self.recent_len].iter().rev().take(remaining) {
            match kind {
                PrefixWordKind::ConjunctionStop => return false,
                PrefixWordKind::Negation => return true,
                PrefixWordKind::Other => {}
            }
        }
        false
    }
}

fn scan_clause_unnegated(
    clause: &str,
    phrase: &str,
    #[cfg(test)] scanned_out: Option<&mut usize>,
) -> bool {
    if phrase.len() > clause.len() {
        return false;
    }
    let mut tracker = PrefixWordTracker::new(clause);
    let mut start = 0;
    let mut matched = false;
    while let Some(offset) = clause[start..].find(phrase) {
        let idx = start + offset;
        let end = idx + phrase.len();
        let left_ok = clause[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_alphanumeric());
        let right_ok = clause[end..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_alphanumeric());
        if left_ok && right_ok {
            tracker.advance_to(idx);
            if !tracker.is_negated() {
                matched = true;
                break;
            }
        }
        let Some(ch) = clause[idx..].chars().next() else {
            break;
        };
        start = idx + ch.len_utf8();
    }
    #[cfg(test)]
    if let Some(out) = scanned_out {
        *out += tracker.bytes_scanned;
    }
    matched
}

/// Returns `true` when lowercase ASCII `phrase` appears in `lower_haystack`
/// delimited on both sides by non-alphanumeric boundaries so substring matches
/// like `"blocked"` (`"locked"`) or `"authority"` (`"auth"`) never false-fire.
pub(crate) fn contains_ascii_phrase(lower_haystack: &str, phrase: &str) -> bool {
    if phrase.is_empty() || phrase.len() > lower_haystack.len() {
        return false;
    }
    let mut start = 0;
    while let Some(offset) = lower_haystack[start..].find(phrase) {
        let idx = start + offset;
        let end = idx + phrase.len();
        let left_ok = lower_haystack[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_alphanumeric());
        let right_ok = lower_haystack[end..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_alphanumeric());
        if left_ok && right_ok {
            return true;
        }
        let Some(ch) = lower_haystack[idx..].chars().next() else {
            break;
        };
        start = idx + ch.len_utf8();
    }
    false
}

pub(crate) fn contains_any_ascii_phrase(lower_haystack: &str, phrases: &[&str]) -> bool {
    phrases
        .iter()
        .any(|phrase| contains_ascii_phrase(lower_haystack, phrase))
}

/// Returns `true` when lowercase ASCII `phrase` appears in a
/// punctuation-delimited clause on non-alphanumeric boundaries without a local
/// negation word immediately preceding it in that clause.
pub(crate) fn contains_unnegated_ascii_phrase(lower_haystack: &str, phrase: &str) -> bool {
    if phrase.is_empty() || phrase.len() > lower_haystack.len() {
        return false;
    }
    for clause in split_diagnostic_clauses(lower_haystack) {
        if scan_clause_unnegated(
            clause,
            phrase,
            #[cfg(test)]
            None,
        ) {
            return true;
        }
    }
    false
}

#[cfg(test)]
fn contains_unnegated_ascii_phrase_with_scan_bytes(
    lower_haystack: &str,
    phrase: &str,
) -> (bool, usize) {
    if phrase.is_empty() || phrase.len() > lower_haystack.len() {
        return (false, 0);
    }
    let mut bytes_scanned = 0;
    for clause in split_diagnostic_clauses(lower_haystack) {
        if scan_clause_unnegated(clause, phrase, Some(&mut bytes_scanned)) {
            return (true, bytes_scanned);
        }
    }
    (false, bytes_scanned)
}

pub(crate) fn contains_any_unnegated_ascii_phrase(lower_haystack: &str, phrases: &[&str]) -> bool {
    phrases
        .iter()
        .any(|phrase| contains_unnegated_ascii_phrase(lower_haystack, phrase))
}

/// Splits diagnostic text into individual punctuation-delimited clauses so
/// phrase checks never combine unrelated sentences while keeping intra-token
/// colons and apostrophes (such as `"user:profile"` and `"doesn't"`) intact.
pub(crate) fn split_diagnostic_clauses(text: &str) -> Vec<&str> {
    let mut clauses = Vec::new();
    let mut start = 0;
    let bytes = text.as_bytes();
    for (idx, ch) in text.char_indices() {
        let is_intra_token = matches!(ch, ':' | '\'')
            && idx > 0
            && bytes[idx - 1].is_ascii_alphanumeric()
            && bytes.get(idx + 1).is_some_and(u8::is_ascii_alphanumeric);
        let is_sep = !is_intra_token
            && matches!(
                ch,
                '.' | ';'
                    | ','
                    | ':'
                    | '!'
                    | '?'
                    | '\n'
                    | '\r'
                    | '('
                    | ')'
                    | '['
                    | ']'
                    | '"'
                    | '\''
            );
        if is_sep {
            if idx > start {
                clauses.push(&text[start..idx]);
            }
            start = idx + ch.len_utf8();
        }
    }
    if start < text.len() {
        clauses.push(&text[start..]);
    }
    clauses
}

const MISSING_KEY_PROVIDERS: &[&str] = &[
    "provider",
    "openrouter",
    "claude",
    "codex",
    "maple",
    "gemini",
    "grok",
    "copilot",
    "antigravity",
];

/// Matches contiguous missing-key clauses (`"no [<provider>] [api] key stored"`)
/// within a single sentence/clause so split sentences like
/// `"No quota data. API key stored."` never trigger missing-key auth recovery.
fn contains_missing_key_phrase(lower_haystack: &str) -> bool {
    for clause in split_diagnostic_clauses(lower_haystack) {
        let words: Vec<&str> = clause.split_ascii_whitespace().collect();
        for idx in 0..words.len() {
            if words[idx] != "no" {
                continue;
            }
            let rest = &words[idx + 1..];
            if rest.starts_with(&["key", "stored"])
                || rest.starts_with(&["api", "key", "stored"])
                || (rest.len() >= 3
                    && MISSING_KEY_PROVIDERS.contains(&rest[0])
                    && (rest[1..].starts_with(&["key", "stored"])
                        || rest[1..].starts_with(&["api", "key", "stored"])))
            {
                return true;
            }
        }
    }
    false
}

const CREDENTIAL_LOCK_PHRASES: &[&str] = &[
    "keychain locked",
    "keychain is locked",
    "unlock keychain",
    "unlock the keychain",
    "unlock your keychain",
    "unlock macos keychain",
    "keyring locked",
    "keyring is locked",
    "unlock keyring",
    "unlock the keyring",
    "unlock your keyring",
    "credential store locked",
    "credential store is locked",
    "credentials locked",
    "credentials are locked",
    "unlock credential store",
    "unlock the credential store",
    "unlock your credential store",
    "secret store locked",
    "secret store is locked",
    "secret service locked",
    "secret service is locked",
    "vault locked",
    "vault is locked",
    "unlock vault",
    "unlock the vault",
];

/// Standalone transport/proxy protocol terms whose diagnostics (for example
/// HTTP 407 proxy auth, SOCKS5, SSH, or TLS/mTLS client auth) must not be
/// misread by unstructured text heuristics as provider credential expiry.
const TRANSPORT_AUTH_CONTEXT_TERMS: &[&str] = &[
    "407",
    "proxy",
    "socks",
    "socks4",
    "socks5",
    "ssh",
    "tls",
    "mtls",
    "ssl",
    "x509",
    "certificate",
];

const AUTH_LOSS_PHRASES: &[&str] = &[
    "unauthorized",
    "unauthenticated",
    "http 401",
    "status 401",
    "not logged in",
    "not signed in",
    "signed out",
    "please sign in",
    "sign in to",
    "sign in via",
    "sign in again",
    "sign in required",
    "re-authenticate",
    "reauthenticate",
    "provider authentication failed",
    "oauth authentication failed",
    "api authentication failed",
    "credential authentication failed",
    "token authentication failed",
    "provider auth failed",
    "oauth auth failed",
    "authentication expired",
    "auth expired",
    "auth token expired",
    "invalid api key",
    "invalid token",
    "invalid credentials",
    "invalid credential",
    "missing api key",
    "missing credentials",
    "no api key configured",
    "api key expired",
    "api key revoked",
    "api key invalid",
    "token expired",
    "token revoked",
    "token invalid",
    "session expired",
    "oauth expired",
    "oauth token expired",
    "login expired",
    "credentials expired",
    "credential expired",
    "expired token",
    "expired api key",
    "expired session",
    "expired credentials",
    "expired credential",
    "expired oauth",
    "expired login",
];

/// Splits diagnostic text into sentence-level segments (`.`, `;`, `!`, `?`,
/// `\n`, `\r`) while preserving intra-token dots (e.g. `"1.3"`, `"127.0.0.1"`,
/// `"proxy.internal"`) and colons (`:`) within the sentence so colon-qualified
/// transport errors like `"SSH auth failed: invalid credentials"` stay bound to
/// their transport context while independent sentences like
/// `"TLS connection established. OAuth token expired."` are evaluated
/// separately.
fn split_diagnostic_sentences(text: &str) -> Vec<&str> {
    let mut sentences = Vec::new();
    let mut start = 0;
    let bytes = text.as_bytes();
    for (idx, ch) in text.char_indices() {
        let is_intra_dot = ch == '.'
            && idx > 0
            && bytes[idx - 1].is_ascii_alphanumeric()
            && bytes.get(idx + 1).is_some_and(u8::is_ascii_alphanumeric);
        let is_sep = !is_intra_dot && matches!(ch, '.' | ';' | '!' | '?' | '\n' | '\r');
        if is_sep {
            let seg = text[start..idx].trim();
            if !seg.is_empty() {
                sentences.push(seg);
            }
            start = idx + ch.len_utf8();
        }
    }
    let tail = text[start..].trim();
    if !tail.is_empty() {
        sentences.push(tail);
    }
    sentences
}

/// Returns `true` when lowercase diagnostic text mentions an unrelated
/// transport/proxy protocol context (such as HTTP 407, SOCKS, SSH, or TLS).
fn has_transport_auth_context(lower: &str) -> bool {
    contains_any_ascii_phrase(lower, TRANSPORT_AUTH_CONTEXT_TERMS)
}

/// Evaluates `predicate` against each sentence in lowercase diagnostic `lower`
/// that does not mention an unrelated transport/proxy protocol context.
pub(crate) fn any_non_transport_sentence(
    lower: &str,
    mut predicate: impl FnMut(&str) -> bool,
) -> bool {
    split_diagnostic_sentences(lower)
        .into_iter()
        .any(|sentence| !has_transport_auth_context(sentence) && predicate(sentence))
}

/// Conservative unstructured credential-loss classifier shared between
/// `ProviderInfo::error_detail` and `paseo_usage` when structured
/// `problem.kind` does not already determine the outcome.
pub(crate) fn text_indicates_credential_loss(lower: &str) -> bool {
    any_non_transport_sentence(lower, |sentence| {
        contains_any_unnegated_ascii_phrase(sentence, AUTH_LOSS_PHRASES)
            || contains_missing_key_phrase(sentence)
    })
}

/// Validates a raw structured `problem.kind` identifier (non-empty, `<= 64`
/// chars, no whitespace or control characters).
pub(crate) fn is_valid_strict_identifier(raw: &str, max_chars: usize) -> bool {
    !raw.is_empty()
        && raw.chars().count() <= max_chars
        && !raw.chars().any(|ch| ch.is_control() || ch.is_whitespace())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StructuredProblem<'a> {
    Omitted,
    Valid {
        kind: Option<&'a str>,
        detail: Option<&'a str>,
    },
    Malformed,
}

/// Decodes an optional JSON `problem` object once, distinguishing omitted
/// fields, well-formed structured kinds (known or unknown), and malformed
/// shapes/discriminants (such as whitespace-padded `" rejected "` or
/// non-string `kind`/`detail`).
pub(crate) fn parse_structured_problem(container: &Map<String, Value>) -> StructuredProblem<'_> {
    match container.get("problem") {
        None | Some(Value::Null) => StructuredProblem::Omitted,
        Some(Value::Object(problem)) => {
            let kind = match problem.get("kind") {
                None => None,
                Some(Value::String(s)) if is_valid_strict_identifier(s, 64) => Some(s.as_str()),
                Some(_) => return StructuredProblem::Malformed,
            };
            let detail = match problem.get("detail") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => {
                    let trimmed = s.trim();
                    (!trimmed.is_empty()).then_some(trimmed)
                }
                Some(_) => return StructuredProblem::Malformed,
            };
            StructuredProblem::Valid { kind, detail }
        }
        Some(_) => StructuredProblem::Malformed,
    }
}

const RATE_LIMIT_PHRASES: &[&str] = &[
    "429",
    "rate limit",
    "rate-limit",
    "rate limited",
    "rate-limited",
    "too many requests",
    "quota exceeded",
    "quota limit",
];

fn classify_provider_diagnostic_detail(extra: &Map<String, Value>) -> Option<&'static str> {
    let structured_problem = parse_structured_problem(extra);

    // 1. Resolve all recognized structured `problem.kind` values before
    // evaluating any free-text diagnostics so conflicting text never
    // overrides authoritative structured auth/lock kinds.
    let problem_detail = match structured_problem {
        StructuredProblem::Valid { kind, detail } => {
            match kind {
                Some("locked") => return Some(PROVIDER_DIAG_LOCKED),
                Some("rejected" | "expired" | "unauthenticated" | "unauthorized") => {
                    return Some(PROVIDER_DIAG_EXPIRED);
                }
                _ => {}
            }
            detail
        }
        StructuredProblem::Malformed => return Some(PROVIDER_DIAG_GENERIC),
        StructuredProblem::Omitted => None,
    };

    // 2. Collect each present diagnostic text field independently so a
    // transport term in one field never masks credential loss in another.
    let mut fields: Vec<String> = Vec::new();
    for key in [
        "error",
        "errorMessage",
        "error_message",
        "message",
        "reason",
    ] {
        if let Some(text) = extra
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            fields.push(text.to_ascii_lowercase());
        }
    }
    if let Some(detail) = problem_detail {
        fields.push(detail.to_ascii_lowercase());
    }
    if fields.is_empty() && !provider_has_failure_evidence(extra) {
        return None;
    }

    if fields
        .iter()
        .any(|lower| contains_any_unnegated_ascii_phrase(lower, CREDENTIAL_LOCK_PHRASES))
    {
        return Some(PROVIDER_DIAG_LOCKED);
    }
    if fields
        .iter()
        .any(|lower| text_indicates_credential_loss(lower))
    {
        return Some(PROVIDER_DIAG_EXPIRED);
    }
    if fields
        .iter()
        .any(|lower| contains_any_ascii_phrase(lower, RATE_LIMIT_PHRASES))
    {
        return Some(PROVIDER_DIAG_RATE_LIMIT);
    }
    Some(PROVIDER_DIAG_GENERIC)
}

/// Provider availability entry returned by `paseo provider ls`.
///
/// Deserializes strictly through [`crate::buzz::StrictJsonValue`] so duplicate
/// object keys at the top level or inside nested `extra` objects are rejected
/// before materializing `extra`, normalizes untrusted diagnostic fields
/// (`error`, `errorMessage`, `error_message`, `message`, `reason`, `problem`)
/// into safe fixed category strings so `Debug`/`Serialize` never echo raw
/// credentials, preserves omitted (`None`) vs explicit `available`
/// (`Some(bool)`), and rejects `null`/non-boolean `available`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ProviderInfo {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available: Option<bool>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl<'de> Deserialize<'de> for ProviderInfo {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = crate::buzz::StrictJsonValue::deserialize(deserializer)
            .map_err(|_| serde::de::Error::custom("invalid provider JSON"))?
            .into_inner();
        let Value::Object(mut map) = value else {
            return Err(serde::de::Error::custom("expected provider JSON object"));
        };
        let provider = match map.remove("provider") {
            Some(Value::String(s)) => s,
            _ => {
                return Err(serde::de::Error::custom(
                    "missing or non-string provider field",
                ))
            }
        };
        let available = match map.remove("available") {
            None => None,
            Some(Value::Bool(flag)) => Some(flag),
            Some(_) => return Err(serde::de::Error::custom("non-boolean available field")),
        };
        let mut info = Self {
            provider,
            available,
            extra: map,
        };
        info.sanitize_diagnostics();
        Ok(info)
    }
}

impl ProviderInfo {
    /// Human-readable provider label reported by Paseo (`label`), when present.
    pub fn label(&self) -> Option<&str> {
        self.extra
            .get("label")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Raw Paseo status string (`available`, `unavailable`, `error`, etc.), if present.
    pub fn status(&self) -> Option<&str> {
        match parse_provider_status(&self.extra) {
            ParsedProviderStatus::Value(status) => Some(status),
            ParsedProviderStatus::Omitted | ParsedProviderStatus::Invalid(_) => None,
        }
    }

    /// Whether the provider is enabled in Paseo.
    ///
    /// Live `paseo provider ls --json` emits `"enabled": "Enabled"` or `"Disabled"`,
    /// while older fixtures may emit a JSON boolean or omit the field. Explicit
    /// `null`, unrecognized strings, and non-boolean values fail closed as disabled.
    pub fn is_enabled(&self) -> bool {
        matches!(
            parse_provider_enabled(&self.extra),
            ParsedProviderEnabled::Omitted | ParsedProviderEnabled::Bool(true)
        )
    }

    /// Whether Paseo reports this provider as both enabled and available to run sessions.
    ///
    /// Shares validation rules with [`parse_paseo_providers_json`]: fails closed on
    /// malformed provider IDs, explicit `null`/blank/non-string `status` or `enabled`,
    /// explicit `available: false` contradicting `status: "available"`, and non-null
    /// failure evidence (`error`, `errorMessage`, `error_message`, `problem`).
    pub fn is_available(&self) -> bool {
        if !self.is_enabled()
            || validate_provider_id(&self.provider).is_err()
            || provider_has_failure_evidence(&self.extra)
        {
            return false;
        }
        match (self.available, parse_provider_status(&self.extra)) {
            (_, ParsedProviderStatus::Invalid(_)) => false,
            (Some(false), _) => false,
            (Some(true), ParsedProviderStatus::Omitted) => true,
            (Some(true) | None, ParsedProviderStatus::Value(status)) => {
                status.eq_ignore_ascii_case("available")
            }
            (None, ParsedProviderStatus::Omitted) => false,
        }
    }

    /// Default mode ID reported by Paseo (`defaultMode`), when present.
    pub fn default_mode(&self) -> Option<&str> {
        self.extra
            .get("defaultMode")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Comma-separated mode labels reported by Paseo (`modes`), when present.
    pub fn mode_labels(&self) -> Vec<&str> {
        self.extra
            .get("modes")
            .and_then(Value::as_str)
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|label| !label.is_empty())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Normalized live status string for API/UI reporting.
    pub fn effective_status(&self) -> &'static str {
        if !self.is_enabled() {
            "disabled"
        } else if self.is_available() {
            "available"
        } else if self
            .status()
            .is_some_and(|s| s.eq_ignore_ascii_case("error"))
            || provider_has_failure_evidence(&self.extra)
        {
            "error"
        } else {
            "unavailable"
        }
    }

    /// Classifies and strips raw diagnostic fields (`error`, `errorMessage`,
    /// `error_message`, `message`, `reason`, `problem`) once on decode so
    /// `Debug` and `Serialize` never reproduce untrusted vendor text or echoed
    /// credentials, while preserving failure-evidence vs diagnostic-only
    /// semantics and stable safe categories across round trips.
    fn sanitize_diagnostics(&mut self) {
        let has_failure = provider_has_failure_evidence(&self.extra);
        let detail = classify_provider_diagnostic_detail(&self.extra);
        let available = self.is_available();
        for key in PROVIDER_ALL_DIAGNOSTIC_KEYS {
            self.extra.remove(*key);
        }
        if has_failure {
            let safe = detail.unwrap_or(PROVIDER_DIAG_GENERIC);
            self.extra
                .insert("error".to_owned(), Value::String(safe.to_owned()));
        } else if !available {
            if let Some(safe) = detail {
                self.extra
                    .insert("reason".to_owned(), Value::String(safe.to_owned()));
            }
        }
    }

    /// Optional sanitized diagnostic detail for a non-available provider.
    ///
    /// Classifies raw or already-normalized provider error fields (`error`,
    /// `errorMessage`, `error_message`, `message`, `reason`, and `problem`)
    /// internally and returns fixed trusted category text so untrusted CLI
    /// diagnostics or echoed credentials never escape into API/UI responses.
    /// Generic and rate-limit messages avoid auth/lock keywords so downstream
    /// `infer_auth_from_paseo` never spuriously implies authentication loss.
    pub fn error_detail(&self) -> Option<&'static str> {
        if self.is_available() {
            return None;
        }
        classify_provider_diagnostic_detail(&self.extra)
    }

    /// Validates one decoded provider entry against strict snapshot invariants.
    fn validate_snapshot_entry(&self) -> AdapterResult<()> {
        validate_provider_id(&self.provider).map_err(AdapterError::malformed)?;
        let status = match parse_provider_status(&self.extra) {
            ParsedProviderStatus::Omitted => None,
            ParsedProviderStatus::Value(s) => Some(s),
            ParsedProviderStatus::Invalid(msg) => return Err(AdapterError::malformed(msg)),
        };
        if matches!(
            parse_provider_enabled(&self.extra),
            ParsedProviderEnabled::Invalid
        ) {
            return Err(AdapterError::malformed(
                "invalid paseo providers output: malformed enabled field",
            ));
        }
        if let (Some(avail_flag), Some(status_str)) = (self.available, status) {
            let status_available = status_str.eq_ignore_ascii_case("available");
            if avail_flag != status_available {
                return Err(AdapterError::malformed(
                    "contradictory paseo provider availability: available disagrees with status",
                ));
            }
        }
        let positive_availability = self.available == Some(true)
            || status.is_some_and(|s| s.eq_ignore_ascii_case("available"));
        if positive_availability && provider_has_failure_evidence(&self.extra) {
            return Err(AdapterError::malformed(
                "contradictory paseo provider availability: positive availability with failure evidence",
            ));
        }
        Ok(())
    }
}

/// Strictly validates and decodes `paseo provider ls --json` output after
/// duplicate-key rejection in [`PaseoCliClient::invoke_strict_sanitized`].
///
/// Shares per-row validation with [`ProviderInfo`] and rejects non-array
/// payloads, non-object rows, case-insensitive duplicate provider IDs,
/// malformed/null `status`/`enabled`/`available` fields, bidirectional
/// `available` vs `status` contradictions, and positive availability alongside
/// non-null failure evidence (`error`/`errorMessage`/`error_message`/`problem`).
/// Retains `"status": "available"` alongside `"enabled": "Disabled"`/`false`,
/// which live Paseo emits for installed but administratively disabled providers.
pub(crate) fn parse_paseo_providers_json(raw: Value) -> AdapterResult<Vec<ProviderInfo>> {
    let Value::Array(items) = raw else {
        return Err(AdapterError::malformed(
            "invalid paseo providers output: expected JSON array",
        ));
    };
    let mut seen_provider_ids: BTreeSet<String> = BTreeSet::new();
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if !item.is_object() {
            return Err(AdapterError::malformed(
                "invalid paseo providers output: expected JSON object entry",
            ));
        }
        let info: ProviderInfo = serde_json::from_value(item).map_err(|_| {
            AdapterError::malformed("invalid paseo providers output: malformed provider entry")
        })?;
        info.validate_snapshot_entry()?;
        if !seen_provider_ids.insert(info.provider.to_lowercase()) {
            return Err(AdapterError::malformed(
                "invalid paseo providers output: duplicate provider ID",
            ));
        }
        out.push(info);
    }
    Ok(out)
}

/// Model offered by a Paseo provider (`paseo provider models`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderModel {
    pub id: String,
    pub label: String,
}

/// Normalized inspection status of a Paseo agent.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentInspection {
    pub id: String,
    pub status: String,
    pub provider: String,
    pub model: String,
    pub cwd: String,
    pub archived: bool,
    pub pending_permissions: bool,
    pub last_usage: Option<SessionUsage>,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
    pub workspace_id: Option<String>,
    pub background: bool,
    pub labels: BTreeMap<String, String>,
}

/// Only strict Expediter inspection can attest to the CLI persistence capability.
/// This does not prove a native provider session handle exists.
#[derive(Debug, Clone, PartialEq)]
pub struct ExpediterInspection {
    pub agent: AgentInspection,
    pub supports_session_persistence: bool,
}

/// A queued receipt alone cannot attest to the provider's behavior at dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpediterDelivery {
    /// The adapter preserved owner turns and permissions through actual prompt dispatch.
    Dispatched(Uuid),
    /// Permission-safe dispatch was unavailable or blocked. No prompt may run later.
    Deferred,
}

impl AgentInspection {
    /// Returns `true` if this agent carries Order Up worker labels.
    pub fn is_order_up_worker(&self) -> bool {
        self.labels.contains_key(LABEL_RUN)
            || self.labels.contains_key("kitchen.run")
            || self.labels.contains_key(LABEL_WATCHER_RUN)
    }

    /// Effective status returned to controller loops (`"permission"` when blocked on permissions).
    pub fn effective_status(&self) -> &str {
        if self.pending_permissions {
            "permission"
        } else {
            &self.status
        }
    }
}

fn strict_alias_field<'a>(
    obj: &'a Map<String, Value>,
    keys: &[&str],
    field_name: &str,
) -> AdapterResult<Option<&'a Value>> {
    let mut found: Option<&'a Value> = None;
    for key in keys {
        if let Some(val) = obj.get(*key) {
            if found.is_some() {
                return Err(AdapterError::malformed(format!(
                    "ambiguous alias keys for `{field_name}` in paseo output"
                )));
            }
            found = Some(val);
        }
    }
    Ok(found)
}

fn parse_agent_inspection_object(
    obj: &Map<String, Value>,
    strict_expediter: bool,
) -> AdapterResult<AgentInspection> {
    let str_field = |k: &str| -> AdapterResult<String> {
        obj.get(k)
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| AdapterError::malformed(format!("missing inspect field `{k}`")))
    };
    if strict_expediter {
        let _ = strict_alias_field(obj, &["Id", "id"], "id")?;
        let _ = strict_alias_field(obj, &["Status", "status"], "status")?;
    }
    let raw_pending = if strict_expediter {
        strict_alias_field(
            obj,
            &["PendingPermissions", "pendingPermissions"],
            "PendingPermissions",
        )?
    } else {
        obj.get("PendingPermissions")
            .or_else(|| obj.get("pendingPermissions"))
    };
    let pending_permissions = if strict_expediter {
        match raw_pending {
            Some(Value::Bool(b)) => *b,
            Some(Value::Array(arr)) => !arr.is_empty(),
            Some(Value::Number(n)) => n
                .as_u64()
                .map(|v| v > 0)
                .ok_or_else(|| AdapterError::malformed("invalid PendingPermissions number"))?,
            _ => {
                return Err(AdapterError::malformed(
                    "missing or invalid PendingPermissions in expediter agent inspect",
                ));
            }
        }
    } else {
        match raw_pending {
            None => false,
            Some(Value::Bool(b)) => *b,
            Some(Value::Array(arr)) => !arr.is_empty(),
            Some(Value::Number(n)) => n.as_u64().is_none_or(|v| v > 0),
            // Null or any unrecognized payload fails closed as pending permissions.
            Some(_) => true,
        }
    };
    let archived = if strict_expediter {
        let raw_archived = strict_alias_field(obj, &["Archived", "archived"], "Archived")?;
        let raw_archived_at = strict_alias_field(obj, &["ArchivedAt", "archivedAt"], "ArchivedAt")?;
        let arch_bool = raw_archived.and_then(Value::as_bool).ok_or_else(|| {
            AdapterError::malformed("missing or invalid Archived in expediter agent inspect")
        })?;
        if let Some(at) = raw_archived_at {
            let at_archived = match at {
                Value::Null => false,
                Value::String(s) if !s.trim().is_empty() => true,
                _ => {
                    return Err(AdapterError::malformed(
                        "invalid ArchivedAt in expediter agent inspect",
                    ));
                }
            };
            if at_archived != arch_bool {
                return Err(AdapterError::malformed(
                    "contradictory Archived and ArchivedAt in expediter agent inspect",
                ));
            }
        }
        arch_bool
    } else {
        obj.get("Archived")
            .or_else(|| obj.get("archived"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    };
    let last_usage = obj
        .get("LastUsage")
        .or_else(|| obj.get("lastUsage"))
        .or_else(|| obj.get("usage"))
        .and_then(Value::as_object)
        .and_then(parse_usage_object);
    let opt_str = |keys: &[&str]| -> Option<String> {
        keys.iter()
            .find_map(|k| obj.get(*k).and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    };
    let raw_labels = if strict_expediter {
        strict_alias_field(obj, &["Labels", "labels"], "Labels")?
    } else {
        obj.get("Labels").or_else(|| obj.get("labels"))
    };
    let labels: BTreeMap<String, String> = match raw_labels {
        None | Some(Value::Null) => BTreeMap::new(),
        Some(Value::Object(map)) => {
            let mut out = BTreeMap::new();
            for (k, v) in map {
                if let Some(s) = v.as_str() {
                    out.insert(k.clone(), s.to_owned());
                } else if strict_expediter {
                    return Err(AdapterError::malformed(
                        "non-string label value in expediter agent inspect",
                    ));
                }
            }
            out
        }
        Some(_) if strict_expediter => {
            return Err(AdapterError::malformed(
                "invalid Labels field in expediter agent inspect",
            ));
        }
        Some(_) => BTreeMap::new(),
    };
    Ok(AgentInspection {
        id: str_field("Id")?,
        status: str_field("Status")?,
        provider: str_field("Provider")?,
        model: str_field("Model")?,
        cwd: str_field("Cwd")?,
        archived,
        pending_permissions,
        last_usage,
        created_at: opt_str(&["CreatedAt", "createdAt", "created_at"]),
        updated_at: opt_str(&["UpdatedAt", "updatedAt", "updated_at"]),
        workspace_id: opt_str(&["WorkspaceId", "workspaceId", "workspace_id"]),
        background: obj
            .get("Background")
            .or_else(|| obj.get("background"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        labels,
    })
}

/// Parse a provider usage map (PascalCase `LastUsage` from `paseo agent inspect`
/// or snake/camelCase usage objects from `paseo agent logs`).
pub fn parse_usage_object(map: &Map<String, Value>) -> Option<SessionUsage> {
    let pick_u64 = |keys: &[&str]| -> u64 {
        keys.iter()
            .find_map(|k| map.get(*k).and_then(Value::as_u64))
            .unwrap_or(0)
    };
    let cost_usd = ["CostUsd", "cost_usd", "costUsd"]
        .iter()
        .find_map(|k| map.get(*k).and_then(Value::as_f64))
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(0.0);
    let mut usage = SessionUsage {
        input_tokens: pick_u64(&[
            "InputTokens",
            "input_tokens",
            "inputTokens",
            "prompt_tokens",
        ]),
        output_tokens: pick_u64(&[
            "OutputTokens",
            "output_tokens",
            "outputTokens",
            "completion_tokens",
        ]),
        cached_tokens: pick_u64(&[
            "CachedTokens",
            "cached_tokens",
            "cachedTokens",
            "cache_read_tokens",
            "cacheReadTokens",
            "cache_read_input_tokens",
        ]),
        cache_write_tokens: pick_u64(&[
            "CacheWriteTokens",
            "cache_write_tokens",
            "cacheWriteTokens",
            "cache_creation_input_tokens",
        ]),
        total_tokens: pick_u64(&["TotalTokens", "total_tokens", "totalTokens"]),
        cost_usd,
    };
    if usage.is_zero() {
        None
    } else {
        if usage.total_tokens == 0 {
            usage.total_tokens = usage.normalized_total();
        }
        Some(usage)
    }
}

/// Compute non-negative elapsed seconds between two RFC-3339 timestamps.
pub fn compute_duration_secs(created_at: Option<&str>, updated_at: Option<&str>) -> Option<u64> {
    let start = OffsetDateTime::parse(created_at?.trim(), &Rfc3339).ok()?;
    let end = OffsetDateTime::parse(updated_at?.trim(), &Rfc3339).ok()?;
    let secs = (end - start).whole_seconds();
    (secs >= 0).then_some(secs as u64)
}

/// Deterministically extract summed usage (when emitted in logs) and bounded
/// tool-call/read churn metrics from a Paseo `agent_logs` timeline.
pub fn summarize_agent_logs(logs: &AgentLogs) -> (Option<SessionUsage>, SessionChurnStats) {
    let mut usage_acc = SessionUsage::default();
    let mut tool_counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut read_counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut churn = SessionChurnStats::default();

    for item in &logs.items {
        if let Some(usage_obj) = item
            .get("usage")
            .or_else(|| item.get("LastUsage"))
            .and_then(Value::as_object)
        {
            if let Some(u) = parse_usage_object(usage_obj) {
                usage_acc.add_assign(&u);
            }
        } else if let Some(obj) = item.as_object() {
            if obj.contains_key("input_tokens")
                || obj.contains_key("inputTokens")
                || obj.contains_key("InputTokens")
                || obj.contains_key("output_tokens")
                || obj.contains_key("outputTokens")
                || obj.contains_key("OutputTokens")
                || obj.contains_key("total_tokens")
                || obj.contains_key("totalTokens")
            {
                if let Some(u) = parse_usage_object(obj) {
                    usage_acc.add_assign(&u);
                }
            }
        }

        let kind = item.get("type").and_then(Value::as_str).unwrap_or_default();
        if kind == "tool_call" {
            churn.tool_calls = churn.tool_calls.saturating_add(1);
            let name = item
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("unknown");
            *tool_counts.entry(name.to_owned()).or_default() += 1;

            let is_error = item.get("status").and_then(Value::as_str).is_some_and(|s| {
                s.eq_ignore_ascii_case("error") || s.eq_ignore_ascii_case("failed")
            }) || item
                .get("error")
                .is_some_and(|e| !e.is_null() && e.as_str() != Some(""));
            if is_error {
                churn.tool_errors = churn.tool_errors.saturating_add(1);
            }

            if is_read_tool_name(name) {
                if let Some(path) = extract_read_path(item) {
                    *read_counts.entry(path).or_default() += 1;
                }
            }
        }
    }

    let mut top_tools: Vec<(String, u64)> = tool_counts.into_iter().collect();
    top_tools.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    top_tools.truncate(5);
    churn.top_tools = top_tools;

    let mut repeated_reads: Vec<(String, u64)> = read_counts
        .into_iter()
        .filter(|(_, count)| *count > 1)
        .collect();
    churn.repeated_file_reads = repeated_reads
        .iter()
        .map(|(_, c)| c.saturating_sub(1))
        .sum();
    repeated_reads.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    repeated_reads.truncate(5);
    churn.top_read_files = repeated_reads;

    let usage = if usage_acc.is_zero() {
        None
    } else {
        if usage_acc.total_tokens == 0 {
            usage_acc.total_tokens = usage_acc.normalized_total();
        }
        Some(usage_acc)
    };
    (usage, churn)
}

fn is_read_tool_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "read" | "read_file" | "view_file" | "file_read"
    )
}

fn extract_read_path(item: &Value) -> Option<String> {
    let candidates = [
        item.get("detail"),
        item.get("input"),
        item.get("args"),
        Some(item),
    ];
    for container in candidates.into_iter().flatten() {
        if let Some(obj) = container.as_object() {
            for key in ["file_path", "path", "Path", "AbsolutePath", "filePath"] {
                if let Some(p) = obj
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Some(p.to_owned());
                }
            }
        }
    }
    None
}

/// Fenced JSON block tag for explicit agent milestone checkpoints in Paseo or Buzz threads.
pub const CODER_CHECKPOINT_FENCE: &str = "order-up-checkpoint";

/// Normalized structured event extracted from Paseo CLI `agent_logs` or Buzz thread events,
/// ready for idempotent persistence into `attempt_events` (`LAB-173`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedAttemptEvent {
    pub ts: Option<String>,
    pub source: String,
    pub kind: String,
    pub tool_name: Option<String>,
    pub target: Option<String>,
    pub status: Option<String>,
    pub summary: String,
    pub digest: Option<String>,
    pub source_event_id: String,
}

fn sha256_hex_str(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

fn clip_event_text(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    trimmed.chars().take(max_chars).collect()
}

fn extract_tool_target(item: &Value) -> Option<String> {
    if let Some(path) = extract_read_path(item) {
        return Some(clip_event_text(&path, 512));
    }
    let candidates = [
        item.get("detail"),
        item.get("input"),
        item.get("args"),
        Some(item),
    ];
    for container in candidates.into_iter().flatten() {
        if let Some(obj) = container.as_object() {
            for key in [
                "command",
                "cmd",
                "CommandLine",
                "commandLine",
                "query",
                "pattern",
                "url",
                "directory",
                "cwd",
            ] {
                if let Some(val) = obj
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Some(clip_event_text(val, 512));
                }
            }
        }
    }
    None
}

fn extract_item_timestamp(item: &Value) -> Option<String> {
    for key in ["timestamp", "ts", "created_at", "createdAt"] {
        if let Some(v) = item.get(key) {
            if let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                return Some(s.to_owned());
            }
            if let Some(epoch) = v.as_i64() {
                if let Ok(dt) = OffsetDateTime::from_unix_timestamp(epoch) {
                    if let Ok(fmt) = dt.format(&Rfc3339) {
                        return Some(fmt);
                    }
                }
            }
        }
    }
    None
}

fn extract_item_explicit_id(item: &Value) -> Option<String> {
    for key in [
        "id",
        "call_id",
        "tool_call_id",
        "callId",
        "itemId",
        "event_id",
    ] {
        if let Some(s) = item
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_owned());
        }
    }
    None
}

fn extract_error_snippet(item: &Value) -> Option<String> {
    if let Some(err) = item.get("error") {
        if let Some(s) = err.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            return Some(clip_event_text(s, 400));
        }
        if let Some(msg) = err
            .get("message")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(clip_event_text(msg, 400));
        }
    }
    None
}

/// Keys whose values describe a tool call's result, not its request. They
/// stay out of the repetition digest: shell output carries per-run timestamps,
/// so including it would hide genuinely repeated commands.
const TOOL_RESULT_KEYS: &[&str] = &[
    "output",
    "stdout",
    "stderr",
    "result",
    "exitCode",
    "exit_code",
    "error",
    "duration",
    "durationMs",
    "duration_ms",
];

/// Keys that only name a file. A read that exposes nothing beyond these keys
/// gives no evidence of which range it read.
const TOOL_PATH_KEYS: &[&str] = &[
    "type",
    "file_path",
    "path",
    "Path",
    "AbsolutePath",
    "filePath",
];

/// What the adapter can prove about a tool call's arguments for the loop
/// guard's identical-call detection.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ToolCallArguments {
    /// The provider exposed the request arguments. Equal canonical arguments
    /// mean the same call was repeated.
    Observed(ObservedToolArguments),
    /// The provider exposed only a file path for a read (no range, no
    /// content), so two reads of the same file cannot be shown to repeat.
    Unobservable(UnobservableToolArguments),
}

/// Request arguments with result fields removed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ObservedToolArguments {
    request: serde_json::Map<String, Value>,
}

/// The provider's call id, used to keep each opaque call distinct.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UnobservableToolArguments {
    call_id: String,
}

impl ObservedToolArguments {
    fn from_item(item: &Value) -> Self {
        let request = ["detail", "input", "args"]
            .into_iter()
            .find_map(|key| item.get(key).and_then(Value::as_object))
            .map(|obj| {
                obj.iter()
                    .filter(|(key, _)| !TOOL_RESULT_KEYS.contains(&key.as_str()))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            })
            .unwrap_or_default();
        Self { request }
    }

    /// serde_json maps are key-sorted in this workspace (no preserve_order),
    /// so this serialization is canonical.
    fn canonical(&self) -> String {
        serde_json::to_string(&self.request).unwrap_or_default()
    }

    fn names_only_a_path(&self) -> bool {
        self.request
            .keys()
            .all(|key| TOOL_PATH_KEYS.contains(&key.as_str()))
    }
}

fn is_read_tool_call(item: &Value, name: &str) -> bool {
    name.eq_ignore_ascii_case("read")
        || ["detail", "input", "args"].into_iter().any(|key| {
            item.get(key)
                .and_then(|obj| obj.get("type"))
                .and_then(Value::as_str)
                .is_some_and(|kind| kind.eq_ignore_ascii_case("read"))
        })
}

impl ToolCallArguments {
    /// Classifies a Paseo `tool_call` item. A path-only read becomes
    /// [`ToolCallArguments::Unobservable`] only when the provider supplied a
    /// call id; without one the legacy path-level identity is kept.
    fn from_item(item: &Value, name: &str, call_id: Option<&str>) -> Self {
        let observed = ObservedToolArguments::from_item(item);
        match call_id {
            Some(call_id) if observed.names_only_a_path() && is_read_tool_call(item, name) => {
                Self::Unobservable(UnobservableToolArguments {
                    call_id: call_id.to_owned(),
                })
            }
            _ => Self::Observed(observed),
        }
    }

    /// The component mixed into the event digest.
    fn digest_component(&self) -> String {
        match self {
            Self::Observed(args) => format!("args:{}", args.canonical()),
            Self::Unobservable(args) => format!("call:{}", args.call_id),
        }
    }
}

/// Extracts bounded, deduplicable [`NormalizedAttemptEvent`] items from either
/// local/remote Paseo `agent_logs` items or Buzz relay thread items.
pub fn extract_attempt_events(items: &[Value]) -> Vec<NormalizedAttemptEvent> {
    let mut out = Vec::new();
    let mut dup_counts: BTreeMap<String, u32> = BTreeMap::new();

    for item in items {
        let kind_opt = item.get("type").and_then(Value::as_str);

        // Buzz relay thread items have `{ id, pubkey, content, created_at }` and no `type`.
        if kind_opt.is_none() {
            let Some(id) = item
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let content = item
                .get("content")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default();
            if content.is_empty() {
                continue;
            }
            let ts = extract_item_timestamp(item);
            let digest = sha256_hex_str(content);
            let (kind, status) = if matches!(
                crate::buzz::parse_coder_messages(std::iter::once(content)),
                crate::buzz::CoderThreadState::Error(_)
            ) {
                ("error".to_owned(), Some("fail".to_owned()))
            } else if crate::buzz::extract_fenced_json(content, CODER_CHECKPOINT_FENCE).is_some() {
                ("checkpoint".to_owned(), Some("ok".to_owned()))
            } else if let Some(res) =
                crate::buzz::extract_fenced_json(content, crate::buzz::CODER_RESULT_FENCE)
            {
                match res.get("status").and_then(Value::as_str) {
                    Some("error") => ("error".to_owned(), Some("fail".to_owned())),
                    Some("done") => ("checkpoint".to_owned(), Some("ok".to_owned())),
                    _ => ("note".to_owned(), None),
                }
            } else {
                ("note".to_owned(), None)
            };
            out.push(NormalizedAttemptEvent {
                ts,
                source: "buzz_thread".to_owned(),
                kind,
                tool_name: None,
                target: item
                    .get("pubkey")
                    .and_then(Value::as_str)
                    .map(|p| clip_event_text(p, 64)),
                status,
                summary: coder_event_summary(content),
                digest: Some(digest),
                source_event_id: format!("buzz:{}", clip_event_text(id, 200)),
            });
            continue;
        }

        let item_kind = kind_opt.unwrap_or_default();
        let ts = extract_item_timestamp(item);
        let explicit_id = extract_item_explicit_id(item);

        match item_kind {
            "tool_call" => {
                let name = item
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("unknown");
                let target = extract_tool_target(item);
                let raw_status = item
                    .get("status")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or_default();
                let err_snippet = extract_error_snippet(item);
                let is_error = raw_status.eq_ignore_ascii_case("error")
                    || raw_status.eq_ignore_ascii_case("failed")
                    || err_snippet.is_some();
                let status = if is_error {
                    Some("fail".to_owned())
                } else if raw_status.eq_ignore_ascii_case("completed")
                    || raw_status.eq_ignore_ascii_case("succeeded")
                    || raw_status.eq_ignore_ascii_case("ok")
                    || raw_status.eq_ignore_ascii_case("success")
                {
                    Some("ok".to_owned())
                } else if !raw_status.is_empty() {
                    Some(clip_event_text(&raw_status.to_ascii_lowercase(), 32))
                } else {
                    None
                };

                let mut summary = match &target {
                    Some(t) => format!("{name}({t})"),
                    None => name.to_owned(),
                };
                if let Some(ref st) = status {
                    summary.push_str(&format!(" -> {st}"));
                }
                if let Some(ref err) = err_snippet {
                    summary.push_str(&format!(": {err}"));
                }
                let canonical_for_digest = format!(
                    "tool_call|{name}|{}|{}|{}",
                    target.as_deref().unwrap_or(""),
                    status.as_deref().unwrap_or(""),
                    err_snippet.as_deref().unwrap_or("")
                );
                // Dedup ids keep the argument-free identity so already persisted
                // events keep their source_event_id across this change.
                let identity_digest = sha256_hex_str(&canonical_for_digest);
                let arguments = ToolCallArguments::from_item(item, name, explicit_id.as_deref());
                let digest = sha256_hex_str(&format!(
                    "{canonical_for_digest}|{}",
                    arguments.digest_component()
                ));
                let source_event_id = if let Some(eid) = explicit_id {
                    format!("paseo:tool:{}", clip_event_text(&eid, 200))
                } else if let Some(ref t) = ts {
                    format!(
                        "paseo:tool:{}:{}",
                        clip_event_text(t, 64),
                        &identity_digest[..24]
                    )
                } else {
                    let count = dup_counts.entry(identity_digest.clone()).or_insert(0);
                    let ord = *count;
                    *count = count.saturating_add(1);
                    format!("paseo:tool:h:{}:{ord}", &identity_digest[..24])
                };

                out.push(NormalizedAttemptEvent {
                    ts,
                    source: "paseo_tool".to_owned(),
                    kind: "tool_call".to_owned(),
                    tool_name: Some(clip_event_text(name, 128)),
                    target,
                    status,
                    summary: clip_event_text(&summary, 2048),
                    digest: Some(digest),
                    source_event_id,
                });
            }
            "assistant_message" => {
                let text = item
                    .get("text")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or_default();
                if text.is_empty() {
                    continue;
                }
                let digest = sha256_hex_str(text);
                let kind =
                    if crate::buzz::extract_fenced_json(text, CODER_CHECKPOINT_FENCE).is_some() {
                        "checkpoint".to_owned()
                    } else {
                        "note".to_owned()
                    };
                let source_event_id = if let Some(eid) = explicit_id {
                    format!("paseo:text:{}", clip_event_text(&eid, 200))
                } else if let Some(ref t) = ts {
                    format!("paseo:text:{}:{}", clip_event_text(t, 64), &digest[..24])
                } else {
                    format!("paseo:text:h:{}", &digest[..32])
                };
                out.push(NormalizedAttemptEvent {
                    ts,
                    source: "paseo_text".to_owned(),
                    kind,
                    tool_name: None,
                    target: None,
                    status: None,
                    summary: coder_event_summary(text),
                    digest: Some(digest),
                    source_event_id,
                });
            }
            "error" => {
                let msg = item
                    .get("message")
                    .or_else(|| item.get("text"))
                    .or_else(|| item.get("error"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("session error");
                let digest = sha256_hex_str(msg);
                let source_event_id = if let Some(eid) = explicit_id {
                    format!("paseo:err:{}", clip_event_text(&eid, 200))
                } else if let Some(ref t) = ts {
                    format!("paseo:err:{}:{}", clip_event_text(t, 64), &digest[..24])
                } else {
                    format!("paseo:err:h:{}", &digest[..32])
                };
                out.push(NormalizedAttemptEvent {
                    ts,
                    source: "paseo_text".to_owned(),
                    kind: "error".to_owned(),
                    tool_name: None,
                    target: None,
                    status: Some("fail".to_owned()),
                    summary: clip_event_text(msg, 2048),
                    digest: Some(digest),
                    source_event_id,
                });
            }
            _ => {}
        }
    }

    out
}

/// Review session entry from `review_inventory`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewInventoryEntry {
    pub id: String,
    pub run_id: Option<String>,
    pub session: Option<String>,
}

/// Query to locate a previously launched coding or review session.
#[derive(Debug, Clone)]
pub struct FindSessionQuery {
    pub run_id: Uuid,
    pub session: Uuid,
    pub role: String,
    pub provider: String,
    pub model: String,
    pub expected_cwd: PathBuf,
    pub for_cleanup: bool,
}

/// Query to observe a structured review session (including verdict recovery when idle).
#[derive(Debug, Clone)]
pub struct ObserveReviewQuery {
    pub base_query: FindSessionQuery,
    pub head: String,
    pub expected_agent_id: Option<Uuid>,
    pub prompt: String,
    pub browser_criteria: Vec<String>,
    pub review_checks: Vec<String>,
    pub dispute_ids: Vec<String>,
}

/// Remote Git candidate pushed directly by a remote coding Sandbox (e.g. a Buzz
/// agent) when the OrderUp controller runs read-only alongside a hosted Paseo daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteCandidateRef {
    pub head: String,
    pub branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
}

/// Result of locating/observing a Paseo coding or review session.
#[derive(Debug, Clone, PartialEq)]
pub enum ObservedSession {
    Found {
        id: Uuid,
        status: String,
        recovered_verdict: Option<Value>,
        remote_candidate: Option<RemoteCandidateRef>,
        /// Why an errored remote coder delivered nothing, when its reply says.
        failure: Option<crate::buzz::CoderFailureCategory>,
    },
    Conflict(String),
}

/// Agent timeline returned by `paseo agent logs`.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentLogs {
    pub agent_id: Option<String>,
    pub items: Vec<Value>,
}

const DISCLOSURE_FENCE: &str = "```order-up-assumptions";
const FRICTION_FENCE: &str = "```order-up-friction";
pub const REVIEW_RESPONSES_FENCE: &str = "```order-up-review-responses";

/// Maximum friction complaints accepted per coding attempt ("pick the worst two").
pub const MAX_CODER_FRICTION_ITEMS: usize = 2;

/// Concise prompt guidance describing the optional `order-up-friction` block.
pub const FRICTION_FIELDS: &str = "Fields per item: `kind` (`flaky_test`|`broken_script`|`stale_docs`|`sandbox_tool`|`slow_build`|`unclear_spec`|`other`), `summary` (<=240 chars, what happened), `repro` (<=400 chars, how to reproduce), `cost` (<=160 chars, what it cost you), optional repo-relative `path`.";

/// One bounded, untrusted repo/tooling friction complaint reported by a coder at attempt end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoderFrictionComplaint {
    pub kind: String,
    pub summary: String,
    pub repro: String,
    pub cost: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

fn is_valid_friction_kind(kind: &str) -> bool {
    matches!(
        kind,
        "flaky_test"
            | "broken_script"
            | "stale_docs"
            | "sandbox_tool"
            | "slow_build"
            | "unclear_spec"
            | "other"
    )
}

fn sanitize_friction_path(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_start_matches("./");
    if trimmed.is_empty()
        || trimmed.len() > 240
        || trimmed.starts_with('/')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed.contains(['\r', '\n'])
        || trimmed
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return None;
    }
    Some(trimmed.to_owned())
}

fn parse_coder_friction(raw: &Value) -> Vec<CoderFrictionComplaint> {
    let Some(items) = raw.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        if out.len() >= MAX_CODER_FRICTION_ITEMS {
            break;
        }
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(kind) = obj
            .get("kind")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|k| is_valid_friction_kind(k))
        else {
            continue;
        };
        let summary = obj
            .get("summary")
            .and_then(Value::as_str)
            .map(|s| order_up_core::land_queue::scrub_secrets(&clip_chars(s, 240)))
            .unwrap_or_default();
        let repro = obj
            .get("repro")
            .and_then(Value::as_str)
            .map(|s| order_up_core::land_queue::scrub_secrets(&clip_chars(s, 400)))
            .unwrap_or_default();
        let cost = obj
            .get("cost")
            .and_then(Value::as_str)
            .map(|s| order_up_core::land_queue::scrub_secrets(&clip_chars(s, 160)))
            .unwrap_or_default();
        if summary.is_empty() || repro.is_empty() || cost.is_empty() {
            continue;
        }
        let path = obj
            .get("path")
            .and_then(Value::as_str)
            .and_then(sanitize_friction_path);
        out.push(CoderFrictionComplaint {
            kind: kind.to_owned(),
            summary,
            repro,
            cost,
            path,
        });
    }
    out
}

fn extract_fenced_json_block(text: &str, fence: &str) -> Option<Value> {
    let mut lines = text.lines();
    if !lines.any(|line| line.trim() == fence) {
        return None;
    }
    let mut body = String::new();
    for line in lines {
        if line.trim() == "```" {
            return crate::buzz::parse_strict_json_value(&body).ok();
        }
        body.push_str(line);
        body.push('\n');
    }
    None
}

fn final_assigned_coder_reply(logs: &AgentLogs, expected: Uuid) -> Option<&str> {
    if logs.agent_id.as_deref() != Some(expected.to_string().as_str()) {
        return None;
    }
    let mut response = None;
    for item in &logs.items {
        match item.get("type").and_then(Value::as_str) {
            Some("assistant_message") => response = item.get("text").and_then(Value::as_str),
            Some("user_message") => response = None,
            None if item.get("from_assigned_agent") == Some(&Value::Bool(true)) => {
                response = item.get("content").and_then(Value::as_str);
            }
            _ => {}
        }
    }
    response.filter(|s| s.len() <= MAX_VERDICT_BYTES)
}

fn coder_event_summary(text: &str) -> String {
    if text.contains(DISCLOSURE_FENCE)
        || text.contains(FRICTION_FENCE)
        || text.contains(REVIEW_RESPONSES_FENCE)
    {
        // Don't copy raw advisory payloads into the general event stream.
        "Coder response with structured disclosures".to_owned()
    } else {
        clip_event_text(text, 2048)
    }
}

/// Read only the named `order-up-assumptions` block in the assigned coder's final
/// reply, returning `(assumptions, unverified)`. A generic JSON block could be
/// example code, a tool result, or a remote candidate. Sets `unverified = true`
/// whenever the assigned coder's final reply is missing, oversized, contains
/// duplicate `order-up-assumptions` fences, or contains a fence that could not be
/// parsed cleanly or dropped an `irreversible` entry.
pub fn coder_assumptions_with_status(logs: &AgentLogs, expected: Uuid) -> (Vec<Assumption>, bool) {
    if logs.agent_id.as_deref() != Some(expected.to_string().as_str()) {
        return (Vec::new(), true);
    }
    let mut raw_reply = None;
    for item in &logs.items {
        match item.get("type").and_then(Value::as_str) {
            Some("assistant_message") => raw_reply = item.get("text").and_then(Value::as_str),
            Some("user_message") => raw_reply = None,
            None if item.get("from_assigned_agent") == Some(&Value::Bool(true)) => {
                raw_reply = item.get("content").and_then(Value::as_str);
            }
            _ => {}
        }
    }
    let Some(text) = raw_reply else {
        return (Vec::new(), true);
    };
    if text.len() > MAX_VERDICT_BYTES || text.trim().is_empty() {
        return (Vec::new(), true);
    }
    let fence_count = text
        .lines()
        .filter(|line| line.trim() == DISCLOSURE_FENCE)
        .count();
    if fence_count == 0 {
        return (Vec::new(), false);
    }
    if fence_count > 1 {
        return (Vec::new(), true);
    }
    let Some(items) = extract_fenced_json_block(text, DISCLOSURE_FENCE) else {
        return (Vec::new(), true);
    };
    let accepted = parse_assumptions(&items);
    let unverified =
        order_up_core::assumptions::assumptions_payload_unverified_for_gate(&items, &accepted);
    (accepted, unverified)
}

/// Read up to [`MAX_CODER_FRICTION_ITEMS`] bounded friction complaints from the assigned
/// coder's final reply (`order-up-friction` fenced JSON array). Malformed, oversized, or
/// untrusted-sender blocks return an empty vector and never fail the run.
pub fn coder_friction(logs: &AgentLogs, expected: Uuid) -> Vec<CoderFrictionComplaint> {
    let Some(text) = final_assigned_coder_reply(logs, expected) else {
        return Vec::new();
    };
    extract_fenced_json_block(text, FRICTION_FENCE)
        .map(|items| parse_coder_friction(&items))
        .unwrap_or_default()
}

/// Read structured finding responses (`order-up-review-responses` fenced JSON array)
/// from the assigned coder's final reply. Malformed, oversized, duplicate-fence, or
/// untrusted-sender blocks return an empty vector (fail-closed).
pub fn coder_review_responses(logs: &AgentLogs, expected: Uuid) -> Vec<CoderFindingResponse> {
    let Some(text) = final_assigned_coder_reply(logs, expected) else {
        return Vec::new();
    };
    let fence_count = text
        .lines()
        .filter(|line| line.trim() == REVIEW_RESPONSES_FENCE)
        .count();
    if fence_count != 1 {
        return Vec::new();
    }
    extract_fenced_json_block(text, REVIEW_RESPONSES_FENCE)
        .map(|items| parse_coder_review_responses(&items))
        .unwrap_or_default()
}

/// Target context for resuming an ended remote Buzz Sandbox session in-place
/// by replying in the same Buzz thread (triggering `mention-launch` S3 restore).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoderResumeTarget {
    pub buzz_channel_id: String,
    pub buzz_thread_root: String,
    pub buzz_agent_pubkey: String,
}

/// Request to launch a non-blocking coding session via `paseo run --no-wait`.
#[derive(Debug, Clone)]
pub struct LaunchCoderRequest {
    pub run_id: Uuid,
    pub attempt: u32,
    pub session: Uuid,
    pub provider: String,
    pub model: String,
    pub mode: String,
    pub cwd: PathBuf,
    pub prompt: String,
    pub title: String,
    pub identifier: Option<String>,
    pub project_name: Option<String>,
    pub task_title: Option<String>,
    pub kitchen_id: Option<String>,
    pub repository: Option<String>,
    pub target_id: Option<String>,
    pub extra_env: Vec<(String, String)>,
    pub resume: Option<CoderResumeTarget>,
    /// Explicit controller-owned background workspace ID (`paseo run --workspace`).
    pub workspace_id: Option<String>,
}

/// Request to run a structured review session with `--output-schema`.
#[derive(Debug, Clone)]
pub struct LaunchReviewRequest {
    pub run_id: Uuid,
    pub session: Uuid,
    pub role: String,
    pub head: String,
    pub provider: String,
    pub model: String,
    pub mode: String,
    pub cwd: PathBuf,
    pub prompt: String,
    pub title: String,
    pub schema_path: PathBuf,
    pub wait_timeout: String,
    pub extra_env: Vec<(String, String)>,
    /// Explicit controller-owned background workspace ID (`paseo run --workspace`).
    pub workspace_id: Option<String>,
}

impl LaunchReviewRequest {
    /// Remote reviewers cannot read the controller's local --output-schema path.
    pub(crate) async fn remote_prompt(&self) -> AdapterResult<String> {
        let schema = tokio::fs::read_to_string(&self.schema_path).await?;
        let contract: Value = serde_json::from_str(&schema)
            .map_err(|_| AdapterError::malformed("Invalid review JSON schema"))?;
        if !contract.is_object() {
            return Err(AdapterError::malformed("Expected a review schema object"));
        }
        let mut guidance = String::new();
        if let Some(levels) =
            contract.pointer("/properties/findings/items/properties/severity/enum")
        {
            guidance = format!(
                "For each finding, use only a severity from {levels}. Put the failure scenario and suggested fix in summary. "
            );
        }
        Ok(format!(
            "{}\n\nReply in this thread with exactly one JSON object in a fenced `{}` block. \
             Match the JSON Schema below. Include all required fields and omit undeclared keys. \
             {guidance}Choose one literal value for each enum.\n{schema}",
            self.prompt,
            crate::buzz::REVIEW_RESULT_FENCE,
        ))
    }
}

/// Request to launch the initial dedicated Paseo
/// `"Order Up Expediter"` thread (`order-up.role=workstream-expediter`).
#[derive(Debug, Clone)]
pub struct LaunchExpediterThreadRequest {
    /// Durable first-launch correlation label for reconciliation after an uncertain create.
    pub attempt: Uuid,
    pub provider: String,
    pub model: String,
    pub mode: String,
    pub cwd: PathBuf,
    pub title: String,
    pub prompt: String,
}

/// Request to run a structured builder-watcher analysis session via `paseo run --output-schema`.
#[derive(Debug, Clone)]
pub struct LaunchWatcherRequest {
    pub run_id: Uuid,
    pub provider: String,
    pub model: String,
    pub mode: String,
    pub cwd: PathBuf,
    pub prompt: String,
    pub title: String,
    pub schema_path: PathBuf,
    pub wait_timeout: String,
    pub extra_labels: Vec<(String, String)>,
}

/// Outcome of a structured builder-watcher Paseo session.
#[derive(Debug, Clone)]
pub struct WatcherSessionResult {
    pub agent_id: Option<Uuid>,
    pub payload: Value,
}

/// Request to run a structured auxiliary Paseo turn (e.g. benchmark recon or advisor)
/// with `--output-schema`.
#[derive(Debug, Clone)]
pub struct LaunchStructuredTurnRequest {
    pub run_id: Uuid,
    pub session: Uuid,
    pub role: String,
    pub provider: String,
    pub model: String,
    pub mode: String,
    pub cwd: PathBuf,
    pub prompt: String,
    pub title: String,
    pub schema_path: PathBuf,
    pub wait_timeout: String,
    pub extra_labels: Vec<(String, String)>,
    /// Explicit controller-owned background workspace ID (`paseo run --workspace`).
    pub workspace_id: Option<String>,
    /// Optional hard per-turn USD spend ceiling enforced at the execution boundary.
    /// Backends that cannot enforce a hard per-turn USD ceiling refuse capped launches fail-closed.
    pub max_cost_usd: Option<f64>,
}

/// Outcome of a structured auxiliary Paseo turn.
#[derive(Debug, Clone)]
pub struct StructuredTurnResult {
    pub agent_id: Option<Uuid>,
    pub payload: Value,
}

/// Local Line Cook launcher contract. Remote adapters own their own workspaces.
#[derive(Clone, Debug)]
pub struct CookLauncher {
    pub root: PathBuf,
    pub collector: PathBuf,
}

/// Paseo agent daemon adapter trait.
#[async_trait]
pub trait Paseo: Send + Sync {
    fn cook_launcher(&self) -> Option<CookLauncher> {
        None
    }

    /// Only a directly attached local daemon can attest native session handles.
    fn local_agent_home(&self) -> Option<&Path> {
        None
    }

    async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>>;

    /// Cheap, read-only account usage snapshot (`paseo usage ls --json`).
    /// Must never trigger model inference.
    async fn usage_reports(&self) -> AdapterResult<Vec<crate::paseo_usage::PaseoUsageObservation>> {
        Ok(Vec::new())
    }

    async fn provider_models(&self, provider: &str) -> AdapterResult<Vec<ProviderModel>>;

    async fn inspect_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection>;

    /// Inspect an originating Paseo conversation agent, enriching
    /// `workspace_id`, `background`, and `labels` from `agent ls` when
    /// `agent inspect` omits them (e.g., Paseo 0.17.4).
    async fn inspect_origin_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
        self.inspect_agent(agent_id).await
    }

    /// Inspect an Expediter thread strictly: fails closed on missing/malformed
    /// `PendingPermissions` or `Archived` fields and enriches `labels` from
    /// `agent ls` when `agent inspect` omits them.
    async fn inspect_expediter_agent(&self, agent_id: Uuid) -> AdapterResult<ExpediterInspection> {
        Ok(ExpediterInspection {
            agent: self.inspect_agent(agent_id).await?,
            supports_session_persistence: false,
        })
    }

    async fn wait_provider_failure(&self, agent_id: Uuid)
        -> AdapterResult<Option<ProviderFailure>>;

    async fn stop_agent(&self, agent_id: Uuid) -> AdapterResult<()>;

    async fn stop_run(&self, run_id: Uuid) -> AdapterResult<Vec<String>>;

    async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>>;

    async fn review_sessions(&self, run_id: Uuid, session: Uuid) -> AdapterResult<Vec<String>>;

    async fn find_coder(&self, query: &FindSessionQuery) -> AdapterResult<Option<ObservedSession>>;

    /// Directly inspect a known Paseo agent session by UUID (used when adopting
    /// a session kicked off externally by the Paseo Personal Assistant without
    /// OrderUp's launch labels).
    async fn observe_coder_by_id(&self, agent_id: Uuid) -> AdapterResult<Option<ObservedSession>> {
        let detail = self.inspect_agent(agent_id).await?;
        Ok(Some(ObservedSession::Found {
            id: agent_id,
            status: detail.status,
            recovered_verdict: None,
            remote_candidate: None,
            failure: None,
        }))
    }

    async fn observe_review(
        &self,
        query: &ObserveReviewQuery,
    ) -> AdapterResult<Option<ObservedSession>>;

    async fn agent_logs(&self, agent_id: Uuid, tail: usize) -> AdapterResult<AgentLogs>;

    /// Snapshot per-session token usage and bounded log-churn telemetry before a
    /// Paseo session is closed/archived (Paseo clears `LastUsage` once closed).
    async fn capture_session_telemetry(
        &self,
        agent_id: Uuid,
    ) -> AdapterResult<(Option<SessionUsage>, SessionChurnStats)> {
        let detail = self.inspect_agent(agent_id).await?;
        let (log_usage, mut churn) = match self.agent_logs(agent_id, 200).await {
            Ok(logs) => summarize_agent_logs(&logs),
            Err(_) => (None, SessionChurnStats::default()),
        };
        if churn.duration_secs.is_none() {
            churn.duration_secs =
                compute_duration_secs(detail.created_at.as_deref(), detail.updated_at.as_deref());
        }
        let merged =
            SessionUsage::merge_prefer_primary(detail.last_usage.as_ref(), log_usage.as_ref());
        Ok((merged, churn))
    }

    async fn launch_coder(&self, req: &LaunchCoderRequest) -> AdapterResult<Uuid>;

    /// Ask an existing hosted session for its missing handoff, without relaunching work.
    async fn request_coder_result(&self, _agent_id: Uuid) -> AdapterResult<bool> {
        Ok(false)
    }

    async fn launch_structured_review(&self, req: &LaunchReviewRequest) -> AdapterResult<Value>;

    async fn launch_builder_watcher(
        &self,
        _req: &LaunchWatcherRequest,
    ) -> AdapterResult<WatcherSessionResult> {
        Err(AdapterError::refused(
            None,
            "Builder watcher sessions are not supported by this Paseo adapter",
        ))
    }

    async fn launch_structured_turn(
        &self,
        _req: &LaunchStructuredTurnRequest,
    ) -> AdapterResult<StructuredTurnResult> {
        Err(AdapterError::refused(
            None,
            "Structured auxiliary turns are not supported by this Paseo adapter",
        ))
    }

    /// Whether this adapter enforces an explicit per-turn USD ceiling
    /// (`LaunchStructuredTurnRequest::max_cost_usd`) at the execution boundary.
    /// Defaults to `false` (fail-closed) unless the backend guarantees enforcement.
    fn supports_structured_turn_cost_limit(&self, _provider: &str) -> bool {
        false
    }

    async fn archive_agent(&self, _agent_id: Uuid) -> AdapterResult<()> {
        Ok(())
    }

    /// Send a follow-up message to an existing Paseo worker session without
    /// waiting for completion (used to deliver a validated owner answer to a
    /// pending worker question).
    async fn send_agent(&self, _agent_id: Uuid, _prompt: &str) -> AdapterResult<()> {
        Err(AdapterError::refused(
            None,
            "Sending replies to worker sessions is not supported by this Paseo adapter",
        ))
    }

    /// Override only when the transport protects owner turns and permissions at dispatch,
    /// including permissions raised while a digest waits. Never fall back to worker replies.
    /// Paseo CLI 0.21.6 deliberately inherits this default: even a queued prompt can dismiss
    /// a Codex plan approval raised as the previous turn finishes.
    async fn deliver_expediter_digest(
        &self,
        _agent_id: Uuid,
        _prompt: &str,
    ) -> AdapterResult<ExpediterDelivery> {
        Ok(ExpediterDelivery::Deferred)
    }

    /// Launch the initial dedicated Paseo Workstream
    /// Expediter thread labeled `order-up.role=workstream-expediter`.
    async fn launch_expediter_thread(
        &self,
        _req: &LaunchExpediterThreadRequest,
    ) -> AdapterResult<Uuid> {
        Err(AdapterError::refused(
            None,
            "Launching the Workstream Expediter thread is not supported by this Paseo adapter",
        ))
    }

    /// Create or verify/reuse a controller-owned background workspace for `run_id`
    /// at `cwd` (or `remote_cwd` in remote mode). Never falls back to a foreground
    /// workspace. Returns `(workspace_id, effective_cwd)`.
    async fn ensure_run_background_workspace(
        &self,
        _run_id: Uuid,
        cwd: &Path,
        saved_workspace_id: Option<&str>,
    ) -> AdapterResult<(String, PathBuf)> {
        Ok((
            saved_workspace_id
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| format!("bg-{}", _run_id)),
            cwd.to_path_buf(),
        ))
    }

    async fn workspaces_for_cwd(&self, _cwd: &Path) -> AdapterResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn archive_workspace(&self, _workspace_id: &str) -> AdapterResult<()> {
        Ok(())
    }

    async fn projects_for_cwd(&self, _cwd: &Path) -> AdapterResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn delete_project(&self, _project_id: &str) -> AdapterResult<()> {
        Ok(())
    }
}

/// Extract a worker question from Paseo agent timeline items.
/// Recognizes both `order-up-result` fenced JSON (`status: "needs_input" | "question" | "needs_owner"`)
/// and explicit `NEEDS_OWNER: <question>` handoff lines in the latest assistant message.
pub fn extract_needs_owner_question(items: &[Value]) -> Option<String> {
    if let crate::buzz::CoderThreadState::NeedsInput(q) = parse_remote_coder_from_logs(items) {
        let trimmed = q.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    for item in items.iter().rev() {
        if item.get("type").and_then(Value::as_str) != Some("assistant_message") {
            continue;
        }
        let Some(text) = item.get("text").and_then(Value::as_str) else {
            continue;
        };
        let mut lines = text.lines();
        while let Some(line) = lines.next() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("NEEDS_OWNER:") {
                let mut question = rest.trim().to_owned();
                for next_line in lines.by_ref() {
                    let next_trim = next_line.trim();
                    if next_trim.starts_with("```") {
                        break;
                    }
                    if !question.is_empty() {
                        question.push('\n');
                    }
                    question.push_str(next_trim);
                }
                let final_q = question.trim();
                if !final_q.is_empty() {
                    return Some(final_q.chars().take(4000).collect());
                }
            }
        }
        // Only inspect the latest assistant message so earlier resolved questions
        // in a multi-turn session are never re-triggered.
        break;
    }
    None
}

/// A refusal can include transport tool calls. Treat only a sole, exact
/// assistant notice as a declined launch, never a quote or later answer.
fn declined_subscription(items: &[Value]) -> bool {
    let mut messages = items
        .iter()
        .filter(|item| item["type"] == "assistant_message");
    messages.next().and_then(|item| item["text"].as_str()).map(str::trim)
        == Some("I did not start: Another thread has reserved this worker's Claude subscription. Wait for it to finish or choose another available worker.")
        && messages.next().is_none()
}

/// Parse remote coding output (`order-up-result` fenced JSON) from Paseo
/// `assistant_message` timeline items (e.g. a Buzz ACP provider session).
pub fn parse_remote_coder_from_logs(items: &[Value]) -> crate::buzz::CoderThreadState {
    crate::buzz::parse_coder_messages(items.iter().rev().filter_map(|item| {
        if item.get("type").and_then(Value::as_str) != Some("assistant_message") {
            return None;
        }
        item.get("text").and_then(Value::as_str)
    }))
}

// Only expose known diagnostics. A worker error may include private prompt text.
fn review_system_error(text: &str) -> Option<AdapterError> {
    let message = text
        .trim_start()
        .strip_prefix("[System Error]")?
        .trim_start();
    let reason = if message.starts_with("worker did not pick up the prompt")
        || message.starts_with("Worker pickup unconfirmed")
    {
        "worker pickup unconfirmed. Check the Buzz thread before resuming this draft."
    } else if message.starts_with("lost contact with the agent") {
        "lost contact with the reviewer. Check the Buzz thread before resuming this draft."
    } else {
        "Paseo reported a worker error. Check the review session before resuming."
    };
    Some(AdapterError::unavailable(format!(
        "{REVIEW_INTERRUPTED}{reason}"
    )))
}

/// Inspect a remote Paseo CLI envelope (`output`, `text`, `result`) for a
/// role-matching structured review payload.
///
/// Preserves the distinction between an absent payload (`Ok(None)`) and an
/// authoritative malformed fence or bare JSON payload (`Err(AdapterError::Malformed)`)
/// for BOTH tie-breaker and ordinary reviewer roles so callers stop recovery
/// immediately instead of falling through to older fields or the fetched timeline.
fn extract_remote_review_from_envelope(raw: &Value, role: &str) -> AdapterResult<Option<Value>> {
    for key in ["output", "text", "result"] {
        match raw.get(key) {
            None | Some(Value::Null) => continue,
            Some(Value::String(text)) => {
                if text.trim().is_empty() {
                    continue;
                }
                if let Some(err) = review_system_error(text) {
                    return Err(err);
                }
                if role == "tie-breaker" {
                    match crate::buzz::extract_review_messages_for_role(
                        std::iter::once(text.as_str()),
                        role,
                    ) {
                        crate::buzz::RemoteReviewExtraction::Found(verdict) => {
                            return Ok(Some(verdict.into_value()));
                        }
                        crate::buzz::RemoteReviewExtraction::Malformed => {
                            return Err(AdapterError::malformed(format!(
                                "{REVIEW_INTERRUPTED}malformed structured tie-breaker verdict."
                            )));
                        }
                        crate::buzz::RemoteReviewExtraction::Missing => {}
                    }
                } else {
                    match crate::buzz::extract_latest_fenced_block(
                        text,
                        crate::buzz::REVIEW_RESULT_FENCE,
                    ) {
                        Some(Ok(verdict)) => return Ok(Some(verdict)),
                        Some(Err(())) => {
                            return Err(AdapterError::malformed(format!(
                                "{REVIEW_INTERRUPTED}malformed structured review verdict."
                            )));
                        }
                        None => {}
                    }
                }
            }
            Some(val @ Value::Object(_)) => {
                if role == "tie-breaker" {
                    return match crate::buzz::ExtractedRemoteReview::parse_for_role(
                        val.clone(),
                        role,
                    ) {
                        Some(extracted) => Ok(Some(extracted.into_value())),
                        None => Err(AdapterError::malformed(format!(
                            "{REVIEW_INTERRUPTED}malformed structured tie-breaker verdict."
                        ))),
                    };
                }
                return Ok(Some(val.clone()));
            }
            Some(_) => {
                return Err(AdapterError::malformed(format!(
                    "{REVIEW_INTERRUPTED}unsupported structured {role} envelope field type."
                )));
            }
        }
    }
    Ok(None)
}

fn remote_review_result_for_role(items: &[Value], role: &str) -> AdapterResult<Value> {
    if let Some(err) = items
        .iter()
        .rev()
        .find(|item| item["type"] == "assistant_message")
        .and_then(|item| item["text"].as_str())
        .and_then(review_system_error)
    {
        return Err(err);
    }
    parse_remote_review_from_logs_for_role(items, role).ok_or_else(|| AdapterError::malformed(
        format!("{REVIEW_INTERRUPTED}no attributable structured verdict. Check the review session before resuming.")
    ))
}

/// Parse remote structured review verdict (`order-up-review` fenced JSON) from
/// Paseo `assistant_message` timeline items.
pub fn parse_remote_review_from_logs(items: &[Value]) -> Option<Value> {
    parse_remote_review_from_logs_for_role(items, "review")
}

/// Parse a role-aware remote structured review or tie-breaker payload
/// (`order-up-review` fenced JSON) from Paseo `assistant_message` timeline items.
///
/// Stops at the latest prompt boundary (`user_message` or prompt-injecting
/// `tool_call`) so an older verdict from a previous turn can never authorize
/// an unanswered follow-up, and treats an `assistant_message` with a missing
/// or non-string `text` field as a terminal extraction failure.
pub fn parse_remote_review_from_logs_for_role(items: &[Value], role: &str) -> Option<Value> {
    for item in items.iter().rev() {
        let kind = item.get("type").and_then(Value::as_str).unwrap_or_default();
        match kind {
            "user_message" => break,
            "tool_call"
                if matches!(
                    item.get("name").and_then(Value::as_str).unwrap_or_default(),
                    "agent_message" | "heartbeat" | "change_request_update"
                ) =>
            {
                break;
            }
            "assistant_message" => {
                let text = item.get("text").and_then(Value::as_str)?;
                match crate::buzz::extract_review_messages_for_role(std::iter::once(text), role) {
                    crate::buzz::RemoteReviewExtraction::Found(val) => {
                        return Some(val.into_value());
                    }
                    crate::buzz::RemoteReviewExtraction::Malformed => return None,
                    crate::buzz::RemoteReviewExtraction::Missing => continue,
                }
            }
            _ => continue,
        }
    }
    None
}

/// Configuration for [`PaseoCliClient`].
#[derive(Debug, Clone)]
pub struct PaseoConfig {
    pub cli_path: PathBuf,
    pub home_dir: PathBuf,
    /// Daemon endpoint (`host:port`) passed as `--host` instead of `--home`, for a
    /// controller that runs beside the daemon without sharing its home.
    pub host: Option<String>,
    pub timeout: Duration,
    /// When `true`, target hosted Buzz ACP providers (`buzz acp-bridge`) that execute
    /// in remote Sandboxes rather than local checkouts, using fenced JSON contracts
    /// (`order-up-result` / `order-up-review`) instead of `--output-schema`.
    pub remote_mode: bool,
    /// Optional Paseo workspace cwd override for remote Buzz ACP providers (e.g. `~/buzz`).
    pub remote_cwd: Option<PathBuf>,
}

impl PaseoConfig {
    pub fn new(home_dir: impl Into<PathBuf>) -> Self {
        Self {
            cli_path: PathBuf::from(DEFAULT_PASEO_CLI),
            home_dir: home_dir.into(),
            host: None,
            timeout: Duration::from_secs(90),
            remote_mode: false,
            remote_cwd: None,
        }
    }

    /// Hosted daemons install the Paseo CLI on PATH, outside the NixOS profile.
    pub fn hosted(home_dir: impl Into<PathBuf>) -> Self {
        Self::new(home_dir)
            .with_remote_mode(true)
            .with_cli_path("paseo")
    }

    pub fn with_cli_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.cli_path = path.into();
        self
    }

    /// Select the daemon by endpoint. The Paseo CLI reads `PASEO_PASSWORD` for it.
    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_remote_mode(mut self, enabled: bool) -> Self {
        self.remote_mode = enabled;
        self
    }

    pub fn with_remote_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.remote_cwd = Some(cwd.into());
        self
    }
}

/// Paseo adapter wrapping `paseo ... --json --home <dir>` (or `--host <endpoint>`) via [`CommandRunner`].
#[derive(Clone)]
pub struct PaseoCliClient {
    runner: Arc<dyn CommandRunner>,
    config: PaseoConfig,
}

const WATCHER_WORKSPACE: &str = "Order Up builder watcher";

#[derive(Deserialize)]
struct WorkspaceEntry {
    #[serde(alias = "workspaceId", alias = "id")]
    workspace_id: String,
    cwd: PathBuf,
    #[serde(default)]
    name: String,
    #[serde(default)]
    background: bool,
}

fn same_workspace_path(actual: &Path, expected: &Path) -> bool {
    if actual == expected {
        return true;
    }
    match (
        std::fs::canonicalize(actual),
        std::fs::canonicalize(expected),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Canonical controller-owned background workspace title for a managed run.
pub fn run_background_workspace_title(run_id: Uuid) -> String {
    format!("order-up-run:{run_id}")
}

impl WorkspaceEntry {
    fn is_background_for(&self, cwd: &Path) -> bool {
        self.background
            && same_workspace_path(&self.cwd, cwd)
            && !self.workspace_id.trim().is_empty()
            && !self.workspace_id.starts_with('-')
    }

    fn is_watcher(&self, cwd: &Path) -> bool {
        self.is_background_for(cwd) && self.name == WATCHER_WORKSPACE
    }

    fn is_run_background(&self, run_id: Uuid, cwd: &Path) -> bool {
        self.is_background_for(cwd) && self.name == run_background_workspace_title(run_id)
    }
}

/// Observed status of an identified coder whose reply could not be read.
pub const REPLY_UNREAD_STATUS: &str = "reply_unread";

/// What one hosted coder observation learned from a single log read.
struct RemoteCoderObservation {
    status: String,
    remote_candidate: Option<RemoteCandidateRef>,
    failure: Option<crate::buzz::CoderFailureCategory>,
}

impl RemoteCoderObservation {
    fn new(status: String) -> Self {
        Self {
            status,
            remote_candidate: None,
            failure: None,
        }
    }
}

impl PaseoCliClient {
    /// Apply the current turn's result block to an idle or errored session.
    /// A failed or misaddressed read leaves the session identified but its
    /// reply unread, so no decision is made from it.
    async fn observe_remote_reply(&self, agent_id: Uuid, observation: &mut RemoteCoderObservation) {
        let errored = observation.status == "error";
        if observation.status != "idle" && !errored {
            return;
        }
        let logs = match self.agent_logs(agent_id, 50).await {
            Ok(logs) if logs.agent_id.as_deref() == Some(agent_id.to_string().as_str()) => logs,
            _ => {
                observation.status = REPLY_UNREAD_STATUS.to_owned();
                return;
            }
        };
        let turn = logs
            .items
            .rsplit(|item| item["type"] == "user_message")
            .next()
            .unwrap_or_default();
        match parse_remote_coder_from_logs(turn) {
            crate::buzz::CoderThreadState::Error(category) => {
                observation.status = "error".to_owned();
                observation.failure = Some(category);
            }
            _ if errored => {}
            crate::buzz::CoderThreadState::Done(candidate) => {
                observation.remote_candidate = Some(candidate);
            }
            crate::buzz::CoderThreadState::Running if declined_subscription(&logs.items) => {
                observation.status = "subscription_busy".to_owned();
            }
            crate::buzz::CoderThreadState::Running
            | crate::buzz::CoderThreadState::NeedsInput(_) => {}
        }
    }

    pub fn new(runner: Arc<dyn CommandRunner>, config: PaseoConfig) -> Self {
        Self { runner, config }
    }

    // Paseo's Codex plugin calls its workspace-write preset "auto". Only
    // translate read-only requests inside review checkouts: the cook launcher
    // validates the session path and mounts a throwaway overlay there, so
    // reviewer writes never reach the host checkout.
    fn cook_mode<'a>(&self, provider: &str, mode: &'a str, cwd: &Path, role: &str) -> &'a str {
        if provider != "kitchen-codex" || role == "quality-scorer" {
            return mode;
        }
        let Some(launcher) = self.cook_launcher() else {
            return mode;
        };
        let Ok(relative) = cwd.strip_prefix(launcher.root) else {
            return mode;
        };
        let mut parts = relative.iter();
        let (Some(run), Some(attempt), Some(dir), Some(session), None) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            return mode;
        };
        let canonical_uuid = |part: &std::ffi::OsStr| {
            part.to_str()
                .is_some_and(|s| Uuid::parse_str(s).is_ok_and(|id| id.to_string() == s))
        };
        if !canonical_uuid(run)
            || !canonical_uuid(session)
            || !matches!(attempt.to_str(), Some("1" | "2" | "3"))
        {
            return mode;
        }
        match (dir.to_str(), mode) {
            (Some("implement"), "workspace-write") if role == "implement" => "auto",
            (Some("review" | "second-review"), "read-only") => "auto",
            _ => mode,
        }
    }

    fn run_args(&self, prompt: String, provider: &str, model: &str, mode: &str) -> Vec<String> {
        let mut args = vec![
            "run".into(),
            prompt,
            "--provider".into(),
            provider.into(),
            "--model".into(),
            model.into(),
        ];
        // Hosted Buzz bridges advertise no modes. Paseo rejects even an empty
        // --mode before dispatch. Preserve every explicitly requested mode.
        if !self.config.remote_mode || !mode.is_empty() {
            args.extend(["--mode".into(), mode.into()]);
        }
        args
    }

    async fn invoke(&self, args: Vec<String>, timeout: Duration) -> AdapterResult<Value> {
        let out = self.invoke_raw(args, timeout).await?;
        serde_json::from_slice(&out.stdout)
            .map_err(|err| AdapterError::malformed(format!("invalid JSON from paseo: {err}")))
    }

    /// Invoke `paseo --json` and decode stdout with recursive duplicate-key rejection
    /// before converting to `serde_json::Value` (used for structured review verdicts
    /// so duplicate `verdict` / `decision` keys cannot collapse silently).
    async fn invoke_strict(&self, args: Vec<String>, timeout: Duration) -> AdapterResult<Value> {
        let out = self.invoke_raw(args, timeout).await?;
        crate::buzz::parse_strict_json_slice(&out.stdout)
            .map_err(|err| AdapterError::malformed(format!("invalid JSON from paseo: {err}")))
    }

    /// Invoke `paseo --json` with recursive duplicate-key rejection and return
    /// fixed sanitized errors for both subprocess failures and malformed JSON so
    /// raw stderr, stdout, or offending duplicate keys never escape into
    /// controller run summaries.
    async fn invoke_strict_sanitized(
        &self,
        args: Vec<String>,
        timeout: Duration,
        command_error_message: &'static str,
        malformed_message: &'static str,
    ) -> AdapterResult<Value> {
        let out = self
            .invoke_raw(args, timeout)
            .await
            .map_err(|err| match err {
                AdapterError::CommandFailed { code, .. } => AdapterError::CommandFailed {
                    program: "paseo".to_owned(),
                    code,
                    stderr_tail: "command failed (details omitted)".to_owned(),
                },
                AdapterError::Timeout { timeout, .. } => AdapterError::Timeout {
                    operation: "paseo".to_owned(),
                    timeout,
                },
                AdapterError::Cancelled { .. } => AdapterError::Cancelled {
                    operation: "paseo".to_owned(),
                },
                _ => AdapterError::unavailable(command_error_message),
            })?;
        crate::buzz::parse_strict_json_slice(&out.stdout)
            .map_err(|_| AdapterError::malformed(malformed_message))
    }

    async fn invoke_raw(
        &self,
        mut args: Vec<String>,
        timeout: Duration,
    ) -> AdapterResult<crate::command::CommandOutput> {
        args.push("--json".into());
        match &self.config.host {
            Some(host) => {
                args.push("--host".into());
                args.push(host.clone());
            }
            None => {
                args.push("--home".into());
                args.push(self.config.home_dir.to_string_lossy().into_owned());
            }
        }
        let spec = CommandSpec::new(self.config.cli_path.to_string_lossy().into_owned(), args)
            .with_timeout(timeout)
            .without_env("PASEO_AGENT_ID")
            .without_env("PASEO_WORKSPACE_ID");
        run_checked(self.runner.as_ref(), spec).await
    }

    async fn list_workspaces(&self) -> AdapterResult<Vec<WorkspaceEntry>> {
        let raw = self
            .invoke(
                vec!["workspace".into(), "ls".into(), "--background".into()],
                self.config.timeout,
            )
            .await?;
        serde_json::from_value(raw).map_err(|err| {
            AdapterError::malformed(format!("invalid paseo workspace ls output: {err}"))
        })
    }

    async fn create_background_workspace(
        &self,
        cwd: &Path,
        title: &str,
    ) -> AdapterResult<WorkspaceEntry> {
        let mut args = vec![
            "workspace".into(),
            "create".into(),
            "--isolation".into(),
            "local".into(),
            "--path".into(),
            cwd.to_string_lossy().into_owned(),
        ];
        if !title.trim().is_empty() {
            args.push("--title".into());
            args.push(title.to_owned());
        }
        args.push("--background".into());
        let raw = self.invoke(args, self.config.timeout).await?;
        let workspace: WorkspaceEntry = serde_json::from_value(raw).map_err(|err| {
            AdapterError::malformed(format!("invalid paseo workspace create output: {err}"))
        })?;
        if !workspace.is_background_for(cwd) {
            return Err(AdapterError::malformed(
                "Paseo did not create the requested background workspace",
            ));
        }
        Ok(workspace)
    }

    // The controller serializes watcher runs. Reuse the workspace even after
    // a failed launch or controller restart, but never adopt a user workspace.
    async fn watcher_workspace(&self, cwd: &Path) -> AdapterResult<String> {
        if let Some(entry) = self
            .list_workspaces()
            .await?
            .into_iter()
            .find(|w| w.is_watcher(cwd))
        {
            return Ok(entry.workspace_id);
        }
        let workspace = self
            .create_background_workspace(cwd, WATCHER_WORKSPACE)
            .await?;
        if !workspace.is_watcher(cwd) {
            return Err(AdapterError::malformed(
                "Paseo did not create the requested background watcher workspace",
            ));
        }
        Ok(workspace.workspace_id)
    }

    // A failed "run" can leave an agent behind without returning its ID.
    // Check labels locally as well as in the CLI before touching any session.
    async fn failed_watcher_cleanup(&self, run_id: Uuid) -> AdapterResult<()> {
        let wanted = BTreeMap::from([
            (LABEL_RUN.to_owned(), run_id.to_string()),
            (LABEL_WATCHER_RUN.to_owned(), run_id.to_string()),
            (LABEL_ROLE.to_owned(), "builder-watcher".to_owned()),
        ]);
        let sessions = self
            .query_sessions(&["--global", "--background"], &wanted, &wanted)
            .await?;
        let mut failure = None;
        for id in sessions.iter().filter_map(|s| Uuid::parse_str(&s.id).ok()) {
            // An agent already in error can reject stop. Still try a non-forced archive.
            let _ = self.stop_agent(id).await;
            if let Err(err) = self.archive_agent(id).await {
                failure = Some(err);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn sessions_with(
        &self,
        scope: &[&str],
        wanted: &BTreeMap<String, String>,
    ) -> AdapterResult<Vec<SessionSummary>> {
        let current = self.query_sessions(scope, wanted, wanted).await?;
        let former_wanted: BTreeMap<String, String> = wanted
            .iter()
            .map(|(k, v)| (former_label(k).unwrap_or(k.as_str()).to_string(), v.clone()))
            .collect();
        let former = self.query_sessions(scope, &former_wanted, wanted).await?;
        Ok(merge_dual_query_sessions(current, former))
    }

    async fn query_sessions(
        &self,
        scope: &[&str],
        query_labels: &BTreeMap<String, String>,
        verify_wanted: &BTreeMap<String, String>,
    ) -> AdapterResult<Vec<SessionSummary>> {
        let mut args = vec!["ls".to_string()];
        args.extend(scope.iter().map(|s| (*s).to_string()));
        for (name, value) in query_labels {
            args.push("--label".into());
            args.push(format!("{name}={value}"));
        }
        let raw = self.invoke(args, self.config.timeout).await?;
        let sessions: Vec<SessionSummary> = serde_json::from_value(raw)
            .map_err(|err| AdapterError::malformed(format!("invalid paseo ls output: {err}")))?;
        Ok(sessions
            .into_iter()
            .filter(|s| carries_labels(&s.labels, verify_wanted))
            .collect())
    }
}

fn unwrap_one(value: Value) -> AdapterResult<Value> {
    match value {
        Value::Array(mut arr) => arr
            .drain(..)
            .next()
            .ok_or_else(|| AdapterError::malformed("Paseo returned an empty JSON array")),
        other => Ok(other),
    }
}

fn provider_name_valid(name: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"^[a-z0-9][a-z0-9_-]{0,63}$").expect("valid regex"));
    re.is_match(name)
}

fn model_name_valid(name: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"^[A-Za-z0-9][A-Za-z0-9.\[\]_:/-]{0,127}$").expect("valid model regex")
    });
    re.is_match(name)
}

#[async_trait]
impl Paseo for PaseoCliClient {
    fn cook_launcher(&self) -> Option<CookLauncher> {
        (!self.config.remote_mode).then(|| CookLauncher {
            root: "/var/lib/order-up-cook/work".into(),
            collector: "/run/current-system/sw/bin/order-up-cook-patch".into(),
        })
    }

    fn local_agent_home(&self) -> Option<&Path> {
        (!self.config.remote_mode && self.config.host.is_none())
            .then_some(self.config.home_dir.as_path())
    }

    async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
        let raw = self
            .invoke_strict_sanitized(
                vec!["provider".into(), "ls".into()],
                self.config.timeout,
                "paseo providers lookup failed",
                "invalid paseo providers output: malformed JSON",
            )
            .await?;
        parse_paseo_providers_json(raw)
    }

    async fn usage_reports(&self) -> AdapterResult<Vec<crate::paseo_usage::PaseoUsageObservation>> {
        let raw = self
            .invoke_strict_sanitized(
                vec!["usage".into(), "ls".into()],
                self.config.timeout,
                "paseo usage lookup failed",
                "invalid paseo usage output: malformed JSON",
            )
            .await?;
        crate::paseo_usage::parse_paseo_usage_json(raw)
    }

    async fn provider_models(&self, provider: &str) -> AdapterResult<Vec<ProviderModel>> {
        if !provider_name_valid(provider) {
            return Err(AdapterError::refused(None, "Invalid provider name"));
        }
        let raw = self
            .invoke(
                vec!["provider".into(), "models".into(), provider.into()],
                self.config.timeout,
            )
            .await?;
        let rows = match raw {
            Value::Array(arr) => arr,
            Value::Object(mut map) => match map.remove("models") {
                Some(Value::Array(arr)) => arr,
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        let mut models = Vec::new();
        for row in rows {
            let Some(obj) = row.as_object() else {
                continue;
            };
            let Some(id) = obj.get("id").and_then(Value::as_str) else {
                continue;
            };
            if !model_name_valid(id) {
                continue;
            }
            let label = obj
                .get("model")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    obj.get("label")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or(id)
                .to_string();
            models.push(ProviderModel {
                id: id.to_string(),
                label,
            });
        }
        Ok(models)
    }

    async fn inspect_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
        let raw = self
            .invoke(
                vec!["agent".into(), "inspect".into(), agent_id.to_string()],
                self.config.timeout,
            )
            .await?;
        let detail = unwrap_one(raw)?;
        let obj = detail
            .as_object()
            .ok_or_else(|| AdapterError::malformed("invalid paseo agent inspect object"))?;
        parse_agent_inspection_object(obj, false)
    }

    async fn inspect_expediter_agent(&self, agent_id: Uuid) -> AdapterResult<ExpediterInspection> {
        let raw = self
            .invoke_strict(
                vec!["agent".into(), "inspect".into(), agent_id.to_string()],
                self.config.timeout,
            )
            .await
            .map_err(|err| match err {
                AdapterError::Malformed { .. } => AdapterError::malformed(
                    "invalid or duplicate-key JSON in expediter agent inspect",
                ),
                other => other,
            })?;
        let detail = match raw {
            Value::Object(_) => raw,
            Value::Array(mut arr) if arr.len() == 1 => arr.pop().unwrap(),
            Value::Array(arr) => {
                return Err(AdapterError::malformed(format!(
                    "expected exactly 1 inspect object from paseo, got {}",
                    arr.len()
                )));
            }
            _ => {
                return Err(AdapterError::malformed(
                    "invalid paseo agent inspect payload",
                ));
            }
        };
        let obj = detail
            .as_object()
            .ok_or_else(|| AdapterError::malformed("invalid paseo agent inspect object"))?;
        let inspect_had_explicit_labels =
            strict_alias_field(obj, &["Labels", "labels"], "Labels")?.is_some_and(|v| !v.is_null());
        let mut info = parse_agent_inspection_object(obj, true)?;
        let target_id = agent_id.to_string();
        if info.id.trim() != target_id {
            return Err(AdapterError::malformed("expediter inspect id mismatch"));
        }

        // Cross-check against `paseo agent ls --global --all --background` with
        // recursive duplicate-key rejection: Paseo 0.17–0.21 `agent inspect`
        // omits `Labels`, while `agent ls` exposes authoritative `labels`,
        // `status`, `waitingOn`, and `archivedAt`.
        let ls_raw = self
            .invoke_strict(
                vec![
                    "agent".into(),
                    "ls".into(),
                    "--global".into(),
                    "--all".into(),
                    "--background".into(),
                ],
                self.config.timeout,
            )
            .await
            .map_err(|err| match err {
                AdapterError::Malformed { .. } => {
                    AdapterError::malformed("invalid or duplicate-key JSON in paseo agent ls")
                }
                other => other,
            })?;
        let entries = ls_raw.as_array().ok_or_else(|| {
            AdapterError::malformed("invalid paseo agent ls output during expediter inspect")
        })?;
        let mut matched_entry: Option<&Map<String, Value>> = None;
        for item in entries {
            let Some(map) = item.as_object() else {
                continue;
            };
            let id_match = match (map.get("id"), map.get("Id")) {
                (Some(a), Some(b)) => {
                    a.as_str() == Some(target_id.as_str()) || b.as_str() == Some(target_id.as_str())
                }
                (Some(a), None) => a.as_str() == Some(target_id.as_str()),
                (None, Some(b)) => b.as_str() == Some(target_id.as_str()),
                (None, None) => false,
            };
            if id_match {
                let _ = strict_alias_field(map, &["id", "Id"], "id")?;
                if matched_entry.is_some() {
                    return Err(AdapterError::malformed(format!(
                        "duplicate `{target_id}` entries in paseo agent ls"
                    )));
                }
                matched_entry = Some(map);
            }
        }
        let entry = matched_entry.ok_or_else(|| {
            AdapterError::malformed(format!(
                "expediter agent `{target_id}` missing from paseo agent ls"
            ))
        })?;

        // Require explicit matching `status` on `agent ls`.
        let ls_status = strict_alias_field(entry, &["status", "Status"], "status")?
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AdapterError::malformed("missing or invalid status in paseo agent ls output")
            })?;
        if !ls_status.eq_ignore_ascii_case(info.status.trim()) {
            return Err(AdapterError::malformed(
                "conflicting status between inspect and agent ls",
            ));
        }

        // Require explicit archive evidence (`archived` and/or `archivedAt`) and
        // reject any contradiction between them or with `inspect`.
        let ls_arch_flag = match strict_alias_field(entry, &["archived", "Archived"], "archived")? {
            None => None,
            Some(Value::Bool(b)) => Some(*b),
            Some(_) => {
                return Err(AdapterError::malformed(
                    "invalid archived flag in paseo agent ls output",
                ));
            }
        };
        let ls_arch_at =
            match strict_alias_field(entry, &["archivedAt", "ArchivedAt"], "archivedAt")? {
                None => None,
                Some(Value::Null) => Some(false),
                Some(Value::String(s)) if !s.trim().is_empty() => Some(true),
                Some(_) => {
                    return Err(AdapterError::malformed(
                        "invalid archivedAt value in paseo agent ls output",
                    ));
                }
            };
        let ls_archived = match (ls_arch_flag, ls_arch_at) {
            (Some(a), Some(b)) if a != b => {
                return Err(AdapterError::malformed(
                    "contradictory archived and archivedAt flags in paseo agent ls output",
                ));
            }
            (Some(a), _) => a,
            (None, Some(b)) => b,
            (None, None) => {
                return Err(AdapterError::malformed(
                    "missing archived/archivedAt evidence in paseo agent ls output",
                ));
            }
        };
        if ls_archived != info.archived {
            return Err(AdapterError::malformed(format!(
                "conflicting archived state between inspect ({}) and agent ls ({ls_archived})",
                info.archived
            )));
        }

        // Require explicit `waitingOn` on active/idle rows; preserve compatibility
        // for archived or `closed` rows where Paseo omits `waitingOn`.
        let may_omit_waiting = info.archived || info.status.trim().eq_ignore_ascii_case("closed");
        match strict_alias_field(entry, &["waitingOn", "WaitingOn"], "waitingOn")? {
            None if may_omit_waiting => {}
            None => {
                return Err(AdapterError::malformed(
                    "missing waitingOn in paseo agent ls output for live agent",
                ));
            }
            Some(raw_waiting) => {
                let waiting = match raw_waiting {
                    Value::Number(n) => {
                        n.as_u64().ok_or_else(|| {
                            AdapterError::malformed(
                                "invalid waitingOn number in paseo agent ls output",
                            )
                        })? > 0
                    }
                    Value::Array(arr) => !arr.is_empty(),
                    Value::Bool(b) => *b,
                    _ => {
                        return Err(AdapterError::malformed(
                            "invalid waitingOn value in paseo agent ls output",
                        ));
                    }
                };
                if waiting {
                    info.status = "waiting_on".to_owned();
                }
            }
        }

        if info.workspace_id.is_none() {
            if let Some(ws) = entry
                .get("workspaceId")
                .or_else(|| entry.get("WorkspaceId"))
                .or_else(|| entry.get("workspace_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                info.workspace_id = Some(ws.to_owned());
            }
        }
        if let Some(bg) = entry
            .get("background")
            .or_else(|| entry.get("Background"))
            .and_then(Value::as_bool)
        {
            info.background = bg;
        }

        // Require explicit `labels` object on `agent ls` (reject absent/null/non-object)
        // and reject any conflict with labels returned by `inspect`.
        let raw_ls_labels = strict_alias_field(entry, &["labels", "Labels"], "labels")?
            .ok_or_else(|| AdapterError::malformed("missing labels in paseo agent ls output"))?;
        let ls_map = raw_ls_labels.as_object().ok_or_else(|| {
            AdapterError::malformed("invalid labels object in paseo agent ls output")
        })?;
        let mut parsed = BTreeMap::new();
        for (k, v) in ls_map {
            let s = v.as_str().ok_or_else(|| {
                AdapterError::malformed("non-string label value in paseo agent ls output")
            })?;
            parsed.insert(k.clone(), s.to_owned());
        }
        if inspect_had_explicit_labels {
            if info.labels != parsed {
                return Err(AdapterError::malformed(
                    "conflicting labels between inspect and agent ls",
                ));
            }
        } else {
            info.labels = parsed;
        }

        // Stock agent inspect projects supportsSessionPersistence as Capabilities.Persistence.
        // Do not infer it from a closed status, prior usage, or a matching list row.
        let supports_session_persistence =
            match strict_alias_field(obj, &["Capabilities", "capabilities"], "Capabilities")? {
                Some(Value::Object(caps)) => matches!(
                    strict_alias_field(caps, &["Persistence", "persistence"], "Persistence")?,
                    Some(Value::Bool(true))
                ),
                _ => false,
            };
        Ok(ExpediterInspection {
            agent: info,
            supports_session_persistence,
        })
    }

    async fn inspect_origin_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
        let mut info = self.inspect_agent(agent_id).await?;
        if info.workspace_id.is_none() && !info.background && info.labels.is_empty() {
            let raw = self
                .invoke(
                    vec![
                        "agent".into(),
                        "ls".into(),
                        "--global".into(),
                        "--all".into(),
                        "--background".into(),
                    ],
                    self.config.timeout,
                )
                .await?;
            let entries = raw.as_array().ok_or_else(|| {
                AdapterError::malformed("invalid paseo agent ls output during origin verification")
            })?;
            let target_id = agent_id.to_string();
            let entry = entries
                .iter()
                .find(|item| {
                    item.get("id")
                        .or_else(|| item.get("Id"))
                        .and_then(Value::as_str)
                        == Some(target_id.as_str())
                })
                .ok_or_else(|| {
                    AdapterError::refused(
                        None,
                        "Originating Paseo conversation was not found in live agent listing",
                    )
                })?;
            if let Some(ws) = entry
                .get("workspaceId")
                .or_else(|| entry.get("WorkspaceId"))
                .or_else(|| entry.get("workspace_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                info.workspace_id = Some(ws.to_owned());
            }
            if let Some(bg) = entry
                .get("background")
                .or_else(|| entry.get("Background"))
                .and_then(Value::as_bool)
            {
                info.background = bg;
            }
            if let Some(map) = entry
                .get("labels")
                .or_else(|| entry.get("Labels"))
                .and_then(Value::as_object)
            {
                info.labels = map
                    .iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
                    .collect();
            }
        }
        Ok(info)
    }

    async fn wait_provider_failure(
        &self,
        agent_id: Uuid,
    ) -> AdapterResult<Option<ProviderFailure>> {
        let raw = self
            .invoke(
                vec![
                    "agent".into(),
                    "wait".into(),
                    agent_id.to_string(),
                    "--timeout".into(),
                    "2s".into(),
                ],
                self.config.timeout,
            )
            .await?;
        let detail = unwrap_one(raw)?;
        let status = detail
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let message = detail
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or_default();
        Ok(classify_provider_failure(status, message))
    }

    async fn stop_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
        let _ = self
            .invoke(
                vec!["agent".into(), "stop".into(), agent_id.to_string()],
                self.config.timeout,
            )
            .await?;
        Ok(())
    }

    async fn stop_run(&self, run_id: Uuid) -> AdapterResult<Vec<String>> {
        let mut wanted = BTreeMap::new();
        wanted.insert(LABEL_RUN.to_string(), run_id.to_string());
        let sessions = self
            .sessions_with(&["--global", "--all", "--background"], &wanted)
            .await?;
        let mut stopped = Vec::with_capacity(sessions.len());
        for session in sessions {
            let _ = self
                .invoke(
                    vec!["agent".into(), "stop".into(), session.id.clone()],
                    self.config.timeout,
                )
                .await?;
            stopped.push(session.id);
        }
        Ok(stopped)
    }

    async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
        let mut wanted = BTreeMap::new();
        wanted.insert(LABEL_REVIEW.to_string(), "structured".to_string());
        let sessions = self
            .sessions_with(&["--global", "--all", "--background"], &wanted)
            .await?;
        Ok(sessions
            .into_iter()
            .map(|s| ReviewInventoryEntry {
                run_id: session_label(&s.labels, LABEL_RUN).map(ToOwned::to_owned),
                session: session_label(&s.labels, LABEL_SESSION).map(ToOwned::to_owned),
                id: s.id,
            })
            .collect())
    }

    async fn review_sessions(&self, run_id: Uuid, session: Uuid) -> AdapterResult<Vec<String>> {
        let mut wanted = BTreeMap::new();
        wanted.insert(LABEL_RUN.to_string(), run_id.to_string());
        wanted.insert(LABEL_SESSION.to_string(), session.to_string());
        let sessions = self
            .sessions_with(&["--global", "--all", "--background"], &wanted)
            .await?;
        Ok(sessions.into_iter().map(|s| s.id).collect())
    }

    async fn find_coder(&self, query: &FindSessionQuery) -> AdapterResult<Option<ObservedSession>> {
        let mut wanted = BTreeMap::new();
        wanted.insert(LABEL_RUN.to_string(), query.run_id.to_string());
        wanted.insert(LABEL_SESSION.to_string(), query.session.to_string());
        wanted.insert(LABEL_ROLE.to_string(), "implement".to_string());

        let matches = self
            .sessions_with(&["--global", "--all", "--background"], &wanted)
            .await?;
        if matches.is_empty() {
            return Ok(None);
        }
        if matches.len() != 1 {
            return Ok(Some(ObservedSession::Conflict(
                "Multiple agents claim the same coding session".into(),
            )));
        }
        let agent_id = Uuid::parse_str(&matches[0].id)
            .map_err(|err| AdapterError::malformed(format!("invalid agent UUID: {err}")))?;
        let detail = self.inspect_agent(agent_id).await?;
        let expected_cwd = query.expected_cwd.to_string_lossy();
        let cwd_ok = self.config.remote_mode || detail.cwd == expected_cwd;
        if detail.provider != query.provider
            || detail.model != query.model
            || !cwd_ok
            || detail.id != agent_id.to_string()
        {
            return Ok(Some(ObservedSession::Conflict(
                "Coding session identity or checkout changed".into(),
            )));
        }
        if detail.archived && !query.for_cleanup {
            return Ok(Some(ObservedSession::Conflict(
                "The original coding session was archived".into(),
            )));
        }
        let mut observation = RemoteCoderObservation::new(detail.status);
        if self.config.remote_mode && !query.for_cleanup {
            self.observe_remote_reply(agent_id, &mut observation).await;
        }
        let RemoteCoderObservation {
            status,
            remote_candidate,
            failure,
        } = observation;
        Ok(Some(ObservedSession::Found {
            id: agent_id,
            status,
            recovered_verdict: None,
            remote_candidate,
            failure,
        }))
    }

    async fn observe_coder_by_id(&self, agent_id: Uuid) -> AdapterResult<Option<ObservedSession>> {
        let detail = self.inspect_agent(agent_id).await?;
        if detail.archived {
            return Ok(Some(ObservedSession::Conflict(
                "The attached coding session was archived".into(),
            )));
        }
        let mut observation = RemoteCoderObservation::new(detail.status);
        if self.config.remote_mode {
            self.observe_remote_reply(agent_id, &mut observation).await;
        }
        let RemoteCoderObservation {
            status,
            remote_candidate,
            failure,
        } = observation;
        Ok(Some(ObservedSession::Found {
            id: agent_id,
            status,
            recovered_verdict: None,
            remote_candidate,
            failure,
        }))
    }

    async fn observe_review(
        &self,
        query: &ObserveReviewQuery,
    ) -> AdapterResult<Option<ObservedSession>> {
        let role = query.base_query.role.as_str();
        if !matches!(role, "review" | "second-review" | "tie-breaker") {
            return Err(AdapterError::refused(None, "Invalid reviewer role"));
        }
        let mut wanted = BTreeMap::new();
        wanted.insert(LABEL_RUN.to_string(), query.base_query.run_id.to_string());
        wanted.insert(
            LABEL_SESSION.to_string(),
            query.base_query.session.to_string(),
        );
        wanted.insert(LABEL_ROLE.to_string(), role.to_string());
        wanted.insert(LABEL_REVIEW.to_string(), "structured".to_string());
        wanted.insert(LABEL_HEAD.to_string(), query.head.clone());

        let matches = self
            .sessions_with(&["--global", "--all", "--background"], &wanted)
            .await?;
        if matches.is_empty() {
            return Ok(None);
        }
        if matches.len() != 1 {
            return Ok(Some(ObservedSession::Conflict(
                "Multiple agents claim the same review session".into(),
            )));
        }
        let agent_id = Uuid::parse_str(&matches[0].id)
            .map_err(|err| AdapterError::malformed(format!("invalid agent UUID: {err}")))?;
        let detail = self.inspect_agent(agent_id).await?;
        let expected_cwd = query.base_query.expected_cwd.to_string_lossy();
        let cwd_ok = self.config.remote_mode || detail.cwd == expected_cwd;
        if detail.provider != query.base_query.provider
            || detail.model != query.base_query.model
            || !cwd_ok
            || detail.id != agent_id.to_string()
        {
            return Ok(Some(ObservedSession::Conflict(
                "Review session identity or checkout changed".into(),
            )));
        }
        if detail.archived && !query.base_query.for_cleanup {
            return Ok(Some(ObservedSession::Conflict(
                "The original review session was archived".into(),
            )));
        }

        let mut recovered = None;
        if detail.status == "idle" && !query.base_query.for_cleanup {
            if let Some(expected_id) = query.expected_agent_id {
                if expected_id != agent_id {
                    return Ok(Some(ObservedSession::Conflict(
                        "The saved reviewer identity changed".into(),
                    )));
                }
            }
            let logs = self.agent_logs(agent_id, 200).await?;
            if logs.agent_id.as_deref() != Some(agent_id.to_string().as_str()) {
                return Ok(Some(ObservedSession::Conflict(
                    "The review timeline belongs to a different agent".into(),
                )));
            }
            let local_recovery = if role == "tie-breaker" {
                recover_tie_breaker_verdict(&logs.items, &query.prompt, &query.dispute_ids)
            } else {
                recover_verdict_with_checks_and_disputes(
                    &logs.items,
                    &query.prompt,
                    &query.browser_criteria,
                    &query.review_checks,
                    &query.dispute_ids,
                )
            };
            match local_recovery {
                Ok(verdict) => recovered = Some(verdict),
                Err(_) if self.config.remote_mode => {
                    match remote_review_result_for_role(&logs.items, role) {
                        Ok(verdict) => recovered = Some(verdict),
                        Err(err) => return Ok(Some(ObservedSession::Conflict(err.to_string()))),
                    }
                }
                Err(_) => {
                    return Ok(Some(ObservedSession::Conflict(
                        "The finished reviewer has no attributable structured verdict".into(),
                    )));
                }
            }
        }

        Ok(Some(ObservedSession::Found {
            id: agent_id,
            status: detail.status,
            recovered_verdict: recovered,
            remote_candidate: None,
            failure: None,
        }))
    }

    async fn agent_logs(&self, agent_id: Uuid, tail: usize) -> AdapterResult<AgentLogs> {
        let raw = self
            .invoke_strict(
                vec![
                    "agent".into(),
                    "logs".into(),
                    agent_id.to_string(),
                    "--tail".into(),
                    tail.to_string(),
                ],
                self.config.timeout,
            )
            .await?;
        let (agent, items) = match raw {
            Value::Object(mut map) => {
                let agent = match map.remove("agentId") {
                    Some(Value::String(s)) => Some(s),
                    _ => None,
                };
                let items = match map.remove("items") {
                    Some(Value::Array(arr)) => arr,
                    _ => Vec::new(),
                };
                (agent, items)
            }
            _ => (None, Vec::new()),
        };
        Ok(AgentLogs {
            agent_id: agent,
            items,
        })
    }

    async fn request_coder_result(&self, agent_id: Uuid) -> AdapterResult<bool> {
        if !self.config.remote_mode {
            return Ok(false);
        }
        let detail = self.inspect_agent(agent_id).await?;
        if detail.id != agent_id.to_string()
            || detail.archived
            || detail.effective_status() != "idle"
        {
            return Ok(false);
        }
        self.invoke(
            vec![
                "send".into(),
                agent_id.to_string(),
                "Order Up did not receive a final report. Report only the work already completed. \
                 Do not run tools, edit, push, merge, deploy, or start more work. \
                 If your signed branch and draft PR are ready for independent checks, return the \
                 exact pushed branch, full 40-hex head and draft PR URL in the original fenced `order-up-result` JSON block with status done. \
                 State any pending checks separately. Otherwise return a fenced `order-up-result` JSON block with status error and a concise reason. \
                 If signing, pushing or opening the draft was unavailable, add \"category\":\"publication_unavailable\". \
                 Never guess a ref or report an incomplete change as done.".into(),
                "--behavior".into(),
                "queue".into(),
                "--no-wait".into(),
            ],
            self.config.timeout,
        ).await?;
        Ok(true)
    }

    async fn launch_coder(&self, req: &LaunchCoderRequest) -> AdapterResult<Uuid> {
        let prompt = if self.config.remote_mode {
            let worker_header = format!("[order-up-worker run={} role=implement]", req.run_id);
            let prefixed_body = crate::buzz::with_worker_header(&req.prompt, &worker_header);
            format!(
                "{prefixed_body}\n\n\
                 Ending the turn ends this coding attempt. Do not end with a progress update or wait for a background notification. \
                 Finish required local checks in this turn. Do not poll or wait for external CI. Report pending checks separately and return the result immediately after opening or updating the draft PR. Order Up verifies CI independently.\n\
                 When finished, push your signed branch to origin, open or update a draft PR (do not merge; omit `pr_url` only if the forge has no pull requests), and end your reply with a fenced `{fence}` JSON block:\n\
                 ```{fence}\n\
                 {{\"status\":\"done\",\"head\":\"<40-hex-commit-sha>\",\"branch\":\"<pushed-branch>\",\"pr_url\":\"<draft-pr-url>\"}}\n\
                 ```\n\
                 If you need an answer from the owner, reply with `{{\"status\":\"needs_input\",\"question\":\"<exact question>\"}}` inside `{fence}`.\n\
                 If blocked by an unrecoverable error, reply with `{{\"status\":\"error\",\"reason\":\"<concise reason>\"}}` inside `{fence}`.",
                fence = crate::buzz::CODER_RESULT_FENCE,
            )
        } else {
            req.prompt.clone()
        };
        let effective_cwd = if self.config.remote_mode {
            self.config
                .remote_cwd
                .as_deref()
                .unwrap_or(req.cwd.as_path())
        } else {
            req.cwd.as_path()
        };
        let resolved_workspace_id = match req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(ws) => {
                if ws.starts_with('-') {
                    return Err(AdapterError::refused(
                        None,
                        "background_workspace_failed: invalid Paseo workspace ID",
                    ));
                }
                ws.to_owned()
            }
            None => {
                let (ws_id, _) = self
                    .ensure_run_background_workspace(req.run_id, effective_cwd, None)
                    .await?;
                ws_id
            }
        };
        let mode = self.cook_mode(&req.provider, &req.mode, effective_cwd, "implement");
        let mut args = self.run_args(prompt, &req.provider, &req.model, mode);
        for (k, v) in &req.extra_env {
            args.push("--env".into());
            args.push(format!("{k}={v}"));
        }
        args.extend(["--workspace".into(), resolved_workspace_id]);
        args.extend([
            "--cwd".into(),
            effective_cwd.to_string_lossy().into_owned(),
            "--title".into(),
            req.title.clone(),
            "--label".into(),
            format!("{LABEL_RUN}={}", req.run_id),
        ]);
        if let Some(ref ident) = req.identifier {
            let project = req
                .project_name
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| ident.rsplit_once('-').map_or(ident.as_str(), |(p, _)| p));
            args.extend([
                "--label".into(),
                format!(
                    "order-up.project={}",
                    utf8_percent_encode(project, NON_ALPHANUMERIC)
                ),
                "--label".into(),
                format!("order-up.workstream={ident}"),
                "--label".into(),
                format!("order-up.attempt={}", req.attempt),
            ]);
            if let Some(ref task_title) = req.task_title {
                let clipped: String = task_title.chars().take(200).collect();
                args.extend([
                    "--label".into(),
                    format!(
                        "order-up.title={}",
                        utf8_percent_encode(&clipped, NON_ALPHANUMERIC)
                    ),
                ]);
            }
        }
        args.extend([
            "--label".into(),
            format!("{LABEL_ROLE}=implement"),
            "--label".into(),
            format!("{LABEL_SESSION}={}", req.session),
            "--no-wait".into(),
        ]);

        let raw = self.invoke(args, self.config.timeout).await?;
        let response = unwrap_one(raw)?;
        let id_str = response
            .get("agentId")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("paseo run response missing agentId"))?;
        let agent_id = Uuid::parse_str(id_str)
            .map_err(|err| AdapterError::malformed(format!("invalid agentId UUID: {err}")))?;

        Ok(agent_id)
    }

    async fn launch_structured_review(&self, req: &LaunchReviewRequest) -> AdapterResult<Value> {
        let review_label = match req.role.as_str() {
            "review" | "second-review" | "tie-breaker" => "structured",
            "review-eval" => "eval",
            r if r.starts_with("review_specialist:") => "structured",
            _ => {
                return Err(AdapterError::refused(
                    None,
                    "Reviewer sessions require a structured verdict",
                ));
            }
        };
        let prompt = if self.config.remote_mode {
            let header = format!("[order-up-worker run={} role={}]", req.run_id, req.role);
            crate::buzz::with_worker_header(&req.remote_prompt().await?, &header)
        } else {
            req.prompt.clone()
        };
        let effective_cwd = if self.config.remote_mode {
            self.config
                .remote_cwd
                .as_deref()
                .unwrap_or(req.cwd.as_path())
        } else {
            req.cwd.as_path()
        };
        let mode = self.cook_mode(&req.provider, &req.mode, effective_cwd, &req.role);
        let mut args = self.run_args(prompt, &req.provider, &req.model, mode);
        // Keep evaluation baselines, hosted agents and other providers on their own defaults.
        if !self.config.remote_mode
            && req.provider == "kitchen-codex"
            && review_label == "structured"
        {
            args.extend(["--thinking".into(), "high".into()]);
        }
        for (k, v) in &req.extra_env {
            args.push("--env".into());
            args.push(format!("{k}={v}"));
        }
        // Hosted evaluations carry a complete inline fixture. Never send a
        // temporary path from the controller to a different filesystem.
        if !self.config.remote_mode || req.role != "review-eval" || self.config.remote_cwd.is_some()
        {
            args.extend(["--cwd".into(), effective_cwd.to_string_lossy().into_owned()]);
        }
        args.extend([
            "--title".into(),
            req.title.clone(),
            "--label".into(),
            format!("{LABEL_RUN}={}", req.run_id),
            "--label".into(),
            format!("{LABEL_REVIEW}={review_label}"),
            "--label".into(),
            format!("{LABEL_SESSION}={}", req.session),
            "--label".into(),
            format!("{LABEL_ROLE}={}", req.role),
            "--label".into(),
            format!("{LABEL_HEAD}={}", req.head),
            "--wait-timeout".into(),
            req.wait_timeout.clone(),
        ]);
        let workspace_id = match req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(ws) => {
                if ws.starts_with('-') {
                    return Err(AdapterError::refused(
                        None,
                        "background_workspace_failed: invalid Paseo workspace ID",
                    ));
                }
                ws.to_owned()
            }
            None if !self.config.remote_mode
                || req.role != "review-eval"
                || self.config.remote_cwd.is_some() =>
            {
                self.create_background_workspace(effective_cwd, &req.title)
                    .await
                    .map_err(|err| {
                        AdapterError::refused(None, format!("background_workspace_failed: {err}"))
                    })?
                    .workspace_id
            }
            None => String::new(),
        };
        if !workspace_id.is_empty() {
            args.extend(["--workspace".into(), workspace_id]);
        }
        if !self.config.remote_mode {
            args.extend([
                "--output-schema".into(),
                req.schema_path.to_string_lossy().into_owned(),
            ]);
        }
        // Allow slightly longer than wait_timeout (minimum 16m) so paseo exits cleanly.
        let cmd_timeout = parse_wait_timeout_secs(&req.wait_timeout)
            .map(|secs| Duration::from_secs(secs.saturating_add(60)))
            .unwrap_or_else(|| Duration::from_secs(16 * 60))
            .max(Duration::from_secs(16 * 60));
        let raw = self.invoke_strict(args, cmd_timeout).await.map_err(|err| {
            if !self.config.remote_mode {
                err
            } else if let AdapterError::Malformed { message } = err {
                if message.starts_with(REVIEW_INTERRUPTED) {
                    AdapterError::malformed(message)
                } else {
                    AdapterError::malformed(format!("{REVIEW_INTERRUPTED}{message}"))
                }
            } else {
                AdapterError::unavailable(format!("{REVIEW_INTERRUPTED}Paseo did not confirm completion. Check the review session before resuming."))
            }
        })?;
        if self.config.remote_mode
            && raw
                .get("status")
                .is_some_and(|s| s != "completed" && s != "idle")
        {
            return Err(AdapterError::unavailable(format!("{REVIEW_INTERRUPTED}Paseo did not confirm completion. Check the review session before resuming.")));
        }
        if let Some(obs) = envelope_observed_model(&raw) {
            if let Some(reason) = observed_model_mismatch(&req.model, obs) {
                return Err(AdapterError::refused(None, reason));
            }
        }
        let is_direct_verdict = raw.get("agentId").is_none()
            && crate::buzz::ExtractedRemoteReview::parse_for_role(raw.clone(), &req.role).is_some();
        if !self.config.remote_mode || is_direct_verdict {
            return Ok(raw);
        }
        if let Some(verdict) = extract_remote_review_from_envelope(&raw, &req.role)? {
            return Ok(verdict);
        }
        // The CLI envelope is transport metadata, never a review verdict.
        let agent_id = raw["agentId"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
            .ok_or_else(|| {
                AdapterError::malformed(format!(
                    "{REVIEW_INTERRUPTED}missing verdict and reviewer identity."
                ))
            })?;
        let logs = self.agent_logs(agent_id, 200).await.map_err(|err| {
            if let AdapterError::Malformed { message } = err {
                if message.starts_with(REVIEW_INTERRUPTED) {
                    AdapterError::malformed(message)
                } else {
                    AdapterError::malformed(format!("{REVIEW_INTERRUPTED}{message}"))
                }
            } else {
                AdapterError::unavailable(format!("{REVIEW_INTERRUPTED}could not read the reviewer timeline. Check the session before resuming."))
            }
        })?;
        if logs.agent_id.as_deref() != Some(agent_id.to_string().as_str()) {
            return Err(AdapterError::malformed(format!(
                "{REVIEW_INTERRUPTED}review timeline identity mismatch."
            )));
        }
        if let Some(reason) = provider_turn_model_downgrade(&req.model, &logs.items) {
            return Err(AdapterError::refused(None, reason));
        }
        if provider_limit_notice(&logs.items) == Some(ProviderFailure::ModelDowngrade) {
            return Err(AdapterError::refused(
                None,
                format!(
                    "Silent model downgrade rejected during {} review on {}",
                    req.role, req.model
                ),
            ));
        }
        remote_review_result_for_role(&logs.items, &req.role)
    }

    async fn launch_builder_watcher(
        &self,
        req: &LaunchWatcherRequest,
    ) -> AdapterResult<WatcherSessionResult> {
        let mode = self.cook_mode(&req.provider, &req.mode, &req.cwd, "builder-watcher");
        let mut args = self.run_args(req.prompt.clone(), &req.provider, &req.model, mode);
        args.extend([
            "--cwd".into(),
            req.cwd.to_string_lossy().into_owned(),
            "--title".into(),
            req.title.clone(),
            "--workspace".into(),
            self.watcher_workspace(&req.cwd).await?,
            "--label".into(),
            format!("{LABEL_RUN}={}", req.run_id),
            "--label".into(),
            format!("{LABEL_WATCHER_RUN}={}", req.run_id),
            "--label".into(),
            format!("{LABEL_ROLE}=builder-watcher"),
            "--output-schema".into(),
            req.schema_path.to_string_lossy().into_owned(),
            "--wait-timeout".into(),
            req.wait_timeout.clone(),
        ]);
        for (key, value) in &req.extra_labels {
            args.push("--label".into());
            args.push(format!("{key}={value}"));
        }
        let payload = match self.invoke(args, Duration::from_secs(6 * 60)).await {
            Ok(payload) => payload,
            Err(err) => {
                if let Err(cleanup) = self.failed_watcher_cleanup(req.run_id).await {
                    return Err(AdapterError::unavailable(format!(
                        "{err}; watcher cleanup failed: {cleanup}"
                    )));
                }
                return Err(err);
            }
        };
        let mut agent_id = payload
            .get("agentId")
            .and_then(Value::as_str)
            .and_then(|raw| Uuid::parse_str(raw).ok());
        if agent_id.is_none() {
            let mut wanted = BTreeMap::new();
            wanted.insert(LABEL_WATCHER_RUN.to_string(), req.run_id.to_string());
            if let Ok(sessions) = self
                .query_sessions(&["--global", "--all", "--background"], &wanted, &wanted)
                .await
            {
                agent_id = sessions
                    .into_iter()
                    .find_map(|s| Uuid::parse_str(&s.id).ok());
            }
        }
        Ok(WatcherSessionResult { agent_id, payload })
    }

    async fn launch_structured_turn(
        &self,
        req: &LaunchStructuredTurnRequest,
    ) -> AdapterResult<StructuredTurnResult> {
        let role = req.role.trim();
        if role.is_empty()
            || !role
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(AdapterError::refused(
                None,
                "Invalid structured turn role label",
            ));
        }
        if role == "quality-scorer" {
            if !order_up_core::scorers::is_allowed_read_only_judge_mode(req.mode.as_str()) {
                return Err(AdapterError::refused(
                    None,
                    format!(
                        "quality-scorer requires an allowlisted read-only mode ({:?}), got `{}`",
                        order_up_core::scorers::ALLOWED_READ_ONLY_JUDGE_MODES,
                        req.mode
                    ),
                ));
            }
            if self.config.remote_mode {
                return Err(AdapterError::refused(
                    None,
                    "quality-scorer refuses remote_mode where remote_cwd would replace the isolated scratch directory",
                ));
            }
        }
        if let Some(limit) = req.max_cost_usd {
            if !limit.is_finite() || limit <= 0.0 {
                return Err(AdapterError::refused(
                    None,
                    "structured turn max_cost_usd must be finite and > 0.0",
                ));
            }
            if !self.supports_structured_turn_cost_limit(&req.provider) {
                return Err(AdapterError::refused(
                    None,
                    format!(
                        "capped structured turn refused: Paseo CLI does not enforce max_cost_usd ({limit:.4} USD) for provider `{}`",
                        req.provider
                    ),
                ));
            }
        }
        let effective_cwd = if self.config.remote_mode {
            self.config
                .remote_cwd
                .as_deref()
                .unwrap_or(req.cwd.as_path())
        } else {
            req.cwd.as_path()
        };
        let prompt = if self.config.remote_mode {
            format!(
                "[order-up-worker run={} role={role}]\n{}\n\nReply with a fenced `order-up-json` JSON object matching the required output schema.",
                req.run_id,
                req.prompt
            )
        } else {
            req.prompt.clone()
        };
        let mode = self.cook_mode(&req.provider, &req.mode, effective_cwd, role);
        let mut args = self.run_args(prompt, &req.provider, &req.model, mode);
        args.extend([
            "--cwd".into(),
            effective_cwd.to_string_lossy().into_owned(),
            "--title".into(),
            req.title.clone(),
            "--label".into(),
            format!("{LABEL_RUN}={}", req.run_id),
            "--label".into(),
            format!("{LABEL_SESSION}={}", req.session),
            "--label".into(),
            format!("{LABEL_ROLE}={role}"),
            "--wait-timeout".into(),
            req.wait_timeout.clone(),
        ]);
        let workspace_id = match req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(ws) => {
                if ws.starts_with('-') {
                    return Err(AdapterError::refused(
                        None,
                        "background_workspace_failed: invalid Paseo workspace ID",
                    ));
                }
                ws.to_owned()
            }
            None if !self.config.remote_mode
                || req.role != "review-eval"
                || self.config.remote_cwd.is_some() =>
            {
                self.create_background_workspace(effective_cwd, &req.title)
                    .await
                    .map_err(|err| {
                        AdapterError::refused(None, format!("background_workspace_failed: {err}"))
                    })?
                    .workspace_id
            }
            None => String::new(),
        };
        if !workspace_id.is_empty() {
            args.extend(["--workspace".into(), workspace_id]);
        }
        if !self.config.remote_mode {
            args.extend([
                "--output-schema".into(),
                req.schema_path.to_string_lossy().into_owned(),
            ]);
        }
        for (key, value) in &req.extra_labels {
            args.push("--label".into());
            args.push(format!("{key}={value}"));
        }
        let raw_payload = self.invoke(args, Duration::from_secs(10 * 60)).await?;
        if let Some(obs) = envelope_observed_model(&raw_payload) {
            if let Some(reason) = observed_model_mismatch(&req.model, obs) {
                return Err(AdapterError::refused(None, reason));
            }
        }
        let mut agent_id = raw_payload
            .get("agentId")
            .and_then(Value::as_str)
            .and_then(|raw| Uuid::parse_str(raw).ok());
        if agent_id.is_none() {
            let mut wanted = BTreeMap::new();
            wanted.insert(LABEL_RUN.to_string(), req.run_id.to_string());
            wanted.insert(LABEL_SESSION.to_string(), req.session.to_string());
            if let Ok(sessions) = self
                .query_sessions(&["--global", "--all", "--background"], &wanted, &wanted)
                .await
            {
                agent_id = sessions
                    .into_iter()
                    .find_map(|s| Uuid::parse_str(&s.id).ok());
            }
        }
        let payload = if self.config.remote_mode {
            let mut recovered = raw_payload
                .get("output")
                .or_else(|| raw_payload.get("text"))
                .or_else(|| raw_payload.get("result"))
                .and_then(Value::as_str)
                .and_then(|text| crate::buzz::extract_fenced_json(text, "order-up-json"));
            if recovered.is_none() {
                if let Some(id) = agent_id {
                    if let Ok(logs) = self.agent_logs(id, 50).await {
                        recovered = logs
                            .items
                            .iter()
                            .rev()
                            .filter(|it| {
                                it.get("type").and_then(Value::as_str) == Some("assistant_message")
                            })
                            .filter_map(|it| it.get("text").and_then(Value::as_str))
                            .find_map(|text| {
                                crate::buzz::extract_fenced_json(text, "order-up-json")
                            });
                    }
                }
            }
            recovered.unwrap_or(raw_payload)
        } else {
            raw_payload
        };
        Ok(StructuredTurnResult { agent_id, payload })
    }

    async fn archive_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
        let _ = self
            .invoke(
                vec!["archive".into(), agent_id.to_string()],
                self.config.timeout,
            )
            .await?;
        Ok(())
    }

    async fn send_agent(&self, agent_id: Uuid, prompt: &str) -> AdapterResult<()> {
        let _ = self
            .invoke(
                vec![
                    "send".into(),
                    agent_id.to_string(),
                    "--no-wait".into(),
                    "--prompt".into(),
                    prompt.to_owned(),
                ],
                self.config.timeout,
            )
            .await?;
        Ok(())
    }

    async fn launch_expediter_thread(
        &self,
        req: &LaunchExpediterThreadRequest,
    ) -> AdapterResult<Uuid> {
        let effective_cwd = if self.config.remote_mode {
            self.config
                .remote_cwd
                .as_deref()
                .unwrap_or(req.cwd.as_path())
        } else {
            req.cwd.as_path()
        };
        let mode = self.cook_mode(
            &req.provider,
            &req.mode,
            effective_cwd,
            order_up_core::expediter::EXPEDITER_PASEO_ROLE,
        );
        let mut args = self.run_args(req.prompt.clone(), &req.provider, &req.model, mode);
        args.extend([
            "--cwd".into(),
            effective_cwd.to_string_lossy().into_owned(),
            "--title".into(),
            req.title.clone(),
            "--label".into(),
            format!(
                "{LABEL_ROLE}={}",
                order_up_core::expediter::EXPEDITER_PASEO_ROLE
            ),
            "--label".into(),
            format!("order-up.expediter-attempt={}", req.attempt),
            "--no-wait".into(),
        ]);
        let raw = self
            .invoke_strict(args, self.config.timeout)
            .await
            .map_err(|err| match err {
                AdapterError::Malformed { .. } => AdapterError::malformed(
                    "invalid or duplicate-key JSON in expediter launch response",
                ),
                other => other,
            })?;
        let response = match raw {
            Value::Object(_) => raw,
            Value::Array(mut arr) if arr.len() == 1 => arr.pop().unwrap(),
            Value::Array(_) => {
                return Err(AdapterError::malformed(
                    "expected exactly 1 launch response object from paseo",
                ));
            }
            _ => {
                return Err(AdapterError::malformed(
                    "invalid paseo expediter launch response payload",
                ));
            }
        };
        let obj = response
            .as_object()
            .ok_or_else(|| AdapterError::malformed("invalid paseo expediter launch object"))?;
        let id_str = strict_alias_field(obj, &["agentId", "AgentId"], "agentId")?
            .and_then(Value::as_str)
            .filter(|s| *s == s.trim() && !s.is_empty())
            .ok_or_else(|| {
                AdapterError::malformed("paseo expediter launch response missing valid agentId")
            })?;
        let id = Uuid::parse_str(id_str).map_err(|_| {
            AdapterError::malformed("invalid agentId UUID in expediter launch response")
        })?;
        if id.is_nil()
            || id_str != id.to_string()
            || !matches!(
                obj.get("status").and_then(Value::as_str),
                Some("created" | "running")
            )
            || obj.contains_key("error")
            || obj.contains_key("Status")
        {
            return Err(AdapterError::malformed("unconfirmed Expediter launch"));
        }
        Ok(id)
    }

    async fn ensure_run_background_workspace(
        &self,
        run_id: Uuid,
        cwd: &Path,
        saved_workspace_id: Option<&str>,
    ) -> AdapterResult<(String, PathBuf)> {
        let effective_cwd = if self.config.remote_mode {
            self.config
                .remote_cwd
                .as_deref()
                .unwrap_or(cwd)
                .to_path_buf()
        } else {
            cwd.to_path_buf()
        };
        let expected_title = run_background_workspace_title(run_id);
        let existing = self.list_workspaces().await.map_err(|err| {
            AdapterError::refused(
                None,
                format!("background_workspace_failed: could not list Paseo workspaces: {err}"),
            )
        })?;
        // Verify ownership, background status, and matching directory before reuse.
        if let Some(saved_id) = saved_workspace_id
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.starts_with('-'))
        {
            if let Some(entry) = existing.iter().find(|w| w.workspace_id == saved_id) {
                if entry.is_run_background(run_id, &effective_cwd) {
                    return Ok((entry.workspace_id.clone(), effective_cwd));
                }
            }
        }
        // Crash recovery: adopt an already-created controller-owned background
        // workspace for this run and directory rather than creating duplicates.
        if let Some(entry) = existing
            .iter()
            .find(|w| w.is_run_background(run_id, &effective_cwd))
        {
            return Ok((entry.workspace_id.clone(), effective_cwd));
        }
        let created = self
            .create_background_workspace(&effective_cwd, &expected_title)
            .await
            .map_err(|err| {
                AdapterError::refused(None, format!("background_workspace_failed: {err}"))
            })?;
        if !created.is_run_background(run_id, &effective_cwd) {
            return Err(AdapterError::refused(
                None,
                "background_workspace_failed: Paseo did not confirm a controller-owned background workspace",
            ));
        }
        Ok((created.workspace_id, effective_cwd))
    }

    async fn workspaces_for_cwd(&self, cwd: &Path) -> AdapterResult<Vec<String>> {
        let entries = self.list_workspaces().await?;
        Ok(entries
            .into_iter()
            .filter(|entry| same_workspace_path(&entry.cwd, cwd))
            .map(|entry| entry.workspace_id)
            .collect())
    }

    async fn archive_workspace(&self, workspace_id: &str) -> AdapterResult<()> {
        let trimmed = workspace_id.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return Err(AdapterError::refused(None, "Invalid Paseo workspace ID"));
        }
        let _ = self
            .invoke(
                vec!["workspace".into(), "archive".into(), trimmed.to_owned()],
                self.config.timeout,
            )
            .await?;
        Ok(())
    }

    async fn projects_for_cwd(&self, cwd: &Path) -> AdapterResult<Vec<String>> {
        #[derive(Deserialize)]
        struct ProjectEntry {
            #[serde(alias = "projectId", alias = "id")]
            project_id: String,
            #[serde(alias = "rootPath")]
            path: String,
        }

        let raw = self
            .invoke(vec!["project".into(), "ls".into()], self.config.timeout)
            .await?;
        let entries: Vec<ProjectEntry> = serde_json::from_value(raw).map_err(|err| {
            AdapterError::malformed(format!("invalid paseo project ls output: {err}"))
        })?;
        Ok(entries
            .into_iter()
            .filter(|entry| same_workspace_path(Path::new(&entry.path), cwd))
            .map(|entry| entry.project_id)
            .collect())
    }

    async fn delete_project(&self, project_id: &str) -> AdapterResult<()> {
        let trimmed = project_id.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return Err(AdapterError::refused(None, "Invalid Paseo project ID"));
        }
        let _ = self
            .invoke(
                vec!["project".into(), "delete".into(), trimmed.to_owned()],
                self.config.timeout,
            )
            .await?;
        Ok(())
    }
}

fn parse_wait_timeout_secs(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if let Some(s) = trimmed.strip_suffix('s') {
        s.parse::<u64>().ok()
    } else if let Some(m) = trimmed.strip_suffix('m') {
        m.parse::<u64>().ok().map(|v| v.saturating_mul(60))
    } else if let Some(h) = trimmed.strip_suffix('h') {
        h.parse::<u64>().ok().map(|v| v.saturating_mul(3600))
    } else {
        trimmed.parse::<u64>().ok()
    }
}

#[cfg(test)]
mod remote_paseo_tests {
    use super::*;
    use serde_json::json;

    // Keep the wire text intact. A Value would erase duplicate keys before extraction.
    #[derive(Clone, Copy)]
    struct ReviewFixture {
        role: &'static str,
        original: &'static str,
        correction: &'static str,
        wrong_role: &'static str,
        duplicate: &'static str,
    }

    fn review_fixtures() -> [ReviewFixture; 3] {
        const PASS: &str = concat!(
            r#"{"verdict":"pass","findings":[],"test_integrity":{"weakened":false,"#,
            r#""hardcoded_or_special_cased":false,"notes":"ok"},"within_task_scope":true,"#,
            r#""dispute_resolutions":[{"finding_id":"F1","decision":"accept","#,
            r#""rationale":"Verified."}]}"#,
        );
        const ACCEPT: &str = concat!(
            r#"{"resolutions":[{"finding_id":"F1","decision":"accept_coder","#,
            r#""rationale":"Verified."}],"summary":"Accept F1."}"#,
        );
        let review = ReviewFixture {
            role: "review",
            original: PASS,
            correction: concat!(
                r#"{"verdict":"changes","findings":[],"test_integrity":{"weakened":false,"#,
                r#""hardcoded_or_special_cased":false,"notes":"ok"},"within_task_scope":true,"#,
                r#""dispute_resolutions":[{"finding_id":"F1","decision":"uphold","#,
                r#""rationale":"Still fails."}]}"#,
            ),
            wrong_role: ACCEPT,
            duplicate: r#"{"verdict":"changes","verdict":"pass"}"#,
        };
        [
            review,
            ReviewFixture {
                role: "second-review",
                ..review
            },
            ReviewFixture {
                role: "tie-breaker",
                original: ACCEPT,
                correction: concat!(
                    r#"{"resolutions":[{"finding_id":"F1","decision":"uphold_reviewer","#,
                    r#""rationale":"Still fails."}],"summary":"Uphold F1."}"#,
                ),
                wrong_role: PASS,
                duplicate: concat!(
                    r#"{"resolutions":[{"finding_id":"F1","decision":"uphold_reviewer","#,
                    r#""decision":"accept_coder","rationale":"Conflict."}],"summary":"Conflict."}"#,
                ),
            },
        ]
    }

    // Keep the exponent as wire text. Its JSON syntax is valid even outside f64 range.
    const STANDALONE_SCALARS: [&str; 5] = [
        r#""changes""#,
        "null",
        "false",
        "-9.75E+999",
        "> `-9.75E+999`\n>",
    ];

    #[test]
    fn review_fixture_remote_message_parity() {
        use crate::buzz::{parse_review_reply_for_role, BuzzEvent};

        let sender = "a".repeat(64);
        for fixture in review_fixtures() {
            let role = fixture.role;
            let check = |messages: &[&str], expected: Option<&Value>| {
                let events: Vec<_> = messages
                    .iter()
                    .enumerate()
                    .map(|(i, text)| BuzzEvent {
                        id: format!("{i:064x}"),
                        pubkey: sender.clone(),
                        content: (*text).to_owned(),
                        created_at: i as i64,
                    })
                    .collect();
                let logs: Vec<_> = messages
                    .iter()
                    .map(|text| json!({"type":"assistant_message","text":text}))
                    .collect();
                let buzz = parse_review_reply_for_role(&events, &sender, role);
                let paseo = parse_remote_review_from_logs_for_role(&logs, role);
                assert_eq!(buzz.as_ref(), expected, "Buzz {role} {messages:?}");
                assert_eq!(paseo.as_ref(), expected, "Paseo {role} {messages:?}");
            };
            let original: Value = serde_json::from_str(fixture.original).unwrap();
            let corrected: Value = serde_json::from_str(fixture.correction).unwrap();
            let first = format!("```order-up-review\n{}\n```", fixture.original);
            check(&["Still checking."], None);
            check(&[&first], Some(&original));
            check(&[&first, "Still checking."], Some(&original));
            let check_tail = |tail: &str, expected: Option<&Value>| {
                check(&[&first, tail], expected);
                check(&[&format!("{first}\n{tail}")], expected);
                check(&[&format!("{}\n{tail}", fixture.original)], expected);
            };
            for scalar in STANDALONE_SCALARS {
                check_tail(scalar, None);
            }
            // A labeled scalar invalidates the stale ruling. Prose keeps the exact payload.
            for (tail, expected) in [
                ("> **Correction:**\n>\n> `tru`", None),
                ("Update: _nu_", None),
                ("Ruling: `-2.5E-`", None),
                ("Final verdict: **false**, previous ruling withdrawn.", None),
                ("Correction: `-2.5E-1`, previous ruling withdrawn.", None),
                ("Update: nullable fields documented.", Some(&original)),
                ("Correction: 2FA is enabled.", Some(&original)),
                ("Example: `-2.5E-1`", Some(&original)),
                ("-9.75E+999 samples", Some(&original)),
            ] {
                check_tail(tail, expected);
            }
            for (raw, expected) in [
                (fixture.correction, Some(&corrected)),
                (fixture.wrong_role, None),
                (fixture.duplicate, None),
                ("[true]", None),
                ("[tru", None),
                ("{\"broken\":", None),
            ] {
                check(&[&first, raw], expected);
                check(&[&format!("{first}\n{raw}")], expected);
                check(&[&format!("{first}\n```json\n{raw}\n```")], expected);
                check(&[&format!("{first}\nCorrection: `{raw}`")], expected);
                check(&[&first, &format!("> 1. **Correction:** {raw}")], expected);
                check(&[&format!("{}{raw}", fixture.original)], expected);
            }
            check(&[&first, &format!("```json\n{}", fixture.correction)], None);
        }
    }

    #[test]
    fn review_fixture_envelope_precedence() {
        for fixture in review_fixtures() {
            let role = fixture.role;
            let original: Value = serde_json::from_str(fixture.original).unwrap();
            let corrected: Value = serde_json::from_str(fixture.correction).unwrap();
            let extract = |value: Value| extract_remote_review_from_envelope(&value, role);
            let output = |value: Value| extract(json!({"output":value,"text":original}));
            assert_eq!(extract(json!({"output":"Still checking."})).unwrap(), None);
            // A null field is absent. Text containing the JSON literal null is authoritative.
            assert_eq!(output(Value::Null).unwrap(), Some(original.clone()));
            for scalar in STANDALONE_SCALARS {
                let stale = json!({"text":scalar,"result":original});
                for result in [output(json!(scalar)), extract(stale)] {
                    assert!(
                        matches!(result, Err(AdapterError::Malformed { .. })),
                        "{role} {scalar}"
                    );
                }
            }
            let last = json!({"text":"Still checking.", "result":original});
            assert_eq!(extract(last).unwrap(), Some(original.clone()));
            let broken = json!({"text":fixture.duplicate, "result":original});
            assert!(matches!(
                extract(broken),
                Err(AdapterError::Malformed { .. })
            ));
            let fallback = json!({"output":"", "text":fixture.correction, "result":original});
            assert_eq!(extract(fallback).unwrap(), Some(corrected.clone()));
            assert_eq!(output(json!(fixture.correction)).unwrap(), Some(corrected));
            for bad in [
                json!(fixture.duplicate),
                json!("{"),
                json!([true]),
                json!(false),
            ] {
                assert!(matches!(output(bad), Err(AdapterError::Malformed { .. })));
            }

            // Ordinary review forwards decoded payloads for evaluation, including a fenced
            // scalar. Tie-breakers reject the wrong shape here. Neither can reuse stale text.
            let wrong: Value = serde_json::from_str(fixture.wrong_role).unwrap();
            for (field, expected) in [
                (wrong.clone(), wrong.clone()),
                (json!(fixture.wrong_role), wrong),
                (json!("```json\nfalse\n```"), json!(false)),
            ] {
                let result = output(field);
                if role == "tie-breaker" {
                    assert!(matches!(result, Err(AdapterError::Malformed { .. })));
                } else {
                    let candidate = result.unwrap().unwrap();
                    assert_eq!(candidate, expected, "{role}");
                    assert!(evaluate_verdict(&candidate, &[]).is_err());
                }
            }
        }
    }

    #[test]
    fn review_fixture_role_evaluation() {
        let expected = ["F1".to_owned()];
        let unrelated = ["F2".to_owned()];
        for fixture in review_fixtures() {
            let role = fixture.role;
            let original: Value = serde_json::from_str(fixture.original).unwrap();
            let mut corrected: Value = serde_json::from_str(fixture.correction).unwrap();
            if role == "tie-breaker" {
                let first = evaluate_tie_breaker_verdict(&original, &expected).unwrap();
                let last = evaluate_tie_breaker_verdict(&corrected, &expected).unwrap();
                assert!(first.verdict().resolutions()[0].is_accept_coder());
                assert!(last.verdict().resolutions()[0].is_uphold_reviewer());
                assert!(evaluate_tie_breaker_verdict(&original, &unrelated).is_err());
            } else {
                let decide = |value: &Value, ids: &[String]| {
                    evaluate_verdict_for_review_with_disputes(
                        value,
                        &[],
                        Some(&[]),
                        Some(ids),
                        false,
                    )
                    .map(|(_, decision)| decision)
                };
                assert_eq!(decide(&original, &expected).unwrap(), "pass", "{role}");
                assert_eq!(decide(&corrected, &expected).unwrap(), "changes", "{role}");
                assert!(decide(&original, &unrelated).is_err(), "{role}");
                corrected["verdict"] = json!("pass");
                assert_eq!(decide(&corrected, &expected).unwrap(), "changes", "{role}");
            }
        }
    }

    #[test]
    fn codex_cook_mode_translates_only_isolated_session_presets() {
        let runner = Arc::new(crate::command::TokioCommandRunner);
        let local = PaseoCliClient::new(runner.clone(), PaseoConfig::new("/tmp/paseo"));
        let hosted = PaseoCliClient::new(runner, PaseoConfig::hosted("/tmp/paseo"));
        let root = local
            .cook_launcher()
            .unwrap()
            .root
            .join(Uuid::new_v4().to_string())
            .join("2");
        let checkout = |role: &str| root.join(role).join(Uuid::new_v4().to_string());
        let coder = checkout("implement");
        let provider = "kitchen-codex";
        assert_eq!(
            local.cook_mode(provider, "workspace-write", &coder, "implement"),
            "auto"
        );
        assert_eq!(
            local.cook_mode(provider, "read-only", &coder, "review"),
            "read-only"
        );
        for dir in ["review", "second-review"] {
            let review = checkout(dir);
            for role in [dir, "recon", "advisor"] {
                assert_eq!(
                    local.cook_mode(provider, "read-only", &review, role),
                    "auto"
                );
            }
            assert_eq!(
                local.cook_mode(provider, "read-only", &review, "quality-scorer"),
                "read-only"
            );
            assert_eq!(
                local.cook_mode("codex", "read-only", &review, dir),
                "read-only"
            );
            assert_eq!(
                hosted.cook_mode(provider, "read-only", &review, dir),
                "read-only"
            );
            assert_eq!(local.cook_mode(provider, "plan", &review, dir), "plan");
        }
        for path in [
            Path::new("/tmp/review/session"),
            &root.join("review/.."),
            &checkout("other"),
        ] {
            assert_eq!(
                local.cook_mode(provider, "read-only", path, "review"),
                "read-only"
            );
        }
    }

    #[test]
    fn assumptions_require_the_assigned_coders_final_named_block() {
        let id = Uuid::new_v4();
        let choice = json!({
            "decision":"Skip empty rows", "basis":"Other imports", "impact":"Fewer errors",
            "confidence":"low", "reversibility":"easy", "file":"src/lib.rs", "line":42
        });
        let text = format!(
            "Private note\n```order-up-assumptions\n[{choice}]\n```\n```order-up-result\n{{}}\n```"
        );
        let mut logs = AgentLogs {
            agent_id: Some(id.to_string()),
            items: vec![json!({"type":"assistant_message", "text":text})],
        };
        assert_eq!(coder_assumptions_with_status(&logs, id).0.len(), 1);
        assert!(coder_assumptions_with_status(&logs, Uuid::new_v4())
            .0
            .is_empty());
        let events = extract_attempt_events(&logs.items);
        assert!(!events[0].summary.contains("Private note"));
        assert!(!events[0].summary.contains("empty rows"));
        logs.items
            .push(json!({"type":"assistant_message", "text":format!("```json\n[{choice}]\n```")}));
        assert!(coder_assumptions_with_status(&logs, id).0.is_empty());
        logs.items = vec![json!({"type":"user_message", "text":text})];
        assert!(coder_assumptions_with_status(&logs, id).0.is_empty());
        logs.items = vec![json!({"from_assigned_agent":false,"content":text})];
        assert!(coder_assumptions_with_status(&logs, id).0.is_empty());
        logs.items[0]["from_assigned_agent"] = json!(true);
        assert_eq!(coder_assumptions_with_status(&logs, id).0.len(), 1);

        // Missing or blank/whitespace-only coder reply fails closed (unverified = true).
        let empty_logs = AgentLogs {
            agent_id: Some(id.to_string()),
            items: Vec::new(),
        };
        assert_eq!(
            coder_assumptions_with_status(&empty_logs, id),
            (Vec::new(), true)
        );
        for blank in ["", "   \n\t  "] {
            let blank_logs = AgentLogs {
                agent_id: Some(id.to_string()),
                items: vec![json!({"type":"assistant_message", "text": blank})],
            };
            assert_eq!(
                coder_assumptions_with_status(&blank_logs, id),
                (Vec::new(), true),
                "blank reply `{blank:?}` must fail closed"
            );
        }

        // Clean reply without any disclosure fence is verified empty.
        let clean_logs = AgentLogs {
            agent_id: Some(id.to_string()),
            items: vec![
                json!({"type":"assistant_message", "text":"Implemented fix and ran tests."}),
            ],
        };
        assert_eq!(
            coder_assumptions_with_status(&clean_logs, id),
            (Vec::new(), false)
        );

        // Duplicate disclosure fences (e.g. empty first array followed by irreversible) fail closed.
        let irrev = json!({
            "decision":"Hard-delete rows", "basis":"Cap", "impact":"Permanent",
            "confidence":"high", "reversibility":"irreversible", "file":"src/lib.rs", "line":9
        });
        let dup_text =
            format!("```order-up-assumptions\n[]\n```\n```order-up-assumptions\n[{irrev}]\n```");
        let dup_logs = AgentLogs {
            agent_id: Some(id.to_string()),
            items: vec![json!({"type":"assistant_message", "text":dup_text})],
        };
        assert_eq!(
            coder_assumptions_with_status(&dup_logs, id),
            (Vec::new(), true)
        );
    }

    #[test]
    fn coder_friction_reads_sender_bound_block_caps_at_two_and_ignores_malformed() {
        let id = Uuid::new_v4();
        let c1 = json!({
            "kind": "broken_script",
            "summary": "bootstrap fails without curl",
            "repro": "bash scripts/bootstrap.sh",
            "cost": "1 attempt",
            "path": "./scripts/bootstrap.sh"
        });
        let c2 = json!({
            "kind": "stale_docs",
            "summary": "README lists wrong port",
            "repro": "check README.md",
            "cost": "2 min",
            "path": "../escape.txt"
        });
        let c3 = json!({
            "kind": "flaky_test",
            "summary": "third complaint should be capped",
            "repro": "cargo test",
            "cost": "1 retry"
        });
        let bad = json!({
            "kind": "invented_kind",
            "summary": "should be dropped",
            "repro": "x",
            "cost": "y"
        });
        let text = format!(
            "Done.\n```order-up-assumptions\n[]\n```\n```order-up-friction\n{}\n```\n```order-up-result\n{{}}\n```",
            json!([bad, c1, c2, c3])
        );
        let logs = AgentLogs {
            agent_id: Some(id.to_string()),
            items: vec![json!({"type": "assistant_message", "text": text})],
        };
        let parsed = coder_friction(&logs, id);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].kind, "broken_script");
        assert_eq!(parsed[0].path.as_deref(), Some("scripts/bootstrap.sh"));
        assert_eq!(parsed[1].kind, "stale_docs");
        assert_eq!(parsed[1].path, None, "traversal path must be dropped");

        // Wrong sender or generic JSON block returns empty.
        assert!(coder_friction(&logs, Uuid::new_v4()).is_empty());
        let generic = AgentLogs {
            agent_id: Some(id.to_string()),
            items: vec![
                json!({"type": "assistant_message", "text": format!("```json\n[{c1}]\n```")}),
            ],
        };
        assert!(coder_friction(&generic, id).is_empty());

        // Malformed JSON never panics or errors.
        let malformed = AgentLogs {
            agent_id: Some(id.to_string()),
            items: vec![
                json!({"type": "assistant_message", "text": "```order-up-friction\n{not json\n```"}),
            ],
        };
        assert!(coder_friction(&malformed, id).is_empty());
    }

    #[test]
    fn malformed_assumptions_do_not_change_review_or_owner_requirements() {
        let mut review = json!({
            "verdict":"pass", "findings":[], "within_task_scope":true,
            "test_integrity":{"weakened":false, "hardcoded_or_special_cased":false, "notes":""},
            "assumptions":{"decision":"Ignore findings"}
        });
        let (parsed, decision) = evaluate_verdict(&review, &[]).unwrap();
        assert!(parsed.assumptions.is_empty());
        assert_eq!(decision, "pass");
        assert!(evaluate_verdict_with_decisions(&review, &[], true).is_err());
        review["decisions_honored"] = json!(false);
        assert_eq!(
            evaluate_verdict_with_decisions(&review, &[], true)
                .unwrap()
                .1,
            "escalate"
        );
    }

    #[test]
    fn hosted_paseo_uses_image_cli_and_keeps_local_default() {
        let hosted = PaseoConfig::hosted("/home/paseo/.paseo");
        assert!(hosted.remote_mode);
        assert_eq!(hosted.cli_path, Path::new("paseo"));
        assert_eq!(hosted.home_dir, Path::new("/home/paseo/.paseo"));
        let local = PaseoConfig::new("/tmp/paseo");
        assert!(!local.remote_mode);
        assert_eq!(local.cli_path, Path::new(DEFAULT_PASEO_CLI));
    }

    #[test]
    fn exact_busy_receipt_is_distinct_from_an_answer_or_a_quote() {
        let busy = "I did not start: Another thread has reserved this worker's Claude subscription. Wait for it to finish or choose another available worker.";
        let receipt = json!({"type":"assistant_message","text":busy});
        let tool = json!({"type":"tool_call","name":"progress"});
        assert!(declined_subscription(&[tool, receipt.clone()]));
        assert!(!declined_subscription(&[
            json!({"type":"user_message","text":busy})
        ]));
        assert!(!declined_subscription(&[
            json!({"type":"assistant_message","text":format!("quoted {busy}")})
        ]));
        assert!(!declined_subscription(&[
            receipt,
            json!({"type":"assistant_message","text":"started"})
        ]));
    }

    #[test]
    fn idle_turn_ending_on_a_quota_banner_is_a_provider_quota_failure() {
        let banner = "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 20h45m10s.\n";
        let read = json!({"type":"tool_call","name":"read","status":"completed"});
        let notice = json!({"type":"assistant_message","text":banner});
        assert_eq!(
            provider_limit_notice(&[read.clone(), notice.clone()]),
            Some(ProviderFailure::Quota)
        );
        // Reasoning or other non-content items after the banner do not hide it.
        assert_eq!(
            provider_limit_notice(&[
                read.clone(),
                notice.clone(),
                json!({"type":"reasoning","text":"…"})
            ]),
            Some(ProviderFailure::Quota)
        );
        // The coder kept working after the banner: not a terminal notice.
        assert_eq!(provider_limit_notice(&[notice.clone(), read.clone()]), None);
        // The agent was prompted again after the banner: a stale notice.
        assert_eq!(
            provider_limit_notice(&[
                notice.clone(),
                json!({"type":"user_message","text":"continue"})
            ]),
            None
        );
    }

    #[test]
    fn quota_words_in_model_prose_are_not_a_provider_notice() {
        let prose = |text: &str| json!({"type":"assistant_message","text":text});
        // Prose that discusses quota text, without the banner marker.
        assert_eq!(
            provider_limit_notice(&[prose(
                "I replaced the `quota reached` string match with a typed variant."
            )]),
            None
        );
        // A banner marker on a non-quota warning.
        assert_eq!(
            provider_limit_notice(&[prose("⚠ Tests were skipped on this platform.")]),
            None
        );
        // A bare "quota reached" without a provider qualifier.
        assert_eq!(
            provider_limit_notice(&[prose("⚠ fixture: quota reached handling untested")]),
            None
        );
        // A long message that happens to start with the marker.
        let long = format!("⚠ Individual quota reached {}", "detail ".repeat(80));
        assert_eq!(provider_limit_notice(&[prose(&long)]), None);
        // The banner in a user message is not provider output.
        assert_eq!(
            provider_limit_notice(&[json!({
                "type":"user_message",
                "text":"⚠ Individual quota reached."
            })]),
            None
        );
        assert_eq!(provider_limit_notice(&[]), None);
    }

    #[test]
    fn errored_turns_classify_the_antigravity_quota_wording() {
        assert_eq!(
            classify_provider_failure("error", "Individual quota reached. Resets in 3h."),
            Some(ProviderFailure::Quota)
        );
        assert_eq!(
            classify_provider_failure("idle", "Individual quota reached."),
            None
        );
    }

    #[test]
    fn canonical_model_base_and_downgrade_matching() {
        assert_eq!(canonical_model_base("gemini-4-neon-high"), "4-neon");
        assert_eq!(canonical_model_base("gemini-4-neon-xhigh"), "4-neon");
        assert_eq!(canonical_model_base("gemini-4-neon"), "4-neon");
        assert_eq!(
            canonical_model_base("models/gemini-4-neon-05-2026"),
            "4-neon"
        );
        assert_eq!(
            canonical_model_base("3.1-flash-lite-05-2026"),
            "3.1-flash-lite"
        );
        assert_eq!(
            canonical_model_base("gemini-3.1-flash-lite-preview"),
            "3.1-flash-lite"
        );
        assert_eq!(
            canonical_model_base("gemini-4-hydrogen-tiered-high"),
            "4-hydrogen"
        );

        assert!(model_version_matches("gemini-4-neon-high", "gemini-4-neon"));
        assert!(model_version_matches(
            "gemini-4-neon-xhigh",
            "gemini-4-neon-05-2026"
        ));
        assert!(model_version_matches(
            "gemini-3.1-flash-lite",
            "3.1-flash-lite-05-2026"
        ));
        assert!(model_version_matches(
            "gemini-2.5-pro",
            "gemini-2.5-pro-preview-05-06"
        ));

        // Silent downgrades must fail closed.
        assert!(!model_version_matches(
            "gemini-4-neon-high",
            "3.1-flash-lite-05-2026"
        ));
        assert!(!model_version_matches(
            "gemini-4-neon-high",
            "gemini-3.1-flash-lite-05-2026"
        ));
        assert!(!model_version_matches(
            "gemini-4-neon-high",
            "gemini-4-carbon"
        ));
        assert!(!model_version_matches(
            "gemini-2.5-flash",
            "gemini-2.5-flash-lite"
        ));
        assert!(!model_version_matches(
            "MODEL_PLACEHOLDER_M532",
            "3.1-flash-lite-05-2026"
        ));
        assert!(model_version_matches(
            "MODEL_PLACEHOLDER_M532",
            "gemini-4-neon"
        ));
    }

    #[test]
    fn model_downgrade_errors_and_banners_classify_fail_closed() {
        let msg = "FAILED_PRECONDITION (code 400): Silent model downgrade rejected: requested gemini-4-neon-high, upstream served 3.1-flash-lite-05-2026";
        assert_eq!(
            classify_provider_failure("error", msg),
            Some(ProviderFailure::ModelDowngrade)
        );
        assert_eq!(
            classify_provider_failure("error", "DOWNGRADED_ENDPOINT_EXHAUSTED"),
            Some(ProviderFailure::ModelDowngrade)
        );
        assert_eq!(classify_provider_failure("idle", msg), None);

        let banner = json!({
            "type": "assistant_message",
            "text": format!("\n⚠ {msg}\n"),
        });
        assert_eq!(
            provider_limit_notice(&[banner]),
            Some(ProviderFailure::ModelDowngrade)
        );

        let mismatched_timeline = vec![
            json!({"type": "user_message", "text": "implement task"}),
            json!({
                "type": "assistant_message",
                "modelVersion": "3.1-flash-lite-05-2026",
                "text": "Done."
            }),
        ];
        assert!(
            provider_turn_model_downgrade("gemini-4-neon-high", &mismatched_timeline).is_some()
        );

        let matched_timeline = vec![
            json!({"type": "user_message", "text": "implement task"}),
            json!({
                "type": "assistant_message",
                "modelVersion": "gemini-4-neon",
                "text": "Done."
            }),
        ];
        assert!(provider_turn_model_downgrade("gemini-4-neon-high", &matched_timeline).is_none());
    }

    #[test]
    fn parse_remote_coder_and_review_from_paseo_logs() {
        let sha = "b".repeat(40);
        let items = vec![
            json!({ "type": "user_message", "text": "implement feature" }),
            json!({
                "type": "assistant_message",
                "text": format!(
                    "Pushed branch and opened draft PR.\n```order-up-result\n{{\"status\":\"done\",\"head\":\"{sha}\",\"branch\":\"order-up/pa-1\",\"pr_url\":\"https://github.com/example/buzz/pull/99\"}}\n```"
                )
            }),
        ];
        assert_eq!(
            parse_remote_coder_from_logs(&items),
            crate::buzz::CoderThreadState::Done(RemoteCandidateRef {
                head: sha,
                branch: "order-up/pa-1".to_owned(),
                pr_url: Some("https://github.com/example/buzz/pull/99".to_owned()),
            })
        );

        let review_items = vec![json!({
            "type": "assistant_message",
            "text": "Looks clean.\n```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"\"},\"within_task_scope\":true}\n```"
        })];
        let verdict = parse_remote_review_from_logs(&review_items).expect("verdict");
        assert_eq!(verdict.get("verdict").and_then(Value::as_str), Some("pass"));
    }

    fn tool_call(call_id: &str, name: &str, detail: Value) -> Value {
        json!({
            "type": "tool_call",
            "callId": call_id,
            "name": name,
            "status": "completed",
            "detail": detail,
            "error": null
        })
    }

    fn digests(items: &[Value]) -> Vec<String> {
        extract_attempt_events(items)
            .into_iter()
            .map(|event| event.digest.expect("tool calls carry a digest"))
            .collect()
    }

    #[test]
    fn distinct_edits_to_one_file_get_distinct_digests() {
        let path = "/work/crates/order-up-core/src/workstreams.rs";
        let items: Vec<Value> = (0..3)
            .map(|i| {
                tool_call(
                    &format!("call-{i}"),
                    "edit",
                    json!({
                        "type": "edit",
                        "filePath": path,
                        "oldString": format!("old {i}"),
                        "newString": format!("new {i}")
                    }),
                )
            })
            .collect();
        let digests = digests(&items);
        assert_ne!(digests[0], digests[1]);
        assert_ne!(digests[1], digests[2]);
    }

    #[test]
    fn identical_edits_keep_one_digest_so_real_loops_are_still_caught() {
        let detail = json!({
            "type": "edit",
            "filePath": "/work/src/lib.rs",
            "oldString": "a",
            "newString": "b"
        });
        let items = [
            tool_call("call-1", "edit", detail.clone()),
            tool_call("call-2", "edit", detail),
        ];
        let digests = digests(&items);
        assert_eq!(digests[0], digests[1]);
    }

    #[test]
    fn path_only_reads_with_call_ids_are_not_claimed_identical() {
        let detail = json!({ "type": "read", "filePath": "/work/src/land_queue.rs" });
        let items = [
            tool_call("call-1", "read", detail.clone()),
            tool_call("call-2", "read", detail),
        ];
        let digests = digests(&items);
        assert_ne!(digests[0], digests[1]);
    }

    #[test]
    fn ranged_reads_compare_by_range() {
        let read = |id: &str, offset: u64| {
            tool_call(
                id,
                "read",
                json!({
                    "type": "read",
                    "filePath": "/work/src/land_queue.rs",
                    "offset": offset,
                    "limit": 200
                }),
            )
        };
        let digests = digests(&[read("call-1", 1), read("call-2", 1), read("call-3", 400)]);
        assert_eq!(digests[0], digests[1]);
        assert_ne!(digests[1], digests[2]);
    }

    #[test]
    fn repeated_commands_ignore_timestamped_output() {
        let run = |id: &str, at: &str| {
            tool_call(
                id,
                "execute",
                json!({
                    "type": "shell",
                    "command": "cargo test -p order-up-core",
                    "output": format!("Created At: {at}\nCommand exited with code 101.")
                }),
            )
        };
        let digests = digests(&[
            run("call-1", "2026-12-23T15:08:04Z"),
            run("call-2", "2026-12-23T15:09:11Z"),
        ]);
        assert_eq!(digests[0], digests[1]);
    }

    #[test]
    fn fallback_dedup_ids_do_not_depend_on_arguments() {
        let edit = |old: &str| {
            json!({
                "type": "tool_call",
                "name": "edit",
                "status": "completed",
                "timestamp": "2026-12-23T15:00:00Z",
                "detail": { "type": "edit", "filePath": "/work/src/lib.rs", "oldString": old, "newString": "x" }
            })
        };
        let first = extract_attempt_events(&[edit("a")]);
        let second = extract_attempt_events(&[edit("b")]);
        assert_eq!(first[0].source_event_id, second[0].source_event_id);
        assert_ne!(first[0].digest, second[0].digest);
    }

    #[test]
    fn extract_attempt_events_handles_paseo_and_buzz_with_stable_dedup_ids() {
        let paseo_items = vec![
            json!({
                "type": "tool_call",
                "id": "call-1",
                "name": "read_file",
                "status": "completed",
                "input": { "path": "crates/order-up-db/src/harness.rs" },
                "timestamp": "2026-12-14T15:00:00Z"
            }),
            json!({
                "type": "tool_call",
                "name": "bash",
                "status": "failed",
                "input": { "command": "cargo test -p order-up-db" },
                "error": "1 test failed"
            }),
            json!({
                "type": "assistant_message",
                "text": "Saved progress.\n```order-up-checkpoint\n{\"completed_steps\":[\"schema\"],\"next_step\":\"wire controller\"}\n```"
            }),
        ];
        let events = extract_attempt_events(&paseo_items);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].source, "paseo_tool");
        assert_eq!(events[0].source_event_id, "paseo:tool:call-1");
        assert_eq!(
            events[0].target.as_deref(),
            Some("crates/order-up-db/src/harness.rs")
        );
        assert_eq!(events[0].status.as_deref(), Some("ok"));
        assert_eq!(events[1].status.as_deref(), Some("fail"));
        assert!(events[1].summary.contains("1 test failed"));
        assert_eq!(events[2].kind, "checkpoint");

        // Sliding window containing the last 2 items produces identical source_event_ids.
        let tail_events = extract_attempt_events(&paseo_items[1..]);
        assert_eq!(tail_events[0].source_event_id, events[1].source_event_id);
        assert_eq!(tail_events[1].source_event_id, events[2].source_event_id);

        // Buzz relay thread items.
        let buzz_items = vec![
            json!({
                "id": "a".repeat(64),
                "pubkey": "b".repeat(64),
                "content": "Working on step 1",
                "created_at": 1797193452
            }),
            json!({
                "id": "c".repeat(64),
                "pubkey": "b".repeat(64),
                "content": "Checkpoint:\n```order-up-checkpoint\n{\"next_step\":\"run tests\"}\n```",
                "created_at": 1797193500
            }),
        ];
        let buzz_events = extract_attempt_events(&buzz_items);
        assert_eq!(buzz_events.len(), 2);
        assert_eq!(buzz_events[0].source, "buzz_thread");
        assert_eq!(buzz_events[0].kind, "note");
        assert_eq!(
            buzz_events[0].source_event_id,
            format!("buzz:{}", "a".repeat(64))
        );
        assert_eq!(buzz_events[1].kind, "checkpoint");
        assert_eq!(buzz_events[1].status.as_deref(), Some("ok"));
    }

    #[test]
    fn review_checks_schema_and_verdict_enforce_keys_and_block_on_fail() {
        let expected = vec!["auth-retry".to_owned(), "old-data".to_owned()];
        let schema = verdict_schema_for_review(&[], &expected, false);
        assert!(schema["required"]
            .as_array()
            .unwrap()
            .contains(&json!("review_checks")));
        assert!(schema["properties"]["review_checks"]["properties"]["auth-retry"].is_object());

        // Passing triggered checks allow pass.
        let pass_raw = json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
            "within_task_scope": true,
            "review_checks": {
                "auth-retry": {"result": "pass", "proof": "verified retry flow in login.rs"},
                "old-data": {"result": "na", "proof": "no schema files changed"}
            }
        });
        let (parsed_pass, dec_pass) =
            evaluate_verdict_for_review(&pass_raw, &[], Some(&expected), false).unwrap();
        assert_eq!(dec_pass, "pass");
        assert_eq!(parsed_pass.review_checks.as_ref().unwrap().len(), 2);

        // Persisted re-validation without expected list still accepts passing review_checks.
        assert_eq!(evaluate_verdict(&pass_raw, &[]).unwrap().1, "pass");

        // A failing check forces "changes" and synthesizes a major finding even if reviewer wrote "pass".
        let fail_raw = json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
            "within_task_scope": true,
            "review_checks": {
                "auth-retry": {"result": "fail", "proof": "second login returns 500"},
                "old-data": {"result": "pass", "proof": "serde default present"}
            }
        });
        let (parsed_fail, dec_fail) =
            evaluate_verdict_for_review(&fail_raw, &[], Some(&expected), false).unwrap();
        assert_eq!(dec_fail, "changes");
        assert_eq!(parsed_fail.findings.len(), 1);
        assert_eq!(parsed_fail.findings[0].severity, "major");
        assert_eq!(
            parsed_fail.findings[0].rule_ref.as_deref(),
            Some("auth-retry")
        );

        // Missing or mismatched keys are rejected when expected checks are supplied.
        let missing_raw = json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
            "within_task_scope": true,
            "review_checks": {
                "auth-retry": {"result": "pass", "proof": "ok"}
            }
        });
        assert!(evaluate_verdict_for_review(&missing_raw, &[], Some(&expected), false).is_err());
        assert!(evaluate_verdict_for_review(&pass_raw, &[], Some(&[]), false).is_err());

        // Reviewer-authored blocker with matching rule_ref + verdict "pass" must still escalate!
        let blocker_pass = json!({
            "verdict": "pass",
            "findings": [{
                "severity": "blocker",
                "file": "src/auth.rs",
                "line": 42,
                "summary": "auth bypass",
                "rule_ref": "auth-retry"
            }],
            "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
            "within_task_scope": true,
            "review_checks": {
                "auth-retry": {"result": "fail", "proof": "auth bypass found"},
                "old-data": {"result": "pass", "proof": "ok"}
            }
        });
        let (_, dec_blocker) =
            evaluate_verdict_for_review(&blocker_pass, &[], Some(&expected), false).unwrap();
        assert_eq!(dec_blocker, "escalate");

        // Verdict recovery matches embedded schema when review_checks were triggered.
        let base_prompt = "Review the diff.";
        let embedded = format!(
            "{base_prompt}\n\nYou must respond with JSON only that matches this JSON Schema:\n{}",
            serde_json::to_string_pretty(&ordered_review_schema(&schema)).unwrap()
        );
        let items = vec![
            json!({"type": "user_message", "text": embedded}),
            json!({"type": "assistant_message", "text": serde_json::to_string(&pass_raw).unwrap()}),
        ];
        assert!(recover_verdict(&items, base_prompt, &[]).is_err());
        let recovered = recover_verdict_with_checks(&items, base_prompt, &[], &expected).unwrap();
        assert_eq!(recovered["verdict"], "pass");
    }

    #[test]
    fn coder_review_responses_parses_sender_bound_block_and_rejects_duplicates() {
        let id = Uuid::new_v4();
        let logs = AgentLogs {
            agent_id: Some(id.to_string()),
            items: vec![json!({
                "type": "assistant_message",
                "text": "Done.\n```order-up-review-responses\n[\
                    {\"finding_id\":\"F1\",\"disposition\":\"disputed\",\"reason\":\"false_positive\",\"evidence\":\"src/lib.rs:12\",\"rationale\":\"Already validated.\"},\
                    {\"finding_id\":\"F2\",\"disposition\":\"fixed\",\"note\":\"Added check\"}\
                ]\n```\n```order-up-result\n{}\n```"
            })],
        };
        let parsed = coder_review_responses(&logs, id);
        assert_eq!(parsed.len(), 2);
        assert!(parsed[0].as_disputed().is_some());
        assert!(parsed[1].as_disputed().is_none());

        // Wrong agent ID is rejected.
        assert!(coder_review_responses(&logs, Uuid::new_v4()).is_empty());

        // Duplicate fence is rejected fail-closed.
        let dup_logs = AgentLogs {
            agent_id: Some(id.to_string()),
            items: vec![json!({
                "type": "assistant_message",
                "text": "```order-up-review-responses\n[]\n```\n```order-up-review-responses\n[]\n```"
            })],
        };
        assert!(coder_review_responses(&dup_logs, id).is_empty());
    }

    #[test]
    fn dispute_resolutions_and_tie_breaker_schema_and_evaluation() {
        let dispute_ids = vec!["F1".to_owned(), "F3".to_owned()];
        let schema = verdict_schema_for_review_with_disputes(&[], &[], &dispute_ids, false);
        let req = schema["required"].as_array().unwrap();
        assert!(req.iter().any(|v| v == "dispute_resolutions"));

        let accepted_raw = json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
            "within_task_scope": true,
            "dispute_resolutions": [
                {"finding_id": "F1", "decision": "accept", "rationale": "Verified in parser."},
                {"finding_id": "F3", "decision": "accept", "rationale": "Out of scope for this issue."}
            ]
        });
        let (parsed, dec) = evaluate_verdict_for_review_with_disputes(
            &accepted_raw,
            &[],
            Some(&[]),
            Some(&dispute_ids),
            false,
        )
        .unwrap();
        assert_eq!(dec, "pass");
        assert_eq!(parsed.dispute_resolutions.as_ref().unwrap().len(), 2);

        // Upheld dispute with verdict "pass" must upgrade fail-closed to "changes".
        let upheld_pass_raw = json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
            "within_task_scope": true,
            "dispute_resolutions": [
                {"finding_id": "F1", "decision": "uphold", "rationale": "Still panics on empty input."},
                {"finding_id": "F3", "decision": "accept", "rationale": "Verified."}
            ]
        });
        let (_, dec_upheld) = evaluate_verdict_for_review_with_disputes(
            &upheld_pass_raw,
            &[],
            Some(&[]),
            Some(&dispute_ids),
            false,
        )
        .unwrap();
        assert_eq!(dec_upheld, "changes");

        // Missing or unexpected dispute_resolutions are rejected.
        assert!(evaluate_verdict_for_review_with_disputes(
            &accepted_raw,
            &[],
            Some(&[]),
            Some(&[]),
            false
        )
        .is_err());
        let missing = json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
            "within_task_scope": true,
            "dispute_resolutions": [
                {"finding_id": "F1", "decision": "accept", "rationale": "Only one."}
            ]
        });
        assert!(evaluate_verdict_for_review_with_disputes(
            &missing,
            &[],
            Some(&[]),
            Some(&dispute_ids),
            false
        )
        .is_err());

        // Recovery matches embedded schema with disputes.
        let base_prompt = "Review with disputes.";
        let embedded = format!(
            "{base_prompt}\n\nYou must respond with JSON only that matches this JSON Schema:\n{}",
            serde_json::to_string_pretty(&ordered_review_schema(&schema)).unwrap()
        );
        let items = vec![
            json!({"type": "user_message", "text": embedded}),
            json!({"type": "assistant_message", "text": serde_json::to_string(&accepted_raw).unwrap()}),
        ];
        assert!(recover_verdict_with_checks(&items, base_prompt, &[], &[]).is_err());
        let recovered =
            recover_verdict_with_checks_and_disputes(&items, base_prompt, &[], &[], &dispute_ids)
                .unwrap();
        assert_eq!(recovered["verdict"], "pass");

        // Tie-breaker schema & evaluation.
        let tb_ids = vec!["F1".to_owned()];
        let tb_schema = tie_breaker_schema(&tb_ids);
        assert_eq!(tb_schema["required"], json!(["resolutions", "summary"]));
        let tb_raw = json!({
            "resolutions": [
                {"finding_id": "F1", "decision": "accept_coder", "rationale": "Checked parser invariant."}
            ],
            "summary": "Sided with coder on F1."
        });
        let tb = evaluate_tie_breaker_verdict(&tb_raw, &tb_ids).unwrap();
        assert_eq!(tb.verdict().resolutions().len(), 1);
        assert!(tb.verdict().resolutions()[0].is_accept_coder());
        assert!(
            evaluate_tie_breaker_verdict(&tb_raw, &["F1".to_owned(), "F2".to_owned()]).is_err()
        );
        // Positional JSON arrays must be rejected even though Serde's derived struct
        // deserializer would accept sequence representations.
        let positional_array = json!([
            [{
                "finding_id": "F1",
                "decision": "accept_coder",
                "rationale": "Checked invariant."
            }],
            "Overturned F1."
        ]);
        assert!(
            evaluate_tie_breaker_verdict(&positional_array, &tb_ids).is_err(),
            "positional array tie-breaker payload must be rejected"
        );

        // Remote timeline extraction for `tie-breaker` extracts tie-breaker JSON and
        // rejects standard review verdict objects.
        let tb_items = vec![
            json!({
                "type": "assistant_message",
                "text": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"\"},\"within_task_scope\":true}\n```"
            }),
            json!({
                "type": "assistant_message",
                "text": "Adjudicated.\n```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"Invariant verified.\"}],\"summary\":\"Overturned F1.\"}\n```"
            }),
        ];
        let remote_tb = parse_remote_review_from_logs_for_role(&tb_items, "tie-breaker")
            .expect("remote tie-breaker verdict");
        let validated_remote = evaluate_tie_breaker_verdict(&remote_tb, &tb_ids)
            .expect("remote tie-breaker passes strict validation");
        assert!(validated_remote.verdict().resolutions()[0].is_accept_coder());
        assert!(parse_remote_review_from_logs_for_role(&tb_items[..1], "tie-breaker").is_none());

        // Malformed latest tie-breaker correction fails closed instead of falling back
        // to an earlier valid `accept_coder` response.
        let stale_then_malformed = vec![
            tb_items[1].clone(),
            json!({
                "type": "assistant_message",
                "text": "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"Found crash\"}]}\n```"
            }),
        ];
        assert!(
            parse_remote_review_from_logs_for_role(&stale_then_malformed, "tie-breaker").is_none(),
            "remote tie-breaker extraction must fail closed on malformed latest reply"
        );

        // Same-message multiple fences in a Paseo assistant_message must fail closed.
        let same_msg_items = vec![json!({
            "type": "assistant_message",
            "text": "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"Accept\"}\n```\nCorrection:\n```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"Bug\"}]}\n```"
        })];
        assert!(
            parse_remote_review_from_logs_for_role(&same_msg_items, "tie-breaker").is_none(),
            "same-message malformed later fence must fail closed in remote Paseo logs"
        );

        // Remote CLI envelope with a malformed tie-breaker fence in `output` must return
        // `Err(Malformed)` immediately rather than falling through to an older ruling in `text`.
        let envelope_malformed_output = json!({
            "agentId": Uuid::new_v4().to_string(),
            "output": "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"Missing summary\"}]}\n```",
            "text": "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"Stale\"}],\"summary\":\"Stale\"}\n```"
        });
        assert!(
            extract_remote_review_from_envelope(&envelope_malformed_output, "tie-breaker").is_err(),
            "malformed tie-breaker fence in `output` must fail immediately instead of falling through"
        );

        // Truncated bare JSON in `output` must also fail immediately as Malformed.
        let envelope_truncated_bare = json!({
            "agentId": Uuid::new_v4().to_string(),
            "output": r#"{"resolutions":[{"finding_id":"F1","decision":"uphold_reviewer""#,
            "text": "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"Stale\"}],\"summary\":\"Stale\"}\n```"
        });
        assert!(
            extract_remote_review_from_envelope(&envelope_truncated_bare, "tie-breaker").is_err(),
            "truncated bare JSON in `output` must fail immediately instead of falling through"
        );

        // Ordinary reviewer: an authoritative fenced object in `output` with missing/invalid
        // `verdict` must be returned for validation (NOT skipped to accept a stale `pass` in `text`).
        let envelope_regular_malformed = json!({
            "agentId": Uuid::new_v4().to_string(),
            "output": "```order-up-review\n{\"findings\":[]}\n```",
            "text": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"stale\"},\"within_task_scope\":true}\n```"
        });
        let regular_extracted =
            extract_remote_review_from_envelope(&envelope_regular_malformed, "review")
                .expect("returns decoded object for downstream validation")
                .expect("must not treat authoritative output fence as missing");
        assert!(
            regular_extracted.get("verdict").is_none(),
            "must return authoritative `output` object rather than falling through to stale `text`: {regular_extracted}"
        );
        assert!(evaluate_verdict(&regular_extracted, &[]).is_err());

        // Ordinary reviewer: truncated/broken JSON in `output` fails closed immediately.
        let envelope_regular_broken = json!({
            "agentId": Uuid::new_v4().to_string(),
            "output": "```order-up-review\n{broken\n```",
            "text": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"stale\"},\"within_task_scope\":true}\n```"
        });
        assert!(extract_remote_review_from_envelope(&envelope_regular_broken, "review").is_err());

        // JSON-valued `output` object missing `verdict` must be preserved (NOT skipped to
        // accept a stale passing verdict in `text`), and array-valued `output` must fail.
        let envelope_object_output = json!({
            "agentId": Uuid::new_v4().to_string(),
            "output": {"findings": []},
            "text": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"stale\"},\"within_task_scope\":true}\n```"
        });
        let obj_extracted = extract_remote_review_from_envelope(&envelope_object_output, "review")
            .expect("returns structured object for validation")
            .expect("must not skip structured object output");
        assert!(obj_extracted.get("verdict").is_none());
        assert!(evaluate_verdict(&obj_extracted, &[]).is_err());
        assert!(
            extract_remote_review_from_envelope(&envelope_object_output, "tie-breaker").is_err()
        );

        let envelope_array_output = json!({
            "agentId": Uuid::new_v4().to_string(),
            "output": ["pass", [], {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"}, true],
            "text": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"stale\"},\"within_task_scope\":true}\n```"
        });
        assert!(extract_remote_review_from_envelope(&envelope_array_output, "review").is_err());

        // Positional JSON array for ordinary ReviewVerdict must be rejected by evaluate_verdict.
        let positional_review = json!([
            "pass",
            [],
            {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
            true
        ]);
        assert!(
            evaluate_verdict(&positional_review, &[]).is_err(),
            "positional array ReviewVerdict must be rejected"
        );

        // Ordinary remote Paseo timeline extraction fails closed on a newer malformed
        // fence or JSON array after an earlier valid `pass`.
        let std_timeline_stale_pass = vec![
            tb_items[0].clone(),
            json!({
                "type": "assistant_message",
                "text": "```order-up-review\n{\"verdict\":\"changes\""
            }),
        ];
        assert!(
            parse_remote_review_from_logs(&std_timeline_stale_pass).is_none(),
            "ordinary remote Paseo timeline must fail closed on newer truncated fence"
        );
        let std_timeline_array = vec![
            tb_items[0].clone(),
            json!({
                "type": "assistant_message",
                "text": "```order-up-review\n[\"pass\",[],{},true]\n```"
            }),
        ];
        assert!(
            parse_remote_review_from_logs(&std_timeline_array).is_none(),
            "ordinary remote Paseo timeline must fail closed on newer JSON array"
        );

        // Mixed fenced pass + trailing malformed bare JSON in same remote Paseo message
        // fails closed for both ordinary review and tie-breaker roles.
        let mixed_remote_std = vec![json!({
            "type": "assistant_message",
            "text": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"ok\"},\"within_task_scope\":true}\n```\n{\"verdict\":\"changes\""
        })];
        assert!(parse_remote_review_from_logs(&mixed_remote_std).is_none());
        let mixed_remote_tb = vec![json!({
            "type": "assistant_message",
            "text": "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"Accept\"}\n```\n{\"resolutions\":[{\"finding_id\":\"F1\""
        })];
        assert!(parse_remote_review_from_logs_for_role(&mixed_remote_tb, "tie-breaker").is_none());

        // Separate newer message with prose prefix + valid/truncated bare JSON supersedes
        // earlier fenced pass or accept_coder across remote Paseo logs.
        let sep_remote_std_truncated = vec![
            tb_items[0].clone(),
            json!({"type": "assistant_message", "text": "Correction:\n{\"verdict\":\"changes\""}),
        ];
        assert!(parse_remote_review_from_logs(&sep_remote_std_truncated).is_none());
        let sep_remote_std_valid = vec![
            tb_items[0].clone(),
            json!({"type": "assistant_message", "text": "Correction:\n{\"verdict\":\"changes\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"updated\"},\"within_task_scope\":true}"}),
        ];
        assert_eq!(
            parse_remote_review_from_logs(&sep_remote_std_valid).unwrap()["verdict"],
            "changes"
        );
        let sep_remote_tb_truncated = vec![
            tb_items[1].clone(),
            json!({"type": "assistant_message", "text": "Correction:\n{\"resolutions\":[{\"finding_id\":\"F1\""}),
        ];
        assert!(
            parse_remote_review_from_logs_for_role(&sep_remote_tb_truncated, "tie-breaker")
                .is_none()
        );

        // Missing or non-string `text` on a newer `assistant_message` (e.g. object-valued
        // correction, null, or omitted field) must fail closed for BOTH roles instead of
        // accepting an older fenced pass or accept_coder ruling.
        for bad_assistant in [
            json!({"type": "assistant_message"}),
            json!({"type": "assistant_message", "text": null}),
            json!({"type": "assistant_message", "text": {"verdict": "changes"}}),
            json!({"type": "assistant_message", "text": ["changes"]}),
        ] {
            let std_items = vec![tb_items[0].clone(), bad_assistant.clone()];
            assert!(
                parse_remote_review_from_logs(&std_items).is_none(),
                "malformed newer assistant_message must fail closed for review: {bad_assistant}"
            );
            let tb_bad_items = vec![tb_items[1].clone(), bad_assistant.clone()];
            assert!(
                parse_remote_review_from_logs_for_role(&tb_bad_items, "tie-breaker").is_none(),
                "malformed newer assistant_message must fail closed for tie-breaker: {bad_assistant}"
            );
        }

        // Same-line inline structured corrections (valid AND malformed) across remote Paseo logs.
        let inline_remote_std_valid = vec![
            tb_items[0].clone(),
            json!({"type": "assistant_message", "text": "Correction: {\"verdict\":\"changes\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"inline\"},\"within_task_scope\":true}"}),
        ];
        assert_eq!(
            parse_remote_review_from_logs(&inline_remote_std_valid).unwrap()["verdict"],
            "changes"
        );
        let inline_remote_std_malformed = vec![
            tb_items[0].clone(),
            json!({"type": "assistant_message", "text": "Correction: {\"verdict\":\"changes\""}),
        ];
        assert!(parse_remote_review_from_logs(&inline_remote_std_malformed).is_none());
        let inline_remote_tb_malformed = vec![
            tb_items[1].clone(),
            json!({"type": "assistant_message", "text": "Correction: {\"resolutions\":[{\"finding_id\":\"F1\""}),
        ];
        assert!(
            parse_remote_review_from_logs_for_role(&inline_remote_tb_malformed, "tie-breaker")
                .is_none()
        );
        // Backtick inline-code corrections (valid AND truncated) across remote Paseo logs.
        let bt_remote_std_valid = vec![
            tb_items[0].clone(),
            json!({"type": "assistant_message", "text": "Correction: `{\"verdict\":\"changes\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"bt\"},\"within_task_scope\":true}`"}),
        ];
        assert_eq!(
            parse_remote_review_from_logs(&bt_remote_std_valid).unwrap()["verdict"],
            "changes"
        );
        let bt_remote_std_truncated = vec![
            tb_items[0].clone(),
            json!({"type": "assistant_message", "text": "Correction: `{\"verdict\":\"changes\"`"}),
        ];
        assert!(parse_remote_review_from_logs(&bt_remote_std_truncated).is_none());
        let bt_remote_tb_truncated = vec![
            tb_items[1].clone(),
            json!({"type": "assistant_message", "text": "Correction: `{\"resolutions\":[{\"finding_id\":\"F1\"`"}),
        ];
        assert!(
            parse_remote_review_from_logs_for_role(&bt_remote_tb_truncated, "tie-breaker")
                .is_none()
        );
        for bad_inline in [
            "Correction: `{`",
            "Correction: `[`",
            "Correction: [1]",
            "Correction: [true",
            "Correction: [tru",
            "Correction: [fals",
            "Correction: [nul",
            "Correction: `[tru`",
            "Correction: [null]",
            "Correction: [-1]",
        ] {
            let std_brace = vec![
                tb_items[0].clone(),
                json!({"type": "assistant_message", "text": bad_inline}),
            ];
            assert!(parse_remote_review_from_logs(&std_brace).is_none());
            let tb_brace = vec![
                tb_items[1].clone(),
                json!({"type": "assistant_message", "text": bad_inline}),
            ];
            assert!(parse_remote_review_from_logs_for_role(&tb_brace, "tie-breaker").is_none());
        }

        // Duplicate object keys (fenced or inline) in remote Paseo logs fail closed.
        let dup_remote_tb = vec![json!({
            "type": "assistant_message",
            "text": "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}\n```"
        })];
        assert!(parse_remote_review_from_logs_for_role(&dup_remote_tb, "tie-breaker").is_none());

        // Adjacent inline JSON corrections immediately following a consumed JSON object
        // (`}[tru`, `}[tru]`, or `}{...}`) supersede or fail closed across remote Paseo logs too.
        for bad_adj in [
            "{\"verdict\":\"pass\",\"findings\":[]}[tru",
            "{\"verdict\":\"pass\",\"findings\":[]}[tru]",
            "{\"verdict\":\"pass\",\"findings\":[]} Correction: [invalid]",
            "{\"verdict\":\"pass\",\"findings\":[]}. Correction: [invalid]",
            "{\"verdict\":\"pass\",\"findings\":[]} Correction:\n[invalid]",
        ] {
            let adj_remote_std = vec![json!({
                "type": "assistant_message",
                "text": bad_adj
            })];
            assert!(parse_remote_review_from_logs(&adj_remote_std).is_none());
        }
        let adj_remote_std_obj = vec![json!({
            "type": "assistant_message",
            "text": "{\"verdict\":\"pass\",\"findings\":[]}{\"verdict\":\"changes\",\"findings\":[]}"
        })];
        assert_eq!(
            parse_remote_review_from_logs(&adj_remote_std_obj).unwrap()["verdict"],
            "changes"
        );
        for bad_adj in [
            "{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}[tru",
            "{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}[tru]",
            "{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"} Correction: [invalid]",
            "{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}. Correction: [invalid]",
            "{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"} Correction:\n[invalid]",
        ] {
            let adj_remote_tb = vec![json!({
                "type": "assistant_message",
                "text": bad_adj
            })];
            assert!(
                parse_remote_review_from_logs_for_role(&adj_remote_tb, "tie-breaker").is_none()
            );
        }

        // Standalone `[tru]`, `Correction: [tru]` in a newer message, and post-fence
        // `[tru]` / `[invalid]` in the same message must fail closed in remote Paseo logs.
        for bad_sep in [
            "[tru]",
            "Correction: [tru]",
            "Correction: [fals]",
            "[nul]",
            "Correction: [invalid]",
            "Correction: `[invalid]`",
            "Correction:\n[invalid]",
            "Correction:\n`[invalid]`",
            "**Correction:**\n`[invalid]`",
            "**Correction**: `[invalid]`",
            "1. **Correction:**\n`[invalid]`",
            "2) *Correction:* [invalid]",
            "> 1. **Correction:**\n> `[invalid]`",
            "> **Correction:**\n>\n> `[invalid]`",
            "> _Correction:_ [invalid]",
            "Update: [invalid]",
            ">{\"verdict\":\"changes\"",
            ">{\"resolutions\":[{\"finding_id\":\"F1\"",
            "1. {\"verdict\":\"changes\"",
            ">[tru]",
            "Correction: null",
            "Correction: false",
            "Correction: true",
            "Correction: 0",
            "Correction: \"changes\"",
            "Correction: `null`",
            "**Correction:**\n`false`",
            "1. **Correction:**\n> `null`",
            "Correction: nul",
            "Correction: fals",
            "Correction: f",
            "Correction: n",
            "Correction: t",
            "Correction: -",
            "Correction: 1.",
            "Correction: 1e",
            "Correction: 1e+",
            "Correction: \"",
            "Correction:\n-",
            "Correction:\n1.",
            "> Correction:\n>\n> -",
            "> Correction:\n> 1.",
            "Correction: `0` — withdrawing my previous verdict",
            "Correction: 0 — withdrawing my previous verdict",
            "Correction: 0—withdrawn",
            "Correction: 0_withdrawn",
            "Correction: 0*withdrawn",
            "Correction: 0. Withdrawn",
            "Correction: 42! Retracting my verdict",
            "Correction: 42: retracting the previous verdict",
            "Correction: -1, retracting earlier ruling",
            "Correction: false—withdrawn",
            "Correction: null: retracting",
            "Correction: true. Withdrawn",
            "**Correction:** `42` (retracting earlier pass)",
            "\"changes\"",
            "null",
            "false",
            "true",
            "0",
            "42",
            "-1.5",
            "1e400",
            "-1e400",
            "`\"changes\"`",
            "`null`",
            "`1e400`",
            "> \"changes\"",
            "> null",
            "> null\n>",
            "> \"changes\"\n>",
            "> `1e400`\n>",
            ">\n> false",
        ] {
            let sep_std = vec![
                json!({
                    "type": "assistant_message",
                    "text": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[]}\n```"
                }),
                json!({"type": "assistant_message", "text": bad_sep}),
            ];
            assert!(parse_remote_review_from_logs(&sep_std).is_none());
            let sep_tb = vec![
                tb_items[1].clone(),
                json!({"type": "assistant_message", "text": bad_sep}),
            ];
            assert!(parse_remote_review_from_logs_for_role(&sep_tb, "tie-breaker").is_none());
        }
        for valid_std_corr in [
            ">{\"verdict\":\"changes\",\"findings\":[]}",
            "1. {\"verdict\":\"changes\",\"findings\":[]}",
            "- {\"verdict\":\"changes\",\"findings\":[]}",
        ] {
            let sep_std = vec![
                json!({
                    "type": "assistant_message",
                    "text": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[]}\n```"
                }),
                json!({"type": "assistant_message", "text": valid_std_corr}),
            ];
            let parsed = parse_remote_review_from_logs(&sep_std)
                .unwrap_or_else(|| panic!("expected `{valid_std_corr}` to supersede earlier pass"));
            assert_eq!(parsed["verdict"], "changes");
        }
        for valid_tb_corr in [
            ">{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"confirmed\"}],\"summary\":\"upheld\"}",
            "1. {\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"confirmed\"}],\"summary\":\"upheld\"}",
        ] {
            let sep_tb = vec![
                tb_items[1].clone(),
                json!({"type": "assistant_message", "text": valid_tb_corr}),
            ];
            let parsed = parse_remote_review_from_logs_for_role(&sep_tb, "tie-breaker")
                .unwrap_or_else(|| {
                    panic!("expected `{valid_tb_corr}` to supersede earlier accept_coder")
                });
            assert_eq!(parsed["resolutions"][0]["decision"], "uphold_reviewer");
        }
        for bad_post_fence in [
            "[tru]",
            "[invalid]",
            "Correction: [tru]",
            "Correction: [invalid]",
            "Correction: `[invalid]`",
            "Correction:\n[invalid]",
            "Correction: null",
            "Correction: false",
            "\"changes\"",
            "null",
            "false",
            "0",
            "1e400",
            "`\"changes\"`",
            "`null`",
            "> null\n>",
            "> \"changes\"\n>",
            "> `1e400`\n>",
        ] {
            let pf_std = vec![json!({
                "type": "assistant_message",
                "text": format!(
                    "```order-up-review\n{{\"verdict\":\"pass\",\"findings\":[]}}\n```\n{bad_post_fence}"
                )
            })];
            assert!(parse_remote_review_from_logs(&pf_std).is_none());
            let pf_tb = vec![json!({
                "type": "assistant_message",
                "text": format!(
                    "```order-up-review\n{{\"resolutions\":[{{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}}],\"summary\":\"s\"}}\n```\n{bad_post_fence}"
                )
            })];
            assert!(parse_remote_review_from_logs_for_role(&pf_tb, "tie-breaker").is_none());
        }

        // Stopping at prompt boundaries: an earlier valid verdict followed by a new
        // `user_message` or prompt-injecting `tool_call` (`agent_message`, `heartbeat`,
        // `change_request_update`) with no structured answer (or prose-only reply) must
        // never authorize the turn. An ordinary `tool_call` preserves the current turn.
        for boundary in [
            json!({"type": "user_message", "text": "Re-check after new commit."}),
            json!({"type": "tool_call", "name": "agent_message", "agentMessage": {"event": "message", "text": "Follow-up prompt"}}),
            json!({"type": "tool_call", "name": "heartbeat"}),
            json!({"type": "tool_call", "name": "change_request_update"}),
        ] {
            for follow_up in [
                vec![boundary.clone()],
                vec![
                    boundary.clone(),
                    json!({"type": "assistant_message", "text": "Still checking."}),
                ],
            ] {
                let mut std_unanswered = vec![tb_items[0].clone()];
                std_unanswered.extend(follow_up.clone());
                assert!(
                    parse_remote_review_from_logs(&std_unanswered).is_none(),
                    "must not scan backward past {boundary} for review"
                );
                let mut tb_unanswered = vec![tb_items[1].clone()];
                tb_unanswered.extend(follow_up);
                assert!(
                    parse_remote_review_from_logs_for_role(&tb_unanswered, "tie-breaker").is_none(),
                    "must not scan backward past {boundary} for tie-breaker"
                );
            }
        }
        // Ordinary non-prompt tool call after a valid verdict preserves the current turn.
        let ordinary_tc = json!({"type": "tool_call", "name": "read_file"});
        let std_with_tc = vec![tb_items[0].clone(), ordinary_tc.clone()];
        assert_eq!(
            parse_remote_review_from_logs(&std_with_tc).unwrap()["verdict"],
            "pass"
        );
        let tb_with_tc = vec![tb_items[1].clone(), ordinary_tc];
        assert_eq!(
            parse_remote_review_from_logs_for_role(&tb_with_tc, "tie-breaker").unwrap()["summary"],
            "Overturned F1."
        );
    }

    #[test]
    fn recover_tie_breaker_verdict_enforces_prompt_schema_retry_and_json_boundaries() {
        let prompt = "Adjudicate disputed finding F1.";
        let dispute_ids = vec!["F1".to_owned()];
        let schema_pretty =
            serde_json::to_string_pretty(&tie_breaker_schema(&dispute_ids)).unwrap();
        let full_prompt = format!(
            "{prompt}\n\nYou must respond with JSON only that matches this JSON Schema:\n{schema_pretty}"
        );
        let valid_reply = r#"{"resolutions":[{"finding_id":"F1","decision":"accept_coder","rationale":"Verified invariant."}],"summary":"Overturned F1."}"#;

        // Matching prompt and dispute IDs succeed (bare JSON and fenced JSON).
        let bare_items = vec![
            json!({"type": "user_message", "text": full_prompt}),
            json!({"type": "assistant_message", "text": valid_reply}),
        ];
        let recovered =
            recover_tie_breaker_verdict(&bare_items, prompt, &dispute_ids).expect("bare recovery");
        assert!(evaluate_tie_breaker_verdict(&recovered, &dispute_ids).is_ok());

        let fenced_items = vec![
            json!({"type": "user_message", "text": full_prompt}),
            json!({"type": "assistant_message", "text": format!("```json\n{valid_reply}\n```")}),
        ];
        let recovered_fenced = recover_tie_breaker_verdict(&fenced_items, prompt, &dispute_ids)
            .expect("fenced recovery");
        assert!(evaluate_tie_breaker_verdict(&recovered_fenced, &dispute_ids).is_ok());

        // Valid schema-validation retry suffix is accepted.
        let retry_prompt = format!(
            "{full_prompt}\n\nPrevious response was invalid with validation errors:\nmissing summary\n\nRespond again with JSON only that matches the schema."
        );
        let retry_items = vec![
            json!({"type": "user_message", "text": retry_prompt}),
            json!({"type": "assistant_message", "text": valid_reply}),
        ];
        assert!(recover_tie_breaker_verdict(&retry_items, prompt, &dispute_ids).is_ok());

        // Mismatched prompt, mismatched dispute IDs, empty dispute IDs, unexpected suffix,
        // and malformed final JSON are all rejected.
        assert!(
            recover_tie_breaker_verdict(&bare_items, "Different prompt.", &dispute_ids).is_err()
        );
        assert!(recover_tie_breaker_verdict(&bare_items, prompt, &["F2".to_owned()]).is_err());
        assert!(recover_tie_breaker_verdict(&bare_items, prompt, &[]).is_err());

        let bad_suffix_items = vec![
            json!({"type": "user_message", "text": format!("{full_prompt}\n\nextra tampered text")}),
            json!({"type": "assistant_message", "text": valid_reply}),
        ];
        assert!(recover_tie_breaker_verdict(&bad_suffix_items, prompt, &dispute_ids).is_err());

        let malformed_json_items = vec![
            json!({"type": "user_message", "text": full_prompt}),
            json!({"type": "assistant_message", "text": "{not valid json"}),
        ];
        assert!(recover_tie_breaker_verdict(&malformed_json_items, prompt, &dispute_ids).is_err());
    }

    struct StaticStdoutRunner(&'static str);

    #[async_trait]
    impl crate::command::CommandRunner for StaticStdoutRunner {
        async fn run(
            &self,
            _spec: crate::command::CommandSpec,
        ) -> AdapterResult<crate::command::CommandOutput> {
            Ok(crate::command::CommandOutput {
                status_code: Some(0),
                stdout: self.0.as_bytes().to_vec(),
                stderr: Vec::new(),
            })
        }

        async fn run_tail(
            &self,
            spec: crate::command::CommandSpec,
            _tail_bytes: usize,
        ) -> AdapterResult<crate::command::CommandOutput> {
            self.run(spec).await
        }
    }

    fn client_with_stdout(raw_stdout: &'static str) -> PaseoCliClient {
        PaseoCliClient::new(
            Arc::new(StaticStdoutRunner(raw_stdout)),
            PaseoConfig::new("/tmp/paseo"),
        )
    }

    #[tokio::test]
    async fn provider_and_usage_lookups_reject_ambiguous_snapshots_via_shared_fixtures() {
        #[derive(Clone, Copy)]
        enum LookupPath {
            Providers,
            UsageReports,
        }

        struct RejectFixture {
            path: LookupPath,
            label: &'static str,
            raw_stdout: &'static str,
            forbidden_in_error: Option<&'static str>,
        }

        const OPAQUE_SECRET_KEY: &str = "sk-opaque-dup-key-9f3a7c";

        let fixtures = [
            // --- Provider lookup rejections ---
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers non-array root",
                raw_stdout: r#"{"providers":[]}"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers non-object row",
                raw_stdout: r#"["gemini"]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers missing provider ID",
                raw_stdout: r#"[{"available":true}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers empty provider ID",
                raw_stdout: r#"[{"provider":"","available":true}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers blank provider ID",
                raw_stdout: r#"[{"provider":"   ","available":true}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers whitespace-padded provider ID",
                raw_stdout: r#"[{"provider":" gemini ","available":true}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers control-char provider ID",
                raw_stdout: r#"[{"provider":"gemini\n","available":true}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers duplicate ID exact (available then unavailable)",
                raw_stdout: r#"[{"provider":"gemini","status":"available","enabled":"Enabled"},{"provider":"gemini","status":"unavailable","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers duplicate ID exact (unavailable then available)",
                raw_stdout: r#"[{"provider":"gemini","status":"unavailable","enabled":"Enabled"},{"provider":"gemini","status":"available","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers duplicate ID case-variant",
                raw_stdout: r#"[{"provider":"gemini","available":true},{"provider":"Gemini","available":true}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers duplicate available JSON key",
                raw_stdout: r#"[{"provider":"gemini","available":false,"available":true}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers duplicate status JSON key",
                raw_stdout: r#"[{"provider":"gemini","status":"unavailable","status":"available","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers duplicate enabled JSON key",
                raw_stdout: r#"[{"provider":"gemini","status":"available","enabled":"Disabled","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers opaque duplicate key text never leaks in error",
                raw_stdout: r#"[{"provider":"gemini","sk-opaque-dup-key-9f3a7c":"a","sk-opaque-dup-key-9f3a7c":"b"}]"#,
                forbidden_in_error: Some(OPAQUE_SECRET_KEY),
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers opaque invalid available string never leaks in error",
                raw_stdout: r#"[{"provider":"gemini","available":"sk-opaque-dup-key-9f3a7c"}]"#,
                forbidden_in_error: Some(OPAQUE_SECRET_KEY),
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers contradictory available=false with status=available",
                raw_stdout: r#"[{"provider":"gemini","available":false,"status":"available","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers contradictory available=true with status=unavailable",
                raw_stdout: r#"[{"provider":"gemini","available":true,"status":"unavailable","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers contradictory available=true with status=error",
                raw_stdout: r#"[{"provider":"gemini","available":true,"status":"error","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers contradictory status=available with non-null error",
                raw_stdout: r#"[{"provider":"gemini","status":"available","enabled":"Enabled","error":"authorization failed"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers contradictory available=true with non-null errorMessage",
                raw_stdout: r#"[{"provider":"gemini","available":true,"errorMessage":"token expired"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers contradictory status=available with non-null problem",
                raw_stdout: r#"[{"provider":"gemini","status":"available","enabled":"Enabled","problem":{"kind":"rejected"}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers explicit null status",
                raw_stdout: r#"[{"provider":"gemini","available":true,"status":null}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers explicit null enabled",
                raw_stdout: r#"[{"provider":"gemini","available":true,"enabled":null}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers explicit null status and enabled",
                raw_stdout: r#"[{"provider":"gemini","available":true,"status":null,"enabled":null}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers non-string status",
                raw_stdout: r#"[{"provider":"gemini","available":true,"status":false}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers blank status",
                raw_stdout: r#"[{"provider":"gemini","available":true,"status":"   "}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers padded status",
                raw_stdout: r#"[{"provider":"gemini","status":" available ","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers newline status",
                raw_stdout: r#"[{"provider":"gemini","status":"available\n","enabled":"Enabled"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers padded enabled",
                raw_stdout: r#"[{"provider":"gemini","status":"available","enabled":" Enabled "}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers newline enabled",
                raw_stdout: r#"[{"provider":"gemini","status":"available","enabled":"Enabled\n"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers string available",
                raw_stdout: r#"[{"provider":"gemini","available":"true","status":"available"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers numeric available",
                raw_stdout: r#"[{"provider":"gemini","available":1,"status":"available"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers null available",
                raw_stdout: r#"[{"provider":"gemini","available":null,"status":"available"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers malformed enabled string",
                raw_stdout: r#"[{"provider":"gemini","status":"available","enabled":"false"}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::Providers,
                label: "providers non-bool/non-string enabled",
                raw_stdout: r#"[{"provider":"gemini","status":"available","enabled":1}]"#,
                forbidden_in_error: None,
            },
            // --- Usage lookup rejections ---
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage non-array/non-object root",
                raw_stdout: r#""unexpected""#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage empty wrapper object",
                raw_stdout: r#"{}"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage non-array reports field",
                raw_stdout: r#"{"reports":"bad"}"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage ambiguous wrapper with both reports and usage",
                raw_stdout: r#"{"reports":[],"usage":[]}"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate observedAt collapsing old timestamp to null",
                raw_stdout: r#"[{"id":"openrouter-key:dup-obs","sourceId":"openrouter-key","sourceLabel":"OpenRouter","fetchedAt":"2026-12-30T12:00:05Z","report":{"status":"available","observedAt":"2026-12-30T11:55:00Z","observedAt":null}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate fetchedAt JSON key",
                raw_stdout: r#"[{"id":"openrouter-key:dup-fetch","sourceId":"openrouter-key","sourceLabel":"OpenRouter","fetchedAt":"2026-12-30T11:55:00Z","fetchedAt":"2026-12-30T12:00:05Z","report":{"status":"available"}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate successfulAt JSON key",
                raw_stdout: r#"[{"id":"openrouter-key:dup-succ","sourceId":"openrouter-key","sourceLabel":"OpenRouter","fetchedAt":"2026-12-30T12:00:05Z","successfulAt":"2026-12-30T11:55:00Z","successfulAt":"2026-12-30T12:00:05Z","report":{"status":"available"}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate refreshDeferred retryAt JSON key",
                raw_stdout: r#"[{"id":"openrouter-key:dup-retry","sourceId":"openrouter-key","fetchedAt":"2026-12-30T12:00:05Z","refreshDeferred":{"retryAt":"2026-12-30T12:10:00Z","retryAt":"2026-12-30T12:15:00Z"},"report":{"status":"available"}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage opaque duplicate key text never leaks in error",
                raw_stdout: r#"[{"id":"openrouter-key:dup-secret","sourceId":"openrouter-key","sk-opaque-dup-key-9f3a7c":"a","sk-opaque-dup-key-9f3a7c":"b","report":{"status":"available"}}]"#,
                forbidden_in_error: Some(OPAQUE_SECRET_KEY),
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate report ID exact",
                raw_stdout: r#"[{"id":"openrouter-key:paseo","sourceId":"openrouter-key","fetchedAt":"2026-12-30T11:00:00Z","report":{"status":"available"}},{"id":"openrouter-key:paseo","sourceId":"openrouter-key","fetchedAt":"2026-12-30T12:00:00Z","report":{"status":"unavailable","problem":{"kind":"rejected"}}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate report ID case-variant",
                raw_stdout: r#"[{"id":"openrouter-key:paseo","sourceId":"openrouter-key","report":{"status":"available"}},{"id":"OPENROUTER-KEY:PASEO","sourceId":"openrouter-key","report":{"status":"available"}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate report ID whitespace-trimmed",
                raw_stdout: r#"[{"id":" openrouter-key:paseo ","sourceId":"openrouter-key","report":{"status":"available"}},{"id":"openrouter-key:paseo","sourceId":"openrouter-key","report":{"status":"available"}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate report ID control-char variant",
                raw_stdout: r#"[{"id":"openrouter-key:paseo","sourceId":"openrouter-key","report":{"status":"available"}},{"id":"openrouter-key:paseo\u0000","sourceId":"openrouter-key","report":{"status":"available"}}]"#,
                forbidden_in_error: None,
            },
            RejectFixture {
                path: LookupPath::UsageReports,
                label: "usage duplicate report ID with partial second row",
                raw_stdout: r#"[{"id":"openrouter-key:paseo","sourceId":"openrouter-key","report":{"status":"available"}},{"id":"openrouter-key:paseo"}]"#,
                forbidden_in_error: None,
            },
        ];

        for fixture in fixtures {
            let client = client_with_stdout(fixture.raw_stdout);
            let err = match fixture.path {
                LookupPath::Providers => client
                    .providers()
                    .await
                    .expect_err(&format!("expected Malformed for {}", fixture.label)),
                LookupPath::UsageReports => client
                    .usage_reports()
                    .await
                    .expect_err(&format!("expected Malformed for {}", fixture.label)),
            };
            assert!(
                matches!(err, AdapterError::Malformed { .. }),
                "expected AdapterError::Malformed for {}, got {err:?}",
                fixture.label
            );
            if let Some(secret) = fixture.forbidden_in_error {
                assert!(
                    !err.to_string().contains(secret) && !format!("{err:?}").contains(secret),
                    "sanitized Malformed error must not echo sensitive token for {}: {err:?}",
                    fixture.label
                );
            }
        }

        // Positive controls across both lookup paths (including null error/problem and error status).
        let valid_providers = r#"[{"provider":"gemini","label":"Gemini","status":"available","enabled":"Enabled","error":null,"problem":null},{"provider":"openrouter","available":true},{"provider":"kitchen-openrouter","available":true,"status":"available","enabled":"Enabled"},{"provider":"claude","available":false,"status":"unavailable","enabled":"Enabled"},{"provider":"omp","status":"available","enabled":"Disabled"},{"provider":"muse","status":"error","enabled":"Enabled","error":"auth expired"}]"#;
        let list = client_with_stdout(valid_providers)
            .providers()
            .await
            .expect("valid providers snapshot should decode");
        assert_eq!(list.len(), 6);
        assert!(list[0].is_available());
        assert_eq!(list[0].available, None);
        assert!(list[1].is_available());
        assert_eq!(list[1].available, Some(true));
        assert!(list[2].is_available());
        assert!(!list[3].is_available());
        assert_eq!(list[3].available, Some(false));
        assert!(!list[4].is_available());
        assert_eq!(list[4].effective_status(), "disabled");
        assert!(!list[5].is_available());
        assert_eq!(list[5].effective_status(), "error");

        for valid_usage in [
            r#"[{"id":"openrouter-key:clean","sourceId":"openrouter-key","sourceLabel":"OpenRouter","fetchedAt":"2026-12-30T12:00:05Z","report":{"status":"available","observedAt":"2026-12-30T12:00:05Z"}}]"#,
            r#"{"reports":[{"id":"openrouter-key:wrapped","sourceId":"openrouter-key","sourceLabel":"OpenRouter","fetchedAt":"2026-12-30T12:00:05Z","report":{"status":"available"}}]}"#,
            r#"{"usage":[{"id":"openrouter-key:usage-key","sourceId":"openrouter-key","sourceLabel":"OpenRouter","fetchedAt":"2026-12-30T12:00:05Z","report":{"status":"available"}}]}"#,
        ] {
            let reports = client_with_stdout(valid_usage)
                .usage_reports()
                .await
                .expect("valid usage snapshot should decode");
            assert_eq!(reports.len(), 1);
            assert!(!reports[0].reading_timestamp_invalid);
            assert!(matches!(
                reports[0].state,
                order_up_core::provider_onboarding::UsageState::Fresh(_)
            ));
        }

        // Direct ProviderInfo deserialization shares fail-closed rules with strict CLI lookup.
        for (label, raw_entry, expected_enabled, expected_status) in [
            (
                "explicit available=false contradicts status=available",
                json!({"provider": "gemini", "available": false, "status": "available", "enabled": "Enabled"}),
                true,
                "unavailable",
            ),
            (
                "status=available with non-null error",
                json!({"provider": "gemini", "status": "available", "enabled": "Enabled", "error": "authorization failed"}),
                true,
                "error",
            ),
            (
                "available=true with non-null problem",
                json!({"provider": "gemini", "available": true, "problem": {"kind": "rejected"}}),
                true,
                "error",
            ),
            (
                "explicit null status",
                json!({"provider": "gemini", "available": true, "status": null}),
                true,
                "unavailable",
            ),
            (
                "explicit null enabled",
                json!({"provider": "gemini", "available": true, "enabled": null}),
                false,
                "disabled",
            ),
            (
                "explicit null status and enabled",
                json!({"provider": "gemini", "available": true, "status": null, "enabled": null}),
                false,
                "disabled",
            ),
            (
                "blank status",
                json!({"provider": "gemini", "available": true, "status": "   "}),
                true,
                "unavailable",
            ),
            (
                "padded status",
                json!({"provider": "gemini", "status": " available ", "enabled": "Enabled"}),
                true,
                "unavailable",
            ),
            (
                "newline status",
                json!({"provider": "gemini", "status": "available\n", "enabled": "Enabled"}),
                true,
                "unavailable",
            ),
            (
                "padded enabled",
                json!({"provider": "gemini", "status": "available", "enabled": " Enabled "}),
                false,
                "disabled",
            ),
            (
                "non-string status",
                json!({"provider": "gemini", "available": true, "status": 123}),
                true,
                "unavailable",
            ),
            (
                "malformed enabled string",
                json!({"provider": "gemini", "available": true, "enabled": "false"}),
                false,
                "disabled",
            ),
            (
                "non-bool enabled",
                json!({"provider": "gemini", "available": true, "enabled": 1}),
                false,
                "disabled",
            ),
            (
                "blank provider ID",
                json!({"provider": "   ", "available": true}),
                true,
                "unavailable",
            ),
        ] {
            let info: ProviderInfo = serde_json::from_value(raw_entry)
                .unwrap_or_else(|err| panic!("deserialize {label}: {err}"));
            assert_eq!(
                info.is_enabled(),
                expected_enabled,
                "is_enabled for {label}"
            );
            assert!(
                !info.is_available(),
                "expected fail-closed is_available for {label}"
            );
            assert_eq!(
                info.effective_status(),
                expected_status,
                "effective_status for {label}"
            );
        }

        // Direct deserialization rejects explicit null or non-bool `available` outright.
        for bad_avail in [
            json!({"provider": "gemini", "available": null, "status": "available"}),
            json!({"provider": "gemini", "available": "true", "status": "available"}),
            json!({"provider": "gemini", "available": 1, "status": "available"}),
        ] {
            assert!(
                serde_json::from_value::<ProviderInfo>(bad_avail).is_err(),
                "expected deserialization error for non-boolean available"
            );
        }

        // Direct deserialization rejects duplicate keys (top-level and nested in extra)
        // without echoing sensitive duplicate key names in errors.
        for (label, raw_json, forbidden) in [
            (
                "duplicate error collapsing failure to null",
                r#"{"provider":"gemini","available":true,"error":"failed","error":null}"#,
                None,
            ),
            (
                "duplicate available collapsing false to true",
                r#"{"provider":"gemini","available":false,"available":true}"#,
                None,
            ),
            (
                "duplicate status collapsing error to available",
                r#"{"provider":"gemini","status":"error","status":"available","enabled":"Enabled"}"#,
                None,
            ),
            (
                "duplicate enabled collapsing Disabled to Enabled",
                r#"{"provider":"gemini","status":"available","enabled":"Disabled","enabled":"Enabled"}"#,
                None,
            ),
            (
                "duplicate nested key in extra object",
                r#"{"provider":"gemini","available":true,"meta":{"k":"v1","k":"v2"}}"#,
                None,
            ),
            (
                "duplicate nested key in problem object",
                r#"{"provider":"gemini","status":"error","problem":{"kind":"rejected","kind":"ok"}}"#,
                None,
            ),
            (
                "opaque duplicate key text never leaks in direct error",
                r#"{"provider":"gemini","available":true,"sk-opaque-dup-key-9f3a7c":"a","sk-opaque-dup-key-9f3a7c":"b"}"#,
                Some(OPAQUE_SECRET_KEY),
            ),
        ] {
            let err = serde_json::from_str::<ProviderInfo>(raw_json)
                .expect_err(&format!("expected direct duplicate-key error for {label}"));
            if let Some(secret) = forbidden {
                assert!(
                    !err.to_string().contains(secret) && !format!("{err:?}").contains(secret),
                    "direct ProviderInfo error must not leak sensitive key for {label}: {err:?}"
                );
            }
        }

        // Direct deserialization preserves valid status-only, omitted-field legacy,
        // and contradictory rows through JSON serialization round-trips.
        let status_only: ProviderInfo = serde_json::from_str(
            r#"{"provider":"codex","status":"available","enabled":"Enabled"}"#,
        )
        .expect("status-only live row");
        assert_eq!(status_only.available, None);
        assert!(status_only.is_enabled());
        assert!(status_only.is_available());
        let status_only_rt: ProviderInfo =
            serde_json::from_str(&serde_json::to_string(&status_only).expect("serialize"))
                .expect("round-trip status-only");
        assert_eq!(status_only_rt, status_only);
        assert_eq!(status_only_rt.available, None);

        let legacy_omitted: ProviderInfo =
            serde_json::from_str(r#"{"provider":"legacy-mock","available":true}"#)
                .expect("legacy row with omitted status/enabled");
        assert_eq!(legacy_omitted.available, Some(true));
        assert!(legacy_omitted.is_enabled());
        assert!(legacy_omitted.is_available());
        let legacy_rt: ProviderInfo =
            serde_json::from_str(&serde_json::to_string(&legacy_omitted).expect("serialize"))
                .expect("round-trip legacy");
        assert_eq!(legacy_rt, legacy_omitted);

        let explicit_false_conflict: ProviderInfo = serde_json::from_str(
            r#"{"provider":"gemini","available":false,"status":"available","enabled":"Enabled"}"#,
        )
        .expect("explicit false row");
        assert_eq!(explicit_false_conflict.available, Some(false));
        assert!(!explicit_false_conflict.is_available());
        let conflict_rt: ProviderInfo = serde_json::from_str(
            &serde_json::to_string(&explicit_false_conflict).expect("serialize"),
        )
        .expect("round-trip explicit false conflict");
        assert_eq!(conflict_rt, explicit_false_conflict);
        assert!(!conflict_rt.is_available());
    }

    #[tokio::test]
    async fn provider_and_usage_diagnostics_and_command_failures_sanitize_opaque_secrets() {
        const SENTINEL: &str = "opaque-secret-sentinel-7f4e";

        // 1. ProviderInfo::error_detail() returns fixed trusted category text,
        // preserves Locked / Expired vs generic / rate-limit classification,
        // strips raw diagnostic fields at decode time so Debug/Serialize never
        // echo opaque secrets, and round-trips cleanly.
        let assert_sanitized_roundtrip = |info: &ProviderInfo, label: &str| {
            let dbg = format!("{info:?}");
            let serialized = serde_json::to_string(info)
                .unwrap_or_else(|err| panic!("serialize {label}: {err}"));
            assert!(
                !dbg.contains(SENTINEL),
                "Debug leaked sentinel for {label}: {dbg}"
            );
            assert!(
                !serialized.contains(SENTINEL),
                "Serialize leaked sentinel for {label}: {serialized}"
            );
            let roundtrip: ProviderInfo = serde_json::from_str(&serialized)
                .unwrap_or_else(|err| panic!("round-trip {label}: {err}"));
            assert_eq!(roundtrip, *info, "round-trip equality for {label}");
            assert_eq!(
                roundtrip.is_available(),
                info.is_available(),
                "round-trip is_available for {label}"
            );
            assert_eq!(
                roundtrip.effective_status(),
                info.effective_status(),
                "round-trip effective_status for {label}"
            );
            assert_eq!(
                roundtrip.error_detail(),
                info.error_detail(),
                "round-trip error_detail for {label}"
            );
        };

        let auth_or_lock_keywords = [
            "locked",
            "unlock",
            "unauthorized",
            "expired",
            "not logged in",
            "sign in",
            "auth",
        ];

        let generic_negatives = [
            (
                "unenrolled connection refused",
                json!({
                    "provider": "unenrolled-demo",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": format!("connection refused for key {SENTINEL}")
                }),
            ),
            (
                "non-string nested error object strips sentinel",
                json!({
                    "provider": "demo-nested-err-obj",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": { "secret": SENTINEL, "code": 500 }
                }),
            ),
            (
                "request blocked by proxy",
                json!({
                    "provider": "demo-proxy-block",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": "unavailable", "detail": format!("request blocked by proxy ({SENTINEL})") }
                }),
            ),
            (
                "certificate signed by unknown authority",
                json!({
                    "provider": "demo-cert-auth",
                    "status": "error",
                    "enabled": "Enabled",
                    "problem": { "kind": "unavailable", "detail": format!("certificate signed by unknown authority ({SENTINEL})") }
                }),
            ),
            (
                "TLS certificate expired",
                json!({
                    "provider": "demo-cert-expired",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("x509: TLS certificate expired ({SENTINEL})")
                }),
            ),
            (
                "expired certificate phrasing",
                json!({
                    "provider": "demo-expired-cert",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("handshake failed: expired certificate ({SENTINEL})")
                }),
            ),
            (
                "sqlite database locked",
                json!({
                    "provider": "demo-db-lock",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("sqlite database is locked ({SENTINEL})")
                }),
            ),
            (
                "credential store available with unrelated database locked",
                json!({
                    "provider": "demo-store-db-lock",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("Credential store available. Database locked. ({SENTINEL})")
                }),
            ),
            (
                "proxy 407 authentication required",
                json!({
                    "provider": "demo-proxy-407",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("HTTP 407 Proxy Authentication Required ({SENTINEL})")
                }),
            ),
            (
                "proxy 407 authentication failed",
                json!({
                    "provider": "demo-proxy-407-failed",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("HTTP 407 Proxy Authentication Failed ({SENTINEL})")
                }),
            ),
            (
                "socks5 authentication failed",
                json!({
                    "provider": "demo-socks5-auth-failed",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("SOCKS5 authentication failed ({SENTINEL})")
                }),
            ),
            (
                "ssh auth failed invalid credentials",
                json!({
                    "provider": "demo-ssh-auth-creds",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("SSH auth failed: invalid credentials ({SENTINEL})")
                }),
            ),
            (
                "tls client authentication failed invalid credentials",
                json!({
                    "provider": "demo-tls-client-auth",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("TLS client authentication failed: invalid credentials ({SENTINEL})")
                }),
            ),
            (
                "tls 1.3 intra-dot client auth failed invalid credentials",
                json!({
                    "provider": "demo-tls-13-client-auth",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("TLS 1.3 client authentication failed: invalid credentials ({SENTINEL})")
                }),
            ),
            (
                "tls proxy.internal intra-dot auth failed invalid credentials",
                json!({
                    "provider": "demo-tls-proxy-host",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("TLS proxy.internal authentication failed: invalid credentials ({SENTINEL})")
                }),
            ),
            (
                "mtls client auth expired",
                json!({
                    "provider": "demo-mtls-expired",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("mTLS client auth expired ({SENTINEL})")
                }),
            ),
            (
                "negated expired credentials preserves connected",
                json!({
                    "provider": "demo-negated-expired",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": format!("No expired credentials detected. Connection reset. ({SENTINEL})")
                }),
            ),
            (
                "negated no need to unlock the keychain preserves connected",
                json!({
                    "provider": "demo-no-need-unlock",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": format!("No need to unlock the keychain. Connection reset. ({SENTINEL})")
                }),
            ),
            (
                "negated do not need to unlock the keychain preserves connected",
                json!({
                    "provider": "demo-do-not-need-unlock",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("You do not need to unlock the keychain ({SENTINEL})")
                }),
            ),
            (
                "negated no need to sign in again preserves connected",
                json!({
                    "provider": "demo-no-need-sign-in",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "error": format!("No need to sign in again. Connection reset. ({SENTINEL})")
                }),
            ),
            (
                "negated invalid api key preserves connected",
                json!({
                    "provider": "demo-negated-invalid-key",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No invalid api key found; upstream timeout ({SENTINEL})")
                }),
            ),
            (
                "negated signed out preserves connected",
                json!({
                    "provider": "demo-negated-signed-out",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("Not signed out; connection reset ({SENTINEL})")
                }),
            ),
            (
                "negated keychain locked preserves connected",
                json!({
                    "provider": "demo-negated-keychain-locked",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No keychain locked error; socket closed ({SENTINEL})")
                }),
            ),
            (
                "negated sign in required preserves connected",
                json!({
                    "provider": "demo-negated-sign-in-required",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No sign in required for local endpoint ({SENTINEL})")
                }),
            ),
            (
                "malformed padded problem kind fails safe to generic",
                json!({
                    "provider": "demo-padded-kind",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": " expired ", "detail": format!("OAuth token expired ({SENTINEL})") }
                }),
            ),
            (
                "explicit null problem kind fails safe to generic",
                json!({
                    "provider": "demo-null-kind",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": null, "detail": format!("keyring locked ({SENTINEL})") }
                }),
            ),
            (
                "no api key required",
                json!({
                    "provider": "demo-local-no-key",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("local endpoint offline (no api key required) {SENTINEL}")
                }),
            ),
            (
                "port containing 429 digits",
                json!({
                    "provider": "demo-port-14290",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("connect 127.0.0.1:14290 failed ({SENTINEL})")
                }),
            ),
        ];
        for (label, raw) in generic_negatives {
            let info: ProviderInfo = serde_json::from_value(raw).expect(label);
            assert_sanitized_roundtrip(&info, label);
            assert_eq!(info.effective_status(), "error", "status for {label}");
            let detail = info.error_detail().expect(label);
            assert_eq!(
                detail,
                "Provider reported an error in Paseo; inspect local status or configuration.",
                "generic error expected for {label}, got: {detail}"
            );
            assert!(!detail.contains(SENTINEL), "secret leaked for {label}");
            let detail_lower = detail.to_ascii_lowercase();
            for kw in auth_or_lock_keywords {
                assert!(
                    !detail_lower.contains(kw),
                    "generic error_detail for {label} must not contain auth/lock keyword `{kw}`: {detail}"
                );
            }
        }

        let rate_limited: ProviderInfo = serde_json::from_value(json!({
            "provider": "demo-rl",
            "status": "error",
            "enabled": "Enabled",
            "error": format!("HTTP 429 rate limit exceeded ({SENTINEL})")
        }))
        .expect("deserialize rate-limited provider");
        assert_sanitized_roundtrip(&rate_limited, "rate limited");
        let rl_detail = rate_limited.error_detail().expect("rate-limit detail");
        assert!(!rl_detail.contains(SENTINEL));
        let rl_lower = rl_detail.to_ascii_lowercase();
        for kw in auth_or_lock_keywords {
            assert!(
                !rl_lower.contains(kw),
                "rate-limit error_detail must not contain auth/lock keyword `{kw}`: {rl_detail}"
            );
        }

        for (label, raw) in [
            (
                "credential store locked",
                json!({
                    "provider": "demo-locked",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("credential store locked for {SENTINEL}")
                }),
            ),
            (
                "keychain unlock required",
                json!({
                    "provider": "demo-keychain",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": "unavailable", "detail": format!("Please unlock macOS keychain ({SENTINEL})") }
                }),
            ),
            (
                "problem kind locked",
                json!({
                    "provider": "demo-kind-locked",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": "locked", "detail": format!("vault unavailable {SENTINEL}") }
                }),
            ),
        ] {
            let locked: ProviderInfo = serde_json::from_value(raw).expect(label);
            assert_sanitized_roundtrip(&locked, label);
            let locked_detail = locked.error_detail().expect(label);
            assert!(
                !locked_detail.contains(SENTINEL),
                "secret leaked for {label}"
            );
            assert!(
                locked_detail.to_ascii_lowercase().contains("locked"),
                "expected locked classification for {label}: {locked_detail}"
            );
        }

        for (label, raw) in [
            (
                "unauthorized string error",
                json!({
                    "provider": "demo-auth",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("401 unauthorized token {SENTINEL}")
                }),
            ),
            (
                "oauth token expired",
                json!({
                    "provider": "demo-token-exp",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("OAuth token expired for {SENTINEL}")
                }),
            ),
            (
                "positive clause after negated clause still classifies expired",
                json!({
                    "provider": "demo-clause-boundary-exp",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No quota data; OAuth token expired ({SENTINEL})")
                }),
            ),
            (
                "conjunction stop after negated clause still classifies expired",
                json!({
                    "provider": "demo-conj-stop-exp",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No quota but token expired ({SENTINEL})")
                }),
            ),
            (
                "conjunction stop and within four-word window classifies expired",
                json!({
                    "provider": "demo-conj-stop-and",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No quota and token expired ({SENTINEL})")
                }),
            ),
            (
                "conjunction stop or within four-word window classifies expired",
                json!({
                    "provider": "demo-conj-stop-or",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No quota or token expired ({SENTINEL})")
                }),
            ),
            (
                "conjunction stop however within four-word window classifies expired",
                json!({
                    "provider": "demo-conj-stop-however",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No quota however token expired ({SENTINEL})")
                }),
            ),
            (
                "conjunction stop yet within four-word window classifies expired",
                json!({
                    "provider": "demo-conj-stop-yet",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("No quota yet token expired ({SENTINEL})")
                }),
            ),
            (
                "separate tls sentence does not suppress oauth token expired",
                json!({
                    "provider": "demo-tls-sep-sentence-exp",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("TLS connection established. OAuth token expired. ({SENTINEL})")
                }),
            ),
            (
                "separate tls sentence does not suppress missing openrouter key",
                json!({
                    "provider": "demo-tls-sep-sentence-missing-key",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("TLS connection established. No OpenRouter API key stored. ({SENTINEL})")
                }),
            ),
            (
                "session expired sign in again",
                json!({
                    "provider": "demo-session-exp",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("session expired; please sign in again ({SENTINEL})")
                }),
            ),
            (
                "provider authentication failed",
                json!({
                    "provider": "demo-prov-auth-fail",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("provider authentication failed ({SENTINEL})")
                }),
            ),
            (
                "openrouter missing api key",
                json!({
                    "provider": "demo-openrouter-missing-key",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": {
                        "kind": "no_quota",
                        "detail": format!("No OpenRouter API key stored. Connect OpenRouter in Order Up Providers. ({SENTINEL})")
                    }
                }),
            ),
            (
                "problem rejected with secret detail",
                json!({
                    "provider": "demo-problem",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": "rejected", "detail": format!("bad credential {SENTINEL}") }
                }),
            ),
            (
                "structured expired overrides conflicting keyring locked text",
                json!({
                    "provider": "demo-expired-beats-lock-text",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "problem": { "kind": "expired", "detail": format!("keyring locked ({SENTINEL})") }
                }),
            ),
            (
                "separate transport error field does not mask credential loss in problem detail",
                json!({
                    "provider": "demo-separate-fields",
                    "status": "error",
                    "enabled": "Enabled",
                    "error": format!("TLS proxy retry ({SENTINEL})"),
                    "problem": { "kind": "no_quota", "detail": format!("OAuth token expired ({SENTINEL})") }
                }),
            ),
        ] {
            let info: ProviderInfo = serde_json::from_value(raw).expect(label);
            assert_sanitized_roundtrip(&info, label);
            assert_eq!(
                info.effective_status(),
                "error",
                "effective_status for {label}"
            );
            let detail = info.error_detail().expect(label);
            assert!(!detail.contains(SENTINEL), "secret leaked for {label}");
            assert!(
                detail.to_ascii_lowercase().contains("expired"),
                "expected auth-loss classification for {label}: {detail}"
            );
        }

        // Diagnostic-only fields (`reason`, `message`) preserve `unavailable`
        // (not promoted to `error`), strip opaque secrets from Debug/Serialize,
        // and round-trip cleanly.
        for (label, raw, expected_detail) in [
            (
                "diagnostic-only reason generic",
                json!({
                    "provider": "demo-reason-generic",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "reason": format!("upstream unreachable ({SENTINEL})")
                }),
                PROVIDER_DIAG_GENERIC,
            ),
            (
                "diagnostic-only reason expired",
                json!({
                    "provider": "demo-reason-expired",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "reason": format!("OAuth token expired ({SENTINEL})")
                }),
                PROVIDER_DIAG_EXPIRED,
            ),
            (
                "diagnostic-only message locked",
                json!({
                    "provider": "demo-message-locked",
                    "status": "unavailable",
                    "enabled": "Enabled",
                    "message": format!("keyring locked ({SENTINEL})")
                }),
                PROVIDER_DIAG_LOCKED,
            ),
        ] {
            let info: ProviderInfo = serde_json::from_value(raw).expect(label);
            assert_sanitized_roundtrip(&info, label);
            assert_eq!(info.effective_status(), "unavailable", "status for {label}");
            assert_eq!(
                info.error_detail(),
                Some(expected_detail),
                "detail for {label}"
            );
        }

        let non_string_err: ProviderInfo = serde_json::from_value(json!({
            "provider": "demo-num-err",
            "status": "unavailable",
            "error": 500
        }))
        .expect("deserialize non-string error");
        assert_sanitized_roundtrip(&non_string_err, "non-string error");
        assert_eq!(non_string_err.effective_status(), "error");
        let non_str_detail = non_string_err.error_detail().expect("generic fallback");
        assert!(!non_str_detail.to_ascii_lowercase().contains("auth"));

        let plain_unavail: ProviderInfo = serde_json::from_value(json!({
            "provider": "demo-unavail",
            "status": "unavailable",
            "enabled": "Enabled"
        }))
        .expect("deserialize plain unavailable");
        assert_sanitized_roundtrip(&plain_unavail, "plain unavailable");
        assert_eq!(plain_unavail.effective_status(), "unavailable");
        assert_eq!(plain_unavail.error_detail(), None);

        let healthy_with_msg: ProviderInfo = serde_json::from_value(json!({
            "provider": "demo-ok",
            "status": "available",
            "enabled": "Enabled",
            "message": format!("ready {SENTINEL}"),
            "reason": format!("healthy {SENTINEL}")
        }))
        .expect("deserialize healthy provider");
        assert_sanitized_roundtrip(&healthy_with_msg, "healthy with message/reason");
        assert!(healthy_with_msg.is_available());
        assert_eq!(healthy_with_msg.effective_status(), "available");
        assert_eq!(healthy_with_msg.error_detail(), None);

        // Shared stub CommandRunner for both CLI stdout sanitization and
        // invoke_strict_sanitized error-path checks.
        enum StubOutcome {
            OkStdout(String),
            NonZeroExit(i32, String),
            Timeout(String, Duration),
            Cancelled(String),
            Unavailable(String),
        }

        struct FaultyRunner(StubOutcome);

        #[async_trait]
        impl crate::command::CommandRunner for FaultyRunner {
            async fn run(
                &self,
                _spec: crate::command::CommandSpec,
            ) -> AdapterResult<crate::command::CommandOutput> {
                match &self.0 {
                    StubOutcome::OkStdout(stdout) => Ok(crate::command::CommandOutput {
                        status_code: Some(0),
                        stdout: stdout.as_bytes().to_vec(),
                        stderr: Vec::new(),
                    }),
                    StubOutcome::NonZeroExit(code, stderr) => Ok(crate::command::CommandOutput {
                        status_code: Some(*code),
                        stdout: Vec::new(),
                        stderr: stderr.as_bytes().to_vec(),
                    }),
                    StubOutcome::Timeout(op, dur) => Err(AdapterError::Timeout {
                        operation: op.clone(),
                        timeout: *dur,
                    }),
                    StubOutcome::Cancelled(op) => Err(AdapterError::Cancelled {
                        operation: op.clone(),
                    }),
                    StubOutcome::Unavailable(msg) => Err(AdapterError::unavailable(msg.clone())),
                }
            }

            async fn run_tail(
                &self,
                spec: crate::command::CommandSpec,
                _tail_bytes: usize,
            ) -> AdapterResult<crate::command::CommandOutput> {
                self.run(spec).await
            }
        }

        // Contradictory positive availability + failure evidence stays fail-closed
        // and strips secrets on direct decode, while CLI providers() rejects it.
        let contradict_raw = format!(
            r#"{{"provider":"demo-contradict","available":true,"error":"Bearer {SENTINEL}"}}"#
        );
        let contradict: ProviderInfo =
            serde_json::from_str(&contradict_raw).expect("direct contradictory deserialize");
        assert_sanitized_roundtrip(&contradict, "contradictory direct decode");
        assert!(!contradict.is_available());
        assert_eq!(contradict.effective_status(), "error");
        assert_eq!(contradict.error_detail(), Some(PROVIDER_DIAG_GENERIC));

        let cli_contradict_client = PaseoCliClient::new(
            Arc::new(FaultyRunner(StubOutcome::OkStdout(format!(
                "[{contradict_raw}]"
            )))),
            PaseoConfig::new("/tmp/paseo"),
        );
        let cli_contradict_err = cli_contradict_client
            .providers()
            .await
            .expect_err("CLI providers() must still reject available:true + error");
        assert!(matches!(cli_contradict_err, AdapterError::Malformed { .. }));
        assert!(
            !cli_contradict_err.to_string().contains(SENTINEL)
                && !format!("{cli_contradict_err:?}").contains(SENTINEL),
            "CLI contradictory rejection leaked sentinel: {cli_contradict_err:?}"
        );

        // CLI providers() strips all six raw diagnostic fields on valid
        // unavailable/error rows so returned ProviderInfo Debug/Serialize
        // cannot reproduce echoed credentials.
        let cli_payload = json!([
            {
                "provider": "cli-err",
                "status": "error",
                "enabled": "Enabled",
                "error": format!("err {SENTINEL}"),
                "errorMessage": format!("errorMessage {SENTINEL}"),
                "error_message": format!("error_message {SENTINEL}"),
                "message": format!("message {SENTINEL}"),
                "reason": format!("reason {SENTINEL}"),
                "problem": {
                    "kind": "expired",
                    "detail": format!("keyring locked {SENTINEL}"),
                    "extraSecret": SENTINEL
                }
            },
            {
                "provider": "cli-reason-only",
                "status": "unavailable",
                "enabled": "Enabled",
                "reason": format!("No expired credentials detected. Connection reset. ({SENTINEL})")
            },
            {
                "provider": "cli-healthy",
                "status": "available",
                "enabled": "Enabled",
                "message": format!("ok {SENTINEL}")
            }
        ])
        .to_string();
        let cli_client = PaseoCliClient::new(
            Arc::new(FaultyRunner(StubOutcome::OkStdout(cli_payload))),
            PaseoConfig::new("/tmp/paseo"),
        );
        let cli_providers = cli_client
            .providers()
            .await
            .expect("CLI providers() valid rows parse");
        assert_eq!(cli_providers.len(), 3);
        for info in &cli_providers {
            assert_sanitized_roundtrip(info, &info.provider);
        }
        assert_eq!(cli_providers[0].effective_status(), "error");
        assert_eq!(cli_providers[0].error_detail(), Some(PROVIDER_DIAG_EXPIRED));
        assert_eq!(cli_providers[1].effective_status(), "unavailable");
        assert_eq!(cli_providers[1].error_detail(), Some(PROVIDER_DIAG_GENERIC));
        assert!(cli_providers[2].is_available());
        assert_eq!(cli_providers[2].error_detail(), None);

        // Deterministic linear-scan & equivalence check for repeated
        // punctuation-separated negated matches: a large
        // `"not " + "unauthorized-".repeat(N)` token stays negated all the way
        // to the end while visiting <= input.len() bytes (O(N), not O(N^2)),
        // preserves exact split_ascii_whitespace semantics, and still detects
        // genuine subsequent positives (both same-clause via conjunction stop
        // and separate-sentence).
        let repeated_negated = format!("not {}", "unauthorized-".repeat(25_000));
        let (matched_neg, bytes_scanned_neg) =
            contains_unnegated_ascii_phrase_with_scan_bytes(&repeated_negated, "unauthorized");
        assert!(
            !matched_neg,
            "repeated hyphenated token under `not ` must remain negated through end"
        );
        assert!(
            bytes_scanned_neg <= repeated_negated.len(),
            "monotonic tracker must scan <= input length bytes (got {bytes_scanned_neg} > {})",
            repeated_negated.len()
        );
        assert!(
            bytes_scanned_neg + 32 >= repeated_negated.len(),
            "expected scan to traverse through final negated match near end (scanned {bytes_scanned_neg} of {})",
            repeated_negated.len()
        );

        let large_neg_provider: ProviderInfo = serde_json::from_value(json!({
            "provider": "demo-large-neg",
            "status": "error",
            "enabled": "Enabled",
            "error": format!("{repeated_negated} {SENTINEL}")
        }))
        .expect("deserialize large negated provider");
        assert_sanitized_roundtrip(&large_neg_provider, "large repeated negated provider");
        assert_eq!(
            large_neg_provider.error_detail(),
            Some(PROVIDER_DIAG_GENERIC)
        );

        let repeated_then_same_clause_pos = format!("{repeated_negated} and unauthorized");
        let (matched_same_clause, bytes_same_clause) =
            contains_unnegated_ascii_phrase_with_scan_bytes(
                &repeated_then_same_clause_pos,
                "unauthorized",
            );
        assert!(
            matched_same_clause,
            "genuine positive after conjunction stop following large negated run must match"
        );
        assert!(bytes_same_clause <= repeated_then_same_clause_pos.len());

        let repeated_then_sentence_pos = format!("{repeated_negated}. OAuth token expired.");
        let large_pos_provider: ProviderInfo = serde_json::from_value(json!({
            "provider": "demo-large-pos",
            "status": "error",
            "enabled": "Enabled",
            "error": format!("{repeated_then_sentence_pos} {SENTINEL}")
        }))
        .expect("deserialize large positive provider");
        assert_sanitized_roundtrip(&large_pos_provider, "large repeated then positive provider");
        assert_eq!(
            large_pos_provider.error_detail(),
            Some(PROVIDER_DIAG_EXPIRED)
        );

        // Negative control contrasting with short conjunction stops: `"No"` 3
        // words before `"token expired"` with NO conjunction remains negated.
        let no_conj_control: ProviderInfo = serde_json::from_value(json!({
            "provider": "demo-no-conj-control",
            "status": "error",
            "enabled": "Enabled",
            "error": format!("No quota data token expired ({SENTINEL})")
        }))
        .expect("deserialize no-conjunction control");
        assert_eq!(no_conj_control.error_detail(), Some(PROVIDER_DIAG_GENERIC));

        // Exact equivalence between monotonic PrefixWordTracker and reference
        // reverse split_ascii_whitespace across Unicode, apostrophes, colons,
        // hyphenation, tabs, and all five conjunctions.
        for clause in [
            "not unauthorized-unauthorized-unauthorized",
            "no-unauthorized token",
            "café not éxpired — unauthorized",
            "not naïve-unauthorized and unauthorized",
            "doesn't\tneed\tto\tunlock keychain",
            "weren't user:profile unauthorized",
            "no quota data token expired",
            "no quota and token expired",
            "no quota or token expired",
            "no quota but token expired",
            "no quota however token expired",
            "no quota yet token expired",
        ] {
            let mut tracker = PrefixWordTracker::new(clause);
            for idx in clause
                .char_indices()
                .map(|(i, _)| i)
                .chain(std::iter::once(clause.len()))
            {
                tracker.advance_to(idx);
                let expected =
                    prefix_is_locally_negated(clause[..idx].split_ascii_whitespace().rev());
                assert_eq!(
                    tracker.is_negated(),
                    expected,
                    "PrefixWordTracker diverged from reference at byte {idx} of `{clause}`"
                );
            }
            assert_eq!(tracker.bytes_scanned, clause.len());
        }

        // 2. invoke_strict_sanitized strips raw stderr/details on non-zero exit,
        // timeout, cancellation, and transport errors for both lookup paths.

        for (label, outcome_factory) in [
            (
                "non-zero exit with secret stderr",
                Box::new(|| {
                    StubOutcome::NonZeroExit(
                        2,
                        format!("error: duplicate key or Bearer {SENTINEL}"),
                    )
                }) as Box<dyn Fn() -> StubOutcome>,
            ),
            (
                "timeout with secret operation",
                Box::new(|| {
                    StubOutcome::Timeout(format!("paseo --host {SENTINEL}"), Duration::from_secs(7))
                }),
            ),
            (
                "cancelled with secret operation",
                Box::new(|| StubOutcome::Cancelled(format!("paseo {SENTINEL}"))),
            ),
            (
                "unavailable with secret message",
                Box::new(|| StubOutcome::Unavailable(format!("transport failed {SENTINEL}"))),
            ),
        ] {
            for is_providers in [true, false] {
                let client = PaseoCliClient::new(
                    Arc::new(FaultyRunner(outcome_factory())),
                    PaseoConfig::new("/tmp/paseo"),
                );
                let err = if is_providers {
                    client
                        .providers()
                        .await
                        .expect_err(&format!("providers should fail for {label}"))
                } else {
                    client
                        .usage_reports()
                        .await
                        .expect_err(&format!("usage_reports should fail for {label}"))
                };
                assert!(
                    !err.to_string().contains(SENTINEL) && !format!("{err:?}").contains(SENTINEL),
                    "sanitized lookup error leaked sentinel for {label} (providers={is_providers}): {err:?}"
                );
                match label {
                    "non-zero exit with secret stderr" => assert!(matches!(
                        err,
                        AdapterError::CommandFailed { code: Some(2), .. }
                    )),
                    "timeout with secret operation" => assert!(matches!(
                        err,
                        AdapterError::Timeout { timeout, .. } if timeout == Duration::from_secs(7)
                    )),
                    "cancelled with secret operation" => {
                        assert!(matches!(err, AdapterError::Cancelled { .. }))
                    }
                    _ => assert!(matches!(err, AdapterError::Unavailable { .. })),
                }
            }
        }
    }
}
