//! Normalized parser for Paseo's `paseo usage ls --json` output.
//!
//! Converts raw Paseo usage-source entries into [`order_up_core::provider_onboarding::UsageState`]
//! and [`AccountUsageReport`] without invoking any model turns or leaking raw
//! vendor error payloads.
//!
//! Snapshot-level structural errors (duplicate JSON keys enforced by
//! [`crate::paseo::PaseoCliClient::usage_reports`] via `invoke_strict`,
//! malformed or ambiguous top-level envelopes, and duplicate normalized report
//! IDs) fail closed with [`AdapterError::Malformed`]. Unidentifiable individual
//! entries (non-objects or missing/blank `id`/`sourceId`) remain isolated so
//! one broken source never hides valid sibling reports, while malformed reading
//! timestamps, contradictory `available` + `error`/`problem` fields, and
//! incomplete/malformed `refreshDeferred` metadata never produce
//! [`UsageState::Fresh`] or attach unverified cached balances.
//!
//! Intentionally omitted from this adapter boundary: post-change timestamp
//! comparison for operator disconnect/reconnect and controller cache-generation
//! coordination (handled in downstream controller slices).

use std::collections::BTreeSet;

use order_up_core::provider_onboarding::{
    AccountUsageReport, BillingEvidence, BillingScope, UsageBalance, UsageDetail, UsageState,
    UsageTone, UsageWindow,
};
use serde_json::Value;

use crate::paseo::{
    any_non_transport_sentence, contains_any_ascii_phrase, contains_any_unnegated_ascii_phrase,
    contains_unnegated_ascii_phrase, is_valid_strict_identifier, parse_structured_problem,
    prefix_is_locally_negated, split_diagnostic_clauses, text_indicates_credential_loss,
    StructuredProblem,
};
use crate::{AdapterError, AdapterResult};

const SCOPE_DEFICIT_LEAD_WORDS: &[&str] = &[
    "insufficient",
    "missing",
    "lacks",
    "lack",
    "without",
    "requires",
    "require",
    "needs",
    "need",
];

const SCOPE_QUALIFIER_WORDS: &[&str] = &[
    "a",
    "an",
    "the",
    "required",
    "billing",
    "profile",
    "billing/profile",
    "oauth",
    "token",
    "api",
    "usage",
    "quota",
    "account",
    "user:profile",
];

const SCOPE_TARGET_WORDS: &[&str] = &["scope", "scopes", "user:profile"];

/// Matches closely associated insufficient/missing-scope evidence within one
/// clause (`deficit + 0..=2 scope qualifiers + scope target`, `reconnect with
/// user:profile`, or `<scope target> required`) with local negation guards on
/// both branches so granted/negated statements (`"Billing scope granted but
/// quota data missing"`, `"Usage does not require billing scope"`) never
/// false-fire.
fn usage_detail_indicates_insufficient_scope(lower: &str, allow_http_403: bool) -> bool {
    if allow_http_403 && contains_unnegated_ascii_phrase(lower, "403") {
        return true;
    }
    if contains_unnegated_ascii_phrase(lower, "insufficient_scope")
        || contains_unnegated_ascii_phrase(lower, "reconnect with user:profile")
    {
        return true;
    }
    for clause in split_diagnostic_clauses(lower) {
        let words: Vec<&str> = clause.split_ascii_whitespace().collect();
        for idx in 0..words.len() {
            if prefix_is_locally_negated(words[..idx].iter().rev().copied()) {
                continue;
            }
            if SCOPE_DEFICIT_LEAD_WORDS.contains(&words[idx]) {
                for &word in words.iter().skip(idx + 1).take(3) {
                    if SCOPE_TARGET_WORDS.contains(&word) {
                        return true;
                    }
                    if !SCOPE_QUALIFIER_WORDS.contains(&word) {
                        break;
                    }
                }
            }
            if SCOPE_TARGET_WORDS.contains(&words[idx]) && words.get(idx + 1) == Some(&"required") {
                return true;
            }
        }
    }
    false
}

const USAGE_SIGN_IN_PHRASES: &[&str] = &[
    "not signed in",
    "not logged in",
    "signed out",
    "please sign in",
    "sign in to",
    "sign in via",
    "sign in required",
    "sign in again",
];

const USAGE_RATE_LIMIT_PHRASES: &[&str] = &[
    "429",
    "rate limit",
    "rate-limit",
    "rate limited",
    "rate-limited",
    "too many requests",
];

/// Failure diagnostics whose cached `lastSuccessful` reading must never be
/// resurfaced as `UsageState::Stale` or `UsageState::RateLimited` (account
/// switches, unreadable credential files, missing/incompatible CLI, or
/// unsupported usage reporting).
const USAGE_NO_STALE_FALLBACK_PHRASES: &[&str] = &[
    "account changed",
    "account mismatch",
    "different account",
    "key file could not be read",
    "credentials file could not be read",
    "not installed",
    "does not support",
    "unsupported",
    "incompatible",
];

fn usage_detail_forbids_stale_fallback(lower: &str) -> bool {
    contains_any_ascii_phrase(lower, USAGE_NO_STALE_FALLBACK_PHRASES)
}

/// One normalized usage observation returned by a Paseo usage source.
#[derive(Debug, Clone, PartialEq)]
pub struct PaseoUsageObservation {
    pub report_id: String,
    pub source_id: String,
    pub source_label: String,
    pub provider_hint: Option<String>,
    /// Outer refresh timestamp (`fetchedAt`) reported by Paseo for this entry,
    /// preserved separately from any cached `lastSuccessful` report timestamp.
    pub fetched_at: Option<String>,
    /// Reading-age timestamp `lastSuccessful.fetchedAt` when this observation
    /// carries a verified cached `lastSuccessful` report, preserved separately
    /// from both outer `fetchedAt` and outer `successfulAt`.
    pub cached_fetched_at: Option<String>,
    /// Set to `true` when any present non-null timestamp or deferral field
    /// (`observedAt`, `successfulAt`, `fetchedAt`, `lastSuccessful` timestamps,
    /// `refreshDeferred`, or `report.retryAt`) failed strict raw RFC 3339
    /// validation or carried contradictory status fields.
    pub reading_timestamp_invalid: bool,
    pub state: UsageState,
}

fn clean_text(raw: &str, max_chars: usize) -> Option<String> {
    let mut out = String::new();
    let mut prev_ws = false;
    let mut count = 0usize;
    for ch in raw.trim().chars() {
        if count >= max_chars {
            break;
        }
        if ch.is_control() || ch.is_whitespace() {
            if !prev_ws {
                out.push(' ');
                count += 1;
                prev_ws = true;
            }
        } else {
            out.push(ch);
            count += 1;
            prev_ws = false;
        }
    }
    let trimmed = out.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn opt_str(obj: &serde_json::Map<String, Value>, key: &str, max_chars: usize) -> Option<String> {
    obj.get(key)
        .and_then(Value::as_str)
        .and_then(|s| clean_text(s, max_chars))
}

/// Validates a raw usage identifier (`id`, `sourceId`, `provider`, or nested
/// `windows`/`balances`/`details` `id`) BEFORE any text trimming,
/// control-character collapsing, or truncation.
fn parse_strict_identifier(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    max_chars: usize,
) -> Option<String> {
    let raw = obj.get(key)?.as_str()?;
    is_valid_strict_identifier(raw, max_chars).then(|| raw.to_owned())
}

/// Normalizes a raw `id` string solely for snapshot-level duplicate detection
/// so whitespace/control/case variants still collide with a valid sibling ID.
fn duplicate_report_id_key(obj: &serde_json::Map<String, Value>) -> Option<String> {
    let raw = obj.get("id")?.as_str()?;
    let normalized: String = raw
        .chars()
        .filter(|ch| !ch.is_control())
        .collect::<String>()
        .trim()
        .to_lowercase();
    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

/// Validates a raw JSON timestamp field BEFORE any text trimming or collapsing.
///
/// - Absent or `null` returns `(None, false)` (legitimately omitted).
/// - A raw ASCII RFC 3339 string with length `<= 64`, no whitespace/control
///   bytes, strict RFC 3339 character set (no comma fractional separators),
///   literal `T`/`t` at byte 10, and valid `Rfc3339` syntax returns
///   `(Some(raw), false)`.
/// - Any other present value returns `(None, true)` so callers fail closed
///   instead of silently falling back to an outer timestamp.
fn parse_strict_timestamp_field(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> (Option<String>, bool) {
    match obj.get(key) {
        None | Some(Value::Null) => (None, false),
        Some(Value::String(raw)) => {
            if raw.is_empty()
                || raw.len() > 64
                || !raw.bytes().all(|b| {
                    b.is_ascii_digit()
                        || matches!(b, b'-' | b':' | b'T' | b't' | b'Z' | b'z' | b'+' | b'.')
                })
                || !matches!(raw.as_bytes().get(10), Some(b'T' | b't'))
            {
                return (None, true);
            }
            if time::OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339)
                .is_ok()
            {
                (Some(raw.clone()), false)
            } else {
                (None, true)
            }
        }
        Some(_) => (None, true),
    }
}

fn report_has_contradictory_error_fields(r: &serde_json::Map<String, Value>) -> bool {
    r.get("error").is_some_and(|v| !v.is_null()) || r.get("problem").is_some_and(|v| !v.is_null())
}

fn opt_finite_f64(obj: &serde_json::Map<String, Value>, key: &str) -> Option<f64> {
    obj.get(key)
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite())
}

fn parse_tone(raw: Option<&str>) -> UsageTone {
    match raw.map(str::trim) {
        Some("ok") => UsageTone::Ok,
        Some("warning") => UsageTone::Warning,
        Some("danger") => UsageTone::Danger,
        _ => UsageTone::Default,
    }
}

fn infer_provider_from_source_id(source_id: &str) -> Option<String> {
    let lower = source_id.trim().to_ascii_lowercase();
    match lower.as_str() {
        "antigravity" => Some("antigravity".to_owned()),
        "codex" | "buzz-hosted-codex" => Some("codex".to_owned()),
        "claude" | "buzz-hosted-claude" => Some("claude".to_owned()),
        "maple" => Some("maple".to_owned()),
        "openrouter" | "openrouter-key" | "openrouter-host" => Some("openrouter".to_owned()),
        "copilot" => Some("copilot".to_owned()),
        "grok" => Some("grok".to_owned()),
        "gemini" => Some("gemini".to_owned()),
        _ => None,
    }
}

fn classify_billing(
    source_id: &str,
    report_id: &str,
    balances: &[UsageBalance],
) -> (BillingScope, BillingEvidence) {
    let lower = source_id.trim().to_ascii_lowercase();
    let scope = match lower.as_str() {
        "openrouter-key" | "openrouter-host" | "openrouter" => {
            if balances.iter().any(|b| b.id == "limit") {
                BillingScope::ApiKeyLimit
            } else if balances.iter().any(|b| b.id == "credits") {
                BillingScope::PrepaidCredits
            } else {
                BillingScope::ApiKeyLimit
            }
        }
        "buzz-hosted-tokens" => BillingScope::EstimatedSpend,
        "codex" | "buzz-hosted-codex" | "claude" | "buzz-hosted-claude" | "antigravity"
        | "maple" | "copilot" | "grok" => BillingScope::Subscription,
        _ => BillingScope::Unknown,
    };

    let evidence = match lower.as_str() {
        "openrouter-key" | "openrouter-host" | "openrouter" => BillingEvidence::KeyScoped,
        "buzz-hosted-tokens" => BillingEvidence::EstimatedLocal,
        _ => {
            if let Some((_, suffix)) = report_id.split_once(':') {
                let s = suffix.trim();
                if !s.is_empty() && !matches!(s, "default" | "paseo" | "day") {
                    BillingEvidence::VerifiedProviderIdentity {
                        provider_account_id: s.to_owned(),
                    }
                } else {
                    BillingEvidence::Unknown
                }
            } else {
                BillingEvidence::Unknown
            }
        }
    };

    (scope, evidence)
}

fn parse_windows(raw: Option<&Value>) -> Vec<UsageWindow> {
    let Some(items) = raw.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items.iter().take(32) {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(id) = parse_strict_identifier(obj, "id", 64) else {
            continue;
        };
        let Some(label) = opt_str(obj, "label", 96) else {
            continue;
        };
        out.push(UsageWindow {
            id,
            label,
            short_label: opt_str(obj, "shortLabel", 32),
            used_pct: opt_finite_f64(obj, "usedPct"),
            remaining_pct: opt_finite_f64(obj, "remainingPct"),
            resets_at: opt_str(obj, "resetsAt", 64),
            duration_seconds: obj.get("durationSeconds").and_then(Value::as_u64),
            summary: obj.get("summary").and_then(Value::as_bool).unwrap_or(false),
            tone: parse_tone(obj.get("tone").and_then(Value::as_str)),
        });
    }
    out
}

fn parse_balances(raw: Option<&Value>) -> Vec<UsageBalance> {
    let Some(items) = raw.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items.iter().take(32) {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(id) = parse_strict_identifier(obj, "id", 64) else {
            continue;
        };
        let Some(label) = opt_str(obj, "label", 96) else {
            continue;
        };
        let Some(unit) = opt_str(obj, "unit", 32) else {
            continue;
        };
        out.push(UsageBalance {
            id,
            label,
            unit,
            used: opt_finite_f64(obj, "used"),
            remaining: opt_finite_f64(obj, "remaining"),
            limit: opt_finite_f64(obj, "limit"),
            resets_at: opt_str(obj, "resetsAt", 64),
            tone: parse_tone(obj.get("tone").and_then(Value::as_str)),
        });
    }
    out
}

fn parse_details(raw: Option<&Value>) -> Vec<UsageDetail> {
    let Some(items) = raw.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items.iter().take(32) {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(id) = parse_strict_identifier(obj, "id", 64) else {
            continue;
        };
        let Some(label) = opt_str(obj, "label", 96) else {
            continue;
        };
        let Some(value) = opt_str(obj, "value", 160) else {
            continue;
        };
        out.push(UsageDetail { id, label, value });
    }
    out
}

fn extract_account_label(obj: &serde_json::Map<String, Value>) -> Option<String> {
    opt_str(obj, "account", 128).or_else(|| {
        obj.get("account")
            .and_then(Value::as_object)
            .and_then(|acct| opt_str(acct, "label", 128))
    })
}

fn is_valid_raw_account_text(raw: &str) -> bool {
    !raw.trim().is_empty() && !raw.chars().any(char::is_control)
}

/// Validates cached `account` identity against the outer entry's raw `account`
/// value BEFORE display cleanup (`clean_text` truncates to 128 chars and
/// collapses whitespace, which could conflate distinct accounts).
fn cached_account_identity_matches(
    container: &serde_json::Map<String, Value>,
    outer_account: Option<&Value>,
) -> bool {
    match container.get("account") {
        None | Some(Value::Null) => true,
        Some(Value::String(inner)) => {
            is_valid_raw_account_text(inner)
                && matches!(outer_account, Some(Value::String(outer)) if outer == inner)
        }
        Some(Value::Object(inner_acct)) => {
            let Some(Value::Object(outer_acct)) = outer_account else {
                return false;
            };
            let mut saw_field = false;
            for (key, val) in inner_acct {
                if val.is_null() {
                    continue;
                }
                saw_field = true;
                let matched = match key.as_str() {
                    "id" | "key" => {
                        parse_strict_identifier(inner_acct, key, 160).is_some_and(|inner_id| {
                            outer_acct.get(key).and_then(Value::as_str) == Some(&inner_id)
                        })
                    }
                    "label" => val.as_str().is_some_and(|inner_label| {
                        is_valid_raw_account_text(inner_label)
                            && outer_acct.get(key).and_then(Value::as_str) == Some(inner_label)
                    }),
                    _ => outer_acct.get(key) == Some(val),
                };
                if !matched {
                    return false;
                }
            }
            saw_field
        }
        Some(_) => false,
    }
}

/// Validates optional nested identity fields (`id`, `sourceId`, `provider`, and
/// raw un-normalized `account`) on `report`, `lastSuccessful`, or
/// `lastSuccessful.report` against the outer usage entry.
fn nested_identity_matches(
    container: &serde_json::Map<String, Value>,
    report_id: &str,
    source_id: &str,
    provider_hint: &Option<String>,
    outer_account: Option<&Value>,
) -> bool {
    if container.get("id").is_some_and(|v| !v.is_null())
        && parse_strict_identifier(container, "id", 160).as_deref() != Some(report_id)
    {
        return false;
    }
    if container.get("sourceId").is_some_and(|v| !v.is_null())
        && parse_strict_identifier(container, "sourceId", 64).as_deref() != Some(source_id)
    {
        return false;
    }
    if container.get("provider").is_some_and(|v| !v.is_null()) {
        let Some(nested_provider) = parse_strict_identifier(container, "provider", 64) else {
            return false;
        };
        if provider_hint.as_deref() != Some(nested_provider.as_str()) {
            return false;
        }
    }
    cached_account_identity_matches(container, outer_account)
}

#[allow(clippy::too_many_arguments)]
fn parse_available_report(
    report_id: &str,
    source_id: &str,
    source_label: &str,
    provider_hint: &Option<String>,
    account_label: Option<String>,
    observed_at: Option<String>,
    fetched_at: Option<String>,
    successful_at: Option<String>,
    r: &serde_json::Map<String, Value>,
    is_stale: bool,
) -> AccountUsageReport {
    let windows = parse_windows(r.get("windows"));
    let balances = parse_balances(r.get("balances"));
    let details = parse_details(r.get("details"));
    let (billing_scope, billing_evidence) = classify_billing(source_id, report_id, &balances);
    AccountUsageReport {
        report_id: report_id.to_owned(),
        source_id: source_id.to_owned(),
        source_label: source_label.to_owned(),
        provider: provider_hint.clone(),
        account_label,
        plan_label: opt_str(r, "planLabel", 128),
        billing_scope,
        billing_evidence,
        observed_at,
        fetched_at,
        successful_at,
        windows,
        balances,
        details,
        is_stale,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReportStatus {
    Available,
    Unavailable,
    Error,
    Missing,
    Invalid,
}

#[allow(clippy::too_many_arguments)]
fn parse_last_successful(
    raw: Option<&Value>,
    report_id: &str,
    source_id: &str,
    source_label: &str,
    provider_hint: &Option<String>,
    account_label: Option<String>,
    successful_at: Option<String>,
    successful_at_invalid: bool,
) -> (Option<Box<AccountUsageReport>>, Option<String>, bool) {
    match raw {
        None | Some(Value::Null) => (None, None, false),
        Some(Value::Object(ls)) => {
            let (ls_fetched, ls_fetched_invalid) = parse_strict_timestamp_field(ls, "fetchedAt");
            let Some(ls_report) = ls.get("report").and_then(Value::as_object) else {
                return (None, None, true);
            };
            let ls_status_ok = matches!(
                ls_report.get("status"),
                Some(Value::String(s)) if s == "available"
            );
            let (ls_retry_at, ls_retry_invalid) =
                parse_strict_timestamp_field(ls_report, "retryAt");
            if !ls_status_ok
                || report_has_contradictory_error_fields(ls_report)
                || ls_retry_at.is_some()
                || ls_retry_invalid
            {
                return (None, None, true);
            }
            let (ls_observed_at, ls_observed_invalid) =
                parse_strict_timestamp_field(ls_report, "observedAt");
            // Preserve BOTH reading-age timestamps independently: keep
            // `lastSuccessful.fetchedAt` in `fetched_at` / `cached_fetched_at`
            // and keep outer `successfulAt` in `successful_at` without letting
            // either overwrite the other (or inherit outer failed `fetchedAt`).
            let parsed_ls = parse_available_report(
                report_id,
                source_id,
                source_label,
                provider_hint,
                account_label,
                ls_observed_at,
                ls_fetched.clone(),
                successful_at,
                ls_report,
                true,
            );
            if ls_fetched_invalid || ls_observed_invalid || successful_at_invalid {
                (None, None, true)
            } else {
                (Some(Box::new(parsed_ls)), ls_fetched, false)
            }
        }
        Some(_) => (None, None, true),
    }
}

/// Unified classifier for explicit `"unavailable"` and `"error"` reports.
///
/// Always rejects malformed diagnostic shapes/discriminants first (denying both
/// retry timestamps and cached balances), then evaluates recognized structured
/// `problem.kind` values, then evaluates separate text fields independently
/// (insufficient scope, sign-in, shared conservative credential-loss fallback,
/// and absent/incompatible CLI or account-change) BEFORE rate-limit deferral or
/// `Stale` cache reuse.
#[allow(clippy::too_many_arguments)]
fn classify_non_available_report(
    status: ReportStatus,
    structured_problem: StructuredProblem<'_>,
    report_error: Option<&str>,
    error_shape_invalid: bool,
    retry_at: Option<String>,
    report_retry_invalid: bool,
    refresh_deferred: bool,
    usable_cached: Option<Box<AccountUsageReport>>,
    usable_cached_fetched_at: Option<String>,
) -> (UsageState, Option<String>) {
    // 0. Malformed problem/error discriminants never reuse balances or retryAt.
    let (problem_kind, problem_detail) = match structured_problem {
        StructuredProblem::Malformed => {
            return (
                UsageState::Unavailable {
                    reason: "Usage report returned malformed diagnostic metadata.".to_owned(),
                },
                None,
            );
        }
        StructuredProblem::Omitted => (None, None),
        StructuredProblem::Valid { kind, detail } => (kind, detail),
    };
    if error_shape_invalid {
        return (
            UsageState::Unavailable {
                reason: "Usage report returned malformed diagnostic metadata.".to_owned(),
            },
            None,
        );
    }

    let default_unavailable_reason = match (status, problem_kind) {
        (ReportStatus::Error, _) => "Usage report refresh failed.",
        (_, Some("no_quota")) => "Provider did not report quota windows or balances.",
        _ => "Usage report is currently unavailable.",
    };

    // 1. Cache-disqualifying recognized structured problem kinds.
    match problem_kind {
        Some("rejected" | "expired" | "unauthenticated" | "unauthorized") => {
            return (
                UsageState::NeedsAuthorization {
                    reason: "Usage authorization expired or rejected; reconnect required."
                        .to_owned(),
                },
                None,
            );
        }
        Some("unsupported") => return (UsageState::Unsupported { reason: None }, None),
        Some("insufficient_scope") => {
            return (
                UsageState::InsufficientScope {
                    detail: "Token lacks billing/profile scope for usage reporting.".to_owned(),
                },
                None,
            );
        }
        Some("account_changed") => {
            return (
                UsageState::Unavailable {
                    reason: "Usage account changed; refresh usage discovery.".to_owned(),
                },
                None,
            );
        }
        _ => {}
    }

    // Evaluate `problem.detail` and `report.error` independently so a transport
    // term or granted-scope phrase in one field cannot interfere with the other.
    let mut fields: Vec<String> = Vec::new();
    if let Some(detail) = problem_detail {
        fields.push(detail.to_ascii_lowercase());
    }
    if let Some(err) = report_error {
        fields.push(err.to_ascii_lowercase());
    }

    // 2. Cache-disqualifying text evidence (prioritized before retry/stale).
    if fields
        .iter()
        .any(|f| usage_detail_indicates_insufficient_scope(f, problem_kind == Some("no_quota")))
    {
        return (
            UsageState::InsufficientScope {
                detail: "Token lacks billing/profile scope for usage reporting.".to_owned(),
            },
            None,
        );
    }
    if fields.iter().any(|f| {
        any_non_transport_sentence(f, |sentence| {
            contains_any_unnegated_ascii_phrase(sentence, USAGE_SIGN_IN_PHRASES)
        })
    }) {
        return (
            UsageState::NeedsAuthorization {
                reason: "Sign in to enable usage reporting.".to_owned(),
            },
            None,
        );
    }
    if fields.iter().any(|f| text_indicates_credential_loss(f)) {
        return (
            UsageState::NeedsAuthorization {
                reason: "Connect credentials to enable usage reporting.".to_owned(),
            },
            None,
        );
    }
    if fields
        .iter()
        .any(|f| usage_detail_forbids_stale_fallback(f))
    {
        return (
            UsageState::Unavailable {
                reason: default_unavailable_reason.to_owned(),
            },
            None,
        );
    }

    // 3. Rate-limit / deferred refresh (eligible for validated cache).
    if retry_at.is_some()
        || report_retry_invalid
        || refresh_deferred
        || fields
            .iter()
            .any(|f| contains_any_ascii_phrase(f, USAGE_RATE_LIMIT_PHRASES))
    {
        let cached_ts = usable_cached.as_ref().and(usable_cached_fetched_at);
        return (
            UsageState::RateLimited {
                retry_at,
                cached: usable_cached,
            },
            cached_ts,
        );
    }

    // 4. Eligible generic failure: surface validated Stale reading if available.
    if let Some(cached) = usable_cached {
        let stale_reason = if status == ReportStatus::Error {
            "Usage refresh failed; showing last known reading."
        } else {
            "Usage report unavailable; showing last known reading."
        };
        return (
            UsageState::Stale {
                report: cached,
                reason: stale_reason.to_owned(),
            },
            usable_cached_fetched_at,
        );
    }

    (
        UsageState::Unavailable {
            reason: default_unavailable_reason.to_owned(),
        },
        None,
    )
}

fn parse_single_entry(raw: &Value) -> Option<PaseoUsageObservation> {
    let obj = raw.as_object()?;
    let report_id = parse_strict_identifier(obj, "id", 160)?;
    let source_id = parse_strict_identifier(obj, "sourceId", 64)?;
    let source_label = opt_str(obj, "sourceLabel", 96).unwrap_or_else(|| source_id.clone());
    let provider_hint = match obj.get("provider") {
        None | Some(Value::Null) => infer_provider_from_source_id(&source_id),
        Some(_) => Some(parse_strict_identifier(obj, "provider", 64)?),
    };
    let outer_account = obj.get("account");
    let account_label = extract_account_label(obj);
    let (fetched_at, fetched_at_invalid) = parse_strict_timestamp_field(obj, "fetchedAt");
    let (successful_at, successful_at_invalid) = parse_strict_timestamp_field(obj, "successfulAt");

    let (refresh_deferred, deferred_retry_at, deferred_invalid) = match obj.get("refreshDeferred") {
        None | Some(Value::Null) => (false, None, false),
        Some(Value::Object(d)) => {
            let (retry_at, retry_invalid) = parse_strict_timestamp_field(d, "retryAt");
            let incomplete = retry_at.is_none();
            (true, retry_at, retry_invalid || incomplete)
        }
        Some(_) => (true, None, true),
    };

    // Validate present `lastSuccessful` and `report` metadata unconditionally
    // before status dispatch so malformed cached blocks, mismatched identities
    // across `report`, `lastSuccessful`, or `lastSuccessful.report`, or invalid
    // retry/observed timestamps never slip into `UsageState::Fresh`,
    // `UsageState::RateLimited`, `UsageState::NeedsAuthorization`, or
    // `UsageState::Stale`.
    let last_successful_obj = obj.get("lastSuccessful").and_then(Value::as_object);
    let last_successful_report_obj = last_successful_obj
        .and_then(|ls| ls.get("report"))
        .and_then(Value::as_object);
    let (last_successful, last_successful_fetched_at, last_successful_invalid) =
        parse_last_successful(
            obj.get("lastSuccessful"),
            &report_id,
            &source_id,
            &source_label,
            &provider_hint,
            account_label.clone(),
            successful_at.clone(),
            successful_at_invalid,
        );

    let (report_obj, report_shape_invalid) = match obj.get("report") {
        None | Some(Value::Null) => (None, false),
        Some(Value::Object(r)) => (Some(r), false),
        Some(_) => (None, true),
    };
    let nested_identity_invalid = [report_obj, last_successful_obj, last_successful_report_obj]
        .into_iter()
        .flatten()
        .any(|container| {
            !nested_identity_matches(
                container,
                &report_id,
                &source_id,
                &provider_hint,
                outer_account,
            )
        });
    let (status, status_invalid) = match report_obj {
        None => (ReportStatus::Missing, false),
        Some(r) => match r.get("status") {
            None => (ReportStatus::Missing, true),
            Some(Value::String(s)) => match s.as_str() {
                "available" => (ReportStatus::Available, false),
                "unavailable" => (ReportStatus::Unavailable, false),
                "error" => (ReportStatus::Error, false),
                _ => (ReportStatus::Invalid, true),
            },
            Some(_) => (ReportStatus::Invalid, true),
        },
    };
    let structured_problem = report_obj
        .map(parse_structured_problem)
        .unwrap_or(StructuredProblem::Omitted);
    let problem_invalid = matches!(structured_problem, StructuredProblem::Malformed);
    let (report_error, error_shape_invalid) = match report_obj.and_then(|r| r.get("error")) {
        None => (None, false),
        Some(Value::Null) => (None, status == ReportStatus::Error),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                (None, status == ReportStatus::Error)
            } else {
                (Some(trimmed), false)
            }
        }
        Some(_) => (None, true),
    };
    let (report_observed_at, report_observed_invalid) = report_obj
        .map(|r| parse_strict_timestamp_field(r, "observedAt"))
        .unwrap_or((None, false));
    let (report_retry_at, report_retry_invalid) = report_obj
        .map(|r| parse_strict_timestamp_field(r, "retryAt"))
        .unwrap_or((None, false));

    // Shared metadata-validity guard applied uniformly before surfacing
    // `UsageState::Fresh` or attaching cached balances (`Stale` / `RateLimited`).
    let entry_metadata_invalid = fetched_at_invalid
        || report_observed_invalid
        || successful_at_invalid
        || report_retry_invalid
        || last_successful_invalid
        || deferred_invalid;
    let mut reading_timestamp_invalid = entry_metadata_invalid
        || report_shape_invalid
        || nested_identity_invalid
        || status_invalid
        || problem_invalid
        || error_shape_invalid;
    let (usable_cached, usable_cached_fetched_at) = if reading_timestamp_invalid
        || !matches!(status, ReportStatus::Unavailable | ReportStatus::Error)
    {
        (None, None)
    } else {
        (last_successful, last_successful_fetched_at)
    };
    let mut cached_fetched_at = None;
    let state = if nested_identity_invalid {
        UsageState::Unavailable {
            reason: "Usage report returned conflicting or malformed identity metadata.".to_owned(),
        }
    } else {
        match status {
            ReportStatus::Available => {
                let r = report_obj?;
                if report_has_contradictory_error_fields(r) {
                    reading_timestamp_invalid = true;
                    UsageState::Unavailable {
                        reason: "Usage report returned contradictory available/error fields."
                            .to_owned(),
                    }
                } else {
                    let has_deferral =
                        refresh_deferred || report_retry_at.is_some() || report_retry_invalid;
                    let effective_retry_at = report_retry_at.or(deferred_retry_at);
                    let report = parse_available_report(
                        &report_id,
                        &source_id,
                        &source_label,
                        &provider_hint,
                        account_label,
                        report_observed_at,
                        fetched_at.clone(),
                        successful_at,
                        r,
                        has_deferral,
                    );
                    if entry_metadata_invalid {
                        if has_deferral {
                            UsageState::RateLimited {
                                retry_at: effective_retry_at,
                                cached: None,
                            }
                        } else {
                            UsageState::Unavailable {
                                reason:
                                    "Usage report returned malformed timestamp or cached metadata."
                                        .to_owned(),
                            }
                        }
                    } else if has_deferral {
                        UsageState::RateLimited {
                            retry_at: effective_retry_at,
                            cached: Some(Box::new(report)),
                        }
                    } else {
                        UsageState::Fresh(Box::new(report))
                    }
                }
            }
            ReportStatus::Unavailable | ReportStatus::Error => {
                let (classified_state, classified_cached_ts) = classify_non_available_report(
                    status,
                    structured_problem,
                    report_error,
                    error_shape_invalid,
                    report_retry_at.or(deferred_retry_at),
                    report_retry_invalid,
                    refresh_deferred,
                    usable_cached,
                    usable_cached_fetched_at,
                );
                cached_fetched_at = classified_cached_ts;
                classified_state
            }
            ReportStatus::Missing => UsageState::Unavailable {
                reason: "Usage report is missing a valid status.".to_owned(),
            },
            ReportStatus::Invalid => UsageState::Unavailable {
                reason: "Usage report returned an unrecognized status.".to_owned(),
            },
        }
    };

    Some(PaseoUsageObservation {
        report_id,
        source_id,
        source_label,
        provider_hint,
        fetched_at,
        cached_fetched_at,
        reading_timestamp_invalid,
        state,
    })
}

/// Parses a `paseo usage ls --json` JSON payload into normalized usage observations.
///
/// Expects raw JSON decoded via strict duplicate-key rejection (e.g.
/// [`crate::paseo::PaseoCliClient::usage_reports`]). Rejects malformed or
/// ambiguous top-level containers and duplicate normalized report IDs with
/// [`AdapterError::Malformed`], while isolating unidentifiable individual
/// entries so one broken source never hides valid sibling reports.
pub fn parse_paseo_usage_json(raw: Value) -> AdapterResult<Vec<PaseoUsageObservation>> {
    let items = match raw {
        Value::Array(arr) => arr,
        Value::Object(mut map) => {
            let reports = map.remove("reports").filter(|v| !v.is_null());
            let usage = map.remove("usage").filter(|v| !v.is_null());
            match (reports, usage) {
                (Some(Value::Array(arr)), None) | (None, Some(Value::Array(arr))) => arr,
                (Some(_), Some(_)) => {
                    return Err(AdapterError::malformed(
                        "invalid paseo usage output: ambiguous object with both reports and usage",
                    ));
                }
                _ => {
                    return Err(AdapterError::malformed(
                        "invalid paseo usage output: expected JSON array or reports/usage array",
                    ));
                }
            }
        }
        _ => {
            return Err(AdapterError::malformed(
                "invalid paseo usage output: expected JSON array or wrapper object",
            ));
        }
    };

    let mut seen_report_ids: BTreeSet<String> = BTreeSet::new();
    let mut out = Vec::new();
    for item in &items {
        if let Some(obj) = item.as_object() {
            if let Some(normalized_id) = duplicate_report_id_key(obj) {
                if !seen_report_ids.insert(normalized_id) {
                    return Err(AdapterError::malformed(
                        "invalid paseo usage output: duplicate report ID",
                    ));
                }
            }
        }
        if out.len() < 128 {
            if let Some(obs) = parse_single_entry(item) {
                out.push(obs);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_available_maple_openrouter_and_codex_reports_preserving_missing_fields() {
        let raw = json!([
            {
                "id": "maple:acct-123",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "fetchedAt": "2026-12-29T23:21:42Z",
                "successfulAt": "2026-12-29T23:21:42Z",
                "report": {
                    "status": "available",
                    "planLabel": "Max",
                    "observedAt": "2026-12-29T23:21:42Z",
                    "windows": [{
                        "id": "monthly",
                        "label": "Monthly",
                        "usedPct": 0.0,
                        "remainingPct": 100.0,
                        "summary": true,
                        "tone": "ok"
                    }],
                    "balances": [{
                        "id": "plan_credits",
                        "label": "Plan credits",
                        "unit": "credits",
                        "used": 1,
                        "remaining": 199999,
                        "limit": 200000
                    }]
                }
            },
            {
                "id": "openrouter-key:paseo",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "report": {
                    "status": "available",
                    "planLabel": "$250.00 monthly limit",
                    "windows": [],
                    "balances": [{
                        "id": "limit",
                        "label": "Monthly limit",
                        "unit": "usd",
                        "used": 37.21,
                        "remaining": 212.79,
                        "limit": 250
                    }]
                }
            },
            {
                "id": "codex:5ce69ee3",
                "sourceId": "codex",
                "sourceLabel": "Codex",
                "report": {
                    "status": "available",
                    "planLabel": "pro",
                    "windows": [{ "id": "weekly", "label": "Weekly", "usedPct": 14 }],
                    "balances": [{ "id": "credits", "label": "Credits", "unit": "credits", "remaining": 0 }]
                }
            }
        ]);

        let parsed = parse_paseo_usage_json(raw).expect("valid usage snapshot should parse");
        assert_eq!(parsed.len(), 3);

        assert_eq!(parsed[0].provider_hint.as_deref(), Some("maple"));
        let UsageState::Fresh(ref maple) = parsed[0].state else {
            panic!("expected Fresh maple");
        };
        assert_eq!(maple.billing_scope, BillingScope::Subscription);
        assert_eq!(
            maple.billing_evidence,
            BillingEvidence::VerifiedProviderIdentity {
                provider_account_id: "acct-123".into()
            }
        );
        assert_eq!(maple.balances[0].remaining, Some(199999.0));

        let UsageState::Fresh(ref openrouter) = parsed[1].state else {
            panic!("expected Fresh openrouter");
        };
        assert_eq!(openrouter.billing_scope, BillingScope::ApiKeyLimit);
        assert_eq!(openrouter.billing_evidence, BillingEvidence::KeyScoped);

        let UsageState::Fresh(ref codex) = parsed[2].state else {
            panic!("expected Fresh codex");
        };
        // Omitted fields remain None — never coerced to zero.
        assert_eq!(codex.windows[0].remaining_pct, None);
        assert_eq!(codex.balances[0].used, None);
        assert_eq!(codex.balances[0].limit, None);
    }

    #[test]
    fn classifies_rejected_insufficient_scope_rate_limit_and_isolates_malformed_entries() {
        let raw = json!([
            "not-an-object",
            { "id": "missing-source" },
            {
                "id": "buzz-hosted-claude:work-1",
                "sourceId": "buzz-hosted-claude",
                "sourceLabel": "Hosted Claude",
                "report": {
                    "status": "unavailable",
                    "problem": { "kind": "no_quota", "detail": "403 · Reconnect with user:profile for quota." }
                }
            },
            {
                "id": "openrouter-key:paseo",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "report": {
                    "status": "unavailable",
                    "problem": { "kind": "rejected", "status": 401 }
                }
            },
            {
                "id": "claude:acct-9",
                "sourceId": "claude",
                "sourceLabel": "Claude",
                "report": {
                    "status": "error",
                    "error": "429 · Quota rate limited. Wait for retry.",
                    "retryAt": "2026-12-29T23:30:00Z"
                }
            }
        ]);

        let parsed = parse_paseo_usage_json(raw).expect("valid usage snapshot should parse");
        assert_eq!(parsed.len(), 3);
        assert!(matches!(
            parsed[0].state,
            UsageState::InsufficientScope { .. }
        ));
        assert!(matches!(
            parsed[1].state,
            UsageState::NeedsAuthorization { .. }
        ));
        assert!(matches!(
            parsed[2].state,
            UsageState::RateLimited {
                retry_at: Some(_),
                cached: None
            }
        ));
    }

    #[test]
    fn parses_paseo_021_account_object_last_successful_and_refresh_deferred() {
        let raw = json!([
            {
                "id": "maple:acct_7",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "account": { "label": "Personal" },
                "fetchedAt": "2026-12-29T23:40:00Z",
                "successfulAt": "2026-12-29T23:00:00Z",
                "refreshDeferred": {
                    "reason": "429 · Maple usage API rate limited.",
                    "retryAt": "2026-12-29T23:45:00Z"
                },
                "report": {
                    "status": "available",
                    "planLabel": "Max",
                    "observedAt": "2026-12-29T23:00:00Z",
                    "windows": [],
                    "balances": [
                        { "id": "plan_credits", "label": "Plan credits", "unit": "credits", "remaining": 199000, "limit": 200000 }
                    ]
                }
            },
            {
                "id": "openrouter-key:paseo",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "account": { "label": "API key" },
                "fetchedAt": "2026-12-29T23:41:00Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-29T23:00:00Z",
                    "report": {
                        "status": "available",
                        "planLabel": "$100 limit",
                        "windows": [],
                        "balances": [
                            { "id": "credits", "label": "Account credits", "unit": "usd", "remaining": 6.25, "limit": 200.0 }
                        ]
                    }
                },
                "report": {
                    "status": "error",
                    "error": "OpenRouter usage service is temporarily unavailable (HTTP 503)."
                }
            },
            {
                "id": "maple:signed-out",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "report": {
                    "status": "unavailable",
                    "problem": {
                        "kind": "no_quota",
                        "detail": "Maple is not signed in. Sign in via Order Up Providers."
                    }
                }
            }
        ]);

        let parsed = parse_paseo_usage_json(raw).expect("valid usage snapshot should parse");
        assert_eq!(parsed.len(), 3);
        let UsageState::RateLimited {
            retry_at: Some(retry),
            cached: Some(cached_maple),
        } = &parsed[0].state
        else {
            panic!(
                "expected RateLimited with cached Maple report: {:?}",
                parsed[0].state
            );
        };
        assert_eq!(retry, "2026-12-29T23:45:00Z");
        assert_eq!(cached_maple.account_label.as_deref(), Some("Personal"));
        assert!(cached_maple.is_stale);

        let UsageState::Stale {
            report: cached_or, ..
        } = &parsed[1].state
        else {
            panic!(
                "expected Stale with cached OpenRouter report: {:?}",
                parsed[1].state
            );
        };
        assert_eq!(cached_or.balances[0].remaining, Some(6.25));
        assert!(cached_or.is_stale);

        assert!(matches!(
            parsed[2].state,
            UsageState::NeedsAuthorization { .. }
        ));
    }

    #[test]
    fn last_successful_preserves_independent_timestamps_without_outer_fallback() {
        let raw = json!([
            {
                "id": "maple:acct-old",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "fetchedAt": "2026-12-29T23:55:00Z",
                "lastSuccessful": {
                    "report": {
                        "status": "available",
                        "planLabel": "Max",
                        "observedAt": "2026-12-29T22:00:00Z",
                        "windows": [],
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "credits", "remaining": 500 }]
                    }
                },
                "report": {
                    "status": "error",
                    "error": "upstream timeout"
                }
            },
            {
                "id": "maple:cached-conflict",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "fetchedAt": "2026-12-30T12:10:00Z",
                "successfulAt": "2026-12-30T11:50:00Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T12:05:00Z",
                    "report": {
                        "status": "available",
                        "observedAt": null,
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "credits", "remaining": 50.0 }]
                    }
                },
                "report": {
                    "status": "error",
                    "error": "upstream timeout"
                }
            }
        ]);
        let parsed =
            parse_paseo_usage_json(raw).expect("valid error snapshots with cached reports");
        assert_eq!(parsed.len(), 2);

        // 1. Missing lastSuccessful.fetchedAt never inherits outer failed fetchedAt.
        assert!(!parsed[0].reading_timestamp_invalid);
        assert_eq!(
            parsed[0].fetched_at.as_deref(),
            Some("2026-12-29T23:55:00Z")
        );
        assert_eq!(parsed[0].cached_fetched_at, None);
        let UsageState::Stale { ref report, .. } = parsed[0].state else {
            panic!("expected Stale report, got {:?}", parsed[0].state);
        };
        assert_eq!(report.observed_at.as_deref(), Some("2026-12-29T22:00:00Z"));
        assert_eq!(report.fetched_at, None);
        assert_eq!(report.successful_at, None);

        // 2. Present lastSuccessful.fetchedAt never overwrites outer successfulAt.
        assert!(!parsed[1].reading_timestamp_invalid);
        assert_eq!(
            parsed[1].fetched_at.as_deref(),
            Some("2026-12-30T12:10:00Z")
        );
        assert_eq!(
            parsed[1].cached_fetched_at.as_deref(),
            Some("2026-12-30T12:05:00Z")
        );
        let UsageState::Stale {
            report: ref cached_conflict,
            ..
        } = parsed[1].state
        else {
            panic!("expected Stale cached report, got {:?}", parsed[1].state);
        };
        assert_eq!(cached_conflict.observed_at, None);
        assert_eq!(
            cached_conflict.fetched_at.as_deref(),
            Some("2026-12-30T12:05:00Z")
        );
        assert_eq!(
            cached_conflict.successful_at.as_deref(),
            Some("2026-12-30T11:50:00Z")
        );
    }

    #[test]
    fn strict_timestamp_and_contradiction_guards_never_surface_fresh_or_unverified_cache() {
        let raw = json!([
            {
                "id": "openrouter-key:non-string",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": "available", "observedAt": 1735560005 }
            },
            {
                "id": "openrouter-key:blank",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": "available", "observedAt": "   " }
            },
            {
                "id": "openrouter-key:padded",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": "available", "observedAt": " 2026-12-30T12:00:05Z " }
            },
            {
                "id": "openrouter-key:bad-successful",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "successfulAt": { "unix": 1735560005 },
                "report": { "status": "available", "observedAt": "2026-12-30T12:00:05Z" }
            },
            {
                "id": "openrouter-key:bad-sep-observed",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": "available", "observedAt": "2026-12-30X12:00:05Z" }
            },
            {
                "id": "openrouter-key:bad-comma-observed",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": "available", "observedAt": "2026-12-30T12:00:05,500Z" }
            },
            {
                "id": "openrouter-key:bad-sep-fetched",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30X12:00:05Z",
                "report": { "status": "available", "observedAt": "2026-12-30T12:00:05Z" }
            },
            {
                "id": "openrouter-key:contradictory-error",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:05Z",
                    "error": "401 unauthorized"
                }
            },
            {
                "id": "openrouter-key:contradictory-problem",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:05Z",
                    "problem": { "kind": "rejected" }
                }
            },
            {
                "id": "openrouter-key:cached-bad-observed",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "report": {
                        "status": "available",
                        "observedAt": ["2026-12-30T12:00:05Z"]
                    }
                },
                "report": { "status": "error", "error": "upstream timeout" }
            },
            {
                "id": "openrouter-key:cached-non-available-status",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": { "status": "error", "error": "failed" }
                },
                "report": { "status": "error", "error": "upstream timeout" }
            },
            {
                "id": "openrouter-key:cached-non-object",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": "bad",
                "report": { "status": "error", "error": "upstream timeout" }
            },
            {
                "id": "openrouter-key:cached-missing-status",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": { "status": "error", "error": "upstream timeout" }
            },
            {
                "id": "openrouter-key:cached-null-status",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": null,
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": { "status": "error", "error": "upstream timeout" }
            },
            {
                "id": "openrouter-key:avail-bad-last-successful",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": "bad",
                "report": { "status": "available", "observedAt": "2026-12-30T12:00:05Z" }
            },
            {
                "id": "openrouter-key:avail-cached-missing-status",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": { "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }] }
                },
                "report": { "status": "available", "observedAt": "2026-12-30T12:00:05Z" }
            },
            {
                "id": "openrouter-key:cached-padded-status-on-error",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": " available ",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": { "status": "error", "error": "upstream timeout" }
            },
            {
                "id": "openrouter-key:cached-newline-status-on-fresh",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": "available\n",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": { "status": "available", "observedAt": "2026-12-30T12:00:05Z" }
            },
            {
                "id": "openrouter-key:outer-padded-available",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": " available ", "observedAt": "2026-12-30T12:00:05Z" }
            },
            {
                "id": "openrouter-key:outer-newline-error",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": "available",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": { "status": "error\n", "error": "upstream timeout" }
            },
            {
                "id": "openrouter-key:error-bad-observed-with-valid-cache",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": "available",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": {
                    "status": "error",
                    "observedAt": "2026-12-30X12:00:05Z",
                    "error": "upstream timeout"
                }
            },
            {
                "id": "openrouter-key:non-object-report",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": "available"
            },
            {
                "id": "openrouter-key:non-string-status",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": 123, "error": "not signed in" }
            },
            {
                "id": "openrouter-key:null-status",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": null, "error": "not signed in" }
            },
            {
                "id": "openrouter-key:avail-bad-retry",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:05Z",
                    "retryAt": 123
                }
            },
            {
                "id": "openrouter-key:rate-limited-cached-missing-status",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": { "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }] }
                },
                "report": {
                    "status": "error",
                    "error": "429 rate limited"
                }
            },
            {
                "id": "openrouter-key:error-bad-retry-with-valid-cache",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": "available",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": {
                    "status": "error",
                    "error": "upstream throttle",
                    "retryAt": "2026-12-30X12:15:00Z"
                }
            },
            {
                "id": "openrouter-key:rate-limited-bad-observed-with-valid-cache",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": "available",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": {
                    "status": "error",
                    "observedAt": "2026-12-30X12:00:05Z",
                    "error": "429 rate limited"
                }
            },
            {
                "id": "openrouter-key:unavail-bad-observed",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "unavailable",
                    "observedAt": "2026-12-30X12:00:05Z",
                    "problem": { "kind": "rejected" }
                }
            },
            {
                "id": "openrouter-key:valid-rate-limited-with-cache",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": "available",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": {
                    "status": "error",
                    "error": "429 rate limited",
                    "retryAt": "2026-12-30T12:15:00Z"
                }
            },
            {
                "id": "openrouter-key:legit-missing-observed",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": "available", "observedAt": null }
            },
            {
                "id": "openrouter-key:valid-lower-t-with-valid-cached",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30t12:00:05z",
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": { "status": "available", "observedAt": "2026-12-30T11:55:00Z" }
                },
                "report": { "status": "available", "observedAt": "2026-12-30t12:00:05.250-05:00" }
            }
        ]);

        let parsed = parse_paseo_usage_json(raw).expect("array of unique IDs should parse");
        assert_eq!(parsed.len(), 32);
        for (idx, label) in [
            (0, "non-string observedAt"),
            (1, "blank observedAt"),
            (2, "whitespace-padded observedAt"),
            (3, "non-string successfulAt"),
            (4, "non-T/t separator X in observedAt"),
            (5, "comma fractional separator in observedAt"),
            (6, "non-T/t separator X in fetchedAt"),
            (7, "available with non-null error"),
            (8, "available with non-null problem"),
            (9, "cached non-string observedAt"),
            (10, "cached non-available report status"),
            (11, "non-object lastSuccessful"),
            (12, "cached missing report status"),
            (13, "cached null report status"),
            (14, "available with malformed lastSuccessful"),
            (15, "available with cached missing status"),
            (16, "cached padded status on error"),
            (17, "cached newline status on fresh"),
            (18, "outer padded available status"),
            (19, "outer newline error status"),
            (20, "error with malformed observedAt and valid cache"),
            (21, "non-object report"),
            (22, "non-string report status"),
            (23, "explicit null report status"),
        ] {
            assert!(
                parsed[idx].reading_timestamp_invalid,
                "expected reading_timestamp_invalid=true for {label}"
            );
            assert!(
                matches!(parsed[idx].state, UsageState::Unavailable { .. }),
                "expected Unavailable (never Fresh or unverified Stale) for {label}, got {:?}",
                parsed[idx].state
            );
            assert_eq!(parsed[idx].cached_fetched_at, None);
        }

        // Malformed retryAt/observedAt or unverified cached status on rate-limited
        // rows must stay RateLimited with cached: None and reading_timestamp_invalid=true.
        for (idx, label) in [
            (24, "available with non-string retryAt"),
            (25, "rate-limited with cached missing status"),
            (26, "error with malformed retryAt and valid cache"),
            (
                27,
                "rate-limited error with malformed observedAt and valid cache",
            ),
        ] {
            assert!(
                parsed[idx].reading_timestamp_invalid,
                "expected reading_timestamp_invalid=true for {label}"
            );
            assert!(
                matches!(
                    parsed[idx].state,
                    UsageState::RateLimited {
                        retry_at: None,
                        cached: None
                    }
                ),
                "expected uncached RateLimited for {label}, got {:?}",
                parsed[idx].state
            );
            assert_eq!(parsed[idx].cached_fetched_at, None);
        }

        // Malformed observedAt on an unavailable row still flags reading_timestamp_invalid.
        assert!(parsed[28].reading_timestamp_invalid);
        assert!(matches!(
            parsed[28].state,
            UsageState::NeedsAuthorization { .. }
        ));

        // Positive controls: valid rate-limited error preserves cache + cached_fetched_at,
        // legitimately null observedAt and valid lowercase t/z + valid lastSuccessful stay Fresh.
        assert!(!parsed[29].reading_timestamp_invalid);
        assert_eq!(
            parsed[29].cached_fetched_at.as_deref(),
            Some("2026-12-30T11:55:00Z")
        );
        assert!(matches!(
            parsed[29].state,
            UsageState::RateLimited {
                retry_at: Some(_),
                cached: Some(_)
            }
        ));
        assert!(!parsed[30].reading_timestamp_invalid);
        assert!(matches!(parsed[30].state, UsageState::Fresh(_)));
        assert!(!parsed[31].reading_timestamp_invalid);
        match &parsed[31].state {
            UsageState::Fresh(report) => {
                assert_eq!(
                    report.observed_at.as_deref(),
                    Some("2026-12-30t12:00:05.250-05:00")
                );
                assert_eq!(report.fetched_at.as_deref(), Some("2026-12-30t12:00:05z"));
            }
            other => panic!("expected Fresh for valid-lower-t-with-valid-cached, got {other:?}"),
        }
    }

    #[test]
    fn refresh_deferred_incomplete_or_malformed_drops_cache_and_never_becomes_fresh() {
        for (label, deferred_value) in [
            ("missing retryAt", json!({})),
            ("null retryAt", json!({ "retryAt": null })),
            ("empty retryAt", json!({ "retryAt": "" })),
            ("blank retryAt", json!({ "retryAt": "   " })),
            ("numeric retryAt", json!({ "retryAt": 1735560000 })),
            (
                "malformed separator retryAt",
                json!({ "retryAt": "2026-12-30X12:15:00Z" }),
            ),
            ("non-object refreshDeferred bool", json!(true)),
            ("non-object refreshDeferred string", json!("soon")),
        ] {
            // 1. `available` row with incomplete/malformed `refreshDeferred` must stay
            // `RateLimited` with no inferred `retry_at` and no cached balances.
            let avail_raw = json!([{
                "id": "openrouter-key:deferred-bad-avail",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "refreshDeferred": deferred_value.clone(),
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:05Z",
                    "balances": [{ "id": "credits", "label": "Remaining", "unit": "usd", "remaining": 50.0 }]
                }
            }]);
            let parsed_avail = parse_paseo_usage_json(avail_raw).expect("single deferred entry");
            assert_eq!(parsed_avail.len(), 1, "expected 1 observation for {label}");
            assert!(
                parsed_avail[0].reading_timestamp_invalid,
                "expected reading_timestamp_invalid on available row for {label}"
            );
            assert_eq!(parsed_avail[0].cached_fetched_at, None);
            assert!(
                matches!(
                    parsed_avail[0].state,
                    UsageState::RateLimited {
                        retry_at: None,
                        cached: None
                    }
                ),
                "expected uncached RateLimited on available row for {label}, got {:?}",
                parsed_avail[0].state
            );

            // 2. `error` + valid `lastSuccessful` with incomplete/malformed `refreshDeferred`
            // must likewise suppress cached balances and `cached_fetched_at`.
            let err_raw = json!([{
                "id": "openrouter-key:deferred-bad-err",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "refreshDeferred": deferred_value.clone(),
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": "available",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "balances": [{ "id": "credits", "label": "Remaining", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": {
                    "status": "error",
                    "error": "upstream timeout"
                }
            }]);
            let parsed_err = parse_paseo_usage_json(err_raw).expect("single deferred error entry");
            assert_eq!(parsed_err.len(), 1);
            assert!(
                parsed_err[0].reading_timestamp_invalid,
                "expected reading_timestamp_invalid on error row for {label}"
            );
            assert_eq!(parsed_err[0].cached_fetched_at, None);
            assert!(
                matches!(
                    parsed_err[0].state,
                    UsageState::RateLimited {
                        retry_at: None,
                        cached: None
                    }
                ),
                "expected uncached RateLimited on error row for {label}, got {:?}",
                parsed_err[0].state
            );

            // 3. Separately valid `report.retryAt` is preserved even when `refreshDeferred`
            // is incomplete/malformed, while unverified cached balances stay suppressed.
            let err_with_valid_retry = json!([{
                "id": "openrouter-key:deferred-bad-valid-report-retry",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "refreshDeferred": deferred_value,
                "lastSuccessful": {
                    "fetchedAt": "2026-12-30T11:55:00Z",
                    "report": {
                        "status": "available",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "balances": [{ "id": "credits", "label": "Remaining", "unit": "usd", "remaining": 50.0 }]
                    }
                },
                "report": {
                    "status": "error",
                    "error": "429 rate limited",
                    "retryAt": "2026-12-30T12:20:00Z"
                }
            }]);
            let parsed_retry = parse_paseo_usage_json(err_with_valid_retry)
                .expect("error with valid report.retryAt and bad refreshDeferred");
            assert!(parsed_retry[0].reading_timestamp_invalid);
            assert_eq!(parsed_retry[0].cached_fetched_at, None);
            match &parsed_retry[0].state {
                UsageState::RateLimited {
                    retry_at: Some(retry),
                    cached: None,
                } => assert_eq!(retry, "2026-12-30T12:20:00Z"),
                other => panic!(
                    "expected RateLimited preserving valid report.retryAt without cache for {label}, got {other:?}"
                ),
            }
        }

        // Valid control: valid `refreshDeferred.retryAt` on `error` + valid `lastSuccessful`
        // preserves visibly stale cached balances and `cached_fetched_at`.
        let valid_err_deferred = json!([{
            "id": "openrouter-key:deferred-valid-err",
            "sourceId": "openrouter-key",
            "sourceLabel": "OpenRouter",
            "fetchedAt": "2026-12-30T12:00:05Z",
            "refreshDeferred": { "retryAt": "2026-12-30T12:15:00Z" },
            "lastSuccessful": {
                "fetchedAt": "2026-12-30T11:55:00Z",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T11:55:00Z",
                    "balances": [{ "id": "credits", "label": "Remaining", "unit": "usd", "remaining": 50.0 }]
                }
            },
            "report": {
                "status": "error",
                "error": "upstream timeout"
            }
        }]);
        let parsed_valid =
            parse_paseo_usage_json(valid_err_deferred).expect("valid deferred error entry");
        assert!(!parsed_valid[0].reading_timestamp_invalid);
        assert_eq!(
            parsed_valid[0].cached_fetched_at.as_deref(),
            Some("2026-12-30T11:55:00Z")
        );
        match &parsed_valid[0].state {
            UsageState::RateLimited {
                retry_at: Some(retry),
                cached: Some(report),
            } => {
                assert_eq!(retry, "2026-12-30T12:15:00Z");
                assert!(report.is_stale);
            }
            other => panic!("expected RateLimited with valid stale cache, got {other:?}"),
        }

        // Valid `refreshDeferred.retryAt` paired with malformed `observedAt` preserves the
        // valid deferral `retry_at` while dropping the unverified cached report.
        let bad_both = json!([{
            "id": "openrouter-key:deferred-bad-obs",
            "sourceId": "openrouter-key",
            "sourceLabel": "OpenRouter",
            "fetchedAt": "2026-12-30T12:00:05Z",
            "refreshDeferred": { "retryAt": "2026-12-30T12:15:00Z" },
            "report": {
                "status": "available",
                "observedAt": "2026-12-30X12:00:05Z"
            }
        }]);
        let parsed = parse_paseo_usage_json(bad_both).expect("single deferred entry");
        assert!(parsed[0].reading_timestamp_invalid);
        assert_eq!(parsed[0].cached_fetched_at, None);
        match &parsed[0].state {
            UsageState::RateLimited {
                retry_at: Some(retry),
                cached: None,
            } => assert_eq!(retry, "2026-12-30T12:15:00Z"),
            other => panic!("expected uncached RateLimited with valid retry_at, got {other:?}"),
        }
    }

    #[test]
    fn isolates_blank_control_whitespace_overlong_ids_without_shadowing_valid_siblings() {
        let overlong_id = "x".repeat(161);
        let overlong_source = "m".repeat(65);
        let raw = json!([
            { "id": "", "sourceId": "openrouter-key", "report": { "status": "available" } },
            { "id": "   ", "sourceId": "openrouter-key", "report": { "status": "available" } },
            { "id": "maple:spoof-source-nul", "sourceId": "maple\u{0000}", "report": { "status": "available" } },
            { "id": "maple:spoof-id-nul\u{0000}", "sourceId": "maple", "report": { "status": "available" } },
            { "id": " maple:padded-id ", "sourceId": "maple", "report": { "status": "available" } },
            { "id": "maple:padded-source", "sourceId": " maple ", "report": { "status": "available" } },
            { "id": "maple with space", "sourceId": "maple", "report": { "status": "available" } },
            { "id": overlong_id, "sourceId": "maple", "report": { "status": "available" } },
            { "id": "maple:overlong-source", "sourceId": overlong_source, "report": { "status": "available" } },
            { "id": "openrouter-key:blank-source", "sourceId": "   ", "report": { "status": "available" } },
            { "id": "openrouter-key:blank-provider", "sourceId": "openrouter-key", "provider": "   ", "report": { "status": "available" } },
            { "id": "openrouter-key:nul-provider", "sourceId": "openrouter-key", "provider": "maple\u{0000}", "report": { "status": "available" } },
            { "id": "openrouter-key:num-provider", "sourceId": "openrouter-key", "provider": 42, "report": { "status": "available" } },
            {
                "id": "maple:valid-sibling",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": { "status": "available", "observedAt": "2026-12-30T12:00:05Z" }
            }
        ]);
        let parsed = parse_paseo_usage_json(raw).expect("valid sibling survives isolated entries");
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].report_id, "maple:valid-sibling");
        assert_eq!(parsed[0].source_id, "maple");
        assert_eq!(parsed[0].provider_hint.as_deref(), Some("maple"));
        assert!(matches!(parsed[0].state, UsageState::Fresh(_)));
    }

    #[test]
    fn shared_non_available_classifier_redacts_secrets_and_enforces_cache_boundaries() {
        const SENTINEL: &str = "opaque-usage-secret-8d2b";
        const CACHE_TS: &str = "2026-12-30T11:55:00Z";
        const RETRY_TS: &str = "2026-12-30T12:15:00Z";

        #[derive(Clone, Copy, Debug)]
        enum Expected {
            NeedsAuth,
            Unsupported,
            InsufficientScope,
            Unavailable,
            Stale,
            RateLimitedCached,
        }

        let valid_cache = json!({
            "fetchedAt": CACHE_TS,
            "report": {
                "status": "available",
                "observedAt": CACHE_TS,
                "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 25.0 }]
            }
        });

        // Shared matrix exercised across BOTH `unavailable` (with problem) AND
        // `error` (with error text), both without and with `retryAt`, always
        // carrying a validated `lastSuccessful` cache and opaque sentinel.
        let matrix: &[(&str, Option<&str>, &str, Expected, Expected)] = &[
            // (label, problem_kind, detail, expected_without_retry, expected_with_retry)
            (
                "structured rejected",
                Some("rejected"),
                "401 invalid token",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "structured unsupported",
                Some("unsupported"),
                "not supported",
                Expected::Unsupported,
                Expected::Unsupported,
            ),
            (
                "structured insufficient_scope",
                Some("insufficient_scope"),
                "scope blocked",
                Expected::InsufficientScope,
                Expected::InsufficientScope,
            ),
            (
                "structured account_changed",
                Some("account_changed"),
                "account switched",
                Expected::Unavailable,
                Expected::Unavailable,
            ),
            (
                "real openrouter missing key",
                Some("no_quota"),
                "No OpenRouter API key stored. Connect OpenRouter in Order Up Providers.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "generic missing api key",
                Some("no_quota"),
                "no api key stored",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "openrouter short missing key",
                Some("no_quota"),
                "no openrouter key stored",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "explicit missing api key",
                Some("no_quota"),
                "Missing API key",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "unknown kind with oauth token expired",
                Some("upstream_outage"),
                "OAuth token expired",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "unknown kind with generic failure stays cache-eligible",
                Some("upstream_outage"),
                "HTTP 503 upstream unavailable",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "transport proxy 407 failure stays cache-eligible",
                Some("no_quota"),
                "HTTP 407 Proxy Authentication Failed",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "transport ssh invalid credentials stays cache-eligible",
                Some("upstream_outage"),
                "SSH auth failed: invalid credentials",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "transport tls client auth stays cache-eligible",
                None,
                "TLS client authentication failed: invalid credentials",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "transport tls certificate expired stays cache-eligible",
                None,
                "x509: TLS certificate expired",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "real maple signed out",
                Some("no_quota"),
                "Maple is not signed in. Sign in via Order Up Providers or run paseo-maple-login.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "please sign in",
                None,
                "please sign in",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "missing billing scope",
                Some("no_quota"),
                "Missing billing scope",
                Expected::InsufficientScope,
                Expected::InsufficientScope,
            ),
            (
                "missing profile scope",
                Some("no_quota"),
                "Missing profile scope",
                Expected::InsufficientScope,
                Expected::InsufficientScope,
            ),
            (
                "missing user:profile scope",
                Some("no_quota"),
                "403 missing user:profile scope",
                Expected::InsufficientScope,
                Expected::InsufficientScope,
            ),
            (
                "reconnect with user:profile without 403",
                Some("no_quota"),
                "Reconnect with user:profile for quota.",
                Expected::InsufficientScope,
                Expected::InsufficientScope,
            ),
            (
                "real maple account changed",
                Some("no_quota"),
                "Signed-in Maple account changed; refresh usage discovery.",
                Expected::Unavailable,
                Expected::Unavailable,
            ),
            (
                "real maple cli not installed",
                Some("no_quota"),
                "Maple CLI is not installed on this host.",
                Expected::Unavailable,
                Expected::Unavailable,
            ),
            (
                "real maple cli incompatible",
                Some("no_quota"),
                "Installed paseo-maple CLI does not support structured usage reporting.",
                Expected::Unavailable,
                Expected::Unavailable,
            ),
            (
                "real openrouter unreadable key file",
                None,
                "OpenRouter API key file could not be read. Check permissions on the host.",
                Expected::Unavailable,
                Expected::Unavailable,
            ),
            (
                "split sentence api key stored",
                Some("no_quota"),
                "No quota data. API key stored.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "colon split api key stored",
                Some("no_quota"),
                "No quota data: API key stored.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "billing scope granted",
                Some("no_quota"),
                "Billing scope granted. No quota data.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "billing scope granted missing quota",
                Some("no_quota"),
                "Billing scope granted: Missing quota data.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "billing scope granted but quota data missing",
                Some("no_quota"),
                "Billing scope granted but quota data missing",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "quota data missing but billing scope granted",
                Some("no_quota"),
                "Quota data missing but billing scope granted",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "missing quota data and billing scope granted",
                Some("no_quota"),
                "Missing quota data and billing scope granted",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "user:profile scope granted",
                Some("no_quota"),
                "user:profile scope granted. No quota data.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "no scope required",
                Some("no_quota"),
                "No scope required. Quota temporarily empty.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "no billing scope required",
                Some("no_quota"),
                "No billing scope required.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "negated does not require billing scope",
                Some("no_quota"),
                "Usage does not require billing scope",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "negated contraction doesn't require billing scope",
                Some("no_quota"),
                "Usage doesn't require billing scope",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "token lacks billing/profile scope",
                Some("no_quota"),
                "Token lacks billing/profile scope for usage reporting.",
                Expected::InsufficientScope,
                Expected::InsufficientScope,
            ),
            (
                "billing scope required",
                Some("no_quota"),
                "Billing scope required",
                Expected::InsufficientScope,
                Expected::InsufficientScope,
            ),
            (
                "ambiguous out of scope and design in",
                Some("no_quota"),
                "design in progress for request 94032 (out of scope)",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "ambiguous port 14290 piano key",
                None,
                "upstream port 14290 failed: piano key stored",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "negated expired credentials does not trigger needs auth",
                None,
                "No expired credentials detected. Connection reset.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "negated sign in required does not trigger needs auth",
                None,
                "No sign in required for local endpoint.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "no need to sign in again does not trigger needs auth",
                None,
                "No need to sign in again. Connection reset.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "do not need to sign in again does not trigger needs auth",
                None,
                "You do not need to sign in again.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "negated insufficient_scope does not trigger insufficient scope",
                Some("no_quota"),
                "No insufficient_scope error detected. Connection reset.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "negated reconnect with user:profile does not trigger insufficient scope",
                Some("no_quota"),
                "Do not reconnect with user:profile. Connection reset.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "no need to reconnect with user:profile does not trigger insufficient scope",
                Some("no_quota"),
                "No need to reconnect with user:profile.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "negated 403 under no_quota does not trigger insufficient scope",
                Some("no_quota"),
                "No 403 errors. Connection reset.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "positive insufficient_scope triggers insufficient scope",
                Some("no_quota"),
                "API returned insufficient_scope.",
                Expected::InsufficientScope,
                Expected::InsufficientScope,
            ),
            (
                "tls 1.3 colon-qualified transport negative preserves stale",
                None,
                "TLS 1.3 client authentication failed: invalid credentials",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "positive oauth expired after negated clause triggers needs auth",
                None,
                "No quota data; OAuth token expired.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "no conjunction three-word negation preserves stale",
                None,
                "No quota data token expired.",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "conjunction stop but within four-word window triggers needs auth",
                None,
                "No quota but token expired.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "conjunction stop and within four-word window triggers needs auth",
                None,
                "No quota and token expired.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "conjunction stop or within four-word window triggers needs auth",
                None,
                "No quota or token expired.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "conjunction stop however within four-word window triggers needs auth",
                None,
                "No quota however token expired.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "conjunction stop yet within four-word window triggers needs auth",
                None,
                "No quota yet token expired.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "separate tls sentence before oauth token expired triggers needs auth",
                None,
                "TLS connection established. OAuth token expired.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "separate tls sentence before please sign in triggers needs auth",
                None,
                "TLS connection established. Please sign in.",
                Expected::NeedsAuth,
                Expected::NeedsAuth,
            ),
            (
                "generic http 503",
                None,
                "HTTP 503 upstream unavailable",
                Expected::Stale,
                Expected::RateLimitedCached,
            ),
            (
                "explicit 429 rate limited",
                None,
                "429 rate limit exceeded",
                Expected::RateLimitedCached,
                Expected::RateLimitedCached,
            ),
        ];

        for &(label, problem_kind, detail, exp_no_retry, exp_with_retry) in matrix {
            let detail_with_secret = format!("{detail} ({SENTINEL})");
            for status in ["unavailable", "error"] {
                // Structured problem kinds (non-no_quota) are only attached on
                // unavailable; on error, exercise text classification directly
                // unless problem_kind is a structured kind (attached on both).
                for (with_retry, expected) in [(false, exp_no_retry), (true, exp_with_retry)] {
                    for with_cache in [true, false] {
                        let mut report = serde_json::Map::new();
                        report.insert("status".into(), json!(status));
                        if with_retry {
                            report.insert("retryAt".into(), json!(RETRY_TS));
                        }
                        if status == "unavailable" {
                            if let Some(kind) = problem_kind {
                                report.insert(
                                    "problem".into(),
                                    json!({ "kind": kind, "detail": detail_with_secret }),
                                );
                            } else {
                                report.insert("error".into(), json!(detail_with_secret));
                            }
                        } else {
                            report.insert("error".into(), json!(detail_with_secret));
                            if let Some(kind) = problem_kind.filter(|k| *k != "no_quota") {
                                report.insert(
                                    "problem".into(),
                                    json!({ "kind": kind, "detail": detail_with_secret }),
                                );
                            }
                        }
                        let mut entry = serde_json::Map::new();
                        entry.insert("id".into(), json!("openrouter-key:matrix"));
                        entry.insert("sourceId".into(), json!("openrouter-key"));
                        entry.insert("sourceLabel".into(), json!("OpenRouter"));
                        entry.insert("fetchedAt".into(), json!("2026-12-30T12:00:05Z"));
                        if with_cache {
                            entry.insert("lastSuccessful".into(), valid_cache.clone());
                        }
                        entry.insert("report".into(), Value::Object(report));

                        let parsed =
                            parse_paseo_usage_json(Value::Array(vec![Value::Object(entry)]))
                                .expect("matrix entry parses");
                        let obs = &parsed[0];
                        assert!(
                            !format!("{obs:?}").contains(SENTINEL),
                            "sentinel leaked for {label} (status={status}, retry={with_retry}, cache={with_cache})"
                        );
                        match expected {
                            Expected::NeedsAuth => {
                                assert!(
                                    matches!(obs.state, UsageState::NeedsAuthorization { .. }),
                                    "{label} (status={status}, retry={with_retry}, cache={with_cache}): expected NeedsAuthorization, got {:?}",
                                    obs.state
                                );
                                assert_eq!(obs.cached_fetched_at, None);
                            }
                            Expected::Unsupported => {
                                assert!(
                                    matches!(obs.state, UsageState::Unsupported { reason: None }),
                                    "{label} (status={status}, retry={with_retry}, cache={with_cache}): expected Unsupported, got {:?}",
                                    obs.state
                                );
                                assert_eq!(obs.cached_fetched_at, None);
                            }
                            Expected::InsufficientScope => {
                                assert!(
                                    matches!(obs.state, UsageState::InsufficientScope { .. }),
                                    "{label} (status={status}, retry={with_retry}, cache={with_cache}): expected InsufficientScope, got {:?}",
                                    obs.state
                                );
                                assert_eq!(obs.cached_fetched_at, None);
                            }
                            Expected::Unavailable => {
                                assert!(
                                    matches!(obs.state, UsageState::Unavailable { .. }),
                                    "{label} (status={status}, retry={with_retry}, cache={with_cache}): expected Unavailable, got {:?}",
                                    obs.state
                                );
                                assert_eq!(obs.cached_fetched_at, None);
                            }
                            Expected::Stale => {
                                if with_cache {
                                    let UsageState::Stale { ref report, .. } = obs.state else {
                                        panic!(
                                            "{label} (status={status}): expected Stale, got {:?}",
                                            obs.state
                                        );
                                    };
                                    assert!(report.is_stale);
                                    assert_eq!(obs.cached_fetched_at.as_deref(), Some(CACHE_TS));
                                } else {
                                    assert!(
                                        matches!(obs.state, UsageState::Unavailable { .. }),
                                        "{label} (status={status}, no cache): expected Unavailable, got {:?}",
                                        obs.state
                                    );
                                    assert_eq!(obs.cached_fetched_at, None);
                                }
                            }
                            Expected::RateLimitedCached => {
                                let UsageState::RateLimited {
                                    ref retry_at,
                                    ref cached,
                                } = obs.state
                                else {
                                    panic!(
                                        "{label} (status={status}, retry={with_retry}, cache={with_cache}): expected RateLimited, got {:?}",
                                        obs.state
                                    );
                                };
                                if with_retry {
                                    assert_eq!(retry_at.as_deref(), Some(RETRY_TS));
                                }
                                assert_eq!(cached.is_some(), with_cache);
                                assert_eq!(
                                    obs.cached_fetched_at.as_deref(),
                                    with_cache.then_some(CACHE_TS)
                                );
                            }
                        }
                    }
                }
            }
        }

        // Verify `403` scope shortcut remains gated by `no_quota` AND respects
        // local negation across both cached and uncached rows.
        for with_cache in [true, false] {
            for (label, status, attach_no_quota, detail, expect_scope) in [
                (
                    "positive 403 under no_quota triggers InsufficientScope",
                    "unavailable",
                    true,
                    "HTTP 403 Forbidden",
                    true,
                ),
                (
                    "negated 403 under no_quota preserves cache/unavailable",
                    "unavailable",
                    true,
                    "No 403 errors. Connection reset.",
                    false,
                ),
                (
                    "403 without no_quota on error stays gated",
                    "error",
                    false,
                    "HTTP 403 Forbidden",
                    false,
                ),
            ] {
                let mut report = serde_json::Map::new();
                report.insert("status".into(), json!(status));
                if attach_no_quota {
                    report.insert(
                        "problem".into(),
                        json!({ "kind": "no_quota", "detail": detail }),
                    );
                } else {
                    report.insert("error".into(), json!(detail));
                }
                let mut entry = serde_json::Map::new();
                entry.insert("id".into(), json!("openrouter-key:http-403-gate"));
                entry.insert("sourceId".into(), json!("openrouter-key"));
                entry.insert("fetchedAt".into(), json!("2026-12-30T12:00:05Z"));
                if with_cache {
                    entry.insert("lastSuccessful".into(), valid_cache.clone());
                }
                entry.insert("report".into(), Value::Object(report));

                let parsed =
                    parse_paseo_usage_json(Value::Array(vec![Value::Object(entry)])).expect(label);
                let obs = &parsed[0];
                if expect_scope {
                    assert!(
                        matches!(obs.state, UsageState::InsufficientScope { .. }),
                        "{label} (cache={with_cache}): expected InsufficientScope, got {:?}",
                        obs.state
                    );
                    assert_eq!(obs.cached_fetched_at, None);
                } else if with_cache {
                    assert!(
                        matches!(obs.state, UsageState::Stale { .. }),
                        "{label} (cache=true): expected Stale, got {:?}",
                        obs.state
                    );
                    assert_eq!(obs.cached_fetched_at.as_deref(), Some(CACHE_TS));
                } else {
                    assert!(
                        matches!(obs.state, UsageState::Unavailable { .. }),
                        "{label} (cache=false): expected Unavailable, got {:?}",
                        obs.state
                    );
                    assert_eq!(obs.cached_fetched_at, None);
                }
            }
        }

        // Large repeated punctuation-separated negated diagnostic must stay
        // negated (preserving validated Stale cache) while a genuine
        // subsequent positive still triggers NeedsAuthorization.
        let large_negated = format!("not {}", "unauthorized-".repeat(25_000));
        let large_cases = json!([
            {
                "id": "openrouter-key:large-negated",
                "sourceId": "openrouter-key",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": valid_cache,
                "report": {
                    "status": "error",
                    "error": large_negated
                }
            },
            {
                "id": "openrouter-key:large-negated-then-expired",
                "sourceId": "openrouter-key",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": valid_cache,
                "report": {
                    "status": "error",
                    "error": format!("{large_negated}. OAuth token expired.")
                }
            }
        ]);
        let parsed_large =
            parse_paseo_usage_json(large_cases).expect("large repeated negated usage parses");
        assert!(
            matches!(parsed_large[0].state, UsageState::Stale { .. }),
            "large negated run must preserve Stale cache, got {:?}",
            parsed_large[0].state
        );
        assert_eq!(parsed_large[0].cached_fetched_at.as_deref(), Some(CACHE_TS));
        assert!(
            matches!(parsed_large[1].state, UsageState::NeedsAuthorization { .. }),
            "subsequent positive after large negated run must trigger NeedsAuthorization, got {:?}",
            parsed_large[1].state
        );
        assert_eq!(parsed_large[1].cached_fetched_at, None);
    }

    #[test]
    fn cached_identity_raw_validation_and_missing_status_guard() {
        const CACHE_TS: &str = "2026-12-30T11:55:00Z";
        let prefix_128 = "a".repeat(128);
        let acct_a = format!("{prefix_128}-acct-a");
        let acct_b = format!("{prefix_128}-acct-b");

        let mk_cache = |extra: serde_json::Map<String, Value>,
                        report_extra: serde_json::Map<String, Value>| {
            let mut report = serde_json::Map::new();
            report.insert("status".into(), json!("available"));
            report.insert("observedAt".into(), json!(CACHE_TS));
            report.insert(
                "balances".into(),
                json!([{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 25.0 }]),
            );
            report.extend(report_extra);
            let mut ls = serde_json::Map::new();
            ls.insert("fetchedAt".into(), json!(CACHE_TS));
            ls.insert("report".into(), Value::Object(report));
            ls.extend(extra);
            Value::Object(ls)
        };

        let valid_cache = mk_cache(serde_json::Map::new(), serde_json::Map::new());

        // Cases that MUST reject cache reuse (`Unavailable`, `cached_fetched_at == None`,
        // `reading_timestamp_invalid == true` except completely omitted `report`).
        let rejected_cases: Vec<(&str, Value, bool)> = vec![
            (
                "string account differing after 128 chars",
                json!({
                    "id": "maple:long-str-mismatch",
                    "sourceId": "maple",
                    "account": acct_a,
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": mk_cache(
                        serde_json::from_value(json!({ "account": acct_b })).unwrap(),
                        serde_json::Map::new()
                    ),
                    "report": { "status": "error", "error": "upstream timeout" }
                }),
                true,
            ),
            (
                "object account label differing after 128 chars",
                json!({
                    "id": "maple:long-obj-mismatch",
                    "sourceId": "maple",
                    "account": { "label": acct_a },
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": mk_cache(
                        serde_json::from_value(json!({ "account": { "label": acct_b } })).unwrap(),
                        serde_json::Map::new()
                    ),
                    "report": { "status": "unavailable", "problem": { "kind": "no_quota", "detail": "No quota data." } }
                }),
                true,
            ),
            (
                "object account label whitespace collapse mismatch",
                json!({
                    "id": "maple:ws-label-mismatch",
                    "sourceId": "maple",
                    "account": { "label": "Team A" },
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": mk_cache(
                        serde_json::from_value(json!({ "account": { "label": "Team  A" } })).unwrap(),
                        serde_json::Map::new()
                    ),
                    "report": { "status": "error", "error": "upstream timeout" }
                }),
                true,
            ),
            (
                "custom source (no provider_hint) with non-string lastSuccessful.provider=42",
                json!({
                    "id": "custom:bad-ls-provider",
                    "sourceId": "custom",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": mk_cache(
                        serde_json::from_value(json!({ "provider": 42 })).unwrap(),
                        serde_json::Map::new()
                    ),
                    "report": { "status": "error", "error": "upstream timeout" }
                }),
                true,
            ),
            (
                "custom source (no provider_hint) with non-string lastSuccessful.report.provider=42",
                json!({
                    "id": "custom:bad-ls-report-provider",
                    "sourceId": "custom",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": mk_cache(
                        serde_json::Map::new(),
                        serde_json::from_value(json!({ "provider": 42 })).unwrap()
                    ),
                    "report": { "status": "unavailable", "problem": { "kind": "no_quota", "detail": "No quota data." } }
                }),
                true,
            ),
            (
                "custom source (no provider_hint) with unexpected string lastSuccessful.provider",
                json!({
                    "id": "custom:unexpected-ls-provider",
                    "sourceId": "custom",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": mk_cache(
                        serde_json::from_value(json!({ "provider": "openrouter" })).unwrap(),
                        serde_json::Map::new()
                    ),
                    "report": { "status": "error", "error": "upstream timeout" }
                }),
                true,
            ),
            (
                "empty report object missing status discriminant",
                json!({
                    "id": "openrouter-key:empty-report",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {}
                }),
                true,
            ),
            (
                "omitted report denies cache reuse",
                json!({
                    "id": "openrouter-key:omitted-report",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache
                }),
                false,
            ),
            (
                "malformed observedAt on unavailable drops cache",
                json!({
                    "id": "openrouter-key:unavail-bad-obs",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "unavailable",
                        "observedAt": "2026-12-30X12:00:05Z",
                        "problem": { "kind": "no_quota", "detail": "No quota data." }
                    }
                }),
                true,
            ),
            (
                "padded problem.kind ' rejected ' denies cache without retry",
                json!({
                    "id": "openrouter-key:padded-kind-no-retry",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "unavailable",
                        "problem": { "kind": " rejected ", "detail": "401" }
                    }
                }),
                true,
            ),
            (
                "padded problem.kind ' rejected ' denies cache AND retryAt",
                json!({
                    "id": "openrouter-key:padded-kind-with-retry",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "unavailable",
                        "retryAt": "2026-12-30T12:15:00Z",
                        "problem": { "kind": " rejected ", "detail": "401" }
                    }
                }),
                true,
            ),
            (
                "non-string problem.kind=42 denies cache and retryAt",
                json!({
                    "id": "openrouter-key:num-kind",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "error",
                        "retryAt": "2026-12-30T12:15:00Z",
                        "problem": { "kind": 42 }
                    }
                }),
                true,
            ),
            (
                "non-object problem denies cache and retryAt",
                json!({
                    "id": "openrouter-key:non-obj-problem",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "unavailable",
                        "retryAt": "2026-12-30T12:15:00Z",
                        "problem": "rejected"
                    }
                }),
                true,
            ),
            (
                "explicit null problem.kind denies cache without retry",
                json!({
                    "id": "openrouter-key:null-kind-no-retry",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "unavailable",
                        "problem": { "kind": null, "detail": "No quota data." }
                    }
                }),
                true,
            ),
            (
                "explicit null problem.kind denies cache AND retryAt",
                json!({
                    "id": "openrouter-key:null-kind-with-retry",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "unavailable",
                        "retryAt": "2026-12-30T12:15:00Z",
                        "problem": { "kind": null, "detail": "No quota data." }
                    }
                }),
                true,
            ),
            (
                "explicit null report.error on error status denies cache without retry",
                json!({
                    "id": "openrouter-key:null-error-no-retry",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "error",
                        "error": null
                    }
                }),
                true,
            ),
            (
                "explicit null report.error on error status denies cache AND retryAt",
                json!({
                    "id": "openrouter-key:null-error-with-retry",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "error",
                        "retryAt": "2026-12-30T12:15:00Z",
                        "error": null
                    }
                }),
                true,
            ),
            (
                "explicit empty report.error on error status denies cache without retry",
                json!({
                    "id": "openrouter-key:blank-error-no-retry",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "error",
                        "error": ""
                    }
                }),
                true,
            ),
            (
                "explicit whitespace-only report.error on error status denies cache AND retryAt",
                json!({
                    "id": "openrouter-key:ws-error-with-retry",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "error",
                        "retryAt": "2026-12-30T12:15:00Z",
                        "error": "   \t\n"
                    }
                }),
                true,
            ),
            (
                "non-string report.error denies cache and retryAt",
                json!({
                    "id": "openrouter-key:num-error",
                    "sourceId": "openrouter-key",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "error",
                        "retryAt": "2026-12-30T12:15:00Z",
                        "error": 500
                    }
                }),
                true,
            ),
            (
                "deferred available report with conflicting nested account denies retry and balances",
                json!({
                    "id": "maple:acct-a",
                    "sourceId": "maple",
                    "account": { "id": "acct-a", "label": "Account A" },
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "refreshDeferred": { "retryAt": "2026-12-30T12:15:00Z" },
                    "report": {
                        "status": "available",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "account": { "id": "acct-b", "label": "Account B" },
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 99.0 }]
                    }
                }),
                true,
            ),
            (
                "fresh available report with conflicting nested >128-char account denies Fresh",
                json!({
                    "id": "maple:acct-a-fresh",
                    "sourceId": "maple",
                    "account": acct_a,
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "report": {
                        "status": "available",
                        "observedAt": "2026-12-30T12:00:00Z",
                        "account": acct_b,
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 99.0 }]
                    }
                }),
                true,
            ),
            (
                "available report with conflicting nested id/sourceId/provider denies balances",
                json!({
                    "id": "maple:acct-a-id",
                    "sourceId": "maple",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "refreshDeferred": { "retryAt": "2026-12-30T12:15:00Z" },
                    "report": {
                        "status": "available",
                        "id": "maple:acct-b-id",
                        "sourceId": "claude",
                        "provider": "claude",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 99.0 }]
                    }
                }),
                true,
            ),
            (
                "valid prior cache with conflicting current error report identity denies Stale and retry",
                json!({
                    "id": "maple:acct-a-err-conflict",
                    "sourceId": "maple",
                    "account": { "id": "acct-a", "label": "Account A" },
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": mk_cache(
                        serde_json::from_value(json!({ "account": { "id": "acct-a", "label": "Account A" } })).unwrap(),
                        serde_json::Map::new()
                    ),
                    "report": {
                        "status": "error",
                        "account": { "id": "acct-b", "label": "Account B" },
                        "retryAt": "2026-12-30T12:15:00Z",
                        "error": "HTTP 503"
                    }
                }),
                true,
            ),
            (
                "valid prior cache with conflicting current unavailable report provider=42 denies Stale",
                json!({
                    "id": "custom:unavail-conflict",
                    "sourceId": "custom",
                    "fetchedAt": "2026-12-30T12:00:05Z",
                    "lastSuccessful": valid_cache,
                    "report": {
                        "status": "unavailable",
                        "provider": 42,
                        "problem": { "kind": "no_quota", "detail": "No quota data." }
                    }
                }),
                true,
            ),
        ];

        for (label, entry, expect_invalid_flag) in rejected_cases {
            let parsed = parse_paseo_usage_json(Value::Array(vec![entry])).expect(label);
            let obs = &parsed[0];
            assert_eq!(
                obs.reading_timestamp_invalid, expect_invalid_flag,
                "reading_timestamp_invalid mismatch for {label}"
            );
            assert!(
                matches!(obs.state, UsageState::Unavailable { .. }),
                "expected Unavailable for {label}, got {:?}",
                obs.state
            );
            assert_eq!(
                obs.cached_fetched_at, None,
                "cached_fetched_at must be None for {label}"
            );
        }

        // Shared matrix: conflicting or malformed nested identity at ANY of the
        // three locations (`report`, `lastSuccessful`, `lastSuccessful.report`,
        // including `lastSuccessful` when its nested `report` is absent/null)
        // must fail closed unconditionally to `Unavailable` with
        // `reading_timestamp_invalid = true` and `cached_fetched_at = None`
        // across `fresh`, `deferred`, `unavailable` (even structured `rejected`),
        // and `error` (even with valid `retryAt`).
        #[derive(Clone, Copy)]
        enum IdentityLocation {
            Report,
            LastSuccessful,
            LastSuccessfulWithoutReport,
            LastSuccessfulReport,
        }
        #[derive(Clone, Copy)]
        enum OutcomeKind {
            Fresh,
            Deferred,
            UnavailableRejected,
            ErrorWithRetry,
        }
        for (loc_label, loc) in [
            ("report", IdentityLocation::Report),
            ("lastSuccessful", IdentityLocation::LastSuccessful),
            (
                "lastSuccessful(report=null)",
                IdentityLocation::LastSuccessfulWithoutReport,
            ),
            (
                "lastSuccessful.report",
                IdentityLocation::LastSuccessfulReport,
            ),
        ] {
            for (out_label, outcome) in [
                ("fresh", OutcomeKind::Fresh),
                ("deferred", OutcomeKind::Deferred),
                ("unavailable(rejected)", OutcomeKind::UnavailableRejected),
                ("error(retryAt)", OutcomeKind::ErrorWithRetry),
            ] {
                let mut report = match outcome {
                    OutcomeKind::Fresh | OutcomeKind::Deferred => serde_json::from_value::<
                        serde_json::Map<String, Value>,
                    >(json!({
                        "status": "available",
                        "observedAt": "2026-12-30T11:55:00Z",
                        "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 99.0 }]
                    }))
                    .unwrap(),
                    OutcomeKind::UnavailableRejected => serde_json::from_value::<
                        serde_json::Map<String, Value>,
                    >(json!({
                        "status": "unavailable",
                        "problem": { "kind": "rejected", "detail": "token revoked" }
                    }))
                    .unwrap(),
                    OutcomeKind::ErrorWithRetry => serde_json::from_value::<
                        serde_json::Map<String, Value>,
                    >(json!({
                        "status": "error",
                        "retryAt": "2026-12-30T12:15:00Z",
                        "error": "HTTP 429 rate limited"
                    }))
                    .unwrap(),
                };

                let ls_val = match loc {
                    IdentityLocation::Report => {
                        report.insert("account".into(), json!({ "id": "acct-b", "label": "B" }));
                        mk_cache(
                            serde_json::from_value(
                                json!({ "account": { "id": "acct-a", "label": "A" } }),
                            )
                            .unwrap(),
                            serde_json::Map::new(),
                        )
                    }
                    IdentityLocation::LastSuccessful => mk_cache(
                        serde_json::from_value(json!({ "id": "maple:other" })).unwrap(),
                        serde_json::Map::new(),
                    ),
                    IdentityLocation::LastSuccessfulWithoutReport => json!({
                        "id": "maple:other",
                        "fetchedAt": CACHE_TS,
                        "report": null
                    }),
                    IdentityLocation::LastSuccessfulReport => mk_cache(
                        serde_json::Map::new(),
                        serde_json::from_value(json!({ "provider": "claude" })).unwrap(),
                    ),
                };

                let mut entry = serde_json::Map::new();
                entry.insert("id".into(), json!("maple:acct-a"));
                entry.insert("sourceId".into(), json!("maple"));
                entry.insert("account".into(), json!({ "id": "acct-a", "label": "A" }));
                entry.insert("fetchedAt".into(), json!("2026-12-30T12:00:05Z"));
                if matches!(outcome, OutcomeKind::Deferred) {
                    entry.insert(
                        "refreshDeferred".into(),
                        json!({ "retryAt": "2026-12-30T12:15:00Z" }),
                    );
                }
                entry.insert("lastSuccessful".into(), ls_val);
                entry.insert("report".into(), Value::Object(report));

                let parsed = parse_paseo_usage_json(Value::Array(vec![Value::Object(entry)]))
                    .unwrap_or_else(|e| panic!("parse {loc_label}/{out_label}: {e}"));
                let obs = &parsed[0];
                assert!(
                    obs.reading_timestamp_invalid,
                    "expected reading_timestamp_invalid=true for {loc_label}/{out_label}"
                );
                assert!(
                    matches!(obs.state, UsageState::Unavailable { .. }),
                    "expected Unavailable for {loc_label}/{out_label}, got {:?}",
                    obs.state
                );
                assert_eq!(
                    obs.cached_fetched_at, None,
                    "cached_fetched_at must be None for {loc_label}/{out_label}"
                );
            }
        }

        // Separate fields (`problem.detail` vs `report.error`) must never
        // interfere with each other across transport or scope checks.
        let separate_fields = json!([
            {
                "id": "openrouter-key:sep-transport-vs-oauth",
                "sourceId": "openrouter-key",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": valid_cache,
                "report": {
                    "status": "error",
                    "retryAt": "2026-12-30T12:15:00Z",
                    "problem": { "kind": "no_quota", "detail": "TLS proxy retry" },
                    "error": "OAuth token expired"
                }
            },
            {
                "id": "openrouter-key:sep-granted-scope-vs-missing",
                "sourceId": "openrouter-key",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": valid_cache,
                "report": {
                    "status": "unavailable",
                    "problem": { "kind": "no_quota", "detail": "Billing scope granted" },
                    "error": "quota data missing"
                }
            }
        ]);
        let parsed_sep = parse_paseo_usage_json(separate_fields).expect("separate fields parse");
        assert!(matches!(
            parsed_sep[0].state,
            UsageState::NeedsAuthorization { .. }
        ));
        assert_eq!(parsed_sep[0].cached_fetched_at, None);
        assert!(matches!(parsed_sep[1].state, UsageState::Stale { .. }));
        assert_eq!(parsed_sep[1].cached_fetched_at.as_deref(), Some(CACHE_TS));

        // Valid controls: exact raw match on >128-char account string and object
        // label preserves validated Stale cache and cached_fetched_at.
        let valid_controls = json!([
            {
                "id": "maple:long-str-match",
                "sourceId": "maple",
                "account": acct_a,
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": mk_cache(
                    serde_json::from_value(json!({ "account": acct_a })).unwrap(),
                    serde_json::Map::new()
                ),
                "report": { "status": "error", "error": "upstream timeout" }
            },
            {
                "id": "maple:long-obj-match",
                "sourceId": "maple",
                "account": { "id": "acct-1", "label": acct_a },
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": mk_cache(
                    serde_json::from_value(json!({ "account": { "id": "acct-1", "label": acct_a } })).unwrap(),
                    serde_json::Map::new()
                ),
                "report": { "status": "unavailable", "problem": { "kind": "no_quota", "detail": "No quota data." } }
            },
            {
                "id": "openrouter-key:omitted-kind-valid-control",
                "sourceId": "openrouter-key",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": valid_cache,
                "report": { "status": "unavailable", "problem": { "detail": "No quota data." } }
            },
            {
                "id": "openrouter-key:omitted-error-valid-control",
                "sourceId": "openrouter-key",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "lastSuccessful": valid_cache,
                "report": { "status": "error" }
            }
        ]);
        let parsed_valid = parse_paseo_usage_json(valid_controls).expect("valid controls parse");
        for obs in &parsed_valid {
            assert!(!obs.reading_timestamp_invalid);
            let UsageState::Stale { ref report, .. } = obs.state else {
                panic!("expected Stale for {}, got {:?}", obs.report_id, obs.state);
            };
            assert!(report.is_stale);
            assert_eq!(obs.cached_fetched_at.as_deref(), Some(CACHE_TS));
        }

        // Matching nested report identity controls preserve Fresh and deferred RateLimited.
        let matching_report_controls = json!([
            {
                "id": "maple:acct-a-fresh-ok",
                "sourceId": "maple",
                "account": { "id": "acct-a", "label": "Account A" },
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "id": "maple:acct-a-fresh-ok",
                    "sourceId": "maple",
                    "provider": "maple",
                    "account": { "id": "acct-a", "label": "Account A" },
                    "observedAt": "2026-12-30T12:00:00Z",
                    "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 25.0 }]
                }
            },
            {
                "id": "maple:acct-a-deferred-ok",
                "sourceId": "maple",
                "account": { "id": "acct-a", "label": "Account A" },
                "fetchedAt": "2026-12-30T12:00:05Z",
                "refreshDeferred": { "retryAt": "2026-12-30T12:15:00Z" },
                "report": {
                    "status": "available",
                    "account": { "id": "acct-a", "label": "Account A" },
                    "observedAt": "2026-12-30T11:55:00Z",
                    "balances": [{ "id": "credits", "label": "Credits", "unit": "usd", "remaining": 25.0 }]
                }
            }
        ]);
        let parsed_matching =
            parse_paseo_usage_json(matching_report_controls).expect("matching report controls");
        assert!(!parsed_matching[0].reading_timestamp_invalid);
        assert!(matches!(parsed_matching[0].state, UsageState::Fresh(_)));
        assert!(!parsed_matching[1].reading_timestamp_invalid);
        assert!(matches!(
            parsed_matching[1].state,
            UsageState::RateLimited {
                retry_at: Some(_),
                cached: Some(_)
            }
        ));
    }

    #[test]
    fn nested_ids_use_strict_identifiers_and_isolate_malformed_rows() {
        let overlong = "x".repeat(65);
        let raw = json!([
            {
                "id": "openrouter-key:padded-credits",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:00Z",
                    "windows": [
                        { "id": " weekly ", "label": "Padded", "usedPct": 10 },
                        { "id": "weekly\u{0000}", "label": "Nul", "usedPct": 20 },
                        { "id": overlong, "label": "TooLong", "usedPct": 30 },
                        { "id": "daily", "label": "Daily", "usedPct": 40 }
                    ],
                    "balances": [
                        { "id": " credits ", "label": "Padded credits", "unit": "usd", "remaining": 50.0 },
                        { "id": "credits\n", "label": "Newline credits", "unit": "usd", "remaining": 60.0 },
                        { "id": overlong, "label": "TooLong", "unit": "usd", "remaining": 70.0 }
                    ],
                    "details": [
                        { "id": " tier ", "label": "Padded", "value": "Pro" },
                        { "id": "tier\u{0000}", "label": "Nul", "value": "Pro" },
                        { "id": overlong, "label": "TooLong", "value": "Pro" },
                        { "id": "plan", "label": "Plan", "value": "Pro" }
                    ]
                }
            },
            {
                "id": "openrouter-key:valid-credits",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:00Z",
                    "balances": [
                        { "id": "credits", "label": "Account credits", "unit": "usd", "remaining": 25.0 }
                    ]
                }
            },
            {
                "id": "openrouter-key:valid-limit-with-malformed-sibling",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:00Z",
                    "balances": [
                        { "id": " credits ", "label": "Padded credits", "unit": "usd", "remaining": 99.0 },
                        { "id": "limit", "label": "Key limit", "unit": "usd", "remaining": 12.0 }
                    ]
                }
            }
        ]);

        let parsed =
            parse_paseo_usage_json(raw).expect("valid snapshot with malformed nested rows");
        assert_eq!(parsed.len(), 3);

        let UsageState::Fresh(ref padded) = parsed[0].state else {
            panic!("expected Fresh for padded-credits");
        };
        assert_eq!(
            padded.billing_scope,
            BillingScope::ApiKeyLimit,
            "padded ' credits ' balance ID must not select PrepaidCredits"
        );
        assert!(padded.balances.is_empty());
        assert_eq!(padded.windows.len(), 1);
        assert_eq!(padded.windows[0].id, "daily");
        assert_eq!(padded.details.len(), 1);
        assert_eq!(padded.details[0].id, "plan");

        let UsageState::Fresh(ref valid_credits) = parsed[1].state else {
            panic!("expected Fresh for valid-credits");
        };
        assert_eq!(valid_credits.billing_scope, BillingScope::PrepaidCredits);
        assert_eq!(valid_credits.balances.len(), 1);
        assert_eq!(valid_credits.balances[0].id, "credits");

        let UsageState::Fresh(ref valid_limit) = parsed[2].state else {
            panic!("expected Fresh for valid-limit");
        };
        assert_eq!(valid_limit.billing_scope, BillingScope::ApiKeyLimit);
        assert_eq!(valid_limit.balances.len(), 1);
        assert_eq!(valid_limit.balances[0].id, "limit");
    }
}
