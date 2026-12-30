//! Normalized parser for Paseo's `paseo usage ls --json` output.
//!
//! Converts raw Paseo usage-source entries into [`order_up_core::provider_onboarding::UsageState`]
//! and [`AccountUsageReport`] without invoking any model turns or leaking raw
//! vendor error payloads. Malformed individual entries are isolated so one bad
//! source never hides valid sibling reports.

use order_up_core::provider_onboarding::{
    AccountUsageReport, BillingEvidence, BillingScope, UsageBalance, UsageDetail, UsageState,
    UsageTone, UsageWindow,
};
use serde_json::Value;

/// One normalized usage observation returned by a Paseo usage source.
#[derive(Debug, Clone, PartialEq)]
pub struct PaseoUsageObservation {
    pub report_id: String,
    pub source_id: String,
    pub source_label: String,
    pub provider_hint: Option<String>,
    /// Outer refresh timestamp (`fetchedAt`) reported by Paseo for this entry,
    /// preserved separately from any cached `lastSuccessful` report timestamp so
    /// post-change error observations (`NeedsAuthorization`, `InsufficientScope`,
    /// uncached `RateLimited`) can be distinguished from pre-change observations
    /// without weakening cached balance isolation.
    pub fetched_at: Option<String>,
    /// Reading-age timestamp `lastSuccessful.fetchedAt` when this observation
    /// carries a cached `lastSuccessful` report, preserved separately from both
    /// the outer `fetchedAt` and outer `successfulAt` so conflicting pre-change
    /// timestamps are never collapsed or masked.
    pub cached_fetched_at: Option<String>,
    /// Set to `true` when any present non-null timestamp field (`observedAt`,
    /// `successfulAt`, `fetchedAt`, or `lastSuccessful` timestamps) failed
    /// strict raw RFC 3339 validation (non-string, blank, whitespace-padded,
    /// overlong, or unparseable). Downstream freshness and reconnect checks
    /// must fail closed rather than falling back to an outer timestamp.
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

/// Validates a raw JSON timestamp field BEFORE any text trimming or collapsing.
///
/// - Absent or `null` returns `(None, false)` (legitimately omitted).
/// - A raw ASCII string with no whitespace/control chars, length `<= 64`, raw
///   `T`/`t` at byte 10, and valid RFC 3339 syntax returns `(Some(raw), false)`.
/// - Any other present value (non-string number/object/array/bool, blank,
///   whitespace-padded, overlong, non-`T`/`t` separator such as `X`, or invalid
///   RFC 3339) returns `(None, true)` so callers fail closed instead of silently
///   falling back to an outer timestamp.
fn parse_strict_timestamp_field(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> (Option<String>, bool) {
    match obj.get(key) {
        None | Some(Value::Null) => (None, false),
        Some(Value::String(raw)) => {
            if raw.is_empty()
                || raw.len() > 64
                || !raw.is_ascii()
                || raw
                    .bytes()
                    .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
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
        let Some(id) = opt_str(obj, "id", 64) else {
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
        let Some(id) = opt_str(obj, "id", 64) else {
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
        let Some(id) = opt_str(obj, "id", 64) else {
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

#[allow(clippy::too_many_arguments)]
fn parse_available_report(
    report_id: &str,
    source_id: &str,
    source_label: &str,
    provider_hint: &Option<String>,
    account_label: Option<String>,
    fetched_at: Option<String>,
    successful_at: Option<String>,
    r: &serde_json::Map<String, Value>,
    is_stale: bool,
) -> (AccountUsageReport, bool) {
    let windows = parse_windows(r.get("windows"));
    let balances = parse_balances(r.get("balances"));
    let details = parse_details(r.get("details"));
    let (billing_scope, billing_evidence) = classify_billing(source_id, report_id, &balances);
    let (observed_at, observed_at_invalid) = parse_strict_timestamp_field(r, "observedAt");
    (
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
        },
        observed_at_invalid,
    )
}

fn parse_single_entry(raw: &Value) -> Option<PaseoUsageObservation> {
    let obj = raw.as_object()?;
    let report_id = opt_str(obj, "id", 160)?;
    let source_id = opt_str(obj, "sourceId", 64)?;
    let source_label = opt_str(obj, "sourceLabel", 96).unwrap_or_else(|| source_id.clone());
    let provider_hint =
        opt_str(obj, "provider", 64).or_else(|| infer_provider_from_source_id(&source_id));
    let account_label = extract_account_label(obj);
    let (fetched_at, fetched_at_invalid) = parse_strict_timestamp_field(obj, "fetchedAt");
    let (successful_at, successful_at_invalid) = parse_strict_timestamp_field(obj, "successfulAt");

    let mut last_successful_ts_invalid = false;
    let mut last_successful_fetched_at: Option<String> = None;
    let last_successful = obj
        .get("lastSuccessful")
        .and_then(Value::as_object)
        .and_then(|ls| {
            let (ls_fetched, ls_fetched_invalid) = parse_strict_timestamp_field(ls, "fetchedAt");
            let ls_report = ls.get("report").and_then(Value::as_object)?;
            // Preserve BOTH reading-age timestamps independently: keep
            // `lastSuccessful.fetchedAt` in `fetched_at` / `cached_fetched_at`
            // and keep outer `successfulAt` in `successful_at` without letting
            // either overwrite the other (or fall back to outer failed `fetchedAt`).
            last_successful_fetched_at = ls_fetched.clone();
            let (parsed_ls, ls_observed_invalid) = parse_available_report(
                &report_id,
                &source_id,
                &source_label,
                &provider_hint,
                account_label.clone(),
                ls_fetched,
                successful_at.clone(),
                ls_report,
                true,
            );
            last_successful_ts_invalid =
                ls_fetched_invalid || ls_observed_invalid || successful_at_invalid;
            Some(Box::new(parsed_ls))
        });

    let (refresh_deferred, deferred_retry_at, deferred_invalid) = match obj.get("refreshDeferred") {
        None | Some(Value::Null) => (false, None, false),
        Some(Value::Object(d)) => {
            let (retry_at, retry_invalid) = parse_strict_timestamp_field(d, "retryAt");
            let incomplete = retry_at.is_none();
            (true, retry_at, retry_invalid || incomplete)
        }
        Some(_) => (true, None, true),
    };

    let report_obj = obj.get("report").and_then(Value::as_object);
    let status = report_obj
        .and_then(|r| r.get("status"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("unavailable");

    let mut reading_timestamp_invalid = fetched_at_invalid || deferred_invalid;
    let mut cached_fetched_at = None;
    let state = match status {
        "available" => {
            let r = report_obj?;
            let (report, observed_invalid) = parse_available_report(
                &report_id,
                &source_id,
                &source_label,
                &provider_hint,
                account_label,
                fetched_at.clone(),
                successful_at,
                r,
                refresh_deferred,
            );
            reading_timestamp_invalid |= observed_invalid || successful_at_invalid;
            if refresh_deferred {
                UsageState::RateLimited {
                    retry_at: deferred_retry_at,
                    cached: Some(Box::new(report)),
                }
            } else {
                UsageState::Fresh(Box::new(report))
            }
        }
        "unavailable" => {
            let problem = report_obj
                .and_then(|r| r.get("problem"))
                .and_then(Value::as_object);
            let problem_kind = problem
                .and_then(|p| p.get("kind"))
                .and_then(Value::as_str)
                .map(str::trim);
            let detail = problem
                .and_then(|p| opt_str(p, "detail", 200))
                .or_else(|| report_obj.and_then(|r| opt_str(r, "error", 200)));

            match problem_kind {
                Some("rejected" | "expired") => UsageState::NeedsAuthorization {
                    reason: detail.unwrap_or_else(|| {
                        "Usage authorization expired or rejected; reconnect required.".to_owned()
                    }),
                },
                Some("unsupported") => UsageState::Unsupported { reason: detail },
                Some("no_quota") => {
                    let lower = detail.as_deref().unwrap_or("").to_ascii_lowercase();
                    if lower.contains("403")
                        || lower.contains("scope")
                        || lower.contains("user:profile")
                    {
                        UsageState::InsufficientScope {
                            detail: detail.unwrap_or_else(|| {
                                "Token lacks billing/profile scope for usage reporting.".to_owned()
                            }),
                        }
                    } else if lower.contains("not signed in")
                        || lower.contains("sign in")
                        || (lower.contains("no ") && lower.contains("key stored"))
                    {
                        UsageState::NeedsAuthorization {
                            reason: detail
                                .unwrap_or_else(|| "Sign in to enable usage reporting.".to_owned()),
                        }
                    } else {
                        UsageState::Unavailable {
                            reason: detail.unwrap_or_else(|| {
                                "Provider did not report quota windows or balances.".to_owned()
                            }),
                        }
                    }
                }
                _ => {
                    let lower = detail.as_deref().unwrap_or("").to_ascii_lowercase();
                    if lower.contains("not signed in") || lower.contains("sign in") {
                        UsageState::NeedsAuthorization {
                            reason: detail
                                .unwrap_or_else(|| "Sign in to enable usage reporting.".to_owned()),
                        }
                    } else {
                        UsageState::Unavailable {
                            reason: detail.unwrap_or_else(|| {
                                "Usage report is currently unavailable.".to_owned()
                            }),
                        }
                    }
                }
            }
        }
        "error" => {
            let retry_at = report_obj
                .and_then(|r| opt_str(r, "retryAt", 64))
                .or(deferred_retry_at);
            let error_msg = report_obj.and_then(|r| opt_str(r, "error", 200));
            let lower = error_msg.as_deref().unwrap_or("").to_ascii_lowercase();
            if retry_at.is_some()
                || refresh_deferred
                || lower.contains("429")
                || lower.contains("rate limit")
            {
                if last_successful.is_some() {
                    reading_timestamp_invalid |= last_successful_ts_invalid;
                    cached_fetched_at = last_successful_fetched_at;
                }
                UsageState::RateLimited {
                    retry_at,
                    cached: last_successful,
                }
            } else if lower.contains("no ") && lower.contains("key stored") {
                UsageState::NeedsAuthorization {
                    reason: error_msg.unwrap_or_else(|| {
                        "Connect credentials to enable usage reporting.".to_owned()
                    }),
                }
            } else if let Some(cached) = last_successful {
                reading_timestamp_invalid |= last_successful_ts_invalid;
                cached_fetched_at = last_successful_fetched_at;
                UsageState::Stale {
                    report: cached,
                    reason: error_msg.unwrap_or_else(|| {
                        "Usage refresh failed; showing last known reading.".to_owned()
                    }),
                }
            } else {
                UsageState::Unavailable {
                    reason: error_msg.unwrap_or_else(|| "Usage report refresh failed.".to_owned()),
                }
            }
        }
        _ => UsageState::Unavailable {
            reason: "Usage report returned an unrecognized status.".to_owned(),
        },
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
pub fn parse_paseo_usage_json(raw: Value) -> Vec<PaseoUsageObservation> {
    let items = match raw {
        Value::Array(arr) => arr,
        Value::Object(mut map) => match map.remove("reports").or_else(|| map.remove("usage")) {
            Some(Value::Array(arr)) => arr,
            _ => Vec::new(),
        },
        _ => Vec::new(),
    };
    items
        .iter()
        .take(128)
        .filter_map(parse_single_entry)
        .collect()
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

        let parsed = parse_paseo_usage_json(raw);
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

        let parsed = parse_paseo_usage_json(raw);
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

        let parsed = parse_paseo_usage_json(raw);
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
    fn last_successful_never_inherits_outer_failed_refresh_fetched_at() {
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
            }
        ]);
        let parsed = parse_paseo_usage_json(raw);
        assert_eq!(parsed.len(), 1);
        let UsageState::Stale { ref report, .. } = parsed[0].state else {
            panic!("expected Stale report, got {:?}", parsed[0].state);
        };
        assert_eq!(report.observed_at.as_deref(), Some("2026-12-29T22:00:00Z"));
        assert_eq!(
            report.fetched_at, None,
            "lastSuccessful without fetchedAt must not inherit outer failed refresh fetchedAt"
        );
        assert_eq!(report.successful_at, None);
        assert_eq!(
            parsed[0].fetched_at.as_deref(),
            Some("2026-12-29T23:55:00Z"),
            "outer observation fetched_at should be preserved separately from cached report timestamps"
        );
    }

    #[test]
    fn error_and_auth_observations_preserve_outer_fetched_at() {
        let raw = json!([
            {
                "id": "maple:acct-new",
                "sourceId": "maple",
                "sourceLabel": "Maple",
                "fetchedAt": "2026-12-29T23:56:00Z",
                "report": {
                    "status": "unavailable",
                    "problem": {
                        "kind": "rejected",
                        "detail": "Maple session expired"
                    }
                }
            },
            {
                "id": "claude:acct-new",
                "sourceId": "claude",
                "sourceLabel": "Claude",
                "fetchedAt": "2026-12-29T23:57:00Z",
                "report": {
                    "status": "unavailable",
                    "problem": {
                        "kind": "no_quota",
                        "detail": "403 missing user:profile scope"
                    }
                }
            },
            {
                "id": "openrouter:acct-new",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-29T23:58:00Z",
                "report": {
                    "status": "error",
                    "error": "429 rate limited",
                    "retryAt": "2026-12-30T00:05:00Z"
                }
            }
        ]);
        let parsed = parse_paseo_usage_json(raw);
        assert_eq!(parsed.len(), 3);
        assert_eq!(
            parsed[0].fetched_at.as_deref(),
            Some("2026-12-29T23:56:00Z")
        );
        assert!(matches!(
            parsed[0].state,
            UsageState::NeedsAuthorization { .. }
        ));
        assert_eq!(
            parsed[1].fetched_at.as_deref(),
            Some("2026-12-29T23:57:00Z")
        );
        assert!(matches!(
            parsed[1].state,
            UsageState::InsufficientScope { .. }
        ));
        assert_eq!(
            parsed[2].fetched_at.as_deref(),
            Some("2026-12-29T23:58:00Z")
        );
        assert!(matches!(
            parsed[2].state,
            UsageState::RateLimited { cached: None, .. }
        ));
    }

    #[test]
    fn strict_timestamp_validation_marks_malformed_raw_timestamps_invalid_without_fallback() {
        let raw = serde_json::json!([
            {
                "id": "openrouter-key:non-string",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": 1735560005
                }
            },
            {
                "id": "openrouter-key:blank",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": "   "
                }
            },
            {
                "id": "openrouter-key:padded",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": " 2026-12-30T12:00:05Z "
                }
            },
            {
                "id": "openrouter-key:bad-successful",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "successfulAt": { "unix": 1735560005 },
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:05Z"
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
                "report": {
                    "status": "error",
                    "error": "upstream timeout"
                }
            },
            {
                "id": "openrouter-key:bad-sep-observed",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30X12:00:05Z"
                }
            },
            {
                "id": "openrouter-key:bad-sep-fetched",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30X12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:05Z"
                }
            },
            {
                "id": "openrouter-key:legit-missing-observed",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": null
                }
            },
            {
                "id": "openrouter-key:valid-lower-t",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30t12:00:05Z",
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30t12:00:05Z"
                }
            }
        ]);

        let parsed = parse_paseo_usage_json(raw);
        assert_eq!(parsed.len(), 9);
        for (idx, label) in [
            (0, "non-string observedAt"),
            (1, "blank observedAt"),
            (2, "whitespace-padded observedAt"),
            (3, "non-string successfulAt"),
            (4, "cached non-string observedAt"),
            (5, "non-T/t separator X in observedAt"),
            (6, "non-T/t separator X in fetchedAt"),
        ] {
            assert!(
                parsed[idx].reading_timestamp_invalid,
                "expected reading_timestamp_invalid=true for {label}"
            );
        }
        // Legitimately absent/null observedAt with valid RFC 3339 fetchedAt remains valid.
        assert!(!parsed[7].reading_timestamp_invalid);
        assert_eq!(
            parsed[7].fetched_at.as_deref(),
            Some("2026-12-30T12:00:05Z")
        );
        match &parsed[7].state {
            UsageState::Fresh(report) => {
                assert_eq!(report.observed_at, None);
                assert_eq!(report.fetched_at.as_deref(), Some("2026-12-30T12:00:05Z"));
            }
            other => panic!("expected Fresh for legit-missing-observed, got {other:?}"),
        }
        // Valid lowercase `t` at byte 10 passes strict validation verbatim.
        assert!(!parsed[8].reading_timestamp_invalid);
        assert_eq!(
            parsed[8].fetched_at.as_deref(),
            Some("2026-12-30t12:00:05Z")
        );
        match &parsed[8].state {
            UsageState::Fresh(report) => {
                assert_eq!(report.observed_at.as_deref(), Some("2026-12-30t12:00:05Z"));
                assert_eq!(report.fetched_at.as_deref(), Some("2026-12-30t12:00:05Z"));
            }
            other => panic!("expected Fresh for valid-lower-t, got {other:?}"),
        }
    }

    #[test]
    fn cached_last_successful_preserves_both_successful_at_and_last_successful_fetched_at() {
        let raw = json!([{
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
        }]);
        let parsed = parse_paseo_usage_json(raw);
        assert_eq!(parsed.len(), 1);
        assert!(!parsed[0].reading_timestamp_invalid);
        assert_eq!(
            parsed[0].cached_fetched_at.as_deref(),
            Some("2026-12-30T12:05:00Z")
        );
        match &parsed[0].state {
            UsageState::Stale { report, .. } => {
                assert_eq!(report.observed_at, None);
                assert_eq!(report.fetched_at.as_deref(), Some("2026-12-30T12:05:00Z"));
                assert_eq!(
                    report.successful_at.as_deref(),
                    Some("2026-12-30T11:50:00Z"),
                    "lastSuccessful.fetchedAt must never overwrite a present outer successfulAt"
                );
            }
            other => panic!("expected Stale cached report, got {other:?}"),
        }
    }

    #[test]
    fn refresh_deferred_missing_blank_or_malformed_retry_at_never_becomes_fresh() {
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
            let raw = json!([{
                "id": "openrouter-key:deferred-bad",
                "sourceId": "openrouter-key",
                "sourceLabel": "OpenRouter",
                "fetchedAt": "2026-12-30T12:00:05Z",
                "refreshDeferred": deferred_value,
                "report": {
                    "status": "available",
                    "observedAt": "2026-12-30T12:00:05Z",
                    "balances": [{ "id": "credits", "label": "Remaining", "unit": "usd", "remaining": 50.0 }]
                }
            }]);
            let parsed = parse_paseo_usage_json(raw);
            assert_eq!(parsed.len(), 1, "expected 1 observation for {label}");
            assert!(
                parsed[0].reading_timestamp_invalid,
                "expected reading_timestamp_invalid for {label}"
            );
            match &parsed[0].state {
                UsageState::RateLimited {
                    retry_at,
                    cached: Some(report),
                } => {
                    assert_eq!(*retry_at, None, "expected None retry_at for {label}");
                    assert!(report.is_stale, "cached report must be stale for {label}");
                }
                other => {
                    panic!("expected RateLimited (never Fresh) for {label}, got {other:?}")
                }
            }
        }
    }
}
