//! Fail-closed classification of verified infrastructure-only reviewer failures.
//!
//! When a hosted reviewer sandbox cannot check out or inspect the candidate diff
//! because its isolated `buzz-job-git` socket is missing (`missing_socket`), the
//! reviewer legitimately emits a valid structured `escalate` verdict. This module
//! verifies strictly from persisted structured review evidence whether an
//! escalation was purely a reviewer checkout infrastructure failure with zero
//! substantive code, scope, decision, or test-integrity objections.
//!
//! Recovery never grants approval, promotion, or merge authority: it only
//! authorizes one bounded explicit `resume_pr` transition back into full
//! verification and a fresh independent review on the exact same head.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Verified category of infrastructure-only reviewer failure that prevented
/// inspecting the candidate diff without raising any substantive objection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewerInfraFailureKind {
    /// Isolated `buzz-job-git` / `/run/buzz-tools` socket was missing or
    /// inaccessible (`missing_socket`), preventing reviewer checkout.
    MissingReviewerCheckoutSocket,
}

impl ReviewerInfraFailureKind {
    /// Canonical stable snake_case identifier for audit details.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MissingReviewerCheckoutSocket => "missing_reviewer_checkout_socket",
        }
    }
}

/// Proof that a persisted `review` round's `escalate` verdict was strictly an
/// infrastructure-only reviewer failure with zero substantive objections.
///
/// Can only be constructed by [`classify_reviewer_infra_escalation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedReviewerInfraEscalation {
    kind: ReviewerInfraFailureKind,
}

impl VerifiedReviewerInfraEscalation {
    /// Returns the verified infrastructure failure category.
    pub const fn kind(&self) -> ReviewerInfraFailureKind {
        self.kind
    }
}

/// Strictly classifies a persisted `rounds.detail` JSON payload from a
/// `kind = 'review'`, `outcome = 'escalate'` round.
///
/// Returns `Some(VerifiedReviewerInfraEscalation)` ONLY when:
/// - The JSON parses strictly without duplicate object keys.
/// - Every review role present (`verdict`, `primary`, `second_review`,
///   `specialists`) is free of substantive objections (`changes`, scope
///   rejection, unhonored decisions, weakened/hardcoded test integrity, failed
///   `review_checks`/`browser_criteria`, active `disputes`, `tie_breaker`, or
///   any non-infrastructure finding).
/// - Positive structured evidence proves a verified reviewer checkout socket
///   infrastructure failure (`missing_socket` / `/run/buzz-tools` / `job-git.sock`).
///
/// Fails closed (`None`) on any malformed, duplicate-key, ambiguous, mixed, or
/// substantive review record.
pub fn classify_reviewer_infra_escalation(
    detail_json: &str,
) -> Option<VerifiedReviewerInfraEscalation> {
    let parsed = crate::expediter::parse_json_no_duplicate_keys(detail_json).ok()?;
    let root = parsed.as_object()?;

    // Active disputes or tie-breaker adjudication are always substantive.
    if let Some(disputes) = root.get("disputes") {
        if !disputes.is_null() && !disputes.as_array().is_some_and(Vec::is_empty) {
            return None;
        }
    }
    if root.get("tie_breaker").is_some_and(|v| !v.is_null()) {
        return None;
    }

    let verdict_obj = root.get("verdict")?.as_object()?;
    let kind = validate_infra_verdict_object(verdict_obj)?;

    // Check `primary` sub-record if present.
    if let Some(primary) = root.get("primary") {
        if !primary.is_null() {
            validate_sub_review_record(primary, ReviewRole::Primary)?;
        }
    }

    // Check `second_review` sub-record if present; mixed primary+secondary fails closed.
    if let Some(second) = root.get("second_review") {
        if !second.is_null() {
            validate_sub_review_record(second, ReviewRole::Second)?;
        }
    }

    // Check `specialists` sub-records if present; any substantive specialist fails closed.
    if let Some(specialists) = root.get("specialists") {
        if !specialists.is_null() {
            let items = specialists.as_array()?;
            for item in items {
                validate_specialist_record(item)?;
            }
        }
    }

    Some(VerifiedReviewerInfraEscalation { kind })
}

enum ReviewRole {
    Primary,
    Second,
}

fn validate_sub_review_record(value: &Value, role: ReviewRole) -> Option<()> {
    let obj = value.as_object()?;
    if obj.get("decision")?.as_str()? != "escalate" {
        return None;
    }
    // The pipeline stores primary findings directly and a nested second verdict.
    // Validate both when present, even if the combined verdict looks recoverable.
    if matches!(role, ReviewRole::Primary) || obj.contains_key("findings") {
        for finding in obj.get("findings")?.as_array()? {
            classify_infra_finding(finding)?;
        }
    }
    if matches!(role, ReviewRole::Second) || obj.contains_key("verdict") {
        validate_infra_verdict_object(obj.get("verdict")?.as_object()?)?;
    }
    if let Some(resolutions) = obj.get("dispute_resolutions") {
        if !resolutions.as_array()?.is_empty() {
            return None;
        }
    }
    Some(())
}

fn validate_specialist_record(value: &Value) -> Option<()> {
    let obj = value.as_object()?;
    let verdict = obj.get("verdict").and_then(Value::as_str)?;
    match verdict {
        "pass" => {
            if let Some(findings) = obj.get("findings") {
                if !findings.is_null() && !findings.as_array().is_some_and(Vec::is_empty) {
                    return None;
                }
            }
            Some(())
        }
        "escalate" => {
            let mut evidence = None;
            if let Some(findings) = obj.get("findings") {
                for finding in findings.as_array()? {
                    evidence = Some(classify_infra_finding(finding)?);
                }
            }
            for field in ["error", "summary"] {
                if let Some(value) = obj.get(field).filter(|v| !v.is_null()) {
                    evidence = Some(classify_missing_socket_text(value.as_str()?)?);
                }
            }
            evidence.map(|_| ())
        }
        // Any `changes` or unrecognized specialist verdict fails closed.
        _ => None,
    }
}

fn validate_infra_verdict_object(obj: &Map<String, Value>) -> Option<ReviewerInfraFailureKind> {
    if obj.get("verdict")?.as_str()? != "escalate" {
        return None;
    }
    if !obj.get("within_task_scope")?.as_bool()? {
        return None;
    }
    if let Some(honored) = obj.get("decisions_honored") {
        if !honored.is_null() && honored.as_bool() != Some(true) {
            return None;
        }
    }

    let ti = obj.get("test_integrity")?.as_object()?;
    if ti.get("weakened")?.as_bool()? {
        return None;
    }
    if ti.get("hardcoded_or_special_cased")?.as_bool()? {
        return None;
    }
    let ti_notes = ti.get("notes")?.as_str()?;

    // Any failed deterministic review check or browser criterion is substantive.
    if let Some(checks) = obj.get("review_checks") {
        if !checks.is_null() {
            let map = checks.as_object()?;
            for outcome in map.values() {
                let result = outcome.as_object()?.get("result")?.as_str()?;
                if !matches!(result, "pass" | "na")
                    || outcome.get("proof")?.as_str()?.trim().is_empty()
                {
                    return None;
                }
            }
        }
    }
    if let Some(criteria) = obj.get("browser_criteria") {
        if !criteria.is_null() {
            for entry in criteria.as_object()?.values() {
                let result = entry.as_object()?.get("result")?.as_str()?;
                if result != "pass" || entry.get("observation")?.as_str()?.trim().is_empty() {
                    return None;
                }
            }
        }
    }

    // Evidence in one field must never override an objection in another.
    let mut detected = None;
    for finding in obj.get("findings")?.as_array()? {
        detected = Some(classify_infra_finding(finding)?);
    }
    if let Some(reason) = obj.get("escalation_reason").filter(|v| !v.is_null()) {
        detected = Some(classify_missing_socket_text(reason.as_str()?)?);
    }
    if !ti_notes.trim().is_empty() {
        detected = Some(classify_missing_socket_text(ti_notes)?);
    }
    detected
}

fn classify_infra_finding(value: &Value) -> Option<ReviewerInfraFailureKind> {
    let obj = value.as_object()?;
    // A reviewer that could not check out the repository cannot cite a real source line.
    if obj.get("line")?.as_u64()? != 0 || !obj.get("file")?.as_str()?.is_empty() {
        return None;
    }
    // Any policy rule reference, repeat violation, or deterministic check candidate is substantive.
    if obj.get("rule_ref").is_some_and(|v| !v.is_null()) {
        return None;
    }
    for flag in ["repeat_violation", "deterministic_check_candidate"] {
        if obj.get(flag).is_some_and(|v| v.as_bool() != Some(false)) {
            return None;
        }
    }
    let summary = obj.get("summary")?.as_str()?;
    classify_missing_socket_text(summary)
}

/// Accept complete checkout diagnostics only. A path, a mention of an error
/// code, or a diagnostic followed by arbitrary prose is not proof of failure.
fn classify_missing_socket_text(text: &str) -> Option<ReviewerInfraFailureKind> {
    let lower = text.trim().to_ascii_lowercase();
    let mut message = lower.strip_suffix('.').unwrap_or(&lower);
    if let Some(rest) = message.strip_prefix("cannot check out pr #") {
        let (number, detail) = rest.split_once(": ")?;
        let number = number
            .strip_suffix(" for independent review")
            .unwrap_or(number);
        if !number.bytes().all(|b| b.is_ascii_digit()) || number.parse::<u64>().ok()? == 0 {
            return None;
        }
        message = detail;
    }
    if let Some((failure, explanation)) = message.split_once("; ") {
        if !matches!(
            explanation,
            "verify sandbox tools isolation (missing_socket)"
                | "no checkout available to inspect diff or verify scope"
                | "no checkout available to verify diff or task scope"
        ) {
            return None;
        }
        message = failure;
    }
    let failure = message
        .strip_prefix("unable to inspect diff because ")
        .unwrap_or(message);
    let failure = if let Some((failure, diagnostic)) = failure.split_once(" (") {
        if !socket_unavailable(diagnostic.strip_suffix(')')?) {
            return None;
        }
        failure
    } else {
        failure
    };
    (matches!(
        failure,
        "buzz-job-git failed with missing_socket"
            | "reviewer checkout failed with missing_socket"
            | "checkout failed with missing_socket"
            | "job git socket missing"
            | "job git socket inaccessible"
            | "job git socket path is not a unix socket"
    ) || socket_unavailable(failure))
    .then_some(ReviewerInfraFailureKind::MissingReviewerCheckoutSocket)
}

fn socket_unavailable(message: &str) -> bool {
    let Some((path, error)) = message.split_once(' ') else {
        return false;
    };
    matches!(
        path,
        "/run/buzz-tools/tools.sock"
            | "/run/buzz-tools-observations/job-git.sock"
            | "/run/buzz-observations/job-git.sock"
    ) && matches!(
        error,
        "missing" | "inaccessible" | "unavailable" | "not mounted"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn base_infra_detail() -> Value {
        json!({
            "assignment_version": 1,
            "role": "review",
            "verdict": {
                "verdict": "escalate",
                "findings": [
                    {
                        "severity": "blocker",
                        "file": "",
                        "line": 0,
                        "summary": "Cannot check out PR #306 for independent review: buzz-job-git failed with missing_socket (/run/buzz-tools-observations/job-git.sock unavailable)."
                    }
                ],
                "test_integrity": {
                    "weakened": false,
                    "hardcoded_or_special_cased": false,
                    "notes": "Unable to inspect diff because reviewer checkout failed with missing_socket."
                },
                "within_task_scope": true,
                "decisions_honored": true
            }
        })
    }

    #[test]
    fn primary_and_second_evidence_cannot_hide_an_objection() {
        let mut detail = base_infra_detail();
        detail["primary"] = json!({"decision":"escalate","findings":detail["verdict"]["findings"]});
        detail["second_review"] = json!({"decision":"escalate","verdict":detail["verdict"]});
        assert!(classify_reviewer_infra_escalation(&detail.to_string()).is_some());
        for field in ["primary", "second_review"] {
            let mut malformed = detail.clone();
            malformed[field] = json!({"decision":"escalate"});
            assert!(classify_reviewer_infra_escalation(&malformed.to_string()).is_none());
        }
        for (field, value) in [
            ("summary", json!("Missing documentation")),
            ("file", json!("src/lib.rs")),
            ("line", json!(2)),
            ("repeat_violation", json!("false")),
            ("deterministic_check_candidate", json!(true)),
        ] {
            let mut mixed = detail.clone();
            mixed["primary"]["findings"][0][field] = value;
            assert!(
                classify_reviewer_infra_escalation(&mixed.to_string()).is_none(),
                "{field}"
            );
        }
    }

    #[test]
    fn check_and_browser_outcomes_must_match_the_persisted_maps() {
        let mut detail = base_infra_detail();
        detail["verdict"]["review_checks"] =
            json!({"lint":{"result":"na","proof":"outside scope"}});
        detail["verdict"]["browser_criteria"] =
            json!({"view":{"result":"pass","observation":"verified"}});
        assert!(classify_reviewer_infra_escalation(&detail.to_string()).is_some());
        for result in ["changes", "blocked", "na", "unknown"] {
            let mut rejected = detail.clone();
            rejected["verdict"]["browser_criteria"]["view"]["result"] = json!(result);
            assert!(classify_reviewer_infra_escalation(&rejected.to_string()).is_none());
        }
        for (key, invalid) in [
            ("browser_criteria", json!([{"result":"pass"}])),
            ("browser_criteria", json!({"view":{"result":"pass"}})),
            (
                "review_checks",
                json!({"lint":{"result":"unknown","proof":"ok"}}),
            ),
        ] {
            let mut rejected = detail.clone();
            rejected["verdict"][key] = invalid;
            assert!(classify_reviewer_infra_escalation(&rejected.to_string()).is_none());
        }
    }

    #[test]
    fn accepts_verified_missing_socket_escalation_with_finding() {
        let raw = serde_json::to_string(&base_infra_detail()).unwrap();
        let proof = classify_reviewer_infra_escalation(&raw).expect("should classify");
        assert_eq!(
            proof.kind(),
            ReviewerInfraFailureKind::MissingReviewerCheckoutSocket
        );
    }

    #[test]
    fn accepts_verified_missing_socket_escalation_with_empty_findings_and_notes() {
        let mut detail = base_infra_detail();
        detail["verdict"]["findings"] = json!([]);
        detail["verdict"]["test_integrity"]["notes"] =
            json!("job Git socket missing; verify sandbox tools isolation (missing_socket)");
        let raw = serde_json::to_string(&detail).unwrap();
        assert!(classify_reviewer_infra_escalation(&raw).is_some());
    }

    #[test]
    fn escalation_requires_an_unambiguous_socket_failure_in_every_claim() {
        for text in [
            "Checkout succeeded via /run/buzz-tools/tools.sock. The migration drops existing orders.",
            "/run/buzz-tools/tools.sock",
            "missing_socket was resolved",
            "job Git socket missing; the migration drops existing orders",
            "Reviewer checkout failed with missing_socket. I also found an incorrect total.",
            "buzz-job-git failed with missing_socket (/run/buzz-tools/tools.sock available)",
        ] {
            for pointer in ["/verdict/findings/0/summary", "/verdict/test_integrity/notes", "/verdict/escalation_reason"] {
                let mut detail = base_infra_detail();
                detail["verdict"]["escalation_reason"] = Value::Null;
                *detail.pointer_mut(pointer).unwrap() = json!(text);
                assert!(classify_reviewer_infra_escalation(&detail.to_string()).is_none(), "{pointer}: {text}");
            }
        }
        assert!(classify_missing_socket_text("/run/buzz-tools/tools.sock unavailable").is_some());
    }

    #[test]
    fn rejects_substantive_changes_and_mixed_findings() {
        // Mixed: one infra finding + one substantive finding -> fail closed.
        let mut mixed = base_infra_detail();
        mixed["verdict"]["findings"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "severity": "minor",
                "file": "src/auth.rs",
                "line": 0,
                "summary": "Missing input validation on token header"
            }));
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&mixed).unwrap()).is_none()
        );

        // Non-zero source line -> fail closed.
        let mut with_line = base_infra_detail();
        with_line["verdict"]["findings"][0]["line"] = json!(42);
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&with_line).unwrap())
                .is_none()
        );

        // `changes` verdict -> fail closed.
        let mut changes = base_infra_detail();
        changes["verdict"]["verdict"] = json!("changes");
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&changes).unwrap()).is_none()
        );

        // Rule ref present -> fail closed.
        let mut rule_ref = base_infra_detail();
        rule_ref["verdict"]["findings"][0]["rule_ref"] = json!("SEC-001");
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&rule_ref).unwrap())
                .is_none()
        );
    }

    #[test]
    fn rejects_scope_decision_test_integrity_dispute_and_specialist_objections() {
        let mut out_of_scope = base_infra_detail();
        out_of_scope["verdict"]["within_task_scope"] = json!(false);
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&out_of_scope).unwrap())
                .is_none()
        );

        let mut unhonored = base_infra_detail();
        unhonored["verdict"]["decisions_honored"] = json!(false);
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&unhonored).unwrap())
                .is_none()
        );

        let mut weakened = base_infra_detail();
        weakened["verdict"]["test_integrity"]["weakened"] = json!(true);
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&weakened).unwrap())
                .is_none()
        );

        let mut failed_check = base_infra_detail();
        failed_check["verdict"]["review_checks"] = json!({"c1": {"result": "fail"}});
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&failed_check).unwrap())
                .is_none()
        );

        let mut disputed = base_infra_detail();
        disputed["disputes"] = json!([{"id": "d1"}]);
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&disputed).unwrap())
                .is_none()
        );

        let mut specialist_changes = base_infra_detail();
        specialist_changes["specialists"] = json!([{"verdict": "changes", "findings": []}]);
        assert!(classify_reviewer_infra_escalation(
            &serde_json::to_string(&specialist_changes).unwrap()
        )
        .is_none());
    }

    #[test]
    fn rejects_duplicate_keys_and_free_text_approval_claims() {
        let dup = r#"{"verdict":{"verdict":"changes","verdict":"escalate","findings":[{"severity":"blocker","file":"","line":0,"summary":"missing_socket"}],"test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":""},"within_task_scope":true}}"#;
        assert!(classify_reviewer_infra_escalation(dup).is_none());

        let mut free_text = base_infra_detail();
        free_text["verdict"]["findings"][0]["summary"] =
            json!("Looks good to me, owner approved in chat, please promote PR.");
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&free_text).unwrap())
                .is_none()
        );
    }

    #[test]
    fn rejects_legacy_gk306_empty_findings_with_within_task_scope_false_placeholder() {
        // Realistic Ghost Kitchen #306 escalate shape: valid structured `escalate`,
        // `findings: []`, `within_task_scope: false` placeholder, and `missing_socket`
        // + no checkout in `test_integrity.notes`. Must fail closed so free text never
        // overrides the structured `within_task_scope = false` boolean.
        let gk306_legacy = json!({
            "assignment_version": 1,
            "role": "review",
            "verdict": {
                "verdict": "escalate",
                "findings": [],
                "test_integrity": {
                    "weakened": false,
                    "hardcoded_or_special_cased": false,
                    "notes": "Cannot check out PR #306 for independent review: buzz-job-git failed with missing_socket (/run/buzz-tools-observations/job-git.sock unavailable); no checkout available to inspect diff or verify scope."
                },
                "within_task_scope": false
            }
        });
        assert!(
            classify_reviewer_infra_escalation(&serde_json::to_string(&gk306_legacy).unwrap())
                .is_none()
        );
    }
}
