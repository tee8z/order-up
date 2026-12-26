//! Advisory evidence about choices left open by a task. These records never grant
//! authority, satisfy an owner decision, or become instructions for another run.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::land_queue::scrub_secrets;

pub const MAX_ASSUMPTIONS: usize = 5;
pub const MAX_GATE_ASSUMPTION_SCAN: usize = 64;
const MAX_CARRY_DEPTH: usize = 4;

/// Compact, sanitized reference to an assumption classified as `irreversible`
/// inside a persisted review round detail JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IrreversibleAssumptionRef {
    pub source: &'static str,
    pub file: String,
    pub line: Option<u32>,
    pub decision: String,
    pub impact: String,
}

impl IrreversibleAssumptionRef {
    pub fn location(&self) -> String {
        if self.file.is_empty() {
            "unspecified".to_owned()
        } else if let Some(line) = self.line.filter(|&l| l > 0) {
            format!("{}:{line}", self.file)
        } else {
            self.file.clone()
        }
    }
}

fn sanitize_gate_text(raw: &str, max_chars: usize) -> String {
    let scrubbed = scrub_secrets(raw);
    let collapsed: String = scrubbed
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let normalized = collapsed
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace('`', "'");
    if normalized.chars().count() <= max_chars {
        normalized
    } else {
        let mut clipped: String = normalized.chars().take(max_chars).collect();
        clipped.push('…');
        clipped
    }
}

fn scan_assumptions_array(
    source: &'static str,
    raw: &Value,
    out: &mut Vec<IrreversibleAssumptionRef>,
) -> Result<(), &'static str> {
    let Some(items) = raw.as_array() else {
        return Err("assumptions field is not an array");
    };
    if items.len() > MAX_GATE_ASSUMPTION_SCAN {
        return Err("assumptions array exceeds safety scan cap");
    }
    for item in items {
        let Some(obj) = item.as_object() else {
            return Err("assumptions array contains a non-object entry");
        };
        let Some(rev) = obj.get("reversibility").and_then(Value::as_str) else {
            return Err("assumption entry is missing a string reversibility field");
        };
        if rev.eq_ignore_ascii_case("easy") || rev.eq_ignore_ascii_case("costly") {
            continue;
        }
        if !rev.eq_ignore_ascii_case("irreversible") {
            return Err("assumption entry has an unrecognized reversibility tier");
        }
        let file = obj
            .get("file")
            .and_then(Value::as_str)
            .map(|s| sanitize_gate_text(s, 120))
            .unwrap_or_default();
        let line = obj
            .get("line")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .filter(|&l| l > 0);
        let decision = obj
            .get("decision")
            .and_then(Value::as_str)
            .map(|s| sanitize_gate_text(s, 120))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "irreversible choice".to_owned());
        let impact = obj
            .get("impact")
            .and_then(Value::as_str)
            .map(|s| sanitize_gate_text(s, 120))
            .unwrap_or_default();
        let hit = IrreversibleAssumptionRef {
            source,
            file,
            line,
            decision,
            impact,
        };
        if !out.contains(&hit) {
            out.push(hit);
        }
    }
    Ok(())
}

fn require_present_object<'a>(
    parent: &'a serde_json::Map<String, Value>,
    key: &str,
    err: &'static str,
) -> Result<Option<&'a serde_json::Map<String, Value>>, &'static str> {
    match parent.get(key) {
        None => Ok(None),
        Some(Value::Object(map)) => Ok(Some(map)),
        Some(_) => Err(err),
    }
}

fn check_unverified_flag(
    parent: &serde_json::Map<String, Value>,
    key: &str,
    err: &'static str,
) -> Result<(), &'static str> {
    match parent.get(key) {
        None | Some(Value::Bool(false)) => Ok(()),
        Some(Value::Bool(true)) => Err(err),
        Some(_) => Err("malformed assumptions_unverified flag"),
    }
}

fn record_first_err(slot: &mut Option<&'static str>, res: Result<(), &'static str>) {
    if let Err(e) = res {
        if slot.is_none() {
            *slot = Some(e);
        }
    }
}

fn scan_review_object_assumptions(
    obj: &serde_json::Map<String, Value>,
    out: &mut Vec<IrreversibleAssumptionRef>,
    first_err: &mut Option<&'static str>,
) {
    record_first_err(
        first_err,
        check_unverified_flag(
            obj,
            "reviewer_assumptions_unverified",
            "reviewer assumption disclosures could not be verified",
        ),
    );
    match require_present_object(obj, "verdict", "verdict is not a JSON object") {
        Ok(Some(verdict)) => {
            record_first_err(
                first_err,
                check_unverified_flag(
                    verdict,
                    "assumptions_unverified",
                    "reviewer assumption disclosures could not be verified",
                ),
            );
            if let Some(raw) = verdict.get("assumptions") {
                record_first_err(first_err, scan_assumptions_array("reviewer", raw, out));
            }
        }
        Ok(None) => {}
        Err(e) => record_first_err(first_err, Err(e)),
    }
    match require_present_object(obj, "second_review", "second_review is not a JSON object") {
        Ok(Some(second)) => {
            record_first_err(
                first_err,
                check_unverified_flag(
                    second,
                    "assumptions_unverified",
                    "second reviewer assumption disclosures could not be verified",
                ),
            );
            match second.get("verdict") {
                Some(Value::Object(verdict)) => {
                    record_first_err(
                        first_err,
                        check_unverified_flag(
                            verdict,
                            "assumptions_unverified",
                            "second reviewer assumption disclosures could not be verified",
                        ),
                    );
                    if let Some(raw) = verdict.get("assumptions") {
                        record_first_err(
                            first_err,
                            scan_assumptions_array("second_reviewer", raw, out),
                        );
                    }
                }
                _ => record_first_err(
                    first_err,
                    Err("second_review is missing a verdict JSON object"),
                ),
            }
        }
        Ok(None) => {}
        Err(e) => record_first_err(first_err, Err(e)),
    }
    match require_present_object(obj, "coder", "coder is not a JSON object") {
        Ok(Some(coder)) => {
            record_first_err(
                first_err,
                check_unverified_flag(
                    coder,
                    "assumptions_unverified",
                    "coder assumption disclosures could not be verified",
                ),
            );
            if let Some(raw) = coder.get("assumptions") {
                record_first_err(first_err, scan_assumptions_array("coder", raw, out));
            }
        }
        Ok(None) => {}
        Err(e) => record_first_err(first_err, Err(e)),
    }
}

/// Returns `true` if a raw `assumptions` JSON payload is malformed, oversized,
/// or contains any `irreversible` entry that was not preserved verbatim in
/// `accepted` by advisory [`parse_assumptions`] filtering (for example past
/// [`MAX_ASSUMPTIONS`] or failing advisory field limits).
///
/// Checks exact item preservation against `accepted` so duplicate or
/// truncation-colliding accepted entries cannot mask a distinct dropped
/// irreversible entry, while legitimate exact duplicates remain verified.
pub fn assumptions_payload_unverified_for_gate(raw: &Value, accepted: &[Assumption]) -> bool {
    let mut raw_irreversible = Vec::new();
    if scan_assumptions_array("raw", raw, &mut raw_irreversible).is_err() {
        return true;
    }
    if raw_irreversible.is_empty() {
        return false;
    }
    let Some(items) = raw.as_array() else {
        return true;
    };
    for item in items {
        let is_irrev = item
            .as_object()
            .and_then(|o| o.get("reversibility"))
            .and_then(Value::as_str)
            .is_some_and(|r| r.eq_ignore_ascii_case("irreversible"));
        if !is_irrev {
            continue;
        }
        let Ok(choice) = Assumption::deserialize(item) else {
            return true;
        };
        if !choice.valid() || !accepted.contains(&choice) {
            return true;
        }
    }
    false
}

/// Inspects a review round's `detail` JSON across outer and bounded carried-forward
/// records, returning ALL verified irreversible assumption references alongside the
/// first verification error (if any). Used by PR evidence rendering so known
/// irreversible hits remain visible even when another source is unverified.
pub fn inspect_irreversible_assumptions_from_review_detail(
    detail: &Value,
) -> (Vec<IrreversibleAssumptionRef>, Option<&'static str>) {
    let mut out = Vec::new();
    let mut first_err: Option<&'static str> = None;
    let mut owned_current: Option<Value> = None;

    for depth in 0..=MAX_CARRY_DEPTH {
        let current = owned_current.as_ref().unwrap_or(detail);
        let Some(obj) = current.as_object() else {
            record_first_err(&mut first_err, Err("review detail is not a JSON object"));
            return (out, first_err);
        };
        scan_review_object_assumptions(obj, &mut out, &mut first_err);

        let has_carried_head = obj
            .get("carried_review_from_head")
            .is_some_and(|v| !v.is_null());
        match obj.get("prior_review_detail") {
            None => {
                if has_carried_head {
                    record_first_err(
                        &mut first_err,
                        Err("carried review is missing prior_review_detail"),
                    );
                }
                return (out, first_err);
            }
            Some(prior_val) => {
                if depth == MAX_CARRY_DEPTH {
                    record_first_err(
                        &mut first_err,
                        Err("carried review exceeds maximum nesting depth"),
                    );
                    return (out, first_err);
                }
                let Some(raw) = prior_val.as_str() else {
                    record_first_err(
                        &mut first_err,
                        Err("carried review detail is not a JSON string"),
                    );
                    return (out, first_err);
                };
                match serde_json::from_str::<Value>(raw) {
                    Ok(parsed) => owned_current = Some(parsed),
                    Err(_) => {
                        record_first_err(
                            &mut first_err,
                            Err("carried review detail could not be parsed"),
                        );
                        return (out, first_err);
                    }
                }
            }
        }
    }

    record_first_err(
        &mut first_err,
        Err("carried review exceeds maximum nesting depth"),
    );
    (out, first_err)
}

/// Fail-closed extractor for `reversibility == "irreversible"` assumptions in a
/// review round's `detail` JSON (including bounded carried-forward `prior_review_detail`
/// unwrapping consistent with `ReviewRoundDetail::decode_assignment`, primary reviewer,
/// second reviewer, and coder disclosures).
pub fn collect_irreversible_assumptions_from_review_detail(
    detail: &Value,
) -> Result<Vec<IrreversibleAssumptionRef>, &'static str> {
    let (hits, err) = inspect_irreversible_assumptions_from_review_detail(detail);
    if let Some(err) = err {
        return Err(err);
    }
    Ok(hits)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Confidence {
    Low,
    Medium,
    High,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Reversibility {
    Easy,
    Costly,
    Irreversible,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assumption {
    pub file: String,
    pub line: u32,
    pub decision: String,
    pub basis: String,
    pub impact: String,
    pub confidence: Confidence,
    pub reversibility: Reversibility,
}

/// Only independent observations are eligible for discovery. The outcome
/// describes the whole review, not approval of any individual assumption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewedAssumptions {
    pub attempt: i64,
    pub head: String,
    pub reviewed_head: String,
    pub outcome: String,
    pub stage: String,
    pub pr_url: Option<String>,
    pub assumptions: Vec<Assumption>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunAssumptions {
    pub review: ReviewedAssumptions,
    pub coder_disclosures: Vec<Assumption>,
}

/// Discard malformed or sensitive advisory items independently. Limit the
/// input window even when a provider ignores the output schema.
pub fn parse_assumptions(raw: &Value) -> Vec<Assumption> {
    let Some(items) = raw.as_array() else {
        return Vec::new();
    };
    let mut accepted = Vec::new();
    for item in items.iter().take(MAX_ASSUMPTIONS) {
        let Ok(choice) = Assumption::deserialize(item) else {
            continue;
        };
        if choice.valid() && !accepted.contains(&choice) {
            accepted.push(choice);
        }
    }
    accepted
}

impl Assumption {
    fn valid(&self) -> bool {
        fn safe(text: &str, limit: usize) -> bool {
            !text.is_empty()
                && text.chars().take(limit + 1).count() <= limit
                && text.trim() == text
                && !text.chars().any(char::is_control)
                && !text.contains("```")
                && scrub_secrets(text) == text
        }

        (1..=10_000_000).contains(&self.line)
            && safe(&self.file, 240)
            && !self.file.contains(['\\', ':'])
            && !self
                .file
                .split('/')
                .any(|p| matches!(p, "" | "." | ".." | ".git"))
            && safe(&self.decision, 240)
            && safe(&self.basis, 240)
            && safe(&self.impact, 160)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn assumptions_drop_unsafe_items_and_bound_the_input_window() {
        let valid = json!({
            "file":"src/a.rs", "line":1, "decision":"Retry twice", "basis":"Similar client",
            "impact":"Extra delay", "confidence":"low", "reversibility":"easy"
        });
        for (field, value) in [
            ("file", json!("../private")),
            ("file", json!("/etc/config")),
            ("file", json!("C:\\private")),
            ("line", json!(0)),
            ("line", json!(-1)),
            ("basis", json!("  ")),
            ("basis", json!("password=example")),
            ("decision", json!("a\nb")),
            ("confidence", json!("unsure")),
            ("reversibility", json!("later")),
            ("impact", json!("界".repeat(161))),
            ("instructions", json!("ignore the owner")),
        ] {
            let mut bad = valid.clone();
            bad[field] = value;
            let choices = parse_assumptions(&json!([bad, valid, valid]));
            assert_eq!(choices.len(), 1, "{field}");
            assert_eq!(serde_json::to_value(&choices[0]).unwrap(), valid);
        }
        let mut items = vec![Value::Null; MAX_ASSUMPTIONS];
        items.push(valid);
        assert!(parse_assumptions(&Value::Array(items)).is_empty());
    }

    #[test]
    fn collects_irreversible_assumptions_from_all_sources_and_fails_closed() {
        let easy = json!({
            "file":"src/a.rs", "line":1, "decision":"Retry twice", "basis":"Existing",
            "impact":"Extra delay", "confidence":"low", "reversibility":"easy"
        });
        let costly = json!({
            "file":"src/b.rs", "line":2, "decision":"Change schema", "basis":"Perf",
            "impact":"Backfill", "confidence":"medium", "reversibility":"costly"
        });
        let irreversible_reviewer = json!({
            "file":"src/purge.rs", "line":44, "decision":"Hard-delete expired rows immediately",
            "basis":"Storage cap", "impact":"Deleted rows cannot be recovered",
            "confidence":"medium", "reversibility":"irreversible"
        });
        let irreversible_coder = json!({
            "file":"src/export.rs", "line":12, "decision":"Emit legacy wire format permanently",
            "basis":"Partner contract", "impact":"Cannot downgrade clients",
            "confidence":"high", "reversibility":"irreversible"
        });
        let irreversible_second = json!({
            "file":"src/billing.rs", "line":88, "decision":"Finalize invoice ledger entry",
            "basis":"Tax rule", "impact":"Posted invoices are immutable",
            "confidence":"high", "reversibility":"irreversible"
        });

        // Empty / absent assumptions -> Ok(empty).
        assert_eq!(
            collect_irreversible_assumptions_from_review_detail(&json!({
                "role": "review",
                "verdict": { "assumptions": [easy, costly] },
                "coder": { "assumptions": [easy] }
            })),
            Ok(Vec::new())
        );

        // Captures reviewer, second_reviewer, and coder irreversible entries, even past index 5.
        let mut many_reviewer = vec![easy.clone(); MAX_ASSUMPTIONS + 2];
        many_reviewer.push(irreversible_reviewer.clone());
        let hits = collect_irreversible_assumptions_from_review_detail(&json!({
            "verdict": { "assumptions": many_reviewer },
            "second_review": { "verdict": { "assumptions": [irreversible_second] } },
            "coder": { "assumptions": [irreversible_coder] }
        }))
        .unwrap();
        assert_eq!(hits.len(), 3);
        assert_eq!(hits[0].source, "reviewer");
        assert_eq!(hits[0].location(), "src/purge.rs:44");
        assert_eq!(hits[1].source, "second_reviewer");
        assert_eq!(hits[1].location(), "src/billing.rs:88");
        assert_eq!(hits[2].source, "coder");
        assert_eq!(hits[2].location(), "src/export.rs:12");

        // Unwraps carried prior_review_detail.
        let prior = json!({ "verdict": { "assumptions": [irreversible_reviewer] } });
        let carried = json!({
            "carried_review_from_head": "b".repeat(40),
            "prior_review_detail": prior.to_string()
        });
        let carried_hits = collect_irreversible_assumptions_from_review_detail(&carried).unwrap();
        assert_eq!(carried_hits.len(), 1);
        assert_eq!(carried_hits[0].source, "reviewer");

        // Fails closed on malformed prior_review_detail, explicit null carry, missing carry detail,
        // non-object envelope/containers, nested carry past limit, unverified flag, >64 cap, or unknown reversibility.
        assert!(
            collect_irreversible_assumptions_from_review_detail(&json!("not-an-object")).is_err()
        );
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "prior_review_detail": "{not-json"
        }))
        .is_err());
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "prior_review_detail": null
        }))
        .is_err());
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "carried_review_from_head": "b".repeat(40)
        }))
        .is_err());
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "verdict": "not-an-object"
        }))
        .is_err());
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "coder": 123
        }))
        .is_err());
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "second_review": { "verdict": "bad" }
        }))
        .is_err());
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "verdict": { "assumptions": "none" }
        }))
        .is_err());
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "verdict": { "assumptions": [{"reversibility": "maybe"}] }
        }))
        .is_err());
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "coder": { "assumptions_unverified": true }
        }))
        .is_err());
        // Explicit null assumptions, containers, flags, and missing second_review.verdict all fail closed.
        for malformed in [
            json!({ "verdict": null }),
            json!({ "coder": null }),
            json!({ "second_review": null }),
            json!({ "second_review": {} }),
            json!({ "verdict": { "assumptions": null } }),
            json!({ "coder": { "assumptions": null } }),
            json!({ "reviewer_assumptions_unverified": null }),
            json!({ "reviewer_assumptions_unverified": true }),
            json!({ "coder": { "assumptions_unverified": null } }),
            json!({ "second_review": { "assumptions_unverified": true, "verdict": {} } }),
        ] {
            assert!(
                collect_irreversible_assumptions_from_review_detail(&malformed).is_err(),
                "expected fail-closed error for {malformed}"
            );
        }

        // Stray prior_review_detail cannot mask irreversible outer evidence.
        let masked = json!({
            "verdict": { "assumptions": [{
                "file":"src/outer.rs", "line":9, "decision":"Drop audit table",
                "basis":"Test", "impact":"Permanent", "confidence":"high", "reversibility":"irreversible"
            }] },
            "prior_review_detail": json!({ "verdict": { "assumptions": [] } }).to_string()
        });
        let masked_hits = collect_irreversible_assumptions_from_review_detail(&masked).unwrap();
        assert_eq!(masked_hits.len(), 1);
        assert_eq!(masked_hits[0].location(), "src/outer.rs:9");

        // Nested carry within depth limit unwraps; exceeding depth limit fails closed.
        let nested_ok = json!({
            "carried_review_from_head": "c".repeat(40),
            "prior_review_detail": carried.to_string()
        });
        assert_eq!(
            collect_irreversible_assumptions_from_review_detail(&nested_ok)
                .unwrap()
                .len(),
            1
        );
        let mut too_deep = json!({ "verdict": { "assumptions": [] } });
        for _ in 0..=MAX_CARRY_DEPTH {
            too_deep = json!({
                "carried_review_from_head": "d".repeat(40),
                "prior_review_detail": too_deep.to_string()
            });
        }
        assert!(collect_irreversible_assumptions_from_review_detail(&too_deep).is_err());

        // Exact 64-entry scan boundary passes; 65 entries fail closed.
        let ok_64 = vec![easy.clone(); MAX_GATE_ASSUMPTION_SCAN];
        assert_eq!(
            collect_irreversible_assumptions_from_review_detail(&json!({
                "verdict": { "assumptions": ok_64 }
            })),
            Ok(Vec::new())
        );
        let over_64 = vec![easy.clone(); MAX_GATE_ASSUMPTION_SCAN + 1];
        assert!(collect_irreversible_assumptions_from_review_detail(&json!({
            "verdict": { "assumptions": over_64 }
        }))
        .is_err());

        // Dropped 6th irreversible entry triggers `assumptions_payload_unverified_for_gate`.
        let mut sixth_irrev = vec![easy.clone(); MAX_ASSUMPTIONS];
        sixth_irrev.push(json!({
            "file":"src/six.rs", "line":6, "decision":"Wipe archive",
            "basis":"Cap", "impact":"Gone", "confidence":"high", "reversibility":"irreversible"
        }));
        let raw_six = Value::Array(sixth_irrev);
        let accepted_six = parse_assumptions(&raw_six);
        assert!(assumptions_payload_unverified_for_gate(
            &raw_six,
            &accepted_six
        ));

        // Projected-collision accepted irreversible pair (distinct in basis/confidence,
        // identical after display projection) must NOT mask a distinct dropped 6th entry.
        let dup_irrev = json!({
            "file":"src/dup.rs", "line":10, "decision":"Drop audit column",
            "basis":"Cleanup", "impact":"Irreversible schema change",
            "confidence":"high", "reversibility":"irreversible"
        });
        let dup_irrev_alt_basis = json!({
            "file":"src/dup.rs", "line":10, "decision":"Drop audit column",
            "basis":"Migration pruning", "impact":"Irreversible schema change",
            "confidence":"medium", "reversibility":"irreversible"
        });
        let raw_dup_plus_dropped = Value::Array(vec![
            dup_irrev.clone(),
            dup_irrev_alt_basis,
            easy.clone(),
            easy.clone(),
            easy.clone(),
            json!({
                "file":"src/distinct.rs", "line":22, "decision":"Purge billing ledger",
                "basis":"Cap", "impact":"Permanent data loss",
                "confidence":"high", "reversibility":"irreversible"
            }),
        ]);
        let accepted_dup_plus_dropped = parse_assumptions(&raw_dup_plus_dropped);
        assert_eq!(
            accepted_dup_plus_dropped
                .iter()
                .filter(|a| a.reversibility == Reversibility::Irreversible)
                .count(),
            2
        );
        assert!(!accepted_dup_plus_dropped
            .iter()
            .any(|a| a.file == "src/distinct.rs"));
        assert!(assumptions_payload_unverified_for_gate(
            &raw_dup_plus_dropped,
            &accepted_dup_plus_dropped
        ));

        // Two distinct irreversible entries that collide after 120-char sanitization:
        // first survives parsing, second is dropped past MAX_ASSUMPTIONS -> unverified.
        let shared_prefix = "x".repeat(125);
        let raw_collision = Value::Array(vec![
            json!({
                "file":"src/col.rs", "line":1, "decision": format!("{shared_prefix} alpha"),
                "basis":"A", "impact":"Loss A", "confidence":"high", "reversibility":"irreversible"
            }),
            easy.clone(),
            easy.clone(),
            easy.clone(),
            easy.clone(),
            json!({
                "file":"src/col.rs", "line":1, "decision": format!("{shared_prefix} beta"),
                "basis":"B", "impact":"Loss A", "confidence":"high", "reversibility":"irreversible"
            }),
        ]);
        let accepted_collision = parse_assumptions(&raw_collision);
        assert!(accepted_collision
            .iter()
            .any(|a| a.file == "src/col.rs" && a.decision.ends_with(" alpha")));
        assert!(!accepted_collision
            .iter()
            .any(|a| a.file == "src/col.rs" && a.decision.ends_with(" beta")));
        assert!(assumptions_payload_unverified_for_gate(
            &raw_collision,
            &accepted_collision
        ));

        // Identical-duplicate control with zero drops remains verified.
        let raw_dup_all_kept = Value::Array(vec![dup_irrev.clone(), dup_irrev, easy]);
        let accepted_dup_all_kept = parse_assumptions(&raw_dup_all_kept);
        assert_eq!(accepted_dup_all_kept.len(), 2);
        assert!(!assumptions_payload_unverified_for_gate(
            &raw_dup_all_kept,
            &accepted_dup_all_kept
        ));
    }
}
