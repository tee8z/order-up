//! Review quality measurements. The selected policy is never modified here.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::Result;
use order_up_adapters::git::{GitOps, ReviewCommit};
use order_up_adapters::github::parse_pr_url;
use order_up_adapters::paseo::ReviewFinding;
use order_up_db::{review_escapes, MetricsRoundRow, OrderUpWriteDb};
use serde_json::{json, Value};

use crate::config::{AgentActor, ReviewAssignment, ReviewIndependence};
use crate::metrics_export::model_labels;

// Match the database reader's bound on nested, string-encoded carries.
pub(crate) fn original_assignment(raw: &str) -> Option<Value> {
    decode_assignment(raw, 8).map(|(record, _)| record)
}

fn decode_assignment(raw: &str, limit: usize) -> Option<(Value, bool)> {
    let mut record: Value = serde_json::from_str(raw).ok()?;
    for depth in 0..limit {
        let Some(prior) = record.get("prior_review_detail") else {
            return Some((record, depth > 0));
        };
        record = serde_json::from_str(prior.as_str()?).ok()?;
    }
    None
}

pub(crate) fn matches_review_plan(
    raw: &str,
    author: &AgentActor,
    reviewer: &AgentActor,
    independence: ReviewIndependence,
    second: Option<&ReviewAssignment>,
) -> bool {
    // Reserve one level for the carry we are about to write.
    let Some((record, _)) = decode_assignment(raw, 7) else {
        return false;
    };
    let matches = |item: &Value, role: &str, actor: &AgentActor, level: ReviewIndependence| {
        item["assignment_version"] == 1
            && item["role"] == role
            && item["coder"]["provider"] == author.provider
            && item["coder"]["model"] == author.model
            && item["reviewer"]["provider"] == actor.provider
            && item["reviewer"]["model"] == actor.model
            && item["independence"] == level.as_str()
    };
    matches(&record, "review", reviewer, independence)
        && second.is_none_or(|(actor, level)| {
            let other = &record["second_review"];
            matches(other, "second-review", actor, *level) && other["decision"] == "pass"
        })
}

/// One-to-one matching on the same path, ascending line order. A greedy
/// traversal gives a maximum cardinality match for this fixed tolerance.
pub(crate) fn overlap(first: &[ReviewFinding], second: &[ReviewFinding]) -> Value {
    let locations = |items: &[ReviewFinding]| {
        let mut locations: Vec<_> = items.iter().map(|f| (f.file.clone(), f.line)).collect();
        locations.sort_unstable();
        locations
    };
    let a = locations(first);
    let b = locations(second);
    let (mut i, mut j, mut both) = (0, 0, 0usize);
    while i < a.len() && j < b.len() {
        if a[i].0 == b[j].0 && a[i].1.abs_diff(b[j].1) <= 3 {
            both += 1;
            i += 1;
            j += 1;
        } else if a[i] < b[j] {
            i += 1;
        } else {
            j += 1;
        }
    }
    json!({"first_only":a.len()-both, "second_only":b.len()-both, "both":both})
}

type Counts = BTreeMap<Vec<String>, u64>;

#[derive(Default)]
pub(crate) struct Pairings {
    pub verdicts: Counts,
    pub findings: Counts,
    pub overlap: Counts,
    pub escapes: Counts,
    pub secondary: Counts,
    samples: BTreeMap<Vec<String>, BTreeMap<String, bool>>,
}

fn increment(counts: &mut Counts, labels: &[String], name: &str, n: u64) {
    let mut key = labels.to_vec();
    key.push(name.to_owned());
    *counts.entry(key).or_default() += n;
}

impl Pairings {
    pub fn observe(
        &mut self,
        row: &MetricsRoundRow,
        target: &str,
        providers: &BTreeMap<String, BTreeSet<String>>,
    ) {
        if row.kind != "review" {
            return;
        }
        let Some(raw) = row.detail.as_deref() else {
            return;
        };
        let Some((record, carried)) = decode_assignment(raw, 8) else {
            return;
        };
        // A carried review is a publication sample, never a new verdict.
        for item in [&record, &record["second_review"]] {
            if item["assignment_version"] != 1 {
                continue;
            }
            let Some((cp, cm)) = model_labels(item.get("coder"), providers) else {
                continue;
            };
            let Some((rp, rm)) = model_labels(item.get("reviewer"), providers) else {
                continue;
            };
            let Some(role @ ("review" | "second-review")) = item["role"].as_str() else {
                continue;
            };
            let Some(level @ ("other-provider" | "other-model" | "fresh-session")) =
                item["independence"].as_str()
            else {
                continue;
            };
            let labels = vec![
                target.to_owned(),
                cp,
                cm,
                rp,
                rm,
                role.to_owned(),
                level.to_owned(),
            ];
            if row.published {
                self.samples
                    .entry(labels.clone())
                    .or_default()
                    .entry(row.run_id.clone())
                    .and_modify(|escaped| *escaped |= row.signals.is_some())
                    .or_insert(row.signals.is_some());
                for signal in row.signals.iter().flat_map(|s| s.split(',')) {
                    increment(&mut self.escapes, &labels, signal, 1);
                }
            }
            if carried {
                continue;
            }
            let decision = item["primary"]["decision"]
                .as_str()
                .or_else(|| item["decision"].as_str())
                .or(row.outcome.as_deref());
            let Some(decision @ ("pass" | "changes" | "escalate")) = decision else {
                continue;
            };
            increment(&mut self.verdicts, &labels, decision, 1);
            if role == "second-review" && record["role"] == "review" {
                *self.secondary.entry(labels.clone()).or_default() += 1;
                for side in ["first_only", "second_only", "both"] {
                    if let Some(count) = item["overlap"][side].as_u64() {
                        increment(&mut self.overlap, &labels, side, count);
                    }
                }
            }
            let findings = item["primary"]["findings"]
                .as_array()
                .or_else(|| item["verdict"]["findings"].as_array());
            for finding in findings.into_iter().flatten() {
                if let Some(severity @ ("minor" | "major" | "blocker")) =
                    finding["severity"].as_str()
                {
                    increment(&mut self.findings, &labels, severity, 1);
                }
            }
        }
    }

    pub fn table(&self, minimum_runs: u32) -> String {
        if self.samples.is_empty() {
            return String::new();
        }
        let mut report=format!("\n\nReview pairings (rank requires at least {} published runs)\n\n| Target | Coder | Reviewer | Role | Independence | Runs | Runs with signals | Rank |\n|---|---|---|---|---|---:|---:|---:|",minimum_runs);
        let rows: Vec<_> = self
            .samples
            .iter()
            .map(|(key, runs)| (key, runs.len(), runs.values().filter(|v| **v).count()))
            .collect();
        for &(key, n, escaped) in &rows {
            let rank = if n < minimum_runs as usize {
                "—".to_owned()
            } else {
                let better = rows
                    .iter()
                    .filter(|(other, m, e)| {
                        *m >= minimum_runs as usize && other[0] == key[0] && *e * n < escaped * *m
                    })
                    .count();
                (1 + better).to_string()
            };
            let display: Vec<_> = key
                .iter()
                .map(|s| s.replace(['|', '\n', '\r'], " "))
                .collect();
            report.push_str(&format!(
                "\n| {} | {} / {} | {} / {} | {} | {} | {} | {} | {} |",
                display[0],
                display[1],
                display[2],
                display[3],
                display[4],
                display[5],
                display[6],
                n,
                escaped,
                rank
            ));
        }
        report
    }
}

/// HEAD here is the freshly checked-out target branch, never a candidate.
pub(crate) async fn scan_history(
    db: &OrderUpWriteDb,
    git: &GitOps,
    target: &str,
    repo: &Path,
) -> Result<u64> {
    let landed = review_escapes::landed(db.readers(), target).await?;
    if landed.is_empty() {
        return Ok(0);
    }
    let failures = review_escapes::failed_revisions(db.readers(), target).await?;
    let history = git.review_history(repo).await?;
    let evidence = history_signals(landed, &history, &failures);
    if evidence.is_empty() {
        return Ok(0);
    }
    Ok(db.record_review_history(evidence).await?)
}

fn history_signals(
    landed: Vec<review_escapes::LandedReview>,
    history: &[ReviewCommit],
    failures: &[String],
) -> Vec<(i64, bool, bool)> {
    let mut evidence = Vec::new();
    for row in landed {
        let pr = row
            .pr_url
            .as_deref()
            .and_then(|url| parse_pr_url(url).ok())
            .map(|(_, n)| n);
        let Some(index) = history.iter().position(|commit| {
            commit.sha == row.head
                || row.revision.as_deref() == Some(&commit.sha)
                || (row.tree.as_deref() == Some(&commit.tree)
                    && pr.is_some_and(|n| commit.matches_pr(n)))
        }) else {
            continue;
        };
        let sha = &history[index].sha;
        let reverted = history[..index]
            .iter()
            .any(|commit| commit.reverts.as_ref() == Some(sha));
        let failed = history[..=index]
            .iter()
            .any(|commit| failures.contains(&commit.sha));
        if reverted || failed {
            evidence.push((row.review_id, reverted, failed));
        }
    }
    evidence
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_db::review_escapes::LandedReview;

    #[test]
    fn review_pairing_overlap_matches_each_location_once_and_includes_three_lines() {
        let finding = |file: &str, line: u64| {
            serde_json::from_value::<ReviewFinding>(json!({
                "file":file,"line":line,"severity":"minor","summary":"x"
            }))
            .unwrap()
        };
        let a = [
            finding("a", 12),
            finding("x", 1),
            finding("a", 11),
            finding("b", 4),
        ];
        let b = [finding("a", 8), finding("y", 1), finding("b", 8)];
        assert_eq!(
            overlap(&a, &b),
            json!({"first_only":3,"second_only":2,"both":1})
        );
        assert_eq!(
            overlap(&b, &a),
            json!({"first_only":2,"second_only":3,"both":1})
        );
        assert_eq!(overlap(&a, &[finding("a", 12)])["both"], 1);
    }

    fn landed() -> Vec<LandedReview> {
        vec![LandedReview {
            review_id: 4,
            head: "landed".into(),
            tree: None,
            pr_url: None,
            revision: None,
        }]
    }

    fn commit(sha: &str) -> ReviewCommit {
        ReviewCommit {
            sha: sha.into(),
            tree: String::new(),
            subject: String::new(),
            reverts: None,
        }
    }

    #[test]
    fn review_pairing_revert_requires_matching_landed_commit() {
        let history = [
            ReviewCommit {
                reverts: Some("landed".into()),
                ..commit("new")
            },
            commit("landed"),
        ];
        assert_eq!(history_signals(landed(), &history, &[]), [(4, true, false)]);
        assert!(history_signals(landed(), &history[1..], &[]).is_empty());
    }

    #[test]
    fn review_pairing_stage_requires_revision_containing_the_change() {
        let history = [commit("new"), commit("landed"), commit("old")];
        assert_eq!(
            history_signals(landed(), &history, &["new".into()]),
            [(4, false, true)]
        );
        assert!(
            history_signals(landed(), &history, &["old".into(), "unrelated".into()]).is_empty()
        );
    }

    #[test]
    fn review_pairing_nested_carries_attribute_both_without_recounting_verdicts() {
        let mut pairing = Pairings::default();
        let providers = BTreeMap::from([(
            "codex".to_owned(),
            BTreeSet::from(["a".to_owned(), "b".to_owned()]),
        )]);
        let mut record = json!({
            "assignment_version":1,"role":"review","independence":"other-model",
            "coder":{"provider":"codex","model":"a"},"reviewer":{"provider":"codex","model":"b"},
            "second_review":{"assignment_version":1,"role":"second-review","independence":"fresh-session",
                "coder":{"provider":"codex","model":"a"},"reviewer":{"provider":"codex","model":"a"},"decision":"pass"}
        });
        for _ in 0..2 {
            record = json!({"prior_review_detail":record.to_string()});
        }
        let row = MetricsRoundRow {
            published: true,
            signals: Some("ci".into()),
            run_id: "r".into(),
            attempt: 3,
            round: 1,
            kind: "review".into(),
            outcome: Some("pass".into()),
            reviewer_provider: None,
            detail: Some(record.to_string()),
        };
        pairing.observe(&row, "demo", &providers);
        assert_eq!(pairing.samples.len(), 2);
        assert_eq!(pairing.escapes.len(), 2);
        assert!(pairing.verdicts.is_empty());
        assert!(pairing.secondary.is_empty());
    }

    #[test]
    fn review_pairing_reports_observed_escapes_and_withholds_small_sample_rank() {
        let mut pairing = Pairings::default();
        let providers = BTreeMap::from([(
            "codex".to_owned(),
            BTreeSet::from(["a".to_owned(), "b".to_owned()]),
        )]);
        let row=MetricsRoundRow {
            published:true,signals:Some("ci,stage".into()),run_id:"r".into(),attempt:1,round:1,
            kind:"review".into(),outcome:Some("pass".into()),reviewer_provider:Some("codex".into()),
            detail:Some(json!({
                "assignment_version":1,"role":"review","independence":"other-model",
                "coder":{"provider":"codex","model":"a"},"reviewer":{"provider":"codex","model":"b"},
                "verdict":{"findings":[{"severity":"minor"}]}
            }).to_string())
        };
        pairing.observe(&row, "demo", &providers);
        assert_eq!(pairing.escapes.len(), 2);
        assert_eq!(pairing.findings.values().sum::<u64>(), 1);
        assert!(pairing.table(2).ends_with("| 1 | 1 | — |"));
        assert!(pairing.table(1).ends_with("| 1 | 1 | 1 |"));
    }
}
