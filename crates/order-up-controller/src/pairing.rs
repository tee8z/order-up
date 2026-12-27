//! Review quality measurements. The selected policy is never modified here.
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;

use anyhow::Result;
use order_up_adapters::git::{GitOps, ReviewCommit};
use order_up_adapters::paseo::ReviewFinding;
use order_up_core::forge::PrRef;
use order_up_core::rounds::{
    ReviewActorRef, ReviewDecision, ReviewOverlap, ReviewRole, ReviewRoundDetail,
};
use order_up_db::{review_escapes, MetricsRoundRow, OrderUpWriteDb};
use serde::Deserialize as _;
use serde_json::Value;

use crate::config::{AgentActor, ReviewAssignment, ReviewIndependence};

fn actor_model_labels<'a>(
    actor: Option<&ReviewActorRef>,
    providers: &BTreeMap<&'a str, BTreeSet<&'a str>>,
) -> Option<(&'a str, &'a str)> {
    let (provider, model) = actor?.as_pair()?;
    match providers.get_key_value(provider) {
        None => Some(("other", "other")),
        Some((&known_provider, models)) => Some((
            known_provider,
            models.get(model).copied().unwrap_or("other"),
        )),
    }
}

// Match the database reader's bound on nested, string-encoded carries.
pub(crate) fn original_assignment(raw: &str) -> Option<Value> {
    ReviewRoundDetail::decode_assignment(raw, 8)
        .and_then(|(record, _)| serde_json::to_value(record).ok())
}

pub(crate) fn original_assignment_from_value(top: &Value) -> Option<Cow<'_, Value>> {
    decode_assignment_from_value(top, 8).map(|(record, _)| record)
}

fn decode_assignment_from_value(top: &Value, limit: usize) -> Option<(Cow<'_, Value>, bool)> {
    let mut record = Cow::Borrowed(top);
    for depth in 0..limit {
        let Some(prior) = record.get("prior_review_detail") else {
            return Some((record, depth > 0));
        };
        let next: Value = serde_json::from_str(prior.as_str()?).ok()?;
        record = Cow::Owned(next);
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
    let Some((record, _)) = ReviewRoundDetail::decode_assignment(raw, 7) else {
        return false;
    };
    let matches = |item: &ReviewRoundDetail,
                   role: ReviewRole,
                   actor: &AgentActor,
                   level: ReviewIndependence| {
        item.assignment_version == Some(1)
            && item.parsed_role() == Some(role)
            && item
                .coder
                .as_ref()
                .is_some_and(|c| c.matches_actor(&author.provider, &author.model))
            && item
                .reviewer
                .as_ref()
                .is_some_and(|r| r.matches_actor(&actor.provider, &actor.model))
            && item.independence.as_deref() == Some(level.as_str())
    };
    matches(&record, ReviewRole::Review, reviewer, independence)
        && second.is_none_or(|(actor, level)| {
            record.second_review.as_deref().is_some_and(|other| {
                matches(other, ReviewRole::SecondReview, actor, *level)
                    && other.effective_decision(None) == Some(ReviewDecision::Pass)
                    && other.decision.as_deref() == Some("pass")
            })
        })
}

/// One-to-one matching on the same path, ascending line order. A greedy
/// traversal gives a maximum cardinality match for this fixed tolerance.
pub(crate) fn overlap(first: &[ReviewFinding], second: &[ReviewFinding]) -> ReviewOverlap {
    fn locations(items: &[ReviewFinding]) -> Vec<(&str, u64)> {
        let mut locations: Vec<(&str, u64)> =
            items.iter().map(|f| (f.file.as_str(), f.line)).collect();
        locations.sort_unstable();
        locations
    }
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
    ReviewOverlap {
        first_only: (a.len() - both) as u64,
        second_only: (b.len() - both) as u64,
        both: both as u64,
    }
}

pub(crate) type PairingKey<'a> = (
    &'a str,
    &'a str,
    &'a str,
    &'a str,
    &'a str,
    &'static str,
    &'static str,
);

pub(crate) type PairingLabeledKey<'a> = (
    &'a str,
    &'a str,
    &'a str,
    &'a str,
    &'a str,
    &'static str,
    &'static str,
    &'a str,
);

type Counts<'a> = BTreeMap<PairingLabeledKey<'a>, u64>;

#[derive(Default)]
pub(crate) struct Pairings<'a> {
    pub verdicts: Counts<'a>,
    pub findings: Counts<'a>,
    pub overlap: Counts<'a>,
    pub escapes: Counts<'a>,
    pub secondary: BTreeMap<PairingKey<'a>, u64>,
    samples: BTreeMap<PairingKey<'a>, BTreeMap<&'a str, bool>>,
}

fn increment<'a>(counts: &mut Counts<'a>, labels: PairingKey<'a>, name: &'a str, n: u64) {
    let key = (
        labels.0, labels.1, labels.2, labels.3, labels.4, labels.5, labels.6, name,
    );
    *counts.entry(key).or_default() += n;
}

fn write_table_cell(out: &mut String, s: &str) {
    if !s.contains(['|', '\n', '\r']) {
        out.push_str(s);
        return;
    }
    for ch in s.chars() {
        match ch {
            '|' | '\n' | '\r' => out.push(' '),
            other => out.push(other),
        }
    }
}

impl<'a> Pairings<'a> {
    #[cfg(test)]
    pub fn observe(
        &mut self,
        row: &'a MetricsRoundRow,
        target: &'a str,
        providers: &BTreeMap<&'a str, BTreeSet<&'a str>>,
    ) {
        let parsed = row
            .detail
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        self.observe_parsed(row, parsed.as_ref(), target, providers);
    }

    pub fn observe_parsed(
        &mut self,
        row: &'a MetricsRoundRow,
        parsed_detail: Option<&Value>,
        target: &'a str,
        providers: &BTreeMap<&'a str, BTreeSet<&'a str>>,
    ) {
        if row.kind != "review" {
            return;
        }
        let Some(top) = parsed_detail else {
            return;
        };
        let Some((record_val, carried)) = decode_assignment_from_value(top, 8) else {
            return;
        };
        let Ok(record) = ReviewRoundDetail::deserialize(record_val.as_ref()) else {
            return;
        };
        // A carried review is a publication sample, never a new verdict.
        for item in [Some(&record), record.second_review.as_deref()]
            .into_iter()
            .flatten()
        {
            if item.assignment_version != Some(1) {
                continue;
            }
            let Some((cp, cm)) = actor_model_labels(item.coder.as_ref(), providers) else {
                continue;
            };
            let Some((rp, rm)) = actor_model_labels(item.reviewer.as_ref(), providers) else {
                continue;
            };
            let Some(role) = item.parsed_role() else {
                continue;
            };
            let Some(level) = item.parsed_independence() else {
                continue;
            };
            let labels: PairingKey<'a> = (target, cp, cm, rp, rm, role.as_str(), level.as_str());
            if row.published {
                self.samples
                    .entry(labels)
                    .or_default()
                    .entry(row.run_id.as_str())
                    .and_modify(|escaped| *escaped |= row.signals.is_some())
                    .or_insert(row.signals.is_some());
                for signal in row.signals.iter().flat_map(|s| s.split(',')) {
                    increment(&mut self.escapes, labels, signal, 1);
                }
            }
            if carried {
                continue;
            }
            let Some(decision) = item.effective_decision(row.outcome.as_deref()) else {
                continue;
            };
            increment(&mut self.verdicts, labels, decision.as_str(), 1);
            if role == ReviewRole::SecondReview && record.parsed_role() == Some(ReviewRole::Review)
            {
                *self.secondary.entry(labels).or_default() += 1;
                if let Some(ov) = item.overlap {
                    increment(&mut self.overlap, labels, "first_only", ov.first_only);
                    increment(&mut self.overlap, labels, "second_only", ov.second_only);
                    increment(&mut self.overlap, labels, "both", ov.both);
                }
            }
            for finding in item.effective_findings() {
                if let Some(severity) = finding.parsed_severity() {
                    increment(&mut self.findings, labels, severity.as_str(), 1);
                }
            }
        }
    }

    pub fn table(&self, minimum_runs: u32) -> String {
        if self.samples.is_empty() {
            return String::new();
        }
        let mut report = String::with_capacity(256 + self.samples.len() * 96);
        let _ = write!(
            report,
            "\n\nReview pairings (rank requires at least {minimum_runs} published runs)\n\n| Target | Coder | Reviewer | Role | Independence | Runs | Runs with signals | Rank |\n|---|---|---|---|---|---:|---:|---:|"
        );
        let rows: Vec<_> = self
            .samples
            .iter()
            .map(|(key, runs)| (key, runs.len(), runs.values().filter(|v| **v).count()))
            .collect();
        for &(key, n, escaped) in &rows {
            report.push_str("\n| ");
            write_table_cell(&mut report, key.0);
            report.push_str(" | ");
            write_table_cell(&mut report, key.1);
            report.push_str(" / ");
            write_table_cell(&mut report, key.2);
            report.push_str(" | ");
            write_table_cell(&mut report, key.3);
            report.push_str(" / ");
            write_table_cell(&mut report, key.4);
            report.push_str(" | ");
            write_table_cell(&mut report, key.5);
            report.push_str(" | ");
            write_table_cell(&mut report, key.6);
            if n < minimum_runs as usize {
                let _ = write!(report, " | {n} | {escaped} | — |");
            } else {
                let better = rows
                    .iter()
                    .filter(|(other, m, e)| {
                        *m >= minimum_runs as usize && other.0 == key.0 && *e * n < escaped * *m
                    })
                    .count();
                let rank = 1 + better;
                let _ = write!(report, " | {n} | {escaped} | {rank} |");
            }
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
        let pr_number = row
            .pr_url
            .as_deref()
            .and_then(PrRef::parse_github_pr)
            .map(|pr| pr.number());
        let Some(index) = history.iter().position(|commit| {
            commit.sha == row.head
                || row.revision.as_deref() == Some(&commit.sha)
                || (row.tree.as_deref() == Some(&commit.tree)
                    && pr_number.is_some_and(|n| commit.matches_pr(n)))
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
    use serde_json::json;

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
            ReviewOverlap {
                first_only: 3,
                second_only: 2,
                both: 1,
            }
        );
        assert_eq!(
            overlap(&b, &a),
            ReviewOverlap {
                first_only: 2,
                second_only: 3,
                both: 1,
            }
        );
        assert_eq!(overlap(&a, &[finding("a", 12)]).both, 1);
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
    fn review_pairing_squash_requires_tree_and_exact_github_pr_number() {
        let history = [ReviewCommit {
            tree: "tree".into(),
            subject: "fix: handle empty inputs (#42)".into(),
            ..commit("squash")
        }];
        let signals = |url: &str, tree: &str| {
            let mut rows = landed();
            rows[0].tree = Some(tree.into());
            rows[0].pr_url = Some(url.into());
            history_signals(rows, &history, &["squash".into()])
        };
        let valid = "https://github.com/Example/Demo/pull/42/";
        assert_eq!(signals(valid, "tree"), [(4, false, true)]);
        assert!(signals(valid, "other").is_empty());
        for url in [
            "https://github.com/example/demo/pull/142",
            "https://github.com/example/demo/pull/042",
            "https://github.com/example/demo/pull/42//",
            "https://github.com/example/../pull/42",
            "https://github.com/example/demo/pulls/42",
            "https://github.com/example/demo/pull/42?tab=files",
            "https://github.com/example/demo/pull/18446744073709551616",
        ] {
            assert!(signals(url, "tree").is_empty(), "{url}");
        }
    }

    #[test]
    fn review_pairing_bad_url_does_not_hide_head_or_revision_matches() {
        for sha in ["landed", "revision"] {
            let mut rows = landed();
            rows[0].pr_url = Some("invalid".into());
            rows[0].revision = Some("revision".into());
            assert_eq!(
                history_signals(rows, &[commit(sha)], &[sha.into()]),
                [(4, false, true)]
            );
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
        let providers = BTreeMap::from([("codex", BTreeSet::from(["a", "b"]))]);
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
        let mut pairing = Pairings::default();
        pairing.observe(&row, "demo", &providers);
        assert_eq!(pairing.samples.len(), 2);
        assert_eq!(pairing.escapes.len(), 2);
        assert!(pairing.verdicts.is_empty());
        assert!(pairing.secondary.is_empty());
    }

    #[test]
    fn review_pairing_reports_observed_escapes_and_withholds_small_sample_rank() {
        let providers = BTreeMap::from([("codex", BTreeSet::from(["a", "b"]))]);
        let row=MetricsRoundRow {
            published:true,signals:Some("ci,stage".into()),run_id:"r".into(),attempt:1,round:1,
            kind:"review".into(),outcome:Some("pass".into()),reviewer_provider:Some("codex".into()),
            detail:Some(json!({
                "assignment_version":1,"role":"review","independence":"other-model",
                "coder":{"provider":"codex","model":"a"},"reviewer":{"provider":"codex","model":"b"},
                "verdict":{"findings":[{"severity":"minor"}]}
            }).to_string())
        };
        let mut pairing = Pairings::default();
        pairing.observe(&row, "demo", &providers);
        assert_eq!(pairing.escapes.len(), 2);
        assert_eq!(pairing.findings.values().sum::<u64>(), 1);
        assert!(pairing.table(2).ends_with("| 1 | 1 | — |"));
        assert!(pairing.table(1).ends_with("| 1 | 1 | 1 |"));
    }

    #[test]
    fn review_pairing_ignores_partial_second_review_overlap_object() {
        let providers = BTreeMap::from([("codex", BTreeSet::from(["a", "b"]))]);
        let row = MetricsRoundRow {
            published: false,
            signals: None,
            run_id: "r".into(),
            attempt: 1,
            round: 1,
            kind: "review".into(),
            outcome: Some("pass".into()),
            reviewer_provider: Some("codex".into()),
            detail: Some(
                json!({
                    "assignment_version": 1,
                    "role": "review",
                    "independence": "other-model",
                    "coder": {"provider": "codex", "model": "a"},
                    "reviewer": {"provider": "codex", "model": "b"},
                    "decision": "pass",
                    "second_review": {
                        "assignment_version": 1,
                        "role": "second-review",
                        "independence": "fresh-session",
                        "coder": {"provider": "codex", "model": "a"},
                        "reviewer": {"provider": "codex", "model": "a"},
                        "decision": "pass",
                        "overlap": {"both": 3}
                    }
                })
                .to_string(),
            ),
        };
        let mut pairing = Pairings::default();
        pairing.observe(&row, "demo", &providers);
        assert_eq!(pairing.secondary.values().sum::<u64>(), 1);
        assert!(
            pairing.overlap.is_empty(),
            "partial overlap object must not emit overlap metrics"
        );
    }
}
