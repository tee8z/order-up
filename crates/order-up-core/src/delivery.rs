//! Read models for delivery history, rollout receipts, order runs overview, and forecasts.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::assumptions::RunAssumptions;
use crate::forge::{pr_number_digits, RepoPath, GITHUB_PR_URL_PREFIX};
use crate::model::{DeliveryEventRow, RunRow, RunTransitionRow, VerifierVerdict, WorkingAgent};
use crate::order_desk::OrderDetail;

/// Latest run per tracker issue plus active worker handles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRunSummary {
    pub id: String,
    pub identifier: String,
    #[serde(rename = "issueId")]
    pub issue_id: i64,
    pub title: String,
    pub stage: String,
    pub status: String,
    pub summary: String,
    pub updated: String,
    #[serde(rename = "prUrl")]
    pub pr_url: Option<String>,
    pub worker: Option<WorkingAgent>,
}

/// Store-only overview of runs and active agents for the orders screen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRunsOverview {
    pub runs: Vec<OrderRunSummary>,
    pub active_count: usize,
    pub needs_call_count: usize,
    pub closed_count: usize,
}

impl OrderRunsOverview {
    pub fn classify_stage(stage: &str) -> &'static str {
        if matches!(stage, "done" | "merged" | "closed" | "cancelled") {
            match stage {
                "done" => "done",
                "merged" => "merged",
                "closed" => "closed",
                _ => "cancelled",
            }
        } else if matches!(
            stage,
            "ready" | "needs_you" | "failed" | "interrupted" | "publication_attention"
        ) {
            "needs_call"
        } else {
            "active"
        }
    }
}

/// One PR publication timestamp (`published_pr_times`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedPrTime {
    pub run_id: String,
    pub attempt: i64,
    pub created_at: String,
}

/// One staging deployment observation (`delivery_deployments`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeliveryDeploymentRow {
    pub run_id: String,
    pub attempt: i64,
    pub target: String,
    pub revision: String,
    pub environment: String,
    pub observed_at: f64,
}

/// One imported GitHub PR lifecycle row (`order_up_delivery_prs`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportedPrRow {
    pub issue_ref: String,
    pub repository: String,
    pub number: i64,
    pub opened_at: String,
    pub merged_at: Option<String>,
    pub closed_at: Option<String>,
    pub url: String,
    pub observed_at: String,
}

/// One scoped rollout receipt (`rollout_receipts.py::scoped`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScopedRollout {
    pub environment: String,
    pub app: String,
    pub revision: String,
    pub repository: String,
    pub source: String,
    pub observed: f64,
    pub started: Option<f64>,
    pub completed: Option<f64>,
    pub seconds: Option<f64>,
    pub links: Vec<String>,
    pub attempts: Vec<RolloutAttemptRef>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RolloutAttemptRef {
    pub run: String,
    pub attempt: i64,
}

/// Delivery ledger read from `runs.sqlite3` (`delivery_times.py::read_ledger`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeliveryLedger {
    pub runs: Vec<RunRow>,
    pub delivery_events: Vec<DeliveryEventRow>,
    pub run_transitions: Vec<RunTransitionRow>,
    pub published_pr_times: Vec<PublishedPrTime>,
    pub delivery_deployments: Vec<DeliveryDeploymentRow>,
    pub imports: Vec<ImportedPrRow>,
    pub rollouts: Vec<ScopedRollout>,
}

/// Canonicalizes a GitHub PR URL (`delivery_times.py::canonical`).
/// Delivery keys preserve the full decimal spelling even beyond `u64::MAX`.
pub fn canonical_pr_url(raw: &str) -> Option<String> {
    let rest = raw.strip_prefix(GITHUB_PR_URL_PREFIX)?;
    let (path, digits) = rest.rsplit_once("/pull/")?;
    let repo = RepoPath::parse(path)?;
    let digits = pr_number_digits(digits)?;
    Some(format!("{GITHUB_PR_URL_PREFIX}{repo}/pull/{digits}"))
}

/// One frozen empirical forecast prediction from `delivery-forecasts.sqlite3`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForecastPredictionRow {
    pub endpoint: String,
    pub cohort: String,
    pub subject: String,
    pub start: f64,
    pub bucket: i64,
    pub made: f64,
    pub result: Value,
}

/// One cohort backtest/prospective assessment from `delivery-forecasts.sqlite3`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForecastAssessmentRow {
    pub endpoint: String,
    pub cohort: String,
    #[serde(rename = "asOf")]
    pub as_of: f64,
    pub scores: Value,
}

/// Complete read-only run detail view (logbook transitions, delivery events, verifier verdict,
/// shipped environments, and linked work order detail when present).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunDetail {
    pub run: RunRow,
    pub transitions: Vec<RunTransitionRow>,
    #[serde(rename = "deliveryEvents")]
    pub delivery_events: Vec<DeliveryEventRow>,
    pub verdict: Option<VerifierVerdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assumptions: Option<RunAssumptions>,
    #[serde(rename = "shippedEnvironments")]
    pub shipped_environments: Vec<String>,
    pub order: Option<OrderDetail>,
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::canonical_pr_url;
    use crate::forge::PrRef;

    #[test]
    fn delivery_preserves_decimal_text_across_the_pr_ref_limit() {
        let max = format!("https://github.com/acme/repo/pull/{}", u64::MAX);
        assert_eq!(canonical_pr_url(&max).as_deref(), Some(max.as_str()));
        assert_eq!(
            PrRef::parse_github_canonical(&max).map(|pr| pr.number()),
            Some(u64::MAX)
        );

        for digits in ["18446744073709551616".to_owned(), "1234567890".repeat(400)] {
            let url = format!("https://github.com/acme/repo/pull/{digits}");
            assert_eq!(canonical_pr_url(&url).as_deref(), Some(url.as_str()));
            assert!(PrRef::parse_github_canonical(&url).is_none());
        }
    }

    #[test]
    fn delivery_deduplicates_mixed_case_but_keeps_distinct_overflow_numbers() {
        let first = "https://github.com/acme/repo/pull/18446744073709551616";
        let next = "https://github.com/acme/repo/pull/18446744073709551617";
        let keys = [
            first,
            "https://github.com/AcMe/REPO/pull/18446744073709551616",
            next,
        ]
        .into_iter()
        .map(|url| canonical_pr_url(url).unwrap())
        .collect::<BTreeSet<_>>();
        assert_eq!(keys, BTreeSet::from([first.to_owned(), next.to_owned()]));
    }

    #[test]
    fn delivery_keeps_dot_segments_and_requires_exact_github_spelling() {
        for (path, expected) in [("./Re_po-1", "./re_po-1"), ("Acme/..", "acme/..")] {
            let url = format!("https://github.com/{path}/pull/1");
            assert_eq!(
                canonical_pr_url(&url),
                Some(format!("https://github.com/{expected}/pull/1"))
            );
        }
        for url in [
            " https://github.com/a/b/pull/1",
            "http://github.com/a/b/pull/1",
            "https://GitHub.com/a/b/pull/1",
            "https://github.com/a/b/Pull/1",
            "https://github.com/a/b/pulls/1",
            "https://github.com/a/b/-/merge_requests/1",
            "https://github.com/a/b/pull/1/",
            "https://github.com/a/b/pull/1?x",
            "https://github.com/a/b/pull/1#x",
            "https://github.com/a/b/c/pull/1",
            "https://github.com//b/pull/1",
            "https://github.com/a//pull/1",
            "https://github.com/a/b%20c/pull/1",
        ] {
            assert_eq!(canonical_pr_url(url), None, "{url}");
        }
    }

    #[test]
    fn delivery_and_pr_ref_reject_noncanonical_numbers() {
        for digits in [
            "",
            "0",
            "01",
            "+1",
            "-1",
            "1 ",
            "１２",
            "1a",
            "018446744073709551616",
        ] {
            let url = format!("https://github.com/a/b/pull/{digits}");
            assert_eq!(canonical_pr_url(&url), None, "{url}");
            assert!(PrRef::parse_github_canonical(&url).is_none(), "{url}");
        }
    }
}
