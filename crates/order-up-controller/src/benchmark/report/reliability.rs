//! Compare complete tasks, keeping correlated retries and repeats together.
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::{ProfileSummary, TrialRecord, TrialStatus};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Reliability {
    pub first_attempt_passes: usize,
    pub retry_passes: usize,
    pub cost_per_pass_usd: Option<f64>,
    pub tasks_total: usize,
    pub complete_tasks: usize,
    pub passed_any: usize,
    pub passed_all: usize,
    pub comparison: Option<Comparison>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Comparison {
    pub baseline: String,
    pub wins: usize,
    pub ties: usize,
    pub losses: usize,
    /// Challenger minus baseline, averaged over matched tasks, in percentage points.
    pub pass_delta_pp: Option<f64>,
    /// Wilson interval for the fraction of decisive tasks won by the challenger.
    pub win_interval_95: Option<[f64; 2]>,
}

type Scores<'a> = BTreeMap<(&'a str, &'a str), usize>;

fn complete_scores<'a>(trials: &[&'a TrialRecord], repeats: usize) -> Scores<'a> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for trial in trials {
        groups.entry(trial.task.as_str()).or_default().push(*trial);
    }
    let mut scores = Scores::new();
    for (task, mut group) in groups {
        let sha = group[0].base_sha.as_str();
        group.sort_unstable_by_key(|t| t.repeat);
        if group.len() == repeats
            && !sha.is_empty()
            && group.iter().enumerate().all(|(i, t)| {
                t.repeat == i + 1 && t.base_sha == sha && t.status != TrialStatus::Error
            })
        {
            scores.insert(
                (task, sha),
                group.iter().filter(|t| t.status.is_overall_pass()).count(),
            );
        }
    }
    scores
}

fn compare(
    baseline: &str,
    base: &Scores<'_>,
    challenger: &Scores<'_>,
    repeats: usize,
) -> Comparison {
    let (mut wins, mut ties, mut losses) = (0, 0, 0);
    let mut delta = 0.0;
    for (key, &score) in challenger {
        let Some(&other) = base.get(key) else {
            continue;
        };
        match score.cmp(&other) {
            Ordering::Greater => wins += 1,
            Ordering::Equal => ties += 1,
            Ordering::Less => losses += 1,
        }
        delta += score as f64 - other as f64;
    }
    let matched = wins + ties + losses;
    Comparison {
        baseline: baseline.to_owned(),
        wins,
        ties,
        losses,
        pass_delta_pp: (matched > 0).then(|| 100.0 * delta / (matched * repeats) as f64),
        win_interval_95: wilson_interval(wins, losses),
    }
}

fn wilson_interval(wins: usize, losses: usize) -> Option<[f64; 2]> {
    let n = (wins + losses) as f64;
    if n == 0.0 {
        return None;
    }
    let z = 1.959963984540054;
    let p = wins as f64 / n;
    let center = wins as f64 + z * z / 2.0;
    let radius = z * (n * p * (1.0 - p) + z * z / 4.0).sqrt();
    Some([
        ((center - radius) / (n + z * z)).max(0.0),
        ((center + radius) / (n + z * z)).min(1.0),
    ])
}

pub(super) fn populate(summaries: &mut [ProfileSummary], trials: &[TrialRecord], repeats: usize) {
    let tasks_total = trials
        .iter()
        .map(|t| &t.task)
        .collect::<BTreeSet<_>>()
        .len();
    let mut baseline: Option<(&str, Scores<'_>)> = None;
    for summary in summaries {
        let rows: Vec<_> = trials
            .iter()
            .filter(|t| t.profile == summary.profile_id)
            .collect();
        let scores = complete_scores(&rows, repeats);
        let comparison = baseline
            .as_ref()
            .map(|(id, base)| compare(id, base, &scores, repeats));
        let passes = rows.iter().filter(|t| t.status.is_overall_pass());
        summary.reliability = Some(Reliability {
            first_attempt_passes: passes.clone().filter(|t| t.attempts.len() == 1).count(),
            retry_passes: passes.filter(|t| t.attempts.len() > 1).count(),
            cost_per_pass_usd: (summary.overall_passes > 0 && summary.total_cost_usd > 0.0)
                .then(|| summary.total_cost_usd / summary.overall_passes as f64),
            tasks_total,
            complete_tasks: scores.len(),
            passed_any: scores.values().filter(|&&count| count > 0).count(),
            passed_all: scores.values().filter(|&&count| count == repeats).count(),
            comparison,
        });
        if baseline.is_none() {
            baseline = Some((summary.profile_id.as_str(), scores));
        }
    }
}

impl Comparison {
    pub fn description(&self) -> String {
        let Some(delta) = self.pass_delta_pp else {
            return format!("vs {} — no matching complete tasks", self.baseline);
        };
        let mut text = format!(
            "vs {} — {} wins, {} ties, {} losses by task ({delta:+.1} pp pass rate)",
            self.baseline, self.wins, self.ties, self.losses
        );
        if let Some([lo, hi]) = self.win_interval_95 {
            text.push_str(&format!(
                ", 95% interval for win share excluding ties {:.1}–{:.1}%",
                lo * 100.0,
                hi * 100.0
            ));
        }
        text
    }
}
