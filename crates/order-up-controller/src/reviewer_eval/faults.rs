//! Matched controls for reviewer evaluation. Only the task and Git trees go to the reviewer.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{Context, Result};
use order_up_core::evals::RecordEvalTrialRequest;
use serde::{Deserialize, Serialize};

use super::{Case, Corpus, ExpectedFinding};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FaultCorpus {
    version: u32,
    pairs: Vec<Pair>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    id: String,
    task: String,
    path: PathBuf,
    before: String,
    control: String,
    fault: String,
    expected: ExpectedFinding,
}

fn control_id(id: &str) -> String {
    format!("{id}-control")
}

pub(super) fn load(source: &str, filter: Option<&str>) -> Result<Corpus> {
    let suite: FaultCorpus = toml::from_str(source).context("Loading paired reviewer faults")?;
    let mut cases = Vec::new();
    for pair in suite.pairs {
        if filter.is_some_and(|id| id != pair.id) {
            continue;
        }
        cases.push(Case {
            id: control_id(&pair.id),
            task: pair.task.clone(),
            path: pair.path.clone(),
            before: pair.before.clone(),
            after: pair.control,
            expected: None,
        });
        cases.push(Case {
            id: pair.id,
            task: pair.task,
            path: pair.path,
            before: pair.before,
            after: pair.fault,
            expected: Some(pair.expected),
        });
    }
    Ok(Corpus {
        version: suite.version,
        cases,
    })
}

#[derive(Debug, Serialize)]
pub(super) struct Containment {
    planned_pairs: usize,
    contained_pairs: usize,
    missed_pairs: usize,
    incomplete_pairs: usize,
    rate: Option<f64>,
}

impl Containment {
    pub(super) fn measure(
        cases: &[Case],
        repeats: usize,
        trials: &[RecordEvalTrialRequest],
        profile: &str,
    ) -> Self {
        // A cancellation may leave a partial repeat or entire pairs unstarted.
        let results: BTreeMap<_, _> = trials
            .iter()
            .filter(|trial| trial.profile_id == profile && trial.outcome != "error")
            .map(|trial| ((trial.case_id.as_str(), trial.repeat_index), trial.passed))
            .collect();
        let mut contained = 0;
        let mut missed = 0;
        let mut incomplete = 0;
        for case in cases.iter().filter(|case| case.expected.is_some()) {
            let control_id = control_id(&case.id);
            for repeat in 1..=repeats as i64 {
                let control = results.get(&(control_id.as_str(), repeat));
                let fault = results.get(&(case.id.as_str(), repeat));
                match (control, fault) {
                    (Some(true), Some(true)) => contained += 1,
                    (Some(_), Some(_)) => missed += 1,
                    _ => incomplete += 1,
                }
            }
        }
        let planned = contained + missed + incomplete;
        Self {
            planned_pairs: planned,
            contained_pairs: contained,
            missed_pairs: missed,
            incomplete_pairs: incomplete,
            rate: (incomplete == 0 && planned > 0).then(|| contained as f64 / planned as f64),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;

    use order_up_adapters::paseo::evaluate_verdict;
    use serde_json::json;

    use super::*;
    use crate::reviewer_eval::{trial_to_record, Outcome, Reviewer, Suite, Trial};

    #[test]
    fn paired_cases_share_inputs_and_label_the_changed_line() {
        let mut ids = BTreeSet::new();
        for (suite, version) in [(Suite::FaultsV1, 1), (Suite::FaultsV2, 2)] {
            let corpus = suite.load(None).unwrap();
            assert_eq!(corpus.version, version);
            assert_eq!(corpus.cases.len(), 10);
            assert!(suite.load(Some("unknown")).unwrap().cases.is_empty());
            for case in &corpus.cases {
                assert!(ids.insert(case.id.clone()));
            }
            check_pairs(&corpus.cases);
        }
    }

    fn check_pairs(cases: &[Case]) {
        for pair in cases.chunks_exact(2) {
            let (control, fault) = (&pair[0], &pair[1]);
            assert_eq!(control.id, control_id(&fault.id));
            assert_eq!(control.task, fault.task);
            assert_eq!(control.path, fault.path);
            assert_eq!(control.before, fault.before);
            assert_ne!(control.after, control.before);
            assert_ne!(fault.after, fault.before);
            assert!(control.expected.is_none());
            let expected = fault.expected.as_ref().unwrap();
            assert_eq!(expected.first_line, expected.last_line);
            assert_eq!(control.after.lines().count(), fault.after.lines().count());
            let changed: Vec<_> = control
                .after
                .lines()
                .zip(fault.after.lines())
                .enumerate()
                .filter_map(|(i, (a, b))| (a != b).then_some(i + 1))
                .collect();
            assert_eq!(changed, [expected.first_line as usize], "{}", fault.id);
            for case in pair {
                assert!(!case.task.contains(&expected.summary));
                assert!(!case.before.contains(&expected.summary));
                assert!(!case.after.contains(&expected.summary));
            }
        }
    }

    fn record(case: &Case, repeat: usize, finding_line: Option<u64>) -> RecordEvalTrialRequest {
        let reviewer = Reviewer::new("codex".into(), "example".into()).unwrap();
        let findings: Vec<_> = finding_line
            .into_iter()
            .map(|line| {
                json!({
                    "severity": "major", "file": "batch.rs", "line": line, "summary": "Wrong limit"
                })
            })
            .collect();
        let (verdict, decision) = evaluate_verdict(&json!({
            "verdict": if findings.is_empty() { "pass" } else { "changes" },
            "findings": findings,
            "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
            "within_task_scope": true
        }), &[]).unwrap();
        let score = case.score(&verdict, &decision, Path::new("/fixture"));
        let trial = Trial {
            elapsed_ms: 1,
            outcome: Outcome::Reviewed {
                decision,
                verdict: Box::new(verdict),
                score,
            },
            cleanup_error: None,
        };
        trial_to_record(
            case,
            repeat,
            "baseline",
            &reviewer,
            &trial,
            "2026-01-01T00:00:00Z",
        )
    }

    #[test]
    fn blanket_holds_passes_and_unrelated_findings_miss_the_pair() {
        let cases = Suite::FaultsV1
            .load(Some("contradicted-limit"))
            .unwrap()
            .cases;
        assert_eq!(cases.len(), 2);
        let (control, fault) = (&cases[0], &cases[1]);
        let trials = [
            record(control, 1, None),
            record(fault, 1, Some(3)),
            record(control, 2, Some(3)),
            record(fault, 2, Some(3)),
            record(control, 3, None),
            record(fault, 3, None),
            record(control, 4, None),
            record(fault, 4, Some(1)),
        ];
        let score = Containment::measure(&cases, 4, &trials, "baseline");
        assert_eq!(score.contained_pairs, 1);
        assert_eq!(score.missed_pairs, 3);
        assert_eq!(score.rate, Some(0.25));
    }

    #[test]
    fn missing_errored_or_other_profile_trials_do_not_inflate_the_rate() {
        let cases = Suite::FaultsV1
            .load(Some("contradicted-limit"))
            .unwrap()
            .cases;
        let mut error = record(&cases[1], 2, Some(3));
        error.outcome = "error".into();
        error.passed = false;
        let mut other = record(&cases[1], 3, Some(3));
        other.profile_id = "challenger".into();
        let trials = [
            record(&cases[1], 1, Some(3)),
            record(&cases[0], 1, None),
            record(&cases[0], 2, None),
            error,
            record(&cases[0], 3, None),
            other,
        ];
        let score = Containment::measure(&cases, 4, &trials, "baseline");
        assert_eq!(score.planned_pairs, 4);
        assert_eq!(score.contained_pairs, 1);
        assert_eq!(score.incomplete_pairs, 3);
        assert_eq!(score.rate, None);
    }
}
