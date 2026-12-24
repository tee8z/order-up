//! Full replacements on a private, authenticated Fleet connection. The
//! transport authenticates the server. A channel is an opaque scope, not a key.
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use uuid::Uuid;

/// Exact comparison keys selected by the Fleet operator.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LearningCohort {
    pub target: String,
    pub profile_hash: String,
    pub stage_hash: String,
    pub task_kind: String,
    pub adapter: String,
    pub model: String,
}

pub const DAY: i64 = 86400;
pub const WINDOW: i64 = 29 * DAY;
pub const PERIOD: i64 = 60;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sample {
    pub observations: u64,
    pub failures: u64,
}

impl Sample {
    pub fn supported(&self) -> bool {
        self.observations >= 10
            && self.failures >= 3
            && self.observations.saturating_sub(self.failures) >= 3
    }

    pub fn failure_probability(&self) -> f64 {
        (self.failures as f64 + 1.0) / (self.observations as f64 + 2.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Estimate {
    pub cohort: LearningCohort,
    /// Empty also covers suppression. Never interpret it as zero failures.
    pub sample: Support,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Support {
    Suppressed,
    Available(Sample),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub schema: u32,
    pub channel: Uuid,
    pub version: u64,
    pub valid_from: i64,
    pub expires: i64,
    pub window_start: i64,
    pub window_end: i64,
    pub estimator: String,
    pub calibration: String,
    pub estimates: Vec<Estimate>,
}

/// Persist the last accepted version per channel across reconnects. A complete
/// replacement can skip versions. Invalidate on authorization loss or expiry.
#[derive(Debug)]
pub struct Receiver {
    channel: Uuid,
    expected: BTreeSet<LearningCohort>,
    last: u64,
    snapshot: Option<Snapshot>,
}

impl Receiver {
    pub fn resume(channel: Uuid, expected: BTreeSet<LearningCohort>, last: u64) -> Self {
        Self {
            channel,
            expected,
            last,
            snapshot: None,
        }
    }

    pub fn invalidate(&mut self) {
        self.snapshot = None;
    }

    pub fn current(&self, now: i64) -> Option<&Snapshot> {
        self.snapshot
            .as_ref()
            .filter(|s| (s.valid_from..s.expires).contains(&now))
    }

    pub fn accept(&mut self, next: Snapshot, now: i64) -> bool {
        if next.schema != 1
            || next.version <= self.last
            || next.channel != self.channel
            || self.channel.get_version_num() != 4
            || self.channel.get_variant() != uuid::Variant::RFC4122
            || self
                .snapshot
                .as_ref()
                .is_some_and(|s| next.valid_from < s.valid_from)
            || next.estimator != "first_full_failure_beta_v1"
            || next.calibration != "unvalidated"
            || next.valid_from < WINDOW
            || next.valid_from % PERIOD != 0
            || !(next.valid_from..next.expires).contains(&now)
            || next.expires - next.valid_from > 2 * PERIOD
            || next.window_end != now.div_euclid(DAY) * DAY
            || next.valid_from < next.window_end
            || next.window_end.checked_sub(WINDOW) != Some(next.window_start)
            || next.expires > next.window_end.saturating_add(DAY)
            || self.expected.is_empty()
            || !next.estimates.iter().map(|e| &e.cohort).eq(&self.expected)
            || next
                .estimates
                .iter()
                .any(|e| matches!(&e.sample, Support::Available(s) if !s.supported()))
        {
            return false;
        }
        self.last = next.version;
        self.snapshot = Some(next);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Snapshot {
        let cohort = LearningCohort {
            target: "alpha".into(),
            profile_hash: "profile".into(),
            stage_hash: "manifest".into(),
            task_kind: "implement".into(),
            adapter: "codex".into(),
            model: "m-1".into(),
        };
        Snapshot {
            schema: 1,
            version: 7,
            channel: Uuid::new_v4(),
            valid_from: WINDOW,
            expires: WINDOW + PERIOD,
            window_start: 0,
            window_end: WINDOW,
            estimator: "first_full_failure_beta_v1".into(),
            calibration: "unvalidated".into(),
            estimates: vec![Estimate {
                cohort,
                sample: Support::Suppressed,
            }],
        }
    }

    #[test]
    fn complete_replacements_recover_gaps_without_replay_or_partial_installation() {
        let good = fixture();
        let scope = BTreeSet::from([good.estimates[0].cohort.clone()]);
        let mut receiver = Receiver::resume(good.channel, scope.clone(), 2);
        assert!(receiver.accept(good.clone(), WINDOW));
        assert!(!receiver.accept(good.clone(), WINDOW));
        for i in 0..10 {
            let mut invalid = good.clone();
            invalid.version += 1;
            match i {
                0 => invalid.version = 1,
                1 => invalid.channel = Uuid::new_v4(),
                2 => invalid.estimates.clear(),
                3 => invalid.estimates.push(invalid.estimates[0].clone()),
                4 => invalid.estimates[0].cohort.model = "m-2".into(),
                5 => {
                    invalid.estimates[0].sample = Support::Available(Sample {
                        observations: 11,
                        failures: 2,
                    })
                }
                6 => invalid.schema += 1,
                7 => invalid.window_start += 1,
                8 => invalid.expires = WINDOW,
                _ => invalid.valid_from += PERIOD,
            }
            assert!(!receiver.accept(invalid, WINDOW));
            assert_eq!(receiver.current(WINDOW), Some(&good));
        }
        let mut incomplete = serde_json::to_value(&good).unwrap();
        incomplete["estimates"][0]
            .as_object_mut()
            .unwrap()
            .remove("sample");
        assert!(serde_json::from_value::<Snapshot>(incomplete).is_err());
        assert!(receiver.current(good.expires).is_none());
        receiver.invalidate();
        assert!(receiver.current(WINDOW).is_none());
        assert!(!Receiver::resume(good.channel, scope, good.version).accept(good, WINDOW));
    }

    #[test]
    fn support_requires_both_outcomes() {
        for (observations, failures) in [(9, 4), (10, 2), (10, 8), (10, 11)] {
            assert!(!Sample {
                observations,
                failures
            }
            .supported());
        }
        let sample = Sample {
            observations: 10,
            failures: 3,
        };
        assert!(sample.supported());
        assert_eq!(sample.failure_probability(), 4.0 / 12.0);
    }
}
