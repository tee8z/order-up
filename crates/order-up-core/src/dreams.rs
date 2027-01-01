//! Fleet-wide scheduled skill consolidation ("dreams") domain model.
//!
//! Tracks per-target configuration (`[targets.<id>.dreams]` in `projects.toml`)
//! and persisted sweep state under `settings["dreams_sweep_state"]`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::ProjectRegistry;
use crate::{OrderUpError, Result};

/// SQLite `settings` key storing serialized [`DreamsSweepState`].
pub const DREAMS_SWEEP_SETTING_KEY: &str = "dreams_sweep_state";

/// Default cadence for scheduled dreams consolidation checks (24 hours).
pub const DEFAULT_DREAMS_INTERVAL_SECS: u64 = 86_400;

/// Minimum allowed cadence when scheduled dreams are enabled (5 minutes).
pub const MIN_DREAMS_INTERVAL_SECS: u64 = 300;

/// Default minimum number of unconsolidated lessons before queuing a run.
pub const DEFAULT_DREAMS_MIN_LESSONS: u64 = 3;

/// Default maximum lessons included in one consolidation brief.
pub const DEFAULT_DREAMS_LESSON_LIMIT: i64 = 100;

/// Maximum allowed `limit` for lessons included in one consolidation brief.
pub const MAX_DREAMS_LESSON_LIMIT: i64 = 500;

/// Maximum retained length of a target's stored `last_outcome` string.
pub const MAX_DREAMS_OUTCOME_CHARS: usize = 128;

/// Bounded retry backoff schedule (in seconds) for transient scheduled dreams
/// check errors: 5m -> 15m -> 1h (further capped by the target's `interval_secs`).
pub const DREAMS_ERROR_BACKOFF_SECS: &[i64] = &[300, 900, 3_600];

/// Default setting for nightly coder friction triage during scheduled dreams sweeps.
pub const DEFAULT_FRICTION_TRIAGE_ENABLED: bool = true;

/// Default maximum corroborated friction clusters triaged (upkeep PR or owner issue)
/// per target per nightly dreams sweep.
pub const DEFAULT_FRICTION_MAX_PER_SWEEP: u32 = 2;

/// Upper bound accepted for `friction_max_per_sweep`.
pub const MAX_FRICTION_MAX_PER_SWEEP: u32 = 10;

/// Default retention window (days) before uncorroborated coder friction complaints expire.
pub const DEFAULT_FRICTION_RETENTION_DAYS: u32 = 30;

/// Upper bound accepted for `friction_retention_days`.
pub const MAX_FRICTION_RETENTION_DAYS: u32 = 365;

/// Default opt-in setting for scheduled declarative lint graduation during dreams sweeps.
pub const DEFAULT_LINT_GRADUATION_ENABLED: bool = false;

/// Default maximum corroborated lint graduation clusters queued per target per dreams sweep.
pub const DEFAULT_LINT_GRADUATION_MAX_PER_SWEEP: u32 = 1;

/// Upper bound accepted for `lint_graduation_max_per_sweep`.
pub const MAX_LINT_GRADUATION_MAX_PER_SWEEP: u32 = 5;

/// Default age decay window (days) for review findings eligible for lint graduation.
pub const DEFAULT_LINT_GRADUATION_DECAY_DAYS: u32 = 30;

/// Upper bound accepted for `lint_graduation_decay_days` (matches the 90-day
/// SQL retention window for observed `work_lessons`).
pub const MAX_LINT_GRADUATION_DECAY_DAYS: u32 = 90;

/// Default opt-in setting for scheduled test-suite weeding audits during dreams sweeps.
pub const DEFAULT_TEST_WEEDING_ENABLED: bool = false;

/// Default maximum test-suite weeding cleanup proposals queued per target per sweep.
pub const DEFAULT_TEST_WEEDING_MAX_PER_SWEEP: u32 = 1;

/// Upper bound accepted for `test_weeding_max_per_sweep` (at most one active
/// weeding cleanup draft PR per target per sweep).
pub const MAX_TEST_WEEDING_MAX_PER_SWEEP: u32 = 1;

/// Default cooldown window (days) between scheduled test-suite weeding proposals
/// for the same audit snapshot or after an explicit human close.
pub const DEFAULT_TEST_WEEDING_COOLDOWN_DAYS: u32 = 14;

/// Upper bound accepted for `test_weeding_cooldown_days`.
pub const MAX_TEST_WEEDING_COOLDOWN_DAYS: u32 = 90;

/// Default slow-test threshold (ms) for scheduled test-suite weeding audits.
pub const DEFAULT_TEST_WEEDING_SLOW_MS: u64 = 5_000;

/// Minimum allowed `test_weeding_slow_ms`.
pub const MIN_TEST_WEEDING_SLOW_MS: u64 = 100;

/// Maximum allowed `test_weeding_slow_ms`.
pub const MAX_TEST_WEEDING_SLOW_MS: u64 = 300_000;

const fn default_dreams_enabled() -> bool {
    true
}

const fn default_dreams_interval_secs() -> u64 {
    DEFAULT_DREAMS_INTERVAL_SECS
}

const fn default_dreams_min_lessons() -> u64 {
    DEFAULT_DREAMS_MIN_LESSONS
}

const fn default_dreams_lesson_limit() -> i64 {
    DEFAULT_DREAMS_LESSON_LIMIT
}

const fn default_friction_triage_enabled() -> bool {
    DEFAULT_FRICTION_TRIAGE_ENABLED
}

const fn default_friction_max_per_sweep() -> u32 {
    DEFAULT_FRICTION_MAX_PER_SWEEP
}

const fn default_friction_retention_days() -> u32 {
    DEFAULT_FRICTION_RETENTION_DAYS
}

const fn default_lint_graduation_enabled() -> bool {
    DEFAULT_LINT_GRADUATION_ENABLED
}

const fn default_lint_graduation_max_per_sweep() -> u32 {
    DEFAULT_LINT_GRADUATION_MAX_PER_SWEEP
}

const fn default_lint_graduation_decay_days() -> u32 {
    DEFAULT_LINT_GRADUATION_DECAY_DAYS
}

const fn default_test_weeding_enabled() -> bool {
    DEFAULT_TEST_WEEDING_ENABLED
}

const fn default_test_weeding_max_per_sweep() -> u32 {
    DEFAULT_TEST_WEEDING_MAX_PER_SWEEP
}

const fn default_test_weeding_cooldown_days() -> u32 {
    DEFAULT_TEST_WEEDING_COOLDOWN_DAYS
}

const fn default_test_weeding_slow_ms() -> u64 {
    DEFAULT_TEST_WEEDING_SLOW_MS
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

/// Per-target scheduled dreams (`skill-consolidate` + nightly friction triage) configuration
/// in `projects.toml`.
///
/// Enabled by default on every enrolled target (24h cadence, minimum 3 unconsolidated
/// lessons, up to 100 lessons per consolidation brief, plus nightly coder friction triage
/// capped at 2 corroborated clusters per sweep with 30-day uncorroborated decay). Opt out
/// per target with `[targets.<id>.dreams] enabled = false` (or `friction_triage = false`)
/// or globally via controller config `dreams_scheduler_enabled = false`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetDreamsConfig {
    #[serde(default = "default_dreams_enabled")]
    pub enabled: bool,
    #[serde(default = "default_dreams_interval_secs")]
    pub interval_secs: u64,
    #[serde(default = "default_dreams_min_lessons")]
    pub min_unconsolidated_lessons: u64,
    #[serde(default = "default_dreams_lesson_limit")]
    pub limit: i64,
    #[serde(default = "default_friction_triage_enabled")]
    pub friction_triage: bool,
    #[serde(default = "default_friction_max_per_sweep")]
    pub friction_max_per_sweep: u32,
    #[serde(default = "default_friction_retention_days")]
    pub friction_retention_days: u32,
    #[serde(default = "default_lint_graduation_enabled")]
    pub lint_graduation: bool,
    #[serde(default = "default_lint_graduation_max_per_sweep")]
    pub lint_graduation_max_per_sweep: u32,
    #[serde(default = "default_lint_graduation_decay_days")]
    pub lint_graduation_decay_days: u32,
    #[serde(default = "default_test_weeding_enabled")]
    pub test_weeding: bool,
    #[serde(default = "default_test_weeding_max_per_sweep")]
    pub test_weeding_max_per_sweep: u32,
    #[serde(default = "default_test_weeding_cooldown_days")]
    pub test_weeding_cooldown_days: u32,
    #[serde(default = "default_test_weeding_slow_ms")]
    pub test_weeding_slow_ms: u64,
}

impl Default for TargetDreamsConfig {
    fn default() -> Self {
        Self {
            enabled: default_dreams_enabled(),
            interval_secs: default_dreams_interval_secs(),
            min_unconsolidated_lessons: default_dreams_min_lessons(),
            limit: default_dreams_lesson_limit(),
            friction_triage: default_friction_triage_enabled(),
            friction_max_per_sweep: default_friction_max_per_sweep(),
            friction_retention_days: default_friction_retention_days(),
            lint_graduation: default_lint_graduation_enabled(),
            lint_graduation_max_per_sweep: default_lint_graduation_max_per_sweep(),
            lint_graduation_decay_days: default_lint_graduation_decay_days(),
            test_weeding: default_test_weeding_enabled(),
            test_weeding_max_per_sweep: default_test_weeding_max_per_sweep(),
            test_weeding_cooldown_days: default_test_weeding_cooldown_days(),
            test_weeding_slow_ms: default_test_weeding_slow_ms(),
        }
    }
}

impl TargetDreamsConfig {
    /// Validates per-target dreams scheduling bounds.
    pub fn validate(&self) -> Result<()> {
        if self.enabled && self.interval_secs < MIN_DREAMS_INTERVAL_SECS {
            return Err(OrderUpError::Config(format!(
                "dreams.interval_secs must be at least {MIN_DREAMS_INTERVAL_SECS} when dreams.enabled is true"
            )));
        }
        if self.min_unconsolidated_lessons < 1 {
            return Err(OrderUpError::Config(
                "dreams.min_unconsolidated_lessons must be at least 1".to_owned(),
            ));
        }
        if !(1..=MAX_DREAMS_LESSON_LIMIT).contains(&self.limit) {
            return Err(OrderUpError::Config(format!(
                "dreams.limit must be between 1 and {MAX_DREAMS_LESSON_LIMIT}"
            )));
        }
        if !(1..=MAX_FRICTION_MAX_PER_SWEEP).contains(&self.friction_max_per_sweep) {
            return Err(OrderUpError::Config(format!(
                "dreams.friction_max_per_sweep must be between 1 and {MAX_FRICTION_MAX_PER_SWEEP}"
            )));
        }
        if !(1..=MAX_FRICTION_RETENTION_DAYS).contains(&self.friction_retention_days) {
            return Err(OrderUpError::Config(format!(
                "dreams.friction_retention_days must be between 1 and {MAX_FRICTION_RETENTION_DAYS}"
            )));
        }
        if !(1..=MAX_LINT_GRADUATION_MAX_PER_SWEEP).contains(&self.lint_graduation_max_per_sweep) {
            return Err(OrderUpError::Config(format!(
                "dreams.lint_graduation_max_per_sweep must be between 1 and {MAX_LINT_GRADUATION_MAX_PER_SWEEP}"
            )));
        }
        if !(1..=MAX_LINT_GRADUATION_DECAY_DAYS).contains(&self.lint_graduation_decay_days) {
            return Err(OrderUpError::Config(format!(
                "dreams.lint_graduation_decay_days must be between 1 and {MAX_LINT_GRADUATION_DECAY_DAYS}"
            )));
        }
        if !(1..=MAX_TEST_WEEDING_MAX_PER_SWEEP).contains(&self.test_weeding_max_per_sweep) {
            return Err(OrderUpError::Config(format!(
                "dreams.test_weeding_max_per_sweep must be between 1 and {MAX_TEST_WEEDING_MAX_PER_SWEEP}"
            )));
        }
        if !(1..=MAX_TEST_WEEDING_COOLDOWN_DAYS).contains(&self.test_weeding_cooldown_days) {
            return Err(OrderUpError::Config(format!(
                "dreams.test_weeding_cooldown_days must be between 1 and {MAX_TEST_WEEDING_COOLDOWN_DAYS}"
            )));
        }
        if !(MIN_TEST_WEEDING_SLOW_MS..=MAX_TEST_WEEDING_SLOW_MS)
            .contains(&self.test_weeding_slow_ms)
        {
            return Err(OrderUpError::Config(format!(
                "dreams.test_weeding_slow_ms must be between {MIN_TEST_WEEDING_SLOW_MS} and {MAX_TEST_WEEDING_SLOW_MS}"
            )));
        }
        Ok(())
    }
}

/// Persisted per-target state for the scheduled dreams runner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DreamsTargetState {
    #[serde(default)]
    pub last_checked_unix: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_queued_unix: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
    #[serde(default)]
    pub last_outcome: String,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub consecutive_errors: u32,
}

/// Fleet-wide persisted scheduled dreams state stored in `settings["dreams_sweep_state"]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DreamsSweepState {
    #[serde(default)]
    pub targets: BTreeMap<String, DreamsTargetState>,
}

impl DreamsSweepState {
    pub fn from_setting(val: Option<Value>) -> Self {
        val.and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default()
    }

    /// Returns the bounded retry backoff delay in seconds for `consecutive_errors`
    /// (`300s -> 900s -> 3600s`), capped at `interval_secs.max(1)`.
    pub fn error_backoff_secs(consecutive_errors: u32, interval_secs: u64) -> i64 {
        let idx = consecutive_errors
            .saturating_sub(1)
            .min((DREAMS_ERROR_BACKOFF_SECS.len() - 1) as u32) as usize;
        let cap = (interval_secs.min(i64::MAX as u64) as i64).max(1);
        DREAMS_ERROR_BACKOFF_SECS[idx].min(cap)
    }

    fn target_next_due_unix(entry: &DreamsTargetState, interval_secs: u64) -> i64 {
        let interval = (interval_secs.min(i64::MAX as u64) as i64).max(1);
        let delay = if entry.consecutive_errors > 0 {
            Self::error_backoff_secs(entry.consecutive_errors, interval_secs)
        } else {
            interval
        };
        entry.last_checked_unix.saturating_add(delay)
    }

    /// Returns `true` when `target_id` is due for a scheduled dreams check at `now_secs`.
    pub fn is_target_due(&self, target_id: &str, now_secs: i64, interval_secs: u64) -> bool {
        let Some(entry) = self.targets.get(target_id) else {
            return true;
        };
        let interval = (interval_secs.min(i64::MAX as u64) as i64).max(1);
        let next_due = Self::target_next_due_unix(entry, interval_secs);
        now_secs >= next_due || next_due > now_secs.saturating_add(interval)
    }

    /// Records the result of one scheduled dreams check for `target_id`.
    pub fn record_check(
        &mut self,
        target_id: &str,
        now_secs: i64,
        outcome: &str,
        run_id: Option<String>,
        is_error: bool,
    ) {
        let prev = self.targets.get(target_id);
        let prev_last_queued_unix = prev.and_then(|p| p.last_queued_unix);
        let prev_last_run_id = prev.and_then(|p| p.last_run_id.clone());
        let prev_consecutive_errors = prev.map_or(0, |p| p.consecutive_errors);

        let (last_queued_unix, last_run_id, consecutive_errors) = if is_error {
            (
                prev_last_queued_unix,
                prev_last_run_id,
                prev_consecutive_errors.saturating_add(1),
            )
        } else if outcome == "queued" {
            (Some(now_secs), run_id.or(prev_last_run_id), 0)
        } else {
            (prev_last_queued_unix, run_id.or(prev_last_run_id), 0)
        };

        let last_outcome = outcome
            .chars()
            .take(MAX_DREAMS_OUTCOME_CHARS)
            .collect::<String>();

        self.targets.insert(
            target_id.to_owned(),
            DreamsTargetState {
                last_checked_unix: now_secs,
                last_queued_unix,
                last_run_id,
                last_outcome,
                consecutive_errors,
            },
        );
    }

    /// Retains only targets still present in `registry`. Returns `true` if any stale
    /// target entries were pruned.
    pub fn prune_targets(&mut self, registry: &ProjectRegistry) -> bool {
        let before = self.targets.len();
        self.targets
            .retain(|k, _| registry.targets.contains_key(k.as_str()));
        self.targets.len() != before
    }

    /// Earliest upcoming check timestamp across all dreams-enabled targets in `registry`,
    /// or `None` if no targets have scheduled dreams enabled.
    pub fn next_due_unix(&self, registry: &ProjectRegistry, now_secs: i64) -> Option<i64> {
        let mut earliest: Option<i64> = None;
        for (target_id, profile) in &registry.targets {
            if !profile.dreams.enabled {
                continue;
            }
            let next = if self.is_target_due(target_id, now_secs, profile.dreams.interval_secs) {
                now_secs
            } else {
                self.targets
                    .get(target_id)
                    .map(|entry| Self::target_next_due_unix(entry, profile.dreams.interval_secs))
                    .unwrap_or(now_secs)
            };
            earliest = Some(match earliest {
                Some(cur) => cur.min(next),
                None => next,
            });
        }
        earliest
    }

    /// Most recent check timestamp across all tracked targets, if any.
    pub fn last_checked_unix(&self) -> Option<i64> {
        self.targets.values().map(|t| t.last_checked_unix).max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_dreams_config_defaults_and_validation() {
        let cfg = TargetDreamsConfig::default();
        assert!(cfg.enabled);
        assert_eq!(cfg.interval_secs, DEFAULT_DREAMS_INTERVAL_SECS);
        assert_eq!(cfg.min_unconsolidated_lessons, DEFAULT_DREAMS_MIN_LESSONS);
        assert_eq!(cfg.limit, DEFAULT_DREAMS_LESSON_LIMIT);
        cfg.validate().unwrap();

        // Disabled target may carry interval_secs < 300.
        let disabled_short = TargetDreamsConfig {
            enabled: false,
            interval_secs: 60,
            ..Default::default()
        };
        disabled_short.validate().unwrap();

        // Enabled target with interval_secs < 300 is rejected.
        let enabled_short = TargetDreamsConfig {
            enabled: true,
            interval_secs: 299,
            ..Default::default()
        };
        assert!(enabled_short.validate().is_err());

        // Exact minimum 300s is accepted.
        let enabled_min = TargetDreamsConfig {
            enabled: true,
            interval_secs: 300,
            ..Default::default()
        };
        enabled_min.validate().unwrap();

        // min_unconsolidated_lessons == 0 is rejected.
        let zero_min = TargetDreamsConfig {
            min_unconsolidated_lessons: 0,
            ..Default::default()
        };
        assert!(zero_min.validate().is_err());

        // limit out of 1..=500 is rejected.
        for bad_limit in [0, -1, 501] {
            let bad = TargetDreamsConfig {
                limit: bad_limit,
                ..Default::default()
            };
            assert!(
                bad.validate().is_err(),
                "limit {bad_limit} should be rejected"
            );
        }
        for ok_limit in [1, 100, 500] {
            let ok = TargetDreamsConfig {
                limit: ok_limit,
                ..Default::default()
            };
            ok.validate().unwrap();
        }

        // friction_max_per_sweep out of 1..=10 is rejected.
        assert!(cfg.friction_triage);
        assert_eq!(cfg.friction_max_per_sweep, DEFAULT_FRICTION_MAX_PER_SWEEP);
        assert_eq!(cfg.friction_retention_days, DEFAULT_FRICTION_RETENTION_DAYS);
        for bad_cap in [0, MAX_FRICTION_MAX_PER_SWEEP + 1] {
            let bad = TargetDreamsConfig {
                friction_max_per_sweep: bad_cap,
                ..Default::default()
            };
            assert!(bad.validate().is_err());
        }
        for bad_days in [0, MAX_FRICTION_RETENTION_DAYS + 1] {
            let bad = TargetDreamsConfig {
                friction_retention_days: bad_days,
                ..Default::default()
            };
            assert!(bad.validate().is_err());
        }
    }

    #[test]
    fn dreams_sweep_state_tracks_cadence_clock_skew_and_outcomes() {
        let mut st = DreamsSweepState::default();
        assert!(st.is_target_due("demo", 1_000, DEFAULT_DREAMS_INTERVAL_SECS));
        assert_eq!(st.last_checked_unix(), None);

        // Below threshold records last_checked_unix without setting last_queued_unix.
        st.record_check("demo", 1_000, "below_threshold", None, false);
        assert_eq!(st.targets["demo"].last_checked_unix, 1_000);
        assert_eq!(st.targets["demo"].last_queued_unix, None);
        assert_eq!(st.targets["demo"].last_run_id, None);
        assert_eq!(st.targets["demo"].last_outcome, "below_threshold");
        assert_eq!(st.targets["demo"].consecutive_errors, 0);
        assert_eq!(st.last_checked_unix(), Some(1_000));

        assert!(!st.is_target_due("demo", 1_100, DEFAULT_DREAMS_INTERVAL_SECS));
        assert!(!st.is_target_due("demo", 87_399, DEFAULT_DREAMS_INTERVAL_SECS));
        assert!(st.is_target_due("demo", 87_400, DEFAULT_DREAMS_INTERVAL_SECS));
        // Backward clock skew beyond interval treats target as due rather than wedged.
        assert!(st.is_target_due("demo", 0, DEFAULT_DREAMS_INTERVAL_SECS));

        // Queued check records last_queued_unix and last_run_id.
        st.record_check("demo", 87_400, "queued", Some("run-1".to_owned()), false);
        assert_eq!(st.targets["demo"].last_checked_unix, 87_400);
        assert_eq!(st.targets["demo"].last_queued_unix, Some(87_400));
        assert_eq!(st.targets["demo"].last_run_id.as_deref(), Some("run-1"));
        assert_eq!(st.targets["demo"].last_outcome, "queued");
        assert_eq!(st.last_checked_unix(), Some(87_400));

        // Subsequent below_threshold preserves last_queued_unix and last_run_id.
        st.record_check("demo", 173_800, "below_threshold", None, false);
        assert_eq!(st.targets["demo"].last_checked_unix, 173_800);
        assert_eq!(st.targets["demo"].last_queued_unix, Some(87_400));
        assert_eq!(st.targets["demo"].last_run_id.as_deref(), Some("run-1"));
        assert_eq!(st.targets["demo"].last_outcome, "below_threshold");
    }

    #[test]
    fn dreams_error_backoff_is_bounded_and_capped_by_interval() {
        let mut st = DreamsSweepState::default();
        let expected_delays = [300i64, 900, 3_600, 3_600];
        let mut now = 10_000i64;
        for (idx, expected_delay) in expected_delays.iter().enumerate() {
            st.record_check("demo", now, "error", None, true);
            let entry = &st.targets["demo"];
            assert_eq!(entry.consecutive_errors, (idx + 1) as u32);
            assert_eq!(
                DreamsSweepState::error_backoff_secs(
                    entry.consecutive_errors,
                    DEFAULT_DREAMS_INTERVAL_SECS
                ),
                *expected_delay
            );
            assert!(!st.is_target_due(
                "demo",
                now + expected_delay - 1,
                DEFAULT_DREAMS_INTERVAL_SECS
            ));
            assert!(st.is_target_due("demo", now + expected_delay, DEFAULT_DREAMS_INTERVAL_SECS));
            now += expected_delay;
        }

        // Interval smaller than backoff schedule caps retry delay at interval_secs.
        assert_eq!(DreamsSweepState::error_backoff_secs(3, 600), 600);
        st.record_check("demo", 50_000, "error", None, true);
        assert!(!st.is_target_due("demo", 50_599, 600));
        assert!(st.is_target_due("demo", 50_600, 600));

        // Clean check resets consecutive_errors and restores full interval cadence.
        st.record_check("demo", 60_000, "below_threshold", None, false);
        assert_eq!(st.targets["demo"].consecutive_errors, 0);
        assert!(!st.is_target_due("demo", 60_000 + 3_600, DEFAULT_DREAMS_INTERVAL_SECS));
        assert!(st.is_target_due(
            "demo",
            60_000 + DEFAULT_DREAMS_INTERVAL_SECS as i64,
            DEFAULT_DREAMS_INTERVAL_SECS
        ));
    }

    #[test]
    fn dreams_state_round_trips_prunes_removed_targets_and_computes_next_due() {
        let reg = ProjectRegistry::from_toml_str(
            r#"
version = 2

[targets.alpha]
name = "Alpha"
project = "ALP"
repository = "acme/alpha"
branch = "main"
deployment = "Manual"

[targets.alpha.dreams]
interval_secs = 3600

[targets.beta]
name = "Beta"
project = "BET"
repository = "acme/beta"
branch = "main"
deployment = "Manual"

[targets.beta.dreams]
enabled = false
"#,
        )
        .unwrap();

        let mut st = DreamsSweepState::default();
        st.record_check("alpha", 10_000, "queued", Some("r-alpha".to_owned()), false);
        st.record_check("removed", 10_000, "below_threshold", None, false);

        let val = serde_json::to_value(&st).unwrap();
        let reloaded = DreamsSweepState::from_setting(Some(val));
        assert_eq!(reloaded, st);

        assert!(st.prune_targets(&reg));
        assert!(st.targets.contains_key("alpha"));
        assert!(!st.targets.contains_key("removed"));
        assert!(!st.prune_targets(&reg));

        // Disabled target `beta` does not affect next_due_unix.
        assert_eq!(st.next_due_unix(&reg, 10_500), Some(13_600));
        assert_eq!(st.next_due_unix(&reg, 13_600), Some(13_600));
    }

    #[test]
    fn lint_graduation_dreams_config_defaults_and_bounds() {
        let cfg = TargetDreamsConfig::default();
        assert!(!cfg.lint_graduation);
        assert_eq!(cfg.lint_graduation_max_per_sweep, 1);
        assert_eq!(cfg.lint_graduation_decay_days, 30);
        assert!(cfg.validate().is_ok());

        let bad_cap = TargetDreamsConfig {
            lint_graduation_max_per_sweep: 0,
            ..TargetDreamsConfig::default()
        };
        assert!(bad_cap.validate().is_err());

        let over_cap = TargetDreamsConfig {
            lint_graduation_max_per_sweep: 6,
            ..TargetDreamsConfig::default()
        };
        assert!(over_cap.validate().is_err());

        let bad_decay = TargetDreamsConfig {
            lint_graduation_decay_days: 0,
            ..TargetDreamsConfig::default()
        };
        assert!(bad_decay.validate().is_err());

        let over_decay = TargetDreamsConfig {
            lint_graduation_decay_days: 91,
            ..TargetDreamsConfig::default()
        };
        assert!(over_decay.validate().is_err());
    }

    #[test]
    fn test_weeding_dreams_config_defaults_and_bounds() {
        let cfg = TargetDreamsConfig::default();
        assert!(!cfg.test_weeding);
        assert_eq!(cfg.test_weeding_max_per_sweep, 1);
        assert_eq!(cfg.test_weeding_cooldown_days, 14);
        assert_eq!(cfg.test_weeding_slow_ms, 5_000);
        assert!(cfg.validate().is_ok());

        for bad in [
            TargetDreamsConfig {
                test_weeding_max_per_sweep: 0,
                ..TargetDreamsConfig::default()
            },
            TargetDreamsConfig {
                test_weeding_max_per_sweep: 2,
                ..TargetDreamsConfig::default()
            },
            TargetDreamsConfig {
                test_weeding_cooldown_days: 0,
                ..TargetDreamsConfig::default()
            },
            TargetDreamsConfig {
                test_weeding_cooldown_days: 91,
                ..TargetDreamsConfig::default()
            },
            TargetDreamsConfig {
                test_weeding_slow_ms: 99,
                ..TargetDreamsConfig::default()
            },
            TargetDreamsConfig {
                test_weeding_slow_ms: 300_001,
                ..TargetDreamsConfig::default()
            },
        ] {
            assert!(bad.validate().is_err());
        }
    }
}
