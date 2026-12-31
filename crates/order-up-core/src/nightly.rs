//! Fleet-wide scheduled nightly verification runner domain model.
//!
//! Tracks per-target cadence, pass/fail status, consecutive failures, and
//! cumulative totals persisted under `settings["nightly_sweep_state"]`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// SQLite `settings` key storing serialized [`NightlySweepState`].
pub const NIGHTLY_SWEEP_SETTING_KEY: &str = "nightly_sweep_state";

/// Default cadence for scheduled nightly sweeps (24 hours).
pub const DEFAULT_NIGHTLY_INTERVAL_SECS: u64 = 86_400;

/// Maximum retained length of a target's stored nightly summary/error snippet.
pub const MAX_NIGHTLY_SUMMARY_CHARS: usize = 512;

/// Bounded exponential retry backoff schedule (in seconds) for transient
/// scheduled nightly infrastructure or sweep-level errors: 5m, 15m, 30m, 1h, 4h.
pub const NIGHTLY_ERROR_BACKOFF_SECS: &[i64] = &[300, 900, 1_800, 3_600, 14_400];

/// Returns the bounded retry backoff delay in seconds for `consecutive_errors`,
/// capped at `interval_secs.max(1)`.
pub fn nightly_error_backoff_secs(consecutive_errors: u32, interval_secs: i64) -> i64 {
    let idx = consecutive_errors
        .saturating_sub(1)
        .min((NIGHTLY_ERROR_BACKOFF_SECS.len() - 1) as u32) as usize;
    NIGHTLY_ERROR_BACKOFF_SECS[idx].min(interval_secs.max(1))
}

/// Default cap on regression-fix runs auto-queued by one nightly sweep per target.
pub const DEFAULT_NIGHTLY_AUTO_FIX_MAX_PER_SWEEP: u32 = 2;

/// Upper bound accepted for `auto_regression_fix_max_per_sweep`.
pub const MAX_NIGHTLY_AUTO_FIX_MAX_PER_SWEEP: u32 = 10;

const fn default_auto_fix_max_per_sweep() -> u32 {
    DEFAULT_NIGHTLY_AUTO_FIX_MAX_PER_SWEEP
}

/// Per-target nightly sweep policy in `projects.toml` (`[targets.<id>.nightly]`).
///
/// `auto_regression_fix` is opt-in (default off). When on, a nightly sweep that finds a
/// new failing exact test on the default branch queues a `regression-fix` run, at most
/// `auto_regression_fix_max_per_sweep` per sweep.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetNightlyConfig {
    #[serde(default)]
    pub auto_regression_fix: bool,
    #[serde(default = "default_auto_fix_max_per_sweep")]
    pub auto_regression_fix_max_per_sweep: u32,
}

impl Default for TargetNightlyConfig {
    fn default() -> Self {
        Self {
            auto_regression_fix: false,
            auto_regression_fix_max_per_sweep: DEFAULT_NIGHTLY_AUTO_FIX_MAX_PER_SWEEP,
        }
    }
}

impl TargetNightlyConfig {
    /// Validates the per-sweep auto-queue cap.
    pub fn validate(&self) -> crate::Result<()> {
        if !(1..=MAX_NIGHTLY_AUTO_FIX_MAX_PER_SWEEP)
            .contains(&self.auto_regression_fix_max_per_sweep)
        {
            return Err(crate::OrderUpError::Config(format!(
                "nightly.auto_regression_fix_max_per_sweep must be between 1 and {MAX_NIGHTLY_AUTO_FIX_MAX_PER_SWEEP}"
            )));
        }
        Ok(())
    }
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

/// Outcome of a target's latest scheduled nightly verification run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NightlyStatus {
    Passed,
    Failed,
    Error,
}

impl NightlyStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Error => "error",
        }
    }

    pub fn is_healthy(&self) -> bool {
        matches!(self, Self::Passed)
    }
}

/// Persisted per-target state for the scheduled nightly runner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NightlyTargetState {
    pub target_id: String,
    pub repository: String,
    pub branch: String,
    pub status: NightlyStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stages: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub last_run_unix: i64,
    #[serde(default)]
    pub last_run_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_pass_unix: Option<i64>,
    #[serde(default)]
    pub next_run_unix: i64,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub consecutive_errors: u32,
    #[serde(default)]
    pub total_runs: u64,
    #[serde(default)]
    pub total_failures: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<String>,
}

impl NightlyTargetState {
    pub fn is_due(&self, now_unix: i64, interval_secs: i64) -> bool {
        let interval = interval_secs.max(1);
        now_unix >= self.next_run_unix || self.next_run_unix > now_unix.saturating_add(interval)
    }
}

/// Input parameters for recording one completed nightly target run.
#[derive(Debug, Clone)]
pub struct NightlyTargetRunUpdate {
    pub target_id: String,
    pub repository: String,
    pub branch: String,
    pub status: NightlyStatus,
    pub head: Option<String>,
    pub stages: Vec<String>,
    pub failed_stage: Option<String>,
    pub summary: Option<String>,
    pub duration_ms: Option<u64>,
    pub log_path: Option<String>,
    pub now_unix: i64,
    pub now_iso: String,
    pub interval_secs: i64,
}

/// Fleet-wide persisted nightly runner state stored in `settings["nightly_sweep_state"]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NightlySweepState {
    /// Targets that declare `scheduled` stages and have at least one recorded run.
    #[serde(default)]
    pub targets: BTreeMap<String, NightlyTargetState>,
    /// Next check timestamp for enrolled targets whose manifest currently declares no
    /// runnable `scheduled` stages (prevents cloning on every tick).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub skipped_next_check_unix: BTreeMap<String, i64>,
    /// Consecutive sweep-level failures (registry/DB/orchestration errors).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub sweep_consecutive_errors: u32,
    /// Earliest Unix timestamp to retry a sweep after a sweep-level error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sweep_backoff_until_unix: Option<i64>,
    /// Latest sweep-level error summary (bounded).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sweep_error: Option<String>,
    /// Last target preempted by `lab-gate` so the next sweep rotates past it
    /// instead of starving later due targets on repeated preemption.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_after_target: Option<String>,
}

impl NightlySweepState {
    pub fn from_setting(val: Option<Value>) -> Self {
        val.and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default()
    }

    /// Returns the active sweep-level error backoff deadline if it is still in the future
    /// (within `interval_secs` so backward clock skew never wedges scheduled sweeps).
    pub fn sweep_backoff_active_until(&self, now_unix: i64, interval_secs: i64) -> Option<i64> {
        let interval = interval_secs.max(1);
        let until = self.sweep_backoff_until_unix?;
        if now_unix < until && until <= now_unix.saturating_add(interval) {
            Some(until)
        } else {
            None
        }
    }

    /// Records a sweep-level failure with persisted bounded exponential backoff.
    /// Returns the computed next retry timestamp.
    pub fn record_sweep_error(&mut self, now_unix: i64, interval_secs: i64, summary: &str) -> i64 {
        self.sweep_consecutive_errors = self.sweep_consecutive_errors.saturating_add(1);
        let delay = nightly_error_backoff_secs(self.sweep_consecutive_errors, interval_secs);
        let until = now_unix.saturating_add(delay);
        self.sweep_backoff_until_unix = Some(until);
        let trimmed = summary
            .chars()
            .take(MAX_NIGHTLY_SUMMARY_CHARS)
            .collect::<String>();
        self.last_sweep_error = (!trimmed.trim().is_empty()).then_some(trimmed);
        until
    }

    /// Clears persisted sweep-level error backoff after a sweep completes cleanly.
    /// Returns `true` if any error state was present and cleared.
    pub fn clear_sweep_error(&mut self) -> bool {
        let had_err = self.sweep_consecutive_errors > 0
            || self.sweep_backoff_until_unix.is_some()
            || self.last_sweep_error.is_some();
        self.sweep_consecutive_errors = 0;
        self.sweep_backoff_until_unix = None;
        self.last_sweep_error = None;
        had_err
    }

    /// Retains only entries present in `enrolled_targets` inside both `targets` and
    /// `skipped_next_check_unix`. Returns `true` if any stale target was pruned.
    pub fn retain_enrolled_targets<'a>(
        &mut self,
        enrolled_targets: impl IntoIterator<Item = &'a str>,
    ) -> bool {
        let enrolled: BTreeSet<&str> = enrolled_targets.into_iter().collect();
        let before_targets = self.targets.len();
        let before_skipped = self.skipped_next_check_unix.len();
        self.targets.retain(|k, _| enrolled.contains(k.as_str()));
        self.skipped_next_check_unix
            .retain(|k, _| enrolled.contains(k.as_str()));
        self.targets.len() != before_targets || self.skipped_next_check_unix.len() != before_skipped
    }

    /// Returns `true` when `target_id` is due for a scheduled nightly check at `now_unix`.
    pub fn is_target_due(&self, target_id: &str, now_unix: i64, interval_secs: i64) -> bool {
        let interval = interval_secs.max(1);
        if let Some(entry) = self.targets.get(target_id) {
            return entry.is_due(now_unix, interval);
        }
        if let Some(&next_check) = self.skipped_next_check_unix.get(target_id) {
            return now_unix >= next_check || next_check > now_unix.saturating_add(interval);
        }
        true
    }

    /// Earliest upcoming check timestamp across `enrolled_targets`, respecting any active
    /// sweep-level error backoff, or `None` when no targets are enrolled.
    pub fn next_due_unix<'a>(
        &self,
        enrolled_targets: impl IntoIterator<Item = &'a str>,
        now_unix: i64,
        interval_secs: i64,
    ) -> Option<i64> {
        let interval = interval_secs.max(1);
        let sweep_floor = self.sweep_backoff_active_until(now_unix, interval);
        let mut earliest: Option<i64> = None;
        for target_id in enrolled_targets {
            let next = if self.is_target_due(target_id, now_unix, interval) {
                now_unix
            } else {
                self.targets
                    .get(target_id)
                    .map(|t| t.next_run_unix)
                    .or_else(|| self.skipped_next_check_unix.get(target_id).copied())
                    .unwrap_or(now_unix)
            };
            let effective = sweep_floor.map_or(next, |floor| next.max(floor));
            earliest = Some(match earliest {
                Some(cur) => cur.min(effective),
                None => effective,
            });
        }
        earliest
    }

    /// Returns all targets whose latest nightly run failed or errored (sorted by `target_id`).
    pub fn failing_targets(&self) -> Vec<&NightlyTargetState> {
        self.targets
            .values()
            .filter(|t| !t.status.is_healthy())
            .collect()
    }

    /// Records a completed scheduled nightly run for one target.
    pub fn record_run(&mut self, update: NightlyTargetRunUpdate) {
        self.skipped_next_check_unix.remove(&update.target_id);
        let prev = self.targets.get(&update.target_id);
        let prev_total_runs = prev.map_or(0, |p| p.total_runs);
        let prev_total_failures = prev.map_or(0, |p| p.total_failures);
        let prev_consecutive_failures = prev.map_or(0, |p| p.consecutive_failures);
        let prev_consecutive_errors = prev.map_or(0, |p| p.consecutive_errors);
        let prev_last_pass_unix = prev.and_then(|p| p.last_pass_unix);

        let interval = update.interval_secs.max(1);
        let is_pass = update.status.is_healthy();
        let is_error = matches!(update.status, NightlyStatus::Error);
        let consecutive_errors = if is_error {
            prev_consecutive_errors.saturating_add(1)
        } else {
            0
        };
        let next_delay = if is_error {
            nightly_error_backoff_secs(consecutive_errors, interval)
        } else {
            interval
        };
        let summary = update
            .summary
            .map(|s| {
                s.chars()
                    .take(MAX_NIGHTLY_SUMMARY_CHARS)
                    .collect::<String>()
            })
            .filter(|s| !s.trim().is_empty());

        let state = NightlyTargetState {
            target_id: update.target_id.clone(),
            repository: update.repository,
            branch: update.branch,
            status: update.status,
            head: update.head,
            stages: update.stages,
            failed_stage: if is_pass { None } else { update.failed_stage },
            summary,
            last_run_unix: update.now_unix,
            last_run_at: update.now_iso,
            last_pass_unix: if is_pass {
                Some(update.now_unix)
            } else {
                prev_last_pass_unix
            },
            next_run_unix: update.now_unix.saturating_add(next_delay),
            consecutive_failures: if is_pass {
                0
            } else {
                prev_consecutive_failures.saturating_add(1)
            },
            consecutive_errors,
            total_runs: prev_total_runs.saturating_add(1),
            total_failures: if is_pass {
                prev_total_failures
            } else {
                prev_total_failures.saturating_add(1)
            },
            duration_ms: update.duration_ms,
            log_path: update.log_path,
        };
        self.targets.insert(update.target_id, state);
    }

    /// Records that `target_id` was preempted by higher-priority `lab-gate` work so
    /// the next sweep starts after it without marking `target_id` failed or errored.
    pub fn record_deferred(&mut self, target_id: &str) {
        self.resume_after_target = Some(target_id.to_owned());
    }

    /// Clears any preemption rotation cursor once a sweep completes without deferral.
    pub fn clear_resume_after(&mut self) -> bool {
        self.resume_after_target.take().is_some()
    }

    /// Returns `target_ids` in fair sweep order, rotating past `resume_after_target`
    /// when a prior pass was preempted.
    pub fn ordered_target_ids<'a>(
        &self,
        target_ids: impl IntoIterator<Item = &'a str>,
    ) -> Vec<&'a str> {
        let mut sorted: Vec<&'a str> = target_ids.into_iter().collect();
        sorted.sort_unstable();
        let Some(after) = self.resume_after_target.as_deref() else {
            return sorted;
        };
        let split = sorted.partition_point(|id| *id <= after);
        if split == 0 || split == sorted.len() {
            return sorted;
        }
        let mut rotated = Vec::with_capacity(sorted.len());
        rotated.extend_from_slice(&sorted[split..]);
        rotated.extend_from_slice(&sorted[..split]);
        rotated
    }

    /// Records that `target_id` currently declares no runnable `scheduled` stages so it
    /// will not be re-inspected until `now_unix + interval_secs`.
    pub fn record_no_scheduled_stages(
        &mut self,
        target_id: &str,
        now_unix: i64,
        interval_secs: i64,
    ) {
        self.targets.remove(target_id);
        self.skipped_next_check_unix.insert(
            target_id.to_owned(),
            now_unix.saturating_add(interval_secs.max(1)),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nightly_state_tracks_pass_fail_cadence_and_clock_skew() {
        let mut st = NightlySweepState::default();
        assert!(st.is_target_due("demo", 1_000, 86_400));

        st.record_run(NightlyTargetRunUpdate {
            target_id: "demo".into(),
            repository: "example/demo".into(),
            branch: "main".into(),
            status: NightlyStatus::Failed,
            head: Some("a".repeat(40)),
            stages: vec!["flake-check".into()],
            failed_stage: Some("flake-check".into()),
            summary: Some("vm test failed".into()),
            duration_ms: Some(12_345),
            log_path: None,
            now_unix: 1_000,
            now_iso: "2026-12-14T00:00:00+00:00".into(),
            interval_secs: 86_400,
        });
        assert_eq!(st.failing_targets().len(), 1);
        assert_eq!(st.targets["demo"].consecutive_failures, 1);
        assert_eq!(st.targets["demo"].total_failures, 1);
        assert!(!st.is_target_due("demo", 1_100, 86_400));
        assert!(st.is_target_due("demo", 87_400, 86_400));
        // Clock moved backwards beyond interval: treat as due rather than wedged.
        assert!(st.is_target_due("demo", 0, 86_400));

        st.record_run(NightlyTargetRunUpdate {
            target_id: "demo".into(),
            repository: "example/demo".into(),
            branch: "main".into(),
            status: NightlyStatus::Passed,
            head: Some("b".repeat(40)),
            stages: vec!["flake-check".into()],
            failed_stage: None,
            summary: None,
            duration_ms: Some(9_000),
            log_path: None,
            now_unix: 87_400,
            now_iso: "2026-12-15T00:00:00+00:00".into(),
            interval_secs: 86_400,
        });
        assert!(st.failing_targets().is_empty());
        assert_eq!(st.targets["demo"].consecutive_failures, 0);
        assert_eq!(st.targets["demo"].total_runs, 2);
        assert_eq!(st.targets["demo"].total_failures, 1);
        assert_eq!(st.targets["demo"].last_pass_unix, Some(87_400));
    }

    #[test]
    fn nightly_error_uses_bounded_exponential_backoff_and_sweep_pruning() {
        let mut st = NightlySweepState::default();
        let expected_delays = [300, 900, 1_800, 3_600, 14_400, 14_400];
        let mut now = 10_000i64;
        for (idx, expected_delay) in expected_delays.iter().enumerate() {
            st.record_run(NightlyTargetRunUpdate {
                target_id: "demo".into(),
                repository: "example/demo".into(),
                branch: "main".into(),
                status: NightlyStatus::Error,
                head: None,
                stages: Vec::new(),
                failed_stage: None,
                summary: Some("verifier unavailable".into()),
                duration_ms: Some(100),
                log_path: None,
                now_unix: now,
                now_iso: "2026-12-14T00:00:00+00:00".into(),
                interval_secs: 86_400,
            });
            let entry = &st.targets["demo"];
            assert_eq!(entry.consecutive_errors, (idx + 1) as u32);
            assert_eq!(entry.next_run_unix, now + expected_delay);
            assert!(!st.is_target_due("demo", now + expected_delay - 1, 86_400));
            assert!(st.is_target_due("demo", now + expected_delay, 86_400));
            now += expected_delay;
        }

        // Backoff is capped at interval_secs when interval_secs is smaller than schedule.
        st.record_run(NightlyTargetRunUpdate {
            target_id: "demo".into(),
            repository: "example/demo".into(),
            branch: "main".into(),
            status: NightlyStatus::Error,
            head: None,
            stages: Vec::new(),
            failed_stage: None,
            summary: Some("transient".into()),
            duration_ms: None,
            log_path: None,
            now_unix: 50_000,
            now_iso: "2026-12-14T00:00:00+00:00".into(),
            interval_secs: 600,
        });
        assert_eq!(st.targets["demo"].next_run_unix, 50_600);

        // Passing resets consecutive_errors and restores full interval cadence.
        st.record_run(NightlyTargetRunUpdate {
            target_id: "demo".into(),
            repository: "example/demo".into(),
            branch: "main".into(),
            status: NightlyStatus::Passed,
            head: Some("c".repeat(40)),
            stages: vec!["flake-check".into()],
            failed_stage: None,
            summary: None,
            duration_ms: Some(500),
            log_path: None,
            now_unix: 60_000,
            now_iso: "2026-12-14T00:00:00+00:00".into(),
            interval_secs: 86_400,
        });
        assert_eq!(st.targets["demo"].consecutive_errors, 0);
        assert_eq!(st.targets["demo"].next_run_unix, 60_000 + 86_400);

        // Sweep-level error backoff persists and floors next_due_unix.
        let until1 = st.record_sweep_error(70_000, 86_400, "registry read failed");
        assert_eq!(until1, 70_300);
        assert_eq!(st.sweep_consecutive_errors, 1);
        assert_eq!(st.sweep_backoff_active_until(70_100, 86_400), Some(70_300));
        // Even for a never-run target that would otherwise be due at 70_100, next_due_unix respects backoff.
        assert_eq!(
            st.next_due_unix(["demo", "fresh"], 70_100, 86_400),
            Some(70_300)
        );
        let until2 = st.record_sweep_error(70_300, 86_400, "registry read failed again");
        assert_eq!(until2, 71_200);
        assert_eq!(st.sweep_consecutive_errors, 2);
        // Round-trip through JSON setting preserves sweep backoff.
        let val = serde_json::to_value(&st).unwrap();
        let reloaded = NightlySweepState::from_setting(Some(val));
        assert_eq!(reloaded, st);
        assert!(st.clear_sweep_error());
        assert_eq!(st.sweep_consecutive_errors, 0);
        assert_eq!(st.sweep_backoff_active_until(70_400, 86_400), None);

        // Unenrolled target pruning cleans both `targets` and `skipped_next_check_unix`.
        st.record_no_scheduled_stages("stale-skip", 70_000, 86_400);
        st.record_run(NightlyTargetRunUpdate {
            target_id: "stale-red".into(),
            repository: "example/stale".into(),
            branch: "main".into(),
            status: NightlyStatus::Failed,
            head: None,
            stages: vec!["flake-check".into()],
            failed_stage: Some("flake-check".into()),
            summary: Some("failed before unenrollment".into()),
            duration_ms: None,
            log_path: None,
            now_unix: 70_000,
            now_iso: "2026-12-14T00:00:00+00:00".into(),
            interval_secs: 86_400,
        });
        assert!(st.retain_enrolled_targets(["demo"]));
        assert!(st.targets.contains_key("demo"));
        assert!(!st.targets.contains_key("stale-red"));
        assert!(!st.skipped_next_check_unix.contains_key("stale-skip"));
        assert!(!st.retain_enrolled_targets(["demo"]));
    }

    #[test]
    fn ordered_target_ids_rotates_fairly_after_preemption() {
        let mut st = NightlySweepState::default();
        assert_eq!(
            st.ordered_target_ids(["gamma", "alpha", "beta"]),
            vec!["alpha", "beta", "gamma"]
        );

        st.record_deferred("alpha");
        assert_eq!(
            st.ordered_target_ids(["gamma", "alpha", "beta"]),
            vec!["beta", "gamma", "alpha"]
        );

        st.record_deferred("beta");
        assert_eq!(
            st.ordered_target_ids(["gamma", "alpha", "beta"]),
            vec!["gamma", "alpha", "beta"]
        );

        // Cursor at last target wraps cleanly back to start.
        st.record_deferred("gamma");
        assert_eq!(
            st.ordered_target_ids(["gamma", "alpha", "beta"]),
            vec!["alpha", "beta", "gamma"]
        );

        // Cursor survives JSON round-trip and clears cleanly.
        let val = serde_json::to_value(&st).unwrap();
        let reloaded = NightlySweepState::from_setting(Some(val));
        assert_eq!(reloaded.resume_after_target.as_deref(), Some("gamma"));
        assert!(st.clear_resume_after());
        assert_eq!(st.resume_after_target, None);

        // Legacy persisted JSON without `resume_after_target` loads cleanly and omits the field when unset.
        let legacy = NightlySweepState::from_setting(Some(serde_json::json!({ "targets": {} })));
        assert_eq!(legacy.resume_after_target, None);
        let serialized = serde_json::to_value(&legacy).unwrap();
        assert!(serialized.get("resume_after_target").is_none());
    }
}
