//! Deployment-owned Git landing policy and durable branch queue state.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

pub use crate::land_queue::{bisect_batch, CoalesceDecision, MAX_COALESCE_SECS};
use crate::{OrderUpError, Result};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MergeMode {
    #[default]
    Manual,
    Review,
    Approval,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LandStrategy {
    #[default]
    Forge,
    FastForward,
}

/// Default glob denylist for bounded automatic merging (`[targets.<id>.merge.auto_bounds]`).
pub const DEFAULT_AUTO_MERGE_EXCLUDE_PATHS: &[&str] = &[
    ".github/workflows/**",
    ".order-up.toml",
    "deploy/**",
    "migrations/**",
    "**/Dockerfile*",
    "nix/**",
    "**/auth/**",
    "**/security/**",
    "**/isolation*",
    "**/job_binding*",
    "Cargo.toml",
    "Cargo.lock",
    "package.json",
    "pnpm-lock.yaml",
    "flake.lock",
];

fn default_auto_merge_exclude_paths() -> Vec<String> {
    DEFAULT_AUTO_MERGE_EXCLUDE_PATHS
        .iter()
        .map(|pat| (*pat).to_owned())
        .collect()
}

// `0` means unlimited for every size/throughput cap: branch protection, required CI,
// independent review, and signed commits stay the real merge gates.
const fn default_max_files_changed() -> usize {
    0
}
const fn default_max_loc_changed() -> usize {
    0
}
const fn default_max_merges_per_hour() -> usize {
    0
}
const fn default_true() -> bool {
    true
}

/// Optional per-repository guardrails for unattended automatic PR merging.
///
/// When omitted or `enabled = false`, the target is always allowed to merge once
/// required CI and independent review pass (subject to Land Queue + GitHub branch
/// protection). When `enabled = true`, every configured bound is enforced both at
/// enrollment and immediately before `merge_pr`; non-qualifying PRs stay Open
/// (Ready for review) for human merge. `max_files_changed`, `max_loc_changed`, and
/// `max_merges_per_hour` default to `0` (unlimited); a positive value opts into a cap.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AutoMergeBounds {
    pub enabled: bool,
    #[serde(default = "default_max_files_changed")]
    pub max_files_changed: usize,
    #[serde(default = "default_max_loc_changed")]
    pub max_loc_changed: usize,
    #[serde(default = "default_auto_merge_exclude_paths")]
    pub exclude_paths: Vec<String>,
    #[serde(default = "default_true")]
    pub require_cross_family_review: bool,
    #[serde(default)]
    pub allow_carried_review: bool,
    #[serde(default = "default_true")]
    pub require_signed_commits: bool,
    #[serde(default = "default_true")]
    pub require_zero_unresolved_threads: bool,
    #[serde(default = "default_true")]
    pub require_zero_human_calls: bool,
    #[serde(default = "default_max_merges_per_hour")]
    pub max_merges_per_hour: usize,
    #[serde(default = "default_true")]
    pub pause_on_main_red: bool,
}

impl Default for AutoMergeBounds {
    fn default() -> Self {
        Self {
            enabled: false,
            max_files_changed: default_max_files_changed(),
            max_loc_changed: default_max_loc_changed(),
            exclude_paths: default_auto_merge_exclude_paths(),
            require_cross_family_review: true,
            allow_carried_review: false,
            require_signed_commits: true,
            require_zero_unresolved_threads: true,
            require_zero_human_calls: true,
            max_merges_per_hour: default_max_merges_per_hour(),
            pause_on_main_red: true,
        }
    }
}

impl AutoMergeBounds {
    /// `max_files_changed` cap, or `None` when `0` (unlimited).
    pub fn files_changed_cap(&self) -> Option<usize> {
        (self.max_files_changed > 0).then_some(self.max_files_changed)
    }

    /// `max_loc_changed` cap, or `None` when `0` (unlimited).
    pub fn loc_changed_cap(&self) -> Option<usize> {
        (self.max_loc_changed > 0).then_some(self.max_loc_changed)
    }

    /// `max_merges_per_hour` cap, or `None` when `0` (unlimited).
    pub fn merges_per_hour_cap(&self) -> Option<usize> {
        (self.max_merges_per_hour > 0).then_some(self.max_merges_per_hour)
    }

    pub fn validate(&self) -> Result<()> {
        for pat in &self.exclude_paths {
            if pat.trim().is_empty()
                || pat.starts_with('/')
                || pat.contains(char::is_control)
                || pat.split('/').any(|seg| seg == "..")
            {
                return Err(OrderUpError::Config(format!(
                    "auto_bounds.exclude_paths contains invalid glob `{pat}`"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MergePolicy {
    pub mode: MergeMode,
    pub land: LandStrategy,
    pub worker: Option<std::path::PathBuf>,
    pub approvers: Vec<String>,
    pub remote: Option<String>,
    pub max_rebuilds: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_bounds: Option<AutoMergeBounds>,
}

impl Default for MergePolicy {
    fn default() -> Self {
        Self {
            mode: MergeMode::Manual,
            land: LandStrategy::Forge,
            worker: None,
            approvers: Vec::new(),
            remote: None,
            max_rebuilds: 3,
            auto_bounds: None,
        }
    }
}

impl MergePolicy {
    /// Returns the configured [`AutoMergeBounds`] only when explicitly enabled.
    pub fn active_auto_bounds(&self) -> Option<&AutoMergeBounds> {
        self.auto_bounds.as_ref().filter(|b| b.enabled)
    }

    /// Normalize flat target fields (`merge = "review"`, `land = "forge"`, ...) and/or
    /// nested `[targets.<id>.merge]` (including `[targets.<id>.merge.auto_bounds]`)
    /// for both registry readers.
    pub fn take_from_target(target: &mut toml::Table) -> Result<Self> {
        let mut settings = toml::Table::new();
        for key in ["land", "approvers", "remote", "max_rebuilds", "worker"] {
            if let Some(value) = target.remove(key) {
                settings.insert(key.into(), value);
            }
        }
        if let Some(merge_val) = target.remove("merge") {
            match merge_val {
                toml::Value::Table(tbl) => {
                    for (k, v) in tbl {
                        if settings.contains_key(&k) {
                            return Err(OrderUpError::Config(format!(
                                "Duplicate landing policy setting `{k}` in both target and [merge] table"
                            )));
                        }
                        settings.insert(k, v);
                    }
                }
                other => {
                    settings.insert("mode".into(), other);
                }
            }
        }
        let policy: Self = toml::Value::Table(settings)
            .try_into()
            .map_err(|e| OrderUpError::Config(format!("Invalid landing policy: {e}")))?;
        policy.validate()?;
        Ok(policy)
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(bounds) = &self.auto_bounds {
            bounds.validate()?;
        }
        if self.land == LandStrategy::Forge && (self.remote.is_some() || self.worker.is_some()) {
            return Err(OrderUpError::Config(
                "remote and worker require fast-forward landing".into(),
            ));
        }
        if self.worker.as_ref().is_some_and(|path| !path.is_absolute()) {
            return Err(OrderUpError::Config(
                "The worker executable must be an absolute path".into(),
            ));
        }
        if (self.mode == MergeMode::Approval) == self.approvers.is_empty()
            || self.approvers.iter().any(|p| !matches!(p.split_once(':'), Some(("person" | "agent", name)) if crate::actor::is_valid_actor_name(name))) {
            return Err(OrderUpError::Config("Only approval mode requires a nonempty list of person:name or agent:name approvers".into()));
        }
        if let Some(url) = &self.remote {
            let valid = url.starts_with('/')
                || url.starts_with("file:///")
                || url.starts_with("git@") && url.contains(':')
                || url.strip_prefix("ssh://").is_some_and(|s| {
                    !s.split('@')
                        .next()
                        .is_some_and(|u| s.contains('@') && u.contains(':'))
                })
                || url
                    .strip_prefix("https://")
                    .is_some_and(|s| !s.contains('@'));
            if !valid || url.contains(['?', '#']) || url.contains(char::is_control) {
                return Err(OrderUpError::Config(
                    "Use a credential-free Git remote (absolute path, file, SSH or HTTPS)".into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GitEnqueue {
    pub target: String,
    pub target_ref: String,
    pub source_ref: String,
    pub source_head: String,
    pub enqueued_by: String,
    pub review_receipt: String,
    pub approval: Option<String>,
}

impl GitEnqueue {
    /// Recheck trusted enrollment and recorded proof immediately before each effect.
    /// RPC callers supply neither the proof nor the principal.
    pub fn permits(&self, profile: &crate::config::TargetProfile) -> bool {
        let Ok(review) = serde_json::from_str::<Value>(&self.review_receipt) else {
            return false;
        };
        if self.target_ref != profile.branch
            || self.source_ref == self.target_ref
            || review["head"] != self.source_head
            || review["profile_hash"] != profile.digest()
            || review["run_id"].as_str().is_none_or(str::is_empty)
            || review["attempt"].as_u64().is_none_or(|n| n == 0)
        {
            return false;
        }
        match profile.merge.mode {
            MergeMode::Manual => self.enqueued_by.starts_with("person:"),
            MergeMode::Review => true,
            MergeMode::Approval => {
                profile.merge.approvers.contains(&self.enqueued_by)
                    && self
                        .approval
                        .as_deref()
                        .and_then(|text| serde_json::from_str::<Value>(text).ok())
                        .is_some_and(|proof| {
                            proof["head"] == self.source_head
                                && proof["approver"] == self.enqueued_by
                                && proof["decision"] == "approve"
                        })
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitQueueState {
    Queued,
    Building,
    Verifying,
    Landing,
    Merged,
    Stale,
    NeedsYou,
    Failed,
    Cancelled,
}

impl GitQueueState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Building => "building",
            Self::Verifying => "verifying",
            Self::Landing => "landing",
            Self::Merged => "merged",
            Self::Stale => "stale",
            Self::NeedsYou => "needs_you",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
    pub fn is_active(self) -> bool {
        matches!(
            self,
            Self::Queued | Self::Building | Self::Verifying | Self::Landing
        )
    }
    pub fn allows(self, next: Self) -> bool {
        use GitQueueState::*;
        match next {
            NeedsYou | Stale => self.is_active(),
            Cancelled => matches!(self, Queued | Building | Verifying),
            Building => matches!(self, Queued | Landing | Verifying),
            Verifying => self == Building,
            Landing | Failed => self == Verifying,
            Merged => self == Landing,
            Queued => false,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GitQueueEntry {
    pub id: i64,
    #[serde(flatten)]
    pub request: GitEnqueue,
    pub state: GitQueueState,
    pub candidate: Option<String>,
    pub base: Option<String>,
    pub message: Option<String>,
    pub receipt: Option<String>,
    pub rebuilds: u32,
    pub enqueued_at: String,
}

/// Select the next batch of consecutive `Queued` plain-Git entries targeting the same
/// `(target, target_ref)`, capped to `max_batch_size.max(1)` (matching `plan_land_batch`; no upper ceiling).
pub fn plan_git_batch(entries: &[GitQueueEntry], max_batch_size: usize) -> Vec<usize> {
    let cap = max_batch_size.max(1);
    let Some(first_idx) = entries
        .iter()
        .position(|e| e.state == GitQueueState::Queued)
    else {
        return Vec::new();
    };
    let first = &entries[first_idx];
    let mut batch = vec![first_idx];
    if cap == 1 {
        return batch;
    }
    for (idx, entry) in entries.iter().enumerate().skip(first_idx + 1) {
        if batch.len() >= cap {
            break;
        }
        if entry.state == GitQueueState::Queued
            && entry.request.target == first.request.target
            && entry.request.target_ref == first.request.target_ref
        {
            batch.push(idx);
        }
    }
    batch
}

/// Decide whether to hold a short plain-Git batch so near-simultaneous branch queue adds
/// can coalesce into a single fast-forward verification chain.
///
/// Mirrors [`crate::land_queue::coalesce_decision`]: waits only when `max_batch_size >= 2`,
/// `window_secs > 0` (clamped to [`MAX_COALESCE_SECS`]), and the planned batch is shorter
/// than `max_batch_size`. Uses `oldest enqueued_at + window` as a strict starvation bound.
pub fn git_coalesce_decision(
    entries: &[GitQueueEntry],
    max_batch_size: usize,
    window_secs: u64,
    now: OffsetDateTime,
) -> CoalesceDecision {
    let cap = max_batch_size.max(1);
    let window = window_secs.min(MAX_COALESCE_SECS);
    if cap < 2 || window == 0 {
        return CoalesceDecision::Proceed;
    }
    let batch = plan_git_batch(entries, cap);
    if batch.is_empty() || batch.len() >= cap {
        return CoalesceDecision::Proceed;
    }
    let mut oldest: Option<OffsetDateTime> = None;
    for idx in batch {
        let Ok(t) = OffsetDateTime::parse(entries[idx].enqueued_at.trim(), &Rfc3339) else {
            return CoalesceDecision::Proceed;
        };
        oldest = Some(oldest.map_or(t, |o| o.min(t)));
    }
    let Some(oldest) = oldest else {
        return CoalesceDecision::Proceed;
    };
    let waited = (now - oldest).whole_seconds().max(0) as u64;
    if waited >= window {
        CoalesceDecision::Proceed
    } else {
        CoalesceDecision::Wait {
            remaining_secs: window - waited,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn sample_git_entry(
        id: i64,
        target: &str,
        target_ref: &str,
        state: GitQueueState,
        ts: &str,
    ) -> GitQueueEntry {
        GitQueueEntry {
            id,
            request: GitEnqueue {
                target: target.to_owned(),
                target_ref: target_ref.to_owned(),
                source_ref: format!("feat-{id}"),
                source_head: "a".repeat(40),
                enqueued_by: "controller".to_owned(),
                review_receipt: "{}".to_owned(),
                approval: None,
            },
            state,
            candidate: None,
            base: None,
            message: None,
            receipt: None,
            rebuilds: 0,
            enqueued_at: ts.to_owned(),
        }
    }

    #[test]
    fn plan_git_batch_groups_matching_queued_entries_without_upper_cap() {
        let entries = vec![
            sample_git_entry(
                1,
                "demo",
                "main",
                GitQueueState::Queued,
                "2026-01-01T00:00:00Z",
            ),
            sample_git_entry(
                2,
                "other",
                "main",
                GitQueueState::Queued,
                "2026-01-01T00:00:01Z",
            ),
            sample_git_entry(
                3,
                "demo",
                "main",
                GitQueueState::Queued,
                "2026-01-01T00:00:02Z",
            ),
            sample_git_entry(
                4,
                "demo",
                "release",
                GitQueueState::Queued,
                "2026-01-01T00:00:03Z",
            ),
            sample_git_entry(
                5,
                "demo",
                "main",
                GitQueueState::Queued,
                "2026-01-01T00:00:04Z",
            ),
            sample_git_entry(
                6,
                "demo",
                "main",
                GitQueueState::Queued,
                "2026-01-01T00:00:05Z",
            ),
            sample_git_entry(
                7,
                "demo",
                "main",
                GitQueueState::Queued,
                "2026-01-01T00:00:06Z",
            ),
        ];
        assert_eq!(plan_git_batch(&entries, 1), vec![0]);
        assert_eq!(plan_git_batch(&entries, 3), vec![0, 2, 4]);
        assert_eq!(plan_git_batch(&entries, 0), vec![0]);
        assert_eq!(plan_git_batch(&entries, 4), vec![0, 2, 4, 5]);
        assert_eq!(plan_git_batch(&entries, 8), vec![0, 2, 4, 5, 6]);
    }

    #[test]
    fn git_coalesce_decision_waits_until_window_or_full_batch() {
        let now = OffsetDateTime::parse("2026-01-01T00:00:20Z", &Rfc3339).unwrap();
        let entries = vec![
            sample_git_entry(
                1,
                "demo",
                "main",
                GitQueueState::Queued,
                "2026-01-01T00:00:00Z",
            ),
            sample_git_entry(
                2,
                "demo",
                "main",
                GitQueueState::Queued,
                "2026-01-01T00:00:10Z",
            ),
        ];
        assert_eq!(
            git_coalesce_decision(&entries, 4, 45, now),
            CoalesceDecision::Wait { remaining_secs: 25 }
        );
        // Full batch proceeds immediately.
        assert_eq!(
            git_coalesce_decision(&entries, 2, 45, now),
            CoalesceDecision::Proceed
        );
        // Past window proceeds immediately.
        let later = OffsetDateTime::parse("2026-01-01T00:00:50Z", &Rfc3339).unwrap();
        assert_eq!(
            git_coalesce_decision(&entries, 4, 45, later),
            CoalesceDecision::Proceed
        );
    }

    proptest! {
        #[test]
        fn landing_requires_verification_and_terminal_states_never_reopen(steps in prop::collection::vec(0usize..9, 1..100)) {
            use GitQueueState::*;
            let mut state = Queued;
            for step in steps {
                let next = [Queued, Building, Verifying, Landing, Merged, Stale, NeedsYou, Failed, Cancelled][step];
                if state.allows(next) {
                    prop_assert!(state.is_active());
                    if next == Merged { prop_assert_eq!(state, Landing); }
                    if next == Landing { prop_assert_eq!(state, Verifying); }
                    state = next;
                }
            }
        }
    }
}
