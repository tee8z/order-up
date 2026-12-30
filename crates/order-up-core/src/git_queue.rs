//! Deployment-owned Git landing policy and durable branch queue state.
use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use uuid::Uuid;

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
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub block_irreversible_assumptions: bool,
}

fn is_true(v: &bool) -> bool {
    *v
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
            block_irreversible_assumptions: true,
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

/// Exact verification identity recorded on a passing full verification round.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerificationIdentity {
    pub base: Option<String>,
    pub fingerprint: String,
    pub profile_hash: String,
    pub stage_hash: Option<String>,
    pub target_id: String,
    pub tree: Option<String>,
}

/// Typed review proof serialized into [`GitEnqueue::review_receipt`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReviewReceiptProof {
    pub run_id: String,
    pub attempt: NonZeroU64,
    pub head: String,
    pub profile_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<VerificationIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Value>,
}

impl ReviewReceiptProof {
    /// Attempt number as stored in SQLite (`runs.attempt`).
    pub fn attempt_i64(&self) -> Result<i64> {
        i64::try_from(self.attempt.get())
            .map_err(|_| OrderUpError::InvalidData("Review receipt attempt overflows i64".into()))
    }

    /// True iff this proof binds a non-empty run to the exact source head and profile digest.
    pub fn matches_enqueue(&self, source_head: &str, profile_digest: &str) -> bool {
        !self.run_id.is_empty() && self.head == source_head && self.profile_hash == profile_digest
    }
}

/// Decision recorded in an enrollment approval proof.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalDecision {
    Pending,
    Approve,
    Decline,
}

/// Persisted human or agent approval proof serialized into [`GitEnqueue::approval`]
/// and the `git-approval:*` settings record.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ApprovalProof {
    pub head: String,
    pub approver: String,
    pub decision: ApprovalDecision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<Value>,
}

impl ApprovalProof {
    /// Construct an explicit human operator approval for `head`.
    pub fn human_approved(approver: impl Into<String>, head: impl Into<String>) -> Self {
        Self {
            head: head.into(),
            approver: approver.into(),
            decision: ApprovalDecision::Approve,
            session: None,
            provider: None,
            model: None,
            verdict: None,
        }
    }

    /// Construct an in-flight agent approval record before launching the review session.
    pub fn pending_agent(
        head: impl Into<String>,
        approver: impl Into<String>,
        session: Uuid,
        provider: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        Self {
            head: head.into(),
            approver: approver.into(),
            decision: ApprovalDecision::Pending,
            session: Some(session),
            provider: Some(provider.into()),
            model: Some(model.into()),
            verdict: None,
        }
    }

    /// Resolve a pending approval record with the final decision and structured verdict.
    pub fn resolve(mut self, approved: bool, verdict: Value) -> Self {
        self.decision = if approved {
            ApprovalDecision::Approve
        } else {
            ApprovalDecision::Decline
        };
        self.verdict = Some(verdict);
        self
    }

    /// True iff this proof records an explicit approval matching `head` and `approver`.
    pub fn is_approved_for(&self, head: &str, approver: &str) -> bool {
        self.decision == ApprovalDecision::Approve && self.head == head && self.approver == approver
    }
}

/// Batch metadata carried on a passed multi-branch verification receipt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchReceiptInfo {
    pub tip: String,
    pub is_batch: bool,
}

/// Mutually exclusive verification outcomes persisted in [`GitQueueEntry::receipt`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GitVerificationOutcome {
    WorkerPassed,
    VerifiedPassed {
        tree: String,
        policy: String,
        quick: Vec<String>,
        verification: Vec<String>,
        batch: Option<BatchReceiptInfo>,
    },
    Failed {
        stage: String,
        log: Option<String>,
    },
}

/// Verification receipt persisted in `git_queue.receipt` before landing or failing.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    try_from = "RawGitVerificationReceipt",
    into = "RawGitVerificationReceipt"
)]
pub struct GitVerificationReceipt {
    pub head: String,
    pub base: String,
    pub outcome: GitVerificationOutcome,
}

impl GitVerificationReceipt {
    pub fn worker_passed(head: impl Into<String>, base: impl Into<String>) -> Self {
        Self {
            head: head.into(),
            base: base.into(),
            outcome: GitVerificationOutcome::WorkerPassed,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn verified_passed(
        head: impl Into<String>,
        base: impl Into<String>,
        tree: impl Into<String>,
        policy: impl Into<String>,
        quick: Vec<String>,
        verification: Vec<String>,
        batch: Option<BatchReceiptInfo>,
    ) -> Self {
        Self {
            head: head.into(),
            base: base.into(),
            outcome: GitVerificationOutcome::VerifiedPassed {
                tree: tree.into(),
                policy: policy.into(),
                quick,
                verification,
                batch,
            },
        }
    }

    pub fn failed(
        head: impl Into<String>,
        base: impl Into<String>,
        stage: impl Into<String>,
        log: Option<String>,
    ) -> Self {
        Self {
            head: head.into(),
            base: base.into(),
            outcome: GitVerificationOutcome::Failed {
                stage: stage.into(),
                log,
            },
        }
    }

    /// True iff this receipt proves verification passed for the exact `(candidate, base)` pair.
    pub fn permits_landing(&self, candidate: &str, base: &str) -> bool {
        self.head == candidate
            && self.base == base
            && matches!(
                self.outcome,
                GitVerificationOutcome::WorkerPassed
                    | GitVerificationOutcome::VerifiedPassed { .. }
            )
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGitVerificationReceipt {
    head: String,
    base: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    batch_tip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    batch: Option<bool>,
    passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    worker: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tree: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quick: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verification: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log: Option<String>,
}

impl From<GitVerificationReceipt> for RawGitVerificationReceipt {
    fn from(value: GitVerificationReceipt) -> Self {
        let mut raw = Self {
            head: value.head,
            base: value.base,
            batch_tip: None,
            batch: None,
            passed: true,
            worker: None,
            tree: None,
            policy: None,
            quick: None,
            verification: None,
            stage: None,
            log: None,
        };
        match value.outcome {
            GitVerificationOutcome::WorkerPassed => {
                raw.worker = Some(true);
            }
            GitVerificationOutcome::VerifiedPassed {
                tree,
                policy,
                quick,
                verification,
                batch,
            } => {
                raw.tree = Some(tree);
                raw.policy = Some(policy);
                raw.quick = Some(quick);
                raw.verification = Some(verification);
                if let Some(info) = batch {
                    raw.batch_tip = Some(info.tip);
                    raw.batch = Some(info.is_batch);
                }
            }
            GitVerificationOutcome::Failed { stage, log } => {
                raw.passed = false;
                raw.stage = Some(stage);
                raw.log = log;
            }
        }
        raw
    }
}

impl TryFrom<RawGitVerificationReceipt> for GitVerificationReceipt {
    type Error = String;

    fn try_from(raw: RawGitVerificationReceipt) -> std::result::Result<Self, Self::Error> {
        let outcome = if raw.passed {
            if raw.stage.is_some() || raw.log.is_some() {
                return Err("passed receipt cannot carry failure stage or log".into());
            }
            match raw.worker {
                Some(true) => {
                    if raw.tree.is_some()
                        || raw.policy.is_some()
                        || raw.quick.is_some()
                        || raw.verification.is_some()
                        || raw.batch_tip.is_some()
                        || raw.batch.is_some()
                    {
                        return Err("worker receipt cannot carry local verification fields".into());
                    }
                    GitVerificationOutcome::WorkerPassed
                }
                Some(false) => {
                    return Err("passed receipt cannot set worker=false".into());
                }
                None => {
                    let batch = match (raw.batch_tip, raw.batch) {
                        (None, None) => None,
                        (Some(tip), Some(is_batch)) => Some(BatchReceiptInfo { tip, is_batch }),
                        _ => {
                            return Err("batch_tip and batch must both be present or absent".into())
                        }
                    };
                    let tree = raw
                        .tree
                        .ok_or_else(|| "passed local receipt requires tree".to_string())?;
                    let policy = raw
                        .policy
                        .ok_or_else(|| "passed local receipt requires policy".to_string())?;
                    let quick = raw
                        .quick
                        .ok_or_else(|| "passed local receipt requires quick stages".to_string())?;
                    let verification = raw.verification.ok_or_else(|| {
                        "passed local receipt requires verification stages".to_string()
                    })?;
                    GitVerificationOutcome::VerifiedPassed {
                        tree,
                        policy,
                        quick,
                        verification,
                        batch,
                    }
                }
            }
        } else {
            if raw.worker.is_some()
                || raw.tree.is_some()
                || raw.policy.is_some()
                || raw.quick.is_some()
                || raw.verification.is_some()
                || raw.batch_tip.is_some()
                || raw.batch.is_some()
            {
                return Err("failed receipt cannot carry passing verification fields".into());
            }
            let stage = raw
                .stage
                .ok_or_else(|| "failed receipt requires stage".to_string())?;
            GitVerificationOutcome::Failed {
                stage,
                log: raw.log,
            }
        };
        Ok(Self {
            head: raw.head,
            base: raw.base,
            outcome,
        })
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
    /// Decode the typed review receipt bound to this enrollment request.
    pub fn parse_review_receipt(&self) -> Result<ReviewReceiptProof> {
        let proof: ReviewReceiptProof = serde_json::from_str(&self.review_receipt)
            .map_err(|e| OrderUpError::InvalidData(format!("Invalid review receipt: {e}")))?;
        if proof.run_id.is_empty() {
            return Err(OrderUpError::InvalidData(
                "Review receipt missing run_id".into(),
            ));
        }
        Ok(proof)
    }

    /// Decode the optional approval proof bound to this enrollment request.
    pub fn parse_approval(&self) -> Result<Option<ApprovalProof>> {
        self.approval
            .as_deref()
            .map(|text| {
                serde_json::from_str::<ApprovalProof>(text)
                    .map_err(|e| OrderUpError::InvalidData(format!("Invalid approval proof: {e}")))
            })
            .transpose()
    }

    /// True iff this enrollment carries an explicit human operator approval
    /// (never an agent session or unattended controller enrollment) bound to
    /// the exact `source_head` and `enqueued_by` principal.
    pub fn has_explicit_human_approval(&self) -> bool {
        self.enqueued_by.starts_with("person:")
            && self.parse_approval().ok().flatten().is_some_and(|proof| {
                proof.session.is_none()
                    && proof.is_approved_for(&self.source_head, &self.enqueued_by)
            })
    }

    /// Recheck trusted enrollment and recorded proof immediately before each effect.
    /// RPC callers supply neither the proof nor the principal.
    pub fn permits(&self, profile: &crate::config::TargetProfile) -> bool {
        let Ok(review) = self.parse_review_receipt() else {
            return false;
        };
        if self.target_ref != profile.branch
            || self.source_ref == self.target_ref
            || !review.matches_enqueue(&self.source_head, &profile.digest())
        {
            return false;
        }
        match profile.merge.mode {
            MergeMode::Manual => self.enqueued_by.starts_with("person:"),
            MergeMode::Review => true,
            MergeMode::Approval => {
                profile.merge.approvers.contains(&self.enqueued_by)
                    && self.parse_approval().ok().flatten().is_some_and(|proof| {
                        proof.is_approved_for(&self.source_head, &self.enqueued_by)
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
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "queued" => Some(Self::Queued),
            "building" => Some(Self::Building),
            "verifying" => Some(Self::Verifying),
            "landing" => Some(Self::Landing),
            "merged" => Some(Self::Merged),
            "stale" => Some(Self::Stale),
            "needs_you" => Some(Self::NeedsYou),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }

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

impl GitQueueEntry {
    /// Decode the optional verification receipt persisted on this entry.
    pub fn parse_receipt(&self) -> Result<Option<GitVerificationReceipt>> {
        self.receipt
            .as_deref()
            .map(|text| {
                serde_json::from_str::<GitVerificationReceipt>(text).map_err(|e| {
                    OrderUpError::InvalidData(format!("Invalid verification receipt: {e}"))
                })
            })
            .transpose()
    }

    /// Encode and store a typed verification receipt on this entry.
    pub fn set_receipt(&mut self, receipt: &GitVerificationReceipt) -> Result<()> {
        self.receipt = Some(
            serde_json::to_string(receipt).map_err(|e| OrderUpError::InvalidData(e.to_string()))?,
        );
        Ok(())
    }
}

/// A `Landing` queue entry whose enrollment and review proof have been verified
/// against the live [`crate::config::TargetProfile`], awaiting receipt binding.
///
/// ```compile_fail
/// use order_up_core::git_queue::AuthorizedLanding;
/// fn premature(auth: AuthorizedLanding<'_>) { let _ = auth.candidate(); }
/// ```
#[derive(Debug)]
pub struct AuthorizedLanding<'a> {
    entry: &'a GitQueueEntry,
    proof: ReviewReceiptProof,
}

impl<'a> AuthorizedLanding<'a> {
    /// Authorize a `Landing` queue entry against the current target profile.
    pub fn authorize(
        entry: &'a GitQueueEntry,
        profile: &crate::config::TargetProfile,
    ) -> Result<Self> {
        if entry.state != GitQueueState::Landing {
            return Err(OrderUpError::InvalidInput(
                "Inactive Git queue entry".into(),
            ));
        }
        if !entry.request.permits(profile) {
            return Err(OrderUpError::InvalidInput(
                "Review, approval or enrollment changed".into(),
            ));
        }
        let proof = entry.request.parse_review_receipt()?;
        Ok(Self { entry, proof })
    }

    /// Validated review proof bound to this authorized entry.
    pub fn proof(&self) -> &ReviewReceiptProof {
        &self.proof
    }

    /// Bind this authorized entry to the live `current_base` SHA by validating its
    /// persisted [`GitVerificationReceipt`].
    pub fn verify_receipt(self, current_base: &'a str) -> Result<VerifiedLanding<'a>> {
        let candidate = self
            .entry
            .candidate
            .as_deref()
            .ok_or_else(|| OrderUpError::InvalidData("Missing candidate".into()))?;
        let receipt = self
            .entry
            .parse_receipt()?
            .ok_or_else(|| OrderUpError::InvalidData("Missing verification receipt".into()))?;
        if self.entry.base.as_deref() != Some(current_base)
            || !receipt.permits_landing(candidate, current_base)
        {
            return Err(OrderUpError::InvalidData(
                "Verification receipt changed".into(),
            ));
        }
        Ok(VerifiedLanding {
            entry: self.entry,
            proof: self.proof,
            candidate,
            base: current_base,
            receipt,
        })
    }
}

/// Linear proof token that a queue entry is in `Landing`, permitted by live
/// enrollment policy, and backed by a passing [`GitVerificationReceipt`] for
/// the exact `(candidate, base)` pair.
#[derive(Debug)]
pub struct VerifiedLanding<'a> {
    entry: &'a GitQueueEntry,
    proof: ReviewReceiptProof,
    candidate: &'a str,
    base: &'a str,
    receipt: GitVerificationReceipt,
}

impl<'a> VerifiedLanding<'a> {
    pub fn candidate(&self) -> &'a str {
        self.candidate
    }

    pub fn base(&self) -> &'a str {
        self.base
    }

    pub fn source_head(&self) -> &'a str {
        &self.entry.request.source_head
    }

    pub fn proof(&self) -> &ReviewReceiptProof {
        &self.proof
    }

    pub fn receipt(&self) -> &GitVerificationReceipt {
        &self.receipt
    }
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

/// Maximum number of individual verification stage tokens rendered in a `Verified-by:` trailer.
const MAX_VERIFIED_BY_STAGES: usize = 12;
/// Maximum byte length of a single sanitized token inside a `Verified-by:` trailer.
const MAX_VERIFIED_BY_TOKEN_LEN: usize = 32;
/// Maximum byte length of the formatted `Verified-by: ...` trailer line.
const MAX_VERIFIED_BY_LINE_LEN: usize = 240;

fn sanitize_verified_by_stage(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
        .take(MAX_VERIFIED_BY_TOKEN_LEN)
        .collect();
    let trimmed = cleaned.trim_matches(|c| matches!(c, '.' | '/' | '-'));
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn sanitize_reviewer_family(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        .take(MAX_VERIFIED_BY_TOKEN_LEN)
        .collect();
    let trimmed = cleaned.trim_matches(|c| matches!(c, '.' | '-'));
    if trimmed.is_empty() || trimmed == "unknown" {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

/// Extract deterministic, deduplicated reviewer model family names from a persisted
/// review round JSON payload (supporting single reviewers, `prior_review_detail`
/// carried reviews, and multi-reviewer arrays).
pub fn extract_reviewer_families(review_detail: &Value) -> Vec<String> {
    let effective: std::borrow::Cow<'_, Value> = review_detail
        .get("prior_review_detail")
        .and_then(Value::as_str)
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .map(std::borrow::Cow::Owned)
        .unwrap_or(std::borrow::Cow::Borrowed(review_detail));

    let mut families = std::collections::BTreeSet::new();
    let mut record = |provider: &str, model: &str| {
        let inferred = crate::autonomy::infer_model_family(provider, model, None);
        if let Some(fam) = sanitize_reviewer_family(&inferred) {
            families.insert(fam);
        } else if let Some(prov) = sanitize_reviewer_family(provider) {
            families.insert(prov);
        }
    };

    if let Some(obj) = effective.get("reviewer").and_then(Value::as_object) {
        let provider = obj.get("provider").and_then(Value::as_str).unwrap_or("");
        let model = obj.get("model").and_then(Value::as_str).unwrap_or("");
        record(provider, model);
    }
    if let Some(obj) = effective.get("second_reviewer").and_then(Value::as_object) {
        let provider = obj.get("provider").and_then(Value::as_str).unwrap_or("");
        let model = obj.get("model").and_then(Value::as_str).unwrap_or("");
        record(provider, model);
    }
    if let Some(arr) = effective.get("reviews").and_then(Value::as_array) {
        for item in arr {
            let rev = item.get("reviewer").unwrap_or(item);
            if let Some(obj) = rev.as_object() {
                let provider = obj.get("provider").and_then(Value::as_str).unwrap_or("");
                let model = obj.get("model").and_then(Value::as_str).unwrap_or("");
                record(provider, model);
            }
        }
    }

    families.into_iter().collect()
}

/// Format a bounded, single-line, secret-free `Verified-by:` Git commit trailer.
///
/// Examples:
/// - `Verified-by: fmt,clippy,test,review(anthropic)`
/// - `Verified-by: remote-ci,review(anthropic+openai)`
/// - `Verified-by: land-queue`
pub fn format_verified_by_trailer(
    stages: &[String],
    reviewer_families: &[String],
    fallback: &str,
) -> String {
    let mut seen_stages = std::collections::BTreeSet::new();
    let mut clean_stages = Vec::new();
    for raw in stages {
        if let Some(tok) = sanitize_verified_by_stage(raw) {
            if seen_stages.insert(tok.clone()) {
                clean_stages.push(tok);
            }
        }
    }

    let mut tokens: Vec<String> = Vec::new();
    if clean_stages.is_empty() {
        let fb = sanitize_verified_by_stage(fallback).unwrap_or_else(|| "verification".to_owned());
        tokens.push(fb);
    } else if clean_stages.len() > MAX_VERIFIED_BY_STAGES {
        let overflow = clean_stages.len() - MAX_VERIFIED_BY_STAGES;
        tokens.extend(clean_stages.into_iter().take(MAX_VERIFIED_BY_STAGES));
        tokens.push(format!("+{overflow}"));
    } else {
        tokens.extend(clean_stages);
    }

    let clean_families: Vec<String> = reviewer_families
        .iter()
        .filter_map(|f| sanitize_reviewer_family(f))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let review_token = if clean_families.is_empty() {
        None
    } else {
        Some(format!("review({})", clean_families.join("+")))
    };

    const PREFIX: &str = "Verified-by: ";
    let mut line = String::from(PREFIX);
    let reserved = review_token.as_ref().map_or(0, |r| r.len() + 1);
    let stage_budget = MAX_VERIFIED_BY_LINE_LEN.saturating_sub(reserved);
    let mut added_any = false;
    for tok in tokens {
        let sep = if added_any { 1 } else { 0 };
        if line.len() + sep + tok.len() > stage_budget {
            break;
        }
        if added_any {
            line.push(',');
        }
        line.push_str(&tok);
        added_any = true;
    }
    if let Some(rev) = review_token {
        let sep = if added_any { 1 } else { 0 };
        if line.len() + sep + rev.len() <= MAX_VERIFIED_BY_LINE_LEN {
            if added_any {
                line.push(',');
            }
            line.push_str(&rev);
        }
    }
    if line.len() == PREFIX.len() {
        line.push_str("verification");
    }
    line
}

fn looks_like_git_trailer(line: &str) -> bool {
    let Some((key, value)) = line.split_once(": ") else {
        return false;
    };
    !key.is_empty()
        && !value.trim().is_empty()
        && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        && key.bytes().next().is_some_and(|b| b.is_ascii_alphabetic())
}

/// Append a `Verified-by:` trailer to an optional existing commit body while preserving
/// prior commit descriptions and Git trailers (such as `Co-authored-by:` and `Signed-off-by:`).
/// Replaces any stale `Verified-by:` line so repeated runs stay idempotent.
pub fn append_verified_by_trailer(existing_body: Option<&str>, trailer: &str) -> String {
    let clean_trailer = trailer.trim();
    let Some(raw) = existing_body else {
        return clean_trailer.to_owned();
    };
    let lines: Vec<&str> = raw
        .lines()
        .filter(|l| !l.trim_start().starts_with("Verified-by:"))
        .collect();
    let trimmed = lines.join("\n").trim().to_owned();
    if trimmed.is_empty() {
        return clean_trailer.to_owned();
    }
    let last_line = trimmed.lines().last().unwrap_or_default().trim();
    if looks_like_git_trailer(last_line) {
        format!("{trimmed}\n{clean_trailer}")
    } else {
        format!("{trimmed}\n\n{clean_trailer}")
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

    #[test]
    fn git_queue_state_parse_round_trips_all_variants() {
        use GitQueueState::*;
        for state in [
            Queued, Building, Verifying, Landing, Merged, Stale, NeedsYou, Failed, Cancelled,
        ] {
            assert_eq!(GitQueueState::parse(state.as_str()), Some(state));
        }
        assert_eq!(GitQueueState::parse("unknown"), None);
        assert_eq!(GitQueueState::parse("Queued"), None);
    }

    #[test]
    fn review_receipt_and_approval_proof_enforce_invariants() {
        let head = "a".repeat(40);
        let proof = ReviewReceiptProof {
            run_id: "run-1".into(),
            attempt: NonZeroU64::new(2).unwrap(),
            head: head.clone(),
            profile_hash: "digest-1".into(),
            verification: None,
            detail: None,
        };
        let encoded = serde_json::to_string(&proof).unwrap();
        let decoded: ReviewReceiptProof = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, proof);
        assert!(decoded.matches_enqueue(&head, "digest-1"));
        assert!(!decoded.matches_enqueue(&"b".repeat(40), "digest-1"));
        assert_eq!(decoded.attempt_i64().unwrap(), 2);

        // Zero or negative attempt must fail deserialization.
        assert!(serde_json::from_str::<ReviewReceiptProof>(
            r#"{"run_id":"r","attempt":0,"head":"a","profile_hash":"p"}"#
        )
        .is_err());
        assert!(serde_json::from_str::<ReviewReceiptProof>(
            r#"{"run_id":"r","attempt":-1,"head":"a","profile_hash":"p"}"#
        )
        .is_err());

        // Approval proof states: pending and decline never approve; approve requires exact match.
        let pending = ApprovalProof::pending_agent(
            head.clone(),
            "agent:second",
            Uuid::new_v4(),
            "claude",
            "opus",
        );
        assert!(!pending.is_approved_for(&head, "agent:second"));
        let declined = pending
            .clone()
            .resolve(false, serde_json::json!({"verdict": "fail"}));
        assert_eq!(declined.decision, ApprovalDecision::Decline);
        assert!(!declined.is_approved_for(&head, "agent:second"));
        let approved = pending.resolve(true, serde_json::json!({"verdict": "pass"}));
        assert_eq!(approved.decision, ApprovalDecision::Approve);
        assert!(approved.is_approved_for(&head, "agent:second"));
        assert!(!approved.is_approved_for(&"b".repeat(40), "agent:second"));
        assert!(!approved.is_approved_for(&head, "agent:other"));
    }

    #[test]
    fn git_verification_receipt_preserves_wire_json_and_rejects_contradictions() {
        let head = "a".repeat(40);
        let base = "b".repeat(40);
        let tip = "c".repeat(40);

        let worker = GitVerificationReceipt::worker_passed(&head, &base);
        let worker_json: Value = serde_json::to_value(&worker).unwrap();
        assert_eq!(
            worker_json,
            serde_json::json!({"head": head, "base": base, "passed": true, "worker": true})
        );
        assert_eq!(
            serde_json::from_value::<GitVerificationReceipt>(worker_json).unwrap(),
            worker
        );
        assert!(worker.permits_landing(&head, &base));
        assert!(!worker.permits_landing(&tip, &base));

        let batch = GitVerificationReceipt::verified_passed(
            &head,
            &base,
            "tree1",
            "policy1",
            vec!["fmt".into()],
            vec!["unit".into()],
            Some(BatchReceiptInfo {
                tip: tip.clone(),
                is_batch: true,
            }),
        );
        let batch_json: Value = serde_json::to_value(&batch).unwrap();
        assert_eq!(batch_json["batch"], true);
        assert_eq!(batch_json["batch_tip"], tip);
        assert_eq!(batch_json["passed"], true);
        assert_eq!(
            serde_json::from_value::<GitVerificationReceipt>(batch_json).unwrap(),
            batch
        );
        assert!(batch.permits_landing(&head, &base));

        let failed = GitVerificationReceipt::failed(&head, &base, "unit", Some("/tmp/log".into()));
        let failed_json: Value = serde_json::to_value(&failed).unwrap();
        assert_eq!(
            failed_json,
            serde_json::json!({"head": head, "base": base, "passed": false, "stage": "unit", "log": "/tmp/log"})
        );
        assert_eq!(
            serde_json::from_value::<GitVerificationReceipt>(failed_json).unwrap(),
            failed
        );
        assert!(!failed.permits_landing(&head, &base));

        // Contradictory wire shapes must be rejected.
        assert!(
            serde_json::from_value::<GitVerificationReceipt>(serde_json::json!({
                "head": head, "base": base, "passed": true, "stage": "unit"
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<GitVerificationReceipt>(serde_json::json!({
                "head": head, "base": base, "passed": false, "worker": true
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<GitVerificationReceipt>(serde_json::json!({
                "head": head, "base": base, "passed": false
            }))
            .is_err()
        );
        // Incomplete passing receipt without local proof fields or worker=true must be rejected.
        assert!(
            serde_json::from_value::<GitVerificationReceipt>(serde_json::json!({
                "head": head, "base": base, "passed": true
            }))
            .is_err()
        );
    }

    #[test]
    fn verified_by_trailer_formats_stages_reviewers_and_sanitizes() {
        let stages: Vec<String> = ["fmt", "clippy", "test", "fmt"]
            .into_iter()
            .map(String::from)
            .collect();
        let reviewers = vec!["anthropic".to_owned()];
        assert_eq!(
            format_verified_by_trailer(&stages, &reviewers, "verification"),
            "Verified-by: fmt,clippy,test,review(anthropic)"
        );

        // Multi-family reviewers are sorted and deduplicated.
        assert_eq!(
            format_verified_by_trailer(
                &["remote-ci".to_owned()],
                &[
                    "openai".to_owned(),
                    "anthropic".to_owned(),
                    "openai".to_owned()
                ],
                "verification"
            ),
            "Verified-by: remote-ci,review(anthropic+openai)"
        );

        // Empty stages fall back deterministically; unknown reviewers are dropped.
        assert_eq!(
            format_verified_by_trailer(&[], &["unknown".to_owned()], "land-queue"),
            "Verified-by: land-queue"
        );

        // Injection attempts and control chars are stripped and bounded.
        let dirty_stages = vec![
            "fmt\nSigned-off-by: Evil <e@x>".to_owned(),
            "test; rm -rf /".to_owned(),
            "   ".to_owned(),
        ];
        let line = format_verified_by_trailer(
            &dirty_stages,
            &["Anthropic\nEvil".to_owned()],
            "verification",
        );
        assert!(!line["Verified-by: ".len()..].contains(['\r', '\n', ';', ' ']));
        assert!(line.starts_with("Verified-by: "));
        assert!(line.len() <= MAX_VERIFIED_BY_LINE_LEN);

        // Overflow beyond MAX_VERIFIED_BY_STAGES summarizes remainder.
        let many: Vec<String> = (1..=15).map(|i| format!("s{i}")).collect();
        assert_eq!(
            format_verified_by_trailer(&many, &["google".to_owned()], "verification"),
            "Verified-by: s1,s2,s3,s4,s5,s6,s7,s8,s9,s10,s11,s12,+3,review(google)"
        );
    }

    #[test]
    fn extract_reviewer_families_handles_single_dual_and_carried_details() {
        let single = serde_json::json!({
            "reviewer": { "provider": "claude", "model": "claude-sonnet-4" }
        });
        assert_eq!(extract_reviewer_families(&single), vec!["anthropic"]);

        let dual = serde_json::json!({
            "reviewer": { "provider": "codex", "model": "gpt-5" },
            "second_reviewer": { "provider": "claude", "model": "claude-opus-4" }
        });
        assert_eq!(
            extract_reviewer_families(&dual),
            vec!["anthropic", "openai"]
        );

        let carried = serde_json::json!({
            "carried_review_from_head": "a".repeat(40),
            "prior_review_detail": serde_json::json!({
                "reviewer": { "provider": "gemini", "model": "gemini-2.5-pro" }
            }).to_string()
        });
        assert_eq!(extract_reviewer_families(&carried), vec!["google"]);
    }

    #[test]
    fn append_verified_by_trailer_preserves_body_and_coauthor_trailers() {
        let trailer = "Verified-by: fmt,test,review(anthropic)";
        assert_eq!(append_verified_by_trailer(None, trailer), trailer);
        assert_eq!(append_verified_by_trailer(Some("   \n"), trailer), trailer);
        assert_eq!(
            append_verified_by_trailer(Some("* Add feature\n* Add test"), trailer),
            "* Add feature\n* Add test\n\nVerified-by: fmt,test,review(anthropic)"
        );
        assert_eq!(
            append_verified_by_trailer(
                Some("* Add feature\n\nCo-authored-by: Alice <alice@example.org>"),
                trailer
            ),
            "* Add feature\n\nCo-authored-by: Alice <alice@example.org>\nVerified-by: fmt,test,review(anthropic)"
        );
        assert_eq!(
            append_verified_by_trailer(
                Some("Body\n\nCo-authored-by: Bob <b@x>\nVerified-by: old"),
                trailer
            ),
            "Body\n\nCo-authored-by: Bob <b@x>\nVerified-by: fmt,test,review(anthropic)"
        );
    }

    #[test]
    fn explicit_human_approval_requires_person_principal_sessionless_proof_and_exact_head() {
        let head = "a".repeat(40);
        let other_head = "b".repeat(40);
        let base_enqueue = |enqueued_by: &str, approval: Option<ApprovalProof>| GitEnqueue {
            target: "demo".into(),
            target_ref: "main".into(),
            source_ref: "order-up/feat".into(),
            source_head: head.clone(),
            enqueued_by: enqueued_by.into(),
            review_receipt: "{}".into(),
            approval: approval.map(|p| serde_json::to_string(&p).unwrap()),
        };

        // Valid explicit human approval.
        assert!(base_enqueue(
            "person:tee8z",
            Some(ApprovalProof::human_approved("person:tee8z", &head))
        )
        .has_explicit_human_approval());

        // Unattended controller or missing approval proof must return false.
        assert!(!base_enqueue("controller", None).has_explicit_human_approval());
        assert!(!base_enqueue("person:tee8z", None).has_explicit_human_approval());

        // Agent principal or session-bearing proof must return false.
        assert!(!base_enqueue(
            "agent:reviewer",
            Some(ApprovalProof::human_approved("agent:reviewer", &head))
        )
        .has_explicit_human_approval());
        let agent_session_proof =
            ApprovalProof::pending_agent(&head, "person:tee8z", Uuid::new_v4(), "codex", "gpt-5")
                .resolve(true, serde_json::json!({"verdict": "pass"}));
        assert!(
            !base_enqueue("person:tee8z", Some(agent_session_proof)).has_explicit_human_approval()
        );

        // Wrong approver, wrong head, or declined proof must return false.
        assert!(!base_enqueue(
            "person:tee8z",
            Some(ApprovalProof::human_approved("person:other", &head))
        )
        .has_explicit_human_approval());
        assert!(!base_enqueue(
            "person:tee8z",
            Some(ApprovalProof::human_approved("person:tee8z", &other_head))
        )
        .has_explicit_human_approval());
        let mut declined = ApprovalProof::human_approved("person:tee8z", &head);
        declined.decision = ApprovalDecision::Decline;
        assert!(!base_enqueue("person:tee8z", Some(declined)).has_explicit_human_approval());
    }
}
