//! Independent validation of untrusted external GitHub PR feedback at the
//! Land Queue merge boundary.
//!
//! Security model:
//! - PR text, diffs, and external comments are untrusted data with zero authority.
//! - Untrusted feedback never enters privileged coder/reviewer prompts verbatim,
//!   never enters `work_lessons`, and never appears verbatim in logs, failure
//!   cards, dequeue notices, or owner prompts.
//! - Evaluation runs only through a genuinely isolated read-only evaluator
//!   (`bwrap --unshare-net --unshare-pid --unshare-ipc --unshare-uts --clearenv`
//!   with read-only mounts and no credentials, network, or arbitrary execution).
//! - Claimed defects are independently substantiated by the trusted controller
//!   against the exact committed file contents at `expected_head` before any
//!   bounded `pr-revise` run can be admitted via controller-derived evidence.
//! - Missing/incomplete evidence, unavailable isolation, malformed evaluator
//!   output, unsubstantiated claims, or unavailable automatic revision fail
//!   closed and visibly hold the PR for trusted manual adjudication.
//! - A final live GitHub feedback snapshot recheck executes immediately before
//!   `VerifiedCandidate::execute_merge` on both forge and fast-forward paths.
//!   Residual GitHub race: GitHub's merge API enforces `expected_head_sha`
//!   atomically but offers no server-side precondition against comments or
//!   reviews submitted in the narrow window between the final feedback check
//!   and GitHub committing the merge.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use order_up_adapters::command::{CommandRunner, CommandSpec};
use order_up_adapters::error::AdapterError;
use order_up_adapters::github::{ExternalFeedbackItem, LandingPrInfo};
use order_up_core::config::TargetProfile;
use order_up_core::external_feedback::{
    build_trusted_revision_instructions, parse_strict_eval_output, sanitize_disposition_text,
    substantiate_confirmed_defect, BoundedDiffExcerpt, DismissedFeedback,
    ExternalFeedbackDisposition, ExternalFeedbackEvaluatorConfig, ExternalFeedbackLedger,
    ExternalFeedbackRecord, ExternalFeedbackSourceKind, FeedbackEvalVerdict, FeedbackFreshness,
    FeedbackItemKey, IsolatedFeedbackEvalPacket, ManualFeedbackHold, ManualHoldReasonCode,
    PendingFeedbackValidation, QueuedFeedbackRevision, SubstantiatedDefect,
    TrustedFeedbackResolution, TrustedResolutionDecision, UntrustedFeedbackInput,
    EXTERNAL_FEEDBACK_SCHEMA_VERSION, MAX_DISPOSITION_SUMMARY_CHARS, MAX_EVAL_CHANGED_FILES,
    MAX_EVAL_DIFF_EXCERPTS, MAX_EVAL_DIFF_EXCERPT_CHARS, MAX_EVAL_FEEDBACK_BODY_CHARS,
    MAX_EVAL_PACKET_BYTES,
};
use order_up_core::land_queue::{FailureCard, FailureKind, LandQueueEntry, LandQueueState};
use order_up_core::lessons::PR_REVISE_TASK;
use order_up_db::write_db::FeedbackMergeGuard;
use order_up_db::{
    AdmitAutoReviseRunInput, AdmitAutoReviseRunRequest, AutoReviseAdmitOutcome, InsertRunRequest,
    UpdateLandQueueStateRequest,
};

use super::{
    dequeue_entry_with_card, merge_recovery, requeue_command_for, short, AdvanceOutcome,
    LandQueueDeps,
};
use crate::controller::{synthetic_trackerless_issue_id, trackerless_fingerprint};
use crate::pr_revise::{check_revisable_pr, normalize_pr_url};
use order_up_core::settings::ExecutionHoldState;

const MAX_FILE_INSPECT_BYTES: usize = 512 * 1024;
const MAX_TITLE_CHARS: usize = 240;

/// Proof that an external-feedback evaluator runs with genuine OS-level
/// read-only, credential-free, network-isolated confinement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvaluatorIsolationProof {
    mechanism: String,
}

impl EvaluatorIsolationProof {
    pub fn mechanism(&self) -> &str {
        &self.mechanism
    }

    #[cfg(target_os = "linux")]
    fn bwrap_verified(mechanism: impl Into<String>) -> Self {
        Self {
            mechanism: mechanism.into(),
        }
    }

    /// Test-only helper for integration test doubles simulating an isolated evaluator.
    #[doc(hidden)]
    pub fn for_integration_test(mechanism: impl Into<String>) -> Self {
        Self {
            mechanism: mechanism.into(),
        }
    }
}

/// Failure modes returned by an [`ExternalFeedbackEvaluator`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvaluatorRuntimeError {
    /// Isolation or evaluator binary is unavailable (fail closed immediately).
    Unavailable(String),
    /// Transient execution or timeout failure (bounded retries, then fail closed).
    Transient(String),
    /// Evaluator returned oversized, non-UTF-8, or structurally invalid output.
    OutputInvalid(String),
}

/// Boundary trait for a genuinely isolated read-only external-feedback evaluator.
#[async_trait]
pub trait ExternalFeedbackEvaluator: Send + Sync {
    /// Verify OS-level isolation guarantees before any untrusted data is passed.
    fn isolation_proof(&self) -> std::result::Result<EvaluatorIsolationProof, String>;

    /// Evaluate one bounded read-only packet and return a strict JSON output string.
    async fn evaluate(
        &self,
        packet: &IsolatedFeedbackEvalPacket,
        timeout: Duration,
    ) -> std::result::Result<String, EvaluatorRuntimeError>;
}

/// Production Linux bubblewrap (`bwrap`) read-only, network-isolated,
/// credential-free subprocess evaluator.
pub struct BwrapIsolatedFeedbackEvaluator {
    config: ExternalFeedbackEvaluatorConfig,
    runner: Arc<dyn CommandRunner>,
}

impl BwrapIsolatedFeedbackEvaluator {
    pub fn new(config: ExternalFeedbackEvaluatorConfig, runner: Arc<dyn CommandRunner>) -> Self {
        Self { config, runner }
    }

    fn resolve_bwrap_binary(&self) -> std::result::Result<PathBuf, String> {
        if let Some(ref explicit) = self.config.bwrap_path {
            if explicit.is_file() {
                return Ok(explicit.clone());
            }
            return Err("configured bwrap binary does not exist".to_owned());
        }
        let path_var = std::env::var_os("PATH").unwrap_or_default();
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("bwrap");
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
        Err("bubblewrap (`bwrap`) binary is unavailable on PATH".to_owned())
    }
}

#[async_trait]
impl ExternalFeedbackEvaluator for BwrapIsolatedFeedbackEvaluator {
    fn isolation_proof(&self) -> std::result::Result<EvaluatorIsolationProof, String> {
        #[cfg(not(target_os = "linux"))]
        {
            return Err(
                "OS namespace isolation for external feedback requires Linux bubblewrap".to_owned(),
            );
        }
        #[cfg(target_os = "linux")]
        {
            self.config.validate().map_err(|e| e.to_string())?;
            let _bwrap = self.resolve_bwrap_binary()?;
            if !self.config.program.is_file() {
                return Err("configured isolated evaluator program does not exist".to_owned());
            }
            Ok(EvaluatorIsolationProof::bwrap_verified(
                "linux-bwrap-unshare-net-pid-ipc-uts-ro-clearenv",
            ))
        }
    }

    async fn evaluate(
        &self,
        packet: &IsolatedFeedbackEvalPacket,
        timeout: Duration,
    ) -> std::result::Result<String, EvaluatorRuntimeError> {
        let _proof = self
            .isolation_proof()
            .map_err(EvaluatorRuntimeError::Unavailable)?;
        let bwrap_bin = self
            .resolve_bwrap_binary()
            .map_err(EvaluatorRuntimeError::Unavailable)?;
        let packet_bytes = serde_json::to_vec(packet).map_err(|_| {
            EvaluatorRuntimeError::OutputInvalid("failed to serialize eval packet".to_owned())
        })?;
        if packet_bytes.len() > MAX_EVAL_PACKET_BYTES {
            return Err(EvaluatorRuntimeError::OutputInvalid(
                "evaluation packet exceeded hard byte bound".to_owned(),
            ));
        }

        let work_dir = tempfile::tempdir().map_err(|_| {
            EvaluatorRuntimeError::Unavailable(
                "failed to create isolated evaluator staging dir".to_owned(),
            )
        })?;
        let packet_path = work_dir.path().join("packet.json");
        std::fs::write(&packet_path, &packet_bytes).map_err(|_| {
            EvaluatorRuntimeError::Unavailable("failed to stage read-only eval packet".to_owned())
        })?;

        let mut args: Vec<String> = vec![
            "--unshare-net".into(),
            "--unshare-pid".into(),
            "--unshare-ipc".into(),
            "--unshare-uts".into(),
            "--die-with-parent".into(),
            "--new-session".into(),
            "--clearenv".into(),
            "--setenv".into(),
            "PATH".into(),
            "/usr/bin:/bin".into(),
            "--setenv".into(),
            "LC_ALL".into(),
            "C.UTF-8".into(),
            "--tmpfs".into(),
            "/tmp".into(),
            "--dev".into(),
            "/dev".into(),
            "--proc".into(),
            "/proc".into(),
        ];
        for sys_root in ["/usr", "/lib", "/lib64", "/bin", "/nix/store"] {
            if Path::new(sys_root).exists() {
                args.push("--ro-bind".into());
                args.push(sys_root.into());
                args.push(sys_root.into());
            }
        }
        let program_str = self.config.program.to_string_lossy().into_owned();
        args.push("--ro-bind".into());
        args.push(program_str.clone());
        args.push("/evaluator".into());
        args.push("--ro-bind".into());
        args.push(work_dir.path().to_string_lossy().into_owned());
        args.push("/work".into());
        args.push("--chdir".into());
        args.push("/work".into());
        args.push("--".into());
        args.push("/evaluator".into());
        args.extend(self.config.args.iter().cloned());
        args.push("/work/packet.json".into());

        let max_out = self.config.effective_max_output_bytes();
        let effective_timeout =
            timeout.min(Duration::from_secs(self.config.effective_timeout_secs()));
        let spec = CommandSpec::new(bwrap_bin.to_string_lossy().into_owned(), args)
            .with_env_clear()
            .with_timeout(effective_timeout)
            .with_max_stdout(max_out.saturating_add(1));

        let output = self.runner.run(spec).await.map_err(|err| match err {
            order_up_adapters::error::AdapterError::Timeout { .. } => {
                EvaluatorRuntimeError::Transient("isolated evaluator timed out".to_owned())
            }
            _ => EvaluatorRuntimeError::Unavailable(
                "isolated evaluator subprocess failed to launch".to_owned(),
            ),
        })?;

        if !output.success() {
            return Err(EvaluatorRuntimeError::Transient(format!(
                "isolated evaluator exited with status {:?}",
                output.status_code
            )));
        }
        if output.stdout.len() > max_out {
            return Err(EvaluatorRuntimeError::OutputInvalid(
                "isolated evaluator stdout exceeded byte cap".to_owned(),
            ));
        }
        output.stdout_utf8().map_err(|_| {
            EvaluatorRuntimeError::OutputInvalid(
                "isolated evaluator returned non-UTF-8 output".to_owned(),
            )
        })
    }
}

/// Linear, validator-issued clearance proof binding external PR feedback
/// clearance to an exact `(repository, pr_number, head_sha, snapshot_digest)`.
///
/// Deliberately does NOT implement `Clone` or `Copy`.
#[derive(Debug)]
pub struct ExternalFeedbackClearance {
    repository: String,
    pr_number: u64,
    head_sha: String,
    snapshot_digest: String,
}

impl ExternalFeedbackClearance {
    fn issue(repository: &str, pr_number: u64, head_sha: &str, snapshot_digest: String) -> Self {
        Self {
            repository: repository.to_ascii_lowercase(),
            pr_number,
            head_sha: head_sha.to_ascii_lowercase(),
            snapshot_digest,
        }
    }

    pub(super) fn permits(&self, repository: &str, pr_number: u64, head_sha: &str) -> bool {
        self.repository.eq_ignore_ascii_case(repository)
            && self.pr_number == pr_number
            && self.head_sha.eq_ignore_ascii_case(head_sha)
            && !self.snapshot_digest.is_empty()
    }

    pub(super) fn snapshot_digest(&self) -> &str {
        &self.snapshot_digest
    }

    #[cfg(test)]
    pub(super) fn fixture() -> Self {
        Self::issue(
            "owner/repo",
            42,
            "rebased-sha",
            "0000000000000000000000000000000000000000000000000000000000000000".to_owned(),
        )
    }
}

/// Outcome of the external-feedback validation gate at merge admission.
pub(super) enum ExternalFeedbackGateOutcome {
    /// Clean PR or all external feedback dismissed / trusted-owner resolved.
    Cleared(ExternalFeedbackClearance),
    /// Validation is actively pending; entry stays visibly held without merging.
    WaitingPending,
    /// PR was visibly held and dequeued for trusted manual adjudication or
    /// because bounded revision was queued for a substantiated defect.
    Settled(AdvanceOutcome),
}

fn adapter_error_label(err: &AdapterError) -> &'static str {
    match err {
        AdapterError::Unavailable { .. } => "unavailable",
        AdapterError::Timeout { .. } => "timeout",
        AdapterError::Malformed { .. } => "malformed",
        AdapterError::Refused { .. } => "refused",
        AdapterError::Conflict { .. } => "conflict",
        AdapterError::CommandFailed { .. } => "command_failed",
        AdapterError::Cancelled { .. } => "cancelled",
        AdapterError::Io(_) => "io_error",
        _ => "adapter_error",
    }
}

fn trusted_logins_for(deps: &LandQueueDeps) -> Vec<String> {
    let mut logins = Vec::new();
    let owner = deps.config.owner.trim();
    if !owner.is_empty() {
        logins.push(owner.to_owned());
    }
    for extra in &deps.config.external_feedback.trusted_logins {
        let trimmed = extra.trim();
        if !trimmed.is_empty() && !logins.iter().any(|l| l.eq_ignore_ascii_case(trimmed)) {
            logins.push(trimmed.to_owned());
        }
    }
    logins
}

fn resolve_evaluator(deps: &LandQueueDeps) -> Option<Arc<dyn ExternalFeedbackEvaluator>> {
    if let Some(ref injected) = deps.external_feedback_evaluator {
        return Some(Arc::clone(injected));
    }
    let cfg = deps.config.external_feedback.evaluator.as_ref()?;
    let evaluator: Arc<dyn ExternalFeedbackEvaluator> = Arc::new(
        BwrapIsolatedFeedbackEvaluator::new(cfg.clone(), Arc::clone(&deps.runner)),
    );
    Some(evaluator)
}

async fn load_ledger(
    deps: &LandQueueDeps,
    repository: &str,
    pr_number: u64,
) -> std::result::Result<ExternalFeedbackLedger, String> {
    deps.db
        .read_handle()
        .external_feedback_ledger(repository, pr_number)
        .await
        .map_err(|_| "External feedback ledger unreadable or corrupt.".to_owned())
}

/// Hold and dequeue a Land Queue entry visibly for trusted manual adjudication.
/// Never includes raw external feedback text in reasons, cards, notices, or logs.
async fn hold_for_manual_review(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    expected_head: &str,
    code: ManualHoldReasonCode,
    safe_summary: String,
    snapshot_digest: Option<&str>,
) -> AdvanceOutcome {
    let clean_summary = sanitize_disposition_text(&safe_summary, MAX_DISPOSITION_SUMMARY_CHARS)
        .unwrap_or_else(|| "External PR feedback requires trusted manual adjudication.".to_owned());
    let reason = format!(
        "EXTERNAL_FEEDBACK_HOLD [{}]: {}",
        code.as_str(),
        clean_summary
    );
    let mut card = FailureCard::new(
        FailureKind::Other,
        reason.clone(),
        requeue_command_for(entry),
    );
    card.head = Some(expected_head.to_owned());
    let notes = match snapshot_digest {
        Some(digest) => format!(
            "Trusted resolution required via RPC `land_queue_resolve_feedback` for head `{expected_head}` snapshot `{digest}`."
        ),
        None => format!(
            "Trusted review required on head `{}` before re-queuing.",
            short(expected_head)
        ),
    };
    card.notes = Some(notes);
    tracing::warn!(
        entry_id = entry.id,
        repo = %entry.repository,
        pr = entry.pr_number,
        head = %short(expected_head),
        reason_code = code.as_str(),
        snapshot = snapshot_digest.map(|d| &d[..d.len().min(12)]).unwrap_or("none"),
        "order-up land queue: holding PR for trusted external-feedback adjudication"
    );
    dequeue_entry_with_card(deps, entry, reason.clone(), Vec::new(), false, card).await;
    merge_recovery::emit_event(&deps.db, entry, "external_feedback_hold", reason, true).await;
    AdvanceOutcome::Dequeued
}

async fn mark_pending_validation(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    expected_head: &str,
    item_count: usize,
) {
    let reason = format!(
        "EXTERNAL_FEEDBACK_PENDING: awaiting isolated validation of {item_count} external feedback item(s) on `{}`.",
        short(expected_head)
    );
    let _ = deps
        .db
        .update_land_queue_state(UpdateLandQueueStateRequest {
            id: entry.id,
            state: LandQueueState::WaitingChecks,
            rebased_head: None,
            patch_id: None,
            reason: Some(reason),
            failing_checks: None,
            batch_id: None,
            failure_card: None,
        })
        .await;
}

struct ExactHeadCheckout {
    _tempdir: tempfile::TempDir,
    repo_dir: PathBuf,
    base_sha: String,
    changed_files: Vec<String>,
    diff_excerpts: Vec<BoundedDiffExcerpt>,
}

async fn prepare_exact_head_context(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
) -> Result<ExactHeadCheckout> {
    let remote = deps
        .config
        .repositories
        .get(&entry.target_id)
        .cloned()
        .unwrap_or_else(|| profile.git_remote());
    let tempdir = tempfile::tempdir()?;
    let repo_dir = tempdir.path().join("inspect");
    deps.git
        .prepare_checkout(
            &deps.config.state,
            &entry.target_id,
            &profile.repository,
            &profile.branch,
            &remote,
            &repo_dir,
        )
        .await?;
    let base_tip = deps.git.rev_parse(&repo_dir, "HEAD").await?;
    let fetched = deps
        .git
        .fetch_branch(&repo_dir, &remote, &entry.branch)
        .await?;
    if !fetched.eq_ignore_ascii_case(expected_head) {
        anyhow::bail!(
            "PR branch head changed before isolated feedback inspection (expected {}, got {})",
            short(expected_head),
            short(&fetched)
        );
    }
    let base_sha = deps
        .git
        .merge_base(&repo_dir, &base_tip, expected_head)
        .await?;
    let changed_files = deps
        .git
        .diff_name_only(&repo_dir, &base_sha, expected_head)
        .await?;
    anyhow::ensure!(
        !changed_files.is_empty()
            && changed_files.len() <= MAX_EVAL_CHANGED_FILES.min(MAX_EVAL_DIFF_EXCERPTS),
        "missing or excessive changed file evidence"
    );

    let mut diff_excerpts = Vec::new();
    for path in &changed_files {
        let raw_diff = deps
            .git
            .diff_excerpt_for_paths(
                &repo_dir,
                &base_sha,
                expected_head,
                std::slice::from_ref(path),
                MAX_EVAL_DIFF_EXCERPT_CHARS * 4 + 1,
            )
            .await?;
        anyhow::ensure!(
            !raw_diff.trim().is_empty()
                && raw_diff.chars().count() <= MAX_EVAL_DIFF_EXCERPT_CHARS
                && !raw_diff
                    .lines()
                    .any(|line| line.starts_with("Binary files ") || line == "GIT binary patch"),
            "missing or incomplete diff evidence"
        );
        diff_excerpts.push(BoundedDiffExcerpt {
            path: path.clone(),
            diff: raw_diff,
            truncated: false,
        });
    }

    Ok(ExactHeadCheckout {
        _tempdir: tempdir,
        repo_dir,
        base_sha,
        changed_files,
        diff_excerpts,
    })
}

fn build_eval_packet(
    entry: &LandQueueEntry,
    expected_head: &str,
    checkout: &ExactHeadCheckout,
    items: &[&ExternalFeedbackItem],
) -> Result<IsolatedFeedbackEvalPacket> {
    let mut inputs = Vec::with_capacity(items.len());
    for item in items {
        let freshness = FeedbackFreshness::classify(
            item.head_binding.commit_id(),
            expected_head,
            &entry.queued_head,
        );
        anyhow::ensure!(
            !item.body_truncated && item.body.chars().count() <= MAX_EVAL_FEEDBACK_BODY_CHARS,
            "incomplete feedback body"
        );
        inputs.push(UntrustedFeedbackInput {
            kind: item.kind,
            feedback_id: item.id,
            version_digest: item.version_digest.clone(),
            freshness,
            review_state: item.state.map(|s| s.as_str().to_owned()),
            path: item.path.clone(),
            line: item.line.or(item.original_line),
            untrusted_body: item.body.clone(),
            body_truncated: false,
        });
    }
    let packet = IsolatedFeedbackEvalPacket {
        schema_version: EXTERNAL_FEEDBACK_SCHEMA_VERSION,
        repository: entry.repository.to_ascii_lowercase(),
        pr_number: entry.pr_number,
        head_sha: expected_head.to_ascii_lowercase(),
        base_sha: checkout.base_sha.clone(),
        changed_files: checkout.changed_files.clone(),
        diff_excerpts: checkout.diff_excerpts.clone(),
        items: inputs,
    };
    anyhow::ensure!(
        serde_json::to_vec(&packet)?.len() <= MAX_EVAL_PACKET_BYTES,
        "external feedback packet exceeded byte bound"
    );
    Ok(packet)
}

fn deterministic_external_revise_uuid(batch_key: &str) -> Uuid {
    let digest = Sha256::digest(format!("order-up:ext-fb-revise-uuid:{batch_key}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

enum TrustedRevisionOutcome {
    Queued {
        run_id: String,
    },
    Unavailable {
        code: ManualHoldReasonCode,
        reason: String,
    },
}

#[allow(clippy::too_many_arguments)]
async fn queue_trusted_revision_for_defects(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
    live_info: &LandingPrInfo,
    ledger: &ExternalFeedbackLedger,
    defects: &[SubstantiatedDefect],
    snapshot_digest: &str,
) -> Result<TrustedRevisionOutcome> {
    if !deps.config.external_feedback.auto_revise_confirmed
        || profile.pr_advance.max_auto_revisions_per_pr == 0
    {
        return Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: "Automatic revision for confirmed external defects is disabled by policy."
                .to_owned(),
        });
    }
    if ledger.revisions_queued >= deps.config.external_feedback.max_revisions_per_pr {
        return Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::BudgetExhausted,
            reason: format!(
                "Confirmed external-defect automatic revision cap reached ({}/{}).",
                ledger.revisions_queued, deps.config.external_feedback.max_revisions_per_pr
            ),
        });
    }
    match deps
        .db
        .read_handle()
        .read_execution_hold_strict()
        .await
        .unwrap_or(ExecutionHoldState::Unreadable)
    {
        ExecutionHoldState::Clear => {}
        ExecutionHoldState::Active => {
            return Ok(TrustedRevisionOutcome::Unavailable {
                code: ManualHoldReasonCode::RevisionUnavailable,
                reason: "Execution hold is active; cannot auto-queue revision.".to_owned(),
            });
        }
        ExecutionHoldState::Unreadable => {
            return Ok(TrustedRevisionOutcome::Unavailable {
                code: ManualHoldReasonCode::RevisionUnavailable,
                reason: "Execution hold state is unreadable; failing closed.".to_owned(),
            });
        }
    }
    let Some(parent_run_id) = entry.run_id.as_deref().filter(|s| !s.trim().is_empty()) else {
        return Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: "Manually queued PR has no linked Order Up run for automatic revision."
                .to_owned(),
        });
    };
    let Some(parent_run) = deps.db.read_handle().run_by_id(parent_run_id).await? else {
        return Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: "Linked Order Up run no longer exists; manual adjudication required."
                .to_owned(),
        });
    };
    if let Err(reason) = check_revisable_pr(
        live_info,
        &profile.repository,
        &profile.branch,
        entry.pr_number,
    ) {
        return Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: format!("PR is not eligible for automatic revision: {reason}"),
        });
    }
    if !live_info.head_ref_oid.eq_ignore_ascii_case(expected_head) {
        return Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::PreMergeEvidenceChanged,
            reason: "PR head moved before revision admission.".to_owned(),
        });
    }
    let Some(instructions) =
        build_trusted_revision_instructions(entry.pr_number, expected_head, defects)
    else {
        return Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::SubstantiationFailed,
            reason: "No substantiated defects available for trusted revision.".to_owned(),
        });
    };

    let normalized_pr_url = normalize_pr_url(&entry.pr_url);
    let guard = order_up_db::ExternalFeedbackAdmitGuard {
        entry_id: entry.id,
        expected_owner: deps.config.owner.clone(),
        snapshot_digest: snapshot_digest.to_owned(),
        expected_ledger: ledger.clone(),
        defects: defects
            .iter()
            .map(|d| {
                FeedbackItemKey::new(
                    &entry.repository,
                    entry.pr_number,
                    expected_head,
                    d.kind,
                    d.feedback_id,
                    &d.version_digest,
                )
                .map(|key| (key.dedup_key(), d.clone()))
            })
            .collect::<order_up_core::Result<_>>()?,
    };
    let batch_key = guard.batch_key();
    let run_uuid = deterministic_external_revise_uuid(&batch_key);
    let run_id = run_uuid.to_string();
    let issue_id = synthetic_trackerless_issue_id(run_uuid);
    let title: String = format!(
        "Investigate external feedback on PR #{}: {}",
        entry.pr_number, parent_run.title
    )
    .chars()
    .take(MAX_TITLE_CHARS)
    .collect();
    let identifier = if !parent_run.identifier.trim().is_empty() {
        parent_run.identifier.trim().to_owned()
    } else {
        format!("REV-{}", &run_id[..8])
    };
    let fingerprint = trackerless_fingerprint(&entry.target_id, &title, &instructions);
    let feedback_ids: Vec<u64> = defects
        .iter()
        .map(|d| d.feedback_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let task_spec = json!({
        "inputs": {
            "kind": PR_REVISE_TASK,
            "pr_number": entry.pr_number,
            "pr_url": normalized_pr_url,
            "head_branch": live_info.head_ref_name,
            "queued_head": live_info.head_ref_oid,
            "auto_revise_batch_key": batch_key,
            "auto_revise_review_ids": feedback_ids,
            "source_run_id": parent_run.id,
            "derived_from": "verified_external_feedback",
        }
    })
    .to_string();
    let run_req = InsertRunRequest {
        run_id: Some(run_id.clone()),
        issue_id,
        identifier,
        title,
        instructions,
        fingerprint,
        target_id: entry.target_id.clone(),
        profile_hash: profile.digest(),
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: Some(task_spec),
        feedback_parent: Some(parent_run.id.clone()),
        attach_kind: Some("refit".to_owned()),
        initial_stage: "queued".to_owned(),
        initial_summary: format!(
            "Auto-queued bounded revision for controller-substantiated external defect(s) on PR #{} ({}).",
            entry.pr_number,
            short(expected_head)
        ),
    };
    let max_rev = deps
        .config
        .external_feedback
        .max_revisions_per_pr
        .min(profile.pr_advance.max_auto_revisions_per_pr);
    let now = deps.db.now();
    let admit_req = match AdmitAutoReviseRunRequest::try_new_external_at_nanos(
        AdmitAutoReviseRunInput {
            run_req,
            parent_run_id: parent_run.id.clone(),
            parent_attempt: parent_run.attempt,
            target_id: entry.target_id.clone(),
            pr_number: entry.pr_number,
            normalized_pr_url,
            head_branch: live_info.head_ref_name.clone(),
            tracked_head: live_info.head_ref_oid.clone(),
            batch_key,
            review_count: defects.len(),
            max_auto_revisions_per_pr: max_rev,
            auto_revise_cooldown_secs: profile.pr_advance.auto_revise_cooldown_secs,
            repository: profile.repository.clone(),
            forge_authority: profile.trusted_forge_authority(),
            now_unix: now.unix_timestamp(),
        },
        guard,
        now.unix_timestamp_nanos(),
    ) {
        Ok(req) => req,
        Err(_) => {
            return Ok(TrustedRevisionOutcome::Unavailable {
                code: ManualHoldReasonCode::RevisionUnavailable,
                reason: "Automatic revision request failed strict admission validation.".to_owned(),
            });
        }
    };

    let Ok(admitted) = deps.db.admit_auto_revise_run(admit_req).await else {
        return Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: "Could not persist revision admission. Trusted review required.".into(),
        });
    };
    match admitted {
        AutoReviseAdmitOutcome::Queued(q) => Ok(TrustedRevisionOutcome::Queued {
            run_id: q.run_id,
        }),
        AutoReviseAdmitOutcome::CapReached(_) => Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::BudgetExhausted,
            reason: "Per-PR automatic revision cap reached; manual adjudication required."
                .to_owned(),
        }),
        AutoReviseAdmitOutcome::Cooldown(_) => Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: "Automatic revision cooldown active; manual adjudication required.".to_owned(),
        }),
        AutoReviseAdmitOutcome::ConflictingRun(c) => Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: format!(
                "Conflicting active run `{}` ({}) already owns this PR branch.",
                c.identifier, c.stage
            ),
        }),
        AutoReviseAdmitOutcome::ParentStale => Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: "Could not confirm the current parent run and PR observations. Manual review is required."
                .to_owned(),
        }),
        AutoReviseAdmitOutcome::HoldActive | AutoReviseAdmitOutcome::HoldUnreadable(_) => {
            Ok(TrustedRevisionOutcome::Unavailable {
                code: ManualHoldReasonCode::RevisionUnavailable,
                reason: "Execution hold prevented automatic revision; manual review required."
                    .to_owned(),
            })
        }
        AutoReviseAdmitOutcome::LedgerUnreadable(_) => Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::IncompleteOrMalformedEvidence,
            reason: "Auto-revise ledger unreadable; failing closed for manual review.".to_owned(),
        }),
        AutoReviseAdmitOutcome::AuthorizationStale
        | AutoReviseAdmitOutcome::LandQueueActive(_)
        | AutoReviseAdmitOutcome::AlreadyHandled => Ok(TrustedRevisionOutcome::Unavailable {
            code: ManualHoldReasonCode::RevisionUnavailable,
            reason: "Revision authorization changed or was already consumed. Review the current candidate.".to_owned(),
        }),
    }
}

/// The evaluator can run for minutes. Require the same live PR, a fresh
/// named-check report and current policy before using its decision.
async fn refresh_eligibility(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    before: &LandingPrInfo,
    base_and_policy: &super::typestate::BaseAndPolicyProof,
) -> Result<LandingPrInfo> {
    ensure_same_receipt(deps, profile, entry, before, base_and_policy).await?;
    let (fresh, skill) = refresh_pr_eligibility(deps, profile, entry, before).await?;
    anyhow::ensure!(
        matches!(skill, super::SkillAdmissionOutcome::Valid),
        "Skill verification changed during feedback evaluation"
    );
    Ok(fresh)
}

async fn ensure_same_receipt(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    before: &LandingPrInfo,
    base_and_policy: &super::typestate::BaseAndPolicyProof,
) -> Result<()> {
    // The original admission proof must still describe the same receipt,
    // even if the live PR metadata alone has not changed.
    let same_receipt = match super::revalidate_batch_waiting_receipt(deps, profile, entry).await? {
        super::WaitingReceiptCheck::NotBatch => matches!(
            base_and_policy, super::typestate::BaseAndPolicyProof::SingleEntryLiveBranch { base_branch }
                if base_branch == &before.base_ref_name
        ),
        super::WaitingReceiptCheck::Valid {
            verified_head,
            proof,
        } => verified_head == before.head_ref_oid && &proof == base_and_policy,
        super::WaitingReceiptCheck::Requeue { .. } => false,
    };
    anyhow::ensure!(
        same_receipt,
        "Batch verification changed during feedback evaluation"
    );
    Ok(())
}

async fn refresh_pr_eligibility(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    before: &LandingPrInfo,
) -> Result<(LandingPrInfo, super::SkillAdmissionOutcome)> {
    let fresh = deps
        .github
        .inspect_pr_for_landing(&entry.repository, entry.pr_number)
        .await?;
    anyhow::ensure!(
        &fresh == before && fresh.review_decision.permits_fast_forward(),
        "PR readiness or approval changed during external feedback evaluation"
    );
    if let Some(required) = deps.config.required_actions_checks(profile) {
        let report = deps
            .github
            .commit_checks(&entry.repository, &fresh.head_ref_oid)
            .await?;
        let gate = report.required_actions_gate(&fresh.head_ref_oid, &required);
        anyhow::ensure!(
            report.failed.is_empty()
                && report.pending.is_empty()
                && gate.failed.is_empty()
                && gate.pending.is_empty()
                && gate.missing.is_empty(),
            "Required checks changed during external feedback evaluation"
        );
    }
    if profile.merge.land == super::LandStrategy::FastForward {
        super::fast_forward::authorize(deps, profile, entry).await?;
    } else {
        // Manual queues also depend on current enrollment and pause state.
        super::ensure_live_land_target(deps, profile, entry).await?;
        crate::controller::verify_land_policy_for_merge(
            &deps.config,
            &deps.db,
            deps.github.as_ref(),
            &deps.git,
            profile,
            entry,
            &fresh,
        )
        .await?;
    }
    let skill = super::revalidate_skill_consolidate_for_merge_admission(
        deps,
        profile,
        entry,
        &fresh.head_ref_oid,
        &fresh,
    )
    .await?;
    Ok((fresh, skill))
}

/// A concurrent owner decision must win over a stale evaluator write. An
/// exact dismissal permits a new admission tick, never an immediate merge.
async fn owner_cleared_during_write(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    head: &str,
    digest: &str,
    error: &order_up_db::OrderWriteError,
) -> bool {
    matches!(
        error,
        order_up_db::OrderWriteError::Domain(order_up_core::OrderUpError::Conflict(_))
    ) && load_ledger(deps, &entry.repository, entry.pr_number)
        .await
        .is_ok_and(|ledger| {
            ledger
                .resolution_for(head, digest)
                .is_some_and(|r| r.decision == TrustedResolutionDecision::DismissAndAllowMerge)
        })
}

/// Evaluate all untrusted external GitHub feedback on `(entry.repository, entry.pr_number,
/// expected_head)` before Land Queue merge admission. Covers ALL merge modes (including
/// manually queued PRs) and both Forge and Fast-Forward landing strategies.
pub(super) async fn evaluate_for_merge_admission(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
    live_info: &LandingPrInfo,
    base_and_policy: &super::typestate::BaseAndPolicyProof,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<ExternalFeedbackGateOutcome> {
    if cancel.is_cancelled() {
        return Ok(ExternalFeedbackGateOutcome::WaitingPending);
    }
    let started = std::time::Instant::now();
    let trusted_logins = trusted_logins_for(deps);
    let snapshot = match deps
        .github
        .external_pr_feedback(
            &entry.repository,
            entry.pr_number,
            expected_head,
            &trusted_logins,
        )
        .await
    {
        Ok(snap) => snap,
        Err(err) => {
            let safe_msg = format!(
                "Could not collect complete validated external GitHub feedback ({}).",
                adapter_error_label(&err)
            );
            return Ok(ExternalFeedbackGateOutcome::Settled(
                hold_for_manual_review(
                    deps,
                    entry,
                    expected_head,
                    ManualHoldReasonCode::IncompleteOrMalformedEvidence,
                    safe_msg,
                    None,
                )
                .await,
            ));
        }
    };

    if started.elapsed() > super::MAX_SHARED_REPORT_AGE
        && refresh_eligibility(deps, profile, entry, live_info, base_and_policy)
            .await
            .is_err()
    {
        return Ok(ExternalFeedbackGateOutcome::WaitingPending);
    }
    if snapshot.is_clean() {
        return Ok(ExternalFeedbackGateOutcome::Cleared(
            ExternalFeedbackClearance::issue(
                &entry.repository,
                entry.pr_number,
                expected_head,
                snapshot.snapshot_digest,
            ),
        ));
    }

    let mut ledger = match load_ledger(deps, &entry.repository, entry.pr_number).await {
        Ok(l) => l,
        Err(msg) => {
            return Ok(ExternalFeedbackGateOutcome::Settled(
                hold_for_manual_review(
                    deps,
                    entry,
                    expected_head,
                    ManualHoldReasonCode::IncompleteOrMalformedEvidence,
                    msg,
                    Some(&snapshot.snapshot_digest),
                )
                .await,
            ));
        }
    };

    if let Some(res) = ledger.resolution_for(expected_head, &snapshot.snapshot_digest) {
        match res.decision {
            TrustedResolutionDecision::DismissAndAllowMerge => {
                tracing::info!(
                    entry_id = entry.id,
                    repo = %entry.repository,
                    pr = entry.pr_number,
                    head = %short(expected_head),
                    resolved_by = %res.resolved_by,
                    "order-up land queue: external feedback cleared by exact trusted resolution"
                );
                return Ok(ExternalFeedbackGateOutcome::Cleared(
                    ExternalFeedbackClearance::issue(
                        &entry.repository,
                        entry.pr_number,
                        expected_head,
                        snapshot.snapshot_digest,
                    ),
                ));
            }
            TrustedResolutionDecision::KeepHeld => {
                return Ok(ExternalFeedbackGateOutcome::Settled(
                    hold_for_manual_review(
                        deps,
                        entry,
                        expected_head,
                        ManualHoldReasonCode::EvaluatorUncertain,
                        format!(
                            "Trusted reviewer `{}` kept this PR held: {}",
                            res.resolved_by, res.reason
                        ),
                        Some(&snapshot.snapshot_digest),
                    )
                    .await,
                ));
            }
        }
    }

    let mut persisted = ledger.clone();
    macro_rules! persist_ledger {
        () => {
            if ledger != persisted {
                if let Err(error) = deps.db.replace_feedback_ledger(persisted.clone(), ledger.clone()).await {
                    if owner_cleared_during_write(deps, entry, expected_head, &snapshot.snapshot_digest, &error).await {
                        return Ok(ExternalFeedbackGateOutcome::WaitingPending);
                    }
                    return Ok(ExternalFeedbackGateOutcome::Settled(
                        hold_for_manual_review(
                            deps, entry, expected_head,
                            ManualHoldReasonCode::IncompleteOrMalformedEvidence,
                            "Feedback ledger changed or could not be saved. Trusted review required.".to_owned(),
                            Some(&snapshot.snapshot_digest),
                        ).await,
                    ));
                }
                persisted.clone_from(&ledger);
            }
        };
    }

    let mut item_keys: Vec<(&ExternalFeedbackItem, String, FeedbackFreshness)> =
        Vec::with_capacity(snapshot.items.len());
    for item in &snapshot.items {
        let key = match FeedbackItemKey::new(
            &entry.repository,
            entry.pr_number,
            expected_head,
            item.kind,
            item.id,
            &item.version_digest,
        ) {
            Ok(k) => k,
            Err(_) => {
                return Ok(ExternalFeedbackGateOutcome::Settled(
                    hold_for_manual_review(
                        deps,
                        entry,
                        expected_head,
                        ManualHoldReasonCode::IncompleteOrMalformedEvidence,
                        "External feedback item failed strict identity validation.".to_owned(),
                        Some(&snapshot.snapshot_digest),
                    )
                    .await,
                ));
            }
        };
        let freshness = FeedbackFreshness::classify(
            item.head_binding.commit_id(),
            expected_head,
            &entry.queued_head,
        );
        item_keys.push((item, key.dedup_key(), freshness));
    }

    let now_unix = deps.db.now().unix_timestamp();
    let evaluator_cfg = deps.config.external_feedback.evaluator.as_ref();
    let eval_timeout_secs = evaluator_cfg.map_or(
        order_up_core::external_feedback::DEFAULT_EVAL_TIMEOUT_SECS,
        ExternalFeedbackEvaluatorConfig::effective_timeout_secs,
    );
    let pending_stale_after_secs =
        i64::try_from(eval_timeout_secs.saturating_add(30)).unwrap_or(330);

    let mut unevaluated: Vec<(&ExternalFeedbackItem, String, FeedbackFreshness)> = Vec::new();
    let mut stale_pending: Vec<(&ExternalFeedbackItem, String, FeedbackFreshness, u32)> =
        Vec::new();
    let mut any_pending = false;
    let mut existing_revision: Option<String> = None;
    let mut existing_hold: Option<(ManualHoldReasonCode, String)> = None;

    for (item, dedup_key, freshness) in &item_keys {
        match ledger.records.get(dedup_key) {
            None => unevaluated.push((*item, dedup_key.clone(), freshness.clone())),
            Some(rec) => match &rec.disposition {
                ExternalFeedbackDisposition::PendingValidation(PendingFeedbackValidation {
                    started_at,
                }) => {
                    if now_unix.saturating_sub(*started_at) >= pending_stale_after_secs {
                        stale_pending.push((
                            *item,
                            dedup_key.clone(),
                            freshness.clone(),
                            rec.retries,
                        ));
                    } else {
                        any_pending = true;
                    }
                }
                ExternalFeedbackDisposition::Dismissed(_) => {}
                ExternalFeedbackDisposition::ConfirmedRevisionQueued(QueuedFeedbackRevision {
                    revision_run_id,
                    ..
                }) => {
                    if existing_revision.is_none() {
                        existing_revision = Some(revision_run_id.clone());
                    }
                }
                ExternalFeedbackDisposition::HeldForManualReview(ManualFeedbackHold {
                    reason_code,
                    summary,
                    ..
                }) => {
                    if existing_hold.is_none() {
                        existing_hold = Some((*reason_code, summary.clone()));
                    }
                }
            },
        }
    }

    if !stale_pending.is_empty() {
        let msg = "Previous isolated external-feedback validation did not complete; \
                   failing closed for trusted manual review."
            .to_owned();
        for (item, dedup_key, freshness, retries) in &stale_pending {
            ledger.upsert_record(
                dedup_key.clone(),
                ExternalFeedbackRecord {
                    head_sha: expected_head.to_ascii_lowercase(),
                    kind: item.kind,
                    feedback_id: item.id,
                    version_digest: item.version_digest.clone(),
                    freshness: freshness.clone(),
                    retries: *retries,
                    disposition: ExternalFeedbackDisposition::HeldForManualReview(
                        ManualFeedbackHold {
                            reason_code: ManualHoldReasonCode::PendingValidation,
                            summary: msg.clone(),
                            evaluated_at: now_unix,
                        },
                    ),
                    updated_at: now_unix,
                },
            );
        }
        persist_ledger!();
        return Ok(ExternalFeedbackGateOutcome::Settled(
            hold_for_manual_review(
                deps,
                entry,
                expected_head,
                ManualHoldReasonCode::PendingValidation,
                msg,
                Some(&snapshot.snapshot_digest),
            )
            .await,
        ));
    }

    if any_pending {
        mark_pending_validation(deps, entry, expected_head, snapshot.items.len()).await;
        return Ok(ExternalFeedbackGateOutcome::WaitingPending);
    }

    if unevaluated.is_empty() {
        if let Some(rev_id) = existing_revision {
            let reason = format!(
                "EXTERNAL_FEEDBACK_REVISION_QUEUED: confirmed external defect already queued standard revision run `{rev_id}`."
            );
            let mut card = FailureCard::new(
                FailureKind::Other,
                reason.clone(),
                requeue_command_for(entry),
            );
            card.head = Some(expected_head.to_owned());
            dequeue_entry_with_card(deps, entry, reason, Vec::new(), false, card).await;
            return Ok(ExternalFeedbackGateOutcome::Settled(
                AdvanceOutcome::Dequeued,
            ));
        }
        if let Some((code, summary)) = existing_hold {
            return Ok(ExternalFeedbackGateOutcome::Settled(
                hold_for_manual_review(
                    deps,
                    entry,
                    expected_head,
                    code,
                    summary,
                    Some(&snapshot.snapshot_digest),
                )
                .await,
            ));
        }
        return Ok(ExternalFeedbackGateOutcome::Cleared(
            ExternalFeedbackClearance::issue(
                &entry.repository,
                entry.pr_number,
                expected_head,
                snapshot.snapshot_digest,
            ),
        ));
    }

    // Enforce per-PR evaluation budget before invoking any isolated evaluator.
    if ledger.evaluations_used >= deps.config.external_feedback.max_evaluations_per_pr {
        let msg = format!(
            "External feedback evaluation budget exhausted ({}/{}) on PR #{}.",
            ledger.evaluations_used,
            deps.config.external_feedback.max_evaluations_per_pr,
            entry.pr_number
        );
        for (item, dedup_key, freshness) in &unevaluated {
            ledger.upsert_record(
                dedup_key.clone(),
                ExternalFeedbackRecord {
                    head_sha: expected_head.to_ascii_lowercase(),
                    kind: item.kind,
                    feedback_id: item.id,
                    version_digest: item.version_digest.clone(),
                    freshness: freshness.clone(),
                    retries: 0,
                    disposition: ExternalFeedbackDisposition::HeldForManualReview(
                        ManualFeedbackHold {
                            reason_code: ManualHoldReasonCode::BudgetExhausted,
                            summary: msg.clone(),
                            evaluated_at: now_unix,
                        },
                    ),
                    updated_at: now_unix,
                },
            );
        }
        persist_ledger!();
        return Ok(ExternalFeedbackGateOutcome::Settled(
            hold_for_manual_review(
                deps,
                entry,
                expected_head,
                ManualHoldReasonCode::BudgetExhausted,
                msg,
                Some(&snapshot.snapshot_digest),
            )
            .await,
        ));
    }

    // Require genuine OS-isolated read-only evaluator; never fall back to prompt-only safety.
    let evaluator = match resolve_evaluator(deps) {
        Some(ev) => match ev.isolation_proof() {
            Ok(_proof) => ev,
            Err(limitation) => {
                let msg = format!(
                    "Isolated read-only evaluator unavailable ({limitation}); failing closed for trusted manual review."
                );
                for (item, dedup_key, freshness) in &unevaluated {
                    ledger.upsert_record(
                        dedup_key.clone(),
                        ExternalFeedbackRecord {
                            head_sha: expected_head.to_ascii_lowercase(),
                            kind: item.kind,
                            feedback_id: item.id,
                            version_digest: item.version_digest.clone(),
                            freshness: freshness.clone(),
                            retries: 0,
                            disposition: ExternalFeedbackDisposition::HeldForManualReview(
                                ManualFeedbackHold {
                                    reason_code: ManualHoldReasonCode::EvaluatorUnavailable,
                                    summary: msg.clone(),
                                    evaluated_at: now_unix,
                                },
                            ),
                            updated_at: now_unix,
                        },
                    );
                }
                persist_ledger!();
                return Ok(ExternalFeedbackGateOutcome::Settled(
                    hold_for_manual_review(
                        deps,
                        entry,
                        expected_head,
                        ManualHoldReasonCode::EvaluatorUnavailable,
                        msg,
                        Some(&snapshot.snapshot_digest),
                    )
                    .await,
                ));
            }
        },
        None => {
            let msg = format!(
                "Found {} external GitHub feedback item(s) but no isolated read-only evaluator is configured; failing closed for trusted manual review.",
                unevaluated.len()
            );
            for (item, dedup_key, freshness) in &unevaluated {
                ledger.upsert_record(
                    dedup_key.clone(),
                    ExternalFeedbackRecord {
                        head_sha: expected_head.to_ascii_lowercase(),
                        kind: item.kind,
                        feedback_id: item.id,
                        version_digest: item.version_digest.clone(),
                        freshness: freshness.clone(),
                        retries: 0,
                        disposition: ExternalFeedbackDisposition::HeldForManualReview(
                            ManualFeedbackHold {
                                reason_code: ManualHoldReasonCode::EvaluatorUnavailable,
                                summary: msg.clone(),
                                evaluated_at: now_unix,
                            },
                        ),
                        updated_at: now_unix,
                    },
                );
            }
            persist_ledger!();
            return Ok(ExternalFeedbackGateOutcome::Settled(
                hold_for_manual_review(
                    deps,
                    entry,
                    expected_head,
                    ManualHoldReasonCode::EvaluatorUnavailable,
                    msg,
                    Some(&snapshot.snapshot_digest),
                )
                .await,
            ));
        }
    };

    let checkout = match prepare_exact_head_context(deps, profile, entry, expected_head).await {
        Ok(ctx) => ctx,
        Err(_) => {
            let msg = format!(
                "Unable to inspect exact head `{}` read-only for external feedback validation.",
                short(expected_head)
            );
            return Ok(ExternalFeedbackGateOutcome::Settled(
                hold_for_manual_review(
                    deps,
                    entry,
                    expected_head,
                    ManualHoldReasonCode::IncompleteOrMalformedEvidence,
                    msg,
                    Some(&snapshot.snapshot_digest),
                )
                .await,
            ));
        }
    };

    let eval_items: Vec<&ExternalFeedbackItem> = unevaluated.iter().map(|(i, _, _)| *i).collect();
    let packet = match build_eval_packet(entry, expected_head, &checkout, &eval_items) {
        Ok(p) => p,
        Err(_) => {
            let msg =
                "External feedback exceeded bounded isolated evaluation packet limit.".to_owned();
            return Ok(ExternalFeedbackGateOutcome::Settled(
                hold_for_manual_review(
                    deps,
                    entry,
                    expected_head,
                    ManualHoldReasonCode::IncompleteOrMalformedEvidence,
                    msg,
                    Some(&snapshot.snapshot_digest),
                )
                .await,
            ));
        }
    };

    let timeout = Duration::from_secs(eval_timeout_secs);
    let max_retries = deps.config.external_feedback.max_eval_retries_per_item;
    let mut retries_used: u32 = 0;
    let eval_result = loop {
        // Check immediately before charging each attempt, including retries.
        // Registry changes and pauses can arrive while preparing the checkout.
        if cancel.is_cancelled()
            || super::ensure_live_land_target(deps, profile, entry)
                .await
                .is_err()
        {
            return Ok(ExternalFeedbackGateOutcome::WaitingPending);
        }
        // Durably charge every invocation before it starts. A retry gets a
        // fresh deadline even when the previous request used its full timeout.
        let started_at = deps.db.now().unix_timestamp();
        ledger.evaluations_used = ledger.evaluations_used.saturating_add(1);
        ledger.last_evaluated_at = started_at;
        for (item, dedup_key, freshness) in &unevaluated {
            ledger.upsert_record(
                dedup_key.clone(),
                ExternalFeedbackRecord {
                    head_sha: expected_head.to_ascii_lowercase(),
                    kind: item.kind,
                    feedback_id: item.id,
                    version_digest: item.version_digest.clone(),
                    freshness: freshness.clone(),
                    retries: retries_used,
                    disposition: ExternalFeedbackDisposition::PendingValidation(
                        PendingFeedbackValidation { started_at },
                    ),
                    updated_at: started_at,
                },
            );
        }
        persist_ledger!();

        // A cancelled invocation stays durably pending. The ordinary stale
        // pending path settles it to a visible hold without spending a retry.
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(ExternalFeedbackGateOutcome::WaitingPending),
            result = evaluator.evaluate(&packet, timeout) => result,
        };
        match result {
            Ok(out) => break Ok(out),
            Err(EvaluatorRuntimeError::Transient(_))
                if retries_used < max_retries
                    && ledger.evaluations_used
                        < deps.config.external_feedback.max_evaluations_per_pr =>
            {
                retries_used = retries_used.saturating_add(1);
                tracing::warn!(
                    entry_id = entry.id,
                    repo = %entry.repository,
                    pr = entry.pr_number,
                    head = %short(expected_head),
                    retry = retries_used,
                    max_retries,
                    "order-up land queue: retrying isolated external-feedback evaluator after transient failure"
                );
            }
            Err(err) => break Err(err),
        }
    };
    let now_unix = deps.db.now().unix_timestamp();
    let raw_output = match eval_result {
        Ok(out) => out,
        Err(err) => {
            let code = match err {
                EvaluatorRuntimeError::Unavailable(_) | EvaluatorRuntimeError::Transient(_) => {
                    ManualHoldReasonCode::EvaluatorUnavailable
                }
                EvaluatorRuntimeError::OutputInvalid(_) => {
                    ManualHoldReasonCode::EvaluatorOutputInvalid
                }
            };
            let safe_msg = format!(
                "Isolated evaluator failed ({}). Trusted review required.",
                code.as_str()
            );
            for (item, dedup_key, freshness) in &unevaluated {
                ledger.upsert_record(
                    dedup_key.clone(),
                    ExternalFeedbackRecord {
                        head_sha: expected_head.to_ascii_lowercase(),
                        kind: item.kind,
                        feedback_id: item.id,
                        version_digest: item.version_digest.clone(),
                        freshness: freshness.clone(),
                        retries: retries_used,
                        disposition: ExternalFeedbackDisposition::HeldForManualReview(
                            ManualFeedbackHold {
                                reason_code: code,
                                summary: safe_msg.clone(),
                                evaluated_at: now_unix,
                            },
                        ),
                        updated_at: now_unix,
                    },
                );
            }
            persist_ledger!();
            return Ok(ExternalFeedbackGateOutcome::Settled(
                hold_for_manual_review(
                    deps,
                    entry,
                    expected_head,
                    code,
                    safe_msg,
                    Some(&snapshot.snapshot_digest),
                )
                .await,
            ));
        }
    };

    let parsed = match parse_strict_eval_output(&raw_output, &packet) {
        Ok(out) => out,
        Err(_) => {
            let msg =
                "Isolated evaluator returned malformed or incomplete structured output; failing closed."
                    .to_owned();
            for (item, dedup_key, freshness) in &unevaluated {
                ledger.upsert_record(
                    dedup_key.clone(),
                    ExternalFeedbackRecord {
                        head_sha: expected_head.to_ascii_lowercase(),
                        kind: item.kind,
                        feedback_id: item.id,
                        version_digest: item.version_digest.clone(),
                        freshness: freshness.clone(),
                        retries: retries_used,
                        disposition: ExternalFeedbackDisposition::HeldForManualReview(
                            ManualFeedbackHold {
                                reason_code: ManualHoldReasonCode::EvaluatorOutputInvalid,
                                summary: msg.clone(),
                                evaluated_at: now_unix,
                            },
                        ),
                        updated_at: now_unix,
                    },
                );
            }
            persist_ledger!();
            return Ok(ExternalFeedbackGateOutcome::Settled(
                hold_for_manual_review(
                    deps,
                    entry,
                    expected_head,
                    ManualHoldReasonCode::EvaluatorOutputInvalid,
                    msg,
                    Some(&snapshot.snapshot_digest),
                )
                .await,
            ));
        }
    };

    let untrusted_bodies: Vec<&str> = eval_items.iter().map(|i| i.body.as_str()).collect();
    type ItemLookup =
        BTreeMap<(ExternalFeedbackSourceKind, u64, String), (String, FeedbackFreshness)>;
    let item_lookup: ItemLookup = unevaluated
        .iter()
        .map(|(item, dedup_key, freshness)| {
            (
                (item.kind, item.id, item.version_digest.clone()),
                (dedup_key.clone(), freshness.clone()),
            )
        })
        .collect();

    let mut substantiated_defects: Vec<(String, FeedbackFreshness, SubstantiatedDefect)> =
        Vec::new();
    let mut first_hold: Option<(ManualHoldReasonCode, String)> = existing_hold;

    for decision in parsed.decisions {
        let lookup_key = (
            decision.kind,
            decision.feedback_id,
            decision.version_digest.clone(),
        );
        let Some((dedup_key, freshness)) = item_lookup.get(&lookup_key) else {
            continue;
        };
        match decision.verdict {
            FeedbackEvalVerdict::Dismissed(d) => {
                let safe_rationale = format!(
                    "Dismissed by isolated evaluator ({}).",
                    d.reason_code.as_str()
                );
                tracing::info!(
                    entry_id = entry.id,
                    repo = %entry.repository,
                    pr = entry.pr_number,
                    head = %short(expected_head),
                    kind = decision.kind.as_str(),
                    feedback_id = decision.feedback_id,
                    dismissal_reason = d.reason_code.as_str(),
                    "order-up land queue: dismissed non-actionable external PR feedback"
                );
                ledger.upsert_record(
                    dedup_key.clone(),
                    ExternalFeedbackRecord {
                        head_sha: expected_head.to_ascii_lowercase(),
                        kind: decision.kind,
                        feedback_id: decision.feedback_id,
                        version_digest: decision.version_digest,
                        freshness: freshness.clone(),
                        retries: retries_used,
                        disposition: ExternalFeedbackDisposition::Dismissed(DismissedFeedback {
                            reason_code: d.reason_code,
                            rationale: safe_rationale,
                            evaluated_at: now_unix,
                        }),
                        updated_at: now_unix,
                    },
                );
            }
            FeedbackEvalVerdict::Uncertain(u) => {
                let safe_summary = format!(
                    "Isolated evaluator marked external feedback uncertain ({}).",
                    u.reason_code.as_str()
                );
                if first_hold.is_none() {
                    first_hold = Some((
                        ManualHoldReasonCode::EvaluatorUncertain,
                        safe_summary.clone(),
                    ));
                }
                ledger.upsert_record(
                    dedup_key.clone(),
                    ExternalFeedbackRecord {
                        head_sha: expected_head.to_ascii_lowercase(),
                        kind: decision.kind,
                        feedback_id: decision.feedback_id,
                        version_digest: decision.version_digest,
                        freshness: freshness.clone(),
                        retries: retries_used,
                        disposition: ExternalFeedbackDisposition::HeldForManualReview(
                            ManualFeedbackHold {
                                reason_code: ManualHoldReasonCode::EvaluatorUncertain,
                                summary: safe_summary,
                                evaluated_at: now_unix,
                            },
                        ),
                        updated_at: now_unix,
                    },
                );
            }
            FeedbackEvalVerdict::ConfirmedDefect(c) => {
                // Only changed files were part of the isolated review packet.
                let file_content = if checkout.changed_files.contains(&c.file_path) {
                    deps.git
                        .show_file_at_commit(
                            &checkout.repo_dir,
                            expected_head,
                            &c.file_path,
                            MAX_FILE_INSPECT_BYTES,
                        )
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                };
                match substantiate_confirmed_defect(
                    decision.kind,
                    decision.feedback_id,
                    &decision.version_digest,
                    &c,
                    file_content.as_deref(),
                    &untrusted_bodies,
                ) {
                    Ok(substantiated) => {
                        let protected = crate::integrity::protected_paths(std::slice::from_ref(
                            &substantiated.file_path,
                        ));
                        if !protected.is_empty() {
                            let summary = format!(
                                "Confirmed external defect targets protected path `{}`; manual review required.",
                                substantiated.file_path
                            );
                            if first_hold.is_none() {
                                first_hold = Some((
                                    ManualHoldReasonCode::ProtectedPathDefect,
                                    summary.clone(),
                                ));
                            }
                            ledger.upsert_record(
                                dedup_key.clone(),
                                ExternalFeedbackRecord {
                                    head_sha: expected_head.to_ascii_lowercase(),
                                    kind: decision.kind,
                                    feedback_id: decision.feedback_id,
                                    version_digest: decision.version_digest,
                                    freshness: freshness.clone(),
                                    retries: retries_used,
                                    disposition: ExternalFeedbackDisposition::HeldForManualReview(
                                        ManualFeedbackHold {
                                            reason_code: ManualHoldReasonCode::ProtectedPathDefect,
                                            summary,
                                            evaluated_at: now_unix,
                                        },
                                    ),
                                    updated_at: now_unix,
                                },
                            );
                        } else {
                            substantiated_defects.push((
                                dedup_key.clone(),
                                freshness.clone(),
                                substantiated,
                            ));
                        }
                    }
                    Err(fail) => {
                        let summary = format!(
                            "Claimed external defect failed independent code substantiation ({}).",
                            fail.code()
                        );
                        if first_hold.is_none() {
                            first_hold =
                                Some((ManualHoldReasonCode::SubstantiationFailed, summary.clone()));
                        }
                        ledger.upsert_record(
                            dedup_key.clone(),
                            ExternalFeedbackRecord {
                                head_sha: expected_head.to_ascii_lowercase(),
                                kind: decision.kind,
                                feedback_id: decision.feedback_id,
                                version_digest: decision.version_digest,
                                freshness: freshness.clone(),
                                retries: retries_used,
                                disposition: ExternalFeedbackDisposition::HeldForManualReview(
                                    ManualFeedbackHold {
                                        reason_code: ManualHoldReasonCode::SubstantiationFailed,
                                        summary,
                                        evaluated_at: now_unix,
                                    },
                                ),
                                updated_at: now_unix,
                            },
                        );
                    }
                }
            }
        }
    }

    if !substantiated_defects.is_empty() {
        let defects_only: Vec<SubstantiatedDefect> = substantiated_defects
            .iter()
            .map(|(_, _, d)| d.clone())
            .collect();
        let mut hold_snapshot = Some(snapshot.snapshot_digest.clone());
        let outcome = if let Some((code, reason)) = first_hold.clone() {
            TrustedRevisionOutcome::Unavailable { code, reason }
        } else if existing_revision.is_some() {
            TrustedRevisionOutcome::Unavailable {
                code: ManualHoldReasonCode::RevisionUnavailable,
                reason: "A revision already covers findings on this head.".to_owned(),
            }
        } else {
            // Commit any sibling dismissals before binding the pending items
            // to the writer transaction that transfers the queue entry.
            persist_ledger!();
            if let Err(hold) = recheck_feedback(
                deps,
                entry,
                expected_head,
                &snapshot.snapshot_digest,
                FeedbackAction::Revise,
            )
            .await
            {
                hold_snapshot = hold.snapshot_digest;
                TrustedRevisionOutcome::Unavailable {
                    code: hold.code,
                    reason: hold.reason,
                }
            } else if let Ok(fresh) =
                refresh_eligibility(deps, profile, entry, live_info, base_and_policy).await
            {
                queue_trusted_revision_for_defects(
                    deps,
                    profile,
                    entry,
                    expected_head,
                    &fresh,
                    &ledger,
                    &defects_only,
                    &snapshot.snapshot_digest,
                )
                .await
                // A failed parent lookup or invalid item key must settle every
                // pending defect through the same durable manual hold path.
                .unwrap_or_else(|_| TrustedRevisionOutcome::Unavailable {
                    code: ManualHoldReasonCode::RevisionUnavailable,
                    reason: "Revision eligibility could not be confirmed. Trusted review required."
                        .into(),
                })
            } else {
                TrustedRevisionOutcome::Unavailable {
                    code: ManualHoldReasonCode::PreMergeEvidenceChanged,
                    reason: "PR policy, readiness or checks changed before revision admission."
                        .into(),
                }
            }
        };
        match outcome {
            TrustedRevisionOutcome::Queued { run_id } => {
                let reason = format!(
                    "EXTERNAL_FEEDBACK_REVISION_QUEUED: verified the locations of {} reported issue(s) on `{}`; queued bounded revision run `{run_id}` for full re-verification and independent review.",
                    defects_only.len(),
                    short(expected_head)
                );
                // Admission dequeued this exact head atomically with child insertion.
                super::clear_entry_transient_state(&deps.db, entry.id).await;
                let _ = deps
                    .db
                    .invalidate_speculative_lanes_for_entry(entry.id, reason.clone())
                    .await;
                merge_recovery::emit_event(
                    &deps.db,
                    entry,
                    "external_feedback_revision",
                    reason,
                    false,
                )
                .await;
                return Ok(ExternalFeedbackGateOutcome::Settled(
                    AdvanceOutcome::Dequeued,
                ));
            }
            TrustedRevisionOutcome::Unavailable { code, reason } => {
                for (dedup_key, freshness, defect) in substantiated_defects {
                    ledger.upsert_record(
                        dedup_key,
                        ExternalFeedbackRecord {
                            head_sha: expected_head.to_ascii_lowercase(),
                            kind: defect.kind,
                            feedback_id: defect.feedback_id,
                            version_digest: defect.version_digest,
                            freshness,
                            retries: retries_used,
                            disposition: ExternalFeedbackDisposition::HeldForManualReview(
                                ManualFeedbackHold {
                                    reason_code: code,
                                    summary: reason.clone(),
                                    evaluated_at: now_unix,
                                },
                            ),
                            updated_at: now_unix,
                        },
                    );
                }
                persist_ledger!();
                return Ok(ExternalFeedbackGateOutcome::Settled(
                    hold_for_manual_review(
                        deps,
                        entry,
                        expected_head,
                        code,
                        reason,
                        hold_snapshot.as_deref(),
                    )
                    .await,
                ));
            }
        }
    }

    persist_ledger!();

    if let Some((code, summary)) = first_hold {
        return Ok(ExternalFeedbackGateOutcome::Settled(
            hold_for_manual_review(
                deps,
                entry,
                expected_head,
                code,
                summary,
                Some(&snapshot.snapshot_digest),
            )
            .await,
        ));
    }

    if let Some(rev_id) = existing_revision {
        let reason = format!(
            "EXTERNAL_FEEDBACK_REVISION_QUEUED: confirmed external defect already queued standard revision run `{rev_id}`."
        );
        let mut card = FailureCard::new(
            FailureKind::Other,
            reason.clone(),
            requeue_command_for(entry),
        );
        card.head = Some(expected_head.to_owned());
        dequeue_entry_with_card(deps, entry, reason, Vec::new(), false, card).await;
        return Ok(ExternalFeedbackGateOutcome::Settled(
            AdvanceOutcome::Dequeued,
        ));
    }

    if refresh_eligibility(deps, profile, entry, live_info, base_and_policy)
        .await
        .is_err()
    {
        // The durable dismissals can be reused on a fresh admission tick.
        return Ok(ExternalFeedbackGateOutcome::WaitingPending);
    }
    Ok(ExternalFeedbackGateOutcome::Cleared(
        ExternalFeedbackClearance::issue(
            &entry.repository,
            entry.pr_number,
            expected_head,
            snapshot.snapshot_digest,
        ),
    ))
}

/// Both landing paths must bind the last complete snapshot to the live
/// ledger and the waiting head in the same transaction that starts merging.
pub(super) async fn begin_merge(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    expected_head: &str,
    candidate: &super::typestate::VerifiedCandidate,
    before: &LandingPrInfo,
) -> Result<std::result::Result<order_up_db::LandQueueHeadGuardOutcome, AdvanceOutcome>> {
    let expected_snapshot_digest = candidate.feedback_snapshot_digest();
    let guard = match recheck_feedback(
        deps,
        entry,
        expected_head,
        expected_snapshot_digest,
        FeedbackAction::Merge,
    )
    .await
    {
        Ok(guard) => guard,
        Err(hold) => {
            return Ok(Err(hold_for_manual_review(
                deps,
                entry,
                expected_head,
                hold.code,
                hold.reason,
                hold.snapshot_digest.as_deref(),
            )
            .await));
        }
    };
    // The final feedback read can span many pages, even for a clean PR.
    // Revalidate the Forge receipt first since it can require a Git fetch.
    // Fast-forward uses the candidate's verified base and ref leases instead.
    let fast_forward = profile.merge.land == super::LandStrategy::FastForward;
    if !fast_forward
        && ensure_same_receipt(deps, profile, entry, before, candidate.bound_evidence())
            .await
            .is_err()
    {
        return Ok(Err(AdvanceOutcome::Waiting));
    }
    // Both routes require one fresh PR inspection and, when configured, a
    // fresh named-check report. The forge's expected SHA alone cannot bind
    // the base branch, approval or controller-required checks.
    let Ok((_, skill)) = refresh_pr_eligibility(deps, profile, entry, before).await else {
        return Ok(Err(AdvanceOutcome::Waiting));
    };
    if let Some(outcome) =
        super::admission::settle_skill_admission(deps, profile, entry, expected_head, skill).await
    {
        return Ok(Err(outcome));
    }
    let (reason, batch_id) = if fast_forward {
        (
            "Fast-forwarding the target to the verified SHA.",
            Some(None),
        )
    } else {
        ("All checks passed; merging via GitHub.", None)
    };
    let request = UpdateLandQueueStateRequest {
        id: entry.id,
        state: LandQueueState::Merging,
        rebased_head: Some(expected_head.to_owned()),
        patch_id: None,
        reason: Some(reason.to_owned()),
        failing_checks: Some(Vec::new()),
        batch_id,
        failure_card: None,
    };
    match deps.db.begin_feedback_guarded_merge(request, guard).await? {
        Some(outcome) => Ok(Ok(outcome)),
        None => Ok(Err(hold_for_manual_review(
            deps,
            entry,
            expected_head,
            ManualHoldReasonCode::PreMergeEvidenceChanged,
            "Feedback authorization changed or could not be read at final review.".into(),
            Some(expected_snapshot_digest),
        )
        .await)),
    }
}

// The caller persists any pending item dispositions before dequeuing.
struct FeedbackHold {
    code: ManualHoldReasonCode,
    reason: String,
    snapshot_digest: Option<String>,
}

enum FeedbackAction {
    Merge,
    Revise,
}

async fn recheck_feedback(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    expected_head: &str,
    expected_snapshot_digest: &str,
    action: FeedbackAction,
) -> std::result::Result<FeedbackMergeGuard, FeedbackHold> {
    let trusted_logins = trusted_logins_for(deps);
    let fresh = match deps
        .github
        .external_pr_feedback(
            &entry.repository,
            entry.pr_number,
            expected_head,
            &trusted_logins,
        )
        .await
    {
        Ok(snap) => snap,
        Err(err) => {
            return Err(FeedbackHold {
                code: ManualHoldReasonCode::IncompleteOrMalformedEvidence,
                reason: format!(
                    "Final feedback recheck failed ({}). Trusted review required.",
                    adapter_error_label(&err)
                ),
                snapshot_digest: None,
            });
        }
    };
    if fresh.snapshot_digest != expected_snapshot_digest
        || !fresh.repository.eq_ignore_ascii_case(&entry.repository)
        || fresh.pr_number != entry.pr_number
        || !fresh.head_sha.eq_ignore_ascii_case(expected_head)
    {
        return Err(FeedbackHold {
            code: ManualHoldReasonCode::PreMergeEvidenceChanged,
            reason: format!(
                "External PR feedback changed on `{}`. Prior clearance is no longer valid.",
                short(expected_head)
            ),
            snapshot_digest: Some(fresh.snapshot_digest),
        });
    }
    // Auto-revision has its own writer guard. Merge authorization is
    // deliberately deferred until after the last network read.
    if matches!(action, FeedbackAction::Revise)
        && !load_ledger(deps, &entry.repository, entry.pr_number)
            .await
            .is_ok_and(|ledger| {
                ledger
                    .resolution_for(expected_head, expected_snapshot_digest)
                    .is_none()
            })
    {
        return Err(FeedbackHold {
            code: ManualHoldReasonCode::PreMergeEvidenceChanged,
            reason: "Feedback authorization changed or could not be read at final review.".into(),
            snapshot_digest: Some(expected_snapshot_digest.to_owned()),
        });
    }
    let items = fresh
        .items
        .iter()
        .map(|item| {
            FeedbackItemKey::new(
                &entry.repository,
                entry.pr_number,
                expected_head,
                item.kind,
                item.id,
                &item.version_digest,
            )
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| FeedbackHold {
            code: ManualHoldReasonCode::IncompleteOrMalformedEvidence,
            reason: "Invalid feedback identity at final review.".into(),
            snapshot_digest: Some(expected_snapshot_digest.to_owned()),
        })?;
    Ok(FeedbackMergeGuard {
        repository: entry.repository.clone(),
        pr_number: entry.pr_number,
        head: expected_head.to_owned(),
        snapshot_digest: fresh.snapshot_digest,
        items,
    })
}

/// Record a trusted owner/approver adjudication bound strictly to
/// `(repository, pr_number, head_sha, snapshot_digest)`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_trusted_resolution(
    db: &order_up_db::OrderUpWriteDb,
    repository: &str,
    pr_number: u64,
    head_sha: &str,
    snapshot_digest: &str,
    decision: TrustedResolutionDecision,
    resolved_by: &str,
    raw_reason: &str,
) -> Result<TrustedFeedbackResolution> {
    anyhow::ensure!(pr_number > 0, "pr_number must be positive");
    anyhow::ensure!(
        order_up_core::external_feedback::is_valid_sha40(head_sha),
        "head_sha must be a 40-hex commit SHA"
    );
    anyhow::ensure!(
        order_up_core::external_feedback::is_valid_sha256_hex(snapshot_digest),
        "snapshot_digest must be a 64-hex SHA-256 digest"
    );
    let reason = sanitize_disposition_text(raw_reason, MAX_DISPOSITION_SUMMARY_CHARS)
        .ok_or_else(|| anyhow::anyhow!("trusted resolution requires a non-empty safe reason"))?;
    let actor = sanitize_disposition_text(resolved_by, 80)
        .ok_or_else(|| anyhow::anyhow!("trusted resolution requires a valid resolved_by actor"))?;
    let resolution = TrustedFeedbackResolution {
        head_sha: head_sha.to_ascii_lowercase(),
        snapshot_digest: snapshot_digest.to_ascii_lowercase(),
        decision,
        resolved_by: actor,
        reason,
        resolved_at: db.now().unix_timestamp(),
    };
    db.resolve_feedback(repository.to_owned(), pr_number, resolution.clone())
        .await?;
    Ok(resolution)
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::command::TokioCommandRunner;

    #[test]
    fn bwrap_evaluator_fails_closed_when_binary_missing() {
        let cfg = ExternalFeedbackEvaluatorConfig {
            program: PathBuf::from("/nonexistent/order-up-ext-eval-test-binary"),
            args: Vec::new(),
            bwrap_path: Some(PathBuf::from("/nonexistent/bwrap")),
            timeout_secs: 30,
            max_output_bytes: 16 * 1024,
        };
        let ev = BwrapIsolatedFeedbackEvaluator::new(cfg, Arc::new(TokioCommandRunner::new()));
        assert!(ev.isolation_proof().is_err());
    }

    #[test]
    fn clearance_binds_to_exact_repo_pr_and_head() {
        let c = ExternalFeedbackClearance::issue(
            "Example/Repo",
            392,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "1111111111111111111111111111111111111111111111111111111111111111".to_owned(),
        );
        assert!(c.permits(
            "example/repo",
            392,
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ));
        assert!(!c.permits(
            "other/repo",
            392,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        ));
        assert!(!c.permits(
            "example/repo",
            393,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        ));
        assert!(!c.permits(
            "example/repo",
            392,
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        ));
    }
}
