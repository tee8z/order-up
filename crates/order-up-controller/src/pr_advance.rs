//! Bounded automatic `pr-revise` advancement when the configured owner submits
//! `CHANGES_REQUESTED` on an open controller-owned (`order-up/*`) pull request.
//!
//! Safety invariants (fail-closed):
//! - Respects `[targets.<id>.pr_advance].auto_revise_on_owner_changes` (default `true`).
//! - Never queues when `execution_hold` is active or fails typed `ExecutionHoldSetting`
//!   decoding, or when `settings["pr_auto_revise_state"]` is unreadable or malformed.
//! - Only acts on `CHANGES_REQUESTED` reviews from the configured `owner` on the exact
//!   observed PR head that are not superseded by a later owner `APPROVED` review.
//! - Re-validates live PR ownership via [`crate::pr_revise::check_revisable_pr`]
//!   (open, same repo, non-fork, `order-up/*` branch, target base branch) and pins
//!   `queued_head` so `checkout_pr_revision` refuses checkout if the PR advances while queued.
//! - Commits all mutable admission checks (`execution_hold`, active-run conflicts,
//!   durable `runs` + ledger cap/dedup/cooldown, parent Paseo binding lookup, run insert,
//!   provenance, ledger update, and parent timeline event) inside one atomic sole-writer
//!   transaction via [`OrderUpWriteDb::admit_auto_revise_run`].

use std::collections::BTreeSet;

use anyhow::Result;
use order_up_adapters::github::{GitHub, LandingPrInfo, OwnerReview};
use order_up_core::config::{ProjectRegistry, TargetProfile};
use order_up_core::lessons::PR_REVISE_TASK;
use order_up_core::model::RunRow;
use order_up_core::pr_advance::{AutoReviseLedger, PR_AUTO_REVISE_SETTING_KEY};
pub(crate) use order_up_core::settings::ExecutionHoldState;
use order_up_db::{
    AdmitAutoReviseRunInput, AdmitAutoReviseRunRequest, AutoReviseAdmitOutcome, InsertRunRequest,
    OrderUpWriteDb, ACTIVE_STAGES,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::controller::{synthetic_trackerless_issue_id, trackerless_fingerprint};
use crate::pr_revise::{check_revisable_pr, conflicting_revision_owner, normalize_pr_url};
use crate::pr_watch::OwnerChangesObserved;

const MAX_REVIEW_BODY_CHARS: usize = 2_000;
const MAX_INLINE_COMMENT_CHARS: usize = 800;
const MAX_INLINE_COMMENTS: usize = 24;
const MAX_INSTRUCTIONS_CHARS: usize = 16_000;
const MAX_TITLE_CHARS: usize = 240;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NotRevisableSkip {
    pub(crate) reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConflictingRunSkip {
    pub(crate) run_id: String,
    pub(crate) identifier: String,
    pub(crate) stage: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CapReachedSkip {
    pub(crate) queued: u32,
    pub(crate) cap: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CooldownSkip {
    pub(crate) remaining_secs: i64,
}

/// Typed reason an observed owner `CHANGES_REQUESTED` review was not auto-queued.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AutoReviseSkip {
    Disabled,
    HoldActive,
    HoldUnreadable,
    NotChangesRequested,
    EmptyFeedback,
    NotRevisable(NotRevisableSkip),
    ConflictingRun(ConflictingRunSkip),
    AlreadyHandled,
    CapReached(CapReachedSkip),
    Cooldown(CooldownSkip),
}

/// Validated, evidence-bound auto-revise authorization constructed exclusively by
/// [`evaluate_auto_revise`] and consumed linearly by [`Self::enqueue`].
///
/// Intentionally does not implement `Clone` so a validated plan cannot be duplicated
/// and submitted more than once.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct QueuedAutoRevisePlan {
    parent_run_id: String,
    parent_attempt: i64,
    target_id: String,
    identifier: String,
    repository: String,
    forge_authority: Option<String>,
    profile_hash: String,
    pr_number: u64,
    normalized_pr_url: String,
    head_branch: String,
    tracked_head: String,
    review_count: usize,
    batch_key: String,
    run_uuid: Uuid,
    title: String,
    instructions: String,
    task_spec: String,
    max_auto_revisions_per_pr: u32,
    auto_revise_cooldown_secs: u64,
}

/// Wrapped-struct decision returned by [`evaluate_auto_revise`].
/// Intentionally non-`Clone` to preserve linear consumption of [`QueuedAutoRevisePlan`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AutoReviseDecision {
    Queue(Box<QueuedAutoRevisePlan>),
    Skip(AutoReviseSkip),
}

pub(crate) use order_up_core::pr_advance::review_batch_key;

fn deterministic_revise_uuid(batch_key: &str) -> Uuid {
    let digest = Sha256::digest(format!("order-up:auto-revise-uuid:{batch_key}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

fn clip_chars(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    let mut out: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Formats actionable owner `CHANGES_REQUESTED` feedback into bounded coder instructions.
/// Returns `None` when every matching review has an empty body and no non-empty inline comments.
fn format_owner_review_instructions(
    pr_number: u64,
    pr_url: &str,
    tracked_head: &str,
    reviews: &[&OwnerReview],
) -> Option<String> {
    let mut sections: Vec<String> = Vec::new();
    let mut inline_included = 0usize;

    for review in reviews {
        let mut lines: Vec<String> = Vec::new();
        let body = clip_chars(&review.body, MAX_REVIEW_BODY_CHARS);
        if !body.is_empty() {
            lines.push(format!("Review #{} summary:\n{}", review.id, body));
        }
        for comment in &review.comments {
            if inline_included >= MAX_INLINE_COMMENTS {
                break;
            }
            let cbody = clip_chars(&comment.body, MAX_INLINE_COMMENT_CHARS);
            if cbody.is_empty() {
                continue;
            }
            let location = match (comment.path.as_deref(), comment.line) {
                (Some(path), Some(line)) if !path.trim().is_empty() => {
                    format!("{}:{line}", path.trim())
                }
                (Some(path), None) if !path.trim().is_empty() => path.trim().to_owned(),
                _ => "PR comment".to_owned(),
            };
            lines.push(format!("- `{location}`: {cbody}"));
            inline_included += 1;
        }
        if !lines.is_empty() {
            sections.push(lines.join("\n"));
        }
    }

    if sections.is_empty() {
        return None;
    }

    let short_head: String = tracked_head.chars().take(12).collect();
    let header = format!(
        "Address the owner's `CHANGES_REQUESTED` review feedback on PR #{pr_number} ({pr_url}, commit `{short_head}`). \
         Resolve every requested change on the existing PR branch, keep all tests and checks passing, \
         and add regression tests where appropriate.\n\n"
    );
    let body = sections.join("\n\n");
    Some(clip_chars(
        &format!("{header}{body}"),
        MAX_INSTRUCTIONS_CHARS,
    ))
}

/// Pure, fail-closed pre-admission evaluator deciding whether an observed owner
/// `CHANGES_REQUESTED` batch should proceed to atomic sole-writer admission.
///
/// Mutable DB checks (`execution_hold`, active-run conflicts, durable `runs` + ledger
/// cap/dedup/cooldown) are re-verified atomically inside
/// [`OrderUpWriteDb::admit_auto_revise_run`] when [`QueuedAutoRevisePlan::enqueue`] runs.
#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_auto_revise(
    observed: &OwnerChangesObserved,
    profile: &TargetProfile,
    info: &LandingPrInfo,
    active_runs: &[RunRow],
    ledger: &AutoReviseLedger,
    hold: ExecutionHoldState,
    now_unix: i64,
) -> AutoReviseDecision {
    if !profile.pr_advance.auto_revise_on_owner_changes {
        return AutoReviseDecision::Skip(AutoReviseSkip::Disabled);
    }
    match hold {
        ExecutionHoldState::Clear => {}
        ExecutionHoldState::Active => return AutoReviseDecision::Skip(AutoReviseSkip::HoldActive),
        ExecutionHoldState::Unreadable => {
            return AutoReviseDecision::Skip(AutoReviseSkip::HoldUnreadable)
        }
    }

    let mut change_reviews: Vec<&OwnerReview> = observed
        .reviews
        .iter()
        .filter(|r| r.state.eq_ignore_ascii_case("CHANGES_REQUESTED"))
        .collect();
    if change_reviews.is_empty() {
        return AutoReviseDecision::Skip(AutoReviseSkip::NotChangesRequested);
    }
    change_reviews.sort_by_key(|r| r.id);
    let review_ids: Vec<u64> = change_reviews
        .iter()
        .map(|r| r.id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    if let Err(reason) = check_revisable_pr(
        info,
        &profile.repository,
        &profile.branch,
        observed.pr_number,
    ) {
        return AutoReviseDecision::Skip(AutoReviseSkip::NotRevisable(NotRevisableSkip { reason }));
    }

    // Reject if the live PR head already moved past the reviewed head.
    if !info
        .head_ref_oid
        .eq_ignore_ascii_case(&observed.tracked_head)
    {
        return AutoReviseDecision::Skip(AutoReviseSkip::NotRevisable(NotRevisableSkip {
            reason: format!(
                "PR #{} head advanced past reviewed commit `{}`",
                observed.pr_number,
                &observed.tracked_head[..observed.tracked_head.len().min(12)]
            ),
        }));
    }

    if let Some(conflict) = conflicting_revision_owner(
        active_runs,
        None,
        &observed.target_id,
        &observed.pr_url,
        &info.head_ref_name,
    ) {
        return AutoReviseDecision::Skip(AutoReviseSkip::ConflictingRun(ConflictingRunSkip {
            run_id: conflict.id.clone(),
            identifier: conflict.identifier.clone(),
            stage: conflict.stage.clone(),
        }));
    }

    let normalized_pr_url = normalize_pr_url(&observed.pr_url);
    let batch_key = review_batch_key(&normalized_pr_url, &observed.tracked_head, &review_ids);

    if let Some(existing) = ledger.get(&normalized_pr_url) {
        if existing.handled_batches.iter().any(|k| k == &batch_key) {
            return AutoReviseDecision::Skip(AutoReviseSkip::AlreadyHandled);
        }
        let cap = profile.pr_advance.max_auto_revisions_per_pr;
        if existing.revisions_queued >= cap {
            return AutoReviseDecision::Skip(AutoReviseSkip::CapReached(CapReachedSkip {
                queued: existing.revisions_queued,
                cap,
            }));
        }
        let cooldown = profile.pr_advance.auto_revise_cooldown_secs as i64;
        let elapsed = now_unix.saturating_sub(existing.last_queued_at);
        if existing.last_queued_at > 0 && elapsed < cooldown {
            return AutoReviseDecision::Skip(AutoReviseSkip::Cooldown(CooldownSkip {
                remaining_secs: cooldown.saturating_sub(elapsed),
            }));
        }
    }

    let Some(instructions) = format_owner_review_instructions(
        observed.pr_number,
        &observed.pr_url,
        &observed.tracked_head,
        &change_reviews,
    ) else {
        return AutoReviseDecision::Skip(AutoReviseSkip::EmptyFeedback);
    };

    let run_uuid = deterministic_revise_uuid(&batch_key);
    let title = clip_chars(
        &format!("Revise PR #{}: {}", observed.pr_number, observed.title),
        MAX_TITLE_CHARS,
    );
    let identifier = if !observed.identifier.trim().is_empty() {
        observed.identifier.trim().to_owned()
    } else {
        format!("REV-{}", &run_uuid.to_string()[..8])
    };
    let task_spec = json!({
        "inputs": {
            "kind": PR_REVISE_TASK,
            "pr_number": observed.pr_number,
            "pr_url": observed.pr_url,
            "head_branch": info.head_ref_name,
            "queued_head": info.head_ref_oid,
            "auto_revise_batch_key": batch_key,
            "auto_revise_review_ids": review_ids,
            "source_run_id": observed.run_id,
        }
    })
    .to_string();

    AutoReviseDecision::Queue(Box::new(QueuedAutoRevisePlan {
        parent_run_id: observed.run_id.clone(),
        parent_attempt: observed.attempt,
        target_id: observed.target_id.clone(),
        identifier,
        repository: profile.repository.clone(),
        forge_authority: profile.trusted_forge_authority(),
        profile_hash: profile.digest(),
        pr_number: observed.pr_number,
        normalized_pr_url,
        head_branch: info.head_ref_name.clone(),
        tracked_head: observed.tracked_head.clone(),
        review_count: review_ids.len(),
        batch_key,
        run_uuid,
        title,
        instructions,
        task_spec,
        max_auto_revisions_per_pr: profile.pr_advance.max_auto_revisions_per_pr,
        auto_revise_cooldown_secs: profile.pr_advance.auto_revise_cooldown_secs,
    }))
}

impl QueuedAutoRevisePlan {
    /// Consumes this validated plan linearly and commits admission checks, parent Paseo
    /// binding lookup, run + provenance insertion, ledger accounting, and parent timeline
    /// event inside a single sole-writer SQLite transaction.
    pub(crate) async fn enqueue(
        self,
        db: &OrderUpWriteDb,
        now: OffsetDateTime,
    ) -> Result<AutoReviseAdmitOutcome> {
        let now_unix = now.unix_timestamp();
        let now_nanos = now.unix_timestamp_nanos();
        let run_id = self.run_uuid.to_string();
        let issue_id = synthetic_trackerless_issue_id(self.run_uuid);
        let fingerprint = trackerless_fingerprint(&self.target_id, &self.title, &self.instructions);
        let initial_summary = format!(
            "Auto-queued revision for owner CHANGES_REQUESTED on PR #{} ({}).",
            self.pr_number,
            &self.tracked_head[..self.tracked_head.len().min(12)]
        );
        let run_req = InsertRunRequest {
            run_id: Some(run_id),
            issue_id,
            identifier: self.identifier,
            title: self.title,
            instructions: self.instructions,
            fingerprint,
            target_id: self.target_id.clone(),
            profile_hash: self.profile_hash,
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(self.task_spec),
            feedback_parent: Some(self.parent_run_id.clone()),
            attach_kind: Some("refit".to_owned()),
            initial_stage: "queued".to_owned(),
            initial_summary,
        };
        let parent_run_id = self.parent_run_id.clone();
        let target_id = self.target_id.clone();
        let pr_number = self.pr_number;
        let head_branch = self.head_branch.clone();
        let review_count = self.review_count;

        let admit_req = AdmitAutoReviseRunRequest::try_new_at_nanos(
            AdmitAutoReviseRunInput {
                run_req,
                parent_run_id: self.parent_run_id,
                parent_attempt: self.parent_attempt,
                target_id: self.target_id,
                pr_number: self.pr_number,
                normalized_pr_url: self.normalized_pr_url,
                head_branch: self.head_branch,
                tracked_head: self.tracked_head,
                batch_key: self.batch_key,
                review_count: self.review_count,
                max_auto_revisions_per_pr: self.max_auto_revisions_per_pr,
                auto_revise_cooldown_secs: self.auto_revise_cooldown_secs,
                repository: self.repository,
                forge_authority: self.forge_authority,
                now_unix,
            },
            now_nanos,
        )?;
        let outcome = db.admit_auto_revise_run(admit_req).await?;

        match &outcome {
            AutoReviseAdmitOutcome::Queued(q) if q.newly_inserted => {
                tracing::info!(
                    parent_run_id = %parent_run_id,
                    revise_run_id = %q.run_id,
                    target_id = %target_id,
                    pr_number,
                    branch = %head_branch,
                    review_count,
                    "order-up pr-advance: auto-queued pr-revise for owner CHANGES_REQUESTED"
                );
            }
            AutoReviseAdmitOutcome::CapReached(cap) if cap.newly_notified => {
                tracing::info!(
                    run_id = %parent_run_id,
                    pr_number,
                    queued = cap.queued,
                    cap = cap.cap,
                    "order-up pr-advance: per-PR auto-revise cap reached"
                );
            }
            AutoReviseAdmitOutcome::HoldUnreadable(err) => {
                tracing::warn!(
                    run_id = %parent_run_id,
                    pr_number,
                    %err,
                    "order-up pr-advance: execution_hold unreadable inside admission transaction"
                );
            }
            AutoReviseAdmitOutcome::LedgerUnreadable(err) => {
                tracing::warn!(
                    run_id = %parent_run_id,
                    pr_number,
                    %err,
                    "order-up pr-advance: auto-revise ledger unreadable inside admission transaction"
                );
            }
            _ => {}
        }

        Ok(outcome)
    }
}

async fn read_execution_hold(db: &OrderUpWriteDb) -> ExecutionHoldState {
    match db.read_handle().read_execution_hold_strict().await {
        Ok(state) => state,
        Err(err) => {
            tracing::warn!(
                %err,
                "order-up pr-advance: execution_hold unreadable; skipping auto-revise fail-closed"
            );
            ExecutionHoldState::Unreadable
        }
    }
}

/// Evaluate and advance all observed owner `CHANGES_REQUESTED` reviews from one
/// `watch_open_prs` pass. Returns the number of new `pr-revise` runs enqueued.
pub(crate) async fn advance_owner_changes(
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    registry: &ProjectRegistry,
    observed_list: &[OwnerChangesObserved],
    now: OffsetDateTime,
) -> Result<usize> {
    if observed_list.is_empty() {
        return Ok(0);
    }

    let now_unix = now.unix_timestamp();
    let mut queued = 0usize;

    for observed in observed_list {
        let Some(profile) = registry.targets.get(&observed.target_id) else {
            continue;
        };
        if !profile.pr_advance.auto_revise_on_owner_changes {
            continue;
        }
        // Sample execution_hold per PR before touching GitHub; also re-checked atomically
        // inside `admit_auto_revise_run`.
        let hold = read_execution_hold(db).await;
        if hold != ExecutionHoldState::Clear {
            return Ok(queued);
        }

        let raw_ledger = match db.setting_value(PR_AUTO_REVISE_SETTING_KEY).await {
            Ok(val) => val,
            Err(err) => {
                tracing::warn!(
                    run_id = %observed.run_id,
                    pr_number = observed.pr_number,
                    %err,
                    "order-up pr-advance: failed to read auto-revise ledger; skipping fail-closed"
                );
                continue;
            }
        };
        let ledger = match AutoReviseLedger::try_parse(raw_ledger.as_ref()) {
            Ok(parsed) => parsed,
            Err(err) => {
                tracing::warn!(
                    run_id = %observed.run_id,
                    pr_number = observed.pr_number,
                    %err,
                    "order-up pr-advance: malformed auto-revise ledger; skipping fail-closed"
                );
                continue;
            }
        };

        let info = match github
            .inspect_pr_for_landing(&profile.repository, observed.pr_number)
            .await
        {
            Ok(info) => info,
            Err(err) => {
                tracing::warn!(
                    run_id = %observed.run_id,
                    pr_number = observed.pr_number,
                    %err,
                    "order-up pr-advance: failed to inspect PR for auto-revise"
                );
                continue;
            }
        };
        let active_runs = db.runs_in_stages(ACTIVE_STAGES).await?;

        // Build and linearly consume a Queue plan, or let `CapReached` flow through
        // `admit_auto_revise_run` only when needed; for `CapReached`, we still record
        // the cap notice atomically inside the sole-writer transaction.
        match evaluate_auto_revise(
            observed,
            profile,
            &info,
            &active_runs,
            &ledger,
            hold,
            now_unix,
        ) {
            AutoReviseDecision::Queue(plan) => match plan.enqueue(db, now).await {
                Ok(AutoReviseAdmitOutcome::Queued(q)) if q.newly_inserted => queued += 1,
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(
                        run_id = %observed.run_id,
                        pr_number = observed.pr_number,
                        %err,
                        "order-up pr-advance: failed to enqueue auto-revise run"
                    );
                }
            },
            AutoReviseDecision::Skip(AutoReviseSkip::CapReached(_)) => {
                // Re-run cap recording atomically through `admit_auto_revise_run` with a
                // fresh check against durable `runs` + open PR preservation so cap notices
                // are never lost or duplicated across restarts.
                let empty_ledger = AutoReviseLedger::default();
                if let AutoReviseDecision::Queue(plan) = evaluate_auto_revise(
                    observed,
                    profile,
                    &info,
                    &active_runs,
                    &empty_ledger,
                    hold,
                    now_unix,
                ) {
                    if let Err(err) = plan.enqueue(db, now).await {
                        tracing::warn!(
                            run_id = %observed.run_id,
                            pr_number = observed.pr_number,
                            %err,
                            "order-up pr-advance: failed to record cap-reached notice"
                        );
                    }
                }
            }
            AutoReviseDecision::Skip(reason) => {
                tracing::debug!(
                    run_id = %observed.run_id,
                    pr_number = observed.pr_number,
                    ?reason,
                    "order-up pr-advance: skipped auto-revise"
                );
            }
        }
    }

    Ok(queued)
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::github::{LandingChecksSummary, OwnerInlineComment, PullRequestState};
    use order_up_core::config::TargetProfile;
    use order_up_core::pr_advance::TargetPrAdvanceConfig;

    const HEAD_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const HEAD_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn sample_profile() -> TargetProfile {
        TargetProfile {
            name: "Demo".into(),
            project: "DEMO".into(),
            repository: "acme/demo".into(),
            branch: "main".into(),
            status_context: None,
            deployment: "Manual.".into(),
            manifest: None,
            signoff: false,
            merge_method: None,
            merge: Default::default(),
            allow_root_agents_md_edits: false,
            post_review_comment: false,
            auto_open_pr: true,
            policy_review: None,
            required_actions_checks: None,
            areas: Default::default(),
            dreams: Default::default(),
            nightly: Default::default(),
            pr_advance: TargetPrAdvanceConfig::default(),
            scorers: Default::default(),
            workflow_proposals: Default::default(),
            post_staging_revert: Default::default(),
            data_tier: Default::default(),
        }
    }

    fn sample_pr_info(head: &str) -> LandingPrInfo {
        LandingPrInfo {
            url: "https://github.com/acme/demo/pull/42".into(),
            number: 42,
            state: PullRequestState::Open,
            is_draft: false,
            is_cross_repository: Some(false),
            head_ref_name: "order-up/demo-42".into(),
            base_ref_name: "main".into(),
            head_ref_oid: head.into(),
            mergeable: "MERGEABLE".into(),
            merge_state_status: "CLEAN".into(),
            review_decision: order_up_adapters::github::LandingReviewDecision::NoneRequired,
            checks: LandingChecksSummary::default(),
            changed_files: None,
            additions: None,
            deletions: None,
            files: Vec::new(),
            files_truncated: false,
            all_commits_signed: Some(true),
            unresolved_review_threads: None,
            squash_commit_body: None,
        }
    }

    fn sample_observed(head: &str, review_id: u64) -> OwnerChangesObserved {
        OwnerChangesObserved {
            run_id: "parent-run-1".into(),
            attempt: 1,
            identifier: "DEMO-42".into(),
            target_id: "demo".into(),
            pr_number: 42,
            pr_url: "https://github.com/acme/demo/pull/42".into(),
            tracked_head: head.into(),
            title: "Fix widget".into(),
            reviews: vec![OwnerReview {
                id: review_id,
                body: "Please handle the empty-input edge case.".into(),
                submitted_at: "2026-12-29T12:00:00Z".into(),
                state: "CHANGES_REQUESTED".into(),
                comments: vec![OwnerInlineComment {
                    id: 9001,
                    body: "Return an explicit error when empty.".into(),
                    path: Some("src/lib.rs".into()),
                    line: Some(42),
                    side: Some("RIGHT".into()),
                    original_line: Some(42),
                }],
            }],
        }
    }

    #[tokio::test]
    async fn read_execution_hold_uses_core_strict_decoder_and_rejects_duplicate_keys() {
        let dir = tempfile::tempdir().unwrap();
        let (db, writer) = OrderUpWriteDb::open(&dir.path().join("hold.sqlite3"), 16, None)
            .await
            .unwrap();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

        assert_eq!(read_execution_hold(&db).await, ExecutionHoldState::Clear);

        for (sql, expected, label) in [
            (
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', '{\"enabled\":false}')",
                ExecutionHoldState::Clear,
                "disabled hold",
            ),
            (
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', '{\"enabled\":true,\"reason\":\"maintenance\"}')",
                ExecutionHoldState::Active,
                "active hold",
            ),
            (
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', '{}')",
                ExecutionHoldState::Unreadable,
                "missing enabled key",
            ),
            (
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', '{\"enabled\":\"true\"}')",
                ExecutionHoldState::Unreadable,
                "wrong enabled type",
            ),
            (
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', '{\"enabled\":true,\"enabled\":false}')",
                ExecutionHoldState::Unreadable,
                "duplicate JSON key",
            ),
            (
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', '{corrupt')",
                ExecutionHoldState::Unreadable,
                "invalid JSON syntax",
            ),
            (
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('execution_hold', X'deadbeef')",
                ExecutionHoldState::Unreadable,
                "non-text blob value",
            ),
            (
                "DELETE FROM settings WHERE key = 'execution_hold'",
                ExecutionHoldState::Clear,
                "cleared hold",
            ),
        ] {
            db.exec_raw_sql_for_test(sql.to_owned()).await.unwrap();
            assert_eq!(read_execution_hold(&db).await, expected, "{label}");
        }

        shutdown.cancel();
        writer_handle.await.unwrap().unwrap();
    }

    #[test]
    fn evaluate_queues_valid_owner_changes_and_includes_inline_feedback() {
        let profile = sample_profile();
        let observed = sample_observed(HEAD_A, 101);
        let info = sample_pr_info(HEAD_A);
        let ledger = AutoReviseLedger::default();

        let AutoReviseDecision::Queue(plan) = evaluate_auto_revise(
            &observed,
            &profile,
            &info,
            &[],
            &ledger,
            ExecutionHoldState::Clear,
            10_000,
        ) else {
            panic!("expected Queue decision");
        };
        assert_eq!(plan.pr_number, 42);
        assert_eq!(plan.head_branch, "order-up/demo-42");
        assert_eq!(plan.tracked_head, HEAD_A);
        assert!(plan.instructions.contains("empty-input edge case"));
        assert!(plan.instructions.contains("`src/lib.rs:42`"));
        let parsed: serde_json::Value = serde_json::from_str(&plan.task_spec).unwrap();
        assert_eq!(parsed["inputs"]["kind"], PR_REVISE_TASK);
        assert_eq!(parsed["inputs"]["queued_head"], HEAD_A);
        assert_eq!(parsed["inputs"]["source_run_id"], "parent-run-1");
    }

    #[test]
    fn evaluate_fails_closed_on_hold_disabled_fork_empty_feedback_and_head_drift() {
        let mut profile = sample_profile();
        let observed = sample_observed(HEAD_A, 101);
        let info = sample_pr_info(HEAD_A);
        let ledger = AutoReviseLedger::default();

        assert_eq!(
            evaluate_auto_revise(
                &observed,
                &profile,
                &info,
                &[],
                &ledger,
                ExecutionHoldState::Active,
                10_000,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::HoldActive)
        );
        assert_eq!(
            evaluate_auto_revise(
                &observed,
                &profile,
                &info,
                &[],
                &ledger,
                ExecutionHoldState::Unreadable,
                10_000,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::HoldUnreadable)
        );

        profile.pr_advance.auto_revise_on_owner_changes = false;
        assert_eq!(
            evaluate_auto_revise(
                &observed,
                &profile,
                &info,
                &[],
                &ledger,
                ExecutionHoldState::Clear,
                10_000,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::Disabled)
        );
        profile.pr_advance.auto_revise_on_owner_changes = true;

        // Fork PR is rejected by check_revisable_pr.
        let mut fork_info = sample_pr_info(HEAD_A);
        fork_info.is_cross_repository = Some(true);
        assert!(matches!(
            evaluate_auto_revise(
                &observed,
                &profile,
                &fork_info,
                &[],
                &ledger,
                ExecutionHoldState::Clear,
                10_000,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::NotRevisable(_))
        ));

        // Live head moved past reviewed head -> skip.
        assert!(matches!(
            evaluate_auto_revise(
                &observed,
                &profile,
                &sample_pr_info(HEAD_B),
                &[],
                &ledger,
                ExecutionHoldState::Clear,
                10_000,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::NotRevisable(_))
        ));

        // Empty body + no comments -> skip rather than launching a blank coder.
        let mut empty = sample_observed(HEAD_A, 102);
        empty.reviews[0].body.clear();
        empty.reviews[0].comments.clear();
        assert_eq!(
            evaluate_auto_revise(
                &empty,
                &profile,
                &info,
                &[],
                &ledger,
                ExecutionHoldState::Clear,
                10_000,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::EmptyFeedback)
        );
    }

    #[test]
    fn evaluate_enforces_dedup_cooldown_and_per_pr_cap() {
        let profile = sample_profile();
        let observed1 = sample_observed(HEAD_A, 101);
        let info_a = sample_pr_info(HEAD_A);
        let mut ledger = AutoReviseLedger::default();
        let open_set = BTreeSet::from([normalize_pr_url(&observed1.pr_url)]);

        let AutoReviseDecision::Queue(plan1) = evaluate_auto_revise(
            &observed1,
            &profile,
            &info_a,
            &[],
            &ledger,
            ExecutionHoldState::Clear,
            10_000,
        ) else {
            panic!("first batch should queue");
        };
        ledger.record_queued(
            plan1.normalized_pr_url.clone(),
            plan1.batch_key.clone(),
            plan1.run_uuid.to_string(),
            10_000,
            &open_set,
        );

        // Same review batch -> AlreadyHandled.
        assert_eq!(
            evaluate_auto_revise(
                &observed1,
                &profile,
                &info_a,
                &[],
                &ledger,
                ExecutionHoldState::Clear,
                10_500,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::AlreadyHandled)
        );

        // New head + new review within 300s cooldown -> Cooldown.
        let observed2 = sample_observed(HEAD_B, 202);
        let info_b = sample_pr_info(HEAD_B);
        assert_eq!(
            evaluate_auto_revise(
                &observed2,
                &profile,
                &info_b,
                &[],
                &ledger,
                ExecutionHoldState::Clear,
                10_100,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::Cooldown(CooldownSkip {
                remaining_secs: 200
            }))
        );

        // After cooldown -> second revision queues.
        let AutoReviseDecision::Queue(plan2) = evaluate_auto_revise(
            &observed2,
            &profile,
            &info_b,
            &[],
            &ledger,
            ExecutionHoldState::Clear,
            10_400,
        ) else {
            panic!("second batch after cooldown should queue");
        };
        ledger.record_queued(
            plan2.normalized_pr_url.clone(),
            plan2.batch_key.clone(),
            plan2.run_uuid.to_string(),
            10_400,
            &open_set,
        );

        // Third distinct batch hits default cap = 2 -> CapReached.
        let observed3 = sample_observed(HEAD_B, 303);
        assert_eq!(
            evaluate_auto_revise(
                &observed3,
                &profile,
                &info_b,
                &[],
                &ledger,
                ExecutionHoldState::Clear,
                11_000,
            ),
            AutoReviseDecision::Skip(AutoReviseSkip::CapReached(CapReachedSkip {
                queued: 2,
                cap: 2,
            }))
        );
    }
}
