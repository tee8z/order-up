//! The only production issuer of landing admission. Both strategies pass the
//! live PR and named check gates before their respective policy checks.
use super::*;

#[derive(Debug)]
enum ForgePolicy {
    Verified,
    ManualModeExempt,
}

#[derive(Debug)]
enum Route {
    Forge(ForgePolicy),
    FastForward,
}

/// Single-use authorization for one queue entry, head and landing strategy.
/// Its fields and constructor are private to the validators in this module.
#[derive(Debug)]
pub struct Admission {
    entry_id: i64,
    repository: String,
    pr_number: u64,
    branch: String,
    head: String,
    route: Route,
    external_feedback: external_feedback::ExternalFeedbackClearance,
}

impl Admission {
    fn new(
        entry: &LandQueueEntry,
        head: String,
        route: Route,
        external_feedback: external_feedback::ExternalFeedbackClearance,
    ) -> Self {
        Self {
            entry_id: entry.id,
            repository: entry.repository.clone(),
            pr_number: entry.pr_number,
            branch: entry.base_branch.clone(),
            head,
            route,
            external_feedback,
        }
    }

    pub(super) fn external_feedback_snapshot_digest(&self) -> &str {
        self.external_feedback.snapshot_digest()
    }

    pub(super) fn permits(
        self,
        entry_id: i64,
        repository: &str,
        pr_number: u64,
        branch: &str,
        head: &str,
        base: &typestate::BaseAndPolicyProof,
    ) -> bool {
        use typestate::BaseAndPolicyProof::{
            BatchReceipt, FastForwardProof, SingleEntryLiveBranch,
        };
        self.entry_id == entry_id
            && self.repository == repository
            && self.pr_number == pr_number
            && self.branch == branch
            && self.head == head
            && self.external_feedback.permits(repository, pr_number, head)
            && matches!(
                (self.route, base),
                (
                    Route::Forge(ForgePolicy::Verified | ForgePolicy::ManualModeExempt),
                    BatchReceipt { .. } | SingleEntryLiveBranch { .. }
                ) | (Route::FastForward, FastForwardProof { .. })
            )
    }

    #[cfg(test)]
    pub(super) fn fixture() -> Self {
        Self {
            entry_id: 7,
            repository: "owner/repo".into(),
            pr_number: 42,
            branch: "main".into(),
            head: "rebased-sha".into(),
            route: Route::Forge(ForgePolicy::Verified),
            external_feedback: external_feedback::ExternalFeedbackClearance::fixture(),
        }
    }
}

/// Carry named checks through the final remote refresh, even when the
/// fast-forward path needs to rebuild or reconcile an earlier push.
pub(super) struct FastForwardChecks<'a> {
    profile: &'a TargetProfile,
    entry: &'a LandQueueEntry,
    expected_head: &'a str,
    base_and_policy: &'a typestate::BaseAndPolicyProof,
    cancel: &'a CancellationToken,
}

impl<'a> FastForwardChecks<'a> {
    pub(super) fn candidate(&self) -> (&'a TargetProfile, &'a LandQueueEntry, &'a str) {
        (self.profile, self.entry, self.expected_head)
    }

    pub(super) async fn authorize(
        self,
        deps: &LandQueueDeps,
        fresh: &ReadyPrEvidence,
        live_info: &order_up_adapters::github::LandingPrInfo,
    ) -> Result<std::result::Result<Admission, AdvanceOutcome>> {
        anyhow::ensure!(
            fresh.head_ref_oid == self.expected_head && fresh.base_ref_name == self.profile.branch,
            "Fast-forward candidate changed after required checks"
        );
        fast_forward::authorize(deps, self.profile, self.entry).await?;
        let clearance = match external_feedback::evaluate_for_merge_admission(
            deps,
            self.profile,
            self.entry,
            self.expected_head,
            live_info,
            self.base_and_policy,
            self.cancel,
        )
        .await?
        {
            external_feedback::ExternalFeedbackGateOutcome::Cleared(clearance) => clearance,
            external_feedback::ExternalFeedbackGateOutcome::WaitingPending => {
                return Ok(Err(AdvanceOutcome::Waiting))
            }
            external_feedback::ExternalFeedbackGateOutcome::Settled(outcome) => {
                return Ok(Err(outcome))
            }
        };
        Ok(Ok(Admission::new(
            self.entry,
            fresh.head_ref_oid.clone(),
            Route::FastForward,
            clearance,
        )))
    }
}

/// A definitive skill refusal must clear the entry and its proofs even
/// when discovered by the last fast-forward refresh.
pub(super) async fn settle_skill_admission(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    verified_head: &str,
    skill: SkillAdmissionOutcome,
) -> Option<AdvanceOutcome> {
    match skill {
        SkillAdmissionOutcome::Valid => None,
        SkillAdmissionOutcome::RequeueForBaseDrift {
            verified_base,
            live_base,
        } => {
            let err = anyhow::Error::new(AdapterError::conflict(
                Some(409),
                format!(
                    "Base branch was modified from `{}` to `{}` while waiting for checks.",
                    short(&verified_base),
                    short(&live_base),
                ),
            ));
            Some(handle_merge_refusal(deps, profile, entry, verified_head, err).await)
        }
        SkillAdmissionOutcome::Refuse(reason) => {
            dequeue_entry(
                deps,
                entry,
                FailureKind::Other,
                reason.clone(),
                Vec::new(),
                true,
            )
            .await;
            merge_recovery::emit_event(&deps.db, entry, "policy_stopped", reason, true).await;
            Some(AdvanceOutcome::Dequeued)
        }
    }
}

pub(super) async fn advance_waiting_checks(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    cancel: &CancellationToken,
) -> Result<AdvanceOutcome> {
    let expected_head = entry.rebased_head.as_deref().unwrap_or(&entry.queued_head);
    // A refused merge backs off durably, so a restart or a fast tick cannot hammer GitHub.
    if let Ok(recovery) = merge_recovery::load(deps, entry.id).await {
        if recovery.next_at > deps.db.now().unix_timestamp() {
            return Ok(AdvanceOutcome::Waiting);
        }
    }
    let info = deps
        .github
        .inspect_pr_for_landing(&entry.repository, entry.pr_number)
        .await?;
    // Side effect only: durable observed-CI timing. It cannot change the
    // decisions below and swallows every failure. The report is fetched once
    // here and handed to the named-gate check below, so recording adds no
    // second `commit_checks` request to a poll that already makes one.
    let mut checks_report = None;
    if info.state == PullRequestState::Open && info.head_ref_oid == expected_head {
        let fetched_at = std::time::Instant::now();
        match deps
            .github
            .commit_checks(&entry.repository, expected_head)
            .await
        {
            Ok(report) => {
                let required = deps
                    .config
                    .required_actions_checks(profile)
                    .map(|r| r.checks)
                    .unwrap_or_default();
                crate::observed_ci::record_waiting_pr(
                    &deps.db,
                    &entry.repository,
                    entry.pr_number,
                    expected_head,
                    &report,
                    &required,
                )
                .await;
                checks_report = Some(Ok((report, fetched_at)));
            }
            Err(error) => {
                tracing::warn!(
                    repo = entry.repository,
                    pr = entry.pr_number,
                    error = %error,
                    "order-up observed CI: checks fetch failed, timing history has a gap"
                );
                // Never replace malformed evidence with a green read in the
                // same poll. Other fetch errors still allow the gate to retry.
                // With no named gate this remains strictly observational.
                if matches!(error, AdapterError::Malformed { .. }) {
                    checks_report = Some(Err(error));
                }
            }
        }
    }
    let mut live_info = info;
    let mut ready_evidence =
        match validate_waiting_pr_info(deps, profile, entry, expected_head, &live_info).await? {
            WaitingPrStatus::Settled(outcome) => return Ok(outcome),
            WaitingPrStatus::AmbiguousReviewDecision => return Ok(AdvanceOutcome::Waiting),
            WaitingPrStatus::PendingChecks => {
                clear_exec_error_count(deps, entry.id).await;
                // Revalidate batch receipt even while required checks are pending so a stale
                // candidate whose base or policy already drifted requeues immediately rather
                // than blocking subsequent PRs behind pending checks.
                if let WaitingReceiptCheck::Requeue {
                    batch_id: drifted_batch_id,
                } = revalidate_batch_waiting_receipt(deps, profile, entry).await?
                {
                    return requeue_drifted_waiting_batch_entry(
                        deps,
                        entry,
                        expected_head,
                        drifted_batch_id,
                    )
                    .await;
                }
                return Ok(AdvanceOutcome::Waiting);
            }
            WaitingPrStatus::ReadyToMerge(evidence) => evidence,
        };

    // Revalidate persisted batch base tree + policy hash right before merging so a
    // `WaitingChecks` PR can never merge against a base or policy that drifted while waiting.
    let (verified_head, base_and_policy) =
        match revalidate_batch_waiting_receipt(deps, profile, entry).await? {
            WaitingReceiptCheck::NotBatch => (
                expected_head.to_owned(),
                typestate::BaseAndPolicyProof::SingleEntryLiveBranch {
                    base_branch: ready_evidence.base_ref_name.clone(),
                },
            ),
            WaitingReceiptCheck::Valid {
                verified_head: receipt_head,
                proof: batch_proof,
            } => {
                // Re-check live PR metadata after git fetch / policy evaluation so a retarget,
                // draft toggle, close, or new push during revalidation is caught before merging.
                let fresh = deps
                    .github
                    .inspect_pr_for_landing(&entry.repository, entry.pr_number)
                    .await?;
                live_info = fresh;
                match validate_waiting_pr_info(deps, profile, entry, expected_head, &live_info)
                    .await?
                {
                    WaitingPrStatus::Settled(outcome) => return Ok(outcome),
                    WaitingPrStatus::AmbiguousReviewDecision => return Ok(AdvanceOutcome::Waiting),
                    WaitingPrStatus::PendingChecks => {
                        clear_exec_error_count(deps, entry.id).await;
                        return Ok(AdvanceOutcome::Waiting);
                    }
                    WaitingPrStatus::ReadyToMerge(fresh_evidence) => {
                        ready_evidence = fresh_evidence;
                    }
                }
                (receipt_head, batch_proof)
            }
            WaitingReceiptCheck::Requeue {
                batch_id: drifted_batch_id,
            } => {
                return requeue_drifted_waiting_batch_entry(
                    deps,
                    entry,
                    expected_head,
                    drifted_batch_id,
                )
                .await;
            }
        };

    // A waiting entry may predate the named gate or a newer Actions rerun.
    if let Some(required) = deps.config.required_actions_checks(profile) {
        // Reuse the report the recorder fetched for this exact head, but only
        // while it is still fresh. Everything between that fetch and here --
        // receipt revalidation with its git fetch, policy evaluation, a second
        // PR inspection -- can take long enough for a required job to fail, to
        // be re-run, or to appear where the report says it is missing. Acting
        // on the stale answer could dequeue a PR with CHECKS_FAILED that would
        // have passed, which branch protection does not catch. A slow poll pays
        // for a second request; a fast one, the common case, still makes one.
        let report = match checks_report.transpose()? {
            Some((report, fetched_at)) if fetched_at.elapsed() <= MAX_SHARED_REPORT_AGE => report,
            _ => {
                deps.github
                    .commit_checks(&entry.repository, expected_head)
                    .await?
            }
        };
        let gate = report.required_actions_gate(expected_head, &required);
        if (!report.pending.is_empty() || !gate.pending.is_empty())
            && report.failed.is_empty()
            && gate.failed.is_empty()
        {
            clear_exec_error_count(deps, entry.id).await;
            return Ok(AdvanceOutcome::Waiting);
        }
        let mut failed: Vec<_> = report.failed.into_iter().map(|f| f.name).collect();
        for (name, _) in &gate.failed {
            if !failed.contains(name) {
                failed.push(name.clone());
            }
        }
        for name in &gate.missing {
            if !failed.contains(name) {
                failed.push(name.clone());
            }
        }
        if !failed.is_empty() {
            let expected = required.checks.join(", ");
            dequeue_entry(
                deps,
                entry,
                FailureKind::ChecksFailed,
                format!("CHECKS_FAILED: expected passing checks including Actions jobs [{expected}] on {expected_head}."),
                failed,
                true,
            )
            .await;
            return Ok(AdvanceOutcome::Dequeued);
        }
    }

    // Revalidate any persisted `skill-consolidate` verification binding immediately
    // before merge admission (covering BOTH `FastForward` and `Squash`/`Merge` in
    // `Manual` and `Auto` modes) so cancellation, supersession, base drift, or
    // head/PR drift during `WaitingChecks` can never land a stale or invalid skill PR.
    let skill = revalidate_skill_consolidate_for_merge_admission(
        deps,
        profile,
        entry,
        &verified_head,
        &live_info,
    )
    .await?;
    if let Some(outcome) = settle_skill_admission(deps, profile, entry, &verified_head, skill).await
    {
        return Ok(outcome);
    }

    if profile.merge.land == LandStrategy::FastForward {
        let checks = FastForwardChecks {
            profile,
            entry,
            expected_head,
            base_and_policy: &base_and_policy,
            cancel,
        };
        return match fast_forward::land(deps, checks).await {
            Ok(outcome) => Ok(outcome),
            Err(error) => Ok(fast_forward::stop(deps, entry, error).await),
        };
    }
    let policy = if profile.merge.mode != MergeMode::Manual
        || profile.merge.active_auto_bounds().is_some()
    {
        if let Err(err) = crate::controller::verify_land_policy_for_merge(
            &deps.config,
            &deps.db,
            deps.github.as_ref(),
            &deps.git,
            profile,
            entry,
            &live_info,
        )
        .await
        {
            let transient = err.chain().any(|cause| {
                matches!(
                    cause.downcast_ref::<AdapterError>(),
                    Some(AdapterError::Unavailable { .. } | AdapterError::Timeout { .. })
                )
            });
            if transient {
                return Ok(handle_merge_refusal(deps, profile, entry, expected_head, err).await);
            }
            let reason = err.to_string();
            dequeue_entry(
                deps,
                entry,
                FailureKind::Other,
                reason.clone(),
                Vec::new(),
                false,
            )
            .await;
            merge_recovery::emit_event(&deps.db, entry, "policy_stopped", reason, true).await;
            return Ok(AdvanceOutcome::Dequeued);
        }
        ForgePolicy::Verified
    } else {
        ForgePolicy::ManualModeExempt
    };

    // A pending or negative review cannot authorize evaluation, even in
    // manual mode where the forge would also refuse the eventual merge.
    if !live_info.review_decision.permits_fast_forward() {
        return Ok(AdvanceOutcome::Waiting);
    }
    let external_feedback_clearance = match external_feedback::evaluate_for_merge_admission(
        deps,
        profile,
        entry,
        expected_head,
        &live_info,
        &base_and_policy,
        cancel,
    )
    .await?
    {
        external_feedback::ExternalFeedbackGateOutcome::Cleared(clearance) => clearance,
        external_feedback::ExternalFeedbackGateOutcome::WaitingPending => {
            return Ok(AdvanceOutcome::Waiting);
        }
        external_feedback::ExternalFeedbackGateOutcome::Settled(outcome) => {
            return Ok(outcome);
        }
    };

    let proof = typestate::VerificationBindingProof {
        verified_head,
        base_and_policy,
        admission: Admission::new(
            entry,
            ready_evidence.head_ref_oid.clone(),
            Route::Forge(policy),
            external_feedback_clearance,
        ),
    };
    land_on_forge(deps, profile, entry, ready_evidence, &live_info, proof).await
}
