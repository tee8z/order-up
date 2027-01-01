//! Fast-forward PRs use the same serialized queue, cancellation, head leases
//! and required-check polling as forge merges. The push must use the actual
//! verified commit, so a tree-only batch or speculative receipt cannot qualify.
use super::*;
use crate::git_queue::{self, Candidate, RefMismatch};
use anyhow::{bail, ensure, Context};

fn proof_key(id: i64) -> String {
    format!("land_fast_forward:{id}")
}

async fn transition(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    state: LandQueueState,
    head: Option<&str>,
    reason: &str,
) -> Result<bool> {
    Ok(deps
        .db
        .update_land_queue_state(UpdateLandQueueStateRequest {
            id: entry.id,
            state,
            rebased_head: head.map(String::from),
            patch_id: None,
            reason: Some(reason.into()),
            failing_checks: Some(Vec::new()),
            batch_id: Some(None),
            failure_card: None,
        })
        .await?)
}

async fn transition_if_head(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    state: LandQueueState,
    head: Option<&str>,
    reason: &str,
    expected_effective_head: &str,
) -> Result<LandQueueHeadGuardOutcome> {
    Ok(deps
        .db
        .update_land_queue_state_if_effective_head(
            UpdateLandQueueStateRequest {
                id: entry.id,
                state,
                rebased_head: head.map(String::from),
                patch_id: None,
                reason: Some(reason.into()),
                failing_checks: Some(Vec::new()),
                batch_id: Some(None),
                failure_card: None,
            },
            expected_effective_head.to_owned(),
        )
        .await?)
}

async fn recheck(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    expected_head: &str,
) -> Result<AdvanceOutcome> {
    match transition_if_head(
        deps,
        entry,
        LandQueueState::Queued,
        None,
        "Target moved. Rebuilding and re-verifying the fast-forward candidate.",
        expected_head,
    )
    .await?
    {
        LandQueueHeadGuardOutcome::Updated => {
            clear_skill_verification_binding(deps, entry.id).await;
            Ok(AdvanceOutcome::Requeued)
        }
        LandQueueHeadGuardOutcome::NotActive => {
            clear_skill_verification_binding(deps, entry.id).await;
            Ok(AdvanceOutcome::Cancelled)
        }
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            clear_skill_verification_binding(deps, entry.id).await;
            let _ = deps.db.delete_setting(proof_key(entry.id)).await;
            Err(effective_head_drift_refusal(
                "before fast-forward recheck",
                &actual_effective_head,
                expected_head,
            ))
        }
    }
}

pub(super) async fn stop(
    deps: &LandQueueDeps,
    entry: &LandQueueEntry,
    error: anyhow::Error,
) -> AdvanceOutcome {
    let scrubbed = scrub_secrets(&format!("{error:#}"));
    let reason = if classify_land_exec_error(&error, &CancellationToken::new())
        == LandExecErrorClass::PolicyRefusal
    {
        format!("POLICY_REFUSAL: {scrubbed}")
    } else {
        format!("Fast-forward needs owner attention: {scrubbed}")
    };
    dequeue_entry(deps, entry, FailureKind::Other, reason, Vec::new(), false).await;
    AdvanceOutcome::Dequeued
}

pub(super) async fn authorize(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
) -> Result<()> {
    ensure!(
        profile.repository.eq_ignore_ascii_case(&entry.repository)
            && entry.base_branch == profile.branch
            && entry.branch != profile.branch,
        "Repository or target changed"
    );
    crate::controller::verify_land_policy(&deps.db, profile, entry).await?;
    ensure_live_land_target(deps, profile, entry).await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    entry: &LandQueueEntry,
    repo: &Path,
    remote: &str,
    base: &str,
    source: &str,
    cancel: CancellationToken,
) -> Result<AdvanceOutcome> {
    authorize(deps, profile, entry).await?;
    let verified_by = git_queue::verified_by_trailer_for_land_entry(&deps.db, entry, source).await;
    let head = git_queue::squash(
        deps,
        profile,
        repo,
        remote,
        base,
        source,
        Some(&verified_by),
    )
    .await?;
    match transition_if_head(
        deps,
        entry,
        LandQueueState::Verifying,
        None,
        "Verifying the signed fast-forward candidate.",
        source,
    )
    .await?
    {
        LandQueueHeadGuardOutcome::Updated => {}
        LandQueueHeadGuardOutcome::NotActive => return Ok(AdvanceOutcome::Cancelled),
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            return Err(effective_head_drift_refusal(
                "before fast-forward verification",
                &actual_effective_head,
                source,
            ));
        }
    }
    let candidate = Candidate {
        deps,
        profile,
        repo,
        remote,
        base,
        source,
        head: &head,
    };
    if deps.config.runtime == RuntimeMode::Remote {
        candidate.verify().await?;
    } else {
        match verify_land_commit(
            deps,
            profile,
            entry,
            &[entry.id],
            CancelWatchMode::AllTerminal,
            repo,
            base,
            &head,
            None,
            cancel.clone(),
        )
        .await?
        {
            LandVerifyResult::Cancelled => return Ok(AdvanceOutcome::Cancelled),
            LandVerifyResult::Failed { stage, tail, .. } => {
                bail!("Verification failed at {stage}: {tail}")
            }
            LandVerifyResult::Passed { .. } => {}
        }
    }
    if cancel.is_cancelled() {
        return Ok(AdvanceOutcome::Cancelled);
    }
    let fresh = deps
        .github
        .inspect_pr_for_landing(&entry.repository, entry.pr_number)
        .await?;
    ensure!(
        !fresh.review_decision.is_invalid(),
        "PR review decision is ambiguous during verification"
    );
    ensure!(
        fresh.state == PullRequestState::Open
            && !fresh.is_draft
            && fresh.is_cross_repository == Some(false)
            && fresh.head_ref_oid == source
            && fresh.head_ref_name == entry.branch
            && fresh.base_ref_name == profile.branch,
        "PR changed during verification"
    );
    authorize(deps, profile, entry).await?;
    match transition_if_head(
        deps,
        entry,
        LandQueueState::Verifying,
        None,
        "Publishing the verified candidate to the PR branch.",
        source,
    )
    .await?
    {
        LandQueueHeadGuardOutcome::Updated => {}
        LandQueueHeadGuardOutcome::NotActive => {
            clear_skill_verification_binding(deps, entry.id).await;
            return Ok(AdvanceOutcome::Cancelled);
        }
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            clear_skill_verification_binding(deps, entry.id).await;
            return Err(effective_head_drift_refusal(
                "before fast-forward publication",
                &actual_effective_head,
                source,
            ));
        }
    }
    match deps
        .db
        .set_setting_if_land_queue_effective_head(
            entry.id,
            source.to_owned(),
            proof_key(entry.id),
            json!({
                "base": base, "head": head, "profile": profile.digest()
            }),
        )
        .await?
    {
        LandQueueHeadGuardOutcome::Updated => {}
        LandQueueHeadGuardOutcome::NotActive => {
            clear_skill_verification_binding(deps, entry.id).await;
            return Ok(AdvanceOutcome::Cancelled);
        }
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            clear_skill_verification_binding(deps, entry.id).await;
            return Err(effective_head_drift_refusal(
                "before fast-forward proof persistence",
                &actual_effective_head,
                source,
            ));
        }
    }
    store_pending_push_head(deps, entry.id, &head).await?;
    record_controller_head(deps, entry.id, source).await?;
    candidate
        .push_head(&entry.base_branch, &entry.branch)
        .await?;
    match transition_if_head(
        deps,
        entry,
        LandQueueState::WaitingChecks,
        Some(&head),
        "Verified fast-forward candidate published. Waiting for GitHub checks.",
        source,
    )
    .await?
    {
        LandQueueHeadGuardOutcome::Updated => {}
        LandQueueHeadGuardOutcome::NotActive => {
            clear_pending_push_head(deps, entry.id).await;
            clear_skill_verification_binding(deps, entry.id).await;
            let _ = deps.db.delete_setting(proof_key(entry.id)).await;
            return Ok(AdvanceOutcome::Cancelled);
        }
        LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
            actual_effective_head,
        } => {
            clear_pending_push_head(deps, entry.id).await;
            clear_skill_verification_binding(deps, entry.id).await;
            let _ = deps.db.delete_setting(proof_key(entry.id)).await;
            return Err(effective_head_drift_refusal(
                "during fast-forward publication",
                &actual_effective_head,
                source,
            ));
        }
    }
    clear_pending_push_head(deps, entry.id).await;
    if let Some(context) = profile.effective_status_context() {
        if deps.config.runtime == RuntimeMode::Local || deps.config.github_write_enabled {
            deps.github
                .set_commit_status(
                    &profile.repository,
                    &head,
                    "success",
                    context,
                    "Configured builder checks passed (land queue)",
                )
                .await?;
        }
    }
    // Poll on a later tick so GitHub can observe the head update.
    Ok(AdvanceOutcome::Waiting)
}

pub(super) async fn land(
    deps: &LandQueueDeps,
    checks: admission::FastForwardChecks<'_>,
) -> Result<AdvanceOutcome> {
    let (profile, entry, head) = checks.candidate();
    let proof = deps
        .db
        .setting_value(&proof_key(entry.id))
        .await?
        .context("Missing fast-forward verification")?;
    ensure!(
        proof["head"] == head && proof["profile"] == profile.digest(),
        "Fast-forward verification changed"
    );
    let base = proof["base"].as_str().context("Missing verified base")?;
    let remote = deps
        .config
        .repositories
        .get(&entry.target_id)
        .cloned()
        .unwrap_or_else(|| profile.git_remote());
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("candidate");
    deps.git
        .prepare_checkout(
            &deps.config.state,
            &entry.target_id,
            &profile.repository,
            &profile.branch,
            &remote,
            &repo,
        )
        .await?;
    let live = deps.git.rev_parse(&repo, "HEAD").await?;
    if live != base && live != head {
        return recheck(deps, entry, head).await;
    }
    if live != head {
        let current = deps.git.fetch_branch(&repo, &remote, &entry.branch).await?;
        ensure!(current == head, "PR branch moved after verification");
        let fresh = deps
            .github
            .inspect_pr_for_landing(&entry.repository, entry.pr_number)
            .await?;
        ensure!(
            fresh.is_cross_repository == Some(false),
            "Fast-forward requires a PR branch in the target repository"
        );
        // A direct Git push has no forge merge call to enforce required reviews
        // and checks. Empty contexts can also mean checks have yet to start.
        // Check readiness after base drift so BEHIND can still trigger a rebuild.
        let ready = fresh.mergeable == "MERGEABLE"
            && fresh.merge_state_status == "CLEAN"
            && fresh.review_decision.permits_fast_forward();
        let ready_evidence =
            match validate_waiting_pr_info(deps, profile, entry, head, &fresh).await? {
                WaitingPrStatus::Settled(outcome) => return Ok(outcome),
                WaitingPrStatus::AmbiguousReviewDecision | WaitingPrStatus::PendingChecks => {
                    return Ok(AdvanceOutcome::Waiting);
                }
                WaitingPrStatus::ReadyToMerge(_) if !ready => return Ok(AdvanceOutcome::Waiting),
                WaitingPrStatus::ReadyToMerge(evidence) => evidence,
            };
        let admission = match checks.authorize(deps, &ready_evidence, &fresh).await? {
            Ok(admission) => admission,
            Err(outcome) => return Ok(outcome),
        };
        let verified_proof_head = proof["head"]
            .as_str()
            .context("Missing verified fast-forward head")?;
        let verified_profile_digest = proof["profile"]
            .as_str()
            .context("Missing verified fast-forward profile digest")?;
        let patch_binding = match entry.patch_id.as_deref().filter(|s| !s.is_empty()) {
            Some(_) if head != entry.queued_head => {
                let computed_patch = deps.git.patch_id(&repo, base, head).await?;
                typestate::ReviewedPatchBinding::Verified {
                    patch_id: computed_patch,
                }
            }
            Some(_) => typestate::ReviewedPatchBinding::UnrebasedHead,
            None => typestate::ReviewedPatchBinding::NotRecorded,
        };
        let verified_candidate = typestate::PendingCandidate::from_entry(entry, &profile.branch)
            .bind_rebased(typestate::RebasedHeadProof {
                live_head: ready_evidence.head_ref_oid,
                base_branch: ready_evidence.base_ref_name,
                patch_binding,
            })
            .and_then(|rebased| {
                rebased.bind_verification(typestate::VerificationBindingProof {
                    verified_head: verified_proof_head.to_owned(),
                    base_and_policy: typestate::BaseAndPolicyProof::FastForwardProof {
                        verified_base_sha: base.to_owned(),
                        live_base_sha: live.clone(),
                        verified_profile_digest: verified_profile_digest.to_owned(),
                        live_profile_digest: profile.digest(),
                    },
                    admission,
                })
            })
            .map_err(|err| anyhow::anyhow!("fast-forward typestate violation: {err}"))?;
        let candidate = Candidate {
            deps,
            profile,
            repo: &repo,
            remote: &remote,
            base,
            source: head,
            head,
        }
        .prepare_base_push()
        .await?;
        let transition = match external_feedback::begin_merge(
            deps,
            profile,
            entry,
            head,
            &verified_candidate,
            &fresh,
        )
        .await?
        {
            Ok(transition) => transition,
            Err(AdvanceOutcome::Waiting) => return Ok(AdvanceOutcome::Waiting),
            Err(outcome) => {
                clear_skill_verification_binding(deps, entry.id).await;
                return Ok(outcome);
            }
        };
        match transition {
            LandQueueHeadGuardOutcome::Updated => {}
            LandQueueHeadGuardOutcome::NotActive => {
                clear_skill_verification_binding(deps, entry.id).await;
                return Ok(AdvanceOutcome::Cancelled);
            }
            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head,
            } => {
                clear_skill_verification_binding(deps, entry.id).await;
                let _ = deps.db.delete_setting(proof_key(entry.id)).await;
                return Err(effective_head_drift_refusal(
                    "before fast-forward merge",
                    &actual_effective_head,
                    head,
                ));
            }
        }
        super::record_verified_landing_head(deps, entry, head).await;
        let outcome = verified_candidate
            .execute_merge(|auth| async move {
                candidate
                    .push_base(
                        &format!("refs/heads/{}", auth.target_branch()),
                        &format!("refs/heads/{}", entry.branch),
                    )
                    .await
            })
            .await;
        if let typestate::MergeExecutionOutcome::Uncertain(uncertain) = outcome {
            let probe = if uncertain.is_error::<RefMismatch>() {
                typestate::LiveMergeProbe::ProbeUnavailable
            } else {
                let current = deps
                    .git
                    .fetch_branch(&repo, &remote, &profile.branch)
                    .await?;
                if current == head {
                    typestate::LiveMergeProbe::Merged {
                        observed_head: current,
                        observed_base_branch: profile.branch.clone(),
                    }
                } else if current == base {
                    typestate::LiveMergeProbe::StillOpen {
                        live_head: current,
                        base_moved: false,
                    }
                } else {
                    typestate::LiveMergeProbe::StillOpen {
                        live_head: current,
                        base_moved: true,
                    }
                }
            };
            match uncertain.reconcile(probe) {
                typestate::ReconciledMergeOutcome::ConfirmedLanded(_) => {}
                typestate::ReconciledMergeOutcome::MustReenter(recovery) => {
                    if recovery.error.is::<RefMismatch>() || !recovery.base_moved {
                        return Err(recovery.error);
                    }
                    return recheck(deps, entry, head).await;
                }
                typestate::ReconciledMergeOutcome::Closed(recovery) => {
                    return Err(recovery.error);
                }
                typestate::ReconciledMergeOutcome::ExternallyMergedDifferentCandidate(_) => {
                    return recheck(deps, entry, head).await;
                }
            }
        }
    }
    if live == head {
        match transition_if_head(
            deps,
            entry,
            LandQueueState::Merged,
            Some(head),
            "Fast-forwarded to the verified SHA.",
            head,
        )
        .await?
        {
            LandQueueHeadGuardOutcome::Updated => {}
            LandQueueHeadGuardOutcome::NotActive => {
                clear_entry_transient_state(&deps.db, entry.id).await;
                return Ok(AdvanceOutcome::Cancelled);
            }
            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head,
            } => {
                clear_skill_verification_binding(deps, entry.id).await;
                let _ = deps.db.delete_setting(proof_key(entry.id)).await;
                return Err(effective_head_drift_refusal(
                    "before fast-forward completion",
                    &actual_effective_head,
                    head,
                ));
            }
        }
    } else {
        transition(
            deps,
            entry,
            LandQueueState::Merged,
            None,
            "Fast-forwarded to the verified SHA.",
        )
        .await?;
    }
    clear_entry_transient_state(&deps.db, entry.id).await;
    Ok(AdvanceOutcome::Merged)
}
