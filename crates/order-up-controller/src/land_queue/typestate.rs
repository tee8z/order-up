//! Linear consuming typestate for Land Queue merge execution (`LAB-313`).
//!
//! Enforces at compile time that neither forge merge nor fast-forward target-ref
//! updates can execute without binding real validator outputs:
//! 1. The live PR head, target branch, and reviewed patch identity
//!    ([`PendingCandidate::bind_rebased`] -> [`RebasedCandidate`]);
//! 2. Exact verification receipt / base-tree or fast-forward proof / policy or
//!    profile digest / green checks / review policy
//!    ([`RebasedCandidate::bind_verification`] -> [`VerifiedCandidate`]);
//! 3. Single-use linear consumption on landing ([`VerifiedCandidate::execute_merge`]),
//!    returning [`MergeExecutionOutcome::Landed`] or
//!    [`MergeExecutionOutcome::Uncertain`] (which must be reconciled via
//!    [`UncertainMerge::reconcile`] and can never re-invoke merge on the stale proof).
//!
//! # Compile-time invariants
//!
//! An unverified [`PendingCandidate`] cannot call `execute_merge`:
//!
//! ```compile_fail
//! use order_up_controller::land_queue::typestate::PendingCandidate;
//!
//! let pending = PendingCandidate::new(1, "owner/repo", 42, "main", "aaa", "bbb", None);
//! let _ = pending.execute_merge(|_auth| async { Ok(()) });
//! ```
//!
//! A [`RebasedCandidate`] that has not bound verification, base/policy proof,
//! checks, and review policy cannot call `execute_merge`:
//!
//! ```compile_fail
//! use order_up_controller::land_queue::typestate::{
//!     PendingCandidate, RebasedHeadProof, ReviewedPatchBinding,
//! };
//!
//! let pending = PendingCandidate::new(1, "owner/repo", 42, "main", "aaa", "bbb", None);
//! let rebased = pending
//!     .bind_rebased(RebasedHeadProof {
//!         live_head: "bbb".to_owned(),
//!         base_branch: "main".to_owned(),
//!         patch_binding: ReviewedPatchBinding::NotRecorded,
//!     })
//!     .unwrap();
//! let _ = rebased.execute_merge(|_auth| async { Ok(()) });
//! ```
//!
//! A [`VerifiedCandidate`] is linear (neither `Clone` nor `Copy`) and consumed by
//! [`VerifiedCandidate::execute_merge`], so a candidate cannot be merged twice:
//!
//! ```compile_fail
//! use order_up_controller::land_queue::typestate::VerifiedCandidate;
//! async fn attempt_double_merge(verified: VerifiedCandidate) {
//!     let _first = verified.execute_merge(|_auth| async { Ok(()) }).await;
//!     let _second = verified.execute_merge(|_auth| async { Ok(()) }).await;
//! }
//! ```

use std::fmt;
use std::future::Future;

use order_up_core::land_queue::LandQueueEntry;

/// Explicit evidence for reviewed patch-identity validation across rebase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReviewedPatchBinding {
    /// `verify_rebased_patch_identity` confirmed the rebased head matches the reviewed patch.
    Verified { patch_id: String },
    /// Candidate head was not rebased (`expected_head == queued_head`), so patch identity is unchanged.
    UnrebasedHead,
    /// Queue entry carried no recorded reviewed `patch_id`.
    NotRecorded,
}

/// Observed live PR head, target branch, and patch-identity evidence used to
/// promote [`PendingCandidate`] to [`RebasedCandidate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebasedHeadProof {
    pub live_head: String,
    pub base_branch: String,
    pub patch_binding: ReviewedPatchBinding,
}

/// Explicit base/policy freshness evidence produced by the active landing path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseAndPolicyProof {
    /// Batch waiting receipt revalidated against live `origin/<branch>` tree and policy hash.
    BatchReceipt {
        verified_base_tree: String,
        live_base_tree: String,
        verified_policy_hash: String,
        live_policy_hash: String,
    },
    /// Fast-forward proof revalidated against live target branch SHA and target profile digest.
    FastForwardProof {
        verified_base_sha: String,
        live_base_sha: String,
        verified_profile_digest: String,
        live_profile_digest: String,
    },
    /// Single-entry forge merge (no batch waiting receipt; branch protection enforces base).
    SingleEntryLiveBranch { base_branch: String },
}

pub use super::admission::Admission;

/// A head string alone cannot establish that checks and policy passed.
///
/// ```compile_fail
/// use order_up_controller::land_queue::typestate::Admission;
/// fn forge(existing: Admission) -> Admission {
///     Admission { head: "another-sha".to_owned(), ..existing }
/// }
/// ```
///
/// ```compile_fail
/// use order_up_controller::land_queue::typestate::VerificationBindingProof;
/// fn duplicate(proof: VerificationBindingProof) {
///     let first = proof;
///     let second = proof;
/// }
/// ```
#[derive(Debug)]
pub struct VerificationBindingProof {
    pub(super) verified_head: String,
    pub(super) base_and_policy: BaseAndPolicyProof,
    pub(super) admission: Admission,
}

/// Reason a candidate failed to advance along the linear landing typestate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CandidateTransitionError {
    AdmissionMismatch,
    HeadMoved {
        expected: String,
        actual: String,
    },
    BaseBranchChanged {
        expected: String,
        actual: String,
    },
    PatchChanged {
        expected: String,
        actual: Option<String>,
    },
    StaleReceiptHead {
        expected: String,
        receipt_head: String,
    },
    BaseMoved {
        verified_base: String,
        live_base: String,
    },
    PolicyDrifted {
        verified_policy: String,
        live_policy: String,
    },
}

impl fmt::Display for CandidateTransitionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AdmissionMismatch => f.write_str("landing admission does not match this candidate or strategy"),
            Self::HeadMoved { expected, actual } => {
                write!(f, "PR head moved from `{expected}` to `{actual}`")
            }
            Self::BaseBranchChanged { expected, actual } => {
                write!(f, "PR base branch changed from `{expected}` to `{actual}`")
            }
            Self::PatchChanged { expected, actual } => write!(
                f,
                "reviewed patch identity changed (expected `{expected}`, got `{}`)",
                actual.as_deref().unwrap_or("<missing>")
            ),
            Self::StaleReceiptHead {
                expected,
                receipt_head,
            } => write!(
                f,
                "verification receipt head `{receipt_head}` does not match merge candidate `{expected}`"
            ),
            Self::BaseMoved {
                verified_base,
                live_base,
            } => write!(
                f,
                "base moved from `{verified_base}` to `{live_base}` since verification"
            ),
            Self::PolicyDrifted {
                verified_policy,
                live_policy,
            } => write!(
                f,
                "policy/profile digest drifted from `{verified_policy}` to `{live_policy}` since verification"
            ),
        }
    }
}

impl std::error::Error for CandidateTransitionError {}

/// Initial unverified landing candidate bound to a queue entry's expected head.
///
/// Private fields prevent forging later typestate stages directly.
#[derive(Debug)]
pub struct PendingCandidate {
    entry_id: i64,
    repository: String,
    pr_number: u64,
    target_branch: String,
    queued_head: String,
    expected_head: String,
    expected_patch_id: Option<String>,
}

impl PendingCandidate {
    /// Constructs a [`PendingCandidate`] from explicit candidate identity fields.
    pub fn new(
        entry_id: i64,
        repository: impl Into<String>,
        pr_number: u64,
        target_branch: impl Into<String>,
        queued_head: impl Into<String>,
        expected_head: impl Into<String>,
        expected_patch_id: Option<String>,
    ) -> Self {
        Self {
            entry_id,
            repository: repository.into(),
            pr_number,
            target_branch: target_branch.into(),
            queued_head: queued_head.into(),
            expected_head: expected_head.into(),
            expected_patch_id: expected_patch_id.filter(|s| !s.is_empty()),
        }
    }

    /// Constructs a [`PendingCandidate`] from a persisted [`LandQueueEntry`].
    pub fn from_entry(entry: &LandQueueEntry, target_branch: impl Into<String>) -> Self {
        let expected_head = entry
            .rebased_head
            .as_deref()
            .unwrap_or(&entry.queued_head)
            .to_owned();
        Self::new(
            entry.id,
            entry.repository.clone(),
            entry.pr_number,
            target_branch,
            entry.queued_head.clone(),
            expected_head,
            entry.patch_id.clone(),
        )
    }

    /// Consumes `self`, binding the live PR head, target branch, and reviewed patch identity.
    pub fn bind_rebased(
        self,
        proof: RebasedHeadProof,
    ) -> Result<RebasedCandidate, CandidateTransitionError> {
        if proof.base_branch != self.target_branch {
            return Err(CandidateTransitionError::BaseBranchChanged {
                expected: self.target_branch,
                actual: proof.base_branch,
            });
        }
        if proof.live_head != self.expected_head {
            return Err(CandidateTransitionError::HeadMoved {
                expected: self.expected_head,
                actual: proof.live_head,
            });
        }
        if let Some(expected_patch) = self.expected_patch_id.as_deref() {
            if self.expected_head != self.queued_head {
                match proof.patch_binding {
                    ReviewedPatchBinding::Verified { ref patch_id }
                        if patch_id == expected_patch => {}
                    ReviewedPatchBinding::Verified { patch_id } => {
                        return Err(CandidateTransitionError::PatchChanged {
                            expected: expected_patch.to_owned(),
                            actual: Some(patch_id),
                        });
                    }
                    ReviewedPatchBinding::UnrebasedHead | ReviewedPatchBinding::NotRecorded => {
                        return Err(CandidateTransitionError::PatchChanged {
                            expected: expected_patch.to_owned(),
                            actual: None,
                        });
                    }
                }
            }
        }
        Ok(RebasedCandidate {
            entry_id: self.entry_id,
            repository: self.repository,
            pr_number: self.pr_number,
            target_branch: self.target_branch,
            expected_head: self.expected_head,
        })
    }
}

/// Candidate whose live PR head, base branch, and reviewed patch identity are bound,
/// but whose verification receipt, base/policy proof, checks, and review policy
/// are not yet bound.
#[derive(Debug)]
pub struct RebasedCandidate {
    entry_id: i64,
    repository: String,
    pr_number: u64,
    target_branch: String,
    expected_head: String,
}

impl RebasedCandidate {
    /// Consumes `self`, binding verification receipt head, base/policy freshness,
    /// required checks, and review policy before authorizing landing.
    pub fn bind_verification(
        self,
        proof: VerificationBindingProof,
    ) -> Result<VerifiedCandidate, CandidateTransitionError> {
        if proof.verified_head != self.expected_head {
            return Err(CandidateTransitionError::StaleReceiptHead {
                expected: self.expected_head,
                receipt_head: proof.verified_head,
            });
        }
        let feedback_snapshot_digest = proof
            .admission
            .external_feedback_snapshot_digest()
            .to_owned();
        if !proof.admission.permits(
            self.entry_id,
            &self.repository,
            self.pr_number,
            &self.target_branch,
            &self.expected_head,
            &proof.base_and_policy,
        ) {
            return Err(CandidateTransitionError::AdmissionMismatch);
        }
        match &proof.base_and_policy {
            BaseAndPolicyProof::BatchReceipt {
                verified_base_tree,
                live_base_tree,
                verified_policy_hash,
                live_policy_hash,
            } => {
                if verified_base_tree.is_empty() || verified_base_tree != live_base_tree {
                    return Err(CandidateTransitionError::BaseMoved {
                        verified_base: verified_base_tree.clone(),
                        live_base: live_base_tree.clone(),
                    });
                }
                if verified_policy_hash.is_empty() || verified_policy_hash != live_policy_hash {
                    return Err(CandidateTransitionError::PolicyDrifted {
                        verified_policy: verified_policy_hash.clone(),
                        live_policy: live_policy_hash.clone(),
                    });
                }
            }
            BaseAndPolicyProof::FastForwardProof {
                verified_base_sha,
                live_base_sha,
                verified_profile_digest,
                live_profile_digest,
            } => {
                if verified_base_sha.is_empty() || verified_base_sha != live_base_sha {
                    return Err(CandidateTransitionError::BaseMoved {
                        verified_base: verified_base_sha.clone(),
                        live_base: live_base_sha.clone(),
                    });
                }
                if verified_profile_digest.is_empty()
                    || verified_profile_digest != live_profile_digest
                {
                    return Err(CandidateTransitionError::PolicyDrifted {
                        verified_policy: verified_profile_digest.clone(),
                        live_policy: live_profile_digest.clone(),
                    });
                }
            }
            BaseAndPolicyProof::SingleEntryLiveBranch { base_branch } => {
                if base_branch != &self.target_branch {
                    return Err(CandidateTransitionError::BaseBranchChanged {
                        expected: self.target_branch,
                        actual: base_branch.clone(),
                    });
                }
            }
        }
        Ok(VerifiedCandidate {
            entry_id: self.entry_id,
            repository: self.repository,
            pr_number: self.pr_number,
            target_branch: self.target_branch,
            expected_head: self.expected_head,
            bound_evidence: proof.base_and_policy,
            feedback_snapshot_digest,
        })
    }
}

/// Read-only authorization proof handed to the landing closure by
/// [`VerifiedCandidate::execute_merge`].
#[derive(Debug)]
pub struct MergeAuthorization {
    repository: String,
    pr_number: u64,
    target_branch: String,
    expected_head: String,
}

impl MergeAuthorization {
    pub fn repository(&self) -> &str {
        &self.repository
    }

    pub const fn pr_number(&self) -> u64 {
        self.pr_number
    }

    pub fn target_branch(&self) -> &str {
        &self.target_branch
    }

    pub fn expected_head(&self) -> &str {
        &self.expected_head
    }
}

/// Linear, single-use verified candidate authorized to execute one landing side
/// effect (forge merge or fast-forward target-ref update).
///
/// Deliberately does NOT implement `Clone` or `Copy`.
#[derive(Debug)]
pub struct VerifiedCandidate {
    entry_id: i64,
    repository: String,
    pr_number: u64,
    target_branch: String,
    expected_head: String,
    bound_evidence: BaseAndPolicyProof,
    feedback_snapshot_digest: String,
}

impl VerifiedCandidate {
    pub(super) fn bound_evidence(&self) -> &BaseAndPolicyProof {
        &self.bound_evidence
    }

    /// Snapshot digest of the external PR feedback validated at admission, used
    /// for the final pre-merge recheck right before [`Self::execute_merge`].
    pub(super) fn feedback_snapshot_digest(&self) -> &str {
        &self.feedback_snapshot_digest
    }

    /// Consumes `self` and executes the single authorized landing attempt.
    pub async fn execute_merge<F, Fut>(self, merge_fn: F) -> MergeExecutionOutcome
    where
        F: FnOnce(MergeAuthorization) -> Fut,
        Fut: Future<Output = Result<(), anyhow::Error>>,
    {
        let auth = MergeAuthorization {
            repository: self.repository.clone(),
            pr_number: self.pr_number,
            target_branch: self.target_branch.clone(),
            expected_head: self.expected_head.clone(),
        };
        match merge_fn(auth).await {
            Ok(()) => MergeExecutionOutcome::Landed(LandedMerge {
                entry_id: self.entry_id,
                pr_number: self.pr_number,
                merged_head: self.expected_head,
                bound_evidence: self.bound_evidence,
            }),
            Err(error) => MergeExecutionOutcome::Uncertain(UncertainMerge {
                entry_id: self.entry_id,
                pr_number: self.pr_number,
                target_branch: self.target_branch,
                expected_head: self.expected_head,
                bound_evidence: self.bound_evidence,
                error,
            }),
        }
    }
}

/// Terminal proof that the verified candidate landed on the target branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandedMerge {
    entry_id: i64,
    pr_number: u64,
    merged_head: String,
    bound_evidence: BaseAndPolicyProof,
}

impl LandedMerge {
    pub const fn entry_id(&self) -> i64 {
        self.entry_id
    }

    pub const fn pr_number(&self) -> u64 {
        self.pr_number
    }

    pub fn merged_head(&self) -> &str {
        &self.merged_head
    }

    pub fn bound_evidence(&self) -> &BaseAndPolicyProof {
        &self.bound_evidence
    }
}

/// Outcome of consuming a [`VerifiedCandidate`] via [`VerifiedCandidate::execute_merge`].
#[derive(Debug)]
pub enum MergeExecutionOutcome {
    Landed(LandedMerge),
    Uncertain(UncertainMerge),
}

/// Live GitHub / Git probe used to reconcile an [`UncertainMerge`] without
/// re-merging a stale candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveMergeProbe {
    /// Remote confirms the PR / target branch is merged with the observed head & base branch.
    Merged {
        observed_head: String,
        observed_base_branch: String,
    },
    /// PR is still open (or target ref did not advance to `expected_head`); must re-enter recovery.
    StillOpen { live_head: String, base_moved: bool },
    /// PR was closed without merging.
    ClosedNotMerged,
    /// Live probe could not be fetched (transient GitHub / network outage).
    ProbeUnavailable,
}

/// Structured recovery details after confirming an [`UncertainMerge`] did not land.
#[derive(Debug)]
pub struct NotLandedRecovery {
    pub entry_id: i64,
    pub pr_number: u64,
    pub expected_head: String,
    pub live_head: Option<String>,
    pub base_moved: bool,
    pub error: anyhow::Error,
}

/// Details when live GitHub shows the PR merged, but with a different head or
/// base branch than the candidate this attempt tried to land.
#[derive(Debug)]
pub struct ExternalMergeMismatch {
    pub entry_id: i64,
    pub pr_number: u64,
    pub expected_head: String,
    pub expected_base_branch: String,
    pub observed_head: String,
    pub observed_base_branch: String,
    pub error: anyhow::Error,
}

/// Outcome of reconciling an [`UncertainMerge`] against live GitHub / Git state.
#[derive(Debug)]
pub enum ReconciledMergeOutcome {
    /// Confirmed this exact verified candidate landed (carrying its bound evidence).
    ConfirmedLanded(LandedMerge),
    /// PR merged externally with a different head or base branch than this attempt.
    ExternallyMergedDifferentCandidate(ExternalMergeMismatch),
    /// Candidate did not land and must re-enter recovery / rebase-verify from `PendingCandidate`.
    MustReenter(NotLandedRecovery),
    /// PR was closed without merging.
    Closed(NotLandedRecovery),
}

/// Linear state produced when a landing call fails or times out ambiguously.
///
/// Cannot call `execute_merge` again; must be consumed via [`UncertainMerge::reconcile`].
#[derive(Debug)]
pub struct UncertainMerge {
    entry_id: i64,
    pr_number: u64,
    target_branch: String,
    expected_head: String,
    bound_evidence: BaseAndPolicyProof,
    error: anyhow::Error,
}

impl UncertainMerge {
    /// Returns true if the underlying merge error matches concrete error type `E`.
    pub fn is_error<E: std::error::Error + Send + Sync + 'static>(&self) -> bool {
        self.error.is::<E>()
    }

    /// Consumes `self`, reconciling an ambiguous merge failure against a live probe.
    pub fn reconcile(self, probe: LiveMergeProbe) -> ReconciledMergeOutcome {
        match probe {
            LiveMergeProbe::Merged {
                observed_head,
                observed_base_branch,
            } => {
                if observed_head == self.expected_head && observed_base_branch == self.target_branch
                {
                    ReconciledMergeOutcome::ConfirmedLanded(LandedMerge {
                        entry_id: self.entry_id,
                        pr_number: self.pr_number,
                        merged_head: observed_head,
                        bound_evidence: self.bound_evidence,
                    })
                } else {
                    ReconciledMergeOutcome::ExternallyMergedDifferentCandidate(
                        ExternalMergeMismatch {
                            entry_id: self.entry_id,
                            pr_number: self.pr_number,
                            expected_head: self.expected_head,
                            expected_base_branch: self.target_branch,
                            observed_head,
                            observed_base_branch,
                            error: self.error,
                        },
                    )
                }
            }
            LiveMergeProbe::StillOpen {
                live_head,
                base_moved,
            } => ReconciledMergeOutcome::MustReenter(NotLandedRecovery {
                entry_id: self.entry_id,
                pr_number: self.pr_number,
                expected_head: self.expected_head,
                live_head: Some(live_head),
                base_moved,
                error: self.error,
            }),
            LiveMergeProbe::ClosedNotMerged => ReconciledMergeOutcome::Closed(NotLandedRecovery {
                entry_id: self.entry_id,
                pr_number: self.pr_number,
                expected_head: self.expected_head,
                live_head: None,
                base_moved: false,
                error: self.error,
            }),
            LiveMergeProbe::ProbeUnavailable => {
                ReconciledMergeOutcome::MustReenter(NotLandedRecovery {
                    entry_id: self.entry_id,
                    pr_number: self.pr_number,
                    expected_head: self.expected_head,
                    live_head: None,
                    base_moved: false,
                    error: self.error,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_pending() -> PendingCandidate {
        PendingCandidate::new(
            7,
            "owner/repo",
            42,
            "main",
            "queued-sha",
            "rebased-sha",
            Some("patch-abc".to_owned()),
        )
    }

    fn sample_rebased_proof() -> RebasedHeadProof {
        RebasedHeadProof {
            live_head: "rebased-sha".to_owned(),
            base_branch: "main".to_owned(),
            patch_binding: ReviewedPatchBinding::Verified {
                patch_id: "patch-abc".to_owned(),
            },
        }
    }

    fn sample_verification_proof() -> VerificationBindingProof {
        VerificationBindingProof {
            verified_head: "rebased-sha".to_owned(),
            base_and_policy: BaseAndPolicyProof::BatchReceipt {
                verified_base_tree: "tree-111".to_owned(),
                live_base_tree: "tree-111".to_owned(),
                verified_policy_hash: "policy-aaa".to_owned(),
                live_policy_hash: "policy-aaa".to_owned(),
            },
            admission: Admission::fixture(),
        }
    }

    #[test]
    fn admission_cannot_move_between_candidates_or_strategies() {
        let mut other = sample_pending();
        other.pr_number += 1;
        let mut wrong_route = sample_verification_proof();
        wrong_route.base_and_policy = BaseAndPolicyProof::FastForwardProof {
            verified_base_sha: "base".into(),
            live_base_sha: "base".into(),
            verified_profile_digest: "profile".into(),
            live_profile_digest: "profile".into(),
        };
        let mut other_head = sample_pending();
        other_head.expected_head = "other".into();
        let mut other_receipt = sample_verification_proof();
        other_receipt.verified_head = "other".into();
        for (pending, proof) in [
            (other, sample_verification_proof()),
            (sample_pending(), wrong_route),
            (other_head, other_receipt),
        ] {
            let mut live = sample_rebased_proof();
            live.live_head.clone_from(&pending.expected_head);
            let rebased = pending.bind_rebased(live).unwrap();
            assert!(matches!(
                rebased.bind_verification(proof),
                Err(CandidateTransitionError::AdmissionMismatch)
            ));
        }
    }

    #[tokio::test]
    async fn linear_typestate_binds_candidate_and_lands_exact_head() {
        let verified = sample_pending()
            .bind_rebased(sample_rebased_proof())
            .unwrap()
            .bind_verification(sample_verification_proof())
            .unwrap();

        let outcome = verified
            .execute_merge(|auth| async move {
                assert_eq!(auth.repository(), "owner/repo");
                assert_eq!(auth.pr_number(), 42);
                assert_eq!(auth.target_branch(), "main");
                assert_eq!(auth.expected_head(), "rebased-sha");
                Ok(())
            })
            .await;

        match outcome {
            MergeExecutionOutcome::Landed(landed) => {
                assert_eq!(landed.entry_id(), 7);
                assert_eq!(landed.pr_number(), 42);
                assert_eq!(landed.merged_head(), "rebased-sha");
                assert_eq!(
                    landed.bound_evidence(),
                    &BaseAndPolicyProof::BatchReceipt {
                        verified_base_tree: "tree-111".to_owned(),
                        live_base_tree: "tree-111".to_owned(),
                        verified_policy_hash: "policy-aaa".to_owned(),
                        live_policy_hash: "policy-aaa".to_owned(),
                    }
                );
            }
            MergeExecutionOutcome::Uncertain(_) => panic!("expected Landed, got Uncertain"),
        }
    }

    #[test]
    fn rejects_base_movement_stale_receipt_policy_drift_empty_proof_and_patch_change() {
        // Base tree movement between verification and merge.
        let mut moved_base = sample_verification_proof();
        moved_base.base_and_policy = BaseAndPolicyProof::BatchReceipt {
            verified_base_tree: "tree-111".to_owned(),
            live_base_tree: "tree-222".to_owned(),
            verified_policy_hash: "policy-aaa".to_owned(),
            live_policy_hash: "policy-aaa".to_owned(),
        };
        let err = sample_pending()
            .bind_rebased(sample_rebased_proof())
            .unwrap()
            .bind_verification(moved_base)
            .unwrap_err();
        assert_eq!(
            err,
            CandidateTransitionError::BaseMoved {
                verified_base: "tree-111".to_owned(),
                live_base: "tree-222".to_owned(),
            }
        );

        // Empty base/policy proof strings are rejected.
        let mut empty_proof = sample_verification_proof();
        empty_proof.base_and_policy = BaseAndPolicyProof::BatchReceipt {
            verified_base_tree: String::new(),
            live_base_tree: String::new(),
            verified_policy_hash: "policy-aaa".to_owned(),
            live_policy_hash: "policy-aaa".to_owned(),
        };
        assert!(matches!(
            sample_pending()
                .bind_rebased(sample_rebased_proof())
                .unwrap()
                .bind_verification(empty_proof),
            Err(CandidateTransitionError::BaseMoved { .. })
        ));

        // Stale receipt pointing at an older commit SHA.
        let mut stale_receipt = sample_verification_proof();
        stale_receipt.verified_head = "older-sha".to_owned();
        let err = sample_pending()
            .bind_rebased(sample_rebased_proof())
            .unwrap()
            .bind_verification(stale_receipt)
            .unwrap_err();
        assert_eq!(
            err,
            CandidateTransitionError::StaleReceiptHead {
                expected: "rebased-sha".to_owned(),
                receipt_head: "older-sha".to_owned(),
            }
        );

        // Policy hash drift.
        let mut drifted_policy = sample_verification_proof();
        drifted_policy.base_and_policy = BaseAndPolicyProof::BatchReceipt {
            verified_base_tree: "tree-111".to_owned(),
            live_base_tree: "tree-111".to_owned(),
            verified_policy_hash: "policy-aaa".to_owned(),
            live_policy_hash: "policy-bbb".to_owned(),
        };
        let err = sample_pending()
            .bind_rebased(sample_rebased_proof())
            .unwrap()
            .bind_verification(drifted_policy)
            .unwrap_err();
        assert_eq!(
            err,
            CandidateTransitionError::PolicyDrifted {
                verified_policy: "policy-aaa".to_owned(),
                live_policy: "policy-bbb".to_owned(),
            }
        );

        // Reviewed patch identity mismatch after rebase.
        let mut bad_patch = sample_rebased_proof();
        bad_patch.patch_binding = ReviewedPatchBinding::Verified {
            patch_id: "patch-different".to_owned(),
        };
        let err = sample_pending().bind_rebased(bad_patch).unwrap_err();
        assert_eq!(
            err,
            CandidateTransitionError::PatchChanged {
                expected: "patch-abc".to_owned(),
                actual: Some("patch-different".to_owned()),
            }
        );
    }

    #[tokio::test]
    async fn uncertain_merge_reconciles_confirmed_external_mismatch_and_still_open() {
        // Case 1: GitHub timed out after committing this exact candidate -> ConfirmedLanded
        // preserves real bound tree/policy evidence.
        let verified = sample_pending()
            .bind_rebased(sample_rebased_proof())
            .unwrap()
            .bind_verification(sample_verification_proof())
            .unwrap();
        let uncertain = match verified
            .execute_merge(|_auth| async { Err(anyhow::anyhow!("gateway timeout 504")) })
            .await
        {
            MergeExecutionOutcome::Uncertain(u) => u,
            MergeExecutionOutcome::Landed(_) => panic!("expected Uncertain"),
        };
        match uncertain.reconcile(LiveMergeProbe::Merged {
            observed_head: "rebased-sha".to_owned(),
            observed_base_branch: "main".to_owned(),
        }) {
            ReconciledMergeOutcome::ConfirmedLanded(landed) => {
                assert_eq!(landed.merged_head(), "rebased-sha");
                assert_eq!(landed.pr_number(), 42);
                assert_eq!(
                    landed.bound_evidence(),
                    &BaseAndPolicyProof::BatchReceipt {
                        verified_base_tree: "tree-111".to_owned(),
                        live_base_tree: "tree-111".to_owned(),
                        verified_policy_hash: "policy-aaa".to_owned(),
                        live_policy_hash: "policy-aaa".to_owned(),
                    }
                );
            }
            other => panic!("expected ConfirmedLanded, got {other:?}"),
        }

        // Case 2: PR was merged externally with a different head SHA -> ExternallyMergedDifferentCandidate.
        let verified_ext = sample_pending()
            .bind_rebased(sample_rebased_proof())
            .unwrap()
            .bind_verification(sample_verification_proof())
            .unwrap();
        let uncertain_ext = match verified_ext
            .execute_merge(|_auth| async { Err(anyhow::anyhow!("HTTP 409 head mismatch")) })
            .await
        {
            MergeExecutionOutcome::Uncertain(u) => u,
            MergeExecutionOutcome::Landed(_) => panic!("expected Uncertain"),
        };
        match uncertain_ext.reconcile(LiveMergeProbe::Merged {
            observed_head: "external-manual-head".to_owned(),
            observed_base_branch: "main".to_owned(),
        }) {
            ReconciledMergeOutcome::ExternallyMergedDifferentCandidate(mismatch) => {
                assert_eq!(mismatch.expected_head, "rebased-sha");
                assert_eq!(mismatch.observed_head, "external-manual-head");
                assert_eq!(mismatch.expected_base_branch, "main");
            }
            other => panic!("expected ExternallyMergedDifferentCandidate, got {other:?}"),
        }

        // Case 2b: PR was merged externally onto a different base branch -> ExternallyMergedDifferentCandidate.
        let verified_base = sample_pending()
            .bind_rebased(sample_rebased_proof())
            .unwrap()
            .bind_verification(sample_verification_proof())
            .unwrap();
        let uncertain_base = match verified_base
            .execute_merge(|_auth| async { Err(anyhow::anyhow!("HTTP 405 base branch changed")) })
            .await
        {
            MergeExecutionOutcome::Uncertain(u) => u,
            MergeExecutionOutcome::Landed(_) => panic!("expected Uncertain"),
        };
        match uncertain_base.reconcile(LiveMergeProbe::Merged {
            observed_head: "rebased-sha".to_owned(),
            observed_base_branch: "release-branch".to_owned(),
        }) {
            ReconciledMergeOutcome::ExternallyMergedDifferentCandidate(mismatch) => {
                assert_eq!(mismatch.expected_base_branch, "main");
                assert_eq!(mismatch.observed_base_branch, "release-branch");
            }
            other => panic!("expected ExternallyMergedDifferentCandidate, got {other:?}"),
        }

        // Case 3: Still open after 409 because base moved -> MustReenter preserves observed live_head.
        let verified2 = sample_pending()
            .bind_rebased(sample_rebased_proof())
            .unwrap()
            .bind_verification(sample_verification_proof())
            .unwrap();
        let uncertain2 = match verified2
            .execute_merge(|_auth| async { Err(anyhow::anyhow!("base branch was modified")) })
            .await
        {
            MergeExecutionOutcome::Uncertain(u) => u,
            MergeExecutionOutcome::Landed(_) => panic!("expected Uncertain"),
        };
        match uncertain2.reconcile(LiveMergeProbe::StillOpen {
            live_head: "rebased-sha".to_owned(),
            base_moved: true,
        }) {
            ReconciledMergeOutcome::MustReenter(recovery) => {
                assert!(recovery.base_moved);
                assert_eq!(recovery.expected_head, "rebased-sha");
                assert_eq!(recovery.live_head.as_deref(), Some("rebased-sha"));
            }
            other => panic!("expected MustReenter, got {other:?}"),
        }
    }
}
