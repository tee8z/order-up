//! Linear consuming typestate and validator-issued single-use proof for
//! reconciling `pending_coder_cleanup` rows left by legacy local-cook attempts
//! that failed before checkout creation or coder launch (`OUOSS-79`).
//!
//! Callers cannot invoke [`OrderUpWriteDb::complete_unlaunched_over_limit_coder_cleanup`]
//! with raw identifiers. They must walk the consuming state machine:
//!
//! 1. [`UnlaunchedCookCandidate::prepare`] validates local-cook ceiling,
//!    strictly over-limit attempt (`> LOCAL_COOK_MAX_ATTEMPT`), absolute cook
//!    root, non-manual unbound cleanup row, and exact matching nonempty-bundle
//!    `coding_sessions` identity.
//! 2. [`UnlaunchedCookCandidate::verify_db_and_absent_checkout`] checks database
//!    eligibility and confirms `cook_root` is an existing directory without a
//!    checkout directory for `(run_id, attempt)`.
//! 3. [`AwaitingSessionLookup::verify_session_and_recheck_checkout`] executes
//!    the external session lookup (Paseo) and immediately rechecks filesystem
//!    absence before minting a single-use [`UnlaunchedOverLimitCleanupProof`].
//! 4. [`OrderUpWriteDb::complete_unlaunched_over_limit_coder_cleanup`] consumes
//!    the proof and rechecks every database precondition atomically inside the
//!    sole-writer transaction before deleting the exact cleanup row.

use std::future::Future;
use std::path::{Path, PathBuf};

use order_up_core::model::{AttemptCeiling, LOCAL_COOK_MAX_ATTEMPT};
use order_up_core::Result;
use uuid::Uuid;

use crate::controller_store::{CodingSessionRow, PendingCoderCleanupRow};
use crate::write_db::OrderUpWriteDb;

/// External session directory (Paseo) observation for an over-limit cleanup
/// candidate's `(run_id, session)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoderLookupObservation {
    /// Confirmed zero matching agents exist for `(run_id, session, implement)`.
    Absent,
    /// Observed an existing or conflicting agent; must persist a manual hold.
    Contradictory,
    /// Lookup failed or was inconclusive; preserve row without mutating hold.
    Uncertain,
}

/// Outcome of the database precheck and initial cook-checkout absence check.
#[derive(Debug)]
pub enum CheckoutCheckOutcome {
    /// Database eligibility and initial checkout absence hold; proceed to Paseo
    /// lookup.
    ReadyForLookup(AwaitingSessionLookup),
    /// Database preconditions do not qualify this row for over-limit cleanup.
    Ineligible,
    /// A cook checkout directory exists on disk for this attempt; persist a
    /// manual hold so later disappearance cannot delete the row.
    Contradictory(ContradictoryCleanupHold),
    /// Filesystem state could not be confirmed; preserve and retry later.
    Uncertain,
}

/// Outcome of external session lookup plus immediate post-lookup checkout
/// absence recheck.
#[derive(Debug)]
pub enum SessionCheckOutcome {
    /// Session is absent and checkout absence held on recheck; single-use proof
    /// issued for the exact checked identity.
    Verified(UnlaunchedOverLimitCleanupProof),
    /// Contradictory session or checkout evidence appeared; persist a manual
    /// hold.
    Contradictory(ContradictoryCleanupHold),
    /// Session lookup or filesystem recheck was inconclusive; preserve and
    /// retry later.
    Uncertain,
}

/// Step 1 candidate bound to a validated local-cook ceiling, cook root, and
/// exact `(run_id, attempt, session)` identity.
///
/// An unverified candidate cannot complete cleanup directly:
///
/// ```compile_fail
/// use order_up_db::{OrderUpWriteDb, UnlaunchedCookCandidate};
///
/// async fn cannot_skip_checks(db: &OrderUpWriteDb, candidate: UnlaunchedCookCandidate) {
///     let _ = db.complete_unlaunched_over_limit_coder_cleanup(candidate).await;
/// }
/// ```
#[derive(Debug)]
pub struct UnlaunchedCookCandidate {
    run_id: String,
    run_uuid: Uuid,
    attempt: i64,
    session: String,
    session_uuid: Uuid,
    cook_root: PathBuf,
    cook_attempt_dir: PathBuf,
}

impl UnlaunchedCookCandidate {
    /// Validates runtime ceiling, strictly over-limit attempt, absolute cook
    /// root, non-manual unbound cleanup row, and matching nonempty-bundle
    /// coding session.
    pub fn prepare(
        ceiling: AttemptCeiling,
        cook_root: &Path,
        entry: &PendingCoderCleanupRow,
        coding_row: &CodingSessionRow,
    ) -> Option<Self> {
        if ceiling != AttemptCeiling::LocalCook
            || entry.attempt <= LOCAL_COOK_MAX_ATTEMPT
            || entry.manual != 0
            || entry.agent_id.is_some()
            || !cook_root.is_absolute()
        {
            return None;
        }
        if coding_row.run_id != entry.run_id
            || coding_row.attempt != entry.attempt
            || coding_row.session != entry.session
            || coding_row.bundle.is_empty()
            || coding_row.agent_id.is_some()
            || coding_row.provider != entry.provider
            || coding_row.model != entry.model
        {
            return None;
        }
        let run_uuid = Uuid::parse_str(&entry.run_id).ok()?;
        let session_uuid = Uuid::parse_str(&entry.session).ok()?;
        if run_uuid.to_string() != entry.run_id || session_uuid.to_string() != entry.session {
            return None;
        }
        let cook_attempt_dir = cook_root
            .join(run_uuid.to_string())
            .join(entry.attempt.to_string());
        Some(Self {
            run_id: entry.run_id.clone(),
            run_uuid,
            attempt: entry.attempt,
            session: entry.session.clone(),
            session_uuid,
            cook_root: cook_root.to_path_buf(),
            cook_attempt_dir,
        })
    }

    /// Consumes this candidate to check database eligibility and initial
    /// absence of the cook attempt directory on disk.
    pub async fn verify_db_and_absent_checkout(
        self,
        db: &OrderUpWriteDb,
    ) -> Result<CheckoutCheckOutcome> {
        if !db
            .is_unlaunched_over_limit_coder_cleanup(&self.run_id, self.attempt, &self.session)
            .await?
        {
            return Ok(CheckoutCheckOutcome::Ineligible);
        }
        match check_absent_cook_dir(&self.cook_root, &self.cook_attempt_dir).await {
            CookDirAbsence::Absent => Ok(CheckoutCheckOutcome::ReadyForLookup(
                AwaitingSessionLookup {
                    run_id: self.run_id,
                    run_uuid: self.run_uuid,
                    attempt: self.attempt,
                    session: self.session,
                    session_uuid: self.session_uuid,
                    cook_root: self.cook_root,
                    cook_attempt_dir: self.cook_attempt_dir,
                },
            )),
            CookDirAbsence::Exists => Ok(CheckoutCheckOutcome::Contradictory(
                ContradictoryCleanupHold {
                    run_id: self.run_id,
                    attempt: self.attempt,
                    session: self.session,
                },
            )),
            CookDirAbsence::Uncertain => Ok(CheckoutCheckOutcome::Uncertain),
        }
    }
}

/// Step 2 state awaiting external session lookup (Paseo) and immediate
/// post-lookup filesystem recheck.
///
/// A candidate that has not passed session verification cannot finalize:
///
/// ```compile_fail
/// use order_up_db::{AwaitingSessionLookup, OrderUpWriteDb};
///
/// async fn cannot_skip_session_lookup(db: &OrderUpWriteDb, awaiting: AwaitingSessionLookup) {
///     let _ = db.complete_unlaunched_over_limit_coder_cleanup(awaiting).await;
/// }
/// ```
#[derive(Debug)]
pub struct AwaitingSessionLookup {
    run_id: String,
    run_uuid: Uuid,
    attempt: i64,
    session: String,
    session_uuid: Uuid,
    cook_root: PathBuf,
    cook_attempt_dir: PathBuf,
}

impl AwaitingSessionLookup {
    /// Consumes this state, runs `lookup(run_uuid, session_uuid)`, and
    /// immediately rechecks cook-directory absence before issuing a single-use
    /// [`UnlaunchedOverLimitCleanupProof`].
    pub async fn verify_session_and_recheck_checkout<F, Fut>(self, lookup: F) -> SessionCheckOutcome
    where
        F: FnOnce(Uuid, Uuid) -> Fut,
        Fut: Future<Output = CoderLookupObservation>,
    {
        let observation = lookup(self.run_uuid, self.session_uuid).await;
        if observation == CoderLookupObservation::Contradictory {
            return SessionCheckOutcome::Contradictory(ContradictoryCleanupHold {
                run_id: self.run_id,
                attempt: self.attempt,
                session: self.session,
            });
        }

        // Always recheck filesystem evidence after the asynchronous lookup —
        // including when lookup was uncertain — so a checkout created during
        // lookup takes precedence over transient uncertainty and persists a
        // durable manual hold.
        let checkout = check_absent_cook_dir(&self.cook_root, &self.cook_attempt_dir).await;
        match (observation, checkout) {
            (CoderLookupObservation::Contradictory, _) | (_, CookDirAbsence::Exists) => {
                SessionCheckOutcome::Contradictory(ContradictoryCleanupHold {
                    run_id: self.run_id,
                    attempt: self.attempt,
                    session: self.session,
                })
            }
            (CoderLookupObservation::Absent, CookDirAbsence::Absent) => {
                SessionCheckOutcome::Verified(UnlaunchedOverLimitCleanupProof {
                    run_id: self.run_id,
                    attempt: self.attempt,
                    session: self.session,
                })
            }
            (CoderLookupObservation::Uncertain, CookDirAbsence::Absent)
            | (_, CookDirAbsence::Uncertain) => SessionCheckOutcome::Uncertain,
        }
    }
}

/// Single-use validator-issued proof authorizing one transactional reconciliation
/// attempt for the exact `(run_id, attempt, session)` checked.
///
/// Cannot be constructed outside the validator:
///
/// ```compile_fail
/// use order_up_db::UnlaunchedOverLimitCleanupProof;
///
/// fn cannot_forge() -> UnlaunchedOverLimitCleanupProof {
///     UnlaunchedOverLimitCleanupProof {
///         run_id: String::new(),
///         attempt: 4,
///         session: String::new(),
///     }
/// }
/// ```
///
/// Cannot be reused after consumption:
///
/// ```compile_fail
/// use order_up_db::{OrderUpWriteDb, UnlaunchedOverLimitCleanupProof};
///
/// async fn cannot_reuse(db: &OrderUpWriteDb, proof: UnlaunchedOverLimitCleanupProof) {
///     let _ = db.complete_unlaunched_over_limit_coder_cleanup(proof).await;
///     let _ = db.complete_unlaunched_over_limit_coder_cleanup(proof).await;
/// }
/// ```
#[derive(Debug)]
pub struct UnlaunchedOverLimitCleanupProof {
    run_id: String,
    attempt: i64,
    session: String,
}

impl UnlaunchedOverLimitCleanupProof {
    pub(crate) fn run_id(&self) -> &str {
        &self.run_id
    }

    pub(crate) fn attempt(&self) -> i64 {
        self.attempt
    }

    pub(crate) fn session(&self) -> &str {
        &self.session
    }
}

/// Validator-issued token representing contradictory checkout or session
/// evidence for an over-limit cleanup row; can only persist a manual hold.
///
/// Cannot be passed to the destructive reconciliation writer:
///
/// ```compile_fail
/// use order_up_db::{ContradictoryCleanupHold, OrderUpWriteDb};
///
/// async fn cannot_delete_with_hold(db: &OrderUpWriteDb, hold: ContradictoryCleanupHold) {
///     let _ = db.complete_unlaunched_over_limit_coder_cleanup(hold).await;
/// }
/// ```
#[derive(Debug)]
pub struct ContradictoryCleanupHold {
    run_id: String,
    attempt: i64,
    session: String,
}

impl ContradictoryCleanupHold {
    pub(crate) fn run_id(&self) -> &str {
        &self.run_id
    }

    pub(crate) fn attempt(&self) -> i64 {
        self.attempt
    }

    pub(crate) fn session(&self) -> &str {
        &self.session
    }
}

enum CookDirAbsence {
    Absent,
    Exists,
    Uncertain,
}

async fn check_absent_cook_dir(cook_root: &Path, cook_attempt_dir: &Path) -> CookDirAbsence {
    match tokio::fs::metadata(cook_root).await {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) | Err(_) => return CookDirAbsence::Uncertain,
    }
    match tokio::fs::try_exists(cook_attempt_dir).await {
        Ok(false) => CookDirAbsence::Absent,
        Ok(true) => CookDirAbsence::Exists,
        Err(_) => CookDirAbsence::Uncertain,
    }
}
