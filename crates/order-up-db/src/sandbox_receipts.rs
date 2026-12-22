//! Trusted verifier handoff and derived telemetry share one writer transaction.
//!
//! # Linear Sandbox Receipt Typestate
//!
//! Each remote verifier dispatch moves linearly through:
//! `SandboxIntent` -> `BoundSandboxClaim` -> `CommittedSandboxReceipt` -> `ReleasedSandboxReceipt`.
//!
//! - An unbound [`SandboxIntent`] cannot commit a conclusive worker result (`Passed` or
//!   `StageFailed`) until [`SandboxIntent::bind_claim`] binds a validated Kubernetes
//!   `claim_uid` and returns a [`BoundSandboxClaim`].
//! - Cancellation (`cancel_requested`) is monotonic and preserved across [`SandboxIntent::bind_claim`],
//!   [`BoundSandboxClaim::commit_completion`], and [`CommittedSandboxReceipt::release`].
//! - Terminal transitions consume `self` linearly so a claim cannot commit twice or release twice.

use crate::{controller_events, OrderUpReadDb, OrderWriteError};
use order_up_core::sandbox::{
    InvalidPendingSandboxClaim, PendingSandboxClaimItem, PendingSandboxCursor, SandboxAttempt,
    SandboxCompletion, SandboxDisposition, SandboxPlacement, SandboxUpdate, WorkerTaskHandle,
    PLACEMENT_REFRESH_NS,
};
use order_up_core::OrderUpError;
use serde_json::json;
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, SqliteConnection};

type Stored = (String, Option<String>, Option<i64>, Option<i64>);
type Receipt = (SandboxAttempt, Option<SandboxCompletion>, Option<i64>);

fn decode<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, sqlx::Error> {
    serde_json::from_str(text).map_err(|e| sqlx::Error::Decode(Box::new(e)))
}

fn decode_stored_state(
    (attempt, result, committed_at_ns, released_at_ns): Stored,
) -> Result<StoredSandboxState, OrderWriteError> {
    let attempt: SandboxAttempt = decode(&attempt)?;
    let completion: Option<SandboxCompletion> = result.as_deref().map(decode).transpose()?;
    StoredSandboxState::decode(attempt, completion, committed_at_ns, released_at_ns)
}

fn decode_stored_row(row: Stored) -> Result<StoredSandboxState, sqlx::Error> {
    decode_stored_state(row).map_err(|err| sqlx::Error::Decode(Box::new(err)))
}

fn conflict() -> OrderWriteError {
    OrderUpError::Conflict("Conflicting sandbox attempt, expired lease or stale completion".into())
        .into()
}

fn validate_claim_handle<'a>(
    attempt: &SandboxAttempt,
    handle: &'a WorkerTaskHandle,
) -> Result<&'a str, OrderWriteError> {
    let uid = handle
        .claim_uid
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(conflict)?;
    if handle.namespace.is_empty()
        || attempt
            .create
            .as_ref()
            .is_some_and(|create| create.namespace != handle.namespace)
        || handle.task_id != attempt.task_id
        || handle.claim_name.strip_prefix("worker-") != Some(attempt.task_id.as_str())
    {
        return Err(conflict());
    }
    Ok(uid)
}

fn attempts_match_core(a: &SandboxAttempt, b: &SandboxAttempt) -> bool {
    let SandboxAttempt {
        task_id,
        request,
        started_at_ns,
        lease_expires_at_ns,
        create,
        cancel_requested: _,
        claim: _,
        claimed_at_ns: _,
    } = a;
    *task_id == b.task_id
        && *request == b.request
        && *started_at_ns == b.started_at_ns
        && *lease_expires_at_ns == b.lease_expires_at_ns
        && *create == b.create
}

fn attempts_equal_with_cancel(
    stored: &SandboxAttempt,
    incoming: &SandboxAttempt,
    effective_cancel: bool,
) -> bool {
    attempts_match_core(stored, incoming)
        && stored.cancel_requested == effective_cancel
        && stored.claim == incoming.claim
        && stored.claimed_at_ns == incoming.claimed_at_ns
}

fn attempt_matches_unbound_intent(
    stored: &SandboxAttempt,
    incoming: &SandboxAttempt,
    effective_cancel: bool,
) -> bool {
    attempts_match_core(stored, incoming)
        && stored.cancel_requested == effective_cancel
        && stored.claim.is_none()
        && stored.claimed_at_ns.is_none()
}

fn validate_intent(attempt: &SandboxAttempt) -> Result<(), OrderWriteError> {
    if attempt.claim.is_some() || attempt.claimed_at_ns.is_some() {
        return Err(conflict());
    }
    Ok(())
}

fn validate_bound_claim(attempt: &SandboxAttempt) -> Result<(), OrderWriteError> {
    let handle = attempt.claim.as_ref().ok_or_else(conflict)?;
    validate_claim_handle(attempt, handle)?;
    if attempt.claimed_at_ns.is_none() {
        return Err(conflict());
    }
    Ok(())
}

fn validate_finish_without_claim(
    attempt: &SandboxAttempt,
    completion: &SandboxCompletion,
) -> Result<(), OrderWriteError> {
    let conclusive = matches!(
        completion.outcome,
        SandboxDisposition::Passed | SandboxDisposition::StageFailed
    );
    if conclusive
        || completion.evidence.is_some()
        || (attempt.cancel_requested && completion.outcome != SandboxDisposition::Cancelled)
    {
        return Err(conflict());
    }
    Ok(())
}

fn validate_bound_completion(
    attempt: &SandboxAttempt,
    claimed_at_ns: i64,
    completion: &SandboxCompletion,
    now_ns: i64,
) -> Result<(), OrderWriteError> {
    let conclusive = matches!(
        completion.outcome,
        SandboxDisposition::Passed | SandboxDisposition::StageFailed
    );
    if (attempt.cancel_requested && completion.outcome != SandboxDisposition::Cancelled)
        || conclusive != completion.evidence.is_some()
        || (conclusive
            && (now_ns >= attempt.lease_expires_at_ns
                || completion.observed_at_ns >= attempt.lease_expires_at_ns
                || completion.observed_at_ns < claimed_at_ns))
    {
        return Err(conflict());
    }
    Ok(())
}

fn encode_json<T: serde::Serialize>(value: &T) -> Result<String, OrderWriteError> {
    serde_json::to_string(value).map_err(|e| OrderUpError::InvalidData(e.to_string()).into())
}

/// Durable pre-POST sandbox intent that has not yet been bound to a Kubernetes `claim_uid`.
///
/// An unbound intent cannot commit a conclusive worker result until [`SandboxIntent::bind_claim`]
/// produces a [`BoundSandboxClaim`]:
///
/// ```compile_fail
/// use order_up_core::sandbox::{SandboxAttempt, SandboxCompletion, SandboxDisposition};
/// use order_up_db::sandbox_receipts::SandboxIntent;
///
/// fn cannot_accept_result_without_uid(
///     intent: SandboxIntent,
///     completion: SandboxCompletion,
/// ) {
///     // `SandboxIntent` intentionally has no `commit_completion` method:
///     // callers must first bind a concrete Kubernetes UID via `bind_claim`.
///     let _ = intent.commit_completion(completion, 10);
/// }
/// ```
#[derive(Debug)]
pub struct SandboxIntent {
    attempt: SandboxAttempt,
}

impl SandboxIntent {
    /// Open an unbound sandbox intent. Rejects attempts that already carry a claim handle.
    pub fn open(attempt: SandboxAttempt) -> Result<Self, OrderWriteError> {
        validate_intent(&attempt)?;
        Ok(Self { attempt })
    }

    pub fn attempt(&self) -> &SandboxAttempt {
        &self.attempt
    }

    pub fn cancel_requested(&self) -> bool {
        self.attempt.cancel_requested
    }

    /// Monotonically record owner cancellation on this unbound intent.
    pub fn request_cancel(mut self) -> Self {
        self.attempt.cancel_requested = true;
        self
    }

    /// Bind this intent to a validated concrete Kubernetes claim UID, preserving
    /// any durable cancellation bit across the transition.
    pub fn bind_claim(
        self,
        claim: WorkerTaskHandle,
        claimed_at_ns: i64,
    ) -> Result<BoundSandboxClaim, OrderWriteError> {
        validate_claim_handle(&self.attempt, &claim)?;
        let bound = SandboxAttempt {
            claim: Some(claim),
            claimed_at_ns: Some(claimed_at_ns),
            cancel_requested: self.attempt.cancel_requested,
            ..self.attempt
        };
        Ok(BoundSandboxClaim { attempt: bound })
    }

    /// Commit a non-conclusive terminal outcome (such as a quota `Deferred` refusal
    /// or pre-claim `Cancelled`) when no Kubernetes claim was ever bound.
    pub fn finish_without_claim(
        self,
        completion: SandboxCompletion,
        committed_at_ns: i64,
    ) -> Result<CommittedSandboxReceipt, OrderWriteError> {
        validate_finish_without_claim(&self.attempt, &completion)?;
        Ok(CommittedSandboxReceipt {
            attempt: self.attempt,
            completion,
            committed_at_ns,
        })
    }
}

/// Sandbox dispatch bound to a validated Kubernetes `claim_uid`.
///
/// Consuming `self` on [`BoundSandboxClaim::commit_completion`] ensures a bound claim
/// cannot commit more than one terminal result:
///
/// ```compile_fail
/// use order_up_core::sandbox::SandboxCompletion;
/// use order_up_db::sandbox_receipts::BoundSandboxClaim;
///
/// fn cannot_double_commit(
///     bound: BoundSandboxClaim,
///     first: SandboxCompletion,
///     second: SandboxCompletion,
/// ) {
///     let _committed = bound.commit_completion(first, 10);
///     // `bound` was moved by the terminal transition above.
///     let _second = bound.commit_completion(second, 11);
/// }
/// ```
#[derive(Debug)]
pub struct BoundSandboxClaim {
    attempt: SandboxAttempt,
}

impl BoundSandboxClaim {
    /// Open a bound claim from a `SandboxAttempt` that carries a validated claim handle.
    pub fn open(attempt: SandboxAttempt) -> Result<Self, OrderWriteError> {
        validate_bound_claim(&attempt)?;
        Ok(Self { attempt })
    }

    pub fn attempt(&self) -> &SandboxAttempt {
        &self.attempt
    }

    pub fn claim(&self) -> &WorkerTaskHandle {
        self.attempt
            .claim
            .as_ref()
            .expect("BoundSandboxClaim always holds a validated claim handle")
    }

    pub fn claim_uid(&self) -> &str {
        self.claim()
            .claim_uid
            .as_deref()
            .expect("BoundSandboxClaim always holds a non-empty claim_uid")
    }

    pub fn claimed_at_ns(&self) -> i64 {
        self.attempt
            .claimed_at_ns
            .expect("BoundSandboxClaim always holds claimed_at_ns")
    }

    pub fn cancel_requested(&self) -> bool {
        self.attempt.cancel_requested
    }

    /// Monotonically mark this bound claim as cancelled.
    pub fn request_cancel(mut self) -> Self {
        self.attempt.cancel_requested = true;
        self
    }

    /// Retain an already-persisted cancellation bit when a stop raced with create or completion.
    pub fn preserve_cancel(mut self, saved_cancelled: bool) -> Self {
        if saved_cancelled {
            self.attempt.cancel_requested = true;
        }
        self
    }

    /// Validate a live placement observation against the bound claim's lease and claim timestamp.
    pub fn observe_placement(
        &self,
        _placement: &SandboxPlacement,
        observed_at_ns: i64,
        now_ns: i64,
    ) -> Result<(), OrderWriteError> {
        if now_ns >= self.attempt.lease_expires_at_ns
            || observed_at_ns >= self.attempt.lease_expires_at_ns
            || observed_at_ns < self.claimed_at_ns()
        {
            return Err(conflict());
        }
        Ok(())
    }

    /// Commit a terminal outcome for this bound claim, consuming `self`.
    ///
    /// Rejects non-`Cancelled` outcomes when cancellation is requested, rejects missing/unexpected
    /// evidence, and rejects conclusive outcomes observed before `claimed_at_ns` or observed/committed
    /// at/after lease expiry.
    pub fn commit_completion(
        self,
        completion: SandboxCompletion,
        now_ns: i64,
    ) -> Result<CommittedSandboxReceipt, OrderWriteError> {
        validate_bound_completion(&self.attempt, self.claimed_at_ns(), &completion, now_ns)?;
        Ok(CommittedSandboxReceipt {
            attempt: self.attempt,
            completion,
            committed_at_ns: now_ns,
        })
    }
}

/// Terminal sandbox receipt whose outcome is committed and immutable, awaiting claim cleanup.
#[derive(Debug)]
pub struct CommittedSandboxReceipt {
    attempt: SandboxAttempt,
    completion: SandboxCompletion,
    committed_at_ns: i64,
}

impl CommittedSandboxReceipt {
    /// Reconstruct a committed receipt from persisted SQLite columns, enforcing the
    /// same claim, evidence, cancellation, and lease invariants as live commits.
    pub fn from_stored(
        attempt: SandboxAttempt,
        completion: SandboxCompletion,
        committed_at_ns: i64,
    ) -> Result<Self, OrderWriteError> {
        if attempt.claim.is_some() || attempt.claimed_at_ns.is_some() {
            BoundSandboxClaim::open(attempt)?.commit_completion(completion, committed_at_ns)
        } else {
            SandboxIntent::open(attempt)?.finish_without_claim(completion, committed_at_ns)
        }
    }

    pub fn attempt(&self) -> &SandboxAttempt {
        &self.attempt
    }

    pub fn completion(&self) -> &SandboxCompletion {
        &self.completion
    }

    pub fn committed_at_ns(&self) -> i64 {
        self.committed_at_ns
    }

    pub fn cancel_requested(&self) -> bool {
        self.attempt.cancel_requested
    }

    /// Accept an exact retry after an unknown-write outcome; reject any differing stale completion.
    pub fn verify_idempotent_completion(
        &self,
        incoming: &SandboxCompletion,
    ) -> Result<(), OrderWriteError> {
        if &self.completion == incoming {
            Ok(())
        } else {
            Err(conflict())
        }
    }

    /// Mark the bound Kubernetes claim as released after cleanup, retaining cancellation state.
    pub fn release(self, released_at_ns: i64) -> Result<ReleasedSandboxReceipt, OrderWriteError> {
        let handle = self.attempt.claim.as_ref().ok_or_else(conflict)?;
        validate_claim_handle(&self.attempt, handle)?;
        if self.attempt.claimed_at_ns.is_none() {
            return Err(conflict());
        }
        Ok(ReleasedSandboxReceipt {
            attempt: self.attempt,
            completion: self.completion,
            committed_at_ns: self.committed_at_ns,
            released_at_ns,
        })
    }
}

/// Final released sandbox receipt after claim cleanup completes.
#[derive(Debug)]
pub struct ReleasedSandboxReceipt {
    attempt: SandboxAttempt,
    completion: SandboxCompletion,
    committed_at_ns: i64,
    released_at_ns: i64,
}

impl ReleasedSandboxReceipt {
    pub fn from_stored(
        attempt: SandboxAttempt,
        completion: SandboxCompletion,
        committed_at_ns: i64,
        released_at_ns: i64,
    ) -> Result<Self, OrderWriteError> {
        CommittedSandboxReceipt::from_stored(attempt, completion, committed_at_ns)?
            .release(released_at_ns)
    }

    pub fn attempt(&self) -> &SandboxAttempt {
        &self.attempt
    }

    pub fn completion(&self) -> &SandboxCompletion {
        &self.completion
    }

    pub fn committed_at_ns(&self) -> i64 {
        self.committed_at_ns
    }

    pub fn released_at_ns(&self) -> i64 {
        self.released_at_ns
    }

    pub fn cancel_requested(&self) -> bool {
        self.attempt.cancel_requested
    }
}

/// Wrapped enum classifying a stored `sandbox_receipts` row into its concrete typestate.
#[derive(Debug)]
pub enum StoredSandboxState {
    Intent(SandboxIntent),
    Bound(BoundSandboxClaim),
    Committed(CommittedSandboxReceipt),
    Released(ReleasedSandboxReceipt),
}

impl StoredSandboxState {
    pub fn decode(
        attempt: SandboxAttempt,
        completion: Option<SandboxCompletion>,
        committed_at_ns: Option<i64>,
        released_at_ns: Option<i64>,
    ) -> Result<Self, OrderWriteError> {
        match (completion, committed_at_ns, released_at_ns) {
            (Some(result), Some(committed_at_ns), Some(released_at_ns)) => {
                Ok(Self::Released(ReleasedSandboxReceipt::from_stored(
                    attempt,
                    result,
                    committed_at_ns,
                    released_at_ns,
                )?))
            }
            (Some(result), Some(committed_at_ns), None) => Ok(Self::Committed(
                CommittedSandboxReceipt::from_stored(attempt, result, committed_at_ns)?,
            )),
            (None, None, None) if attempt.claim.is_some() || attempt.claimed_at_ns.is_some() => {
                Ok(Self::Bound(BoundSandboxClaim::open(attempt)?))
            }
            (None, None, None) => Ok(Self::Intent(SandboxIntent::open(attempt)?)),
            (Some(_), None, _) | (None, Some(_), _) | (None, None, Some(_)) => Err(conflict()),
        }
    }

    pub fn attempt(&self) -> &SandboxAttempt {
        match self {
            Self::Intent(s) => s.attempt(),
            Self::Bound(s) => s.attempt(),
            Self::Committed(s) => s.attempt(),
            Self::Released(s) => s.attempt(),
        }
    }

    pub fn cancel_requested(&self) -> bool {
        match self {
            Self::Intent(s) => s.cancel_requested(),
            Self::Bound(s) => s.cancel_requested(),
            Self::Committed(s) => s.cancel_requested(),
            Self::Released(s) => s.cancel_requested(),
        }
    }

    pub fn into_receipt(self) -> Receipt {
        match self {
            Self::Intent(s) => (s.attempt, None, None),
            Self::Bound(s) => (s.attempt, None, None),
            Self::Committed(s) => (s.attempt, Some(s.completion), None),
            Self::Released(s) => (s.attempt, Some(s.completion), Some(s.released_at_ns)),
        }
    }
}

fn decode_pending_stored_columns(row: &SqliteRow) -> Result<Stored, sqlx::Error> {
    Ok((
        row.try_get::<String, _>(2)?,
        row.try_get::<Option<String>, _>(3)?,
        row.try_get::<Option<i64>, _>(4)?,
        row.try_get::<Option<i64>, _>(5)?,
    ))
}

fn decode_pending_row(row: &SqliteRow) -> Result<PendingSandboxClaimItem, sqlx::Error> {
    let rowid: i64 = row.try_get(0)?;
    let cursor = PendingSandboxCursor(rowid);
    let task_id = match row.try_get::<String, _>(1) {
        Ok(id) => id,
        Err(err) => {
            return Ok(PendingSandboxClaimItem::Invalid(
                InvalidPendingSandboxClaim {
                    cursor,
                    task_id: format!("<non-utf8 rowid={rowid}>"),
                    error: err.to_string(),
                },
            ));
        }
    };
    let stored = match decode_pending_stored_columns(row) {
        Ok(stored) => stored,
        Err(err) => {
            return Ok(PendingSandboxClaimItem::Invalid(
                InvalidPendingSandboxClaim {
                    cursor,
                    task_id,
                    error: err.to_string(),
                },
            ));
        }
    };
    Ok(match decode_stored_state(stored) {
        Ok(StoredSandboxState::Intent(s)) if s.attempt().task_id == task_id => {
            PendingSandboxClaimItem::valid(cursor, s.attempt, false)
        }
        Ok(StoredSandboxState::Bound(s)) if s.attempt().task_id == task_id => {
            PendingSandboxClaimItem::valid(cursor, s.attempt, false)
        }
        Ok(StoredSandboxState::Committed(s)) if s.attempt().task_id == task_id => {
            PendingSandboxClaimItem::valid(cursor, s.attempt, true)
        }
        Ok(StoredSandboxState::Released(_)) => {
            PendingSandboxClaimItem::Invalid(InvalidPendingSandboxClaim {
                cursor,
                task_id,
                error: "released sandbox receipt returned in pending page".to_owned(),
            })
        }
        Ok(other) => {
            let stored_id = other.attempt().task_id.clone();
            PendingSandboxClaimItem::Invalid(InvalidPendingSandboxClaim {
                cursor,
                error: format!(
                    "stored sandbox attempt task_id `{stored_id}` does not match row task_id `{task_id}`"
                ),
                task_id,
            })
        }
        Err(err) => PendingSandboxClaimItem::Invalid(InvalidPendingSandboxClaim {
            cursor,
            task_id,
            error: err.to_string(),
        }),
    })
}

impl OrderUpReadDb {
    /// The first terminal record survives release and duplicate delivery.
    pub async fn sandbox_receipt(&self, task_id: &str) -> Result<Option<Receipt>, sqlx::Error> {
        let row = sqlx::query_as::<_, Stored>(
            "SELECT attempt_json, completion_json, committed_at_ns, released_at_ns FROM sandbox_receipts
             WHERE task_id = ? AND kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)",
        )
        .bind(task_id)
        .fetch_optional(self.readers())
        .await?;
        row.map(|row| decode_stored_row(row).map(StoredSandboxState::into_receipt))
            .transpose()
    }

    /// Bound claims awaiting release, and unbound intents whose create
    /// outcome is still unknown.
    ///
    /// Paginates monotonically by SQLite `rowid` (`PendingSandboxCursor`).
    /// Invalid rows (including BLOB or invalid-UTF-8 `task_id` keys, SQLite
    /// column type mismatches, JSON errors, and typestate invariant violations)
    /// are isolated per row with their `rowid` cursor so pagination always
    /// advances past corrupted receipts without stalling valid sibling claims.
    pub async fn pending_sandbox_claims(
        &self,
        after: PendingSandboxCursor,
    ) -> Result<Vec<PendingSandboxClaimItem>, sqlx::Error> {
        let rows = sqlx::query(
            "SELECT rowid, task_id, attempt_json, completion_json, committed_at_ns, released_at_ns
             FROM sandbox_receipts
             WHERE released_at_ns IS NULL AND (claim_uid IS NOT NULL OR committed_at_ns IS NULL)
               AND rowid > ?
               AND kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
             ORDER BY rowid LIMIT 16",
        )
        .bind(after.0)
        .fetch_all(self.readers())
        .await?;
        rows.iter().map(decode_pending_row).collect()
    }

    /// Every dispatch recorded for one verification identity, oldest first.
    /// `prefix` is the identity part of the task ID, ending at the dispatch
    /// separator.
    pub async fn sandbox_dispatches(
        &self,
        prefix: &str,
    ) -> Result<Vec<(SandboxAttempt, Option<SandboxCompletion>)>, sqlx::Error> {
        let rows = sqlx::query_as::<_, Stored>(
            "SELECT attempt_json, completion_json, committed_at_ns, released_at_ns FROM sandbox_receipts
             WHERE substr(task_id, 1, length(?1)) = ?1
               AND kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
             ORDER BY json_extract(attempt_json, '$.started_at_ns'), task_id LIMIT 1024",
        )
        .bind(prefix)
        .fetch_all(self.readers())
        .await?;
        rows.into_iter()
            .map(|row| {
                let (attempt, result, _) = decode_stored_row(row)?.into_receipt();
                Ok((attempt, result))
            })
            .collect()
    }
}

/// Persist the owner's stop even when the verifier is between retries.
/// Committed outcomes are immutable. Their ordinary UID cleanup still runs.
pub(crate) async fn cancel_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<(), sqlx::Error> {
    // Controllers can still open databases predating the sandbox journal.
    if !sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sandbox_receipts')",
    )
    .fetch_one(&mut *conn)
    .await?
    {
        return Ok(());
    }
    sqlx::query(
        "UPDATE sandbox_receipts
         SET attempt_json = json_set(attempt_json, '$.cancel_requested', json('true'))
         WHERE committed_at_ns IS NULL
           AND kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id = 1)
           AND json_extract(attempt_json, '$.request.run_id') = ?",
    )
    .bind(run_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub(crate) async fn record(
    conn: &mut SqliteConnection,
    attempt: &SandboxAttempt,
    update: &SandboxUpdate,
    now: i64,
) -> Result<(), OrderWriteError> {
    let kitchen: String = sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id=1")
        .fetch_one(&mut *conn)
        .await?;
    let id = &attempt.task_id;
    let uid = attempt
        .claim
        .as_ref()
        .map(|h| validate_claim_handle(attempt, h))
        .transpose()?;

    // Bind the entire allowlisted input, UID and original deadline, including
    // on retries after an unknown sole-writer outcome.
    let previous = sqlx::query_as::<_, Stored>(
        "SELECT attempt_json, completion_json, committed_at_ns, released_at_ns FROM sandbox_receipts WHERE task_id=? AND kitchen_id=?",
    )
    .bind(id)
    .bind(&kitchen)
    .fetch_optional(&mut *conn)
    .await?
    .map(decode_stored_state)
    .transpose()?;

    // A stop may commit while the create response or worker result is in
    // flight. Keep the durable bit when binding the UID or finishing cleanup.
    // A stale intent must never authorize a POST, nor a stale pass a receipt.
    let preserve_cancel = previous
        .as_ref()
        .is_some_and(StoredSandboxState::cancel_requested)
        && !attempt.cancel_requested
        && matches!(
            update,
            SandboxUpdate::Claimed | SandboxUpdate::Finished(_) | SandboxUpdate::Released
        );
    let effective_cancel = attempt.cancel_requested || preserve_cancel;
    let handle = attempt.claim.as_ref();

    if let Some(stored_state) = previous {
        if matches!(update, SandboxUpdate::CancelRequested) {
            let original = stored_state.attempt();
            if !(attempts_match_core(original, attempt)
                && attempt.cancel_requested
                && original.claim == attempt.claim
                && original.claimed_at_ns == attempt.claimed_at_ns)
            {
                return Err(conflict());
            }
            let updated_attempt = match stored_state {
                StoredSandboxState::Intent(intent) => intent.request_cancel().attempt,
                StoredSandboxState::Bound(bound) => bound.request_cancel().attempt,
                StoredSandboxState::Committed(_) | StoredSandboxState::Released(_) => {
                    return Err(conflict())
                }
            };
            sqlx::query(
                "UPDATE sandbox_receipts SET attempt_json=? WHERE task_id=? AND kitchen_id=?",
            )
            .bind(encode_json(&updated_attempt)?)
            .bind(id)
            .bind(&kitchen)
            .execute(&mut *conn)
            .await?;
            return Ok(());
        }

        // The only identity change allowed is binding the claim found or
        // created for an unbound intent. Every other field stays fixed.
        let original = stored_state.attempt();
        let binds_intent = matches!(update, SandboxUpdate::Claimed)
            && matches!(stored_state, StoredSandboxState::Intent(_))
            && handle.is_some()
            && attempt_matches_unbound_intent(original, attempt, effective_cancel);
        if !attempts_equal_with_cancel(original, attempt, effective_cancel) && !binds_intent {
            return Err(conflict());
        }

        match (stored_state, update) {
            (StoredSandboxState::Intent(_), SandboxUpdate::Intent) => return Ok(()),
            (StoredSandboxState::Bound(_), SandboxUpdate::Claimed) if !binds_intent => {
                return Ok(())
            }
            (StoredSandboxState::Committed(_), SandboxUpdate::Claimed)
            | (StoredSandboxState::Released(_), SandboxUpdate::Claimed)
                if !binds_intent =>
            {
                return Ok(())
            }
            (StoredSandboxState::Intent(intent), SandboxUpdate::Claimed) => {
                let claim = handle.cloned().ok_or_else(conflict)?;
                let claimed_at = attempt.claimed_at_ns.ok_or_else(conflict)?;
                let bound = intent.bind_claim(claim, claimed_at)?;
                sqlx::query("UPDATE sandbox_receipts SET attempt_json=? WHERE task_id=?")
                    .bind(encode_json(bound.attempt())?)
                    .bind(id)
                    .execute(&mut *conn)
                    .await?;
            }
            (
                StoredSandboxState::Bound(bound),
                SandboxUpdate::Observed {
                    placement,
                    observed_at_ns,
                },
            ) => {
                bound.observe_placement(placement, *observed_at_ns, now)?;
            }
            (_, SandboxUpdate::Observed { .. }) => return Err(conflict()),
            (StoredSandboxState::Committed(committed), SandboxUpdate::Finished(incoming)) => {
                return committed.verify_idempotent_completion(incoming);
            }
            (StoredSandboxState::Released(released_rcpt), SandboxUpdate::Finished(incoming)) => {
                return if released_rcpt.completion() == incoming {
                    Ok(())
                } else {
                    Err(conflict())
                };
            }
            (StoredSandboxState::Bound(bound), SandboxUpdate::Finished(incoming)) => {
                validate_bound_completion(bound.attempt(), bound.claimed_at_ns(), incoming, now)?;
            }
            (StoredSandboxState::Intent(intent), SandboxUpdate::Finished(incoming)) => {
                validate_finish_without_claim(intent.attempt(), incoming)?;
            }
            (StoredSandboxState::Released(_), SandboxUpdate::Released) => return Ok(()),
            (StoredSandboxState::Committed(committed), SandboxUpdate::Released) => {
                let _released = committed.release(now)?;
            }
            (_, SandboxUpdate::Released) => return Err(conflict()),
            (_, SandboxUpdate::Intent) => return Ok(()),
            (_, SandboxUpdate::Claimed) => return Err(conflict()),
            (_, SandboxUpdate::CancelRequested) => unreachable!(),
        }
    } else {
        match update {
            SandboxUpdate::Claimed => {
                validate_bound_claim(attempt)?;
            }
            SandboxUpdate::Intent => {
                validate_intent(attempt)?;
                // Serialize the pre-POST intent with request_cancel in either order.
                // Standalone PR checks have their own verification UUID and no run row.
                if let Some(run_id) = attempt.request["run_id"].as_str() {
                    let stale: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM runs WHERE id = ?
                           AND (cancel = 1 OR stage <> 'checking' OR attempt IS NOT ?))",
                    )
                    .bind(run_id)
                    .bind(attempt.request["attempt"].as_i64())
                    .fetch_one(&mut *conn)
                    .await?;
                    if stale {
                        return Err(conflict());
                    }
                }
            }
            SandboxUpdate::Finished(result) => {
                validate_intent(attempt)?;
                validate_finish_without_claim(attempt, result)?;
            }
            SandboxUpdate::CancelRequested
            | SandboxUpdate::Observed { .. }
            | SandboxUpdate::Released => return Err(conflict()),
        }
        sqlx::query("INSERT INTO sandbox_receipts(task_id,kitchen_id,attempt_json) VALUES (?,?,?)")
            .bind(id)
            .bind(&kitchen)
            .bind(encode_json(attempt)?)
            .execute(&mut *conn)
            .await?;
    }
    if matches!(update, SandboxUpdate::Intent) {
        // Nothing has been requested from the cluster yet. Observers see the
        // claim only once it is bound.
        return Ok(());
    }

    let request = &attempt.request;
    let event = |kind: &str, interval: &str, at: i64, result: Option<&SandboxCompletion>| {
        // An end event bearing a UID marks a claim released. Keep it on
        // the verify start and cleanup events only, even if DELETE fails.
        let release = interval == "cleanup";
        let reason = result.map(|r| r.outcome);
        json!({
            "schema_version":controller_events::SCHEMA_VERSION, "observer":"verifier", "kind":kind,
            "source_event_id":format!("{id}/{interval}/{kind}"), "interval_id":format!("{id}/{interval}"),
            "kitchen_id":kitchen, "repo":request["repository"], "run_id":request["run_id"],
            "attempt":request["attempt"], "candidate_sha":request["head"], "target_sha":request["base"],
            "gate":request["phase"], "source_time_ns":at,
            "payload":{
                "interval_kind":interval, "runtime":"remote", "role":"verifier",
                "claim_name":handle.map(|h| &h.claim_name), "lease_expires_at_ns":attempt.lease_expires_at_ns,
                "claim_uid":if release || kind == "start" { uid } else { None },
                "stage":request["phase"], "worker":result.and_then(|r| r.worker.as_ref()),
                "node_name":result.and_then(|r| r.node_name.as_ref()),
                "exit_code":result.and_then(|r| r.exit_code),
                "end_reason":reason, "failure_category":reason.filter(|v| *v != SandboxDisposition::Passed)
            }
        })
    };
    let events = match update {
        SandboxUpdate::Intent | SandboxUpdate::CancelRequested => return Ok(()),
        SandboxUpdate::Claimed => {
            let mut start = event(
                "start",
                "verify",
                attempt.claimed_at_ns.ok_or_else(conflict)?,
                None,
            );
            start["payload"]["status"] = json!("queued");
            vec![start]
        }
        SandboxUpdate::Observed {
            placement,
            observed_at_ns,
        } => {
            // Preserve alphabetical key order (`node_name`, `running`, `waiting_reason`,
            // `worker`) matching prior `json!(placement)` storage so text comparison
            // against pre-upgrade rows does not trigger spurious heartbeats.
            #[derive(serde::Serialize)]
            struct CanonicalPlacement<'a> {
                node_name: &'a Option<String>,
                running: bool,
                waiting_reason: &'a Option<String>,
                worker: &'a Option<String>,
            }
            let canonical_placement = CanonicalPlacement {
                node_name: &placement.node_name,
                running: placement.running,
                waiting_reason: &placement.waiting_reason,
                worker: &placement.worker,
            };
            // The attempt including claim UID and original lease matched above.
            // Do not let delayed delivery regress placement or revive a completed claim.
            let changed = sqlx::query(
                "UPDATE sandbox_receipts SET placement_at_ns=?1,placement_json=?2
                 WHERE task_id=?3 AND completion_json IS NULL AND
                    (placement_at_ns IS NULL OR (placement_at_ns < ?1 AND
                     (placement_json != ?2 OR placement_at_ns <= ?4)))",
            )
            .bind(observed_at_ns)
            .bind(encode_json(&canonical_placement)?)
            .bind(id)
            .bind(observed_at_ns.saturating_sub(PLACEMENT_REFRESH_NS))
            .execute(&mut *conn)
            .await?;
            if changed.rows_affected() == 0 {
                return Ok(());
            }
            let mut heartbeat = event("heartbeat", "verify", *observed_at_ns, None);
            heartbeat["source_event_id"] = json!(format!("{id}/verify/heartbeat/{observed_at_ns}"));
            let payload = &mut heartbeat["payload"];
            payload["claim_uid"] = json!(uid);
            payload["worker"] = json!(placement.worker);
            payload["node_name"] = json!(placement.node_name);
            payload["queue_reason"] = json!(placement.waiting_reason);
            payload["status"] = json!(if placement.running {
                "active"
            } else {
                "queued"
            });
            vec![heartbeat]
        }
        SandboxUpdate::Finished(result) => {
            sqlx::query(
                "UPDATE sandbox_receipts SET completion_json=?, committed_at_ns=? WHERE task_id=?",
            )
            .bind(encode_json(result)?)
            .bind(now)
            .bind(id)
            .execute(&mut *conn)
            .await?;
            // A quota refusal never started a worker. Keep the durable dispatch
            // record without inventing an end for a nonexistent verify interval.
            if handle.is_none() && result.outcome == SandboxDisposition::Deferred {
                return Ok(());
            }
            let mut events = vec![event("end", "verify", result.observed_at_ns, Some(result))];
            if handle.is_some() {
                events.push(event("start", "cleanup", now, Some(result)));
            }
            events
        }
        SandboxUpdate::Released => {
            sqlx::query("UPDATE sandbox_receipts SET released_at_ns=? WHERE task_id=?")
                .bind(now)
                .bind(id)
                .execute(&mut *conn)
                .await?;
            vec![event("end", "cleanup", now, None)]
        }
    };
    let events_bytes =
        serde_json::to_vec(&events).map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
    let events = controller_events::decode_batch(&events_bytes)
        .and_then(|batch| batch.authorize(controller_events::ObserverScope::owner(kitchen)))
        .map_err(|err| OrderUpError::InvalidInput(err.to_string()))?;
    events.ingest(conn, now).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OrderUpWriteDb;
    use order_up_core::sandbox::SandboxCreate;
    use tempfile::TempDir;
    use uuid::Uuid;

    fn sample_intent(task_id: &str, run_id: &str, now: i64) -> SandboxAttempt {
        SandboxAttempt {
            task_id: task_id.to_owned(),
            request: json!({
                "run_id": run_id,
                "attempt": 1,
                "phase": "quick",
                "repository": "example/demo",
                "head": "a".repeat(40),
                "base": "b".repeat(40),
                "stage_hash": "c".repeat(64),
                "profile_hash": "d".repeat(64)
            }),
            started_at_ns: now,
            lease_expires_at_ns: now + 120_000_000_000,
            create: Some(SandboxCreate {
                namespace: "kitchen".to_owned(),
                template: "verify".to_owned(),
                marker: Uuid::new_v4(),
            }),
            cancel_requested: false,
            claim: None,
            claimed_at_ns: None,
        }
    }

    fn valid_claim(task_id: &str, uid: &str) -> WorkerTaskHandle {
        WorkerTaskHandle {
            claim_name: format!("worker-{task_id}"),
            task_id: task_id.to_owned(),
            namespace: "kitchen".to_owned(),
            claim_uid: Some(uid.to_owned()),
            sandbox_name: None,
        }
    }

    fn passed_completion(observed_at_ns: i64) -> SandboxCompletion {
        SandboxCompletion {
            outcome: SandboxDisposition::Passed,
            observed_at_ns,
            worker: Some("worker-1".to_owned()),
            node_name: Some("node-1".to_owned()),
            exit_code: Some(0),
            evidence: Some(json!({"passed": true})),
        }
    }

    fn cancelled_completion(observed_at_ns: i64) -> SandboxCompletion {
        SandboxCompletion {
            outcome: SandboxDisposition::Cancelled,
            observed_at_ns,
            worker: None,
            node_name: None,
            exit_code: None,
            evidence: None,
        }
    }

    #[test]
    fn typestate_binds_uid_retains_cancel_and_rejects_invalid_transitions() {
        let now = 1_000_000_000;
        let raw = sample_intent("verify-1", "run-1", now);

        // Unbound intent rejects conclusive completion directly.
        let intent = SandboxIntent::open(raw.clone()).unwrap();
        assert!(intent
            .finish_without_claim(passed_completion(now + 10), now + 10)
            .is_err());

        // Binding rejects missing UID, wrong namespace, or wrong claim_name.
        let bad_uid = WorkerTaskHandle {
            claim_uid: None,
            ..valid_claim("verify-1", "uid-1")
        };
        assert!(SandboxIntent::open(raw.clone())
            .unwrap()
            .bind_claim(bad_uid, now + 5)
            .is_err());
        let bad_ns = WorkerTaskHandle {
            namespace: "other".to_owned(),
            ..valid_claim("verify-1", "uid-1")
        };
        assert!(SandboxIntent::open(raw.clone())
            .unwrap()
            .bind_claim(bad_ns, now + 5)
            .is_err());

        // Cancellation set on intent is monotonically retained through bind, commit, and release.
        let cancelled_intent = SandboxIntent::open(raw.clone()).unwrap().request_cancel();
        let bound = cancelled_intent
            .bind_claim(valid_claim("verify-1", "uid-1"), now + 5)
            .unwrap();
        assert!(bound.cancel_requested());
        assert_eq!(bound.claim_uid(), "uid-1");
        // Cancelled bound claim rejects Passed outcome.
        assert!(SandboxIntent::open(raw.clone())
            .unwrap()
            .request_cancel()
            .bind_claim(valid_claim("verify-1", "uid-1"), now + 5)
            .unwrap()
            .commit_completion(passed_completion(now + 10), now + 10)
            .is_err());

        let committed = bound
            .commit_completion(cancelled_completion(now + 10), now + 10)
            .unwrap();
        assert!(committed.cancel_requested());
        assert!(committed
            .verify_idempotent_completion(&cancelled_completion(now + 10))
            .is_ok());
        assert!(committed
            .verify_idempotent_completion(&passed_completion(now + 10))
            .is_err());

        let released = committed.release(now + 20).unwrap();
        assert!(released.cancel_requested());
        assert_eq!(released.released_at_ns(), now + 20);
    }

    #[tokio::test]
    async fn recovery_stop_during_create_retains_cancellation_through_cleanup() {
        let dir = TempDir::new().unwrap();
        let (db, writer) = OrderUpWriteDb::open(&dir.path().join("db.sqlite3"), 32, None)
            .await
            .unwrap();
        let read = db.read_handle();
        let run_id = db
            .insert_run(crate::InsertRunRequest {
                run_id: Some("run-stop-create".to_owned()),
                issue_id: 901,
                identifier: "STOP-901".to_owned(),
                title: "Stop during create".to_owned(),
                instructions: "Verify cancellation retention".to_owned(),
                fingerprint: "fp-stop-901".to_owned(),
                target_id: "order-up".to_owned(),
                profile_hash: "prof-hash-1".to_owned(),
                stage_id: String::new(),
                stage_hash: Some("stage-hash-1".to_owned()),
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "checking".to_owned(),
                initial_summary: "Checking".to_owned(),
            })
            .await
            .unwrap()
            .run_id;
        let now = db.now().unix_timestamp_nanos() as i64;
        let mut attempt = sample_intent("verify-stop-create", &run_id, now);

        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Intent)
            .await
            .unwrap();

        // Owner stop arrives while Kubernetes POST is in flight.
        db.request_cancel(run_id).await.unwrap();
        let (saved, _, _) = read
            .sandbox_receipt(&attempt.task_id)
            .await
            .unwrap()
            .unwrap();
        assert!(saved.cancel_requested);

        // Caller learns concrete UID after stop; bind succeeds while retaining cancel_requested.
        attempt.claim = Some(valid_claim(&attempt.task_id, "uid-stop-1"));
        attempt.claimed_at_ns = Some(now + 1_000);
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();
        let (after_bind, _, _) = read
            .sandbox_receipt(&attempt.task_id)
            .await
            .unwrap()
            .unwrap();
        assert!(after_bind.cancel_requested);
        assert_eq!(
            after_bind
                .claim
                .as_ref()
                .and_then(|c| c.claim_uid.as_deref()),
            Some("uid-stop-1")
        );

        // Late Passed result is rejected; Cancelled commits and survives Released cleanup.
        assert!(db
            .record_sandbox_update(
                attempt.clone(),
                SandboxUpdate::Finished(passed_completion(now + 2_000)),
            )
            .await
            .is_err());
        let cancel_res = cancelled_completion(now + 2_500);
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Finished(cancel_res.clone()))
            .await
            .unwrap();
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Released)
            .await
            .unwrap();

        let (final_attempt, final_comp, released_at) = read
            .sandbox_receipt(&attempt.task_id)
            .await
            .unwrap()
            .unwrap();
        assert!(final_attempt.cancel_requested);
        assert_eq!(final_comp, Some(cancel_res));
        assert!(released_at.is_some());

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn recovery_unknown_write_retries_are_idempotent_and_stale_completions_rejected() {
        let dir = TempDir::new().unwrap();
        let (db, writer) = OrderUpWriteDb::open(&dir.path().join("db.sqlite3"), 32, None)
            .await
            .unwrap();
        let now = db.now().unix_timestamp_nanos() as i64;
        let mut attempt = sample_intent("verify-retry", "run-retry", now);

        // Duplicate Intent retry after ambiguous write succeeds idempotently.
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Intent)
            .await
            .unwrap();
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Intent)
            .await
            .unwrap();

        // Bind concrete UID and replay Claimed idempotently.
        attempt.claim = Some(valid_claim(&attempt.task_id, "uid-retry-1"));
        attempt.claimed_at_ns = Some(now + 1_000);
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();

        // Conflicting UID is rejected.
        let mut wrong_uid = attempt.clone();
        wrong_uid.claim.as_mut().unwrap().claim_uid = Some("uid-different".to_owned());
        assert!(db
            .record_sandbox_update(
                wrong_uid,
                SandboxUpdate::Finished(passed_completion(now + 2_000)),
            )
            .await
            .is_err());

        // Expired lease conclusive completion is rejected.
        let expired = passed_completion(attempt.lease_expires_at_ns);
        assert!(db
            .record_sandbox_update(attempt.clone(), SandboxUpdate::Finished(expired))
            .await
            .is_err());

        // Commit valid Passed completion, replay idempotently, and reject differing stale completion.
        let ok_comp = passed_completion(now + 2_000);
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Finished(ok_comp.clone()))
            .await
            .unwrap();
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Finished(ok_comp))
            .await
            .unwrap();
        assert!(db
            .record_sandbox_update(
                attempt.clone(),
                SandboxUpdate::Finished(cancelled_completion(now + 3_000)),
            )
            .await
            .is_err());

        // Release and replay Released idempotently.
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Released)
            .await
            .unwrap();
        db.record_sandbox_update(attempt, SandboxUpdate::Released)
            .await
            .unwrap();

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[test]
    fn commit_completion_rejects_conclusive_observation_before_claim_time() {
        let now = 1_000_000_000;
        let raw = sample_intent("verify-early-obs", "run-early-obs", now);
        let bound = SandboxIntent::open(raw)
            .unwrap()
            .bind_claim(valid_claim("verify-early-obs", "uid-early-1"), now + 100)
            .unwrap();

        // Conclusive result observed before `claimed_at_ns` must be rejected.
        assert!(bound
            .commit_completion(passed_completion(now + 99), now + 150)
            .is_err());

        // Conclusive result observed at `claimed_at_ns` is valid.
        let raw2 = sample_intent("verify-early-obs", "run-early-obs", now);
        let committed = SandboxIntent::open(raw2)
            .unwrap()
            .bind_claim(valid_claim("verify-early-obs", "uid-early-1"), now + 100)
            .unwrap()
            .commit_completion(passed_completion(now + 100), now + 150)
            .unwrap();
        assert_eq!(committed.committed_at_ns(), now + 150);
    }

    #[test]
    fn stored_recovery_enforces_live_invariants_and_stored_committed_at_ns() {
        let now = 1_000_000_000;
        let unbound = sample_intent("verify-recover", "run-recover", now);
        let bound = SandboxIntent::open(unbound.clone())
            .unwrap()
            .bind_claim(valid_claim("verify-recover", "uid-recover-1"), now + 50)
            .unwrap()
            .attempt()
            .clone();

        // Unbound attempt with conclusive completion (with or without evidence) is rejected.
        assert!(CommittedSandboxReceipt::from_stored(
            unbound.clone(),
            passed_completion(now + 60),
            now + 70,
        )
        .is_err());
        let mut passed_no_evidence = passed_completion(now + 60);
        passed_no_evidence.evidence = None;
        assert!(CommittedSandboxReceipt::from_stored(
            unbound.clone(),
            passed_no_evidence.clone(),
            now + 70,
        )
        .is_err());

        // Bound attempt with missing evidence on conclusive outcome is rejected on Committed & Released.
        assert!(CommittedSandboxReceipt::from_stored(
            bound.clone(),
            passed_no_evidence.clone(),
            now + 70,
        )
        .is_err());
        assert!(ReleasedSandboxReceipt::from_stored(
            bound.clone(),
            passed_no_evidence,
            now + 70,
            now + 80,
        )
        .is_err());

        // Bound cancelled attempt with Passed outcome is rejected on Committed & Released.
        let mut cancelled_bound = bound.clone();
        cancelled_bound.cancel_requested = true;
        assert!(CommittedSandboxReceipt::from_stored(
            cancelled_bound.clone(),
            passed_completion(now + 60),
            now + 70,
        )
        .is_err());
        assert!(ReleasedSandboxReceipt::from_stored(
            cancelled_bound,
            passed_completion(now + 60),
            now + 70,
            now + 80,
        )
        .is_err());

        // Conclusive completion observed before claimed_at_ns is rejected on recovery.
        assert!(CommittedSandboxReceipt::from_stored(
            bound.clone(),
            passed_completion(now + 49),
            now + 70,
        )
        .is_err());

        // Recovery uses stored committed_at_ns (not completion.observed_at_ns) for both value and lease check.
        let valid_state = StoredSandboxState::decode(
            bound.clone(),
            Some(passed_completion(now + 60)),
            Some(now + 75),
            None,
        )
        .unwrap();
        match valid_state {
            StoredSandboxState::Committed(rcpt) => assert_eq!(rcpt.committed_at_ns(), now + 75),
            other => panic!("expected Committed, got {other:?}"),
        }
        // Stored committed_at_ns at lease expiry is rejected even though observed_at_ns is before expiry.
        assert!(StoredSandboxState::decode(
            bound.clone(),
            Some(passed_completion(now + 60)),
            Some(bound.lease_expires_at_ns),
            None,
        )
        .is_err());
        assert!(StoredSandboxState::decode(
            bound.clone(),
            Some(passed_completion(now + 60)),
            Some(bound.lease_expires_at_ns),
            Some(bound.lease_expires_at_ns + 10),
        )
        .is_err());

        // Inconsistent completion / committed_at_ns / released_at_ns presence is rejected.
        assert!(StoredSandboxState::decode(
            bound.clone(),
            Some(passed_completion(now + 60)),
            None,
            None,
        )
        .is_err());
        assert!(StoredSandboxState::decode(
            bound.clone(),
            Some(passed_completion(now + 60)),
            None,
            Some(now + 80),
        )
        .is_err());
        assert!(StoredSandboxState::decode(bound.clone(), None, Some(now + 70), None).is_err());
        assert!(StoredSandboxState::decode(bound, None, None, Some(now + 80)).is_err());
    }

    #[tokio::test]
    async fn read_paths_reject_corrupted_stored_sandbox_rows() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("corrupt.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let read = db.read_handle();
        let now = db.now().unix_timestamp_nanos() as i64;
        let attempt = sample_intent("verify-corrupt", "run-corrupt", now);

        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Intent)
            .await
            .unwrap();

        // Corrupt the stored row directly in SQLite: unbound intent with Passed completion and no evidence.
        let mut corrupt_comp = passed_completion(now + 10);
        corrupt_comp.evidence = None;
        // Corrupt a second bound row so committed_at_ns >= lease_expires_at_ns while observed_at_ns is valid.
        let mut bound_attempt = sample_intent("verify-corrupt-bound", "run-corrupt-bound", now);
        bound_attempt.claim = Some(valid_claim(&bound_attempt.task_id, "uid-corrupt-1"));
        bound_attempt.claimed_at_ns = Some(now + 5);
        db.record_sandbox_update(bound_attempt.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        sqlx::query(
            "UPDATE sandbox_receipts SET completion_json = ?, committed_at_ns = ? WHERE task_id = ?",
        )
        .bind(json!(&corrupt_comp).to_string())
        .bind(now + 20)
        .bind(&attempt.task_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE sandbox_receipts SET completion_json = ?, committed_at_ns = ? WHERE task_id = ?",
        )
        .bind(json!(passed_completion(now + 10)).to_string())
        .bind(bound_attempt.lease_expires_at_ns)
        .bind(&bound_attempt.task_id)
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        assert!(read.sandbox_receipt(&attempt.task_id).await.is_err());
        assert!(read.sandbox_dispatches("verify-corrupt").await.is_err());
        assert!(read.sandbox_receipt(&bound_attempt.task_id).await.is_err());

        // `pending_sandbox_claims` isolates the corrupted bound row as `Invalid` instead of
        // failing the entire page.
        let pending = read
            .pending_sandbox_claims(PendingSandboxCursor::start())
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        match &pending[0] {
            PendingSandboxClaimItem::Invalid(invalid) => {
                assert!(invalid.cursor > PendingSandboxCursor::start());
                assert_eq!(invalid.task_id, bound_attempt.task_id);
                assert!(!invalid.error.is_empty());
            }
            other => panic!("expected Invalid pending claim, got {other:?}"),
        }

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn pending_sandbox_claims_isolates_invalid_row_between_valid_siblings() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("sandwich.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let read = db.read_handle();
        let now = db.now().unix_timestamp_nanos() as i64;

        let mut claim_a = sample_intent("verify-a", "run-a", now);
        claim_a.claim = Some(valid_claim("verify-a", "uid-a"));
        claim_a.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(claim_a.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();
        db.record_sandbox_update(
            claim_a.clone(),
            SandboxUpdate::Finished(passed_completion(now + 20)),
        )
        .await
        .unwrap();

        let mut claim_b = sample_intent("verify-b", "run-b", now);
        claim_b.claim = Some(valid_claim("verify-b", "uid-b"));
        claim_b.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(claim_b.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();

        let mut claim_c = sample_intent("verify-c", "run-c", now);
        claim_c.claim = Some(valid_claim("verify-c", "uid-c"));
        claim_c.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(claim_c.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();
        db.record_sandbox_update(
            claim_c.clone(),
            SandboxUpdate::Finished(passed_completion(now + 20)),
        )
        .await
        .unwrap();

        // Corrupt the middle row (`verify-b`) with a committed_at_ns at lease expiry.
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        sqlx::query(
            "UPDATE sandbox_receipts SET completion_json = ?, committed_at_ns = ? WHERE task_id = ?",
        )
        .bind(json!(passed_completion(now + 20)).to_string())
        .bind(claim_b.lease_expires_at_ns)
        .bind("verify-b")
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let page = read
            .pending_sandbox_claims(PendingSandboxCursor::start())
            .await
            .unwrap();
        assert_eq!(page.len(), 3);
        assert!(page[0].cursor() < page[1].cursor());
        assert!(page[1].cursor() < page[2].cursor());
        assert_eq!(
            page[0],
            PendingSandboxClaimItem::valid(page[0].cursor(), claim_a, true)
        );
        match &page[1] {
            PendingSandboxClaimItem::Invalid(invalid) => {
                assert_eq!(invalid.task_id, "verify-b");
                assert!(!invalid.error.is_empty());
            }
            other => panic!("expected Invalid middle row, got {other:?}"),
        }
        assert_eq!(
            page[2],
            PendingSandboxClaimItem::valid(page[2].cursor(), claim_c.clone(), true)
        );

        // Advancing cursor past the bad row yields only the remaining valid sibling.
        let after_bad = read.pending_sandbox_claims(page[1].cursor()).await.unwrap();
        assert_eq!(
            after_bad,
            vec![PendingSandboxClaimItem::valid(
                page[2].cursor(),
                claim_c,
                true
            )]
        );

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn pending_sandbox_claims_isolates_column_type_mismatch_between_valid_siblings() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("column-type-mismatch.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let read = db.read_handle();
        let now = db.now().unix_timestamp_nanos() as i64;

        let mut claim_a = sample_intent("verify-type-a", "run-type-a", now);
        claim_a.claim = Some(valid_claim("verify-type-a", "uid-type-a"));
        claim_a.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(claim_a.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();
        db.record_sandbox_update(
            claim_a.clone(),
            SandboxUpdate::Finished(passed_completion(now + 20)),
        )
        .await
        .unwrap();

        let mut claim_b = sample_intent("verify-type-b", "run-type-b", now);
        claim_b.claim = Some(valid_claim("verify-type-b", "uid-type-b"));
        claim_b.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(claim_b.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();

        let mut claim_c = sample_intent("verify-type-c", "run-type-c", now);
        claim_c.claim = Some(valid_claim("verify-type-c", "uid-type-c"));
        claim_c.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(claim_c.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();
        db.record_sandbox_update(
            claim_c.clone(),
            SandboxUpdate::Finished(passed_completion(now + 20)),
        )
        .await
        .unwrap();

        // Store nonnumeric TEXT in the INTEGER `committed_at_ns` column on the middle row.
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        sqlx::query(
            "UPDATE sandbox_receipts SET completion_json = ?, committed_at_ns = 'not-a-timestamp' WHERE task_id = ?",
        )
        .bind(json!(passed_completion(now + 20)).to_string())
        .bind("verify-type-b")
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let page = read
            .pending_sandbox_claims(PendingSandboxCursor::start())
            .await
            .unwrap();
        assert_eq!(page.len(), 3);
        assert!(page[0].cursor() < page[1].cursor());
        assert!(page[1].cursor() < page[2].cursor());
        assert_eq!(
            page[0],
            PendingSandboxClaimItem::valid(page[0].cursor(), claim_a, true)
        );
        match &page[1] {
            PendingSandboxClaimItem::Invalid(invalid) => {
                assert_eq!(invalid.task_id, "verify-type-b");
                assert!(!invalid.error.is_empty());
            }
            other => panic!("expected Invalid middle row on column type mismatch, got {other:?}"),
        }
        assert_eq!(
            page[2],
            PendingSandboxClaimItem::valid(page[2].cursor(), claim_c.clone(), true)
        );

        let after_bad = read.pending_sandbox_claims(page[1].cursor()).await.unwrap();
        assert_eq!(
            after_bad,
            vec![PendingSandboxClaimItem::valid(
                page[2].cursor(),
                claim_c,
                true
            )]
        );

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn pending_sandbox_claims_isolates_blob_task_id_and_advances_cursor() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("sandbox_blob_task_id.db");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let read = db.read_handle();

        let now = 1_700_000_000_000_000_000_i64;
        let mut claim_a = sample_intent("verify-blob-valid", "run-blob-valid", now);
        claim_a.claim = Some(valid_claim("verify-blob-valid", "uid-blob-valid"));
        claim_a.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(claim_a.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();

        let mut blob_target = sample_intent("verify-blob-target", "run-blob", now);
        blob_target.claim = Some(valid_claim("verify-blob-target", "uid-blob"));
        blob_target.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(blob_target, SandboxUpdate::Claimed)
            .await
            .unwrap();

        // Non-STRICT SQLite allows a BLOB in the TEXT primary key.
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        sqlx::query("UPDATE sandbox_receipts SET task_id = X'deadbeef' WHERE task_id = ?")
            .bind("verify-blob-target")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;

        let page = read
            .pending_sandbox_claims(PendingSandboxCursor::start())
            .await
            .unwrap();
        assert_eq!(page.len(), 2);
        assert_eq!(
            page[0],
            PendingSandboxClaimItem::valid(page[0].cursor(), claim_a, false)
        );
        match &page[1] {
            PendingSandboxClaimItem::Invalid(invalid) => {
                assert!(invalid.cursor > page[0].cursor());
                assert_eq!(
                    invalid.task_id,
                    format!("<non-utf8 rowid={}>", invalid.cursor.0)
                );
                assert!(!invalid.error.is_empty());
            }
            other => panic!("expected Invalid BLOB task_id row, got {other:?}"),
        }

        let tail = read.pending_sandbox_claims(page[1].cursor()).await.unwrap();
        assert!(tail.is_empty());

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn pending_sandbox_claims_advances_across_page_boundary_on_invalid_utf8_text_task_id() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("sandbox_invalid_utf8_page_boundary.db");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let read = db.read_handle();

        let now = 1_700_000_000_000_000_000_i64;
        let mut valid_first_15 = Vec::new();
        for idx in 1..=15 {
            let task_id = format!("verify-page-{idx:02}");
            let mut claim = sample_intent(&task_id, &format!("run-page-{idx:02}"), now);
            claim.claim = Some(valid_claim(&task_id, &format!("uid-page-{idx:02}")));
            claim.claimed_at_ns = Some(now + 10);
            db.record_sandbox_update(claim.clone(), SandboxUpdate::Claimed)
                .await
                .unwrap();
            valid_first_15.push(claim);
        }

        // Row #16: placeholder row whose `task_id` will be rewritten to invalid UTF-8 TEXT.
        let mut row_16 = sample_intent("verify-page-16-bad", "run-page-16", now);
        row_16.claim = Some(valid_claim("verify-page-16-bad", "uid-page-16"));
        row_16.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(row_16, SandboxUpdate::Claimed)
            .await
            .unwrap();

        // Row #17: valid claim on page 2.
        let mut row_17 = sample_intent("verify-page-17", "run-page-17", now);
        row_17.claim = Some(valid_claim("verify-page-17", "uid-page-17"));
        row_17.claimed_at_ns = Some(now + 10);
        db.record_sandbox_update(row_17.clone(), SandboxUpdate::Claimed)
            .await
            .unwrap();

        // Rewrite row #16's `task_id` to invalid UTF-8 bytes with TEXT storage class.
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        sqlx::query(
            "UPDATE sandbox_receipts SET task_id = CAST(X'fffe' AS TEXT) WHERE task_id = ?",
        )
        .bind("verify-page-16-bad")
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        // Page 1 returns 16 items: 15 valid claims followed by row #16 isolated as Invalid
        // with a strictly monotonic non-zero rowid cursor.
        let page1 = read
            .pending_sandbox_claims(PendingSandboxCursor::start())
            .await
            .unwrap();
        assert_eq!(page1.len(), 16);
        let mut prev_cursor = PendingSandboxCursor::start();
        for (item, expected) in page1[..15].iter().zip(valid_first_15.iter()) {
            assert!(item.cursor() > prev_cursor);
            prev_cursor = item.cursor();
            assert_eq!(
                item,
                &PendingSandboxClaimItem::valid(item.cursor(), expected.clone(), false)
            );
        }
        let last_cursor = match &page1[15] {
            PendingSandboxClaimItem::Invalid(invalid) => {
                assert!(invalid.cursor > prev_cursor);
                assert_eq!(
                    invalid.task_id,
                    format!("<non-utf8 rowid={}>", invalid.cursor.0)
                );
                assert!(!invalid.error.is_empty());
                invalid.cursor
            }
            other => {
                panic!("expected Invalid row #16 on invalid UTF-8 TEXT task_id, got {other:?}")
            }
        };

        // Page 2 advances past row #16 and returns row #17 Valid.
        let page2 = read.pending_sandbox_claims(last_cursor).await.unwrap();
        assert_eq!(page2.len(), 1);
        assert!(page2[0].cursor() > last_cursor);
        assert_eq!(
            page2[0],
            PendingSandboxClaimItem::valid(page2[0].cursor(), row_17, false)
        );

        // Page 3 is empty so reconcile cleanly resets its cursor.
        let page3 = read
            .pending_sandbox_claims(page2[0].cursor())
            .await
            .unwrap();
        assert!(page3.is_empty());

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }
}
