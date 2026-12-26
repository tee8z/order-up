//! Automatic, restart-safe recovery for a GitHub merge that is refused after the
//! Land Queue already verified, rebased and waited for the exact head.
//!
//! A refused `merge_pr` used to dequeue the entry unconditionally. Several refusals are
//! ordinary races (the base advanced after our rebase, a required check for the freshly
//! pushed head has not been reported yet, GitHub had a transient error) and must not cost
//! a reviewed change its queue slot. This module classifies the refusal, persists a bounded
//! retry budget with backoff and head provenance, and leaves permissions, branch protection,
//! review and verification untouched: every retry re-enters the normal gates.

use order_up_adapters::error::AdapterError;
use order_up_core::land_queue::{scrub_secrets, LandQueueEntry};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::LandQueueDeps;

/// Pending-check and transient-error retries before the entry is dequeued with context.
pub(crate) const MAX_MERGE_RETRIES: u32 = 12;
/// Base advances (rebase, reverify and re-wait cycles) before the entry is dequeued.
pub(crate) const MAX_BASE_ADVANCES: u32 = 5;
/// Authorized Paseo recoveries of one dequeued entry.
pub(crate) const MAX_RECOVERY_REQUESTS: u32 = 3;
const BACKOFF_BASE_SECS: i64 = 15;
const BACKOFF_MAX_SECS: i64 = 300;
const MAX_LINEAGE: usize = 12;

/// Card/reason prefixes. `MERGE_FAILED` is what legacy builds wrote for every refusal.
pub(crate) const LEGACY_PREFIX: &str = "MERGE_FAILED:";
pub(crate) const EXHAUSTED_PREFIX: &str = "MERGE_RECOVERY_EXHAUSTED:";
pub(crate) const DENIED_PREFIX: &str = "MERGE_DENIED:";

/// What a refused merge means for the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MergeFailure {
    /// The required check for this head is expected, pending or not yet reported.
    PendingChecks,
    /// GitHub or the network failed; nothing was learned about the change.
    Transient,
    /// The base (or an out-of-date requirement) moved after our rebase.
    BaseMoved,
    /// GitHub reports a merge conflict with the base.
    Conflict,
    /// A required check really failed.
    CheckFailed,
    /// Permission, branch protection or review policy refused the merge.
    Denied,
    /// `not mergeable` without a reason: the refreshed PR decides.
    Ambiguous,
    /// Unrecognized refusal; keeps the legacy dequeue.
    Other,
}

fn error_text(err: &anyhow::Error) -> (String, Option<&AdapterError>) {
    let adapter = err
        .chain()
        .find_map(|cause| cause.downcast_ref::<AdapterError>());
    (format!("{err:#}").to_ascii_lowercase(), adapter)
}

pub(crate) fn classify_merge_error(err: &anyhow::Error) -> MergeFailure {
    let (text, adapter) = error_text(err);
    // The hosted dry-run guard is a deliberate stop, never something to retry.
    if text.contains("dry_run_simulated") {
        return MergeFailure::Other;
    }
    if matches!(
        adapter,
        Some(AdapterError::Unavailable { .. } | AdapterError::Timeout { .. })
    ) {
        return MergeFailure::Transient;
    }
    let mentions_check = text.contains("status check") || text.contains("status checks");
    if mentions_check
        && (text.contains("is failing")
            || text.contains("are failing")
            || text.contains("has failed")
            || text.contains("were not successful")
            || text.contains("is failed"))
    {
        return MergeFailure::CheckFailed;
    }
    if mentions_check
        && (text.contains("expected")
            || text.contains("pending")
            || text.contains("in progress")
            || text.contains("waiting")
            || text.contains("have not succeeded")
            || text.contains("is required"))
    {
        return MergeFailure::PendingChecks;
    }
    if text.contains("head branch was modified")
        || text.contains("base branch was modified")
        || text.contains("not up to date")
        || text.contains("out of date")
        || (text.contains("head sha") && text.contains("didn't match"))
        || text.contains("behind the base")
    {
        return MergeFailure::BaseMoved;
    }
    if text.contains("merge conflict") || text.contains("conflicts with the base") {
        return MergeFailure::Conflict;
    }
    if text.contains("forbidden")
        || text.contains("http 403")
        || text.contains("http 401")
        || text.contains("status 403")
        || text.contains("status 401")
        || text.contains("\"status\":\"403\"")
        || text.contains("\"status\": \"403\"")
        || text.contains("\"status\":\"401\"")
        || text.contains("\"status\": \"401\"")
        || text.contains("resource not accessible")
        || text.contains("must have admin")
        || text.contains("not permitted")
        || text.contains("permission")
        || text.contains("approving review")
        || text.contains("review is required")
        || text.contains("protected branch")
        || text.contains("push rules")
        || text.contains("merge queue")
        || matches!(
            adapter,
            Some(AdapterError::Refused {
                status: Some(401 | 403),
                ..
            })
        )
    {
        return MergeFailure::Denied;
    }
    if text.contains("not mergeable") {
        return MergeFailure::Ambiguous;
    }
    if matches!(adapter, Some(AdapterError::Conflict { .. })) {
        // 409/422 from the merge endpoint is an optimistic-concurrency refusal.
        return MergeFailure::BaseMoved;
    }
    MergeFailure::Other
}

/// Durable per-entry recovery ledger (`land_merge_recovery:{id}`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MergeRecovery {
    /// Pending/transient retries spent.
    pub retries: u32,
    /// Base advances (rebase + reverify cycles) spent.
    pub advances: u32,
    /// Unix seconds before which the entry is not polled again.
    pub next_at: i64,
    pub first_at: i64,
    pub last_kind: String,
    pub last_error: String,
    /// Heads the controller has driven this entry through, oldest first (bounded).
    pub lineage: Vec<String>,
}

impl MergeRecovery {
    pub(crate) fn note_head(&mut self, head: &str) {
        if self.lineage.last().map(String::as_str) != Some(head) {
            self.lineage.push(head.to_owned());
            if self.lineage.len() > MAX_LINEAGE {
                self.lineage.remove(0);
            }
        }
    }

    pub(crate) fn backoff_secs(attempt: u32) -> i64 {
        (BACKOFF_BASE_SECS << attempt.saturating_sub(1).min(5)).min(BACKOFF_MAX_SECS)
    }
}

fn key(entry_id: i64) -> String {
    format!("land_merge_recovery:{entry_id}")
}

fn requests_key(entry_id: i64) -> String {
    format!("land_merge_recovery_requests:{entry_id}")
}

pub(crate) async fn load(deps: &LandQueueDeps, entry_id: i64) -> anyhow::Result<MergeRecovery> {
    Ok(deps
        .db
        .setting_value(&key(entry_id))
        .await?
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default())
}

pub(crate) async fn store(
    deps: &LandQueueDeps,
    entry_id: i64,
    state: &MergeRecovery,
) -> anyhow::Result<()> {
    deps.db
        .set_setting(key(entry_id), json!(state))
        .await
        .map_err(|e| anyhow::anyhow!("failed to persist merge recovery state: {e}"))
}

pub(crate) async fn clear(db: &order_up_db::OrderUpWriteDb, entry_id: i64) {
    let _ = db.delete_setting(key(entry_id)).await;
}

/// Authorized Paseo recoveries already spent on this entry; survives dequeue and merge.
pub(crate) async fn recovery_requests(db: &order_up_db::OrderUpWriteDb, entry_id: i64) -> u32 {
    db.setting_value(&requests_key(entry_id))
        .await
        .ok()
        .flatten()
        .and_then(|v| v.as_u64())
        .and_then(|n| u32::try_from(n).ok())
        .unwrap_or(0)
}

/// Whether a dequeued entry's recorded reason is one this module may safely recover from.
pub(crate) fn recoverable_reason(reason: &str) -> bool {
    reason.starts_with(LEGACY_PREFIX) || reason.starts_with(EXHAUSTED_PREFIX)
}

/// Best-effort card event for the Paseo thread bound to the entry's run. Never fails the landing.
pub(crate) async fn emit_event(
    db: &order_up_db::OrderUpWriteDb,
    entry: &LandQueueEntry,
    label: &str,
    summary: String,
    needs_attention: bool,
) {
    let Some(run_id) = entry.run_id.as_deref() else {
        return;
    };
    let Ok(Some(run)) = db.read_handle().run_by_id(run_id).await else {
        return;
    };
    let summary = scrub_secrets(&summary);
    let _ = db
        .append_run_thread_event(order_up_db::paseo_threads::AppendRunThreadEventRequest {
            run_id: run.id.clone(),
            event_id: format!(
                "run:{}:land-recovery:{}:{}:{}",
                run.id,
                entry.id,
                label,
                db.now().unix_timestamp_nanos()
            ),
            attempt: run.attempt,
            kind: if needs_attention {
                "landing_attention"
            } else {
                "landing_recovery"
            }
            .to_owned(),
            stage: "pr_open".to_owned(),
            summary,
            payload_json: json!({"entry_id": entry.id, "pr": entry.pr_number}).to_string(),
            record_in_history: needs_attention,
        })
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(status: u16, msg: &str) -> anyhow::Error {
        AdapterError::refused(Some(status), format!("GitHub HTTP {status}: {msg}")).into()
    }

    #[test]
    fn classifies_the_observed_staging_refusal_as_pending_checks() {
        let err = refused(
            405,
            "{\"message\":\"Required status check \\\"CI Result\\\" is expected.\"}",
        );
        assert_eq!(classify_merge_error(&err), MergeFailure::PendingChecks);
    }

    #[test]
    fn separates_failed_checks_races_conflicts_denials_and_transients() {
        assert_eq!(
            classify_merge_error(&refused(
                405,
                "Required status check \"CI Result\" is failing."
            )),
            MergeFailure::CheckFailed
        );
        assert_eq!(
            classify_merge_error(
                &AdapterError::conflict(
                    Some(409),
                    "Head branch was modified. Review and try the merge again."
                )
                .into()
            ),
            MergeFailure::BaseMoved
        );
        assert_eq!(
            classify_merge_error(&refused(
                405,
                "Head branch is not up to date with the base branch"
            )),
            MergeFailure::BaseMoved
        );
        assert_eq!(
            classify_merge_error(&refused(405, "Pull Request has merge conflicts")),
            MergeFailure::Conflict
        );
        assert_eq!(
            classify_merge_error(&refused(405, "At least 1 approving review is required")),
            MergeFailure::Denied
        );
        assert_eq!(
            classify_merge_error(&refused(403, "Resource not accessible by integration")),
            MergeFailure::Denied
        );
        assert_eq!(
            classify_merge_error(
                &AdapterError::unavailable_status(502, None, "bad gateway").into()
            ),
            MergeFailure::Transient
        );
        assert_eq!(
            classify_merge_error(&refused(405, "Pull Request is not mergeable")),
            MergeFailure::Ambiguous
        );
        assert_eq!(
            classify_merge_error(&anyhow::anyhow!("something else")),
            MergeFailure::Other
        );
        // An unrelated substring like "403" or "401" inside a commit SHA must not
        // misclassify an unrecognized or non-denied refusal as MergeFailure::Denied.
        assert_eq!(
            classify_merge_error(&refused(
                405,
                "Merge refused for commit deadbeef40301234567890abcdef401012345678"
            )),
            MergeFailure::Other
        );
        assert_eq!(
            classify_merge_error(&refused(
                405,
                "Head SHA deadbeef40301234567890abcdef401012345678 didn't match"
            )),
            MergeFailure::BaseMoved
        );
    }

    #[test]
    fn backoff_is_exponential_and_capped_and_lineage_is_bounded() {
        assert_eq!(MergeRecovery::backoff_secs(1), 15);
        assert_eq!(MergeRecovery::backoff_secs(2), 30);
        assert_eq!(MergeRecovery::backoff_secs(50), 300);
        let mut state = MergeRecovery::default();
        for i in 0..40 {
            state.note_head(&format!("{i:040}"));
            state.note_head(&format!("{i:040}"));
        }
        assert_eq!(state.lineage.len(), MAX_LINEAGE);
    }

    #[test]
    fn only_legacy_and_exhausted_reasons_are_recoverable() {
        assert!(recoverable_reason("MERGE_FAILED: HTTP 405"));
        assert!(recoverable_reason("MERGE_RECOVERY_EXHAUSTED: gave up"));
        assert!(!recoverable_reason("MERGE_DENIED: forbidden"));
        assert!(!recoverable_reason("CHECKS_FAILED: expected"));
        assert!(!recoverable_reason(
            "Branch received new commits after queueing"
        ));
    }
}
