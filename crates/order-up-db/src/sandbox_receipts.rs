//! Trusted verifier handoff and derived telemetry share one writer transaction.
use crate::{controller_events, OrderUpReadDb, OrderWriteError};
use order_up_core::sandbox::{
    SandboxAttempt, SandboxCompletion, SandboxDisposition, SandboxUpdate, PLACEMENT_REFRESH_NS,
};
use order_up_core::OrderUpError;
use serde_json::json;
use sqlx::SqliteConnection;

type Stored = (String, Option<String>, Option<i64>);
type Receipt = (SandboxAttempt, Option<SandboxCompletion>, Option<i64>);

fn decode<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, sqlx::Error> {
    serde_json::from_str(text).map_err(|e| sqlx::Error::Decode(Box::new(e)))
}

fn receipt((attempt, result, released): Stored) -> Result<Receipt, sqlx::Error> {
    Ok((
        decode(&attempt)?,
        result.as_deref().map(decode).transpose()?,
        released,
    ))
}

impl OrderUpReadDb {
    /// The first terminal record survives release and duplicate delivery.
    pub async fn sandbox_receipt(&self, task_id: &str) -> Result<Option<Receipt>, sqlx::Error> {
        let row = sqlx::query_as::<_, Stored>(
            "SELECT attempt_json, completion_json, released_at_ns FROM sandbox_receipts
             WHERE task_id = ? AND kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)",
        ).bind(task_id).fetch_optional(self.readers()).await?;
        row.map(receipt).transpose()
    }

    pub async fn pending_sandbox_claims(
        &self,
        after: &str,
    ) -> Result<Vec<(SandboxAttempt, bool)>, sqlx::Error> {
        let rows = sqlx::query_as::<_, (String, bool)>(
            "SELECT attempt_json, committed_at_ns IS NOT NULL FROM sandbox_receipts
             WHERE released_at_ns IS NULL AND claim_uid IS NOT NULL AND task_id > ?
               AND kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
             ORDER BY task_id LIMIT 16",
        )
        .bind(after)
        .fetch_all(self.readers())
        .await?;
        rows.into_iter()
            .map(|(attempt, committed)| Ok((decode(&attempt)?, committed)))
            .collect()
    }
}

fn conflict() -> OrderWriteError {
    OrderUpError::Conflict("Conflicting sandbox attempt, expired lease or stale completion".into())
        .into()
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
    let handle = attempt.claim.as_ref();
    let uid = handle.and_then(|h| h.claim_uid.as_deref());
    if let Some(h) = handle {
        if uid.is_none_or(str::is_empty)
            || h.namespace.is_empty()
            || h.task_id != *id
            || h.claim_name != format!("worker-{id}")
        {
            return Err(conflict());
        }
    }
    // Bind the entire allowlisted input, UID and original deadline, including
    // on retries after an unknown sole-writer outcome.
    let previous = sqlx::query_as::<_, Stored>(
        "SELECT attempt_json, completion_json, released_at_ns FROM sandbox_receipts WHERE task_id=? AND kitchen_id=?",
    ).bind(id).bind(&kitchen).fetch_optional(&mut *conn).await?.map(receipt).transpose()?;
    if let Some((original, result, released)) = &previous {
        if original != attempt {
            return Err(conflict());
        }
        match update {
            SandboxUpdate::Claimed => return Ok(()),
            SandboxUpdate::Observed { observed_at_ns, .. }
                if result.is_some()
                    || handle.is_none()
                    || now >= attempt.lease_expires_at_ns
                    || *observed_at_ns >= attempt.lease_expires_at_ns
                    || *observed_at_ns < attempt.claimed_at_ns.ok_or_else(conflict)? =>
            {
                return Err(conflict())
            }
            SandboxUpdate::Finished(incoming) if result.is_some() => {
                return if result.as_ref().is_some_and(|saved| saved == incoming) {
                    Ok(())
                } else {
                    Err(conflict())
                };
            }
            SandboxUpdate::Released if released.is_some() => return Ok(()),
            SandboxUpdate::Released if result.is_none() || handle.is_none() => {
                return Err(conflict())
            }
            _ => {}
        }
    } else {
        if !(matches!(update, SandboxUpdate::Claimed)
            || handle.is_none() && matches!(update, SandboxUpdate::Finished(_)))
        {
            return Err(conflict());
        }
        sqlx::query("INSERT INTO sandbox_receipts(task_id,kitchen_id,attempt_json) VALUES (?,?,?)")
            .bind(id)
            .bind(&kitchen)
            .bind(json!(attempt).to_string())
            .execute(&mut *conn)
            .await?;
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
            // The attempt including claim UID and original lease matched above.
            // Do not let delayed delivery regress placement or revive a completed claim.
            let changed = sqlx::query(
                "UPDATE sandbox_receipts SET placement_at_ns=?1,placement_json=?2
                 WHERE task_id=?3 AND completion_json IS NULL AND
                    (placement_at_ns IS NULL OR (placement_at_ns < ?1 AND
                     (placement_json != ?2 OR placement_at_ns <= ?4)))",
            )
            .bind(observed_at_ns)
            .bind(json!(placement).to_string())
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
            let conclusive = matches!(
                result.outcome,
                SandboxDisposition::Passed | SandboxDisposition::StageFailed
            );
            if conclusive != result.evidence.is_some()
                || (conclusive
                    && (handle.is_none()
                        || now >= attempt.lease_expires_at_ns
                        || result.observed_at_ns >= attempt.lease_expires_at_ns))
            {
                return Err(conflict());
            }
            sqlx::query(
                "UPDATE sandbox_receipts SET completion_json=?, committed_at_ns=? WHERE task_id=?",
            )
            .bind(json!(result).to_string())
            .bind(now)
            .bind(id)
            .execute(&mut *conn)
            .await?;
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
    let events = controller_events::decode_batch(json!(events).to_string().as_bytes())
        .map_err(|err| OrderUpError::InvalidInput(err.to_string()))?;
    controller_events::ingest(conn, &kitchen, &events, now).await?;
    Ok(())
}
