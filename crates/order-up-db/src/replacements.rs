//! Automatic retirement requires a confirmed merge. Owners may also dismiss a stopped attempt. Use the
//! existing closed/history stage and keep the reason and prior result in its thread.
use crate::paseo_threads::{
    append_run_thread_event, pending_question_for_run, AppendRunThreadEventRequest,
};
use crate::store::OrderUpReadStore;
use order_up_core::{
    format_utc_seconds,
    lessons::{run_task_kind, PR_REVIEW_TASK},
    model::RunRow,
    OrderUpError, Result,
};
use sqlx::SqliteConnection;
use time::OffsetDateTime;

fn db_err(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

fn implementation(run: &RunRow) -> bool {
    !run.is_cancelled()
        && run.feedback_parent.is_none()
        && run_task_kind(run.task_spec.as_deref()).as_deref() != Some(PR_REVIEW_TASK)
}

// A link belongs to the stopped attempt. A retry must never inherit its dismissal.
fn link_id(old: &RunRow, new: &RunRow) -> String {
    format!("run:{}:att:{}:replacement:{}", old.id, old.attempt, new.id)
}

pub(crate) async fn link(
    conn: &mut SqliteConnection,
    old_id: &str,
    attempt: i64,
    new_id: &str,
    now: OffsetDateTime,
) -> Result<bool> {
    let read = OrderUpReadStore;
    let old = read
        .run_by_id(conn, old_id)
        .await?
        .ok_or_else(|| OrderUpError::NotFound("Original run missing".into()))?;
    if old.attempt != attempt {
        return Err(OrderUpError::Conflict(
            "Stopped attempt changed. Refresh the run.".into(),
        ));
    }
    let new = read
        .run_by_id(conn, new_id)
        .await?
        .ok_or_else(|| OrderUpError::NotFound("Replacement run missing".into()))?;
    let related: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM run_paseo_bindings a JOIN run_paseo_bindings b
         USING(owner,paseo_server_id,conversation_agent_id) WHERE a.run_id=? AND b.run_id=?)",
    )
    .bind(old_id)
    .bind(new_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if !related
        || old_id == new_id
        || old.target_id != new.target_id
        || old.created > new.created
        || (new.stage == "merged" && old.stage != "closed" && old.updated > new.updated)
        || !implementation(&old)
        || !implementation(&new)
        || matches!(new.stage.as_str(), "closed" | "cancelled" | "done")
    {
        return Err(OrderUpError::InvalidInput(
            "Expected a later implementation run for this target in the same conversation".into(),
        ));
    }
    if old.stage == "closed" && replacement_id(conn, &old).await?.as_deref() == Some(new_id) {
        return Ok(true);
    }
    if !matches!(old.stage.as_str(), "needs_you" | "interrupted" | "failed")
        || pending_question_for_run(conn, old_id, old.attempt)
            .await?
            .is_some()
    {
        return Err(OrderUpError::Conflict(
            "Only a stopped run without an outstanding question can be replaced".into(),
        ));
    }
    append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: old.id.clone(),
            event_id: link_id(&old, &new),
            attempt: old.attempt,
            kind: "replacement_linked".into(),
            stage: old.stage.clone(),
            summary: format!("Replacement run: {}", new.identifier),
            payload_json: serde_json::json!({"replacement_run_id":new.id}).to_string(),
            record_in_history: false,
        },
        now,
    )
    .await?;
    if new.stage != "merged" {
        return Ok(false);
    }
    retire(conn, &old, &new, now).await?;
    Ok(true)
}

pub(crate) async fn replacement_id(
    conn: &mut SqliteConnection,
    run: &RunRow,
) -> Result<Option<String>> {
    if run.stage != "closed" {
        return Ok(None);
    }
    sqlx::query_scalar(
        "SELECT json_extract(payload_json,'$.replacement_run_id') FROM run_thread_events
                      WHERE run_id=? AND attempt=? AND kind='superseded' LIMIT 1",
    )
    .bind(&run.id)
    .bind(run.attempt)
    .fetch_optional(conn)
    .await
    .map_err(db_err)
}

async fn retire(
    conn: &mut SqliteConnection,
    old: &RunRow,
    new: &RunRow,
    now: OffsetDateTime,
) -> Result<()> {
    let url = new
        .pr_url
        .as_deref()
        .ok_or_else(|| OrderUpError::Conflict("Merged replacement has no PR".into()))?;
    archive(
        conn,
        old,
        "superseded",
        format!("Superseded by {} ({url}).", new.identifier),
        serde_json::json!({"replacement_run_id":new.id,"pr_url":url}),
        now,
    )
    .await
}

/// Owner acknowledgement, never a request to cancel an executing process.
pub(crate) async fn dismiss(
    conn: &mut SqliteConnection,
    id: &str,
    attempt: i64,
    updated: &str,
    now: OffsetDateTime,
) -> Result<()> {
    let old = OrderUpReadStore
        .run_by_id(conn, id)
        .await?
        .ok_or_else(|| OrderUpError::NotFound("Run missing".into()))?;
    if old.attempt != attempt
        || old.updated != updated
        || !order_up_core::workstreams::STALLED.contains(&old.stage.as_str())
        || pending_question_for_run(conn, id, attempt).await?.is_some()
    {
        return Err(OrderUpError::Conflict(
            "Only an unchanged stopped attempt without a pending question can be dismissed. Refresh the board.".into()
        ));
    }
    archive(
        conn,
        &old,
        "dismissed",
        "Stopped attempt dismissed by owner.".into(),
        serde_json::json!({}),
        now,
    )
    .await
}

async fn archive(
    conn: &mut SqliteConnection,
    old: &RunRow,
    kind: &str,
    summary: String,
    mut payload: serde_json::Value,
    now: OffsetDateTime,
) -> Result<()> {
    payload["previous_stage"] = serde_json::json!(old.stage);
    payload["previous_summary"] = serde_json::json!(old.summary);
    sqlx::query("UPDATE runs SET stage='closed',summary=?,updated=? WHERE id=?")
        .bind(&summary)
        .bind(format_utc_seconds(now))
        .bind(&old.id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    // Keep the old history, but don't send an obsolete request to the assistant.
    sqlx::query(
        "UPDATE run_thread_events SET delivered_to_chat=1 WHERE run_id=? AND delivered_to_chat=0
                 AND stage IN ('needs_you','interrupted','failed')",
    )
    .bind(&old.id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: old.id.clone(),
            event_id: format!("run:{}:att:{}:{kind}", old.id, old.attempt),
            attempt: old.attempt,
            kind: kind.into(),
            stage: "closed".into(),
            summary,
            payload_json: payload.to_string(),
            record_in_history: false,
        },
        now,
    )
    .await?;
    Ok(())
}

/// Replay confirmed merge transitions after downtime or late conversation
/// binding. Use the original merge stamp, never the time of this sweep.
pub(crate) async fn clear_resolved(
    conn: &mut SqliteConnection,
    now: OffsetDateTime,
) -> Result<usize> {
    let merges: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT m.id,t.stamp FROM runs r
         JOIN run_paseo_bindings a ON a.run_id=r.id
         JOIN run_paseo_bindings b USING(owner,paseo_server_id,conversation_agent_id)
         JOIN runs m ON m.id=b.run_id AND m.target_id=r.target_id
         JOIN run_transitions t ON t.run_id=m.id AND t.attempt=m.attempt AND t.stage='merged'
         WHERE r.stage IN ('needs_you','failed','interrupted') AND m.stage='merged'
           AND r.updated<=t.stamp AND (r.pr_url=m.pr_url OR EXISTS (
             SELECT 1 FROM run_thread_events e WHERE e.run_id=r.id AND e.attempt=r.attempt
               AND e.kind='replacement_linked' AND json_extract(e.payload_json,'$.replacement_run_id')=m.id))",
    ).fetch_all(&mut *conn).await.map_err(db_err)?;
    let mut cleared = 0;
    for (id, stamp) in merges {
        if let Some(new) = OrderUpReadStore.run_by_id(conn, &id).await? {
            cleared += settle(conn, &new, &stamp, now).await?;
        }
    }
    Ok(cleared)
}

pub(crate) async fn settle(
    conn: &mut SqliteConnection,
    new: &RunRow,
    merged_at: &str,
    now: OffsetDateTime,
) -> Result<usize> {
    if !implementation(new) || new.pr_url.as_deref().is_none_or(str::is_empty) {
        return Ok(0);
    }
    let mut cleared = 0;
    // A revision may stop after the original run opened the draft. Compare
    // against the merge time so both runs can converge when the watcher catches up.
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT r.id FROM runs r JOIN run_paseo_bindings a ON a.run_id=r.id
         JOIN run_paseo_bindings b USING(owner,paseo_server_id,conversation_agent_id)
         WHERE b.run_id=? AND r.id!=b.run_id AND r.target_id=? AND r.updated<=?
           AND r.stage IN ('needs_you','failed','interrupted')
           AND (r.pr_url=? OR EXISTS (SELECT 1 FROM run_thread_events e
              WHERE e.run_id=r.id AND e.kind='replacement_linked'
                AND e.attempt=r.attempt AND json_extract(e.payload_json,'$.replacement_run_id')=b.run_id))",
    )
    .bind(&new.id)
    .bind(&new.target_id)
    .bind(merged_at)
    .bind(&new.pr_url)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for id in ids {
        if let Some(old) = OrderUpReadStore.run_by_id(conn, &id).await? {
            if implementation(&old)
                && pending_question_for_run(conn, &id, old.attempt)
                    .await?
                    .is_none()
            {
                retire(conn, &old, new, now).await?;
                cleared += 1;
            }
        }
    }
    Ok(cleared)
}
