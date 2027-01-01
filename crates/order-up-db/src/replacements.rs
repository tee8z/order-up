//! Only a confirmed merge can retire a stopped implementation run. Use the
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
    crate::controller_store::ControllerStore::ensure_not_closing(conn, old_id).await?;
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
    let summary = format!("Superseded by {} ({url}).", new.identifier);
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
            event_id: format!("run:{}:att:{}:superseded", old.id, old.attempt),
            attempt: old.attempt,
            kind: "superseded".into(),
            stage: "closed".into(),
            summary,
            payload_json: serde_json::json!({"replacement_run_id":new.id,"pr_url":url,
            "previous_stage":old.stage,"previous_summary":old.summary})
            .to_string(),
            record_in_history: false,
        },
        now,
    )
    .await?;
    Ok(())
}

pub(crate) async fn settle(
    conn: &mut SqliteConnection,
    new: &RunRow,
    merged_at: &str,
    now: OffsetDateTime,
) -> Result<()> {
    if !implementation(new) || new.pr_url.as_deref().is_none_or(str::is_empty) {
        return Ok(());
    }
    // A revision may stop after the original run opened the draft. Compare
    // against the merge time so both runs can converge when the watcher catches up.
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT r.id FROM runs r JOIN run_paseo_bindings a ON a.run_id=r.id
         JOIN run_paseo_bindings b USING(owner,paseo_server_id,conversation_agent_id)
         WHERE b.run_id=? AND r.id!=b.run_id AND r.target_id=? AND r.updated<=?
           AND r.stage IN ('needs_you','failed','interrupted')
           AND NOT EXISTS (SELECT 1 FROM pending_pr_closes WHERE run_id=r.id)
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
            }
        }
    }
    Ok(())
}
