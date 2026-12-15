//! The Pass branch queue. No external effects inside writer transactions.
use order_up_core::git_queue::{GitEnqueue, GitQueueEntry, GitQueueState};
use order_up_core::OrderUpError;
use sqlx::{sqlite::SqliteRow, Row, SqliteConnection};

use crate::OrderWriteError;

type Result<T> = std::result::Result<T, OrderWriteError>;

pub(crate) fn decode(row: SqliteRow) -> Result<GitQueueEntry> {
    let state: &str = row.try_get("state")?;
    Ok(GitQueueEntry {
        id: row.try_get("id")?,
        request: serde_json::from_str(row.try_get("request")?)
            .map_err(|e| OrderUpError::InvalidData(e.to_string()))?,
        state: serde_json::from_value(serde_json::json!(state))
            .map_err(|e| OrderUpError::InvalidData(e.to_string()))?,
        candidate: row.try_get("candidate")?,
        base: row.try_get("base")?,
        receipt: row.try_get("receipt")?,
        message: row.try_get("message")?,
        enqueued_at: row.try_get("enqueued_at")?,
        rebuilds: row.try_get("rebuilds")?,
    })
}

pub(crate) async fn enqueue(
    conn: &mut SqliteConnection,
    request: GitEnqueue,
    now: String,
) -> Result<GitQueueEntry> {
    let encoded =
        serde_json::to_string(&request).map_err(|e| OrderUpError::InvalidInput(e.to_string()))?;
    let row = sqlx::query(
        "INSERT INTO git_queue(request,state,enqueued_at,updated_at)
        VALUES(?,'queued',?,?) ON CONFLICT DO NOTHING RETURNING *",
    )
    .bind(encoded)
    .bind(&now)
    .bind(&now)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(row) = row {
        return decode(row);
    }
    let row = sqlx::query(
        "SELECT * FROM git_queue WHERE target=? AND source_ref=?
        AND state IN ('queued','building','verifying','landing')",
    )
    .bind(&request.target)
    .bind(&request.source_ref)
    .fetch_one(conn)
    .await?;
    let entry = decode(row)?;
    if entry.request.source_head != request.source_head {
        return Err(
            OrderUpError::Conflict("Source branch already queued at another head".into()).into(),
        );
    }
    Ok(entry)
}

pub(crate) async fn advance(
    conn: &mut SqliteConnection,
    from: GitQueueState,
    entry: GitQueueEntry,
    now: String,
) -> Result<bool> {
    if !from.allows(entry.state) {
        return Err(OrderUpError::InvalidInput("Invalid Git queue transition".into()).into());
    }
    let changed = sqlx::query("UPDATE git_queue SET state=?, base=?, candidate=?, receipt=?, rebuilds=?, message=?, updated_at=? WHERE id=? AND state=?")
        .bind(entry.state.as_str()).bind(&entry.base).bind(&entry.candidate).bind(&entry.receipt)
        .bind(entry.rebuilds).bind(&entry.message).bind(&now).bind(entry.id).bind(from.as_str())
        .execute(&mut *conn).await?.rows_affected();
    if changed == 1 && entry.state == GitQueueState::Merged {
        // delivery_transition writes the landed SHA exactly once, even after
        // a crash between a successful push and this acknowledgement.
        let proof: serde_json::Value = serde_json::from_str(&entry.request.review_receipt)
            .map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        sqlx::query(
            "UPDATE runs SET stage='merged', updated=?, head=?, summary='Landed by The Pass'
             WHERE id=? AND attempt=? AND target_id=? AND head=? AND stage != 'merged'",
        )
        .bind(now)
        .bind(entry.candidate)
        .bind(proof["run_id"].as_str())
        .bind(proof["attempt"].as_i64())
        .bind(entry.request.target)
        .bind(entry.request.source_head)
        .execute(conn)
        .await?;
    }
    Ok(changed == 1)
}
