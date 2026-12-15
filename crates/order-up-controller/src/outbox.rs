//! Crash-safe outbox drainer.
//!
//! Reads unsent rows from `outbox`, posts them to Lific via [`Tracker::comment`],
//! and marks each row sent through `sole-writer`'s durable WAL journal
//! (`mark_outbox_sent_durable`). Because every order up comment includes its
//! deterministic `<!-- factory:run:attempt:stage -->` marker, crash recovery
//! remains idempotent end-to-end.

use anyhow::Result;
use order_up_adapters::tracker::Tracker;
use order_up_db::OrderUpWriteDb;

/// Flush up to `limit` pending outbox comments to the tracker.
pub async fn flush_outbox(db: &OrderUpWriteDb, tracker: &dyn Tracker, limit: i64) -> Result<usize> {
    let rows = db.list_unsent_outbox(limit).await?;
    let mut sent = 0usize;
    for row in rows {
        // Trackerless PA-submitted runs use synthetic negative issue IDs; never send
        // them to Lific or let them head-of-line block real tracker notifications.
        if row.issue_id > 0 {
            tracker.comment(row.issue_id, &row.content).await?;
        }
        let outbox_id = row.id;
        crate::retry_idempotent_write(|| db.mark_outbox_sent_durable(outbox_id)).await?;
        if row.issue_id > 0 {
            sent += 1;
        }
    }
    Ok(sent)
}
