//! Persistence and quiet-pruning analysis for base-branch diff-triggered
//! `[[review_checks]]` rules (`0038_compatible_review_check_hits`, OUOSS-35).

use order_up_core::{format_utc_seconds, OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

/// Default quiet threshold (days without firing) before a review check is flagged for pruning.
pub const DEFAULT_QUIET_REVIEW_CHECK_DAYS: i64 = 60;

/// One configured base-branch check observed during a review (`why` + optional hit status).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordReviewCheckHit {
    pub check_id: String,
    pub why: String,
    pub triggered: bool,
    pub failed: bool,
}

/// Persisted aggregate hit record for one `(target_id, check_id)` pair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewCheckHitRow {
    pub target_id: String,
    pub check_id: String,
    pub why: String,
    pub last_seen_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_triggered_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failed_at: Option<String>,
    pub trigger_count: i64,
    pub fail_count: i64,
}

/// Summary row identifying a configured review check's activity and quiet-pruning status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuietReviewCheck {
    pub target_id: String,
    pub check_id: String,
    pub why: String,
    pub last_seen_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_triggered_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub days_since_trigger: Option<i64>,
    pub trigger_count: i64,
    pub fail_count: i64,
    pub quiet: bool,
}

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

async fn has_table(conn: &mut SqliteConnection) -> Result<bool> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'review_check_hits')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(exists != 0)
}

/// Record configured base-branch `[[review_checks]]` observed on `target_id` and update
/// trigger/failure counters. Intentionally monotonic (never deletes absent IDs) so a
/// long-lived branch on an older base commit can never wipe a newer check's history.
/// No-ops cleanly on pre-0038 databases.
pub async fn record_hits(
    conn: &mut SqliteConnection,
    target_id: &str,
    hits: &[RecordReviewCheckHit],
    now: OffsetDateTime,
) -> Result<()> {
    if hits.is_empty() || !has_table(conn).await? {
        return Ok(());
    }
    let stamp = format_utc_seconds(now);
    for hit in hits {
        let triggered_at = hit.triggered.then_some(stamp.as_str());
        let failed_at = (hit.triggered && hit.failed).then_some(stamp.as_str());
        let trigger_inc: i64 = i64::from(hit.triggered);
        let fail_inc: i64 = i64::from(hit.triggered && hit.failed);
        sqlx::query(
            "INSERT INTO review_check_hits
                (target_id, check_id, why, last_seen_at, last_triggered_at, last_failed_at, trigger_count, fail_count)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(target_id, check_id) DO UPDATE SET
                why = excluded.why,
                last_seen_at = MAX(review_check_hits.last_seen_at, excluded.last_seen_at),
                last_triggered_at = COALESCE(excluded.last_triggered_at, review_check_hits.last_triggered_at),
                last_failed_at = COALESCE(excluded.last_failed_at, review_check_hits.last_failed_at),
                trigger_count = review_check_hits.trigger_count + excluded.trigger_count,
                fail_count = review_check_hits.fail_count + excluded.fail_count",
        )
        .bind(target_id)
        .bind(&hit.check_id)
        .bind(&hit.why)
        .bind(&stamp)
        .bind(triggered_at)
        .bind(failed_at)
        .bind(trigger_inc)
        .bind(fail_inc)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }
    Ok(())
}

/// List persisted review-check hit records, optionally filtered to one `target_id` and
/// bounded by `limit` (clamped `1..=500`). Returns an empty list cleanly on pre-0038 DBs.
pub async fn list_hits(
    conn: &mut SqliteConnection,
    target_id: Option<&str>,
    limit: i64,
) -> Result<Vec<ReviewCheckHitRow>> {
    if !has_table(conn).await? {
        return Ok(Vec::new());
    }
    let capped = limit.clamp(1, 500);
    let rows = sqlx::query(
        "SELECT target_id, check_id, why, last_seen_at, last_triggered_at, last_failed_at, trigger_count, fail_count
         FROM review_check_hits
         WHERE (?1 IS NULL OR target_id = ?1)
         ORDER BY target_id ASC, check_id ASC
         LIMIT ?2",
    )
    .bind(target_id)
    .bind(capped)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(rows
        .into_iter()
        .map(|row| ReviewCheckHitRow {
            target_id: row.get("target_id"),
            check_id: row.get("check_id"),
            why: row.get("why"),
            last_seen_at: row.get("last_seen_at"),
            last_triggered_at: row.get("last_triggered_at"),
            last_failed_at: row.get("last_failed_at"),
            trigger_count: row.get("trigger_count"),
            fail_count: row.get("fail_count"),
        })
        .collect())
}

/// Compute quiet-pruning status for persisted review-check rows at `now`.
/// A rule is flagged `quiet = true` if it has never fired (`trigger_count == 0 && last_triggered_at.is_none()`)
/// or its parsed `last_triggered_at` is at least `quiet_days` old. An unparseable timestamp on a
/// check that has fired is conservatively kept (`quiet = false`) rather than recommended for deletion.
pub fn evaluate_quiet_checks(
    hits: &[ReviewCheckHitRow],
    now: OffsetDateTime,
    quiet_days: i64,
) -> Vec<QuietReviewCheck> {
    let threshold = quiet_days.max(1);
    hits.iter()
        .map(|hit| {
            let days = hit
                .last_triggered_at
                .as_deref()
                .and_then(|s| OffsetDateTime::parse(s.trim(), &Rfc3339).ok())
                .map(|ts| (now - ts).whole_days().max(0));
            let quiet = match (&hit.last_triggered_at, days) {
                (None, _) => hit.trigger_count == 0,
                (Some(_), Some(d)) => d >= threshold,
                (Some(_), None) => false,
            };
            QuietReviewCheck {
                target_id: hit.target_id.clone(),
                check_id: hit.check_id.clone(),
                why: hit.why.clone(),
                last_seen_at: hit.last_seen_at.clone(),
                last_triggered_at: hit.last_triggered_at.clone(),
                last_failed_at: hit.last_failed_at.clone(),
                days_since_trigger: days,
                trigger_count: hit.trigger_count,
                fail_count: hit.fail_count,
                quiet,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::Duration;

    #[test]
    fn evaluate_quiet_checks_flags_stale_and_untriggered_but_keeps_corrupt_fired_rows() {
        let now = OffsetDateTime::parse("2026-12-25T00:00:00Z", &Rfc3339).unwrap();
        let seen = format_utc_seconds(now);
        let hits = vec![
            ReviewCheckHitRow {
                target_id: "demo".into(),
                check_id: "recent".into(),
                why: "recent outage".into(),
                last_seen_at: seen.clone(),
                last_triggered_at: Some(format_utc_seconds(now - Duration::days(10))),
                last_failed_at: None,
                trigger_count: 4,
                fail_count: 1,
            },
            ReviewCheckHitRow {
                target_id: "demo".into(),
                check_id: "stale".into(),
                why: "old outage".into(),
                last_seen_at: seen.clone(),
                last_triggered_at: Some(format_utc_seconds(now - Duration::days(65))),
                last_failed_at: None,
                trigger_count: 2,
                fail_count: 0,
            },
            ReviewCheckHitRow {
                target_id: "demo".into(),
                check_id: "never".into(),
                why: "never fired".into(),
                last_seen_at: seen.clone(),
                last_triggered_at: None,
                last_failed_at: None,
                trigger_count: 0,
                fail_count: 0,
            },
            ReviewCheckHitRow {
                target_id: "demo".into(),
                check_id: "corrupt".into(),
                why: "bad stamp".into(),
                last_seen_at: seen,
                last_triggered_at: Some("not-a-timestamp".into()),
                last_failed_at: None,
                trigger_count: 1,
                fail_count: 0,
            },
        ];
        let out = evaluate_quiet_checks(&hits, now, DEFAULT_QUIET_REVIEW_CHECK_DAYS);
        assert_eq!(out.len(), 4);
        assert!(!out[0].quiet);
        assert_eq!(out[0].days_since_trigger, Some(10));
        assert!(out[1].quiet);
        assert_eq!(out[1].days_since_trigger, Some(65));
        assert!(out[2].quiet);
        assert_eq!(out[2].last_triggered_at, None);
        assert!(
            !out[3].quiet,
            "corrupt timestamp on a fired check must not recommend deletion"
        );
        assert_eq!(out[3].days_since_trigger, None);
    }

    #[tokio::test]
    async fn record_hits_preserves_newer_checks_when_older_branch_omits_them() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (wdb, writer) = crate::OrderUpWriteDb::open(&db_path, 32, None)
            .await
            .unwrap();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let handle = tokio::spawn(writer.run(shutdown.clone()));

        // Run on current main records auth-retry (triggered) and newer-check (triggered).
        wdb.record_review_check_hits(
            "demo".to_owned(),
            vec![
                RecordReviewCheckHit {
                    check_id: "auth-retry".to_owned(),
                    why: "login broke on 2nd try".to_owned(),
                    triggered: true,
                    failed: false,
                },
                RecordReviewCheckHit {
                    check_id: "newer-check".to_owned(),
                    why: "added on main".to_owned(),
                    triggered: true,
                    failed: true,
                },
            ],
        )
        .await
        .unwrap();

        // Older long-lived branch only knows about auth-retry + never-hit; must NOT delete newer-check!
        wdb.record_review_check_hits(
            "demo".to_owned(),
            vec![
                RecordReviewCheckHit {
                    check_id: "auth-retry".to_owned(),
                    why: "login broke on 2nd try".to_owned(),
                    triggered: true,
                    failed: true,
                },
                RecordReviewCheckHit {
                    check_id: "never-hit".to_owned(),
                    why: "edge case".to_owned(),
                    triggered: false,
                    failed: false,
                },
            ],
        )
        .await
        .unwrap();

        let rows = wdb
            .read_handle()
            .list_review_check_hits(Some("demo"), 50)
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].check_id, "auth-retry");
        assert_eq!(rows[0].trigger_count, 2);
        assert_eq!(rows[0].fail_count, 1);
        assert_eq!(rows[1].check_id, "never-hit");
        assert_eq!(rows[1].trigger_count, 0);
        assert_eq!(rows[1].last_triggered_at, None);
        assert_eq!(rows[2].check_id, "newer-check");
        assert_eq!(rows[2].trigger_count, 1);
        assert_eq!(rows[2].fail_count, 1);

        shutdown.cancel();
        let _ = handle.await;
    }
}
