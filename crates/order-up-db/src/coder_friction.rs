//! Persistence and corroboration grouping for bounded `order-up-friction` complaints
//! (`0039_compatible_coder_friction`, OUOSS-37).
//!
//! All complaint prose is stored as untrusted hypothesis data and never echoed into
//! public PR bodies or executed directly.

use order_up_core::{format_utc_seconds, OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};
use std::collections::{BTreeMap, BTreeSet};
use time::OffsetDateTime;

/// Input record for one bounded coder friction complaint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordCoderFrictionRequest {
    pub run_id: String,
    pub attempt: i64,
    pub target_id: String,
    pub area: Option<String>,
    pub kind: String,
    pub summary: String,
    pub repro: String,
    pub cost: String,
    pub path: Option<String>,
    pub run_outcome: Option<String>,
    pub had_tool_errors: bool,
}

/// One persisted coder friction complaint row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoderFrictionRow {
    pub id: i64,
    pub run_id: String,
    pub attempt: i64,
    pub target_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    pub kind: String,
    pub fingerprint: String,
    pub summary: String,
    pub repro: String,
    pub cost: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_outcome: Option<String>,
    pub had_tool_errors: bool,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consolidated_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_issue_or_run: Option<String>,
}

/// Aggregated friction cluster across runs for one `(target_id, fingerprint)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionClusterSummary {
    pub target_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    pub kind: String,
    pub fingerprint: String,
    pub total_reports: usize,
    pub distinct_runs: usize,
    pub tool_error_reports: usize,
    /// True only when corroborated across >= 2 independent runs (a single run with tool
    /// errors can never self-corroborate an untrusted complaint).
    pub corroborated: bool,
    pub sample_summary: String,
    pub sample_repro: String,
    pub sample_cost: String,
    pub paths: Vec<String>,
    pub last_seen_at: String,
}

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

async fn has_table(conn: &mut SqliteConnection) -> Result<bool> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'coder_friction_complaints')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(exists != 0)
}

/// Deterministic, normalized fingerprint grouping similar complaints across independent runs.
///
/// When a repo-relative `path` is provided, fingerprints on `(kind, normalized_path)` so
/// independent coders describing the same file/script issue with different wording still
/// group together. When `path` is absent, fingerprints on `(kind, sorted unique tokens)`
/// (filtering stop words) so reordered phrasing clusters reliably.
pub fn friction_fingerprint(kind: &str, path: Option<&str>, summary: &str) -> String {
    const STOP_WORDS: &[&str] = &[
        "the", "and", "for", "with", "that", "this", "from", "into", "when", "does", "not", "was",
        "were", "are", "has", "have", "had", "but", "can", "all",
    ];
    let norm_kind = kind.trim().to_ascii_lowercase();
    let norm_path = path
        .map(|p| p.trim().trim_start_matches("./").to_ascii_lowercase())
        .filter(|p| !p.is_empty());
    let key = if let Some(p) = norm_path {
        format!("{norm_kind}|path:{p}")
    } else {
        let tokens: BTreeSet<String> = summary
            .split(|c: char| !c.is_ascii_alphanumeric())
            .map(str::to_ascii_lowercase)
            .filter(|w| w.len() >= 3 && !STOP_WORDS.contains(&w.as_str()))
            .take(12)
            .collect();
        let top: Vec<&str> = tokens.iter().take(6).map(String::as_str).collect();
        format!("{norm_kind}|text:{}", top.join(" "))
    };
    let digest = Sha256::digest(key.as_bytes());
    hex::encode(&digest[..12])
}

/// Mark unconsolidated complaints matching `(target_id, fingerprint)` as consolidated
/// and linked to a follow-up upkeep run or owner issue (used by nightly friction triage).
pub async fn mark_consolidated(
    conn: &mut SqliteConnection,
    target_id: &str,
    fingerprint: &str,
    linked_issue_or_run: &str,
    now: OffsetDateTime,
) -> Result<u64> {
    if !has_table(conn).await? {
        return Ok(0);
    }
    let stamp = format_utc_seconds(now);
    let res = sqlx::query(
        "UPDATE coder_friction_complaints
         SET consolidated_at = ?1, linked_issue_or_run = ?2
         WHERE target_id = ?3 AND fingerprint = ?4 AND consolidated_at IS NULL",
    )
    .bind(&stamp)
    .bind(linked_issue_or_run)
    .bind(target_id)
    .bind(fingerprint)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected())
}

/// Delete unconsolidated, uncorroborated coder friction complaints older than
/// `retention_days` for `target_id`.
///
/// Corroborated clusters (fingerprints with >= 2 distinct unconsolidated `run_id`s for
/// `target_id`) and already-consolidated rows are preserved. No-ops cleanly on pre-0039 DBs.
pub async fn prune_expired_uncorroborated(
    conn: &mut SqliteConnection,
    target_id: &str,
    retention_days: u32,
    now: OffsetDateTime,
) -> Result<u64> {
    if !has_table(conn).await? {
        return Ok(0);
    }
    let cutoff = format_utc_seconds(now - time::Duration::days(i64::from(retention_days.max(1))));
    let res = sqlx::query(
        "DELETE FROM coder_friction_complaints
         WHERE target_id = ?1
           AND consolidated_at IS NULL
           AND created_at < ?2
           AND fingerprint NOT IN (
               SELECT fingerprint
               FROM coder_friction_complaints
               WHERE target_id = ?1 AND consolidated_at IS NULL
               GROUP BY fingerprint
               HAVING COUNT(DISTINCT run_id) >= 2
           )",
    )
    .bind(target_id)
    .bind(&cutoff)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected())
}

/// Insert bounded friction complaints idempotently per `(run_id, attempt, fingerprint)`.
/// No-ops cleanly on pre-0039 databases.
pub async fn record_complaints(
    conn: &mut SqliteConnection,
    items: &[RecordCoderFrictionRequest],
    now: OffsetDateTime,
) -> Result<usize> {
    if items.is_empty() || !has_table(conn).await? {
        return Ok(0);
    }
    let stamp = format_utc_seconds(now);
    let mut inserted = 0usize;
    for item in items {
        let fp = friction_fingerprint(&item.kind, item.path.as_deref(), &item.summary);
        let res = sqlx::query(
            "INSERT OR IGNORE INTO coder_friction_complaints
                (run_id, attempt, target_id, area, kind, fingerprint, summary, repro, cost, path, run_outcome, had_tool_errors, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        )
        .bind(&item.run_id)
        .bind(item.attempt)
        .bind(&item.target_id)
        .bind(item.area.as_deref())
        .bind(&item.kind)
        .bind(&fp)
        .bind(&item.summary)
        .bind(&item.repro)
        .bind(&item.cost)
        .bind(item.path.as_deref())
        .bind(item.run_outcome.as_deref())
        .bind(i64::from(item.had_tool_errors))
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        if res.rows_affected() > 0 {
            inserted += 1;
        }
    }
    Ok(inserted)
}

/// List recent persisted friction complaints, optionally filtered by `target_id` and
/// `unconsolidated_only`. Returns empty on pre-0039 databases.
pub async fn list_complaints(
    conn: &mut SqliteConnection,
    target_id: Option<&str>,
    unconsolidated_only: bool,
    limit: i64,
) -> Result<Vec<CoderFrictionRow>> {
    if !has_table(conn).await? {
        return Ok(Vec::new());
    }
    let capped = limit.clamp(1, 500);
    let rows = sqlx::query(
        "SELECT id, run_id, attempt, target_id, area, kind, fingerprint, summary, repro, cost,
                path, run_outcome, had_tool_errors, created_at, consolidated_at, linked_issue_or_run
         FROM coder_friction_complaints
         WHERE (?1 IS NULL OR target_id = ?1)
           AND (?2 = 0 OR consolidated_at IS NULL)
         ORDER BY created_at DESC, id DESC
         LIMIT ?3",
    )
    .bind(target_id)
    .bind(i64::from(unconsolidated_only))
    .bind(capped)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(rows
        .into_iter()
        .map(|row| CoderFrictionRow {
            id: row.get("id"),
            run_id: row.get("run_id"),
            attempt: row.get("attempt"),
            target_id: row.get("target_id"),
            area: row.get("area"),
            kind: row.get("kind"),
            fingerprint: row.get("fingerprint"),
            summary: row.get("summary"),
            repro: row.get("repro"),
            cost: row.get("cost"),
            path: row.get("path"),
            run_outcome: row.get("run_outcome"),
            had_tool_errors: row.get::<i64, _>("had_tool_errors") != 0,
            created_at: row.get("created_at"),
            consolidated_at: row.get("consolidated_at"),
            linked_issue_or_run: row.get("linked_issue_or_run"),
        })
        .collect())
}

/// Group complaint rows into corroborated clusters ordered by corroboration, distinct runs,
/// and recency.
pub fn summarize_clusters(rows: &[CoderFrictionRow]) -> Vec<FrictionClusterSummary> {
    struct Acc<'a> {
        target_id: &'a str,
        area: Option<&'a str>,
        kind: &'a str,
        fingerprint: &'a str,
        total_reports: usize,
        runs: BTreeSet<&'a str>,
        tool_error_reports: usize,
        sample_summary: &'a str,
        sample_repro: &'a str,
        sample_cost: &'a str,
        paths: BTreeSet<&'a str>,
        last_seen_at: &'a str,
    }

    let mut groups: BTreeMap<(&str, &str), Acc<'_>> = BTreeMap::new();
    for row in rows {
        let key = (row.target_id.as_str(), row.fingerprint.as_str());
        let acc = groups.entry(key).or_insert_with(|| Acc {
            target_id: &row.target_id,
            area: row.area.as_deref(),
            kind: &row.kind,
            fingerprint: &row.fingerprint,
            total_reports: 0,
            runs: BTreeSet::new(),
            tool_error_reports: 0,
            sample_summary: &row.summary,
            sample_repro: &row.repro,
            sample_cost: &row.cost,
            paths: BTreeSet::new(),
            last_seen_at: &row.created_at,
        });
        acc.total_reports += 1;
        acc.runs.insert(&row.run_id);
        if row.had_tool_errors {
            acc.tool_error_reports += 1;
        }
        if let Some(p) = row.path.as_deref() {
            acc.paths.insert(p);
        }
        if acc.area.is_none() {
            acc.area = row.area.as_deref();
        }
        if row.created_at.as_str() > acc.last_seen_at {
            acc.last_seen_at = &row.created_at;
        }
    }

    let mut out: Vec<FrictionClusterSummary> = groups
        .into_values()
        .map(|acc| {
            let distinct_runs = acc.runs.len();
            let corroborated = distinct_runs >= 2;
            FrictionClusterSummary {
                target_id: acc.target_id.to_owned(),
                area: acc.area.map(ToOwned::to_owned),
                kind: acc.kind.to_owned(),
                fingerprint: acc.fingerprint.to_owned(),
                total_reports: acc.total_reports,
                distinct_runs,
                tool_error_reports: acc.tool_error_reports,
                corroborated,
                sample_summary: acc.sample_summary.to_owned(),
                sample_repro: acc.sample_repro.to_owned(),
                sample_cost: acc.sample_cost.to_owned(),
                paths: acc.paths.into_iter().map(ToOwned::to_owned).collect(),
                last_seen_at: acc.last_seen_at.to_owned(),
            }
        })
        .collect();
    out.sort_by(|a, b| {
        b.corroborated
            .cmp(&a.corroborated)
            .then_with(|| b.distinct_runs.cmp(&a.distinct_runs))
            .then_with(|| b.last_seen_at.cmp(&a.last_seen_at))
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn record_dedupes_per_attempt_and_clusters_corroboration_across_runs() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (wdb, writer) = crate::OrderUpWriteDb::open(&db_path, 32, None)
            .await
            .unwrap();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let handle = tokio::spawn(writer.run(shutdown.clone()));

        let base_req = RecordCoderFrictionRequest {
            run_id: "run-1".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: Some("scripts".into()),
            kind: "broken_script".into(),
            summary: "bootstrap script fails without curl".into(),
            repro: "bash scripts/bootstrap.sh".into(),
            cost: "1 failed attempt".into(),
            path: Some("scripts/bootstrap.sh".into()),
            run_outcome: Some("failed".into()),
            had_tool_errors: false,
        };
        // Duplicate insert on same (run, attempt, fingerprint) is ignored.
        let n1 = wdb
            .record_coder_friction(vec![base_req.clone(), base_req.clone()])
            .await
            .unwrap();
        assert_eq!(n1, 1);

        // Second independent run reporting the same friction with DIFFERENT wording still
        // shares the `(kind, path)` fingerprint and corroborates the cluster.
        let mut run2 = base_req.clone();
        run2.run_id = "run-2".into();
        run2.summary = "scripts/bootstrap.sh errors because curl is missing in sandbox".into();
        let single_with_tool_err = RecordCoderFrictionRequest {
            run_id: "run-2".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: Some("docs".into()),
            kind: "stale_docs".into(),
            summary: "README port number outdated".into(),
            repro: "Read README.md line 40".into(),
            cost: "2 min".into(),
            path: Some("README.md".into()),
            run_outcome: None,
            // Single run with tool errors must NOT self-corroborate.
            had_tool_errors: true,
        };
        let n2 = wdb
            .record_coder_friction(vec![run2, single_with_tool_err])
            .await
            .unwrap();
        assert_eq!(n2, 2);

        let (clusters, rows) = wdb
            .read_handle()
            .coder_friction_report(Some("demo"), true, 50)
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(clusters.len(), 2);
        assert!(clusters[0].corroborated);
        assert_eq!(clusters[0].distinct_runs, 2);
        assert_eq!(clusters[0].kind, "broken_script");
        assert!(
            !clusters[1].corroborated,
            "single run with tool errors must not self-corroborate"
        );
        assert_eq!(clusters[1].distinct_runs, 1);
        assert_eq!(clusters[1].tool_error_reports, 1);

        shutdown.cancel();
        let _ = handle.await;
    }

    #[test]
    fn fingerprint_is_stable_across_reworded_summaries() {
        assert_eq!(
            friction_fingerprint(
                "broken_script",
                Some("./scripts/setup.sh"),
                "curl is missing"
            ),
            friction_fingerprint(
                "broken_script",
                Some("scripts/setup.sh"),
                "script fails in sandbox"
            )
        );
        assert_eq!(
            friction_fingerprint("sandbox_tool", None, "rustfmt missing in sandbox"),
            friction_fingerprint("sandbox_tool", None, "sandbox has missing rustfmt")
        );
    }

    #[tokio::test]
    async fn pre_migration_db_noops_cleanly() {
        use sqlx::Connection;
        let mut conn = sqlx::SqliteConnection::connect("sqlite::memory:")
            .await
            .unwrap();
        let inserted = record_complaints(
            &mut conn,
            &[RecordCoderFrictionRequest {
                run_id: "r1".into(),
                attempt: 1,
                target_id: "demo".into(),
                area: None,
                kind: "other".into(),
                summary: "test".into(),
                repro: "test".into(),
                cost: "1m".into(),
                path: None,
                run_outcome: None,
                had_tool_errors: false,
            }],
            OffsetDateTime::now_utc(),
        )
        .await
        .unwrap();
        assert_eq!(inserted, 0);
        assert!(list_complaints(&mut conn, Some("demo"), false, 50)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn migration_0039_upgrade_from_0038_and_rollback_preserves_review_check_hits() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("upgrade-0039.sqlite3");
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = sqlx::SqlitePool::connect_with(opts).await.unwrap();

        // Fresh install to 0039, then step back to 0038 to simulate an existing #267 DB.
        crate::migrations::MIGRATOR.run(&pool).await.unwrap();
        crate::migrations::MIGRATOR.undo(&pool, 38).await.unwrap();

        let now = OffsetDateTime::now_utc();
        {
            let mut conn = pool.acquire().await.unwrap();
            // Pre-0039 no-op guard still holds at version 38.
            let inserted = record_complaints(
                &mut conn,
                &[RecordCoderFrictionRequest {
                    run_id: "pre-upgrade".into(),
                    attempt: 1,
                    target_id: "demo".into(),
                    area: None,
                    kind: "other".into(),
                    summary: "pre-0039".into(),
                    repro: "test".into(),
                    cost: "1m".into(),
                    path: None,
                    run_outcome: None,
                    had_tool_errors: false,
                }],
                now,
            )
            .await
            .unwrap();
            assert_eq!(inserted, 0);

            // Seed #267 review_check_hits counters at schema version 38.
            crate::review_checks::record_hits(
                &mut conn,
                "demo",
                &[crate::review_checks::RecordReviewCheckHit {
                    check_id: "auth-retry".into(),
                    why: "Guard retry loop".into(),
                    triggered: true,
                    failed: true,
                }],
                now,
            )
            .await
            .unwrap();
        }

        // Upgrade 0038 -> 0039: review_check_hits counters must survive untouched.
        crate::migrations::MIGRATOR.run(&pool).await.unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            let hits = crate::review_checks::list_hits(&mut conn, Some("demo"), 10)
                .await
                .unwrap();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].check_id, "auth-retry");
            assert_eq!(hits[0].trigger_count, 1);
            assert_eq!(hits[0].fail_count, 1);

            let inserted = record_complaints(
                &mut conn,
                &[RecordCoderFrictionRequest {
                    run_id: "post-upgrade".into(),
                    attempt: 1,
                    target_id: "demo".into(),
                    area: None,
                    kind: "flaky_test".into(),
                    summary: "socket timeout".into(),
                    repro: "cargo test".into(),
                    cost: "2m".into(),
                    path: Some("tests/net.rs".into()),
                    run_outcome: Some("review".into()),
                    had_tool_errors: true,
                }],
                now,
            )
            .await
            .unwrap();
            assert_eq!(inserted, 1);
        }

        // Rollback 0039 -> 0038: drops coder_friction_complaints while keeping #267 counters.
        crate::migrations::MIGRATOR.undo(&pool, 38).await.unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            assert!(list_complaints(&mut conn, Some("demo"), false, 10)
                .await
                .unwrap()
                .is_empty());
            let hits = crate::review_checks::list_hits(&mut conn, Some("demo"), 10)
                .await
                .unwrap();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].check_id, "auth-retry");
            assert_eq!(hits[0].trigger_count, 1);
            assert_eq!(hits[0].fail_count, 1);
        }

        // Re-apply 0039 cleanly.
        crate::migrations::MIGRATOR.run(&pool).await.unwrap();
    }

    #[tokio::test]
    async fn prune_expired_uncorroborated_deletes_only_old_single_run_complaints() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("prune-friction.sqlite3");
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = sqlx::SqlitePool::connect_with(opts).await.unwrap();
        crate::migrations::MIGRATOR.run(&pool).await.unwrap();

        let now = OffsetDateTime::now_utc();
        let old = now - time::Duration::days(35);
        let recent = now - time::Duration::days(5);
        let mut conn = pool.acquire().await.unwrap();

        // 1. Old uncorroborated single-run complaint -> SHOULD BE PRUNED.
        record_complaints(
            &mut conn,
            &[RecordCoderFrictionRequest {
                run_id: "r-old-single".into(),
                attempt: 1,
                target_id: "demo".into(),
                area: None,
                kind: "stale_docs".into(),
                summary: "old single-run doc typo".into(),
                repro: "read README".into(),
                cost: "1m".into(),
                path: Some("docs/old.md".into()),
                run_outcome: Some("review".into()),
                had_tool_errors: false,
            }],
            old,
        )
        .await
        .unwrap();

        // 2. Recent uncorroborated single-run complaint -> MUST SURVIVE.
        record_complaints(
            &mut conn,
            &[RecordCoderFrictionRequest {
                run_id: "r-recent-single".into(),
                attempt: 1,
                target_id: "demo".into(),
                area: None,
                kind: "stale_docs".into(),
                summary: "recent doc typo".into(),
                repro: "read README".into(),
                cost: "1m".into(),
                path: Some("docs/recent.md".into()),
                run_outcome: Some("review".into()),
                had_tool_errors: false,
            }],
            recent,
        )
        .await
        .unwrap();

        // 3. Corroborated cluster with one old row + one recent row -> BOTH MUST SURVIVE.
        record_complaints(
            &mut conn,
            &[RecordCoderFrictionRequest {
                run_id: "r-corr-1".into(),
                attempt: 1,
                target_id: "demo".into(),
                area: None,
                kind: "broken_script".into(),
                summary: "setup script fails".into(),
                repro: "./scripts/dev.sh".into(),
                cost: "3m".into(),
                path: Some("scripts/dev.sh".into()),
                run_outcome: Some("review".into()),
                had_tool_errors: true,
            }],
            old,
        )
        .await
        .unwrap();
        record_complaints(
            &mut conn,
            &[RecordCoderFrictionRequest {
                run_id: "r-corr-2".into(),
                attempt: 1,
                target_id: "demo".into(),
                area: None,
                kind: "broken_script".into(),
                summary: "dev script exits nonzero".into(),
                repro: "./scripts/dev.sh".into(),
                cost: "2m".into(),
                path: Some("scripts/dev.sh".into()),
                run_outcome: Some("review".into()),
                had_tool_errors: false,
            }],
            recent,
        )
        .await
        .unwrap();

        // 4. Old consolidated complaint -> MUST SURVIVE (audit history).
        record_complaints(
            &mut conn,
            &[RecordCoderFrictionRequest {
                run_id: "r-old-cons".into(),
                attempt: 1,
                target_id: "demo".into(),
                area: None,
                kind: "flaky_test".into(),
                summary: "consolidated flake".into(),
                repro: "cargo test".into(),
                cost: "2m".into(),
                path: Some("tests/cons.rs".into()),
                run_outcome: Some("review".into()),
                had_tool_errors: false,
            }],
            old,
        )
        .await
        .unwrap();
        let cons_fp =
            friction_fingerprint("flaky_test", Some("tests/cons.rs"), "consolidated flake");
        mark_consolidated(&mut conn, "demo", &cons_fp, "run:r-fix", old)
            .await
            .unwrap();

        let pruned = prune_expired_uncorroborated(&mut conn, "demo", 30, now)
            .await
            .unwrap();
        assert_eq!(
            pruned, 1,
            "only the old uncorroborated row should be pruned"
        );

        let remaining = list_complaints(&mut conn, Some("demo"), false, 50)
            .await
            .unwrap();
        let remaining_runs: BTreeSet<&str> = remaining.iter().map(|r| r.run_id.as_str()).collect();
        assert!(!remaining_runs.contains("r-old-single"));
        assert!(remaining_runs.contains("r-recent-single"));
        assert!(remaining_runs.contains("r-corr-1"));
        assert!(remaining_runs.contains("r-corr-2"));
        assert!(remaining_runs.contains("r-old-cons"));
    }
}
