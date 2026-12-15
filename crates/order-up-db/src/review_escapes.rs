//! Derived evidence only. No review or approval decisions read these rows.

use sqlx::{Row, SqliteConnection, SqlitePool};

/// Reconcile durable tracker history. Only exact-head
/// observations after a passing review qualify. Approvals alone never count.
pub(crate) async fn reconcile(
    conn: &mut SqliteConnection,
    days: u32,
    now: &str,
) -> sqlx::Result<u64> {
    let rows = sqlx::query(
        "INSERT INTO review_escapes(run_id,review_id,signal,observed)
         SELECT run_id,review_id,signal,? FROM (
            SELECT p.run_id,p.review_id,'followup' AS signal
            FROM review_publications p
            WHERE p.issue_id > 0 AND EXISTS (
               SELECT 1 FROM runs f WHERE f.target_id=p.target_id AND f.issue_id=p.issue_id
                 AND f.id!=p.run_id AND f.stage_id='' AND f.created>p.published
                 AND julianday(f.created)-julianday(p.published) BETWEEN 0 AND ?
                 AND (f.feedback_parent=p.run_id OR lower(f.title) LIKE 'fix%'
                      OR (CASE WHEN json_valid(f.task_spec) THEN json_extract(f.task_spec,'$.inputs.kind') END)='regression-fix'
                      OR lower(f.title) LIKE 'bugfix%' OR lower(f.title) LIKE 'regression%')
            )
         ) WHERE true ORDER BY review_id DESC
         ON CONFLICT(run_id,signal) DO NOTHING",
    )
    .bind(now)
    .bind(days)
    .execute(conn)
    .await?;
    Ok(rows.rows_affected())
}

pub(crate) async fn forge(
    conn: &mut SqliteConnection,
    run_id: &str,
    now: &str,
) -> sqlx::Result<u64> {
    let rows = sqlx::query(
        "INSERT INTO review_escapes(run_id,review_id,signal,observed)
         SELECT run_id,review_id,signal,? FROM (
            SELECT p.run_id,p.review_id,'owner' AS signal
            FROM review_publications p JOIN pr_owner_feedback o USING(run_id,attempt,head),
                 json_each(CASE WHEN json_valid(o.reviews) THEN o.reviews ELSE '[]' END) j
            WHERE p.run_id=? AND j.type='object' AND julianday(j.value->>'submitted_at') > julianday(p.finished)
              AND (upper(j.value->>'state')='CHANGES_REQUESTED'
                   OR json_array_length(j.value,'$.comments')>0)
            UNION ALL
            SELECT p.run_id,p.review_id,'ci'
            FROM review_publications p JOIN pr_ci_observations c USING(run_id,attempt,head),
                 json_each(CASE WHEN json_valid(c.checks) THEN c.checks ELSE '{}' END) j
            WHERE p.run_id=? AND j.type='object' AND julianday(j.value->>'completed') > julianday(p.finished)
         ) WHERE true ORDER BY review_id DESC
         ON CONFLICT(run_id,signal) DO NOTHING"
    ).bind(now).bind(run_id).bind(run_id).execute(conn).await?;
    Ok(rows.rows_affected())
}

#[derive(Debug)]
pub struct LandedReview {
    pub review_id: i64,
    pub head: String,
    pub tree: Option<String>,
    pub pr_url: Option<String>,
    pub revision: Option<String>,
}

pub async fn landed(pool: &SqlitePool, target: &str) -> sqlx::Result<Vec<LandedReview>> {
    sqlx::query(
        "SELECT p.review_id,p.head,p.tree,p.pr_url,
            (SELECT revision FROM delivery_rollout_prs WHERE url=lower(p.pr_url) LIMIT 1) revision
         FROM review_publications p WHERE p.target_id=? AND p.merged=1",
    )
    .bind(target)
    .fetch_all(pool)
    .await?
    .into_iter()
    .map(|r| {
        Ok(LandedReview {
            review_id: r.try_get("review_id")?,
            head: r.try_get("head")?,
            tree: r.try_get("tree")?,
            pr_url: r.try_get("pr_url")?,
            revision: r.try_get("revision")?,
        })
    })
    .collect()
}

pub async fn failed_revisions(pool: &SqlitePool, target: &str) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar(
        "SELECT DISTINCT v.head FROM verifier_stage_receipts v JOIN runs r ON r.id=v.run_id
         WHERE r.target_id=? AND v.outcome='fail' AND v.phase IN ('post-merge-batch','post-staging-deploy')"
    ).bind(target).fetch_all(pool).await
}

pub(crate) async fn history(
    conn: &mut SqliteConnection,
    evidence: &[(i64, bool, bool)],
    now: &str,
) -> sqlx::Result<u64> {
    let mut inserted = 0;
    for &(id, reverted, failed) in evidence {
        for (signal, found) in [("revert", reverted), ("stage", failed)] {
            if found {
                inserted += sqlx::query(
                    "INSERT INTO review_escapes(run_id,review_id,signal,observed)
                     SELECT run_id,id,?,? FROM rounds WHERE id=? AND kind='review' AND outcome='pass'
                     ON CONFLICT(run_id,signal) DO NOTHING"
                ).bind(signal).bind(now).bind(id).execute(&mut *conn).await?.rows_affected();
            }
        }
    }
    Ok(inserted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    const NOW: &str = "2026-12-15T12:00:00Z";

    async fn setup() -> SqliteConnection {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        crate::MIGRATOR.run(&mut conn).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,head)
             VALUES ('r',7,'OU-7','Feature','','','merged','2026-12-01T12:00:00Z','2026-12-01T12:00:00Z','abc');
             INSERT INTO rounds(id,run_id,attempt,round,kind,outcome,head,finished)
             VALUES(1,'r',1,1,'review','pass','abc','2026-12-01T11:59:00Z');"
        ).execute(&mut conn).await.unwrap();
        conn
    }

    async fn signals(conn: &mut SqliteConnection) -> Vec<String> {
        sqlx::query_scalar("SELECT signal FROM review_escapes ORDER BY signal")
            .fetch_all(conn)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn review_pairing_followup_window_is_inclusive_and_rescan_is_idempotent() {
        let mut conn = setup().await;
        sqlx::query("INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated)
           VALUES ('follow',7,'OU-7','Fix regression','','','done',?,?)").bind(NOW).bind(NOW).execute(&mut conn).await.unwrap();
        assert_eq!(reconcile(&mut conn, 13, NOW).await.unwrap(), 0);
        assert_eq!(reconcile(&mut conn, 14, NOW).await.unwrap(), 1);
        assert_eq!(reconcile(&mut conn, 14, NOW).await.unwrap(), 0);
        assert_eq!(signals(&mut conn).await, ["followup"]);
    }

    #[tokio::test]
    async fn review_pairing_owner_requires_a_finding_after_a_pass() {
        let mut conn = setup().await;
        for (state, time, count) in [
            ("APPROVED", NOW, 0),
            ("CHANGES_REQUESTED", "2026-11-29", 0),
            ("CHANGES_REQUESTED", NOW, 1),
        ] {
            let reviews = serde_json::json!([{"state":state,"submitted_at":time}]);
            sqlx::query(
                "INSERT OR REPLACE INTO pr_owner_feedback VALUES ('r',1,'abc','url','owner',?,?)",
            )
            .bind(NOW)
            .bind(reviews.to_string())
            .execute(&mut conn)
            .await
            .unwrap();
            assert_eq!(forge(&mut conn, "r", NOW).await.unwrap(), count);
        }
        assert_eq!(signals(&mut conn).await, ["owner"]);
    }

    #[tokio::test]
    async fn review_pairing_ci_requires_the_reviewed_head() {
        let mut conn = setup().await;
        for (head, count) in [("def", 0), ("abc", 1)] {
            sqlx::query("INSERT OR REPLACE INTO pr_ci_observations VALUES ('r',1,?,'url',?,?)")
                .bind(head)
                .bind(NOW)
                .bind(serde_json::json!({"job":{"completed":NOW}}).to_string())
                .execute(&mut conn)
                .await
                .unwrap();
            assert_eq!(forge(&mut conn, "r", NOW).await.unwrap(), count);
        }
        assert_eq!(signals(&mut conn).await, ["ci"]);
    }

    #[tokio::test]
    async fn review_pairing_history_records_each_source_once() {
        let mut conn = setup().await;
        let events = [(1, true, false), (1, false, true)];
        assert_eq!(history(&mut conn, &events, NOW).await.unwrap(), 2);
        assert_eq!(history(&mut conn, &events, NOW).await.unwrap(), 0);
        assert_eq!(signals(&mut conn).await, ["revert", "stage"]);
    }
}
