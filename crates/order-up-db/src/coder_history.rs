//! Bounded training data for the advisory first-verification classifier.
use sqlx::SqlitePool;

#[derive(Debug, sqlx::FromRow, PartialEq)]
pub struct CoderOutcomes {
    pub provider: String,
    pub model: String,
    pub observations: i64,
    pub failures: i64,
}

#[cfg(feature = "test-support")]
tokio::task_local! {
    /// Simulate an unresponsive history read without starving other database users.
    pub static STALL_CODER_HISTORY: ();
}

/// Check the controller's persisted marker/receipt pair in pipeline fixtures.
#[cfg(feature = "test-support")]
pub async fn has_execution_receipt(pool: &SqlitePool, marker_id: i64) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM rounds m JOIN verifier_stage_receipts s
              ON s.run_id = m.run_id AND s.attempt = m.attempt AND s.head = m.head
             AND s.outcome = m.outcome AND s.stage_hash = m.detail AND s.execution_id = m.execution_id
            WHERE m.id = ? AND m.kind = 'coder_verification' AND length(m.execution_id) = 36
              AND s.phase = 'verification'
        )",
    )
    .bind(marker_id)
    .fetch_one(pool)
    .await
}

/// Count at most one fresh full verification per prior implementation run.
/// Start with a bounded rowid walk, then use indexed per-attempt lookups.
/// Stage receipts can be replaced on a later execution. Require a receipt in
/// the first round's window. A timestamp at either boundary is ambiguous
/// without an execution marker following that round and preceding the next.
pub async fn first_verifications(
    pool: &SqlitePool,
    run_id: &str,
    stage_hash: &str,
    since: &str,
) -> Result<Vec<CoderOutcomes>, sqlx::Error> {
    #[cfg(feature = "test-support")]
    if STALL_CODER_HISTORY.try_with(|_| ()).is_ok() {
        return std::future::pending().await;
    }

    sqlx::query_as(
        "WITH recent AS MATERIALIZED (
            SELECT id, target_id, profile_hash, created, cancel
            FROM runs ORDER BY rowid DESC LIMIT 512
         )
         SELECT c.provider, c.model, COUNT(*) AS observations,
                SUM(v.outcome = 'fail') AS failures
         FROM runs current_run CROSS JOIN recent r
         CROSS JOIN coding_sessions c ON c.run_id = r.id AND c.attempt = 1
         JOIN rounds v ON v.id = (
             SELECT id FROM rounds
             WHERE run_id = r.id AND attempt = 1 AND kind = 'full'
             ORDER BY id LIMIT 1
         )
         WHERE current_run.id = ? AND r.id <> current_run.id
           AND r.target_id = current_run.target_id AND r.profile_hash = current_run.profile_hash
           AND r.created <= current_run.created AND r.profile_hash <> ''
           AND r.created >= ? AND r.cancel = 0
           AND v.outcome IN ('pass', 'fail')
           AND EXISTS (
             SELECT 1 FROM rounds a WHERE a.run_id = r.id AND a.attempt = 1
               AND a.kind = 'coder_assignment' AND a.id < v.id
               AND CASE WHEN json_valid(a.detail) THEN
                 json_extract(a.detail, '$.session') = c.session
                 AND json_extract(a.detail, '$.coder.provider') = c.provider
                 AND json_extract(a.detail, '$.coder.model') = c.model
               ELSE 0 END
           )
           AND EXISTS (
             SELECT 1 FROM verifier_stage_receipts s
             WHERE s.run_id = r.id AND s.attempt = 1 AND s.head = v.head
               AND s.stage_hash = ? AND s.phase = 'verification' AND s.outcome = v.outcome
               AND s.recorded_at BETWEEN v.started AND v.finished
               AND (
                 (s.recorded_at > v.started AND s.recorded_at < v.finished)
                 OR EXISTS (
                   SELECT 1 FROM rounds m
                   WHERE m.run_id = v.run_id AND m.attempt = v.attempt
                     AND m.kind = 'coder_verification' AND m.id > v.id
                     AND m.head = v.head AND m.started = v.started
                     AND m.outcome = v.outcome AND m.detail = s.stage_hash
                     AND NOT EXISTS (
                       SELECT 1 FROM rounds later
                       WHERE later.run_id = v.run_id AND later.attempt = v.attempt
                         AND later.kind = 'full' AND later.id > v.id AND later.id < m.id
                     )
                 )
               )
           )
         GROUP BY c.provider, c.model",
    )
    .bind(run_id)
    .bind(since)
    .bind(stage_hash)
    .fetch_all(pool)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn first_verifications_require_scoped_matching_fresh_evidence() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint,
                                stage, created, updated, target_id, profile_hash)
             SELECT name, row_number() OVER (), name, '', '', name, 'failed', '2026-12-20',
                    '2026-12-20', 'demo', 'p'
             FROM (SELECT 'current' AS name UNION ALL SELECT 'pass' UNION ALL SELECT 'fail'
                   UNION ALL SELECT 'retry' UNION ALL SELECT 'replay' UNION ALL SELECT 'old'
                   UNION ALL SELECT 'foreign' UNION ALL SELECT 'mismatch' UNION ALL SELECT 'drift'
                   UNION ALL SELECT 'other_target' UNION ALL SELECT 'late' UNION ALL SELECT 'tie'
                   UNION ALL SELECT 'prior' UNION ALL SELECT 'rechecked'
                   UNION ALL SELECT 'pending_tie' UNION ALL SELECT 'interior');
             INSERT INTO coding_sessions (run_id,attempt,session,base,bundle,provider,model,preferences,deadline)
             SELECT id,1,id,'base','bundle','local','m','{}',0 FROM runs;
             INSERT INTO rounds (run_id,attempt,round,kind,detail)
             SELECT id,1,1,'coder_assignment',
                    json_object('session',id,'coder',json_object('provider','local','model','m'))
             FROM runs;
             INSERT INTO rounds (run_id,attempt,round,kind,head,outcome,started,finished)
             SELECT id,1,1,'full','head',CASE id WHEN 'fail' THEN 'fail' ELSE 'pass' END,
                    '2026-12-20T10:00:00+00:00','2026-12-20T10:00:10+00:00' FROM runs;
             INSERT INTO verifier_stage_receipts (run_id,head,tree,stage_hash,phase,stage_name,
                                                   inputs_digest,outcome,attempt,recorded_at)
             SELECT run_id,head,'tree','gate','verification','test','hash',outcome,1,finished
             FROM rounds WHERE kind = 'full' AND run_id NOT IN ('replay','rechecked');
             -- Genuine fast executions have explicit evidence even at the boundary.
             INSERT INTO rounds (run_id,attempt,round,kind,head,outcome,started,detail)
             SELECT run_id,1,1,'coder_verification',head,outcome,started,'gate'
             FROM rounds WHERE kind = 'full'
               AND run_id NOT IN ('tie','pending_tie','interior','rechecked','replay');
             -- Older evidence strictly inside the time window remains usable.
             UPDATE verifier_stage_receipts SET recorded_at = '2026-12-20T10:00:05+00:00'
               WHERE run_id = 'interior';
             UPDATE runs SET target_id = 'other' WHERE id = 'other_target';
             UPDATE verifier_stage_receipts SET recorded_at = '2026-12-20T09:59:59+00:00'
               WHERE run_id = 'prior';
             -- pending_tie has a replacement receipt at the replay's finish, but
             -- no second round yet. tie also has a second round, in the same second.
             UPDATE rounds SET started = finished WHERE kind = 'full'
               AND run_id IN ('pending_tie','tie');
             -- First pass was a replay. Only the second execution produced a receipt.
             INSERT INTO rounds (run_id,attempt,round,kind,head,outcome,started,finished)
             SELECT id,1,2,'full','head','pass',
                    CASE WHEN id = 'tie' THEN '2026-12-20T10:00:10+00:00'
                         ELSE '2026-12-20T10:01:00+00:00' END,
                    '2026-12-20T10:01:10+00:00' FROM runs WHERE id IN ('tie','rechecked');
             INSERT INTO verifier_stage_receipts (run_id,head,tree,stage_hash,phase,stage_name,
                                                   inputs_digest,outcome,attempt,recorded_at)
             SELECT run_id,head,'tree','gate','verification','test','hash',outcome,1,finished
             FROM rounds WHERE run_id = 'rechecked' AND round = 2;
             INSERT INTO rounds (run_id,attempt,round,kind,head,outcome,started,detail)
             SELECT run_id,1,2,'coder_verification',head,outcome,started,'gate'
             FROM rounds WHERE kind = 'full' AND round = 2;
             -- A later receipt may arrive before that execution writes its full round.
             UPDATE verifier_stage_receipts SET recorded_at = '2026-12-20T10:01:01+00:00'
               WHERE run_id = 'late';
             UPDATE runs SET profile_hash = 'other' WHERE id = 'foreign';
             UPDATE runs SET created = '2026-01-01' WHERE id = 'old';
             UPDATE coding_sessions SET session = 'different' WHERE run_id = 'mismatch';
             UPDATE verifier_stage_receipts SET attempt = 2 WHERE run_id = 'retry';
             UPDATE verifier_stage_receipts SET stage_hash = 'other' WHERE run_id = 'drift';"
        ).execute(&pool).await.unwrap();
        let rows = first_verifications(&pool, "current", "gate", "2026-12-01")
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![CoderOutcomes {
                provider: "local".into(),
                model: "m".into(),
                observations: 3,
                failures: 1,
            }]
        );
    }
}
