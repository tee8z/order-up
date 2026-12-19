//! Repository timeline from this kitchen's durable interval projections.
//! Text fields are bounded and redacted at ingestion by `controller_events`.

use serde::Serialize;
use sqlx::SqlitePool;

const NS_PER_MS: i64 = 1_000_000;
const MAX_WINDOW_MS: i64 = 31 * 86_400_000;
const STALE_MS: i64 = 300_000;

/// Original interval times let the client clip bars without losing evidence.
#[derive(Debug, Clone, Default, Serialize, sqlx::FromRow)]
pub struct Span {
    pub id: String,
    pub parent_id: Option<String>,
    pub repo: String,
    pub start_ms: i64,
    pub end_ms: Option<i64>,
    pub observed_ms: i64,
    pub stale: bool,
    pub kind: String,
    pub runtime: String,
    pub feature: Option<String>,
    pub workstream_id: Option<String>,
    pub contribution_id: Option<String>,
    pub run_id: Option<String>,
    pub attempt: Option<i64>,
    pub worker: Option<String>,
    pub node_name: Option<String>,
    pub claim_name: Option<String>,
    pub slot: Option<String>,
    pub agent: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub role: Option<String>,
    pub stage: Option<String>,
    pub queue_reason: Option<String>,
    pub requested_cpu_millis: Option<i64>,
    pub requested_mem_mib: Option<i64>,
    pub measured_cpu_millis: Option<i64>,
    pub measured_mem_mib: Option<i64>,
    pub end_reason: Option<String>,
    pub failure_category: Option<String>,
    pub sha: Option<String>,
    pub pr: Option<i64>,
    pub gate: Option<String>,
    /// Only the serving application can authorize a link to a run.
    #[sqlx(skip)]
    pub run_url: Option<String>,
}

/// Return 100 spans and one lookahead row, ordered even for simultaneous starts.
/// A fresh open interval extends to now. A stale one stops at its last observation.
pub async fn page(
    pool: &SqlitePool,
    from_ms: i64,
    to_ms: i64,
    now_ms: i64,
    repo: Option<&str>,
    offset: u32,
) -> sqlx::Result<Vec<Span>> {
    if from_ms < 0 || to_ms < from_ms || to_ms - from_ms > MAX_WINDOW_MS || now_ms < 0 {
        return Err(sqlx::Error::InvalidArgument(
            "invalid timeline window".into(),
        ));
    }
    let nanos = |ms: i64| {
        ms.checked_mul(NS_PER_MS)
            .ok_or_else(|| sqlx::Error::InvalidArgument("invalid timeline timestamp".into()))
    };
    let end_of_ms = |ms| nanos(ms).map(|ns| ns.saturating_add(NS_PER_MS - 1));

    // Different events can supply the SHA, PR and gate. Look up the latest
    // value of each via idx_controller_events_interval only for the page.
    // The column names below are fixed. All request parameters are bound.
    let latest = |column: &str| {
        format!(
            "(SELECT e.{column} FROM controller_events e
              WHERE e.interval_id=i.interval_id AND e.kitchen_id=i.kitchen_id AND e.repo=i.repo
                AND (e.run_id IS NULL OR e.run_id=i.run_id)
                AND (e.attempt IS NULL OR e.attempt=i.attempt)
                AND e.{column} IS NOT NULL
              ORDER BY e.source_time_ns DESC, e.rowid DESC LIMIT 1)"
        )
    };
    let sql = sqlx::AssertSqlSafe(format!(
        "WITH selected AS (
            SELECT rowid AS span_key FROM execution_intervals
             WHERE kitchen_id=(SELECT kitchen_id FROM kitchen_identity WHERE id=1)
               AND (?5 IS NULL OR repo=?5)
               AND started_at_ns <= MIN(?2, ?4)
               AND COALESCE(finished_at_ns,
                   CASE WHEN last_observed_at_ns BETWEEN ?3 AND ?4 THEN ?4
                        ELSE MIN(last_observed_at_ns, ?4) END) >= ?1
             ORDER BY started_at_ns, interval_id LIMIT 101 OFFSET ?6
         )
         SELECT interval_id AS id, parent_interval_id AS parent_id, repo,
                started_at_ns / 1000000 AS start_ms, finished_at_ns / 1000000 AS end_ms,
                last_observed_at_ns / 1000000 AS observed_ms,
                (finished_at_ns IS NULL AND last_observed_at_ns NOT BETWEEN ?3 AND ?4) AS stale,
                kind, runtime, feature, workstream_id, contribution_id, run_id, attempt,
                worker, node_name, claim_name, slot, agent, provider, model, role, stage,
                queue_reason, requested_cpu_millis, requested_mem_mib, measured_cpu_millis,
                measured_mem_mib, end_reason, failure_category,
                {} AS sha, {} AS pr, {} AS gate
           FROM execution_intervals i WHERE i.rowid IN (SELECT span_key FROM selected)
          ORDER BY started_at_ns, interval_id",
        latest("candidate_sha"),
        latest("pr_number"),
        latest("gate"),
    ));
    sqlx::query_as(sql)
        .bind(nanos(from_ms)?)
        .bind(end_of_ms(to_ms)?)
        .bind(nanos(now_ms - STALE_MS)?)
        .bind(end_of_ms(now_ms)?)
        .bind(repo)
        .bind(offset)
        .fetch_all(pool)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controller_events;
    use serde_json::json;

    async fn database() -> SqlitePool {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::MIGRATOR.run(&pool).await.unwrap();
        pool
    }

    #[tokio::test]
    async fn window_retains_crossing_times_and_only_advances_fresh_intervals() {
        let pool = database().await;
        sqlx::query(
            "WITH times(id, start, observed, finish) AS (VALUES
                ('ended', 1, 599999, 599999), ('lost', 2, 599999, NULL),
                ('stale', 3, 699999, NULL), ('fresh', 4, 700000, NULL),
                ('left', 5, 600000, 600000), ('right', 800000, 900000, 900000),
                ('later', 800001, 900000, 900000))
             INSERT INTO execution_intervals
                 (interval_id, kitchen_id, repo, kind, runtime,
                  started_at_ns, last_observed_at_ns, finished_at_ns)
             SELECT times.id, kitchen_id, 'org/app', 'coding', 'local',
                    start * 1000000, observed * 1000000, finish * 1000000
               FROM times CROSS JOIN kitchen_identity",
        )
        .execute(&pool)
        .await
        .unwrap();
        let spans = page(&pool, 600_000, 800_000, 1_000_000, None, 0)
            .await
            .unwrap();
        assert_eq!(
            spans.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
            ["stale", "fresh", "left", "right"]
        );
        assert!(spans[0].stale);
        assert_eq!(spans[0].observed_ms, 699_999);
        assert_eq!(spans[0].end_ms, None);
        assert!(spans[1..].iter().all(|s| !s.stale));
        assert_eq!(spans[2].start_ms, 5);
        assert_eq!(spans[3].end_ms, Some(900_000));
        let later = page(&pool, 950_000, 1_000_000, 1_000_000, None, 0)
            .await
            .unwrap();
        assert_eq!(later.len(), 1);
        assert_eq!(later[0].id, "fresh");
    }

    #[tokio::test]
    async fn simultaneous_starts_page_in_id_order_within_the_local_kitchen() {
        let pool = database().await;
        sqlx::query(
            "WITH RECURSIVE ids(n) AS (VALUES(102) UNION ALL SELECT n-1 FROM ids WHERE n>1)
             INSERT INTO execution_intervals
                 (interval_id, kitchen_id, repo, kind, runtime, started_at_ns, last_observed_at_ns)
             SELECT printf('%03d',n), kitchen_id, 'org/app', 'queue', 'local', 1, 1
               FROM ids CROSS JOIN kitchen_identity
             UNION ALL SELECT '000', 'foreign', 'org/app', 'queue', 'local', 1, 1",
        )
        .execute(&pool)
        .await
        .unwrap();
        // The foreign row sorts first. It must not consume a local page slot.
        let first = page(&pool, 0, 2, 2, None, 0).await.unwrap();
        assert_eq!(first.len(), 101);
        assert_eq!(first[0].id, "001");
        let second = page(&pool, 0, 2, 2, Some("org/app"), 100).await.unwrap();
        assert_eq!(second.len(), 2);
        assert_eq!(second[0].id, first[100].id);
        assert_eq!(second[1].id, "102");
        assert!(page(&pool, 0, 2, 2, Some("org/%"), 0)
            .await
            .unwrap()
            .is_empty());
        for (start, end) in [
            (-1, 2),
            (3, 2),
            (0, MAX_WINDOW_MS + 1),
            (i64::MAX, i64::MAX),
        ] {
            assert!(page(&pool, start, end, 2, None, 0).await.is_err());
        }
    }

    #[tokio::test]
    async fn replay_preserves_closed_worker_and_collects_only_scoped_evidence() {
        let pool = database().await;
        let kid = controller_events::kitchen_id(&pool).await.unwrap().unwrap();
        let batch = json!([
            {"schema_version":1, "observer":"verifier", "kind":"start", "source_event_id":"a",
             "interval_id":"verify", "parent_interval_id":"feature", "kitchen_id":kid,
             "repo":"org/app", "source_time_ns":1000000, "candidate_sha":"abc123", "gate":"test",
             "payload":{"runtime":"remote", "worker":"worker-3", "node_name":"host",
                        "claim_uid":"internal", "message":"private", "requested_mem_mib":1024}},
            {"schema_version":1, "observer":"verifier", "kind":"end", "source_event_id":"b",
             "interval_id":"verify", "kitchen_id":kid, "repo":"org/app", "source_time_ns":3000000,
             "pr_number":42, "payload":{"end_reason":"passed", "measured_mem_mib":512}},
            {"schema_version":1, "observer":"verifier", "kind":"point", "source_event_id":"c",
             "interval_id":"verify", "kitchen_id":kid, "repo":"other/app", "source_time_ns":4000000,
             "candidate_sha":"bad", "gate":"other", "pr_number":77}
        ]);
        let events = controller_events::decode_batch(batch.to_string().as_bytes())
            .unwrap()
            .authorize(controller_events::ObserverScope::owner(kid))
            .unwrap();
        {
            let mut conn = pool.acquire().await.unwrap();
            for _ in 0..2 {
                events.ingest(&mut conn, 5_000_000).await.unwrap();
            }
        }
        let spans = page(&pool, 2, 3, 1_000_000, None, 0).await.unwrap();
        assert_eq!(spans.len(), 1);
        let span = &spans[0];
        assert_eq!(span.parent_id.as_deref(), Some("feature"));
        assert_eq!(span.runtime, "remote");
        assert_eq!(span.worker.as_deref(), Some("worker-3"));
        assert_eq!(span.node_name.as_deref(), Some("host"));
        assert_eq!(span.sha.as_deref(), Some("abc123"));
        assert_eq!(span.pr, Some(42));
        assert_eq!(span.gate.as_deref(), Some("test"));
        assert_eq!(span.end_reason.as_deref(), Some("passed"));
        assert_eq!(span.requested_mem_mib, Some(1024));
        assert_eq!(span.measured_mem_mib, Some(512));
        assert_eq!(span.run_url, None);
        let wire = serde_json::to_string(span).unwrap();
        for hidden in [
            "private",
            "internal",
            "kitchen_id",
            "claim_uid",
            "status_rank",
        ] {
            assert!(!wire.contains(hidden));
        }
    }
}
