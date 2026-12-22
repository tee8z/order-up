//! Single read transaction per remote Builder page. Never contacts the cluster.
use order_up_core::builder::{
    Activity, BuilderCapacity, BuilderWorker, Coverage, Origin, RemoteBuilder,
};
use sqlx::{Row, SqlitePool};

const STALE_NS: i64 = 300_000_000_000;
const PAGE_SIZE: i64 = 24;
/// Observed CI that has not been seen for this long is no longer shown. It is
/// far longer than [`STALE_NS`] on purpose: the Land Queue only polls a PR while
/// it is waiting, so an interval for a job still running when the entry settles
/// is never closed by a later poll and would otherwise sit on the board forever.
/// Freshness, not this horizon, decides whether a row counts as activity.
const OBSERVED_HORIZON_NS: i64 = 6 * 3_600_000_000_000;

fn coverage(observed: Option<i64>, now: i64) -> Coverage {
    match observed {
        None => Coverage::Missing,
        Some(at) if at > now || now.saturating_sub(at) > STALE_NS => Coverage::Stale,
        Some(_) => Coverage::Fresh,
    }
}

#[derive(Debug, sqlx::FromRow)]
pub struct Completion {
    pub repo: String,
    pub run_id: Option<String>,
    pub title: String,
    pub outcome: String,
    pub duration_ns: i64,
    pub finished_at_ns: i64,
}

/// A full cluster poll establishes coverage even when no workers are left.
/// Unrelated quota samples cannot establish worker coverage.
pub async fn snapshot(
    pool: &SqlitePool,
    now: i64,
    offset: u32,
) -> sqlx::Result<(RemoteBuilder, Vec<Completion>)> {
    let mut tx = pool.begin().await?;
    let mut board = RemoteBuilder {
        offset: offset as usize,
        ..Default::default()
    };
    // Observed rows within [`OBSERVED_HORIZON_NS`] but outside [`STALE_NS`]:
    // kept visible, not counted as activity. See the `board.activity` note.
    let mut observed_fresh = 0usize;
    let capacity = sqlx::query(
        "SELECT * FROM capacity_samples WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1)
         ORDER BY observed_at_ns DESC, id DESC LIMIT 1",
    ).fetch_optional(&mut *tx).await?;
    if let Some(row) = capacity {
        let at = row.try_get("observed_at_ns")?;
        board.capacity = BuilderCapacity {
            coverage: coverage(Some(at), now),
            observed_ms: Some(at / 1_000_000),
            scope: row.try_get("scope")?,
            quota_cpu_millis: row.try_get("quota_cpu_millis")?,
            used_cpu_millis: row.try_get("used_cpu_millis")?,
            quota_mem_mib: row.try_get("quota_mem_mib")?,
            used_mem_mib: row.try_get("used_mem_mib")?,
            slots_total: row.try_get("slots_total")?,
            slots_used: row.try_get("slots_used")?,
        };
    }
    let latest: Option<i64> = sqlx::query_scalar(
        "SELECT MAX(last_observed_at_ns) FROM execution_intervals
         WHERE kitchen_id = (SELECT kitchen_id FROM kitchen_identity WHERE id=1) AND runtime='remote'
           AND COALESCE(provider,'') != 'github-actions'",
    ).fetch_one(&mut *tx).await?;

    // Group overlapping phases by claim UID, never by a reusable pod name.
    // Compute node badges and full totals before pagination, including on an empty page.
    let rows = sqlx::query(
        "WITH phases AS (
            SELECT CASE WHEN i.claim_uid IS NULL THEN 'interval:' || i.interval_id
                        ELSE 'claim:' || i.claim_uid END AS id, i.repo, i.kind,
                   CASE WHEN i.provider='github-actions' THEN 'observed' ELSE 'managed' END AS origin,
                   CASE WHEN i.provider='github-actions' THEN COALESCE(i.stage,i.kind)
                        ELSE COALESCE(i.worker,c.worker) END AS pod,
                   NULLIF(TRIM(COALESCE(i.node_name,c.node_name)), '') AS node_name,
                   COALESCE(i.role,CASE WHEN i.kind='coding' THEN 'agent' ELSE i.kind END) AS role,
                   CASE WHEN i.kind='queue' THEN 'queued'
                        WHEN i.kind IN ('provision','admit','setup') OR i.status_rank=0 THEN 'provisioning'
                        ELSE 'running' END AS state,
                   COALESCE(i.failure_category, i.queue_reason) AS reason,
                   MAX(i.last_observed_at_ns,COALESCE(c.last_observed_at_ns,0)) AS observed,
                   ROW_NUMBER() OVER (
                       PARTITION BY i.claim_uid, CASE WHEN i.claim_uid IS NULL THEN i.interval_id END
                       ORDER BY i.last_observed_at_ns DESC,i.started_at_ns DESC,i.interval_id
                   ) AS phase
            FROM execution_intervals i
            LEFT JOIN worker_claims c ON i.claim_uid=c.claim_uid AND i.repo=c.repo AND i.kitchen_id=c.kitchen_id
            WHERE i.kitchen_id=(SELECT kitchen_id FROM kitchen_identity WHERE id=1)
              AND i.kind != 'cleanup' AND i.runtime='remote' AND i.finished_at_ns IS NULL AND c.released_at_ns IS NULL
              AND (COALESCE(i.provider,'') != 'github-actions' OR i.last_observed_at_ns >= ?5)
        ), active AS (
            SELECT *, (observed < ?1 OR observed > ?2) AS stale,
                (observed < ?1 OR observed > ?2 OR reason IS NOT NULL OR state!='running') AS degraded
            FROM phases WHERE phase=1
        ), totals AS (
            SELECT COUNT(*) FILTER (WHERE origin='managed') AS total,
                   COUNT(*) FILTER (WHERE origin='observed') AS observed_count,
                   COUNT(*) FILTER (WHERE origin='observed' AND NOT stale) AS observed_fresh,
                   COUNT(*) FILTER (WHERE origin='managed' AND NOT stale AND state='running') AS running,
                   COUNT(*) FILTER (WHERE origin='managed' AND NOT stale AND state='running' AND role IN ('agent','coding')) AS coding,
                   COUNT(*) FILTER (WHERE origin='managed' AND NOT stale AND state='running'
                     AND role NOT IN ('agent','coding') AND (kind='verify' OR role IN ('verify','verifier'))) AS gating,
                   COUNT(*) FILTER (WHERE origin='managed' AND NOT stale AND state='provisioning') AS provisioning,
                   COUNT(*) FILTER (WHERE origin='managed' AND NOT stale AND state='queued') AS queued,
                   COUNT(*) FILTER (WHERE origin='managed' AND degraded) AS degraded_count FROM active
        ), page AS (
            SELECT *, COUNT(*) OVER node AS node_total, SUM(degraded) OVER node AS node_degraded
            FROM active WINDOW node AS (PARTITION BY origin,node_name,state='queued')
            ORDER BY origin='observed',state='queued',node_name,id LIMIT ?3 OFFSET ?4
        )
        SELECT * FROM totals LEFT JOIN page ON 1 ORDER BY origin='observed',state='queued',node_name,id",
    )
    .bind(now.saturating_sub(STALE_NS)).bind(now).bind(PAGE_SIZE).bind(offset)
    .bind(now.saturating_sub(OBSERVED_HORIZON_NS))
    .fetch_all(&mut *tx).await?;
    for row in rows {
        board.total = row.try_get::<i64, _>("total")? as usize;
        board.observed = row.try_get::<i64, _>("observed_count")? as usize;
        observed_fresh = row.try_get::<i64, _>("observed_fresh")? as usize;
        board.running = row.try_get::<i64, _>("running")? as usize;
        board.coding = row.try_get::<i64, _>("coding")? as usize;
        board.gating = row.try_get::<i64, _>("gating")? as usize;
        board.provisioning = row.try_get::<i64, _>("provisioning")? as usize;
        board.queued = row.try_get::<i64, _>("queued")? as usize;
        board.degraded = row.try_get::<i64, _>("degraded_count")? as usize;
        let Some(id) = row.try_get("id")? else { break };
        board.workers.push(BuilderWorker {
            id,
            origin: if row.try_get::<String, _>("origin")? == "observed" {
                Origin::Observed
            } else {
                Origin::Managed
            },
            repo: row.try_get("repo")?,
            pod: row.try_get("pod")?,
            node_name: row.try_get("node_name")?,
            node_total: row.try_get::<i64, _>("node_total")? as usize,
            node_degraded: row.try_get::<i64, _>("node_degraded")? as usize,
            role: row.try_get("role")?,
            state: row.try_get("state")?,
            reason: row.try_get("reason")?,
            stale: row.try_get("stale")?,
            observed_ms: row.try_get::<i64, _>("observed")? / 1_000_000,
        });
    }
    board.omitted = (board.total + board.observed).saturating_sub(board.workers.len());
    // Only a *freshly* observed job means activity. `board.observed` keeps the
    // wider [`OBSERVED_HORIZON_NS`] set so an orphaned interval stays visible
    // (flagged stale) instead of vanishing, but an interval last seen hours ago
    // is not activity, and saying so would contradict Health, which calls the
    // same row stale after [`STALE_NS`].
    let live = board.running + board.queued + board.provisioning;
    // The controller records k8s1-cap-* in the same transaction as the complete
    // sandbox census. A generic capacity sample does not imply an idle kitchen.
    let census: Option<i64> = sqlx::query_scalar(
        "SELECT MAX(source_time_ns) FROM controller_events
         WHERE kitchen_id=(SELECT kitchen_id FROM kitchen_identity WHERE id=1)
           AND observer='controller' AND source_event_id >= 'k8s1-cap-' AND source_event_id < 'k8s1-cap.'",
    ).fetch_one(&mut *tx).await?;
    let last = latest.max(census);
    board.observed_ms = last.map(|ns| ns / 1_000_000);
    board.coverage = if board.total > live && live == 0 {
        Coverage::Stale
    } else {
        coverage(last, now)
    };
    board.activity = if live > 0 {
        Activity::Managed
    } else if observed_fresh > 0 {
        Activity::Observed
    } else {
        Activity::Idle
    };
    let completed = sqlx::query_as(
        "SELECT repo,run_id,COALESCE(stage,worker,kind) AS title,
            COALESCE(failure_category,end_reason,'unknown') AS outcome,
            finished_at_ns-started_at_ns AS duration_ns,finished_at_ns
         FROM execution_intervals WHERE runtime='remote' AND finished_at_ns IS NOT NULL
         AND kitchen_id=(SELECT kitchen_id FROM kitchen_identity WHERE id=1)
         AND COALESCE(provider,'') NOT IN ('github-actions', 'kubernetes')
         AND kind IN ('verify','run','land') ORDER BY finished_at_ns DESC,interval_id LIMIT 8",
    )
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((board, completed))
}
