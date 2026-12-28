//! Durable per-head merge risk gate assessments and revert-rate calibration queries
//! (`0041_compatible_merge_risk_assessments`, OUOSS-71).

use order_up_core::format_utc_seconds;
use order_up_core::risk_gate::{RiskGateMode, RiskLevel};
use order_up_core::{OrderUpError, Result};
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;

/// Lifecycle state of a single `(run_id, attempt, head)` merge risk gate assessment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum RiskGateAssessmentStatus {
    Pending,
    Completed,
    Failed,
}

impl RiskGateAssessmentStatus {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    pub(crate) fn parse(raw: &str) -> Option<Self> {
        match raw {
            "pending" => Some(Self::Pending),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// How a merged PR landed, used to stratify revert rates (`auto` vs `human`).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum MergePathKind {
    Auto,
    Human,
}

impl MergePathKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Human => "human",
        }
    }
}

/// Persisted `merge_risk_assessments` row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MergeRiskAssessmentRow {
    pub id: i64,
    pub run_id: String,
    pub attempt: i64,
    pub target_id: String,
    pub pr_number: u64,
    pub pr_url: String,
    pub head: String,
    pub mode: RiskGateMode,
    pub status: RiskGateAssessmentStatus,
    pub eligible: bool,
    pub overall_risk: Option<RiskLevel>,
    pub effective_risk: Option<RiskLevel>,
    pub provider: String,
    pub model: String,
    pub session_id: String,
    pub assessment_json: Option<String>,
    pub decision_reason: String,
    pub pr_comment_posted: bool,
    pub created: String,
    pub updated: String,
}

/// Request to reserve a crash-safe `pending` assessment row before launching the agent.
#[derive(Clone, Debug)]
pub struct BeginRiskGateAssessmentRequest {
    pub run_id: String,
    pub attempt: i64,
    pub target_id: String,
    pub pr_number: u64,
    pub pr_url: String,
    pub head: String,
    pub mode: RiskGateMode,
    pub provider: String,
    pub model: String,
    pub session_id: String,
}

/// Result of reserving a merge risk gate assessment for `(run_id, attempt, head)`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BeginRiskGateOutcome {
    /// A brand-new `pending` row was inserted; caller owns launching the assessment session.
    Started(MergeRiskAssessmentRow),
    /// A row already existed (`pending`, `completed`, or `failed`); caller must not reroll.
    Existing(MergeRiskAssessmentRow),
}

/// Request to finalize a `pending` assessment row as `completed` or `failed`.
#[derive(Clone, Debug)]
pub struct FinishRiskGateAssessmentRequest {
    pub run_id: String,
    pub attempt: i64,
    pub head: String,
    pub status: RiskGateAssessmentStatus,
    pub eligible: bool,
    pub overall_risk: Option<RiskLevel>,
    pub effective_risk: Option<RiskLevel>,
    pub assessment_json: Option<String>,
    pub decision_reason: String,
}

/// Aggregated risk-gate assessment counter row for Prometheus export.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RiskGateAssessmentCountRow {
    pub target_id: String,
    pub mode: String,
    pub status: String,
    pub risk_tier: String,
    pub eligible: bool,
    pub count: u64,
}

/// Aggregated merged/reverted PR counts stratified by target, merge path (`auto` vs `human`),
/// and risk tier (`low` | `medium` | `high` | `unassessed`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MergeOutcomeCalibrationRow {
    pub target_id: String,
    pub merge_path: MergePathKind,
    pub risk_tier: String,
    pub merged_count: u64,
    pub reverted_count: u64,
}

async fn relation_exists(conn: &mut SqliteConnection, kind: &str, name: &str) -> Result<bool> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = ? AND name = ?)",
    )
    .bind(kind)
    .bind(name)
    .fetch_one(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(exists != 0)
}

async fn table_exists(conn: &mut SqliteConnection) -> Result<bool> {
    relation_exists(conn, "table", "merge_risk_assessments").await
}

fn row_from_sqlite(row: sqlx::sqlite::SqliteRow) -> Result<MergeRiskAssessmentRow> {
    let mode_raw: String = row
        .try_get("mode")
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let mode = RiskGateMode::parse(&mode_raw)
        .filter(|m| m.is_active())
        .ok_or_else(|| {
            OrderUpError::Database(format!("invalid merge_risk_assessments.mode `{mode_raw}`"))
        })?;
    let status_raw: String = row
        .try_get("status")
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let status = RiskGateAssessmentStatus::parse(&status_raw).ok_or_else(|| {
        OrderUpError::Database(format!(
            "invalid merge_risk_assessments.status `{status_raw}`"
        ))
    })?;
    let overall_raw: Option<String> = row
        .try_get("overall_risk")
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let overall_risk = match overall_raw {
        Some(raw) => Some(RiskLevel::parse(&raw).ok_or_else(|| {
            OrderUpError::Database(format!(
                "invalid merge_risk_assessments.overall_risk `{raw}`"
            ))
        })?),
        None => None,
    };
    let effective_raw: Option<String> = row
        .try_get("effective_risk")
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let effective_risk = match effective_raw {
        Some(raw) => Some(RiskLevel::parse(&raw).ok_or_else(|| {
            OrderUpError::Database(format!(
                "invalid merge_risk_assessments.effective_risk `{raw}`"
            ))
        })?),
        None => None,
    };
    let pr_number_i64: i64 = row
        .try_get("pr_number")
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let pr_number = u64::try_from(pr_number_i64)
        .map_err(|_| OrderUpError::Database(format!("negative pr_number {pr_number_i64}")))?;
    let eligible_i64: i64 = row
        .try_get("eligible")
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let comment_i64: i64 = row
        .try_get("pr_comment_posted")
        .map_err(|e| OrderUpError::Database(e.to_string()))?;

    Ok(MergeRiskAssessmentRow {
        id: row
            .try_get("id")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        run_id: row
            .try_get("run_id")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        attempt: row
            .try_get("attempt")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        target_id: row
            .try_get("target_id")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        pr_number,
        pr_url: row
            .try_get("pr_url")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        head: row
            .try_get("head")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        mode,
        status,
        eligible: eligible_i64 != 0,
        overall_risk,
        effective_risk,
        provider: row
            .try_get("provider")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        model: row
            .try_get("model")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        session_id: row
            .try_get("session_id")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        assessment_json: row
            .try_get("assessment_json")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        decision_reason: row
            .try_get("decision_reason")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        pr_comment_posted: comment_i64 != 0,
        created: row
            .try_get("created")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
        updated: row
            .try_get("updated")
            .map_err(|e| OrderUpError::Database(e.to_string()))?,
    })
}

pub(crate) async fn get_assessment(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    head: &str,
) -> Result<Option<MergeRiskAssessmentRow>> {
    if !table_exists(conn).await? {
        return Ok(None);
    }
    let row = sqlx::query(
        "SELECT id, run_id, attempt, target_id, pr_number, pr_url, head, mode, status,
                eligible, overall_risk, effective_risk, provider, model, session_id,
                assessment_json, decision_reason, pr_comment_posted, created, updated
         FROM merge_risk_assessments
         WHERE run_id = ? AND attempt = ? AND head = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(head)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    row.map(row_from_sqlite).transpose()
}

pub(crate) async fn begin_assessment(
    conn: &mut SqliteConnection,
    req: &BeginRiskGateAssessmentRequest,
    now: OffsetDateTime,
) -> Result<BeginRiskGateOutcome> {
    if !req.mode.is_active() {
        return Err(OrderUpError::Config(
            "cannot persist a merge risk gate assessment with mode=off".into(),
        ));
    }
    let stamp = format_utc_seconds(now);
    let pr_number = i64::try_from(req.pr_number)
        .map_err(|_| OrderUpError::Config("pr_number exceeds i64".into()))?;
    let res = sqlx::query(
        "INSERT OR IGNORE INTO merge_risk_assessments
         (run_id, attempt, target_id, pr_number, pr_url, head, mode, status,
          eligible, overall_risk, effective_risk, provider, model, session_id,
          assessment_json, decision_reason, pr_comment_posted, created, updated)
         VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', 0, NULL, NULL, ?, ?, ?, NULL, '', 0, ?, ?)",
    )
    .bind(&req.run_id)
    .bind(req.attempt)
    .bind(&req.target_id)
    .bind(pr_number)
    .bind(&req.pr_url)
    .bind(&req.head)
    .bind(req.mode.as_str())
    .bind(&req.provider)
    .bind(&req.model)
    .bind(&req.session_id)
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    let row = get_assessment(conn, &req.run_id, req.attempt, &req.head)
        .await?
        .ok_or_else(|| {
            OrderUpError::Database("merge_risk_assessments row missing after insert".into())
        })?;
    if res.rows_affected() > 0 {
        Ok(BeginRiskGateOutcome::Started(row))
    } else {
        Ok(BeginRiskGateOutcome::Existing(row))
    }
}

pub(crate) async fn finish_assessment(
    conn: &mut SqliteConnection,
    req: &FinishRiskGateAssessmentRequest,
    now: OffsetDateTime,
) -> Result<MergeRiskAssessmentRow> {
    let stamp = format_utc_seconds(now);
    let eligible_int: i64 = if req.eligible && req.status == RiskGateAssessmentStatus::Completed {
        1
    } else {
        0
    };
    sqlx::query(
        "UPDATE merge_risk_assessments
         SET status = ?, eligible = ?, overall_risk = ?, effective_risk = ?,
             assessment_json = ?, decision_reason = ?, updated = ?
         WHERE run_id = ? AND attempt = ? AND head = ?",
    )
    .bind(req.status.as_str())
    .bind(eligible_int)
    .bind(req.overall_risk.map(RiskLevel::as_str))
    .bind(req.effective_risk.map(RiskLevel::as_str))
    .bind(req.assessment_json.as_deref())
    .bind(&req.decision_reason)
    .bind(&stamp)
    .bind(&req.run_id)
    .bind(req.attempt)
    .bind(&req.head)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    get_assessment(conn, &req.run_id, req.attempt, &req.head)
        .await?
        .ok_or_else(|| {
            OrderUpError::Database("merge_risk_assessments row missing after finish".into())
        })
}

pub(crate) async fn mark_comment_posted(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    head: &str,
    now: OffsetDateTime,
) -> Result<()> {
    let stamp = format_utc_seconds(now);
    sqlx::query(
        "UPDATE merge_risk_assessments
         SET pr_comment_posted = 1, updated = ?
         WHERE run_id = ? AND attempt = ? AND head = ?",
    )
    .bind(&stamp)
    .bind(run_id)
    .bind(attempt)
    .bind(head)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

/// Checks whether browser/UI verification checks were recorded for `(run_id, attempt, head)`.
pub(crate) async fn has_browser_verification(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    head: &str,
) -> Result<bool> {
    let browser_checks: i64 = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1
             FROM browser_review_checks b
             JOIN review_handles rh ON rh.session = b.session
             JOIN rounds r ON r.id = rh.round_id
             WHERE r.run_id = ? AND r.attempt = ? AND b.head = ?
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(head)
    .fetch_one(&mut *conn)
    .await
    .unwrap_or(0);
    if browser_checks != 0 {
        return Ok(true);
    }
    let stage_receipt: i64 = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1
             FROM verifier_stage_receipts
             WHERE run_id = ? AND attempt = ? AND head = ?
               AND outcome = 'pass'
               AND (lower(phase) LIKE '%browser%' OR lower(phase) LIKE '%ui%' OR lower(stage_key) LIKE '%browser%' OR lower(stage_key) LIKE '%ui%')
         )",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(head)
    .fetch_one(&mut *conn)
    .await
    .unwrap_or(0);
    Ok(stage_receipt != 0)
}

/// Aggregated risk-gate assessment counters for Prometheus export.
pub(crate) async fn assessment_counts(
    conn: &mut SqliteConnection,
) -> Result<Vec<RiskGateAssessmentCountRow>> {
    if !table_exists(conn).await? {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT target_id,
                mode,
                status,
                COALESCE(effective_risk, 'unknown') AS risk_tier,
                eligible,
                COUNT(*) AS cnt
         FROM merge_risk_assessments
         GROUP BY target_id, mode, status, COALESCE(effective_risk, 'unknown'), eligible
         ORDER BY target_id, mode, status, risk_tier, eligible",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    rows.into_iter()
        .map(|row| {
            let eligible_i64: i64 = row
                .try_get("eligible")
                .map_err(|e| OrderUpError::Database(e.to_string()))?;
            let cnt_i64: i64 = row
                .try_get("cnt")
                .map_err(|e| OrderUpError::Database(e.to_string()))?;
            Ok(RiskGateAssessmentCountRow {
                target_id: row
                    .try_get("target_id")
                    .map_err(|e| OrderUpError::Database(e.to_string()))?,
                mode: row
                    .try_get("mode")
                    .map_err(|e| OrderUpError::Database(e.to_string()))?,
                status: row
                    .try_get("status")
                    .map_err(|e| OrderUpError::Database(e.to_string()))?,
                risk_tier: row
                    .try_get("risk_tier")
                    .map_err(|e| OrderUpError::Database(e.to_string()))?,
                eligible: eligible_i64 != 0,
                count: u64::try_from(cnt_i64).unwrap_or(0),
            })
        })
        .collect()
}

/// Compare merged PRs and revert counts across auto-merged (`land_queue.queued_by = 'controller'`)
/// vs human-merged PRs, stratified by `target_id` and risk-gate `effective_risk` (`unassessed`
/// when no completed risk assessment exists).
pub(crate) async fn merge_outcome_calibration(
    conn: &mut SqliteConnection,
) -> Result<Vec<MergeOutcomeCalibrationRow>> {
    if !relation_exists(conn, "view", "review_publications").await?
        || !relation_exists(conn, "table", "land_queue").await?
        || !relation_exists(conn, "table", "review_escapes").await?
    {
        return Ok(Vec::new());
    }
    let has_risk_table = table_exists(conn).await?;
    let sql: &'static str = if has_risk_table {
        "SELECT merged_runs.target_id,
                merged_runs.merge_path,
                merged_runs.risk_tier,
                COUNT(*) AS merged_count,
                SUM(merged_runs.reverted) AS reverted_count
         FROM (
             SELECT p.run_id,
                    p.target_id,
                    CASE WHEN EXISTS(
                        SELECT 1 FROM land_queue lq
                        WHERE lq.run_id = p.run_id
                          AND lq.state = 'merged'
                          AND lq.queued_by = 'controller'
                    ) THEN 'auto' ELSE 'human' END AS merge_path,
                    COALESCE((
                        SELECT m.effective_risk
                        FROM merge_risk_assessments m
                        WHERE m.run_id = p.run_id AND m.attempt = p.attempt AND m.head = p.head
                          AND m.status = 'completed'
                        LIMIT 1
                    ), 'unassessed') AS risk_tier,
                    CASE WHEN EXISTS(
                        SELECT 1 FROM review_escapes re
                        WHERE re.run_id = p.run_id AND re.signal = 'revert'
                    ) THEN 1 ELSE 0 END AS reverted
             FROM review_publications p
             WHERE p.merged = 1
             GROUP BY p.run_id
         ) merged_runs
         GROUP BY merged_runs.target_id, merged_runs.merge_path, merged_runs.risk_tier
         ORDER BY merged_runs.target_id, merged_runs.merge_path, merged_runs.risk_tier"
    } else {
        "SELECT merged_runs.target_id,
                merged_runs.merge_path,
                merged_runs.risk_tier,
                COUNT(*) AS merged_count,
                SUM(merged_runs.reverted) AS reverted_count
         FROM (
             SELECT p.run_id,
                    p.target_id,
                    CASE WHEN EXISTS(
                        SELECT 1 FROM land_queue lq
                        WHERE lq.run_id = p.run_id
                          AND lq.state = 'merged'
                          AND lq.queued_by = 'controller'
                    ) THEN 'auto' ELSE 'human' END AS merge_path,
                    'unassessed' AS risk_tier,
                    CASE WHEN EXISTS(
                        SELECT 1 FROM review_escapes re
                        WHERE re.run_id = p.run_id AND re.signal = 'revert'
                    ) THEN 1 ELSE 0 END AS reverted
             FROM review_publications p
             WHERE p.merged = 1
             GROUP BY p.run_id
         ) merged_runs
         GROUP BY merged_runs.target_id, merged_runs.merge_path, merged_runs.risk_tier
         ORDER BY merged_runs.target_id, merged_runs.merge_path, merged_runs.risk_tier"
    };

    let rows = sqlx::query(sql)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;

    rows.into_iter()
        .map(|row| {
            let path_raw: String = row
                .try_get("merge_path")
                .map_err(|e| OrderUpError::Database(e.to_string()))?;
            let merge_path = if path_raw == "auto" {
                MergePathKind::Auto
            } else {
                MergePathKind::Human
            };
            let merged_i64: i64 = row
                .try_get("merged_count")
                .map_err(|e| OrderUpError::Database(e.to_string()))?;
            let reverted_i64: i64 = row
                .try_get("reverted_count")
                .map_err(|e| OrderUpError::Database(e.to_string()))?;
            Ok(MergeOutcomeCalibrationRow {
                target_id: row
                    .try_get("target_id")
                    .map_err(|e| OrderUpError::Database(e.to_string()))?,
                merge_path,
                risk_tier: row
                    .try_get("risk_tier")
                    .map_err(|e| OrderUpError::Database(e.to_string()))?,
                merged_count: u64::try_from(merged_i64).unwrap_or(0),
                reverted_count: u64::try_from(reverted_i64).unwrap_or(0),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    async fn setup() -> SqliteConnection {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        crate::MIGRATOR.run(&mut conn).await.unwrap();
        conn
    }

    #[tokio::test]
    async fn begin_finish_and_comment_marking_are_idempotent_and_crash_safe() {
        let mut conn = setup().await;
        let now = OffsetDateTime::UNIX_EPOCH;
        let req = BeginRiskGateAssessmentRequest {
            run_id: "run-1".into(),
            attempt: 1,
            target_id: "demo".into(),
            pr_number: 42,
            pr_url: "https://github.com/acme/demo/pull/42".into(),
            head: "abc123".into(),
            mode: RiskGateMode::Enforce,
            provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            session_id: "sess-1".into(),
        };

        let first = begin_assessment(&mut conn, &req, now).await.unwrap();
        assert!(matches!(
            first,
            BeginRiskGateOutcome::Started(ref row)
                if row.status == RiskGateAssessmentStatus::Pending && !row.eligible
        ));

        // Second begin for same (run_id, attempt, head) returns Existing without rerolling.
        let second = begin_assessment(&mut conn, &req, now).await.unwrap();
        assert!(matches!(
            second,
            BeginRiskGateOutcome::Existing(ref row)
                if row.status == RiskGateAssessmentStatus::Pending && !row.eligible
        ));

        let finished = finish_assessment(
            &mut conn,
            &FinishRiskGateAssessmentRequest {
                run_id: "run-1".into(),
                attempt: 1,
                head: "abc123".into(),
                status: RiskGateAssessmentStatus::Completed,
                eligible: true,
                overall_risk: Some(RiskLevel::Low),
                effective_risk: Some(RiskLevel::Low),
                assessment_json: Some("{\"ok\":true}".into()),
                decision_reason: "Risk gate eligible (effective risk: low).".into(),
            },
            now,
        )
        .await
        .unwrap();
        assert_eq!(finished.status, RiskGateAssessmentStatus::Completed);
        assert!(finished.eligible);
        assert_eq!(finished.effective_risk, Some(RiskLevel::Low));
        assert!(!finished.pr_comment_posted);

        mark_comment_posted(&mut conn, "run-1", 1, "abc123", now)
            .await
            .unwrap();
        let reloaded = get_assessment(&mut conn, "run-1", 1, "abc123")
            .await
            .unwrap()
            .unwrap();
        assert!(reloaded.pr_comment_posted);

        let counts = assessment_counts(&mut conn).await.unwrap();
        assert_eq!(counts.len(), 1);
        assert_eq!(counts[0].target_id, "demo");
        assert_eq!(counts[0].mode, "enforce");
        assert_eq!(counts[0].risk_tier, "low");
        assert!(counts[0].eligible);
        assert_eq!(counts[0].count, 1);
    }

    #[tokio::test]
    async fn merge_outcome_calibration_splits_auto_vs_human_and_reverts() {
        let mut conn = setup().await;
        let now = OffsetDateTime::UNIX_EPOCH;
        sqlx::raw_sql(
            "INSERT INTO runs(id,target_id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,head,pr_url)
             VALUES
               ('r-auto','demo',1,'D-1','Small fix','','','merged','2026-12-01T12:00:00Z','2026-12-01T12:00:00Z','h1','https://github.com/acme/demo/pull/1'),
               ('r-human','demo',2,'D-2','Risky change','','','merged','2026-12-01T12:00:00Z','2026-12-01T12:00:00Z','h2','https://github.com/acme/demo/pull/2');
             INSERT INTO rounds(id,run_id,attempt,round,kind,outcome,head,finished)
             VALUES
               (1,'r-auto',1,1,'review','pass','h1','2026-12-01T11:55:00Z'),
               (2,'r-human',1,1,'review','pass','h2','2026-12-01T11:55:00Z');
             INSERT INTO delivery_events(run_id,attempt,stage,stamp,head,pr_url)
             VALUES
               ('r-auto',1,'pr_open','2026-12-01T11:56:00Z','h1','https://github.com/acme/demo/pull/1'),
               ('r-auto',1,'merged','2026-12-01T11:59:00Z','h1','https://github.com/acme/demo/pull/1'),
               ('r-human',1,'pr_open','2026-12-01T11:56:00Z','h2','https://github.com/acme/demo/pull/2'),
               ('r-human',1,'merged','2026-12-01T12:05:00Z','h2','https://github.com/acme/demo/pull/2');
             INSERT INTO land_queue(repository,target_id,pr_number,pr_url,branch,base_branch,queued_head,run_id,state,queued_by,queued_at,updated_at)
             VALUES
               ('acme/demo','demo',1,'https://github.com/acme/demo/pull/1','b1','main','h1','r-auto','merged','controller','2026-12-01T11:57:00Z','2026-12-01T11:59:00Z');
             INSERT INTO review_escapes(run_id,review_id,signal,observed)
             VALUES
               ('r-human',2,'revert','2026-12-02T00:00:00Z');",
        )
        .execute(&mut conn)
        .await
        .unwrap();

        begin_assessment(
            &mut conn,
            &BeginRiskGateAssessmentRequest {
                run_id: "r-auto".into(),
                attempt: 1,
                target_id: "demo".into(),
                pr_number: 1,
                pr_url: "https://github.com/acme/demo/pull/1".into(),
                head: "h1".into(),
                mode: RiskGateMode::Enforce,
                provider: "anthropic".into(),
                model: "claude-sonnet-4-6".into(),
                session_id: "s1".into(),
            },
            now,
        )
        .await
        .unwrap();
        finish_assessment(
            &mut conn,
            &FinishRiskGateAssessmentRequest {
                run_id: "r-auto".into(),
                attempt: 1,
                head: "h1".into(),
                status: RiskGateAssessmentStatus::Completed,
                eligible: true,
                overall_risk: Some(RiskLevel::Low),
                effective_risk: Some(RiskLevel::Low),
                assessment_json: Some("{}".into()),
                decision_reason: "ok".into(),
            },
            now,
        )
        .await
        .unwrap();

        begin_assessment(
            &mut conn,
            &BeginRiskGateAssessmentRequest {
                run_id: "r-human".into(),
                attempt: 1,
                target_id: "demo".into(),
                pr_number: 2,
                pr_url: "https://github.com/acme/demo/pull/2".into(),
                head: "h2".into(),
                mode: RiskGateMode::Enforce,
                provider: "anthropic".into(),
                model: "claude-sonnet-4-6".into(),
                session_id: "s2".into(),
            },
            now,
        )
        .await
        .unwrap();
        finish_assessment(
            &mut conn,
            &FinishRiskGateAssessmentRequest {
                run_id: "r-human".into(),
                attempt: 1,
                head: "h2".into(),
                status: RiskGateAssessmentStatus::Completed,
                eligible: false,
                overall_risk: Some(RiskLevel::Medium),
                effective_risk: Some(RiskLevel::Medium),
                assessment_json: Some("{}".into()),
                decision_reason: "routed".into(),
            },
            now,
        )
        .await
        .unwrap();

        let cal = merge_outcome_calibration(&mut conn).await.unwrap();
        assert_eq!(
            cal,
            vec![
                MergeOutcomeCalibrationRow {
                    target_id: "demo".into(),
                    merge_path: MergePathKind::Auto,
                    risk_tier: "low".into(),
                    merged_count: 1,
                    reverted_count: 0,
                },
                MergeOutcomeCalibrationRow {
                    target_id: "demo".into(),
                    merge_path: MergePathKind::Human,
                    risk_tier: "medium".into(),
                    merged_count: 1,
                    reverted_count: 1,
                },
            ]
        );
    }
}
