//! Durable storage and scoped read queries for bounded visual browser QA screenshots.

use order_up_core::visual_qa::{
    decode_base64_bounded, deterministic_visual_artifact_id, summarize_visual_artifacts,
    validate_raster_magic_and_dimensions, validate_visual_artifact_id,
    BrowserVisualArtifactPayload, BrowserVisualArtifactRef, BrowserVisualSummary,
    VisualArtifactKind, VisualArtifactMime, VisualArtifactOutcome, MAX_VISUAL_ARTIFACTS_PER_RUN,
    MAX_VISUAL_ARTIFACT_BYTES, MAX_VISUAL_TOTAL_BYTES,
};
use order_up_core::{format_utc_seconds, OrderUpError, Result};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;

/// Persisted visual artifact metadata plus validated raster bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredVisualArtifact {
    pub meta: BrowserVisualArtifactRef,
    pub bytes: Vec<u8>,
}

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

async fn has_visual_table(conn: &mut SqliteConnection) -> Result<bool> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='browser_visual_artifacts')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(exists != 0)
}

/// Validates and atomically replaces the bounded visual browser QA artifacts for
/// `(run_id, attempt, head)`, returning sanitized metadata references (zero raw
/// bytes or local paths).
pub async fn record_browser_visual_artifacts(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    head: &str,
    payloads: &[BrowserVisualArtifactPayload],
    now: OffsetDateTime,
) -> Result<Vec<BrowserVisualArtifactRef>> {
    if payloads.is_empty() || !has_visual_table(conn).await? {
        return Ok(Vec::new());
    }
    if payloads.len() > MAX_VISUAL_ARTIFACTS_PER_RUN {
        return Err(OrderUpError::InvalidInput(format!(
            "too many visual artifacts ({} > {MAX_VISUAL_ARTIFACTS_PER_RUN})",
            payloads.len()
        )));
    }

    // Validate the full batch upfront before replacing existing rows for `(run_id, attempt, head)`.
    let mut validated: Vec<(BrowserVisualArtifactRef, Vec<u8>)> =
        Vec::with_capacity(payloads.len());
    let mut seen_keys: std::collections::BTreeSet<(&str, u32, VisualArtifactKind)> =
        std::collections::BTreeSet::new();
    let mut total_bytes: usize = 0;
    for payload in payloads {
        if !seen_keys.insert((payload.criterion.as_str(), payload.step, payload.kind)) {
            return Err(OrderUpError::InvalidInput(format!(
                "duplicate visual artifact ({}, step {}, {})",
                payload.criterion,
                payload.step,
                payload.kind.as_str()
            )));
        }
        let bytes = decode_base64_bounded(&payload.data_base64, MAX_VISUAL_ARTIFACT_BYTES)
            .map_err(|reason| {
                OrderUpError::InvalidInput(format!("invalid visual artifact: {reason}"))
            })?;
        let actual_sha = hex::encode(Sha256::digest(&bytes));
        if actual_sha != payload.sha256 || bytes.len() != payload.byte_len as usize {
            return Err(OrderUpError::InvalidInput(
                "visual artifact digest or byte length mismatch".to_owned(),
            ));
        }
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > MAX_VISUAL_TOTAL_BYTES {
            return Err(OrderUpError::InvalidInput(format!(
                "total visual artifact bytes {total_bytes} exceeds limit {MAX_VISUAL_TOTAL_BYTES}"
            )));
        }
        let (parsed_w, parsed_h) = validate_raster_magic_and_dimensions(payload.mime, &bytes)
            .map_err(|reason| {
                OrderUpError::InvalidInput(format!("invalid raster image: {reason}"))
            })?;
        if let (Some(claimed_w), Some(actual_w)) = (payload.width, parsed_w) {
            if claimed_w != actual_w {
                return Err(OrderUpError::InvalidInput(
                    "visual artifact width mismatch".to_owned(),
                ));
            }
        }
        if let (Some(claimed_h), Some(actual_h)) = (payload.height, parsed_h) {
            if claimed_h != actual_h {
                return Err(OrderUpError::InvalidInput(
                    "visual artifact height mismatch".to_owned(),
                ));
            }
        }
        // Always persist verified raster dimensions parsed from the image header.
        let artifact_id = deterministic_visual_artifact_id(
            run_id,
            attempt,
            head,
            &payload.criterion,
            payload.step,
            payload.kind,
            &payload.sha256,
        );
        validated.push((
            BrowserVisualArtifactRef {
                artifact_id,
                criterion: payload.criterion.clone(),
                step: payload.step,
                kind: payload.kind,
                outcome: payload.outcome,
                mime: payload.mime,
                sha256: payload.sha256.clone(),
                byte_len: payload.byte_len,
                width: parsed_w,
                height: parsed_h,
            },
            bytes,
        ));
    }

    // Clear prior rows for this exact `(run_id, attempt, head)` so re-verification
    // never leaves stale `failure` frames alongside fresh `pass` frames.
    sqlx::query(
        "DELETE FROM browser_visual_artifacts
         WHERE run_id = ? AND attempt = ? AND head = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(head)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    let created = format_utc_seconds(now);
    let mut refs = Vec::with_capacity(validated.len());
    for (meta, bytes) in validated {
        sqlx::query(
            "INSERT INTO browser_visual_artifacts (
                artifact_id, run_id, attempt, head, criterion, step, kind, outcome,
                mime, sha256, byte_len, width, height, bytes, created
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id, attempt, head, criterion, step, kind) DO UPDATE SET
                artifact_id = excluded.artifact_id,
                outcome = excluded.outcome,
                mime = excluded.mime,
                sha256 = excluded.sha256,
                byte_len = excluded.byte_len,
                width = excluded.width,
                height = excluded.height,
                bytes = excluded.bytes,
                created = excluded.created",
        )
        .bind(&meta.artifact_id)
        .bind(run_id)
        .bind(attempt)
        .bind(head)
        .bind(&meta.criterion)
        .bind(meta.step as i64)
        .bind(meta.kind.as_str())
        .bind(meta.outcome.as_str())
        .bind(meta.mime.as_str())
        .bind(&meta.sha256)
        .bind(meta.byte_len as i64)
        .bind(meta.width.map(i64::from))
        .bind(meta.height.map(i64::from))
        .bind(&bytes)
        .bind(&created)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        refs.push(meta);
    }

    Ok(refs)
}

fn parse_meta_row(row: &sqlx::sqlite::SqliteRow) -> Result<BrowserVisualArtifactRef> {
    let artifact_id: String = row.try_get("artifact_id").map_err(db_err)?;
    let criterion: String = row.try_get("criterion").map_err(db_err)?;
    let step_i64: i64 = row.try_get("step").map_err(db_err)?;
    let kind_raw: String = row.try_get("kind").map_err(db_err)?;
    let outcome_raw: String = row.try_get("outcome").map_err(db_err)?;
    let mime_raw: String = row.try_get("mime").map_err(db_err)?;
    let sha256: String = row.try_get("sha256").map_err(db_err)?;
    let byte_len_i64: i64 = row.try_get("byte_len").map_err(db_err)?;
    let width_i64: Option<i64> = row.try_get("width").map_err(db_err)?;
    let height_i64: Option<i64> = row.try_get("height").map_err(db_err)?;

    let kind = VisualArtifactKind::parse(&kind_raw)
        .ok_or_else(|| OrderUpError::Database(format!("unknown visual kind `{kind_raw}`")))?;
    let outcome = VisualArtifactOutcome::parse(&outcome_raw)
        .ok_or_else(|| OrderUpError::Database(format!("unknown visual outcome `{outcome_raw}`")))?;
    let mime = VisualArtifactMime::parse(&mime_raw)
        .ok_or_else(|| OrderUpError::Database(format!("unknown visual mime `{mime_raw}`")))?;

    Ok(BrowserVisualArtifactRef {
        artifact_id,
        criterion,
        step: u32::try_from(step_i64).unwrap_or(0),
        kind,
        outcome,
        mime,
        sha256,
        byte_len: u32::try_from(byte_len_i64).unwrap_or(0),
        width: width_i64.and_then(|v| u32::try_from(v).ok()),
        height: height_i64.and_then(|v| u32::try_from(v).ok()),
    })
}

async fn resolve_active_run_head(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Option<(i64, String)>> {
    let Some(run_row) = sqlx::query("SELECT attempt, head, published_head FROM runs WHERE id = ?")
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
    else {
        return Ok(None);
    };
    let attempt: i64 = run_row.try_get("attempt").map_err(db_err)?;
    let head: Option<String> = run_row.try_get("head").map_err(db_err)?;
    let published_head: Option<String> = run_row.try_get("published_head").map_err(db_err)?;
    let active_head = published_head
        .filter(|s| !s.trim().is_empty())
        .or_else(|| head.filter(|s| !s.trim().is_empty()));
    if let Some(h) = active_head {
        return Ok(Some((attempt, h)));
    }
    // Before `runs.head` is finalized on the current attempt (e.g. while verifying),
    // fall back to the most recently persisted visual artifact head for `(run_id, attempt)`.
    let latest_head: Option<String> = sqlx::query_scalar(
        "SELECT head FROM browser_visual_artifacts
         WHERE run_id = ? AND attempt = ?
         ORDER BY id DESC LIMIT 1",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(latest_head.map(|h| (attempt, h)))
}

/// Lists sanitized visual browser QA artifact references for `run_id`'s current attempt and head.
pub async fn list_browser_visual_artifacts_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Vec<BrowserVisualArtifactRef>> {
    if !has_visual_table(conn).await? {
        return Ok(Vec::new());
    }
    let Some((attempt, active_head)) = resolve_active_run_head(conn, run_id).await? else {
        return Ok(Vec::new());
    };
    let rows = sqlx::query(
        "SELECT artifact_id, criterion, step, kind, outcome, mime, sha256, byte_len, width, height
         FROM browser_visual_artifacts
         WHERE run_id = ? AND attempt = ? AND head = ?
         ORDER BY criterion ASC, step ASC, kind ASC
         LIMIT ?",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(&active_head)
    .bind(MAX_VISUAL_ARTIFACTS_PER_RUN as i64)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    rows.iter().map(parse_meta_row).collect()
}

/// Lists visual browser QA artifacts with raw raster bytes for `run_id`'s current attempt and head.
pub async fn list_browser_visual_artifacts_with_bytes_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Vec<StoredVisualArtifact>> {
    if !has_visual_table(conn).await? {
        return Ok(Vec::new());
    }
    let Some((attempt, active_head)) = resolve_active_run_head(conn, run_id).await? else {
        return Ok(Vec::new());
    };
    let rows = sqlx::query(
        "SELECT artifact_id, criterion, step, kind, outcome, mime, sha256, byte_len, width, height, bytes
         FROM browser_visual_artifacts
         WHERE run_id = ? AND attempt = ? AND head = ?
         ORDER BY criterion ASC, step ASC, kind ASC
         LIMIT ?",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(&active_head)
    .bind(MAX_VISUAL_ARTIFACTS_PER_RUN as i64)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let meta = parse_meta_row(row)?;
        let bytes: Vec<u8> = row.try_get("bytes").map_err(db_err)?;
        out.push(StoredVisualArtifact { meta, bytes });
    }
    Ok(out)
}

/// Returns the compact [`BrowserVisualSummary`] for `run_id`'s current attempt and head.
pub async fn latest_run_visual_summary(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Option<BrowserVisualSummary>> {
    let refs = list_browser_visual_artifacts_for_run(conn, run_id).await?;
    Ok(summarize_visual_artifacts(refs))
}

/// Loads one visual browser QA artifact by `(run_id, artifact_id)`, strictly scoped
/// to the run's active `(attempt, head)` so superseded screenshots are never served.
pub async fn get_browser_visual_artifact_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
    artifact_id: &str,
) -> Result<Option<StoredVisualArtifact>> {
    if !validate_visual_artifact_id(artifact_id) || !has_visual_table(conn).await? {
        return Ok(None);
    }
    let Some((attempt, active_head)) = resolve_active_run_head(conn, run_id).await? else {
        return Ok(None);
    };
    let Some(row) = sqlx::query(
        "SELECT artifact_id, criterion, step, kind, outcome, mime, sha256, byte_len, width, height, bytes
         FROM browser_visual_artifacts
         WHERE run_id = ? AND attempt = ? AND head = ? AND artifact_id = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(&active_head)
    .bind(artifact_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    else {
        return Ok(None);
    };
    let meta = parse_meta_row(&row)?;
    let bytes: Vec<u8> = row.try_get("bytes").map_err(db_err)?;
    Ok(Some(StoredVisualArtifact { meta, bytes }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::visual_qa::build_visual_payload;
    use sqlx::sqlite::SqlitePoolOptions;

    fn sample_jpeg() -> Vec<u8> {
        vec![
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x0b, 0x08, 0x00, 0x09, 0x00, 0x10, 0x01, 0x01, 0x11,
            0x00, 0xff, 0xd9,
        ]
    }

    #[tokio::test]
    async fn visual_artifacts_round_trip_scope_to_active_head_and_replace_on_reverify() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        sqlx::query(
            "CREATE TABLE runs (id TEXT PRIMARY KEY, attempt INTEGER NOT NULL, head TEXT, published_head TEXT)",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        let up = include_str!("../migrations/0047_compatible_browser_visual_artifacts.up.sql");
        for stmt in up.split(';') {
            let trimmed = stmt.trim();
            if !trimmed.is_empty() {
                sqlx::query(trimmed).execute(&mut *conn).await.unwrap();
            }
        }

        let head1 = "a".repeat(40);
        let head2 = "b".repeat(40);
        sqlx::query(
            "INSERT INTO runs (id, attempt, head, published_head) VALUES ('run-1', 1, ?, NULL)",
        )
        .bind(&head1)
        .execute(&mut *conn)
        .await
        .unwrap();

        let now = time::macros::datetime!(2026-12-20 12:00 UTC);

        // First persist a failing frame, then re-verify the same `(run_id, attempt, head)` with a pass frame.
        let fail_payload = build_visual_payload(
            "checkout".to_owned(),
            1,
            VisualArtifactKind::Failure,
            VisualArtifactOutcome::Fail,
            VisualArtifactMime::Jpeg,
            &sample_jpeg(),
        )
        .unwrap();
        let fail_refs =
            record_browser_visual_artifacts(&mut conn, "run-1", 1, &head1, &[fail_payload], now)
                .await
                .unwrap();
        assert_eq!(fail_refs.len(), 1);

        let pass_payload = build_visual_payload(
            "checkout".to_owned(),
            2,
            VisualArtifactKind::Final,
            VisualArtifactOutcome::Pass,
            VisualArtifactMime::Jpeg,
            &sample_jpeg(),
        )
        .unwrap();
        // Intra-batch duplicate composite key must fail closed without clobbering existing rows.
        assert!(record_browser_visual_artifacts(
            &mut conn,
            "run-1",
            1,
            &head1,
            &[pass_payload.clone(), pass_payload.clone()],
            now,
        )
        .await
        .is_err());

        let refs = record_browser_visual_artifacts(
            &mut conn,
            "run-1",
            1,
            &head1,
            std::slice::from_ref(&pass_payload),
            now,
        )
        .await
        .unwrap();
        assert_eq!(refs.len(), 1);
        assert!(validate_visual_artifact_id(&refs[0].artifact_id));

        // Stale failure frame must have been replaced so summary reports 1 pass, 0 fail.
        let summary = latest_run_visual_summary(&mut conn, "run-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(summary.criterion_count, 1);
        assert_eq!(summary.passed_count, 1);
        assert_eq!(summary.failed_count, 0);
        assert_eq!(summary.artifact_count, 1);
        assert!(
            get_browser_visual_artifact_for_run(&mut conn, "run-1", &fail_refs[0].artifact_id)
                .await
                .unwrap()
                .is_none()
        );

        let fetched = get_browser_visual_artifact_for_run(&mut conn, "run-1", &refs[0].artifact_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fetched.bytes, sample_jpeg());

        // Cross-run isolation: run-2 cannot fetch run-1's artifact.
        assert!(
            get_browser_visual_artifact_for_run(&mut conn, "run-2", &refs[0].artifact_id)
                .await
                .unwrap()
                .is_none()
        );

        // Advancing run head hides BOTH summary AND direct byte fetch for superseded artifacts.
        sqlx::query("UPDATE runs SET head = ? WHERE id = 'run-1'")
            .bind(&head2)
            .execute(&mut *conn)
            .await
            .unwrap();
        assert!(latest_run_visual_summary(&mut conn, "run-1")
            .await
            .unwrap()
            .is_none());
        assert!(
            get_browser_visual_artifact_for_run(&mut conn, "run-1", &refs[0].artifact_id)
                .await
                .unwrap()
                .is_none()
        );
    }
}
