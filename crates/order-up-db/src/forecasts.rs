//! Strictly read-only access to `delivery-forecasts.sqlite3`.

use std::path::Path;

use serde_json::Value;
use sole_writer::ReadOnlyDatabase;
use sqlx::{Row, SqlitePool};

use order_up_core::delivery::{ForecastAssessmentRow, ForecastPredictionRow};
use order_up_core::{OrderUpError, Result};

fn db_err(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

/// Pure SQL read queries against `delivery-forecasts.sqlite3`.
#[derive(Debug, Clone, Default)]
pub struct ForecastReadStore;

impl ForecastReadStore {
    pub async fn latest_prediction(
        &self,
        pool: &SqlitePool,
        endpoint: &str,
        cohort: &str,
        subject: &str,
    ) -> Result<Option<ForecastPredictionRow>> {
        let row = sqlx::query(
            "SELECT endpoint, cohort, subject, start, bucket, made, result \
             FROM predictions WHERE endpoint = ? AND cohort = ? AND subject = ? \
             ORDER BY made DESC LIMIT 1",
        )
        .bind(endpoint)
        .bind(cohort)
        .bind(subject)
        .fetch_optional(pool)
        .await
        .map_err(db_err)?;
        row.map(|r| {
            let raw: String = r.try_get("result").map_err(db_err)?;
            let result: Value = serde_json::from_str(&raw)
                .map_err(|e| OrderUpError::InvalidData(format!("predictions.result: {e}")))?;
            Ok(ForecastPredictionRow {
                endpoint: r.try_get("endpoint").map_err(db_err)?,
                cohort: r.try_get("cohort").map_err(db_err)?,
                subject: r.try_get("subject").map_err(db_err)?,
                start: r.try_get("start").map_err(db_err)?,
                bucket: r.try_get("bucket").map_err(db_err)?,
                made: r.try_get("made").map_err(db_err)?,
                result,
            })
        })
        .transpose()
    }

    pub async fn assessments(&self, pool: &SqlitePool) -> Result<Vec<ForecastAssessmentRow>> {
        let rows = sqlx::query(
            "SELECT endpoint, cohort, asof, scores FROM assessments ORDER BY endpoint, cohort",
        )
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                let raw: String = r.try_get("scores").map_err(db_err)?;
                let scores: Value = serde_json::from_str(&raw)
                    .map_err(|e| OrderUpError::InvalidData(format!("assessments.scores: {e}")))?;
                Ok(ForecastAssessmentRow {
                    endpoint: r.try_get("endpoint").map_err(db_err)?,
                    cohort: r.try_get("cohort").map_err(db_err)?,
                    as_of: r.try_get("asof").map_err(db_err)?,
                    scores,
                })
            })
            .collect()
    }
}

/// Strictly read-only handle over `delivery-forecasts.sqlite3`.
#[derive(Clone)]
pub struct ForecastReadDb {
    db: ReadOnlyDatabase,
    store: ForecastReadStore,
}

impl ForecastReadDb {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let db = ReadOnlyDatabase::open(path, sole_writer::DEFAULT_READER_MAX_CONNECTIONS).await?;
        Ok(Self {
            db,
            store: ForecastReadStore,
        })
    }

    pub async fn check_health(&self) -> std::result::Result<(), sqlx::Error> {
        self.db.ping().await
    }

    /// Returns `true` unless readiness has been stopped or the dedicated health connection fails.
    pub async fn is_ready(&self) -> bool {
        self.db.is_ready().await
    }

    /// Flips readiness to `false` immediately during shutdown drain.
    pub fn stop_readiness(&self) {
        self.db.stop_readiness();
    }

    pub async fn close(&self) {
        self.db.close().await;
    }

    pub async fn latest_prediction(
        &self,
        endpoint: &str,
        cohort: &str,
        subject: &str,
    ) -> Result<Option<ForecastPredictionRow>> {
        self.store
            .latest_prediction(self.db.readers(), endpoint, cohort, subject)
            .await
    }

    pub async fn assessments(&self) -> Result<Vec<ForecastAssessmentRow>> {
        self.store.assessments(self.db.readers()).await
    }
}
