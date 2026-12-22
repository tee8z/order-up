//! Persistence boundary for the controller's verified admissions. Never deserialize
//! these fields from a general-purpose enqueue request.
use order_up_core::{OrderUpError, Result};
use sqlx::SqliteConnection;
use time::OffsetDateTime;

use crate::{ControllerStore, InsertRunRequest};

pub struct BuzzIntent {
    pub lific_issue: Option<i64>,
    pub planning_scope: Option<String>,
    pub valid_until: Option<OffsetDateTime>,
    pub handoff_id: String,
    pub channel: String,
    pub root: String,
    pub author: String,
    pub owner: String,
    pub repository: String,
    pub target_id: String,
    pub request_hash: String,
}

impl crate::OrderUpReadDb {
    pub async fn lookup_buzz_intent(&self, intent: &BuzzIntent) -> anyhow::Result<Option<String>> {
        let mut conn = self.readers().acquire().await?;
        Ok(intent.lookup(&mut conn).await?)
    }
}

impl BuzzIntent {
    /// A missing or retargeted run is a conflict, never permission to replace it.
    pub(crate) async fn lookup(&self, conn: &mut SqliteConnection) -> Result<Option<String>> {
        // A read-only CLI can still reconcile ordinary intents on schema 24.
        // The signed payload digest also distinguishes the two protocols.
        let found: Option<(String, bool)> = sqlx::query_as(
            "SELECT b.run_id, (b.channel=? AND b.root=? AND b.author=? AND b.owner=?
             AND b.repository=? AND b.target_id=? AND b.request_hash IN (?, 'review-v1:' || ?)
             AND EXISTS (SELECT 1 FROM runs r WHERE r.id=b.run_id AND r.target_id=b.target_id))
             FROM buzz_intents b WHERE b.handoff_id=?",
        )
        .bind(&self.channel)
        .bind(&self.root)
        .bind(&self.author)
        .bind(&self.owner)
        .bind(&self.repository)
        .bind(&self.target_id)
        .bind(&self.request_hash)
        .bind(&self.request_hash)
        .bind(&self.handoff_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
        if let Some(issue) = self.lific_issue {
            let claim: Option<Option<i64>> =
                sqlx::query_scalar("SELECT lific_issue FROM buzz_intents WHERE handoff_id=?")
                    .bind(&self.handoff_id)
                    .fetch_optional(conn)
                    .await
                    .map_err(|e| OrderUpError::Database(e.to_string()))?;
            if claim != found.as_ref().map(|_| Some(issue)) {
                return Err(OrderUpError::Conflict("Lific claim mismatch".into()));
            }
        }
        match found {
            None => Ok(None),
            Some((id, true)) => Ok(Some(id)),
            Some((_, false)) => Err(OrderUpError::Conflict(
                "Buzz intent binding mismatch".into(),
            )),
        }
    }

    pub(crate) async fn admit(
        &self,
        store: &ControllerStore,
        conn: &mut SqliteConnection,
        req: &InsertRunRequest,
        forge_authority: Option<&str>,
        now: OffsetDateTime,
    ) -> Result<String> {
        if self
            .valid_until
            .is_some_and(|limit| OffsetDateTime::now_utc() >= limit)
        {
            return Err(OrderUpError::Forbidden("expired Buzz admission".into()));
        }
        if req.target_id != self.target_id || req.issue_id >= 0 || req.initial_stage != "queued" {
            return Err(OrderUpError::InvalidInput("invalid Buzz admission".into()));
        }
        // The sole writer already holds BEGIN IMMEDIATE across both inserts.
        if let Some(id) = self.lookup(conn).await? {
            return Ok(id);
        }
        // Older schedulers require a byte-for-byte match with the ordinary
        // signed payload digest at launch. They cannot execute a named run.
        let named: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM buzz_build_offers WHERE handoff_id=? AND reviewer IS NOT NULL)",
        )
        .bind(&self.handoff_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
        let request_hash = if named {
            format!("review-v1:{}", self.request_hash)
        } else {
            self.request_hash.clone()
        };
        let run = store.insert_run(conn, req, now).await?;
        crate::scorers::record_run_repository_sql(
            conn,
            &run.run_id,
            &self.target_id,
            &self.repository,
            forge_authority,
            now,
        )
        .await?;
        sqlx::query(
            "INSERT INTO buzz_intents
            (handoff_id,channel,root,author,owner,repository,target_id,request_hash,run_id,planning_scope,lific_issue)
            VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        )
        .bind(&self.handoff_id)
        .bind(&self.channel)
        .bind(&self.root)
        .bind(&self.author)
        .bind(&self.owner)
        .bind(&self.repository)
        .bind(&self.target_id)
        .bind(request_hash)
        .bind(&run.run_id)
        .bind(&self.planning_scope)
        .bind(self.lific_issue)
        .execute(conn)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
        Ok(run.run_id)
    }
}

impl crate::OrderUpWriteDb {
    /// Legacy bindings also need re-verification. Never treat a database
    /// error as evidence that this is an ordinary, unbound run.
    pub async fn buzz_origin(&self, run: &str) -> Result<Option<(String, String)>> {
        sqlx::query_as("SELECT handoff_id,root FROM buzz_intents WHERE run_id=?")
            .bind(run)
            .fetch_optional(self.readers())
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))
    }
}
