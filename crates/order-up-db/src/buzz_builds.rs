//! Scoped planning decisions. No claim, grant or run can be created here.
use crate::OrderWriteError;
use order_up_core::OrderUpError;
use sqlx::SqliteConnection;
use time::OffsetDateTime;
use uuid::Uuid;

pub struct BuildScope {
    pub channel: Uuid,
    pub root: String,
    pub scope_hash: String,
}

#[derive(Clone)]
pub enum BuildAction {
    Offer,
    Decline,
    Accept { handoff_id: String },
}

/// A trusted planning control already authorized for this exact brief.
pub struct BuildDecision {
    pub scope: BuildScope,
    pub revision: u32,
    pub brief_hash: String,
    pub action_id: Uuid,
    pub action: BuildAction,
    pub valid_until: OffsetDateTime,
}

#[derive(sqlx::FromRow)]
struct Offer {
    revision: i64,
    scope_hash: String,
    brief_hash: String,
    offer_id: String,
    decision_id: Option<String>,
    handoff_id: Option<String>,
}

impl BuildScope {
    async fn latest(&self, conn: &mut SqliteConnection) -> Result<Option<Offer>, OrderWriteError> {
        Ok(sqlx::query_as(
            "SELECT revision,scope_hash,brief_hash,offer_id,decision_id,handoff_id
             FROM buzz_build_offers WHERE channel=? AND root=? ORDER BY revision DESC LIMIT 1",
        )
        .bind(self.channel.to_string())
        .bind(&self.root)
        .fetch_optional(conn)
        .await?)
    }

    pub(crate) async fn allows_claim(
        &self,
        conn: &mut SqliteConnection,
        handoff_id: &str,
    ) -> Result<bool, OrderWriteError> {
        Ok(self.latest(conn).await?.is_none_or(|last| {
            last.scope_hash == self.scope_hash && last.handoff_id.as_deref() == Some(handoff_id)
        }))
    }
}

impl BuildDecision {
    /// The sole writer holds BEGIN IMMEDIATE through the check and transition.
    /// A replay may acknowledge the same action, but cannot advance another revision.
    pub(crate) async fn record(&self, conn: &mut SqliteConnection) -> Result<(), OrderWriteError> {
        let conflict = || OrderUpError::Conflict("stale or competing Buzz build action".into());
        if self.valid_until <= OffsetDateTime::now_utc() {
            return Err(OrderUpError::Forbidden("expired Buzz build action".into()).into());
        }
        let current = self.scope.latest(conn).await?;
        let id = self.action_id.to_string();
        let revision = i64::from(self.revision);
        let handoff = match &self.action {
            BuildAction::Accept { handoff_id } => Some(handoff_id.as_str()),
            _ => None,
        };
        let offering = matches!(self.action, BuildAction::Offer);
        if let Some(last) = &current {
            let same = last.revision == revision
                && last.scope_hash == self.scope.scope_hash
                && last.brief_hash == self.brief_hash;
            let replay = if offering {
                last.offer_id == id && last.decision_id.is_none()
            } else {
                last.decision_id.as_deref() == Some(id.as_str())
                    && last.handoff_id.as_deref() == handoff
            };
            if same && replay {
                return Ok(());
            }
            if offering {
                if last.decision_id.is_none()
                    || last.handoff_id.is_some()
                    || revision != last.revision + 1
                {
                    return Err(conflict().into());
                }
            } else if !same || last.decision_id.is_some() {
                return Err(conflict().into());
            }
        } else if !offering || revision != 1 {
            return Err(conflict().into());
        }
        let taken: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM buzz_build_offers WHERE offer_id=? OR decision_id=?)
             OR EXISTS(SELECT 1 FROM buzz_intents WHERE channel=? AND root=?)
             OR EXISTS(SELECT 1 FROM buzz_claim_attempts WHERE handoff_id=?)",
        )
        .bind(&id)
        .bind(&id)
        .bind(self.scope.channel.to_string())
        .bind(&self.scope.root)
        .bind(handoff)
        .fetch_one(&mut *conn)
        .await?;
        if taken {
            return Err(conflict().into());
        }
        if offering {
            sqlx::query(
                "INSERT INTO buzz_build_offers
                 (channel,root,revision,scope_hash,brief_hash,offer_id) VALUES (?,?,?,?,?,?)",
            )
            .bind(self.scope.channel.to_string())
            .bind(&self.scope.root)
            .bind(revision)
            .bind(&self.scope.scope_hash)
            .bind(&self.brief_hash)
            .bind(id)
            .execute(conn)
            .await?;
        } else {
            sqlx::query(
                "UPDATE buzz_build_offers SET decision_id=?,handoff_id=?
                 WHERE channel=? AND root=? AND revision=?",
            )
            .bind(id)
            .bind(handoff)
            .bind(self.scope.channel.to_string())
            .bind(&self.scope.root)
            .bind(revision)
            .execute(conn)
            .await?;
        }
        Ok(())
    }
}
