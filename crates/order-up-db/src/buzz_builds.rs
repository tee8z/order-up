//! Scoped planning decisions. No claim, grant or run can be created here.
use crate::OrderWriteError;
use order_up_core::OrderUpError;
use sqlx::SqliteConnection;
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Reviewer {
    pub key: String,
    pub kitchen: Uuid,
}

pub struct BuildScope {
    /// A fresh reviewer enrollment check before consuming a reservation.
    pub claim_reviewer: Option<Reviewer>,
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
    pub reviewer: Option<Reviewer>,
    pub action_id: Uuid,
    pub action: BuildAction,
    pub valid_until: OffsetDateTime,
}

#[derive(sqlx::FromRow)]
struct Offer {
    revision: i64,
    scope_hash: String,
    brief_hash: String,
    reviewer: Option<String>,
    reviewer_kitchen: Option<String>,
    offer_id: String,
    decision_id: Option<String>,
    handoff_id: Option<String>,
}

impl BuildScope {
    async fn latest(&self, conn: &mut SqliteConnection) -> Result<Option<Offer>, OrderWriteError> {
        Ok(sqlx::query_as(
            "SELECT revision,scope_hash,brief_hash,reviewer,reviewer_kitchen,offer_id,decision_id,handoff_id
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
            last.scope_hash == self.scope_hash
                && last.handoff_id.as_deref() == Some(handoff_id)
                && last.reviewer.as_deref() == self.claim_reviewer.as_ref().map(|r| r.key.as_str())
                && last.reviewer_kitchen
                    == self.claim_reviewer.as_ref().map(|r| r.kitchen.to_string())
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
        let reviewer = self.reviewer.as_ref().map(|r| r.key.as_str());
        let kitchen = self.reviewer.as_ref().map(|r| r.kitchen.to_string());
        if let Some(last) = &current {
            // The brief hash pins the reviewer key. Declining preserves the
            // original assignment even if the kitchen is no longer enrolled.
            let reviewer_matches = matches!(self.action, BuildAction::Decline)
                || (last.reviewer.as_deref() == reviewer && last.reviewer_kitchen == kitchen);
            let same = last.revision == revision
                && last.scope_hash == self.scope.scope_hash
                && reviewer_matches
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
             OR EXISTS(SELECT 1 FROM buzz_build_reviews WHERE action_id=? OR event_id=?)
             OR EXISTS(SELECT 1 FROM buzz_intents WHERE channel=? AND root=?)
             OR EXISTS(SELECT 1 FROM buzz_claim_attempts WHERE handoff_id=?)",
        )
        .bind(&id)
        .bind(&id)
        .bind(&id)
        .bind(handoff)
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
                 (channel,root,revision,scope_hash,brief_hash,offer_id,reviewer,reviewer_kitchen)
                 VALUES (?,?,?,?,?,?,?,?)",
            )
            .bind(self.scope.channel.to_string())
            .bind(&self.scope.root)
            .bind(revision)
            .bind(&self.scope.scope_hash)
            .bind(&self.brief_hash)
            .bind(id)
            .bind(reviewer)
            .bind(kitchen)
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

/// The named reviewer and accepted task, bound to the current candidate.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ReviewBinding {
    pub run_id: String,
    pub attempt: i64,
    pub head: Option<String>,
    pub handoff_id: String,
    pub scope_hash: String,
    pub brief_hash: String,
    pub reviewer: Reviewer,
    pub repository: String,
}

/// The host verifies the signed event and refreshes authorization on each use.
#[derive(Clone)]
pub struct ReviewDecision {
    pub binding: ReviewBinding,
    pub action_id: Uuid,
    pub event_id: String,
    pub approved: bool,
    pub valid_until: OffsetDateTime,
}

#[derive(sqlx::FromRow)]
struct ReviewRow {
    bound: bool,
    attempt: i64,
    head: Option<String>,
    handoff_id: String,
    scope_hash: String,
    brief_hash: String,
    reviewer: String,
    reviewer_kitchen: String,
    repository: String,
}

impl ReviewBinding {
    pub(crate) async fn current(
        conn: &mut SqliteConnection,
        run: &str,
    ) -> Result<Option<Self>, OrderWriteError> {
        // Locate the requirement before checking its integrity. A moved run,
        // changed thread or missing scope must never look like a solo build.
        let Some(row) = sqlx::query_as::<_, ReviewRow>(
            "SELECT (b.channel=i.channel AND b.root=i.root AND b.handoff_id=i.handoff_id
                     AND b.scope_hash IS i.planning_scope AND b.decision_id IS NOT NULL
                     AND i.author<>b.reviewer AND r.target_id IS i.target_id) AS bound,
                    r.attempt,r.head,b.handoff_id,b.scope_hash,b.brief_hash,
                    b.reviewer,b.reviewer_kitchen,i.repository
             FROM buzz_intents i JOIN buzz_build_offers b
               ON b.handoff_id=i.handoff_id OR (b.channel=i.channel AND b.root=i.root)
             LEFT JOIN runs r ON r.id=i.run_id
             WHERE i.run_id=? AND b.handoff_id IS NOT NULL AND b.reviewer IS NOT NULL",
        )
        .bind(run)
        .fetch_optional(conn)
        .await?
        else {
            return Ok(None);
        };
        let invalid = || OrderUpError::Conflict("Buzz review binding mismatch".into());
        let kitchen = Uuid::parse_str(&row.reviewer_kitchen).map_err(|_| invalid())?;
        if !row.bound || kitchen.is_nil() {
            return Err(invalid().into());
        }
        Ok(Some(Self {
            run_id: run.to_owned(),
            attempt: row.attempt,
            head: row.head,
            handoff_id: row.handoff_id,
            scope_hash: row.scope_hash,
            brief_hash: row.brief_hash,
            reviewer: Reviewer {
                key: row.reviewer,
                kitchen,
            },
            repository: row.repository,
        }))
    }
}

pub(crate) fn changes_requested(run_id: &str) -> crate::RecordRunEventRequest {
    crate::RecordRunEventRequest {
        run_id: run_id.to_owned(),
        stage: "needs_you".into(),
        summary: "The named reviewer requested changes. Retry to prepare a new commit for review."
            .into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    }
}

// A new attempt needs its own approval, and cannot clear a rejection of the same commit.
pub(crate) async fn rejected_head(
    conn: &mut SqliteConnection,
    run_id: &str,
    head: Option<&str>,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM buzz_build_reviews WHERE run_id=? AND head=? AND approved=0)",
    )
    .bind(run_id)
    .bind(head)
    .fetch_one(conn)
    .await
}

impl ReviewDecision {
    async fn recorded(&self, conn: &mut SqliteConnection) -> Result<bool, OrderWriteError> {
        let b = &self.binding;
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM buzz_build_reviews
             WHERE run_id=? AND attempt=? AND head=? AND handoff_id=? AND scope_hash=?
               AND brief_hash=? AND reviewer=? AND reviewer_kitchen=? AND repository=?
               AND action_id=? AND event_id=? AND approved=?)",
        )
        .bind(&b.run_id)
        .bind(b.attempt)
        .bind(&b.head)
        .bind(&b.handoff_id)
        .bind(&b.scope_hash)
        .bind(&b.brief_hash)
        .bind(&b.reviewer.key)
        .bind(b.reviewer.kitchen.to_string())
        .bind(&b.repository)
        .bind(self.action_id.to_string())
        .bind(&self.event_id)
        .bind(self.approved)
        .fetch_one(conn)
        .await?)
    }

    /// Return the event for the same writer transaction only on a new rejection.
    pub(crate) async fn record(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Option<crate::RecordRunEventRequest>, OrderWriteError> {
        let b = &self.binding;
        if b.head.is_none()
            || self.action_id.is_nil()
            || ReviewBinding::current(conn, &b.run_id).await?.as_ref() != Some(b)
        {
            return Err(OrderUpError::Conflict("stale Buzz review".into()).into());
        }
        if self.valid_until <= OffsetDateTime::now_utc() {
            return Err(OrderUpError::Forbidden("expired Buzz review".into()).into());
        }
        // An exact replay may arrive after a rejection moved the run to needs_you.
        if self.recorded(conn).await? {
            return Ok(None);
        }
        let ready: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM runs WHERE id=? AND stage='ready' AND cancel=0)",
        )
        .bind(&b.run_id)
        .fetch_one(&mut *conn)
        .await?;
        if !ready || rejected_head(conn, &b.run_id, b.head.as_deref()).await? {
            return Err(
                OrderUpError::Conflict("Buzz review requires a new ready commit".into()).into(),
            );
        }
        let action = self.action_id.to_string();
        let inserted = sqlx::query(
            "INSERT INTO buzz_build_reviews
             (run_id,attempt,head,handoff_id,scope_hash,brief_hash,reviewer,reviewer_kitchen,
              repository,action_id,event_id,approved)
             SELECT ?,?,?,?,?,?,?,?,?,?,?,?
             WHERE NOT EXISTS (SELECT 1 FROM buzz_build_offers
                               WHERE offer_id=? OR decision_id=? OR handoff_id=?)
             ON CONFLICT DO NOTHING",
        )
        .bind(&b.run_id)
        .bind(b.attempt)
        .bind(&b.head)
        .bind(&b.handoff_id)
        .bind(&b.scope_hash)
        .bind(&b.brief_hash)
        .bind(&b.reviewer.key)
        .bind(b.reviewer.kitchen.to_string())
        .bind(&b.repository)
        .bind(&action)
        .bind(&self.event_id)
        .bind(self.approved)
        .bind(&action)
        .bind(&action)
        .bind(&self.event_id)
        .execute(&mut *conn)
        .await?
        .rows_affected();
        if inserted == 0 {
            return Err(OrderUpError::Conflict("competing Buzz review".into()).into());
        }
        Ok((!self.approved).then(|| changes_requested(&b.run_id)))
    }
}

impl crate::OrderUpWriteDb {
    pub async fn buzz_reviewer(
        &self,
        handoff_id: &str,
    ) -> Result<Option<Reviewer>, OrderWriteError> {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT reviewer, reviewer_kitchen FROM buzz_build_offers
             WHERE handoff_id=? AND reviewer IS NOT NULL",
        )
        .bind(handoff_id)
        .fetch_optional(self.readers())
        .await?;
        row.map(|(key, kitchen)| {
            Ok(Reviewer {
                key,
                kitchen: Uuid::parse_str(&kitchen)
                    .map_err(|_| OrderUpError::Conflict("invalid review kitchen".into()))?,
            })
        })
        .transpose()
    }

    pub async fn buzz_review(&self, run: &str) -> Result<Option<ReviewBinding>, OrderWriteError> {
        let mut conn = self.readers().acquire().await?;
        ReviewBinding::current(&mut conn, run).await
    }

    pub async fn buzz_review_approved(
        &self,
        req: &ReviewDecision,
    ) -> Result<bool, OrderWriteError> {
        if !req.approved || req.binding.head.is_none() {
            return Ok(false);
        }
        let mut tx = self.readers().begin().await?;
        let current = ReviewBinding::current(&mut tx, &req.binding.run_id).await?;
        let publishable: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM runs WHERE id=? AND cancel=0 AND stage IN
             ('ready','publish_queued','publication_retry','publication_attention','publishing'))",
        )
        .bind(&req.binding.run_id)
        .fetch_one(&mut *tx)
        .await?;
        let matches =
            publishable && current.as_ref() == Some(&req.binding) && req.recorded(&mut tx).await?;
        tx.commit().await?;
        Ok(matches && req.valid_until > OffsetDateTime::now_utc())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    async fn named_review_pins_the_kitchen_and_cannot_be_reused_on_retry() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        crate::MIGRATOR.run(&mut conn).await.unwrap();
        let mut offer = BuildDecision {
            scope: BuildScope {
                claim_reviewer: None,
                channel: Uuid::new_v4(),
                root: "a".repeat(64),
                scope_hash: "b".repeat(64),
            },
            revision: 1,
            brief_hash: "c".repeat(64),
            reviewer: Some(Reviewer {
                key: "d".repeat(64),
                kitchen: Uuid::new_v4(),
            }),
            action_id: Uuid::new_v4(),
            action: BuildAction::Offer,
            valid_until: OffsetDateTime::now_utc() + time::Duration::minutes(5),
        };
        offer.record(&mut conn).await.unwrap();
        let kitchen = offer.reviewer.as_ref().unwrap().kitchen;
        offer.reviewer.as_mut().unwrap().kitchen = Uuid::new_v4();
        assert!(offer.record(&mut conn).await.is_err());
        offer.action = BuildAction::Accept {
            handoff_id: "e".repeat(64),
        };
        offer.action_id = Uuid::new_v4();
        assert!(offer.record(&mut conn).await.is_err());
        offer.reviewer.as_mut().unwrap().kitchen = kitchen;
        offer.record(&mut conn).await.unwrap();

        sqlx::query(
            "INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,head)
             VALUES ('r',-1,'T','','','','ready','','',?)",
        )
        .bind("a".repeat(40))
        .execute(&mut conn)
        .await
        .unwrap();
        assert!(ReviewBinding::current(&mut conn, "r")
            .await
            .unwrap()
            .is_none());
        sqlx::query(
            "INSERT INTO buzz_intents
             (handoff_id,channel,root,author,owner,repository,target_id,request_hash,run_id,planning_scope)
             SELECT handoff_id,channel,root,'builder','owner','org/repo','demo',?,'r',scope_hash
             FROM buzz_build_offers",
        )
        .bind(format!("review-v1:{}", "a".repeat(64)))
        .execute(&mut conn)
        .await
        .unwrap();
        let mut review = ReviewDecision {
            binding: ReviewBinding::current(&mut conn, "r")
                .await
                .unwrap()
                .unwrap(),
            action_id: Uuid::new_v4(),
            event_id: "f".repeat(64),
            approved: false,
            valid_until: offer.valid_until,
        };
        sqlx::query("UPDATE runs SET cancel=1 WHERE id='r'")
            .execute(&mut conn)
            .await
            .unwrap();
        assert!(review.record(&mut conn).await.is_err());
        sqlx::query("UPDATE runs SET cancel=0 WHERE id='r'")
            .execute(&mut conn)
            .await
            .unwrap();
        let event = review.record(&mut conn).await.unwrap().unwrap();
        assert_eq!(event.stage, "needs_you");
        assert!(review.record(&mut conn).await.unwrap().is_none());
        review.approved = true;
        assert!(review.record(&mut conn).await.is_err());
        assert!(!review.recorded(&mut conn).await.unwrap());
        sqlx::query("UPDATE runs SET attempt=2 WHERE id='r'")
            .execute(&mut conn)
            .await
            .unwrap();
        assert!(review.record(&mut conn).await.is_err());
        review.binding.attempt = 2;
        let first_action = review.action_id;
        review.action_id = Uuid::new_v4();
        review.event_id = "1".repeat(64);
        // Fresh identifiers cannot approve a rejected commit on a new attempt.
        assert!(review.record(&mut conn).await.is_err());
        review.binding.head = Some("b".repeat(40));
        sqlx::query("UPDATE runs SET head=? WHERE id='r'")
            .bind(&review.binding.head)
            .execute(&mut conn)
            .await
            .unwrap();
        review.event_id = "f".repeat(64);
        assert!(review.record(&mut conn).await.is_err());
        review.event_id = "1".repeat(64);
        review.action_id = first_action;
        assert!(review.record(&mut conn).await.is_err());
        review.action_id = Uuid::new_v4();
        assert!(review.record(&mut conn).await.unwrap().is_none());
        assert!(review.recorded(&mut conn).await.unwrap());
        sqlx::query("UPDATE buzz_intents SET planning_scope=NULL")
            .execute(&mut conn)
            .await
            .unwrap();
        assert!(ReviewBinding::current(&mut conn, "r").await.is_err());
    }
}
