//! In-process review evidence. No client, worker, agent text, or dispatch
//! permission can grant a review. The controller never signs on a user's behalf.
use super::{canonical, BuzzIntake, Scope};
use crate::{pipeline::PipelineContext, ControllerConfig};
use anyhow::{ensure, Context, Result};
use order_up_core::config::RuntimeMode;
pub use order_up_db::buzz_builds::{ReviewBinding, ReviewDecision, Reviewer};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Clone)]
pub struct VerifiedReview {
    pub actor: String,
    pub decision: ReviewDecision,
}

/// The trusted host must authenticate the user, verify current membership and
/// the scoped review grant, and independently reconstruct the signed outcome
/// and binding. Resolve a scope hash only against the original pinned scope.
/// Never echo a caller's requested binding as evidence. Return None on ambiguity,
/// revocation, or a missing signature. None for action_id requests the current
/// authoritative verdict, including on retries and after a restart.
#[async_trait::async_trait]
pub trait ReviewAuthority: Send + Sync {
    async fn reviewer_kitchen(&self, scope: &Scope, key: &str) -> Option<Uuid>;
    async fn current(
        &self,
        binding: &ReviewBinding,
        action_id: Option<Uuid>,
    ) -> Option<VerifiedReview>;
}

// Remote coders can publish before the draft pipeline. Git queue sources
// have a separate publication path. Neither supports this host contract yet.
fn supported(config: &ControllerConfig, target: &str) -> bool {
    config.buzz.is_none()
        && config.runtime != RuntimeMode::Remote
        && config
            .load_registry()
            .targets
            .get(target)
            .is_some_and(|p| !p.uses_git_queue())
}

impl<'a> BuzzIntake<'a> {
    pub fn with_review_authority(mut self, authority: &'a dyn ReviewAuthority) -> Self {
        self.review_authority = Some(authority);
        self
    }

    pub(super) async fn resolve_reviewer(&self, scope: &Scope, key: &str) -> Result<Reviewer> {
        let authority = self.review_authority.context("named review unavailable")?;
        ensure!(
            key != scope.gateway && key != scope.owner_key && supported(self.config, &scope.target),
            "unsupported review assignment"
        );
        let kitchen = authority
            .reviewer_kitchen(scope, key)
            .await
            .context("reviewer unavailable")?;
        ensure!(
            !kitchen.is_nil() && kitchen != scope.destination,
            "distinct review kitchen required"
        );
        Ok(Reviewer {
            key: key.into(),
            kitchen,
        })
    }

    pub(super) async fn claim_reviewer(&self, scope: &Scope, id: &str) -> Result<Option<Reviewer>> {
        let pinned = self.db.buzz_reviewer(id).await?;
        if let Some(ref reviewer) = pinned {
            ensure!(
                self.resolve_reviewer(scope, &reviewer.key).await? == *reviewer,
                "review kitchen changed"
            );
        }
        Ok(pinned)
    }

    async fn verify_review(
        &self,
        binding: ReviewBinding,
        action: Option<Uuid>,
    ) -> Result<ReviewDecision> {
        let authority = self.review_authority.context("named review unavailable")?;
        let run = self
            .db
            .read_handle()
            .run_by_id(&binding.run_id)
            .await?
            .context("missing review run")?;
        ensure!(
            supported(self.config, &run.target_id)
                && self
                    .config
                    .load_registry()
                    .targets
                    .get(&run.target_id)
                    .is_some_and(
                        |p| p.repository == binding.repository && p.digest() == run.profile_hash
                    )
                && run.attempt == binding.attempt
                && run.head == binding.head
                && binding.head.as_deref().is_some_and(|head| head.len() == 40
                    && head
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    && !head.bytes().all(|b| b == b'0')),
            "review requires the current commit and enrollment"
        );
        let proof = authority
            .current(&binding, action)
            .await
            .context("review permission unavailable")?;
        let decision = proof.decision;
        ensure!(
            proof.actor == binding.reviewer.key
                && decision.binding == binding
                && !decision.action_id.is_nil()
                && action.is_none_or(|id| id == decision.action_id)
                && canonical(&decision.event_id)
                && decision.valid_until > OffsetDateTime::now_utc(),
            "invalid review evidence"
        );
        Ok(decision)
    }

    /// Record a signed verdict. Changes requested return the task to its owner.
    /// Approval cannot trigger publication.
    pub async fn record_review(&self, run: &str, action: Uuid) -> Result<()> {
        let binding = self.db.buzz_review(run).await?.context("no named review")?;
        let decision = self.verify_review(binding, Some(action)).await?;
        self.db.record_buzz_review(decision).await?;
        Ok(())
    }

    /// An independent prerequisite for a publication action, never permission
    /// to skip normal verification, repository review or owner approval.
    pub async fn require_review(&self, run: &str, head: &str) -> Result<()> {
        self.check_named_review(run, head).await.map(|_| ())
    }

    async fn check_named_review(&self, run: &str, head: &str) -> Result<bool> {
        let Some(binding) = self.db.buzz_review(run).await? else {
            return Ok(false);
        };
        ensure!(binding.head.as_deref() == Some(head), "stale review head");
        let verdict = self.verify_review(binding, None).await?;
        ensure!(
            verdict.approved && self.db.buzz_review_approved(&verdict).await?,
            "current named review required"
        );
        Ok(true)
    }
}

impl PipelineContext {
    pub(super) fn review_route_supported(&self, target: &str) -> bool {
        supported(&self.config, target)
    }

    /// Returns true when publication must also pin the remote branch to this head.
    pub(crate) async fn require_buzz_review(&self, run: &str, head: &str) -> Result<bool> {
        let intake = BuzzIntake {
            config: &self.config,
            db: &self.db,
            review_authority: self.review_authority.as_deref(),
        };
        intake.check_named_review(run, head).await
    }
}
