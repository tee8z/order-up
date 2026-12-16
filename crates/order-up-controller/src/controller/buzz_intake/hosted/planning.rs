//! Private planning controls. Only the existing signed task and relay reservation
//! can dispatch work. Discussion text has no entry point here.
use super::{canonical, BuzzIntake, Hosted, Scope};
use anyhow::{ensure, Result};
pub use order_up_db::buzz_builds::BuildAction;
use order_up_db::buzz_builds::{BuildDecision, BuildScope};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Clone, serde::Serialize)]
pub struct BuildBrief {
    pub revision: u32,
    pub initiator: String,
    /// A missing selection means the initiating developer's kitchen.
    pub builder: Option<String>,
    pub reviewer: Option<String>,
    pub title: String,
    pub instructions: String,
    pub acceptance_checks: String,
}

/// Authenticated host evidence, never a client request body.
pub struct VerifiedControl {
    pub action_id: Uuid,
    pub actor: String,
    pub scope: Scope,
    pub brief: BuildBrief,
    pub action: BuildAction,
    pub expires: OffsetDateTime,
}

/// The host must verify an explicit human action, the initiating developer,
/// current membership of all participants, and the actor's current scoped
/// grant for this exact revision and action (including any handoff ID).
/// A decline only closes the offer, so the reviewer may have left.
/// Never mint a control from message history, agent output or a viewer identity.
#[async_trait::async_trait]
pub trait PlanningControls: Sync {
    async fn current(&self, action_id: Uuid) -> Option<VerifiedControl>;
}

fn digest(value: impl serde::Serialize) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(&value)?)))
}

impl Scope {
    pub(super) fn build_scope(&self) -> Result<BuildScope> {
        Ok(BuildScope {
            claim_reviewer: None,
            channel: self.channel,
            root: self.root.clone(),
            scope_hash: digest(("buzz-build-scope-v1", self))?,
        })
    }
}

impl BuildBrief {
    fn builder(&self) -> &str {
        self.builder.as_deref().unwrap_or(&self.initiator)
    }

    fn fingerprint(&self) -> Result<String> {
        ensure!(
            self.revision > 0
                && canonical(&self.initiator)
                && canonical(self.builder())
                && self
                    .reviewer
                    .as_deref()
                    .is_none_or(|key| canonical(key) && key != self.builder())
                && !self.title.trim().is_empty()
                && self.title.chars().count() <= 240
                && self.instructions.len() <= 65536
                && !self.instructions.trim().is_empty()
                && self.acceptance_checks.len() <= 65536
                && !self.acceptance_checks.trim().is_empty(),
            "invalid build brief"
        );
        digest(("buzz-build-brief-v1", self))
    }

    /// Render the instructions for the human to inspect before signing the
    /// existing v1 task. A new revision must produce a different signed task
    /// even if the title, instructions and checks have not changed.
    pub fn task_instructions(&self) -> Result<String> {
        let text = format!(
            "{}\n\nAcceptance checks\n{}\n\nBuild brief revision {} ({})",
            self.instructions,
            self.acceptance_checks,
            self.revision,
            self.fingerprint()?
        );
        ensure!(text.len() <= 65536, "build instructions too long");
        Ok(text)
    }

    /// Pin the reviewer's enrolled kitchen in the signed task as well as the offer.
    pub fn reviewed_task_instructions(&self, kitchen: Uuid) -> Result<String> {
        ensure!(
            self.reviewer.is_some() && !kitchen.is_nil(),
            "missing reviewer"
        );
        let text = format!("{}\nReviewer kitchen {kitchen}", self.task_instructions()?);
        ensure!(text.len() <= 65536, "build instructions too long");
        Ok(text)
    }
}

impl BuzzIntake<'_> {
    /// Record a control before the owner reserves the signed task. Success
    /// acknowledges only the decision. Resolve lost run replies via hosted
    /// lookup, even if the original action is replayed successfully.
    pub async fn record_build_control(
        &self,
        host: &Hosted<'_>,
        controls: &dyn PlanningControls,
        action_id: Uuid,
    ) -> Result<()> {
        ensure!(!action_id.is_nil(), "missing build action");
        let control = controls
            .current(action_id)
            .await
            .ok_or_else(|| anyhow::anyhow!("build action unavailable"))?;
        let s = host.scope;
        let brief = &control.brief;
        let mut instructions = brief.task_instructions()?;
        ensure!(
            control.action_id == action_id
                && control.scope == *s
                && control.expires > OffsetDateTime::now_utc()
                && !s.community.is_nil()
                && !s.destination.is_nil()
                && !s.channel.is_nil()
                && canonical(&s.root)
                && canonical(&s.gateway)
                && s.gateway != s.owner_key
                && brief.builder() == s.owner_key
                && s.owner == self.config.owner
                && !s.owner.trim().is_empty()
                && !s.repository.trim().is_empty()
                && self
                    .config
                    .load_registry()
                    .targets
                    .get(&s.target)
                    .is_some_and(|profile| profile.repository == s.repository),
            "invalid build scope"
        );
        let actor = match &control.action {
            BuildAction::Offer => &brief.initiator,
            BuildAction::Decline | BuildAction::Accept { .. } => &s.owner_key,
        };
        ensure!(control.actor == *actor, "unauthorized build action");
        let reviewer = if matches!(control.action, BuildAction::Decline) {
            None
        } else if let Some(key) = &brief.reviewer {
            let reviewer = self.resolve_reviewer(s, key).await?;
            instructions = brief.reviewed_task_instructions(reviewer.kitchen)?;
            Some(reviewer)
        } else {
            None
        };
        if let BuildAction::Accept { handoff_id } = &control.action {
            ensure!(canonical(handoff_id), "invalid build handoff");
            let task = host.task(handoff_id).await?;
            ensure!(
                task.title == brief.title && task.instructions == instructions,
                "signed task differs from build brief"
            );
        }
        host.channel().await?;
        self.db
            .record_buzz_build(BuildDecision {
                scope: s.build_scope()?,
                reviewer,
                revision: brief.revision,
                brief_hash: brief.fingerprint()?,
                action_id,
                action: control.action,
                valid_until: control.expires,
            })
            .await?;
        Ok(())
    }
}
