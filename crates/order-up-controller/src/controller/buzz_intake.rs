//! In-process only. There is deliberately no JSON authority or fallback to
//! ordinary intake for an unverified handoff.
pub mod hosted;
use super::{synthetic_trackerless_issue_id, trackerless_fingerprint, Controller};
use crate::ControllerConfig;
use anyhow::{ensure, Result};
use order_up_db::{buzz_intents::BuzzIntent, InsertRunRequest, OrderUpWriteDb};
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// Resolved from the persisted, signed intent, never from viewer or child state.
#[derive(Clone)]
pub struct VerifiedTask {
    pub delivery: Option<hosted::DeliveryBinding>,
    pub valid_until: Option<time::OffsetDateTime>,
    pub handoff_id: String,
    pub channel: Uuid,
    pub root: String,
    pub author: String,
    pub owner: String,
    pub repository: String,
    pub target_id: String,
    pub title: String,
    pub instructions: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Admit,
    Lookup,
}

/// Trusted host adapter bound to the authenticated caller. Verify the event ID,
/// signature, canonical scope, task and current membership/grant on every call.
/// Lookup requires read access only. Do not interpret a miss as permission to send.
#[async_trait::async_trait]
pub trait IntentAuthority: Sync {
    async fn resolve(&self, handoff_id: &str, access: Access) -> Result<VerifiedTask>;
    async fn authorize_run(&self, handoff_id: &str, run_id: &str) -> Result<()>;
}

fn canonical(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Native controller admission takes place by inserting a queued run. Returning
/// its existing ID must never trigger a second dispatch.
pub struct BuzzIntake<'a> {
    review_authority: Option<&'a dyn hosted::review::ReviewAuthority>,
    config: &'a ControllerConfig,
    db: &'a OrderUpWriteDb,
}

impl Controller {
    pub fn buzz_intake(&self) -> BuzzIntake<'_> {
        BuzzIntake {
            config: &self.deps.config,
            db: &self.deps.db,
            review_authority: self.review_authority.as_deref(),
        }
    }
}

impl<'a> BuzzIntake<'a> {
    pub fn new(config: &'a ControllerConfig, db: &'a OrderUpWriteDb) -> Self {
        Self {
            config,
            db,
            review_authority: None,
        }
    }

    async fn resolve(
        &self,
        auth: &dyn IntentAuthority,
        id: &str,
        access: Access,
    ) -> Result<(BuzzIntent, VerifiedTask, String, Option<String>)> {
        Self::resolve_for(self.config, auth, id, access).await
    }

    async fn resolve_for(
        config: &ControllerConfig,
        auth: &dyn IntentAuthority,
        id: &str,
        access: Access,
    ) -> Result<(BuzzIntent, VerifiedTask, String, Option<String>)> {
        ensure!(canonical(id), "invalid handoffId");
        let task = auth.resolve(id, access).await?;
        ensure!(
            task.handoff_id == id
                && !task.channel.is_nil()
                && canonical(&task.root)
                && canonical(&task.author)
                && !task.owner.trim().is_empty()
                && task.owner == config.owner,
            "invalid intent scope"
        );
        let registry = if task
            .delivery
            .as_ref()
            .is_some_and(|d| d.lific_issue.is_some())
        {
            config.try_load_registry()?
        } else {
            config.load_registry()
        };
        let profile = registry
            .targets
            .get(&task.target_id)
            .ok_or_else(|| anyhow::anyhow!("unknown intent target"))?;
        ensure!(
            !task.repository.trim().is_empty() && task.repository == profile.repository,
            "intent repository mismatch"
        );
        ensure!(
            !task.title.trim().is_empty()
                && task.title.chars().count() <= 240
                && (20..=65536).contains(&task.instructions.trim().len())
                && task.instructions.len() <= 65536,
            "invalid intent task"
        );
        if let Some((project, branch)) = task
            .delivery
            .as_ref()
            .and_then(|d| d.lific_profile.as_ref())
        {
            ensure!(
                profile.project == *project && profile.branch == *branch,
                "Lific target changed"
            );
        }
        let profile_hash = profile.digest();
        // Payload is a conflict check only. The event ID is the unique key.
        let payload = serde_json::to_vec(&(
            "buzz-task-v1",
            &task.title,
            &task.instructions,
            &profile_hash,
        ))?;
        // Reject a replacement reservation, gateway or destination even on lookup.
        // Preserve the existing non-hosted fingerprint byte for byte.
        let payload = match &task.delivery {
            Some(binding) => serde_json::to_vec(&(
                "buzz-hosted-v1",
                binding,
                hex::encode(Sha256::digest(payload)),
            ))?,
            None => payload,
        };
        let intent = BuzzIntent {
            lific_issue: task
                .delivery
                .as_ref()
                .and_then(|binding| binding.lific_issue),
            planning_scope: task
                .delivery
                .as_ref()
                .map(|binding| binding.planning_scope.clone()),
            valid_until: task.valid_until,
            handoff_id: id.into(),
            channel: task.channel.to_string(),
            root: task.root.clone(),
            author: task.author.clone(),
            owner: task.owner.clone(),
            repository: task.repository.clone(),
            target_id: task.target_id.clone(),
            request_hash: hex::encode(Sha256::digest(payload)),
        };
        let forge_authority = profile.trusted_forge_authority();
        Ok((intent, task, profile_hash, forge_authority))
    }

    pub async fn admit(&self, auth: &dyn IntentAuthority, handoff_id: &str) -> Result<String> {
        let (intent, task, profile_hash, forge_authority) =
            self.resolve(auth, handoff_id, Access::Admit).await?;
        let run = Uuid::new_v4();
        let req = InsertRunRequest {
            run_id: Some(run.to_string()),
            issue_id: synthetic_trackerless_issue_id(run),
            identifier: format!("PA-{}", &run.to_string()[..8]),
            fingerprint: trackerless_fingerprint(&task.target_id, &task.title, &task.instructions),
            title: task.title,
            instructions: task.instructions,
            target_id: task.target_id,
            profile_hash,
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: Some("refit".into()),
            initial_stage: "queued".into(),
            initial_summary: "Queued by verified Buzz intent.".into(),
        };
        let id = self
            .db
            .admit_buzz_intent(intent, req, forge_authority)
            .await?;
        auth.authorize_run(handoff_id, &id).await?;
        Ok(id)
    }

    /// Readback after reconnect or an ambiguous reply. Never creates a run.
    pub async fn lookup(
        &self,
        auth: &dyn IntentAuthority,
        handoff_id: &str,
    ) -> Result<Option<String>> {
        let (intent, _, _, _) = self.resolve(auth, handoff_id, Access::Lookup).await?;
        let result = self.db.lookup_buzz_intent(&intent).await?;
        if let Some(id) = &result {
            auth.authorize_run(handoff_id, id).await?;
        }
        Ok(result)
    }
}
