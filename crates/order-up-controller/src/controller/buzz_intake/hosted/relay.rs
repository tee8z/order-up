//! Trusted local configuration plus the gateway's authenticated Buzz CLI.
//! No owner operation is reachable through this adapter.
use super::*;
use crate::pipeline::PipelineContext;
use order_up_core::model::RunRow;
use serde_json::Value;

mod dispatch;
pub(super) use dispatch::channel;
use dispatch::enrolled;

struct Relay<'a>(&'a dyn CommandRunner);

impl Relay<'_> {
    fn host<'a>(&'a self, scope: &'a Scope) -> Hosted<'a> {
        Hosted {
            originals: Some(self),
            scope,
            runner: self.0,
            grants: self,
        }
    }
}

#[async_trait::async_trait]
impl Originals for Relay<'_> {
    async fn find(&self, scope: &Scope, id: &str) -> Option<Original> {
        let delivery_id = self.original(scope, id).await?;
        Some(Original {
            scope: scope.clone(),
            handoff_id: id.into(),
            delivery_id,
        })
    }
}

#[async_trait::async_trait]
impl Grants for Relay<'_> {
    async fn current(&self, r: &Request) -> Option<Permit> {
        let expires = self.permission(r).await?;
        Some(Permit {
            request: r.clone(),
            expires,
        })
    }
}

impl BuzzIntake<'_> {
    /// One native scheduler callback. The relay returns a success to exactly
    /// one take. Never retry an uncertain take or synthesize it from a lookup.
    pub async fn receive_one(&self, runner: &dyn CommandRunner) -> Option<()> {
        let placeholder = "0".repeat(64);
        let scope = enrolled(&placeholder)?;
        if scope.owner != self.config.owner
            || self
                .config
                .load_registry()
                .targets
                .get(&scope.target)?
                .repository
                != scope.repository
        {
            return None;
        }
        let relay = Relay(runner);
        let candidate = relay.pending(scope).await?;
        let claimed = candidate.claim(self, &relay).await?;
        let original = claimed.take(&relay).await?;
        let host = relay.host(&original.scope);
        let id = &original.handoff_id;
        let approval = if pilot_enabled() {
            Some(pilot_approval(self.config, &host, id, true).await?)
        } else {
            None
        };
        self.admit(
            &Authority(&host, original.delivery_id, approval.as_ref()),
            id,
        )
        .await
        .ok()?;
        Some(())
    }

    /// Public reconciliation cannot start a run, even on an explicit miss.
    pub async fn relay_delivery(
        &self,
        runner: &dyn CommandRunner,
        delivery: Delivery,
        root: &str,
        id: &str,
    ) -> Option<String> {
        if !matches!(delivery, Delivery::Reconnect | Delivery::ReplyLost) {
            return None;
        }
        let scope = enrolled(root)?;
        self.hosted(Some(&Relay(runner).host(&scope)), delivery, id)
            .await
    }
}

/// Operator readback after an ambiguous take. Only an authorized miss
/// produces pending. No writer, scheduler or retry path is opened here.
pub async fn reconcile(
    config: &crate::ControllerConfig,
    root: &str,
    id: &str,
) -> Result<Option<String>> {
    ensure!(canonical(root) && canonical(id), "invalid intent");
    let scope = enrolled(root).ok_or_else(|| anyhow::anyhow!("not enrolled"))?;
    let runner = order_up_adapters::command::TokioCommandRunner::new();
    let relay = Relay(&runner);
    let host = relay.host(&scope);
    let original = relay
        .find(&scope, id)
        .await
        .ok_or_else(|| anyhow::anyhow!("missing delivery"))?;
    let auth = Authority(&host, original.delivery_id, None);
    let (intent, _, _) = BuzzIntake::resolve_for(config, &auth, id, Access::Lookup).await?;
    let db = order_up_db::OrderUpReadDb::open(&config.state.join("runs.sqlite3")).await?;
    let found = db.lookup_buzz_intent(&intent).await?;
    db.close().await;
    if let Some(run) = &found {
        auth.authorize_run(id, run).await?;
    } else {
        host.permit(original.delivery_id, id, Permission::Lookup)
            .await?;
    }
    Ok(found)
}

impl PipelineContext {
    /// Check current permission. Callers must never cache this decision.
    pub async fn buzz_execution_allowed(&self, run: &RunRow) -> Result<bool> {
        let Some((id, root)) = self.db.buzz_origin(&run.id).await? else {
            return Ok(!pilot_enabled());
        };
        if self.db.buzz_review(&run.id).await?.is_some()
            && (self.review_authority.is_none() || !self.review_route_supported(&run.target_id))
        {
            return Ok(false);
        }
        let Some(scope) = enrolled(&root) else {
            return Ok(false);
        };
        let relay = Relay(self.runner.as_ref());
        let Some(original) = relay.find(&scope, &id).await else {
            return Ok(false);
        };
        let host = relay.host(&scope);
        let intake = BuzzIntake::new(&self.config, &self.db);
        // Reconstruct and compare the entire admission fingerprint, including
        // destination, original delivery, task and current target profile.
        let approval = if pilot_enabled() {
            let Some(a) = pilot_approval(&self.config, &host, &id, true).await else {
                return Ok(false);
            };
            Some(a)
        } else {
            None
        };
        let Ok((intent, task, profile)) = intake
            .resolve(
                &Authority(&host, original.delivery_id, approval.as_ref()),
                &id,
                Access::Admit,
            )
            .await
        else {
            return Ok(false);
        };
        let matches = run.profile_hash == profile
            && run.target_id == task.target_id
            && run.title == task.title
            && run.instructions == task.instructions
            && self.db.lookup_buzz_intent(&intent).await?.as_deref() == Some(&run.id)
            && intent
                .valid_until
                .is_some_and(|t| t > OffsetDateTime::now_utc());
        if !matches {
            return Ok(false);
        }
        // Last awaited operation before returning control to the launcher.
        Ok(host
            .permit(original.delivery_id, &id, Permission::Dispatch)
            .await
            .is_ok())
    }
}

// A dedicated enrollment uses the existing scheduler. No caller can supply
// the tracker endpoint, project, task text, controller identity or credential.
pub(crate) fn pilot_enabled() -> bool {
    std::env::var_os("ORDER_UP_LIFIC_PROJECT_ID").is_some()
}

fn pinned_approval(
    config: &crate::ControllerConfig,
    task: Task,
    project: i64,
) -> Option<LificApproval> {
    if task.operation != TaskOperation::Lific
        || task.target != "ghost-kitchen"
        || task.repository != "voltagecloud/ghost-kitchen"
        || config.owner != task.owner
        || config.linear.is_some()
        || !config.key_file.as_ref()?.is_absolute()
    {
        return None;
    }
    let registry = config.try_load_registry().ok()?;
    let profile = registry.targets.get(&task.target)?;
    if profile.branch != "main"
        || profile.project != "BUZZ"
        || profile.repository != task.repository
    {
        return None;
    }
    let (header, work) = task.instructions.split_once('\n')?;
    let mut fields = header.strip_prefix("Lific issue: ")?.split(' ');
    let approval = LificApproval {
        origin: config.lific_url.clone()?,
        project,
        project_key: profile.project.clone(),
        branch: profile.branch.clone(),
        issue: fields.nth(2)?.parse().ok()?,
        seq: fields.next()?.parse().ok()?,
        title: task.title.clone(),
        work: work.into(),
    };
    approval.matches(&task).then_some(approval)
}

async fn pilot_approval(
    config: &crate::ControllerConfig,
    host: &Hosted<'_>,
    id: &str,
    check_revision: bool,
) -> Option<LificApproval> {
    use order_up_adapters::tracker::{LificClient, LificConfig, Tracker};
    let project = std::env::var("ORDER_UP_LIFIC_PROJECT_ID")
        .ok()?
        .parse()
        .ok()?;
    let a = pinned_approval(config, host.signed_task(id).await.ok()?, project)?;
    if check_revision {
        let mut cfg = LificConfig::new(&a.origin, config.key_file.as_ref()?);
        cfg.max_get_retries = 0;
        cfg.request_timeout = Duration::from_secs(3);
        let client = LificClient::new(cfg).ok()?;
        let projects = client.projects().await.ok()?;
        if !matches!(projects.as_slice(),[p] if p.id==a.project && p.identifier==a.project_key) {
            return None;
        }
        let row = client.issue(a.issue, Some(&projects)).await.ok()?;
        if row.id != a.issue
            || row.project_id != a.project
            || row.seq != Some(a.seq)
            || row.title != a.title
            || row.description.as_deref() != Some(&a.work)
            || row.status != "backlog"
        {
            return None;
        }
    }
    Some(a)
}

impl BuzzIntake<'_> {
    pub(crate) async fn lific_status(
        &self,
        runner: &dyn CommandRunner,
        root: &str,
        id: &str,
    ) -> Option<Value> {
        if !pilot_enabled() || !canonical(root) || !canonical(id) {
            return None;
        }
        let scope = enrolled(root)?;
        let relay = Relay(runner);
        let host = relay.host(&scope);
        let approval = pilot_approval(self.config, &host, id, false).await?;
        self.lific(&host, Delivery::Reconnect, id, &approval).await
    }
}

#[cfg(test)]
mod lific_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn pilot_requires_pinned_tracker_revision_and_ghost_kitchen_profile() {
        let dir = tempfile::tempdir().unwrap();
        let projects = dir.path().join("projects.toml");
        let cfg = dir.path().join("config.json");
        let profile = r#"version=2
[targets.ghost-kitchen]
name="Pilot"
repository="voltagecloud/ghost-kitchen"
branch="main"
project="BUZZ"
deployment="Draft only."
"#;
        std::fs::write(&projects, profile).unwrap();
        std::fs::write(
            &cfg,
            json!({"state":dir.path(),"owner":"operator","projects_file":projects,
            "key_file":dir.path().join("key"),"lific_url":"https://lific.example.test"})
            .to_string(),
        )
        .unwrap();
        let config = crate::ControllerConfig::from_json_file(&cfg).unwrap();
        let task = || {
            serde_json::from_str::<Task>(include_str!(
                "../../../../tests/full_pipeline/lific_task.json"
            ))
            .unwrap()
        };
        assert!(pinned_approval(&config, task(), 1).is_some());
        assert!(pinned_approval(&config, task(), 2).is_none());
        for change in [
            "https://other.test 1 1 2",
            "https://lific.example.test 1 1 0",
        ] {
            let mut t = task();
            t.instructions = format!("Lific issue: {change}\nwork");
            assert!(pinned_approval(&config, t, 1).is_none());
        }
        for invalid in [
            profile.replace("main", "next"),
            profile.replace("BUZZ", "OTHER"),
            profile.replace("voltagecloud/", "other/"),
            "invalid".into(),
        ] {
            std::fs::write(&projects, invalid).unwrap();
            assert!(pinned_approval(&config, task(), 1).is_none());
        }
    }
}
