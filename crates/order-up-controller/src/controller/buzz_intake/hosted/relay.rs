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

/// Explicit outcome for one hosted Buzz relay intake pass so rejections and
/// failures are surfaced in structured logs and tests instead of collapsing
/// silently into `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReceiveOutcome {
    NotEnrolled,
    ScopeMismatch { target: String, repository: String },
    NoPendingCandidate,
    ClaimDeclined,
    TakeDeclined,
    PilotApprovalRejected { handoff_id: String },
    AdmitFailed { handoff_id: String, error: String },
    Admitted { handoff_id: String, run_id: String },
}

impl BuzzIntake<'_> {
    /// One native scheduler callback. The relay returns a success to exactly
    /// one take. Never retry an uncertain take or synthesize it from a lookup.
    pub async fn receive_one(&self, runner: &dyn CommandRunner) -> Option<()> {
        match self.receive_one_outcome(runner).await {
            ReceiveOutcome::Admitted { handoff_id, run_id } => {
                tracing::info!(
                    handoff_id = %handoff_id,
                    run_id = %run_id,
                    "hosted buzz intake admitted run"
                );
                Some(())
            }
            ReceiveOutcome::NotEnrolled | ReceiveOutcome::NoPendingCandidate => None,
            ReceiveOutcome::ScopeMismatch { target, repository } => {
                tracing::warn!(
                    target = %target,
                    repository = %repository,
                    "hosted buzz intake skipped: enrolled scope does not match configured owner/target"
                );
                None
            }
            ReceiveOutcome::ClaimDeclined => {
                tracing::debug!("hosted buzz intake: reviewer claim declined");
                None
            }
            ReceiveOutcome::TakeDeclined => {
                tracing::debug!("hosted buzz intake: relay take declined");
                None
            }
            ReceiveOutcome::PilotApprovalRejected { handoff_id } => {
                tracing::warn!(
                    handoff_id = %handoff_id,
                    "hosted buzz intake rejected: pilot approval check failed"
                );
                None
            }
            ReceiveOutcome::AdmitFailed { handoff_id, error } => {
                tracing::warn!(
                    handoff_id = %handoff_id,
                    error = %error,
                    "hosted buzz intake failed during admission"
                );
                None
            }
        }
    }

    /// Execute one native scheduler intake pass and return its typed outcome.
    pub async fn receive_one_outcome(&self, runner: &dyn CommandRunner) -> ReceiveOutcome {
        let placeholder = "0".repeat(64);
        let Some(scope) = enrolled(&placeholder) else {
            return ReceiveOutcome::NotEnrolled;
        };
        let registry = self.config.load_registry();
        let target_matches = scope.owner == self.config.owner
            && registry
                .targets
                .get(&scope.target)
                .is_some_and(|profile| profile.repository == scope.repository);
        if !target_matches {
            return ReceiveOutcome::ScopeMismatch {
                target: scope.target,
                repository: scope.repository,
            };
        }
        let relay = Relay(runner);
        let Some(candidate) = relay.pending(scope).await else {
            return ReceiveOutcome::NoPendingCandidate;
        };
        let Some(claimed) = candidate.claim(self, &relay).await else {
            return ReceiveOutcome::ClaimDeclined;
        };
        let Some(original) = claimed.take(&relay).await else {
            return ReceiveOutcome::TakeDeclined;
        };
        let host = relay.host(&original.scope);
        let id = original.handoff_id.clone();
        let approval = if pilot_enabled() {
            let Some(approved) = pilot_approval(self.config, &host, &id, true).await else {
                return ReceiveOutcome::PilotApprovalRejected { handoff_id: id };
            };
            Some(approved)
        } else {
            None
        };
        match self
            .admit(
                &Authority(&host, original.delivery_id, approval.as_ref()),
                &id,
            )
            .await
        {
            Ok(run_id) => ReceiveOutcome::Admitted {
                handoff_id: id,
                run_id,
            },
            Err(err) => ReceiveOutcome::AdmitFailed {
                handoff_id: id,
                error: format!("{err:#}"),
            },
        }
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

    #[tokio::test]
    async fn hosted_and_lific_outcomes_distinguish_refusal_reasons() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (db, writer) = order_up_db::OrderUpWriteDb::open(&db_path, 4, None)
            .await
            .unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let writer_handle = tokio::spawn({
            let cancel = cancel.clone();
            async move {
                let _ = writer.run(cancel).await;
            }
        });
        let projects = tmp.path().join("projects.toml");
        std::fs::write(
            &projects,
            "version = 2\n\n[targets.demo]\nname = \"Demo\"\nproject = \"DEMO\"\nrepository = \"example/demo\"\nbranch = \"main\"\ndeployment = \"Test.\"\n",
        )
        .unwrap();
        let cfg_path = tmp.path().join("config.json");
        std::fs::write(
            &cfg_path,
            json!({
                "state": tmp.path(),
                "owner": "operator",
                "projects_file": projects,
            })
            .to_string(),
        )
        .unwrap();
        let config = crate::ControllerConfig::from_json_file(&cfg_path).unwrap();
        let intake = BuzzIntake::new(&config, &db);
        let valid_id = "a".repeat(64);

        assert_eq!(
            intake
                .hosted_outcome(None, Delivery::Original, &valid_id)
                .await,
            HostedOutcome::Disabled
        );

        let scope = Scope {
            community: Uuid::new_v4(),
            destination: Uuid::new_v4(),
            owner_key: "b".repeat(64),
            gateway: "c".repeat(64),
            channel: Uuid::new_v4(),
            root: "d".repeat(64),
            owner: "operator".into(),
            target: "demo".into(),
            repository: "example/demo".into(),
        };
        struct DummyGrants;
        #[async_trait::async_trait]
        impl Grants for DummyGrants {
            async fn current(&self, _r: &Request) -> Option<Permit> {
                None
            }
        }
        let runner = order_up_adapters::command::TokioCommandRunner::new();
        let grants = DummyGrants;
        let host = Hosted {
            originals: None,
            scope: &scope,
            runner: &runner,
            grants: &grants,
        };

        assert_eq!(
            intake
                .hosted_outcome(Some(&host), Delivery::Replay, &valid_id)
                .await,
            HostedOutcome::UnsupportedDelivery
        );
        assert_eq!(
            intake
                .hosted_outcome(Some(&host), Delivery::Original, "not-a-hex-id")
                .await,
            HostedOutcome::InvalidRequest
        );
        assert_eq!(
            intake
                .hosted_outcome(Some(&host), Delivery::Original, &valid_id)
                .await,
            HostedOutcome::OriginalNotFound
        );

        let approval = LificApproval {
            origin: "https://lific.example.test".into(),
            project_key: "DEMO".into(),
            branch: "main".into(),
            project: 1,
            issue: 1,
            seq: 1,
            title: "t".into(),
            work: "w".into(),
        };
        assert_eq!(
            intake
                .lific_outcome(&host, Delivery::Import, &valid_id, &approval)
                .await,
            LificOutcome::InvalidRequest
        );
        assert_eq!(
            intake
                .lific_outcome(&host, Delivery::Original, &valid_id, &approval)
                .await,
            LificOutcome::OriginalNotFound
        );

        cancel.cancel();
        let _ = writer_handle.await;
    }
}
