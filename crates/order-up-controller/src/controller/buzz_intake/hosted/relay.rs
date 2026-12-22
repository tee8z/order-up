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

/// Explicit internal outcome for one hosted Buzz relay intake pass so
/// rejections and failures are surfaced using fixed category labels without
/// exposing private payload contents, handoff IDs, or run IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReceiveOutcome {
    NotEnrolled,
    ScopeMismatch,
    NoPendingCandidate,
    ClaimDeclined,
    TakeDeclined,
    PilotApprovalRejected,
    AdmitFailed,
    Admitted,
}

impl ReceiveOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::NotEnrolled => "not_enrolled",
            Self::ScopeMismatch => "scope_mismatch",
            Self::NoPendingCandidate => "no_pending_candidate",
            Self::ClaimDeclined => "claim_declined",
            Self::TakeDeclined => "take_declined",
            Self::PilotApprovalRejected => "pilot_approval_rejected",
            Self::AdmitFailed => "admit_failed",
            Self::Admitted => "admitted",
        }
    }
}

impl BuzzIntake<'_> {
    /// One native scheduler callback. The relay returns a success to exactly
    /// one take. Never retry an uncertain take or synthesize it from a lookup.
    pub async fn receive_one(&self, runner: &dyn CommandRunner) -> Option<()> {
        let outcome = self.receive_one_outcome(runner).await;
        match outcome {
            ReceiveOutcome::Admitted => {
                tracing::info!(
                    outcome = outcome.as_str(),
                    "hosted buzz intake admitted run"
                );
                Some(())
            }
            ReceiveOutcome::NotEnrolled | ReceiveOutcome::NoPendingCandidate => None,
            ReceiveOutcome::ScopeMismatch
            | ReceiveOutcome::PilotApprovalRejected
            | ReceiveOutcome::AdmitFailed => {
                tracing::warn!(
                    outcome = outcome.as_str(),
                    "hosted buzz intake skipped or failed"
                );
                None
            }
            ReceiveOutcome::ClaimDeclined | ReceiveOutcome::TakeDeclined => {
                tracing::debug!(outcome = outcome.as_str(), "hosted buzz intake declined");
                None
            }
        }
    }

    /// Execute one native scheduler intake pass and return its typed outcome.
    async fn receive_one_outcome(&self, runner: &dyn CommandRunner) -> ReceiveOutcome {
        let placeholder = "0".repeat(64);
        let Some(scope) = enrolled(&placeholder) else {
            return ReceiveOutcome::NotEnrolled;
        };
        if scope.owner != self.config.owner {
            return ReceiveOutcome::ScopeMismatch;
        }
        let target_matches = self
            .config
            .load_registry()
            .targets
            .get(&scope.target)
            .is_some_and(|profile| profile.repository == scope.repository);
        if !target_matches {
            return ReceiveOutcome::ScopeMismatch;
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
        let id = &original.handoff_id;
        let approval = if pilot_enabled() {
            let Some(approved) = pilot_approval(self.config, &host, id, true).await else {
                return ReceiveOutcome::PilotApprovalRejected;
            };
            Some(approved)
        } else {
            None
        };
        match self
            .admit(
                &Authority(&host, original.delivery_id, approval.as_ref()),
                id,
            )
            .await
        {
            Ok(_) => ReceiveOutcome::Admitted,
            Err(_) => ReceiveOutcome::AdmitFailed,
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
    let (intent, _, _, _) = BuzzIntake::resolve_for(config, &auth, id, Access::Lookup).await?;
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
        let Ok((intent, task, profile, _)) = intake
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

    struct CaptureVisitor(Vec<String>);

    impl tracing::field::Visit for CaptureVisitor {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.push(format!("{}={:?}", field.name(), value));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.push(format!("{}={}", field.name(), value));
        }
    }

    struct LogCapture {
        records: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl tracing::Subscriber for LogCapture {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut visitor = CaptureVisitor(Vec::new());
            event.record(&mut visitor);
            let line = format!("{} {}", event.metadata().level(), visitor.0.join(" "));
            self.records.lock().unwrap().push(line);
        }

        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    struct StubOriginals {
        delivery_id: Uuid,
    }

    #[async_trait::async_trait]
    impl Originals for StubOriginals {
        async fn find(&self, scope: &Scope, handoff_id: &str) -> Option<Original> {
            Some(Original {
                scope: scope.clone(),
                handoff_id: handoff_id.into(),
                delivery_id: self.delivery_id,
            })
        }
    }

    struct StubBuzzRunner {
        scope: Scope,
        handoff_id: String,
        content: String,
    }

    #[async_trait::async_trait]
    impl CommandRunner for StubBuzzRunner {
        async fn run(
            &self,
            spec: order_up_adapters::command::CommandSpec,
        ) -> order_up_adapters::error::AdapterResult<order_up_adapters::command::CommandOutput>
        {
            let verb = spec.args.get(3).map(String::as_str).unwrap_or_default();
            let stdout = match verb {
                "order-up" => {
                    let req_arg = spec
                        .args
                        .iter()
                        .find_map(|a| a.strip_prefix("--request="))
                        .expect("order-up request arg");
                    let req: serde_json::Value = serde_json::from_str(req_arg).unwrap();
                    serde_json::to_vec(&json!({
                        "request": req,
                        "caller": self.scope.gateway,
                        "result": { "allowed": true }
                    }))
                    .unwrap()
                }
                "speakers" => serde_json::to_vec(&json!([{
                    "id": self.handoff_id,
                    "root": self.scope.root,
                    "author": self.scope.owner_key,
                    "kind": 9,
                    "agent": false,
                    "content": self.content,
                }]))
                .unwrap(),
                other => panic!("unexpected buzz verb: {other}"),
            };
            Ok(order_up_adapters::command::CommandOutput {
                status_code: Some(0),
                stdout,
                stderr: Vec::new(),
            })
        }

        async fn run_tail(
            &self,
            spec: order_up_adapters::command::CommandSpec,
            _tail_bytes: usize,
        ) -> order_up_adapters::error::AdapterResult<order_up_adapters::command::CommandOutput>
        {
            self.run(spec).await
        }
    }

    struct ClosingGrants {
        read_db: order_up_db::OrderUpReadDb,
        close_on_read_run: Option<usize>,
        read_run_calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Grants for ClosingGrants {
        async fn current(&self, request: &Request) -> Option<Permit> {
            if matches!(request.permission, Permission::ReadRun(_)) {
                let n = self
                    .read_run_calls
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
                    + 1;
                if self.close_on_read_run == Some(n) {
                    self.read_db.readers().close().await;
                }
            }
            Some(Permit {
                request: request.clone(),
                expires: OffsetDateTime::now_utc() + time::Duration::minutes(5),
            })
        }
    }

    #[tokio::test]
    async fn admission_failure_redacts_unknown_json_keys_and_identifiers() {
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
        let valid_id = "e".repeat(64);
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
        let sentinel_key = "secret_sentinel_unknown_key_9f2a";
        let sentinel_val = "private_payload_value_8b1c";
        let bad_payload = json!({
            "operation": "order-up.enqueue.v1",
            "channel": scope.channel,
            "root": scope.root,
            "owner": scope.owner,
            "target": scope.target,
            "repository": scope.repository,
            "title": "Demo task",
            "instructions": "Do work",
            sentinel_key: sentinel_val,
        })
        .to_string();
        let runner = StubBuzzRunner {
            scope: scope.clone(),
            handoff_id: valid_id.clone(),
            content: bad_payload,
        };
        let originals = StubOriginals {
            delivery_id: Uuid::new_v4(),
        };
        let grants = ClosingGrants {
            read_db: db.read_handle().clone(),
            close_on_read_run: None,
            read_run_calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let host = Hosted {
            originals: Some(&originals),
            scope: &scope,
            runner: &runner,
            grants: &grants,
        };

        let records = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let subscriber = LogCapture {
            records: std::sync::Arc::clone(&records),
        };
        let _guard = tracing::subscriber::set_default(subscriber);

        assert_eq!(
            intake
                .hosted(Some(&host), Delivery::Original, &valid_id)
                .await,
            None
        );
        assert_eq!(
            intake
                .hosted_outcome(Some(&host), Delivery::Original, &valid_id)
                .await,
            HostedOutcome::AdmitFailed
        );

        let captured = records.lock().unwrap().join("\n");
        assert!(
            captured.contains("WARN") && captured.contains("outcome=admit_failed"),
            "expected fixed-category WARN log, got: {captured}"
        );
        assert!(
            !captured.contains(sentinel_key)
                && !captured.contains(sentinel_val)
                && !captured.contains(&valid_id),
            "logs must redact unknown JSON keys, payload values, and handoff IDs; got: {captured}"
        );

        cancel.cancel();
        let _ = writer_handle.await;
    }

    #[tokio::test]
    async fn lific_outcome_distinguishes_initial_and_recheck_db_read_failures() {
        for (close_on_read_run, expected_outcome) in [
            (1usize, LificOutcome::RunReadFailed),
            (2usize, LificOutcome::RecheckReadFailed),
        ] {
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
            let valid_id = "f".repeat(64);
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
            let approval = LificApproval {
                origin: "https://lific.example.test".into(),
                project_key: "DEMO".into(),
                branch: "main".into(),
                project: 1,
                issue: 7,
                seq: 3,
                title: "Lific task".into(),
                work: "Implement change".into(),
            };
            let task_content = json!({
                "operation": "order-up.enqueue.lific.v1",
                "channel": scope.channel,
                "root": scope.root,
                "owner": scope.owner,
                "target": scope.target,
                "repository": scope.repository,
                "title": approval.title,
                "instructions": format!(
                    "Lific issue: {} {} {} {}\n{}",
                    approval.origin, approval.project, approval.issue, approval.seq, approval.work
                ),
            })
            .to_string();
            let runner = StubBuzzRunner {
                scope: scope.clone(),
                handoff_id: valid_id.clone(),
                content: task_content,
            };
            let originals = StubOriginals {
                delivery_id: Uuid::new_v4(),
            };

            // First admit the run cleanly so `lookup` finds it on reconnect.
            let open_grants = ClosingGrants {
                read_db: db.read_handle().clone(),
                close_on_read_run: None,
                read_run_calls: std::sync::atomic::AtomicUsize::new(0),
            };
            let admit_host = Hosted {
                originals: Some(&originals),
                scope: &scope,
                runner: &runner,
                grants: &open_grants,
            };
            assert!(
                matches!(
                    intake
                        .lific_outcome(&admit_host, Delivery::Original, &valid_id, &approval)
                        .await,
                    LificOutcome::Evidence(_)
                ),
                "initial lific admission must succeed before injecting read failure"
            );

            // Now reconnect with a grant hook that closes the read pool right
            // before the first `run_by_id` (1) or the recheck `run_by_id` (2).
            let failing_grants = ClosingGrants {
                read_db: db.read_handle().clone(),
                close_on_read_run: Some(close_on_read_run),
                read_run_calls: std::sync::atomic::AtomicUsize::new(0),
            };
            let fail_host = Hosted {
                originals: Some(&originals),
                scope: &scope,
                runner: &runner,
                grants: &failing_grants,
            };
            assert_eq!(
                intake
                    .lific_outcome(&fail_host, Delivery::Reconnect, &valid_id, &approval)
                    .await,
                expected_outcome
            );
            assert!(
                intake
                    .lific(&fail_host, Delivery::Reconnect, &valid_id, &approval)
                    .await
                    .is_none(),
                "public lific wrapper must stay opaque None on DB read error"
            );

            cancel.cancel();
            let _ = writer_handle.await;
        }
    }
}
