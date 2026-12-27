use super::*;
use order_up_adapters::command::{CommandOutput, CommandSpec};
use order_up_controller::controller::buzz_intake::hosted::*;

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    Channel,
    Nonce,
    Gateway,
    Missing,
    Scope,
    Expired,
    NoDispatch,
    NoLookup,
    NoRead,
    WrongRun,
    Withdraw,
    Lost,
    Brief,
}

// Disposable stand-in for records an original publisher would have to supply.
// Keep write capability outside the controller and its read-only store.
struct Records(std::path::PathBuf);
#[async_trait]
impl Originals for Records {
    async fn find(&self, _: &Scope, id: &str) -> Option<Original> {
        serde_json::from_slice(&std::fs::read(self.0.join(id)).ok()?).ok()
    }
}

fn publish_original(dir: &std::path::Path, scope: &Scope, id: &str, delivery_id: Uuid) {
    let file = std::fs::File::create_new(dir.join(id)).unwrap();
    serde_json::to_writer(
        &file,
        &Original {
            scope: scope.clone(),
            handoff_id: id.into(),
            delivery_id,
        },
    )
    .unwrap();
    file.sync_all().unwrap();
    std::fs::File::open(dir).unwrap().sync_all().unwrap();
}

struct Fixture {
    records: Records,
    _volume: TempDir,
    rows: Vec<Value>,
    scope: Scope,
    fault: Fault,
    dispatch_checks: AtomicUsize,
    channel_checks: AtomicUsize,
}
impl Fixture {
    fn new(fault: Fault) -> Self {
        let rows: Vec<Value> =
            serde_json::from_str(include_str!("synthetic_speakers.json")).unwrap();
        let body: Value = serde_json::from_str(rows[0]["content"].as_str().unwrap()).unwrap();
        let volume = TempDir::new().unwrap();
        let fixture = Self {
            records: Records(volume.path().to_owned()),
            _volume: volume,
            scope: Scope {
                community: Uuid::from_u128(1),
                destination: Uuid::from_u128(2),
                owner_key: rows[0]["author"].as_str().unwrap().into(),
                gateway: "e".repeat(64),
                channel: body["channel"].as_str().unwrap().parse().unwrap(),
                root: rows[0]["root"].as_str().unwrap().into(),
                owner: "operator".into(),
                target: "demo".into(),
                repository: "example/demo".into(),
            },
            rows,
            fault,
            dispatch_checks: AtomicUsize::new(0),
            channel_checks: AtomicUsize::new(0),
        };
        for i in 0..fixture.rows.len() {
            publish_original(
                &fixture.records.0,
                &fixture.scope,
                fixture.id(i),
                Uuid::from_u128(10 + i as u128),
            );
        }
        fixture
    }
    fn host(&self) -> Hosted<'_> {
        Hosted {
            originals: Some(&self.records),
            scope: &self.scope,
            runner: self,
            grants: self,
        }
    }
    fn id(&self, index: usize) -> &str {
        self.rows[index]["id"].as_str().unwrap()
    }
}

#[async_trait]
impl Grants for Fixture {
    async fn current(&self, r: &Request) -> Option<Permit> {
        let original = self.records.find(&r.scope, &r.handoff_id).await?;
        if original.delivery_id != r.delivery_id || original.scope != r.scope {
            return None;
        }
        let mut request = r.clone();
        match &r.permission {
            Permission::Dispatch => {
                self.dispatch_checks.fetch_add(1, Ordering::SeqCst);
                if self.fault == Fault::NoDispatch {
                    return None;
                }
            }
            Permission::Lookup if self.fault == Fault::NoLookup => return None,
            Permission::ReadRun(_) if self.fault == Fault::NoRead => return None,
            Permission::ReadRun(_) if self.fault == Fault::WrongRun => {
                request.permission = Permission::ReadRun(Uuid::new_v4().to_string())
            }
            _ => {}
        }
        if self.fault == Fault::Scope {
            request.scope.root = "a".repeat(64);
        }
        let ttl = if self.fault == Fault::Expired { -1 } else { 30 };
        Some(Permit {
            request,
            expires: OffsetDateTime::now_utc()
                + if self.fault == Fault::Brief {
                    time::Duration::milliseconds(100)
                } else {
                    time::Duration::seconds(ttl)
                },
        })
    }
}

#[async_trait]
impl CommandRunner for Fixture {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        assert_eq!(spec.args[..3], ["--format", "json", "paseo"]);
        let stdout = match spec.args[3].as_str() {
            "order-up" => {
                let mut req: Value = serde_json::from_str(
                    spec.args
                        .last()
                        .unwrap()
                        .strip_prefix("--request=")
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(req["scope"]["channel"], json!(self.scope.channel));
                if matches!(req["action"].as_str(), Some("original" | "dispatch")) {
                    assert!(self.fault == Fault::None);
                    assert_eq!(req["handoff_id"], self.id(0));
                    let original = self.records.find(&self.scope, self.id(0)).await.unwrap();
                    let result = json!({
                        "delivery_id":original.delivery_id,
                        "expires":OffsetDateTime::now_utc().unix_timestamp() + 30
                    });
                    return Ok(CommandOutput {
                        status_code: Some(0),
                        stdout: serde_json::to_vec(&json!({
                            "request": req, "caller": self.scope.gateway, "result": result,
                        }))
                        .unwrap(),
                        stderr: vec![],
                    });
                }
                assert_eq!(req["action"], "channel");
                let index = self.channel_checks.fetch_add(1, Ordering::SeqCst);
                if self.fault == Fault::Nonce {
                    req["nonce"] = json!(Uuid::nil());
                }
                let allowed = self.fault != Fault::Channel
                    && !(self.fault == Fault::Withdraw && index > 0)
                    && !(self.fault == Fault::Lost && index > 1);
                let gateway = if self.fault == Fault::Gateway {
                    "wrong"
                } else {
                    &self.scope.gateway
                };
                serde_json::to_vec(
                    &json!({"request":req,"caller":gateway,"result":{"allowed":allowed}}),
                )
                .unwrap()
            }
            "speakers" => {
                let id = spec.args.last().unwrap().strip_prefix("--event=").unwrap();
                if self.fault == Fault::Missing {
                    b"[]".to_vec()
                } else {
                    serde_json::to_vec(
                        &self
                            .rows
                            .iter()
                            .filter(|r| r["id"] == id)
                            .collect::<Vec<_>>(),
                    )
                    .unwrap()
                }
            }
            _ => panic!("unexpected command"),
        };
        Ok(CommandOutput {
            status_code: Some(0),
            stdout,
            stderr: vec![],
        })
    }
    async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
        unreachable!()
    }
}

#[tokio::test]
async fn hosted_refuses_unproven_or_passive_delivery() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let intake = h.controller.buzz_intake();
    let f = Fixture::new(Fault::None);
    let id = f.id(0);
    assert!(intake.hosted(None, Delivery::Original, id).await.is_none());
    for delivery in [
        Delivery::Import,
        Delivery::Attach,
        Delivery::Replay,
        Delivery::ReplyLost,
        Delivery::Reconnect,
    ] {
        assert!(intake.hosted(Some(&f.host()), delivery, id).await.is_none());
    }
    assert_eq!(f.dispatch_checks.load(Ordering::SeqCst), 0);
    for fault in [
        Fault::Channel,
        Fault::Gateway,
        Fault::Nonce,
        Fault::Expired,
        Fault::Scope,
        Fault::NoDispatch,
        Fault::Withdraw,
        Fault::Missing,
    ] {
        let bad = Fixture::new(fault);
        assert!(intake
            .hosted(Some(&bad.host()), Delivery::Original, id)
            .await
            .is_none());
    }
    for other in [f.id(2), f.id(3)] {
        assert!(intake
            .hosted(Some(&f.host()), Delivery::Original, other)
            .await
            .is_none());
    }
    assert_eq!(count(&h.db).await, 0);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn hosted_converges_and_reconciles_without_resending() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let f = Arc::new(Fixture::new(Fault::None));
    let id = f.id(0);
    let mut jobs = tokio::task::JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    for _ in 0..8 {
        let f = f.clone();
        let controller = h.controller.clone();
        let barrier = barrier.clone();
        jobs.spawn(async move {
            barrier.wait().await;
            controller
                .buzz_intake()
                .hosted(Some(&f.host()), Delivery::Original, f.id(0))
                .await
                .unwrap()
        });
    }
    let mut runs = BTreeSet::new();
    while let Some(job) = jobs.join_next().await {
        runs.insert(job.unwrap());
    }
    assert_eq!(runs.len(), 1);
    let run = runs.pop_first().unwrap();
    assert_eq!(count(&h.db).await, 1);
    assert_eq!(events(&h.db, std::slice::from_ref(&run)).await.len(), 1);
    let intake = h.controller.buzz_intake();
    for fault in [
        Fault::Channel,
        Fault::NoLookup,
        Fault::NoRead,
        Fault::WrongRun,
        Fault::Lost,
        Fault::Withdraw,
        Fault::Missing,
    ] {
        let denied = Fixture::new(fault);
        assert!(intake
            .hosted(Some(&denied.host()), Delivery::Reconnect, id)
            .await
            .is_none());
    }
    // Lose a second original's response at the post-commit read check.
    let lost = Fixture::new(Fault::Lost);
    assert!(intake
        .hosted(Some(&lost.host()), Delivery::Original, f.id(1))
        .await
        .is_none());
    assert_eq!(count(&h.db).await, 2);
    let reader = Fixture::new(Fault::NoDispatch);
    let other = intake
        .hosted(Some(&reader.host()), Delivery::ReplyLost, f.id(1))
        .await
        .unwrap();
    assert_ne!(other, run);
    for _ in 0..2 {
        assert_eq!(
            intake
                .hosted(Some(&reader.host()), Delivery::Reconnect, f.id(1))
                .await
                .as_ref(),
            Some(&other)
        );
    }
    h.db.record_run_event(RecordRunEventRequest {
        run_id: run.clone(),
        stage: "failed".into(),
        summary: "synthetic".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    h.controller
        .handle_rpc(json!({"action":"retry","run_id":run}))
        .await
        .unwrap();
    assert_eq!(
        intake
            .hosted(Some(&reader.host()), Delivery::Reconnect, id)
            .await
            .as_ref(),
        Some(&run)
    );
    let row = h.db.read_handle().run_by_id(&run).await.unwrap().unwrap();
    assert_eq!((row.id, row.attempt, row.stage), (run, 2, "queued".into()));
    assert_eq!(reader.dispatch_checks.load(Ordering::SeqCst), 0);
    assert_eq!(count(&h.db).await, 2);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn hosted_authority_expires_while_queued() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let f = Arc::new(Fixture::new(Fault::Brief));
    let (held, release) = h.db.mutations().hold();
    held.await.unwrap();
    let c = h.controller.clone();
    let task = f.clone();
    let attempt = tokio::spawn(async move {
        c.buzz_intake()
            .hosted(Some(&task.host()), Delivery::Original, task.id(0))
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.channel_checks.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    release.send(()).unwrap();
    assert!(attempt.await.unwrap().is_none());
    assert_eq!(count(&h.db).await, 0);
    close_writer(h.writer).await;
}

// Local policy fixture only. A current scoped grant is independent of the
// delivery record. Reading or importing an event creates neither.
struct LocalPolicy {
    dir: std::path::PathBuf,
    dispatch_checks: AtomicUsize,
}

#[async_trait]
impl Grants for LocalPolicy {
    async fn current(&self, r: &Request) -> Option<Permit> {
        let name = match &r.permission {
            Permission::Dispatch => {
                self.dispatch_checks.fetch_add(1, Ordering::SeqCst);
                "dispatch".to_owned()
            }
            Permission::Lookup => "lookup".to_owned(),
            Permission::ReadRun(run) => format!("read-{}", Uuid::parse_str(run).ok()?),
        };
        let entry: Original =
            serde_json::from_slice(&std::fs::read(self.dir.join(name)).ok()?).ok()?;
        if entry.scope != r.scope
            || entry.handoff_id != r.handoff_id
            || entry.delivery_id != r.delivery_id
        {
            return None;
        }
        Some(Permit {
            request: r.clone(),
            expires: OffsetDateTime::now_utc() + time::Duration::seconds(30),
        })
    }
}

#[tokio::test]
async fn durable_original_is_required_across_reply_loss_and_restart() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let f = Arc::new(Fixture::new(Fault::None));
    let id = f.id(0);
    let intake = h.controller.buzz_intake();
    let empty = TempDir::new().unwrap();
    let records = Records(empty.path().to_owned());
    let mut host = f.host();
    host.originals = None;
    assert_eq!(
        intake.hosted(Some(&host), Delivery::Original, id).await,
        None
    );
    host.originals = Some(&records);
    for delivery in [
        Delivery::Import,
        Delivery::Attach,
        Delivery::Replay,
        Delivery::ReplyLost,
        Delivery::Original,
    ] {
        assert_eq!(intake.hosted(Some(&host), delivery, id).await, None);
    }
    assert_eq!(std::fs::read_dir(empty.path()).unwrap().count(), 0);
    let mut wrong = f.scope.clone();
    wrong.destination = Uuid::new_v4();
    publish_original(empty.path(), &wrong, id, Uuid::from_u128(10));
    assert_eq!(
        intake.hosted(Some(&host), Delivery::Original, id).await,
        None
    );
    assert_eq!(f.channel_checks.load(Ordering::SeqCst), 0);
    assert_eq!(count(&h.db).await, 0);

    let grants = TempDir::new().unwrap();
    let grant = |name: &str| {
        // Explicit synthetic operator action, outside delivery and controller.
        let file = std::fs::File::create_new(grants.path().join(name)).unwrap();
        serde_json::to_writer(
            &file,
            &Original {
                scope: f.scope.clone(),
                handoff_id: id.into(),
                delivery_id: Uuid::from_u128(10),
            },
        )
        .unwrap();
        file.sync_all().unwrap();
    };
    grant("lookup");
    let policy = Arc::new(LocalPolicy {
        dir: grants.path().to_owned(),
        dispatch_checks: AtomicUsize::new(0),
    });
    let mut original = f.host();
    original.grants = policy.as_ref();
    assert_eq!(
        intake.hosted(Some(&original), Delivery::Original, id).await,
        None
    );
    assert_eq!(count(&h.db).await, 0);
    grant("dispatch");
    assert_eq!(
        intake
            .hosted(Some(&original), Delivery::Original, f.id(1))
            .await,
        None
    );
    assert_eq!(count(&h.db).await, 0);
    let mut deliveries = tokio::task::JoinSet::new();
    let gate = Arc::new(tokio::sync::Barrier::new(8));
    for _ in 0..8 {
        let controller = h.controller.clone();
        let f = f.clone();
        let gate = gate.clone();
        let policy = policy.clone();
        deliveries.spawn(async move {
            gate.wait().await;
            let mut host = f.host();
            host.grants = policy.as_ref();
            // Drop every response before the caller sees it.
            let _ = controller
                .buzz_intake()
                .hosted(Some(&host), Delivery::Original, f.id(0))
                .await;
        });
    }
    while let Some(result) = deliveries.join_next().await {
        result.unwrap();
    }
    // Two denied originals also reach dispatch independently of lookup.
    assert_eq!(policy.dispatch_checks.load(Ordering::SeqCst), 10);
    std::fs::remove_file(grants.path().join("dispatch")).unwrap();
    assert_eq!(count(&h.db).await, 1);
    let path = h.db_path;
    let config = h.controller.config().clone();
    close_writer(h.writer).await;
    drop(h.controller);
    drop(h.db);
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let intake = BuzzIntake::new(&config, &db);
    let reopened = Records(f.records.0.clone());
    let reader = Fixture::new(Fault::NoDispatch);
    let mut host = reader.host();
    host.originals = Some(&reopened);
    let reader_policy = LocalPolicy {
        dir: grants.path().to_owned(),
        dispatch_checks: AtomicUsize::new(0),
    };
    host.grants = &reader_policy;
    assert_eq!(
        intake.hosted(Some(&host), Delivery::ReplyLost, id).await,
        None
    );
    let expected = {
        let mut conn = db.readers().acquire().await.unwrap();
        OrderUpReadStore.all_runs(&mut conn).await.unwrap()[0]
            .id
            .clone()
    };
    grant(&format!("read-{expected}"));
    let run = intake
        .hosted(Some(&host), Delivery::ReplyLost, id)
        .await
        .unwrap();
    assert_eq!(
        intake.hosted(Some(&host), Delivery::Reconnect, id).await,
        Some(run.clone())
    );
    assert_eq!(reader_policy.dispatch_checks.load(Ordering::SeqCst), 0);
    assert_eq!(run, expected);
    assert_eq!(
        intake.hosted(Some(&host), Delivery::Original, id).await,
        None
    );
    std::fs::remove_file(grants.path().join("lookup")).unwrap();
    assert_eq!(
        intake.hosted(Some(&host), Delivery::Reconnect, id).await,
        None
    );
    for delivery in [Delivery::Import, Delivery::Attach, Delivery::Replay] {
        assert_eq!(intake.hosted(Some(&host), delivery, f.id(1)).await, None);
    }
    for fault in [
        Fault::NoLookup,
        Fault::NoRead,
        Fault::Channel,
        Fault::Expired,
    ] {
        let denied = Fixture::new(fault);
        assert_eq!(
            intake
                .hosted(Some(&denied.host()), Delivery::Reconnect, id)
                .await,
            None
        );
    }
    // Even a newly authorized record for the same signed event cannot adopt a run.
    let replaced = Fixture::new(Fault::None);
    std::fs::remove_file(replaced.records.0.join(id)).unwrap();
    publish_original(&replaced.records.0, &replaced.scope, id, Uuid::new_v4());
    for delivery in [Delivery::Reconnect, Delivery::Original] {
        assert_eq!(
            intake.hosted(Some(&replaced.host()), delivery, id).await,
            None
        );
    }
    assert_eq!(count(&db).await, 1);
    assert_eq!(
        events(&db, std::slice::from_ref(&run)).await,
        vec![(1, run, 1, "queued".into())]
    );
    close_writer(writer).await;
}

struct TestCli;
#[async_trait]
impl CommandRunner for TestCli {
    async fn run(&self, mut spec: CommandSpec) -> AdapterResult<CommandOutput> {
        if spec.program == order_up_adapters::buzz::DEFAULT_BUZZ_CLI {
            spec.program = std::env::var("TEST_BUZZ_BIN").unwrap();
        } else {
            spec = spec.without_env("BUZZ_PRIVATE_KEY");
        }
        TokioCommandRunner::new().run(spec).await
    }
    async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
        unreachable!()
    }
}

fn barrier(action: &str) {
    println!("{action}");
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "continue");
}

#[tokio::test]
#[ignore = "launched in isolation by Buzz paired_order_up"]
async fn paired_controller() {
    assert!(std::env::var("BUZZ_RELAY_URL")
        .unwrap()
        .starts_with("http://127.0.0.1:"));
    let request: Value = serde_json::from_str(&std::env::var("TEST_INTENT").unwrap()).unwrap();
    let id = request["handoff_id"].as_str().unwrap();
    let root = request["root"].as_str().unwrap();
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    for delivery in [
        Delivery::Import,
        Delivery::Attach,
        Delivery::Replay,
        Delivery::Reconnect,
    ] {
        assert!(h
            .controller
            .buzz_intake()
            .relay_delivery(&TestCli, delivery, root, id)
            .await
            .is_none());
    }
    assert_eq!(count(&h.db).await, 0);
    let mut tasks = tokio::task::JoinSet::new();
    let sync = Arc::new(tokio::sync::Barrier::new(8));
    for _ in 0..8 {
        let controller = h.controller.clone();
        let sync = sync.clone();
        tasks.spawn(async move {
            sync.wait().await;
            controller.buzz_intake().receive_one(&TestCli).await
        });
    }
    let mut delivered = 0;
    while let Some(result) = tasks.join_next().await {
        delivered += usize::from(result.unwrap().is_some());
    }
    assert_eq!(delivered, 1);
    assert!(h
        .controller
        .buzz_intake()
        .receive_one(&TestCli)
        .await
        .is_none());
    assert_eq!(count(&h.db).await, 1);
    let mut ctx = h.controller.pipeline_context();
    ctx.runner = Arc::new(TestCli);
    let path = h.db_path;
    close_writer(h.writer).await;
    drop(h.controller);
    drop(h.db);
    ctx.db.readers().close().await;
    // A fresh process has no controller memory or response cache.
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "cold_lookup_only"])
        .env("TEST_COLD_DB", &path)
        .env(
            "TEST_COLD_CONFIG",
            serde_json::to_string(&ctx.config).unwrap(),
        )
        .output()
        .unwrap();
    assert!(child.status.success() && String::from_utf8_lossy(&child.stdout).contains("1 passed"));
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    ctx.db = Arc::new(db);
    let run = {
        let mut conn = ctx.db.readers().acquire().await.unwrap();
        OrderUpReadStore
            .all_runs(&mut conn)
            .await
            .unwrap()
            .remove(0)
    };
    let intake = BuzzIntake::new(&ctx.config, &ctx.db);
    assert!(ctx.buzz_execution_allowed(&run).await.unwrap());
    let positive = std::env::var("TEST_POSITIVE").unwrap() == "1";
    if positive {
        ctx.step_run(&run, CancellationToken::new()).await.unwrap();
        assert_eq!(h.paseo.launched.lock().unwrap().len(), 1);
        assert_eq!(
            ctx.db
                .read_handle()
                .run_by_id(&run.id)
                .await
                .unwrap()
                .unwrap()
                .stage,
            "coding"
        );
    }
    barrier("revoke_dispatch");
    assert!(!ctx.buzz_execution_allowed(&run).await.unwrap());
    for delivery in [Delivery::ReplyLost, Delivery::Reconnect] {
        assert_eq!(
            intake.relay_delivery(&TestCli, delivery, root, id).await,
            Some(run.id.clone())
        );
    }
    assert!(intake
        .relay_delivery(&TestCli, Delivery::Original, root, id)
        .await
        .is_none());
    if !positive {
        ctx.step_run(&run, CancellationToken::new()).await.unwrap();
        assert!(h.paseo.launched.lock().unwrap().is_empty());
        assert_eq!(
            events(&ctx.db, std::slice::from_ref(&run.id)).await,
            vec![(1, run.id.clone(), 1, "queued".into())]
        );
    }
    assert!(intake.receive_one(&TestCli).await.is_none());
    barrier("revoke_read");
    assert!(intake
        .relay_delivery(&TestCli, Delivery::Reconnect, root, id)
        .await
        .is_none());
    assert_eq!(count(&ctx.db).await, 1);
    close_writer(writer).await;
}

#[tokio::test]
#[ignore = "spawned by paired_controller with disposable state"]
async fn cold_lookup_only() {
    let request: Value = serde_json::from_str(&std::env::var("TEST_INTENT").unwrap()).unwrap();
    let config: ControllerConfig =
        serde_json::from_str(&std::env::var("TEST_COLD_CONFIG").unwrap()).unwrap();
    let path = PathBuf::from(std::env::var_os("TEST_COLD_DB").unwrap());
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let run = BuzzIntake::new(&config, &db)
        .relay_delivery(
            &TestCli,
            Delivery::ReplyLost,
            request["root"].as_str().unwrap(),
            request["handoff_id"].as_str().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        events(&db, std::slice::from_ref(&run)).await,
        vec![(1, run, 1, "queued".into())]
    );
    close_writer(writer).await;
}

#[tokio::test]
async fn dispatch_does_not_imply_result_access() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let f = Fixture::new(Fault::NoLookup);
    let intake = h.controller.buzz_intake();
    assert!(intake
        .hosted(Some(&f.host()), Delivery::Original, f.id(0))
        .await
        .is_none());
    assert_eq!(count(&h.db).await, 1);
    let run = {
        let mut conn = h.db.readers().acquire().await.unwrap();
        OrderUpReadStore
            .all_runs(&mut conn)
            .await
            .unwrap()
            .remove(0)
    };
    h.controller
        .pipeline_context()
        .step_run(&run, CancellationToken::new())
        .await
        .unwrap();
    assert!(h.paseo.launched.lock().unwrap().is_empty());
    assert_eq!(
        events(&h.db, std::slice::from_ref(&run.id)).await,
        vec![(1, run.id, 1, "queued".into())]
    );
    close_writer(h.writer).await;
}

#[path = "build_controls.rs"]
mod build_controls;

#[tokio::test]
async fn lific_claim_is_shared_across_threads_and_returns_only_to_owner_scope() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    std::fs::write(
        h.controller.config().projects_file.as_ref().unwrap(),
        r#"version = 2
[targets.ghost-kitchen]
name = "Ghost Kitchen"
project = "BUZZ"
repository = "voltagecloud/ghost-kitchen"
branch = "main"
status_context = "order-up/verification"
deployment = "Draft PR only."
"#,
    )
    .unwrap();
    let channel = "11111111-1111-4111-8111-111111111111";
    let work = format!("## Acceptance criteria\n\nExplain why a lost receipt must reuse the same request.\n\nBuzz thread: buzz://message?channel={channel}&id={}", "b".repeat(64));
    let intake = h.controller.buzz_intake();
    let a = LificApproval {
        origin: "https://lific.example.test".into(),
        project: 1,
        issue: 1,
        seq: 2,
        title: "Document backlog retries".into(),
        work,
        project_key: "BUZZ".into(),
        branch: "main".into(),
    };
    let make = |letter: &str| {
        let mut f = Fixture::new(Fault::None);
        f.scope.root = letter.repeat(64);
        f.scope.target = "ghost-kitchen".into();
        f.scope.repository = "voltagecloud/ghost-kitchen".into();
        f.scope.channel = channel.parse().unwrap();
        f.scope.owner_key = "a".repeat(64);
        f.rows[0]["author"] = json!(f.scope.owner_key);
        let id = if letter == "a" { "1" } else { "2" }.repeat(64);
        publish_original(&f.records.0, &f.scope, &id, Uuid::new_v4());
        f.rows[0]["id"] = json!(id);
        f.rows[0]["root"] = json!(f.scope.root);
        f.rows[0]["content"] = json!(
            json!({"operation":"order-up.enqueue.lific.v1","channel":f.scope.channel,
            "root":f.scope.root,"owner":"operator","repository":f.scope.repository,"target":f.scope.target,
            "title":a.title,"instructions":format!("Lific issue: {} 1 1 2\n{}",a.origin,a.work)})
            .to_string()
        );
        f
    };
    let mut x = make("b");
    let mut y = make("a");
    assert_eq!(
        serde_json::from_str::<Value>(x.rows[0]["content"].as_str().unwrap()).unwrap(),
        serde_json::from_str::<Value>(include_str!("lific_task.json")).unwrap()
    );
    assert!(intake
        .hosted(Some(&x.host()), Delivery::Original, x.id(0))
        .await
        .is_none());
    assert!(intake
        .lific(&x.host(), Delivery::Import, x.id(0), &a)
        .await
        .is_none());
    struct ChangedRegistry<'a>(&'a Fixture, &'a std::path::Path);
    #[async_trait]
    impl Grants for ChangedRegistry<'_> {
        async fn current(&self, request: &Request) -> Option<Permit> {
            if request.permission == Permission::Dispatch {
                let original = std::fs::read_to_string(self.1).unwrap();
                std::fs::write(self.1, original.replace("main", "other")).unwrap();
            }
            self.0.current(request).await
        }
    }
    {
        let path = h.controller.config().projects_file.as_ref().unwrap();
        let original = std::fs::read(path).unwrap();
        let mut host = x.host();
        let changed = ChangedRegistry(&x, path);
        host.grants = &changed;
        assert!(intake
            .lific(&host, Delivery::Original, x.id(0), &a)
            .await
            .is_none());
        assert_eq!(count(&h.db).await, 0);
        std::fs::write(path, original).unwrap();
    }
    x.fault = Fault::NoDispatch;
    assert!(intake
        .lific(&x.host(), Delivery::Original, x.id(0), &a)
        .await
        .is_none());
    x.fault = Fault::None;
    assert_eq!(count(&h.db).await, 0);
    let hx = x.host();
    let hy = y.host();
    let (first, second) = tokio::join!(
        intake.lific(&hx, Delivery::Original, x.id(0), &a),
        intake.lific(&hy, Delivery::Original, y.id(0), &a)
    );
    assert_ne!(first.is_some(), second.is_some());
    let (winner, loser) = if first.is_some() {
        (&mut x, &y)
    } else {
        (&mut y, &x)
    };
    let result = first.or(second).unwrap();
    assert_eq!(result["root"], winner.scope.root);
    assert_eq!(result["stage"], "queued");
    for mode in [Delivery::ReplyLost, Delivery::Original, Delivery::Reconnect] {
        assert_eq!(
            intake.lific(&winner.host(), mode, winner.id(0), &a).await,
            Some(result.clone())
        );
        assert!(intake
            .lific(&loser.host(), mode, loser.id(0), &a)
            .await
            .is_none());
    }
    // Simulate publication by the existing pipeline, including a stale head.
    let pr = "https://github.com/voltagecloud/ghost-kitchen/pull/999999";
    let run_id = result["run"].as_str().unwrap().to_owned();
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run_id.clone(),
        stage: Some("pr_open".into()),
        head: Some("f".repeat(40)),
        published_head: Some("e".repeat(40)),
        pr_url: Some(pr.replace("voltagecloud", "VoltageCloud")),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(intake
        .lific(&winner.host(), Delivery::Reconnect, winner.id(0), &a)
        .await
        .is_none());
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run_id.clone(),
        published_head: Some("f".repeat(40)),
        ..Default::default()
    })
    .await
    .unwrap();
    let published = intake
        .lific(&winner.host(), Delivery::Reconnect, winner.id(0), &a)
        .await
        .unwrap();
    assert_eq!(published["pr"], pr);
    assert_eq!(published["head"], "f".repeat(40));
    assert_eq!(published["run"], result["run"]);
    assert_eq!(published["root"], winner.scope.root);
    // Matching heads alone must not expose malformed or cross-repository evidence.
    for url in [
        pr.replace("voltagecloud", "another-owner"),
        pr.replace("ghost-kitchen", "another-repo"),
        pr.replace("/pull/", "/pulls/"),
        pr.replace("999999", "18446744073709551616"),
        format!("{pr}?view=files"),
    ] {
        h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: run_id.clone(),
            pr_url: Some(url.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
        assert!(
            intake
                .lific(&winner.host(), Delivery::Reconnect, winner.id(0), &a)
                .await
                .is_none(),
            "unexpected evidence for {url}"
        );
    }
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id,
        pr_url: Some("https://github.com/VoltageCloud/Ghost-Kitchen/pull/999999/".into()),
        head: Some("F".repeat(40)),
        published_head: Some("F".repeat(40)),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        intake
            .lific(&winner.host(), Delivery::Reconnect, winner.id(0), &a)
            .await,
        Some(published.clone())
    );
    assert!(intake
        .lific(&loser.host(), Delivery::Reconnect, loser.id(0), &a)
        .await
        .is_none());
    println!("Synthetic return {published}");
    struct ExpiringLookup<'a>(&'a Fixture, AtomicUsize);
    #[async_trait]
    impl Grants for ExpiringLookup<'_> {
        async fn current(&self, request: &Request) -> Option<Permit> {
            let mut grant = self.0.current(request).await?;
            match request.permission {
                Permission::Lookup if self.1.load(Ordering::SeqCst) == 1 => {
                    grant.expires = OffsetDateTime::now_utc() + time::Duration::milliseconds(50);
                }
                Permission::ReadRun(_) if self.1.fetch_add(1, Ordering::SeqCst) == 1 => {
                    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
                }
                _ => {}
            }
            Some(grant)
        }
    }
    {
        let grants = ExpiringLookup(winner, AtomicUsize::new(0));
        let mut host = winner.host();
        host.grants = &grants;
        assert!(intake
            .lific(&host, Delivery::Reconnect, winner.id(0), &a)
            .await
            .is_none());
        assert_eq!(grants.1.load(Ordering::SeqCst), 2);
    }
    winner.fault = Fault::NoRead;
    assert!(intake
        .lific(&winner.host(), Delivery::Reconnect, winner.id(0), &a)
        .await
        .is_none());
    assert_eq!(count(&h.db).await, 1);
}
