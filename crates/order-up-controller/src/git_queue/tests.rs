use super::*;
use crate::{config::ControllerConfig, worktree_hygiene::WorktreeHygieneRuntime};
use async_trait::async_trait;
use order_up_adapters::{
    command::{CommandOutput, TokioCommandRunner},
    git::GitOps,
    github::GhCliClient,
    verifier::{VerificationOutcome, Verifier, VerifierLimits, VerifierPhase, VerifierRequest},
    AdapterResult,
};
use order_up_core::git_queue::GitEnqueue;
use order_up_core::land_queue::{LandQueueEntry, LandQueueState};
use order_up_db::{InsertRunRequest, OrderUpWriteDb, UpdateRunFieldsRequest};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    process::Command,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};
use tempfile::TempDir;

#[derive(Default)]
struct MockVerifier {
    calls: Mutex<Vec<(String, String)>>,
    fail: bool,
}

#[async_trait]
impl Verifier for MockVerifier {
    async fn probe(&self, _: &str) -> AdapterResult<Option<Value>> {
        Ok(None)
    }
    async fn run(
        &self,
        req: &VerifierRequest,
        _: &Path,
        _: VerifierLimits,
        _: CancellationToken,
    ) -> AdapterResult<VerificationOutcome> {
        assert_eq!(req.phase, VerifierPhase::Verification);
        assert_eq!(req.expected_stages, ["unit"]);
        self.calls.lock().unwrap().push((
            req.head.clone(),
            req.payload["base"].as_str().unwrap().to_owned(),
        ));
        if self.fail {
            return Ok(VerificationOutcome::StageFailed(serde_json::from_value(json!({
                "head":req.head,"phase":req.phase,"passed":false,"failed_stage":"unit","tail":"assertion failed"
            })).unwrap()));
        }
        Ok(VerificationOutcome::Passed(None))
    }
}

fn run(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=Alice",
            "-c",
            "user.email=alice@example.org",
            "-c",
            "gpg.format=ssh",
            "-c",
            &format!(
                "user.signingKey={}",
                repo.parent().unwrap().join("sign").display()
            ),
        ])
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

struct Fixture {
    deps: LandQueueDeps,
    verifier: Arc<MockVerifier>,
    cancel: CancellationToken,
    writer: tokio::task::JoinHandle<()>,
    bare: PathBuf,
    seed: PathBuf,
    base: String,
    head: String,
    _tmp: TempDir,
}

impl Fixture {
    async fn new(fail: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let seed = root.join("seed");
        let bare = root.join("remote.git");
        let key = root.join("sign");
        assert!(Command::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-f"])
            .arg(&key)
            .status()
            .unwrap()
            .success());
        std::fs::create_dir_all(&seed).unwrap();
        run(&seed, &["init", "-b", "main"]);
        std::fs::write(seed.join(".order-up.toml"),"version = 2\n[stages.unit]\nname = \"Unit\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\n").unwrap();
        run(&seed, &["add", "."]);
        run(&seed, &["commit", "-S", "-m", "initial"]);
        let base = run(&seed, &["rev-parse", "HEAD"]);
        run(&seed, &["clone", "--bare", ".", bare.to_str().unwrap()]);
        run(&seed, &["checkout", "-b", "topic"]);
        std::fs::write(seed.join("feature"), "ok").unwrap();
        run(&seed, &["add", "."]);
        run(&seed, &["commit", "-S", "-m", "feature"]);
        let head = run(&seed, &["rev-parse", "HEAD"]);
        let projects = root.join("projects.toml");
        std::fs::write(&projects,format!("version=2\n[targets.demo]\nname='Demo'\nproject='DEMO'\nrepository='example/demo'\nbranch='main'\ndeployment='none'\nmerge='review'\nland='fast-forward'\nworker='/mock-session'\nremote='{}'\n", bare.display())).unwrap();
        let config: ControllerConfig = serde_json::from_value(json!({
            "owner":"alice","state":root,"signing_key":key,"projects_file":projects
        }))
        .unwrap();
        let registry = config.load_registry();
        let profile = &registry.targets["demo"];
        let runner = Arc::new(TokioCommandRunner::new());
        for _ in 0..2 {
            publish_source(
                runner.as_ref(),
                profile,
                &seed,
                "topic",
                &head,
                RuntimeMode::Local,
            )
            .await
            .unwrap();
        }
        let (db, writer) = OrderUpWriteDb::open(&root.join("runs.sqlite3"), 32, None)
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let writer = tokio::spawn(async move {
            writer.run(token).await.unwrap();
        });
        let run_id = db
            .insert_run(InsertRunRequest {
                run_id: None,
                issue_id: 43,
                identifier: "DEMO-43".into(),
                title: "Demo".into(),
                instructions: String::new(),
                fingerprint: "fingerprint".into(),
                target_id: "demo".into(),
                profile_hash: profile.digest(),
                stage_id: "demo".into(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "ready".into(),
                initial_summary: String::new(),
            })
            .await
            .unwrap()
            .run_id;
        db.update_run_fields(UpdateRunFieldsRequest {
            run_id: run_id.clone(),
            head: Some(head.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
        let request = GitEnqueue {
            target: "demo".into(),
            target_ref: "main".into(),
            source_ref: "topic".into(),
            source_head: head.clone(),
            enqueued_by: "controller".into(),
            approval: None,
            review_receipt:
                json!({"run_id":run_id,"attempt":1,"head":head,"profile_hash":profile.digest()})
                    .to_string(),
        };
        let first = db.enqueue_git(request.clone()).await.unwrap();
        assert_eq!(first, db.enqueue_git(request).await.unwrap());
        let verifier = Arc::new(MockVerifier {
            fail,
            ..Default::default()
        });
        let deps = LandQueueDeps {
            config: Arc::new(config),
            db: Arc::new(db),
            github: Arc::new(GhCliClient::new(runner.clone()).with_binary("no-forge")),
            verifier: verifier.clone(),
            git: GitOps::new(runner.clone()).without_gh_credential_helper(),
            runner,
            inputs_dir: Arc::from(root.join("inputs")),
            enforce_signing: true,
            worktree_hygiene: Arc::new(WorktreeHygieneRuntime::new()),
            attempt_ceiling: Default::default(),
            external_feedback_evaluator: None,
        };
        Self {
            deps,
            verifier,
            cancel,
            writer,
            bare,
            seed,
            base,
            head,
            _tmp: dir,
        }
    }

    async fn advance(&self, wanted: State) -> GitQueueEntry {
        // Every transition reconstructs the controller from the recorded state.
        tick(&self.deps.clone(), CancellationToken::new())
            .await
            .unwrap();
        let entries = self.deps.db.git_queue().await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].state, wanted, "{:?}", entries[0]);
        entries[0].clone()
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.writer.await.unwrap();
    }

    fn move_branch(&self, name: &str, path: &str) -> String {
        run(&self.seed, &["checkout", name]);
        std::fs::write(self.seed.join(path), "changed").unwrap();
        run(&self.seed, &["add", "."]);
        run(&self.seed, &["commit", "-S", "-m", "another change"]);
        run(&self.seed, &["push", self.bare.to_str().unwrap(), name]);
        run(&self.seed, &["rev-parse", name])
    }
}

#[tokio::test]
async fn moving_base_rebuilds_then_lands_only_the_verified_signed_squash() {
    let f = Fixture::new(false).await;
    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    let first = f.advance(State::Landing).await;
    let moved = f.move_branch("main", "other");
    assert_eq!(f.advance(State::Building).await.rebuilds, 1);
    f.advance(State::Verifying).await;
    let last = f.advance(State::Landing).await;
    assert_ne!(first.candidate, last.candidate);
    assert!(!f.deps.db.dequeue_git(last.id).await.unwrap());
    f.advance(State::Merged).await;
    let landed = run(&f.bare, &["rev-parse", "main"]);
    assert_eq!(landed, last.candidate.unwrap());
    assert_eq!(run(&f.bare, &["show", "--format=%P", "-s", "main"]), moved);
    assert_eq!(run(&f.bare, &["rev-parse", "topic"]), f.head);
    let commit = run(&f.bare, &["cat-file", "commit", "main"]);
    assert!(commit.contains("gpgsig -----BEGIN SSH SIGNATURE-----"));
    assert!(commit.contains("Co-authored-by: Alice <alice@example.org>"));
    assert!(
        commit.lines().any(|l| l == "Verified-by: verification"),
        "landed signed squash commit must carry a Verified-by trailer:\n{commit}"
    );
    assert_eq!(
        *f.verifier.calls.lock().unwrap(),
        [(first.candidate.unwrap(), f.base.clone()), (landed, moved)]
    );
    f.stop().await;
}

#[tokio::test]
async fn reservation_before_verification_and_hold_before_push_preserve_intent() {
    let mut f = Fixture::new(false).await;
    f.advance(State::Building).await;
    let verifying = f.advance(State::Verifying).await;

    // The outer controller already admitted the tick. A missing configured
    // helper must still close admission when this target's turn arrives.
    let missing_helper = f.deps.config.state.join("missing-builder-slot");
    Arc::make_mut(&mut f.deps.config).builder_slot_helper = Some(missing_helper);
    assert_eq!(f.advance(State::Verifying).await, verifying);
    assert!(f.verifier.calls.lock().unwrap().is_empty());

    Arc::make_mut(&mut f.deps.config).builder_slot_helper = None;
    let landing = f.advance(State::Landing).await;
    f.deps
        .db
        .set_setting("execution_hold".into(), json!({"enabled":true}))
        .await
        .unwrap();
    assert_eq!(f.advance(State::Landing).await, landing);
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);

    f.deps
        .db
        .set_setting("execution_hold".into(), json!({"enabled":false}))
        .await
        .unwrap();
    assert_eq!(f.advance(State::Merged).await.candidate, landing.candidate);
    assert_eq!(f.verifier.calls.lock().unwrap().len(), 1);
    f.stop().await;
}

#[tokio::test]
async fn landing_recovers_when_push_succeeded_before_sqlite_ack() {
    let f = Fixture::new(false).await;
    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    let entry = f.advance(State::Landing).await;
    let repo = f
        .deps
        .config
        .state
        .join("git-queue")
        .join(entry.id.to_string());
    run(
        &repo,
        &["push", f.bare.to_str().unwrap(), "HEAD:refs/heads/main"],
    );
    f.advance(State::Merged).await;
    f.advance(State::Merged).await;
    let runs = f.deps.db.read_handle().all_runs().await.unwrap();
    assert_eq!(runs[0].stage, "merged");
    assert_eq!(runs[0].head, entry.candidate);
    assert_eq!(f.verifier.calls.lock().unwrap().len(), 1);
    f.stop().await;
}

#[derive(Default)]
struct DisconnectAfterPush {
    pushed: AtomicBool,
}

#[async_trait]
impl CommandRunner for DisconnectAfterPush {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        let is_push = spec.args.iter().any(|arg| arg == "push");
        let is_fetch = spec.args.iter().any(|arg| arg == "fetch");
        if is_push {
            assert!(!self.pushed.swap(true, Ordering::SeqCst));
            assert!(TokioCommandRunner::new().run(spec).await?.success());
        } else if !is_fetch || !self.pushed.load(Ordering::SeqCst) {
            return TokioCommandRunner::new().run(spec).await;
        }
        Ok(CommandOutput {
            status_code: Some(128),
            stdout: Vec::new(),
            stderr: b"connection lost".to_vec(),
        })
    }

    async fn run_tail(&self, spec: CommandSpec, tail_bytes: usize) -> AdapterResult<CommandOutput> {
        TokioCommandRunner::new().run_tail(spec, tail_bytes).await
    }
}

#[tokio::test]
async fn lost_push_response_and_failed_fetch_preserve_landing_across_ticks() {
    let mut f = Fixture::new(false).await;
    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    let entry = f.advance(State::Landing).await;
    let original = f.deps.runner.clone();
    f.deps.runner = Arc::new(DisconnectAfterPush::default());
    for _ in 0..2 {
        assert_eq!(f.advance(State::Landing).await, entry);
        assert_eq!(
            run(&f.bare, &["rev-parse", "main"]),
            entry.candidate.as_deref().unwrap()
        );
    }
    f.deps.runner = original;
    assert_eq!(f.advance(State::Merged).await.candidate, entry.candidate);
    assert_eq!(f.verifier.calls.lock().unwrap().len(), 1);
    f.stop().await;
}

#[tokio::test]
async fn revoking_the_last_target_prevents_resuming_a_verified_push() {
    let f = Fixture::new(false).await;
    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    f.advance(State::Landing).await;
    let mut registry = (*f.deps.config.load_registry()).clone();
    registry.targets.remove("demo");
    revoke_disabled(&f.deps, &registry).await.unwrap();
    // The next tick reads the original enabled policy from disk.
    f.advance(State::NeedsYou).await;
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
    f.stop().await;
}

struct RevokeDuringFetch(PathBuf);

#[async_trait]
impl CommandRunner for RevokeDuringFetch {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        if spec.args.iter().any(|arg| arg == "ls-remote") {
            std::fs::write(&self.0, "version=2\n[targets]\n").unwrap();
        }
        TokioCommandRunner::new().run(spec).await
    }

    async fn run_tail(&self, spec: CommandSpec, tail_bytes: usize) -> AdapterResult<CommandOutput> {
        TokioCommandRunner::new().run_tail(spec, tail_bytes).await
    }
}

#[tokio::test]
async fn disabling_target_during_final_fetch_prevents_push() {
    let mut f = Fixture::new(false).await;
    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    f.advance(State::Landing).await;
    f.deps.runner = Arc::new(RevokeDuringFetch(
        f.deps.config.projects_file.clone().unwrap(),
    ));
    let stopped = f.advance(State::NeedsYou).await;
    assert!(stopped.message.unwrap().contains("enrollment changed"));
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
    f.stop().await;
}

#[tokio::test]
async fn cancellation_suppresses_only_the_original_run_attempt() {
    let f = Fixture::new(false).await;
    let entry = f.advance(State::Building).await;
    assert!(f.deps.db.dequeue_git(entry.id).await.unwrap());
    let mut row = f
        .deps
        .db
        .read_handle()
        .all_runs()
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(f.deps.db.git_was_queued(&row, &f.head).await.unwrap());
    row.attempt += 1;
    assert!(!f.deps.db.git_was_queued(&row, &f.head).await.unwrap());
    row.attempt -= 1;
    row.id = "another-run".into();
    assert!(!f.deps.db.git_was_queued(&row, &f.head).await.unwrap());
    f.stop().await;
}

#[tokio::test]
async fn stale_source_ref_stops_landing() {
    let f = Fixture::new(false).await;
    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    f.advance(State::Landing).await;
    f.move_branch("topic", "more");
    f.advance(State::Stale).await;
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
    f.stop().await;
}

#[tokio::test]
async fn signing_conflicts_verification_and_cancellation_stop_before_push() {
    for failure in ["key", "conflict", "verify", "cancel"] {
        let mut f = Fixture::new(failure == "verify").await;
        let entry = f.advance(State::Building).await;
        match failure {
            "key" => {
                Arc::make_mut(&mut f.deps.config).signing_key = None;
                assert!(f
                    .advance(State::NeedsYou)
                    .await
                    .message
                    .unwrap()
                    .contains("signing key"));
            }
            "conflict" => {
                f.base = f.move_branch("main", "feature");
                assert!(f
                    .advance(State::NeedsYou)
                    .await
                    .message
                    .unwrap()
                    .contains("feature"));
            }
            "verify" => {
                f.advance(State::Verifying).await;
                assert!(f
                    .advance(State::Failed)
                    .await
                    .receipt
                    .unwrap()
                    .contains("unit"));
            }
            _ => {
                assert!(f.deps.db.dequeue_git(entry.id).await.unwrap());
                f.advance(State::Cancelled).await;
            }
        }
        assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
        f.stop().await;
    }
}

struct Session {
    key: PathBuf,
    verified: Mutex<Option<(String, String)>>,
    mismatch: bool,
    pushed: AtomicBool,
}

fn success(stdout: String) -> CommandOutput {
    CommandOutput {
        status_code: Some(0),
        stdout: stdout.into_bytes(),
        stderr: Vec::new(),
    }
}

#[async_trait]
impl CommandRunner for Session {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        if spec.program != "/mock-session" {
            assert!(!spec.args.iter().any(|arg| arg == "push" || arg == "-S"));
            return TokioCommandRunner::new().run(spec).await;
        }
        let args = &spec.args;
        match args[0].as_str() {
            "sign" => {
                let sign = CommandSpec::new(
                    "ssh-keygen",
                    vec![
                        "-Y".into(),
                        "sign".into(),
                        "-n".into(),
                        "git".into(),
                        "-f".into(),
                        self.key.to_string_lossy().into_owned(),
                    ],
                )
                .with_stdin(spec.stdin.unwrap());
                TokioCommandRunner::new().run(sign).await
            }
            "verify" => {
                assert_eq!(
                    run(
                        Path::new(&args[1]),
                        &["bundle", "list-heads", &args[5], "HEAD"]
                    ),
                    format!("{} HEAD", args[4])
                );
                *self.verified.lock().unwrap() = Some((args[4].clone(), args[5].clone()));
                Ok(success(args[4].clone()))
            }
            "push" => {
                assert!(!self.pushed.swap(true, Ordering::SeqCst));
                assert_eq!(
                    *self.verified.lock().unwrap(),
                    Some((args[4].clone(), args[5].clone()))
                );
                assert_eq!(&args[6..], ["refs/heads/main", "refs/heads/topic", "base"]);
                if !self.mismatch {
                    let checkout = tempfile::tempdir().unwrap();
                    run(checkout.path(), &["init", "--bare"]);
                    run(checkout.path(), &["fetch", &args[5], "HEAD"]);
                    run(
                        checkout.path(),
                        &["push", "--", &args[1], &format!("{}:{}", args[4], args[6])],
                    );
                }
                Ok(success(String::new()))
            }
            _ => panic!("Unexpected worker action"),
        }
    }

    async fn run_tail(&self, spec: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
        self.run(spec).await
    }
}

#[tokio::test]
async fn remote_session_signs_and_pushes_only_verified_sha_and_controller_checks_result() {
    for mismatch in [false, true] {
        let mut f = Fixture::new(false).await;
        let key = {
            let cfg = Arc::make_mut(&mut f.deps.config);
            let key = cfg.signing_key.take().unwrap();
            cfg.signing_key = Some(key.with_extension("pub"));
            cfg.runtime = RuntimeMode::Remote;
            key
        };
        let session = Arc::new(Session {
            key,
            mismatch,
            verified: Mutex::new(None),
            pushed: AtomicBool::new(false),
        });
        f.deps.runner = session.clone();
        f.deps.git = GitOps::new(session.clone()).without_gh_credential_helper();
        f.deps.verifier = Arc::new(order_up_adapters::verifier::RemoteCiVerifier::noop());
        f.advance(State::Building).await;
        f.advance(State::Verifying).await;
        let entry = f.advance(State::Landing).await;
        if mismatch {
            let stopped = f.advance(State::NeedsYou).await;
            assert!(stopped
                .message
                .unwrap()
                .contains("does not equal the verified SHA"));
            assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
        } else {
            f.advance(State::Merged).await;
            assert_eq!(
                run(&f.bare, &["rev-parse", "main"]),
                entry.candidate.unwrap()
            );
        }
        assert!(session.pushed.load(Ordering::SeqCst));
        f.stop().await;
    }
}

struct RacingRef {
    bare: PathBuf,
    reference: &'static str,
    after_signature: bool,
    other: String,
    rejected: AtomicBool,
}

#[async_trait]
impl CommandRunner for RacingRef {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        let Some(i) = spec.args.iter().position(|arg| arg == "push") else {
            let signed = spec.args.iter().any(|arg| arg == "verify-commit");
            let output = TokioCommandRunner::new().run(spec).await?;
            if signed && self.after_signature {
                run(&self.bare, &["update-ref", self.reference, &self.other]);
                self.rejected.store(true, Ordering::SeqCst);
            }
            return Ok(output);
        };
        assert!(
            !self.after_signature,
            "the final ref check should have stopped the push"
        );
        assert_eq!(spec.args[i + 1], "--");
        assert!(!spec.args[i + 3].starts_with('+'));
        if self.other.is_empty() {
            run(&self.bare, &["update-ref", "-d", self.reference]);
        } else {
            run(&self.bare, &["update-ref", self.reference, &self.other]);
        }
        let result = TokioCommandRunner::new().run(spec).await?;
        assert!(!result.success());
        self.rejected.store(true, Ordering::SeqCst);
        Ok(result)
    }

    async fn run_tail(&self, spec: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
        self.run(spec).await
    }
}

#[tokio::test]
async fn concurrent_target_push_is_rejected_and_reverified() {
    let mut f = Fixture::new(false).await;
    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    f.advance(State::Landing).await;
    run(&f.seed, &["checkout", "-b", "racer", "main"]);
    let moved = f.move_branch("racer", "race");
    let race = Arc::new(RacingRef {
        bare: f.bare.clone(),
        reference: "refs/heads/main",
        after_signature: false,
        other: moved.clone(),
        rejected: AtomicBool::new(false),
    });
    let original = std::mem::replace(&mut f.deps.runner, race.clone());
    f.advance(State::Building).await;
    assert!(race.rejected.load(Ordering::SeqCst));
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), moved);
    f.deps.runner = original;
    f.advance(State::Verifying).await;
    let verified = f.advance(State::Landing).await;
    f.advance(State::Merged).await;
    assert_eq!(verified.base.unwrap(), moved);
    assert_eq!(f.verifier.calls.lock().unwrap().len(), 2);
    f.stop().await;
}

#[tokio::test]
async fn final_ref_checks_reject_changed_sources_and_deleted_or_rewound_targets() {
    for (reference, after_signature, state) in [
        ("refs/heads/topic", true, State::Stale),
        ("refs/heads/topic", false, State::Stale),
        ("refs/heads/main", false, State::Building),
        ("refs/heads/main", false, State::NeedsYou),
    ] {
        let mut f = Fixture::new(false).await;
        let advanced = f.move_branch("main", "advance");
        f.advance(State::Building).await;
        f.advance(State::Verifying).await;
        f.advance(State::Landing).await;
        let race = Arc::new(RacingRef {
            bare: f.bare.clone(),
            reference,
            after_signature,
            other: if state == State::NeedsYou {
                String::new()
            } else {
                f.base.clone()
            },
            rejected: AtomicBool::new(false),
        });
        f.deps.runner = race.clone();
        f.advance(state).await;
        assert!(race.rejected.load(Ordering::SeqCst));
        let actual = run(
            &f.bare,
            &["for-each-ref", "--format=%(objectname)", "refs/heads/main"],
        );
        assert_eq!(
            actual,
            if state == State::Stale {
                &advanced
            } else {
                &race.other
            }
            .as_str()
        );
        f.stop().await;
    }
}

struct NoSignature;

#[async_trait]
impl CommandRunner for NoSignature {
    async fn run(&self, mut spec: CommandSpec) -> AdapterResult<CommandOutput> {
        assert!(!spec.args.iter().any(|a| a == "push"));
        if let Some(arg) = spec.args.iter_mut().find(|a| *a == "-S") {
            *arg = "--no-gpg-sign".into();
        }
        TokioCommandRunner::new().run(spec).await
    }

    async fn run_tail(&self, spec: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
        self.run(spec).await
    }
}

#[tokio::test]
async fn unsigned_candidate_stops_even_when_signing_command_claims_success() {
    let mut f = Fixture::new(false).await;
    f.deps.runner = Arc::new(NoSignature);
    f.advance(State::Building).await;
    let stopped = f.advance(State::NeedsYou).await;
    assert!(stopped.message.unwrap().contains("unsigned"));
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
    assert!(f.verifier.calls.lock().unwrap().is_empty());
    f.stop().await;
}

struct ReadOnlyForge {
    bare: PathBuf,
    pr: Mutex<Value>,
    raw_graphql_override: Mutex<Option<String>>,
    queued_prs: Mutex<std::collections::VecDeque<Value>>,
    status_writes: std::sync::atomic::AtomicUsize,
    feedback_reads: Mutex<Vec<String>>,
}

const FEEDBACK_ENDPOINTS: [&str; 3] = [
    "https://api.github.com/repos/example/demo/pulls/1/reviews?per_page=100",
    "https://api.github.com/repos/example/demo/pulls/1/comments?per_page=100",
    "https://api.github.com/repos/example/demo/issues/1/comments?per_page=100",
];

#[async_trait]
impl CommandRunner for ReadOnlyForge {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        if spec.args[..2] == ["api", "--include"] {
            let url = spec.args.last().unwrap();
            let body = if FEEDBACK_ENDPOINTS.contains(&url.as_str()) {
                assert_eq!(spec.args.len(), 6);
                assert_eq!(spec.args[2..5], ["--hostname", "github.com", "--"]);
                self.feedback_reads.lock().unwrap().push(url.clone());
                json!([])
            } else if url.ends_with("/check-runs?per_page=100") {
                json!({"total_count": 0, "check_runs": []})
            } else {
                assert!(url.ends_with("/status?per_page=100"));
                json!({"sha": run(&self.bare, &["rev-parse", "topic"]), "state":"pending", "total_count":0, "statuses":[]})
            };
            return Ok(success(format!("HTTP/2 200 OK\r\n\r\n{body}")));
        }
        if spec.args.first().map(String::as_str) == Some("api")
            && spec.args.get(1).is_some_and(|a| a.contains("/statuses/"))
        {
            self.status_writes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Ok(success("{}".to_owned()));
        }
        assert_eq!(&spec.args[..2], ["api", "graphql"]);
        assert!(spec
            .args
            .iter()
            .any(|arg| arg.contains("isCrossRepository")));
        if let Some(raw) = self.raw_graphql_override.lock().unwrap().clone() {
            let head = run(&self.bare, &["rev-parse", "topic"]);
            return Ok(success(raw.replace("__HEAD__", &head)));
        }
        let mut pr = self
            .queued_prs
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| self.pr.lock().unwrap().clone());
        pr["headRefOid"] = json!(run(&self.bare, &["rev-parse", "topic"]));
        Ok(success(
            json!({"data":{"repository":{"pullRequest":pr}}}).to_string(),
        ))
    }

    async fn run_tail(&self, spec: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
        self.run(spec).await
    }
}

async fn fast_forward_pr() -> (Fixture, i64, Arc<ReadOnlyForge>) {
    use order_up_db::{EnqueueLandOutcome, EnqueueLandRequest};

    let mut f = Fixture::new(false).await;
    std::fs::write(f.deps.config.projects_file.as_ref().unwrap(),
        "version=2\n[targets.demo]\nname='Demo'\nproject='DEMO'\nrepository='example/demo'\nbranch='main'\ndeployment='none'\nland='fast-forward'\n").unwrap();
    Arc::make_mut(&mut f.deps.config)
        .repositories
        .insert("demo".into(), f.bare.to_str().unwrap().into());
    let forge = Arc::new(ReadOnlyForge {
        bare: f.bare.clone(),
        feedback_reads: Mutex::new(Vec::new()),
        pr: Mutex::new(json!({
            "url":"https://github.com/example/demo/pull/1","number":1,"state":"OPEN",
            "isDraft":false,
            "headRefName":"topic","baseRefName":"main","isCrossRepository":false,
            "mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","reviewDecision":null
        })),
        raw_graphql_override: Mutex::new(None),
        queued_prs: Mutex::new(std::collections::VecDeque::new()),
        status_writes: std::sync::atomic::AtomicUsize::new(0),
    });
    f.deps.github = Arc::new(GhCliClient::new(forge.clone()));
    let EnqueueLandOutcome::Queued(entry) = f
        .deps
        .db
        .enqueue_land_pr(EnqueueLandRequest {
            repository: "example/demo".into(),
            target_id: "demo".into(),
            pr_number: 1,
            pr_url: "https://github.com/example/demo/pull/1".into(),
            branch: "topic".into(),
            base_branch: "main".into(),
            queued_head: f.head.clone(),
            patch_id: None,
            run_id: None,
            queued_by: "person:alice".into(),
            depends_on_pr: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected a new entry")
    };
    (f, entry.id, forge)
}

async fn advance_pr(f: &Fixture, id: i64) -> LandQueueEntry {
    let registry = f.deps.config.load_registry();
    crate::land_queue::process_land_queue_tick(&f.deps, &registry, CancellationToken::new())
        .await
        .unwrap();
    f.deps.db.get_land_queue_entry(id).await.unwrap().unwrap()
}

#[tokio::test]
async fn pr_fast_forward_never_rewrites_a_matching_branch_for_a_fork_or_unknown_repository() {
    for cross_repo in [json!(true), Value::Null] {
        let (f, id, forge) = fast_forward_pr().await;
        forge.pr.lock().unwrap()["isCrossRepository"] = cross_repo;
        assert_eq!(advance_pr(&f, id).await.state, LandQueueState::Dequeued);
        assert!(f.verifier.calls.lock().unwrap().is_empty());
        assert_eq!(run(&f.bare, &["rev-parse", "topic"]), f.head);
        assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
        f.stop().await;
    }
}

#[tokio::test]
async fn pr_fast_forward_waits_for_forge_readiness_even_without_reported_checks() {
    let (f, id, forge) = fast_forward_pr().await;
    let verified = advance_pr(&f, id).await.rebased_head.unwrap();
    for (mergeable, status, review) in [
        ("UNKNOWN", "UNKNOWN", None),
        ("MERGEABLE", "BLOCKED", None),
        ("MERGEABLE", "CLEAN", Some("REVIEW_REQUIRED")),
        ("MERGEABLE", "CLEAN", Some("CHANGES_REQUESTED")),
    ] {
        {
            let mut pr = forge.pr.lock().unwrap();
            pr["mergeable"] = json!(mergeable);
            pr["mergeStateStatus"] = json!(status);
            pr["reviewDecision"] = json!(review);
        }
        assert_eq!(
            advance_pr(&f, id).await.state,
            LandQueueState::WaitingChecks
        );
        assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
    }
    forge.pr.lock().unwrap()["reviewDecision"] = json!("APPROVED");
    assert!(forge.feedback_reads.lock().unwrap().is_empty());
    assert_eq!(advance_pr(&f, id).await.state, LandQueueState::Merged);
    // Both admission and the final merge check must inspect every source.
    assert_eq!(
        *forge.feedback_reads.lock().unwrap(),
        FEEDBACK_ENDPOINTS.repeat(2)
    );
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), verified);
    f.stop().await;
}

#[tokio::test]
async fn pr_fast_forward_blocks_initial_ambiguous_review_decision_without_any_writes() {
    let (f, id, forge) = fast_forward_pr().await;
    std::fs::write(
        f.deps.config.projects_file.as_ref().unwrap(),
        "version=2\n[targets.demo]\nname='Demo'\nproject='DEMO'\nrepository='example/demo'\nbranch='main'\nstatus_context='ci/local'\ndeployment='none'\nland='fast-forward'\n",
    )
    .unwrap();

    // Inject malformed reviewDecision BEFORE the very first advance_pr call.
    {
        forge
            .pr
            .lock()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("reviewDecision");
    }
    let row = advance_pr(&f, id).await;
    assert_eq!(row.state, LandQueueState::Queued);
    assert!(f.verifier.calls.lock().unwrap().is_empty());
    assert_eq!(run(&f.bare, &["rev-parse", "topic"]), f.head);
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
    assert_eq!(
        forge
            .status_writes
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );

    for bad in [json!(""), json!(123), json!("UNKNOWN"), json!("approved")] {
        forge.pr.lock().unwrap()["reviewDecision"] = bad;
        let row = advance_pr(&f, id).await;
        assert_eq!(row.state, LandQueueState::Queued);
        assert!(f.verifier.calls.lock().unwrap().is_empty());
        assert_eq!(run(&f.bare, &["rev-parse", "topic"]), f.head);
        assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
        assert_eq!(
            forge
                .status_writes
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
    }

    // Restoring explicit null (legitimate no-review policy) prepares and lands cleanly.
    forge.pr.lock().unwrap()["reviewDecision"] = Value::Null;
    let waiting = advance_pr(&f, id).await;
    assert_eq!(waiting.state, LandQueueState::WaitingChecks);
    let verified = waiting.rebased_head.unwrap();
    assert_eq!(run(&f.bare, &["rev-parse", "topic"]), verified);
    assert_eq!(
        forge
            .status_writes
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(advance_pr(&f, id).await.state, LandQueueState::Merged);
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), verified);
    f.stop().await;
}

#[tokio::test]
async fn pr_fast_forward_prepare_rejects_refreshed_ambiguous_review_decision_without_writes() {
    let (f, id, forge) = fast_forward_pr().await;
    std::fs::write(
        f.deps.config.projects_file.as_ref().unwrap(),
        "version=2\n[targets.demo]\nname='Demo'\nproject='DEMO'\nrepository='example/demo'\nbranch='main'\nstatus_context='ci/local'\ndeployment='none'\nland='fast-forward'\n",
    )
    .unwrap();

    let initial_valid = forge.pr.lock().unwrap().clone();
    let mut refreshed_invalid = initial_valid.clone();
    refreshed_invalid["reviewDecision"] = json!("UNKNOWN");
    {
        let mut q = forge.queued_prs.lock().unwrap();
        q.push_back(initial_valid);
        q.push_back(refreshed_invalid);
    }

    let row = advance_pr(&f, id).await;
    assert_eq!(row.state, LandQueueState::Dequeued);
    assert_eq!(f.verifier.calls.lock().unwrap().len(), 1);
    assert_eq!(run(&f.bare, &["rev-parse", "topic"]), f.head);
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
    assert_eq!(
        forge
            .status_writes
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    f.stop().await;
}

#[tokio::test]
async fn pr_fast_forward_holds_without_writes_on_ambiguous_review_decision() {
    let (f, id, forge) = fast_forward_pr().await;
    let verified = advance_pr(&f, id).await.rebased_head.unwrap();
    let baseline = f.deps.db.get_land_queue_entry(id).await.unwrap().unwrap();
    assert_eq!(baseline.state, LandQueueState::WaitingChecks);
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);

    // Omitted, empty, non-string, unknown, and non-canonical reviewDecision values must
    // fail closed with zero git pushes and zero queue state transitions.
    {
        forge
            .pr
            .lock()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("reviewDecision");
    }
    let after_omitted = advance_pr(&f, id).await;
    assert_eq!(after_omitted.state, LandQueueState::WaitingChecks);
    assert_eq!(after_omitted.rebased_head, baseline.rebased_head);
    assert_eq!(after_omitted.reason, baseline.reason);
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);

    for bad in [
        json!(""),
        json!(123),
        json!(true),
        json!({}),
        json!("UNKNOWN"),
        json!("approved"),
        json!(" APPROVED "),
    ] {
        forge.pr.lock().unwrap()["reviewDecision"] = bad;
        let row = advance_pr(&f, id).await;
        assert_eq!(row.state, LandQueueState::WaitingChecks);
        assert_eq!(row.rebased_head, baseline.rebased_head);
        assert_eq!(row.reason, baseline.reason);
        assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
    }

    // Legitimate no-review policy (`reviewDecision: null`) still lands cleanly.
    forge.pr.lock().unwrap()["reviewDecision"] = Value::Null;
    assert_eq!(advance_pr(&f, id).await.state, LandQueueState::Merged);
    assert_eq!(run(&f.bare, &["rev-parse", "main"]), verified);
    f.stop().await;
}

#[tokio::test]
async fn pr_fast_forward_never_pushes_on_duplicate_key_or_partial_error_review_decision() {
    for raw_payload in [
        r#"{"data":{"repository":{"pullRequest":{"url":"https://github.com/example/demo/pull/1","number":1,"state":"OPEN","isDraft":false,"headRefName":"topic","baseRefName":"main","headRefOid":"__HEAD__","isCrossRepository":false,"mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","reviewDecision":"CHANGES_REQUESTED","reviewDecision":"APPROVED"}}}}"#,
        r#"{"errors":[{"message":"reviewDecision unavailable"}],"data":{"repository":{"pullRequest":{"url":"https://github.com/example/demo/pull/1","number":1,"state":"OPEN","isDraft":false,"headRefName":"topic","baseRefName":"main","headRefOid":"__HEAD__","isCrossRepository":false,"mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","reviewDecision":null}}}}"#,
    ] {
        let (f, id, forge) = fast_forward_pr().await;
        let _verified = advance_pr(&f, id).await.rebased_head.unwrap();
        assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);

        *forge.raw_graphql_override.lock().unwrap() = Some(raw_payload.to_owned());
        let row = advance_pr(&f, id).await;
        assert_ne!(row.state, LandQueueState::Merged);
        assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
        f.stop().await;
    }
}

#[tokio::test]
async fn pr_fast_forward_leases_head_then_rechecks_base_before_landing_exact_sha() {
    let (mut f, id, forge) = fast_forward_pr().await;
    for state in [
        LandQueueState::WaitingChecks,
        LandQueueState::Queued,
        LandQueueState::WaitingChecks,
        LandQueueState::Merged,
    ] {
        let row = advance_pr(&f, id).await;
        assert_eq!(row.state, state, "{}", row.reason);
        if state != LandQueueState::Merged {
            assert!(forge.feedback_reads.lock().unwrap().is_empty());
        }
        if state == LandQueueState::WaitingChecks {
            let verified = row.rebased_head.unwrap();
            assert_eq!(run(&f.bare, &["rev-parse", "topic"]), verified);
            assert_eq!(f.verifier.calls.lock().unwrap().last().unwrap().0, verified);
            assert_eq!(run(&f.bare, &["rev-parse", "main"]), f.base);
            if f.verifier.calls.lock().unwrap().len() == 1 {
                f.base = f.move_branch("main", "race");
            }
        }
    }
    assert_eq!(f.verifier.calls.lock().unwrap().len(), 2);
    assert_eq!(
        run(&f.bare, &["rev-parse", "main"]),
        run(&f.bare, &["rev-parse", "topic"])
    );
    assert_eq!(run(&f.bare, &["rev-parse", "main^"]), f.base);
    f.stop().await;
}

impl Fixture {
    async fn enqueue_branch(
        &self,
        branch: &str,
        file: &str,
        content: &str,
        issue_id: i64,
    ) -> (i64, String) {
        run(&self.seed, &["checkout", "-b", branch, &self.base]);
        std::fs::write(self.seed.join(file), content).unwrap();
        run(&self.seed, &["add", "."]);
        run(
            &self.seed,
            &["commit", "-S", "-m", &format!("feat: {branch}")],
        );
        let head = run(&self.seed, &["rev-parse", "HEAD"]);
        let registry = self.deps.config.load_registry();
        let profile = &registry.targets["demo"];
        publish_source(
            self.deps.runner.as_ref(),
            profile,
            &self.seed,
            branch,
            &head,
            RuntimeMode::Local,
        )
        .await
        .unwrap();
        let run_id = self
            .deps
            .db
            .insert_run(InsertRunRequest {
                run_id: None,
                issue_id,
                identifier: format!("DEMO-{issue_id}"),
                title: format!("Demo {branch}"),
                instructions: String::new(),
                fingerprint: format!("fp-{branch}"),
                target_id: "demo".into(),
                profile_hash: profile.digest(),
                stage_id: "demo".into(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "ready".into(),
                initial_summary: String::new(),
            })
            .await
            .unwrap()
            .run_id;
        self.deps
            .db
            .update_run_fields(UpdateRunFieldsRequest {
                run_id: run_id.clone(),
                head: Some(head.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        let entry = self
            .deps
            .db
            .enqueue_git(GitEnqueue {
                target: "demo".into(),
                target_ref: "main".into(),
                source_ref: branch.into(),
                source_head: head.clone(),
                enqueued_by: "controller".into(),
                approval: None,
                review_receipt: json!({
                    "run_id": run_id,
                    "attempt": 1,
                    "head": head,
                    "profile_hash": profile.digest()
                })
                .to_string(),
            })
            .await
            .unwrap();
        (entry.id, head)
    }
}

#[tokio::test]
async fn git_queue_batches_multiple_signed_branches_in_one_verification_pass() {
    let mut f = Fixture::new(false).await;
    Arc::make_mut(&mut f.deps.config).land_batch_size = 4;
    let (_id2, _) = f.enqueue_branch("topic-2", "file2.txt", "two", 44).await;
    let (_id3, _) = f.enqueue_branch("topic-3", "file3.txt", "three", 45).await;

    tick(&f.deps, CancellationToken::new()).await.unwrap();

    let entries = f.deps.db.git_queue().await.unwrap();
    assert_eq!(entries.len(), 3);
    for entry in &entries {
        assert_eq!(entry.state, State::Merged, "{entry:?}");
        assert!(
            entry.receipt.as_deref().unwrap().contains("\"batch\":true"),
            "{entry:?}"
        );
    }
    // Only ONE verification call ran for all 3 branches!
    assert_eq!(f.verifier.calls.lock().unwrap().len(), 1);
    let main_files = run(&f.bare, &["ls-tree", "-r", "--name-only", "main"]);
    assert!(main_files.contains("feature"));
    assert!(main_files.contains("file2.txt"));
    assert!(main_files.contains("file3.txt"));
    // Every commit in base..main must be SSH-signed.
    let commits = run(&f.bare, &["rev-list", &format!("{}..main", f.base)]);
    assert_eq!(commits.lines().count(), 3);
    for sha in commits.lines() {
        let raw = run(&f.bare, &["cat-file", "commit", sha]);
        assert!(raw.contains("gpgsig -----BEGIN SSH SIGNATURE-----"));
    }
    f.stop().await;
}

struct FailOnFileVerifier {
    bare: PathBuf,
    bad_file: String,
    calls: Mutex<Vec<String>>,
}

#[async_trait]
impl Verifier for FailOnFileVerifier {
    async fn probe(&self, _: &str) -> AdapterResult<Option<Value>> {
        Ok(None)
    }
    async fn run(
        &self,
        req: &VerifierRequest,
        _: &Path,
        _: VerifierLimits,
        _: CancellationToken,
    ) -> AdapterResult<VerificationOutcome> {
        self.calls.lock().unwrap().push(req.head.clone());
        // Inspect the staged bundle for `bad_file`.
        let bundle = req.payload["bundle"].as_str().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let _ = &self.bare;
        run(tmp.path(), &["init", "-q"]);
        run(tmp.path(), &["fetch", bundle, "HEAD"]);
        let files = run(tmp.path(), &["ls-tree", "-r", "--name-only", "FETCH_HEAD"]);
        if files.lines().any(|l| l == self.bad_file) {
            return Ok(VerificationOutcome::StageFailed(
                serde_json::from_value(json!({
                    "head": req.head,
                    "phase": req.phase,
                    "passed": false,
                    "failed_stage": "unit",
                    "tail": "bad_file broke tests"
                }))
                .unwrap(),
            ));
        }
        Ok(VerificationOutcome::Passed(None))
    }
}

#[tokio::test]
async fn git_queue_bisects_failing_batch_isolates_culprit_and_lands_good_branches() {
    let mut f = Fixture::new(false).await;
    Arc::make_mut(&mut f.deps.config).land_batch_size = 4;
    let (bad_id, _) = f.enqueue_branch("topic-bad", "bad.txt", "broken", 44).await;
    let (good_id, _) = f.enqueue_branch("topic-good", "good.txt", "ok", 45).await;

    let verifier = Arc::new(FailOnFileVerifier {
        bare: f.bare.clone(),
        bad_file: "bad.txt".into(),
        calls: Mutex::new(Vec::new()),
    });
    f.deps.verifier = verifier.clone();

    tick(&f.deps, CancellationToken::new()).await.unwrap();

    let entries = f.deps.db.git_queue().await.unwrap();
    assert_eq!(entries.len(), 3);
    let by_id: std::collections::BTreeMap<i64, &GitQueueEntry> =
        entries.iter().map(|e| (e.id, e)).collect();
    assert_eq!(by_id[&entries[0].id].state, State::Merged);
    assert_eq!(by_id[&bad_id].state, State::Failed);
    assert_eq!(by_id[&good_id].state, State::Merged);

    let main_files = run(&f.bare, &["ls-tree", "-r", "--name-only", "main"]);
    assert!(main_files.contains("feature"));
    assert!(main_files.contains("good.txt"));
    assert!(!main_files.contains("bad.txt"));
    f.stop().await;
}

#[tokio::test]
async fn verified_by_trailer_includes_recorded_stages_and_reviewer_family() {
    let f = Fixture::new(false).await;
    let entry = f.deps.db.git_queue().await.unwrap().pop().unwrap();
    let proof = entry.request.parse_review_receipt().unwrap();

    // Record quick verification stages, a passing verification receipt, and an independent review.
    f.deps
        .db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: proof.run_id.clone(),
            attempt: 1,
            round: 1,
            kind: "quick".to_owned(),
            head: Some(f.head.clone()),
            started: "2026-12-25T00:00:00Z".to_owned(),
            finished: Some("2026-12-25T00:00:05Z".to_owned()),
            outcome: Some("pass".to_owned()),
            detail: Some(
                json!({
                    "stages": ["fmt", "clippy"],
                    "skipped_stages": [],
                })
                .to_string(),
            ),
            reviewer_provider: None,
        })
        .await
        .unwrap();
    f.deps
        .db
        .record_verification_receipt(order_up_db::RecordVerificationReceiptRequest {
            target_id: "demo".to_owned(),
            repository: "example/demo".to_owned(),
            base_sha: f.base.clone(),
            commit_sha: f.head.clone(),
            tree_sha: run(&f.seed, &["rev-parse", "HEAD^{tree}"]),
            policy_hash: "policy".to_owned(),
            profile_hash: proof.profile_hash.clone(),
            tier: order_up_core::land_queue::VerificationTier::Pr,
            source: order_up_core::land_queue::VerificationReceiptSource::Pipeline,
            patch_id: None,
            changed_paths: vec!["feature".to_owned()],
            passed_stages: vec!["test".to_owned()],
            scope_json: "{}".to_owned(),
            run_id: Some(proof.run_id.clone()),
            pr_number: None,
        })
        .await
        .unwrap();
    f.deps
        .db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: proof.run_id.clone(),
            attempt: 1,
            round: 1,
            kind: "review".to_owned(),
            head: Some(f.head.clone()),
            started: "2026-12-25T00:00:06Z".to_owned(),
            finished: Some("2026-12-25T00:00:10Z".to_owned()),
            outcome: Some("pass".to_owned()),
            detail: Some(
                json!({
                    "reviewer": { "provider": "claude", "model": "claude-sonnet-4" }
                })
                .to_string(),
            ),
            reviewer_provider: Some("claude".to_owned()),
        })
        .await
        .unwrap();

    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    f.advance(State::Landing).await;
    f.advance(State::Merged).await;

    let commit = run(&f.bare, &["cat-file", "commit", "main"]);
    assert!(
        commit
            .lines()
            .any(|l| l == "Verified-by: fmt,clippy,test,review(anthropic)"),
        "expected exact Verified-by trailer in landed commit:\n{commit}"
    );
    f.stop().await;
}

#[tokio::test]
async fn verified_by_trailer_never_borrows_unrelated_commit_receipts() {
    let f = Fixture::new(false).await;
    let entry = f.deps.db.git_queue().await.unwrap().pop().unwrap();
    let proof = entry.request.parse_review_receipt().unwrap();

    // Seed a verification receipt for a DIFFERENT commit in the same repository.
    f.deps
        .db
        .record_verification_receipt(order_up_db::RecordVerificationReceiptRequest {
            target_id: "demo".to_owned(),
            repository: "example/demo".to_owned(),
            base_sha: f.base.clone(),
            commit_sha: "f".repeat(40),
            tree_sha: "e".repeat(40),
            policy_hash: "policy".to_owned(),
            profile_hash: proof.profile_hash.clone(),
            tier: order_up_core::land_queue::VerificationTier::Pr,
            source: order_up_core::land_queue::VerificationReceiptSource::Pipeline,
            patch_id: None,
            changed_paths: vec!["other".to_owned()],
            passed_stages: vec!["borrowed_stage".to_owned()],
            scope_json: "{}".to_owned(),
            run_id: None,
            pr_number: None,
        })
        .await
        .unwrap();

    f.advance(State::Building).await;
    f.advance(State::Verifying).await;
    f.advance(State::Landing).await;
    f.advance(State::Merged).await;

    let commit = run(&f.bare, &["cat-file", "commit", "main"]);
    assert!(
        !commit.contains("borrowed_stage"),
        "must never borrow another commit's verification stages:\n{commit}"
    );
    assert!(
        commit.lines().any(|l| l == "Verified-by: verification"),
        "expected fallback Verified-by trailer:\n{commit}"
    );
    f.stop().await;
}
