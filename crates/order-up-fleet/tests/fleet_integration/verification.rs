#[path = "verification/evaluation.rs"]
mod evaluation;

use super::*;
use order_up_fleet::config::{LearningCohort, LearningGrant};
use order_up_fleet::engine::verification::{VerificationCohort, VerificationCounts};

async fn snapshot(root: &Path, dev: &str) -> Vec<u8> {
    let path = root.join(format!("{dev}.db"));
    let mut conn = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Delete)
        .connect()
        .await
        .unwrap();
    identify(&mut conn, dev).await;
    sqlx::raw_sql(r#"
    CREATE TABLE runs(id TEXT PRIMARY KEY, target_id TEXT, profile_hash TEXT, stage TEXT, cancel INTEGER, pr_url TEXT);
    CREATE TABLE coding_sessions(run_id TEXT,attempt INTEGER,session TEXT,provider TEXT,model TEXT);
    CREATE TABLE rounds(id INTEGER PRIMARY KEY,run_id TEXT,attempt INTEGER,kind TEXT,head TEXT,
                        started TEXT,finished TEXT,outcome TEXT,detail TEXT,execution_id TEXT);
    CREATE TABLE verifier_stage_receipts(run_id TEXT,attempt INTEGER,head TEXT,tree TEXT,
                        stage_hash TEXT,phase TEXT,outcome TEXT,recorded_at TEXT,stage_name TEXT,execution_id TEXT);
    CREATE TABLE exit_interviews(run_id TEXT,status TEXT);
    INSERT INTO runs SELECT value,'alpha','profile','done',0,NULL FROM json_each(
      '["pass","fail","replay","later","missing","late","foreign","cancel","withdrawn","hosted",
        "fail-legacy","fail-wrong-tree","fail-wrong-stage","fail-bad-json","fail-replaced","pass-replaced",
        "ambiguous","mismatch","other-pr","bad-json","tree","retry","wrong-stage","expired"]');
    INSERT INTO coding_sessions SELECT id,1,id,'private-account','m-1' FROM runs;
    INSERT INTO rounds(run_id,attempt,kind,outcome,detail)
      SELECT id,1,'coder_assignment','assigned',json_object(
        'assignment_version',1,'role','implement','session',id,
        'coder',json_object('provider','private-account','model','m-1'),
        'routing',json_object('version',1,'stage_hash','gate','task_kind','implement',
          'selected_index',0,'candidates',json_array(json_object('adapter','codex','model','m-1')),
          'shadow',json_object('status','ranked','prediction','PRIVATE PREDICTION'))) FROM runs;
    INSERT INTO rounds(run_id,attempt,kind,head,started,finished,outcome,detail)
      SELECT id,1,'full','h','2026-12-20T10:00:00+00:00','2026-12-20T10:00:00+00:00',
        CASE WHEN id LIKE 'fail%' THEN 'fail' ELSE 'pass' END,
        '{"tree":"t","profile_hash":"profile","target_id":"alpha","stage_hash":"gate"}' FROM runs;
    UPDATE rounds SET detail=json_set(detail,'$.failed_stage','unit') WHERE outcome='fail';
    INSERT INTO verifier_stage_receipts
      SELECT run_id,1,'h','t','gate','verification',outcome,finished,'unit',
             printf('00000000-0000-4000-8000-%012d',id) FROM rounds
      WHERE kind='full' AND run_id<>'missing';
    INSERT INTO verifier_stage_receipts SELECT * FROM verifier_stage_receipts WHERE run_id='pass';
    -- Same-second replay with the replacement receipt already present.
    -- Only "later" has also persisted the subsequent execution.
    INSERT INTO rounds(run_id,attempt,kind,head,started,finished,outcome,detail)
      SELECT run_id,attempt,kind,head,started,finished,outcome,detail FROM rounds
        WHERE kind='full' AND run_id='later';
    INSERT INTO rounds(run_id,attempt,kind,head,started,finished,outcome,detail)
      SELECT DISTINCT run_id,1,'coder_verification',head,started,finished,outcome,'gate' FROM rounds
      WHERE kind='full' AND run_id<>'replay';
    UPDATE rounds AS m SET execution_id=(
        SELECT s.execution_id FROM verifier_stage_receipts s WHERE s.run_id=m.run_id LIMIT 1
    ) WHERE m.kind='coder_verification';
    UPDATE rounds SET execution_id='99999999-9999-4999-8999-999999999999'
      WHERE kind='coder_verification' AND run_id='missing';
    -- Retain the first marker and timestamps. Exercise independent failures of
    -- tree, failed stage and execution identity, including a same-tree rewrite.
    UPDATE verifier_stage_receipts SET tree='other' WHERE run_id='fail-wrong-tree';
    UPDATE verifier_stage_receipts SET stage_name='other' WHERE run_id='fail-wrong-stage';
    UPDATE verifier_stage_receipts SET execution_id='11111111-1111-4111-8111-111111111111'
      WHERE run_id IN ('fail-replaced','pass-replaced');
    UPDATE rounds SET detail='invalid' WHERE run_id='fail-bad-json' AND kind='full';
    UPDATE rounds SET execution_id=NULL WHERE run_id='fail-legacy';
    UPDATE verifier_stage_receipts SET execution_id=NULL WHERE run_id='fail-legacy';
    INSERT INTO rounds(run_id,attempt,kind,outcome,detail)
      SELECT run_id,1,kind,outcome,detail FROM rounds WHERE run_id='ambiguous' AND kind='coder_assignment';
    UPDATE runs SET cancel=1 WHERE id='cancel';
    UPDATE runs SET target_id='foreign' WHERE id='foreign';
    UPDATE runs SET pr_url='https://github.com/org/elsewhere/pull/1' WHERE id='other-pr';
    INSERT INTO exit_interviews VALUES ('withdrawn','withdrawn');
    UPDATE coding_sessions SET session='other' WHERE run_id='mismatch';
    UPDATE coding_sessions SET attempt=2 WHERE run_id='retry';
    UPDATE rounds SET detail='not-json' WHERE kind='coder_assignment' AND run_id='bad-json';
    UPDATE rounds SET detail=replace(detail,'codex','paseo-buzz') WHERE run_id='hosted';
    UPDATE verifier_stage_receipts SET tree='other' WHERE run_id='tree';
    UPDATE verifier_stage_receipts SET stage_hash='different' WHERE run_id='wrong-stage';
    UPDATE verifier_stage_receipts SET recorded_at='2026-12-20T10:00:01+00:00' WHERE run_id='late';
    UPDATE rounds SET started=replace(started,'12-20','10-20'),finished=replace(finished,'12-20','10-20')
      WHERE run_id='expired';
    UPDATE verifier_stage_receipts SET recorded_at=replace(recorded_at,'12-20','10-20') WHERE run_id='expired';
    "#).execute(&mut conn).await.unwrap();
    drop(conn);
    fs::read(path).unwrap()
}

fn cohort() -> VerificationCohort<'static> {
    VerificationCohort {
        target: "alpha",
        profile_hash: "profile",
        stage_hash: "gate",
        task_kind: "implement",
        adapter: "codex",
        model: "m-1",
    }
}

#[tokio::test]
async fn verification_counts_require_current_grants_and_confirmed_first_executions() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let store = root.join("store");
    let now = datetime!(2026-12-21 00:00:00 UTC);
    let mut cfg = EngineConfig::new(root.join("work"));
    let mut policy = policy(vec![source("alice"), source("bob")]);
    cfg.sources = SourceRegistry::new(&policy.sources).unwrap();
    let auth = FleetAuthenticator::from_policy(&policy).unwrap();
    let caller = auth.authenticate_token("tok-alpha", now).unwrap();
    let engine = FleetEngine::with_fixed_now(Arc::new(LocalLtxStore::new(store.clone())), cfg, now);
    let initial = snapshot(root, "alice").await;
    let image = encode_sqlite_snapshot_as_ltx(&initial, 1000).unwrap();
    write_ltx_file(&store, "alice", 1, &image);
    // A second source claiming the same kitchen cannot contribute.
    write_ltx_file(&store, "bob", 1, &image);
    engine.sync_once().await.unwrap();
    let policy_path = root.join("policy.json");
    let publish = |policy: &AuthPolicyConfig| {
        let next = root.join("next.json");
        fs::write(&next, serde_json::to_vec(policy).unwrap()).unwrap();
        fs::rename(next, &policy_path).unwrap();
    };
    let state = FleetAppState::new(engine.clone(), auth)
        .with_policy_file(policy_path.clone(), policy.sources.clone());
    let kitchen = source("alice").kitchen_id;
    let counts = || async {
        state
            .verification_counts_for("tok-alpha", &kitchen, "org/alpha", &cohort())
            .await
            .unwrap()
    };
    publish(&policy);
    assert_eq!(counts().await, None);
    let grant = LearningGrant {
        subject: caller.subject.clone(),
        organization: "org".into(),
        developer: "alice".into(),
        kitchen_id: kitchen.clone(),
        repository: "org/alpha".into(),
        expires_at_unix: now.unix_timestamp() + 3600,
        withdrawn_runs: BTreeSet::new(),
        cohorts: BTreeSet::new(),
        delivery: None,
    };
    policy.learning_grants = vec![
        grant.clone(),
        LearningGrant {
            developer: "bob".into(),
            kitchen_id: source("bob").kitchen_id,
            ..grant.clone()
        },
    ];
    publish(&policy);
    let expected = Some(VerificationCounts {
        observations: 2,
        failures: 1,
    });
    for _ in 0..2 {
        assert_eq!(counts().await, expected);
        engine.sync_once().await.unwrap();
    }
    assert!(state
        .verification_counts_for(
            "tok-alpha",
            &source("bob").kitchen_id,
            "org/alpha",
            &cohort()
        )
        .await
        .unwrap()
        .is_none());
    for change in 0..7 {
        let mut denied = policy.clone();
        match change {
            0 => denied.tokens[0].allowed_repos.clear(),
            1 => denied.tokens[0].allowed_developers.clear(),
            2 => denied.learning_grants[0].organization = "other".into(),
            3 => denied.learning_grants[0].developer = "bob".into(),
            4 => denied.learning_grants[0].expires_at_unix = now.unix_timestamp(),
            5 => denied.learning_grants.push(grant.clone()),
            _ => denied.learning_grants.clear(),
        }
        publish(&denied);
        assert_eq!(counts().await, None, "policy case {change}");
    }
    policy.learning_grants[0]
        .withdrawn_runs
        .insert("fail".into());
    publish(&policy);
    assert_eq!(
        counts().await,
        Some(VerificationCounts {
            observations: 1,
            failures: 0
        })
    );
    policy.learning_grants[0].withdrawn_runs.clear();
    publish(&policy);
    let hosted = VerificationCohort {
        adapter: "paseo-buzz",
        ..cohort()
    };
    assert!(state
        .verification_counts_for("tok-alpha", &kitchen, "org/alpha", &hosted)
        .await
        .unwrap()
        .is_none());
    let path = root.join("alice.db");
    let mut conn = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    sqlx::query("UPDATE rounds SET detail=json_remove(detail,'$.routing.shadow') WHERE kind='coder_assignment' AND json_valid(detail)")
        .execute(&mut conn).await.unwrap();
    let changed = fs::read(&path).unwrap();
    write_ltx_file(
        &store,
        "alice",
        2,
        &encode_sqlite_delta_as_ltx(&initial, &changed, 2, 2000).unwrap(),
    );
    engine.sync_once().await.unwrap();
    assert_eq!(counts().await, expected);
    sqlx::query("UPDATE runs SET cancel=1 WHERE id='pass'")
        .execute(&mut conn)
        .await
        .unwrap();
    let cancelled = fs::read(&path).unwrap();
    write_ltx_file(
        &store,
        "alice",
        3,
        &encode_sqlite_delta_as_ltx(&changed, &cancelled, 3, 3000).unwrap(),
    );
    engine.sync_once().await.unwrap();
    assert_eq!(
        counts().await,
        Some(VerificationCounts {
            observations: 1,
            failures: 1
        })
    );
    fs::rename(store.join("alice"), root.join("offline")).unwrap();
    engine.sync_once().await.unwrap();
    assert_eq!(counts().await, None);
    fs::rename(root.join("offline"), store.join("alice")).unwrap();
    engine.sync_once().await.unwrap();
    assert_eq!(counts().await.unwrap().failures, 1);
    // Only the valid first failure remains. Replace its receipt, retaining
    // the first marker, outcome, head, stage and exact same second.
    sqlx::query(
        "UPDATE verifier_stage_receipts SET tree='replacement',
        execution_id='22222222-2222-4222-8222-222222222222' WHERE run_id='fail'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let replaced = fs::read(&path).unwrap();
    write_ltx_file(
        &store,
        "alice",
        4,
        &encode_sqlite_delta_as_ltx(&cancelled, &replaced, 4, 4000).unwrap(),
    );
    engine.sync_once().await.unwrap();
    assert_eq!(counts().await, Some(VerificationCounts::default()));
    sqlx::query("ALTER TABLE verifier_stage_receipts DROP COLUMN execution_id")
        .execute(&mut conn)
        .await
        .unwrap();
    let legacy = fs::read(&path).unwrap();
    write_ltx_file(
        &store,
        "alice",
        5,
        &encode_sqlite_delta_as_ltx(&replaced, &legacy, 5, 5000).unwrap(),
    );
    engine.sync_once().await.unwrap();
    assert_eq!(counts().await, None);
}

fn enrolled() -> LearningCohort {
    let c = cohort();
    LearningCohort {
        target: c.target.into(),
        profile_hash: c.profile_hash.into(),
        stage_hash: c.stage_hash.into(),
        task_kind: c.task_kind.into(),
        adapter: c.adapter.into(),
        model: c.model.into(),
    }
}

fn enrolled_policy() -> AuthPolicyConfig {
    let mut policy = policy(vec![source("alice"), source("bob")]);
    policy.learning_grants = policy
        .sources
        .iter()
        .map(|s| LearningGrant {
            subject: policy.tokens[0].subject.clone(),
            organization: "org".into(),
            developer: s.dev_id.clone(),
            kitchen_id: s.kitchen_id.clone(),
            repository: "org/alpha".into(),
            expires_at_unix: datetime!(2027-03-01 00:00 UTC).unix_timestamp(),
            withdrawn_runs: BTreeSet::new(),
            cohorts: BTreeSet::from([enrolled()]),
            delivery: None,
        })
        .collect();
    policy
}

fn set_policy(root: &Path, policy: &AuthPolicyConfig) {
    fs::write(root.join("next.json"), serde_json::to_vec(policy).unwrap()).unwrap();
    fs::rename(root.join("next.json"), root.join("policy.json")).unwrap();
}

async fn learning_state(
    root: &Path,
    now: time::OffsetDateTime,
) -> (Arc<FleetEngine>, FleetAppState) {
    learning_state_with_policy(root, now, enrolled_policy()).await
}

async fn learning_state_with_policy(
    root: &Path,
    now: time::OffsetDateTime,
    policy: AuthPolicyConfig,
) -> (Arc<FleetEngine>, FleetAppState) {
    let mut cfg = EngineConfig::new(root.join("work"));
    cfg.sources = SourceRegistry::new(&policy.sources).unwrap();
    let engine =
        FleetEngine::with_fixed_now(Arc::new(LocalLtxStore::new(root.join("store"))), cfg, now);
    let state = FleetAppState::new(
        engine.clone(),
        FleetAuthenticator::from_policy(&policy).unwrap(),
    )
    .with_policy_file(root.join("policy.json"), policy.sources);
    engine.sync_once().await.unwrap();
    (engine, state)
}

async fn setup_learning(root: &Path) {
    set_policy(root, &enrolled_policy());
    for name in ["alice", "bob"] {
        let image = snapshot(root, name).await;
        write_ltx_file(
            &root.join("store"),
            name,
            1,
            &encode_sqlite_snapshot_as_ltx(&image, 1000).unwrap(),
        );
    }
}

async fn amend(root: &Path, name: &str, tip: u64, query: &'static str) {
    let db = root.join(format!("{name}.db"));
    let before = fs::read(&db).unwrap();
    let mut conn = SqliteConnectOptions::new()
        .filename(&db)
        .connect()
        .await
        .unwrap();
    sqlx::raw_sql(query).execute(&mut conn).await.unwrap();
    drop(conn);
    let after = fs::read(db).unwrap();
    write_ltx_file(
        &root.join("store"),
        name,
        tip,
        &encode_sqlite_delta_as_ltx(&before, &after, tip, 2000).unwrap(),
    );
}

async fn prior(state: &FleetAppState, recipient: &str) -> Option<(u64, u64)> {
    state
        .organization_counts_for(
            "tok-alpha",
            &source(recipient).kitchen_id,
            "org/alpha",
            &enrolled(),
        )
        .await
        .map(|c| (c.observations, c.failures))
}

#[tokio::test]
async fn organization_replaces_each_source_and_excludes_the_recipient() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    let now = datetime!(2026-12-21 00:00 UTC);
    let (engine, state) = learning_state(root, now).await;
    assert_eq!(prior(&state, "alice").await, None);
    for _ in 0..2 {
        state.reconcile_learning().await.unwrap();
        assert_eq!(prior(&state, "alice").await, Some((2, 1)));
        assert_eq!(prior(&state, "bob").await, Some((2, 1)));
    }
    // A correction on A must change B, with A's own prior untouched.
    amend(root, "alice", 2, "UPDATE runs SET cancel=1 WHERE id='fail'").await;
    engine.sync_once().await.unwrap();
    assert_eq!(prior(&state, "bob").await, None);
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, Some((1, 0)));
    assert_eq!(prior(&state, "alice").await, Some((2, 1)));

    // B's delayed receipt belongs to an earlier round in the same time window.
    amend(
        root,
        "bob",
        2,
        "INSERT INTO verifier_stage_receipts
        SELECT run_id,1,head,'t',detail,'verification',outcome,finished,'unit',execution_id
        FROM rounds WHERE kind='coder_verification' AND run_id='missing'",
    )
    .await;
    engine.sync_once().await.unwrap();
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "alice").await, Some((3, 1)));
    assert_eq!(prior(&state, "bob").await, Some((1, 0)));
    amend(root, "alice", 3, "UPDATE runs SET cancel=0 WHERE id='fail'").await;
    engine.sync_once().await.unwrap();
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, Some((2, 1)));

    let path = root.join("work/learning-cursors-v1.json");
    let cursor = fs::read_to_string(&path).unwrap();
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::fs::PermissionsExt::mode(&fs::metadata(&path).unwrap().permissions())
            & 0o077,
        0
    );
    for forbidden in [
        "tok-alpha",
        "org/alpha",
        "alice",
        "observations",
        "PRIVATE",
        &source("alice").kitchen_id,
    ] {
        assert!(!cursor.contains(forbidden));
    }
    drop((engine, state));
    let (engine, state) = learning_state(root, now).await;
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "alice").await, Some((3, 1)));
    assert_eq!(prior(&state, "bob").await, Some((2, 1)));
    drop((engine, state));

    // Restart with an older but otherwise healthy chain. Recover only after
    // the missing transaction reappears. Preserve the other kitchen's cursor.
    let path = root.join("store/alice/ltx/0000");
    let tip = path.join("0000000000000003-0000000000000003.ltx");
    fs::rename(&tip, root.join("late")).unwrap();
    let (engine, state) = learning_state(root, now).await;
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, None);
    fs::copy(root.join("late"), &tip).unwrap();
    // Replacing an object changes its version. A fresh tip is required.
    engine.sync_once().await.unwrap();
    state.reconcile_learning().await.unwrap();
    #[cfg(unix)]
    assert_eq!(prior(&state, "bob").await, None);
    amend(root, "alice", 4, "UPDATE runs SET cancel=1 WHERE id='pass'").await;
    engine.sync_once().await.unwrap();
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, Some((1, 1)));
}

#[tokio::test]
async fn quiet_grants_withdrawal_expiry_and_unrelated_callers_fail_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    let now = datetime!(2026-12-21 00:00 UTC);
    let (_engine, state) = learning_state(root, now).await;
    let mut policy = enrolled_policy();
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, Some((2, 1)));
    assert_eq!(prior(&state, "carol").await, None);
    for (token, repo) in [
        ("tok-empty", "org/alpha"),
        ("tok-alpha", "other/alpha"),
        ("unknown", "org/alpha"),
    ] {
        assert!(state
            .organization_counts_for(token, &source("bob").kitchen_id, repo, &enrolled())
            .await
            .is_none());
    }
    policy.learning_grants[0]
        .withdrawn_runs
        .insert("fail".into());
    set_policy(root, &policy);
    assert_eq!(prior(&state, "bob").await, None);
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, Some((1, 0)));
    for change in 0..8 {
        let mut denied = policy.clone();
        match change {
            0 => {
                denied.tokens[0].allowed_developers.remove("alice");
            }
            1 => {
                denied.learning_grants[0].cohorts.clear();
            }
            2 => {
                denied.learning_grants[0].expires_at_unix = now.unix_timestamp();
            }
            3 => {
                denied.learning_grants[1].organization = "foreign".into();
            }
            4 => {
                denied.tokens[0].allowed_repos.clear();
            }
            5 => {
                denied
                    .learning_grants
                    .push(policy.learning_grants[0].clone());
            }
            6 => {
                let mut other = denied.tokens[0].clone();
                other.token = "duplicate-subject".into();
                denied.tokens.push(other);
            }
            _ => {
                denied.learning_grants.clear();
            }
        };
        set_policy(root, &denied);
        assert_eq!(prior(&state, "bob").await, None, "before poll {change}");
        state.reconcile_learning().await.unwrap();
        assert_eq!(prior(&state, "bob").await, None, "after poll {change}");
        set_policy(root, &policy);
        state.reconcile_learning().await.unwrap();
        assert_eq!(prior(&state, "bob").await, Some((1, 0)));
    }
    // An enrolled new kitchen with no usable outcomes can still receive a prior.
    policy.learning_grants[1]
        .withdrawn_runs
        .extend(["pass".into(), "fail".into()]);
    set_policy(root, &policy);
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "alice").await, Some((0, 0)));
    assert_eq!(prior(&state, "bob").await, Some((1, 0)));
    drop((state, _engine));
    for (when, expected) in [
        (datetime!(2026-12-20 09:59:59 UTC), Some((0, 0))),
        (datetime!(2027-01-19 10:00:00 UTC), Some((1, 0))),
        (datetime!(2027-01-19 10:00:01 UTC), Some((0, 0))),
    ] {
        let (_engine, state) = learning_state(root, when).await;
        state.reconcile_learning().await.unwrap();
        assert_eq!(prior(&state, "bob").await, expected);
    }
}

#[tokio::test]
async fn enrollment_is_opt_in_and_corrupt_cursors_never_reset_implicitly() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    let now = datetime!(2026-12-21 00:00 UTC);
    let mut disabled = enrolled_policy();
    for grant in &mut disabled.learning_grants {
        grant.cohorts.clear();
    }
    set_policy(root, &disabled);
    let (engine, state) = learning_state(root, now).await;
    state.reconcile_learning().await.unwrap();
    let file = root.join("work/learning-cursors-v1.json");
    assert!(!file.exists());
    assert_eq!(prior(&state, "alice").await, None);
    set_policy(root, &enrolled_policy());
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "alice").await, Some((2, 1)));
    drop((engine, state));
    fs::write(&file, b"{truncated").unwrap();
    let (_engine, state) = learning_state(root, now).await;
    assert!(state.reconcile_learning().await.is_err());
    assert_eq!(prior(&state, "alice").await, None);
    assert_eq!(fs::read(&file).unwrap(), b"{truncated");
}

#[tokio::test]
async fn same_tip_object_replacement_invalidates_cached_counts_before_and_after_refresh() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    let (engine, state) = learning_state(root, datetime!(2026-12-21 00:00 UTC)).await;
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, Some((2, 1)));

    // Change the storage object and LTX timestamp, preserving the verified
    // database bytes and transaction. Sync retains the same live Arc.
    let bytes = fs::read(root.join("alice.db")).unwrap();
    let replacement = encode_sqlite_snapshot_as_ltx(&bytes, 2000).unwrap();
    let path = root.join("store/alice/ltx/0000/0000000000000001-0000000000000001.ltx");
    fs::write(root.join("next.ltx"), replacement).unwrap();
    fs::rename(root.join("next.ltx"), path).unwrap();
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    // The source is healthy and can still receive the other kitchen's prior.
    assert_eq!(prior(&state, "alice").await, Some((2, 1)));
    assert_eq!(prior(&state, "bob").await, None);
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, None);

    amend(root, "alice", 2, "UPDATE runs SET cancel=1 WHERE id='pass'").await;
    engine.sync_once().await.unwrap();
    state.reconcile_learning().await.unwrap();
    assert_eq!(prior(&state, "bob").await, Some((1, 1)));
}

mod publication {
    use super::*;
    use order_up_core::fleet_learning::{Receiver, Sample, Snapshot, Support};
    use order_up_fleet::config::LearningDelivery;

    const ROUTE: &str = "/api/v1/fleet/learning";
    const NOW: time::OffsetDateTime = datetime!(2026-12-21 00:00 UTC);
    const BATCH: &str = r#"
        CREATE TEMP TABLE extra AS SELECT 'extra-'||value AS rid,
            CASE WHEN value < 5 THEN 'fail' ELSE 'pass' END AS original,
            printf('aaaa0000-0000-4000-8000-%012d',value) AS eid
            FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14]');
        INSERT INTO runs SELECT rid,'alpha','profile','done',0,NULL FROM extra;
        INSERT INTO coding_sessions SELECT rid,1,rid,'private-account','m-1' FROM extra;
        INSERT INTO rounds(run_id,attempt,kind,head,started,finished,outcome,detail,execution_id)
        SELECT rid,attempt,kind,head,started,finished,outcome,
               CASE WHEN kind='coder_assignment' THEN json_set(detail,'$.session',rid) ELSE detail END,
               CASE WHEN kind='coder_verification' THEN eid END
        FROM extra JOIN rounds ON run_id=original ORDER BY rounds.id;
        INSERT INTO verifier_stage_receipts
        SELECT DISTINCT rid,attempt,head,tree,stage_hash,phase,outcome,recorded_at,stage_name,eid
        FROM extra JOIN verifier_stage_receipts ON run_id=original;
    "#;

    fn private_policy() -> AuthPolicyConfig {
        let mut policy = enrolled_policy();
        for grant in &mut policy.learning_grants {
            let user = reader(
                &format!("receive-{}", grant.developer),
                &[&grant.developer],
                &["org/alpha"],
            );
            grant.delivery = Some(LearningDelivery {
                subject: user.subject.clone(),
                channel: uuid::Uuid::new_v4(),
            });
            policy.delivery_tokens.push(user);
        }
        policy
    }

    async fn fetch(state: &FleetAppState, token: &str) -> Snapshot {
        let response = get(&router(state.clone()), ROUTE, token).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "private, no-store"
        );
        let raw = response.into_body().collect().await.unwrap().to_bytes();
        for secret in [
            "PRIVATE",
            "private-account",
            "extra-",
            "alice",
            "bob",
            "org/alpha",
            &source("alice").kitchen_id,
        ] {
            assert!(!std::str::from_utf8(&raw).unwrap().contains(secret));
        }
        serde_json::from_slice(&raw).unwrap()
    }

    async fn after(state: &FleetAppState, version: u64) -> axum::response::Response {
        router(state.clone())
            .oneshot(
                Request::builder()
                    .uri(ROUTE)
                    .header(header::AUTHORIZATION, "Bearer receive-bob")
                    .header("x-fleet-after", version)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn replacement_excludes_self_suppresses_small_cells_and_seals_corrections() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        setup_learning(root).await;
        let policy = private_policy();
        set_policy(root, &policy);
        amend(root, "alice", 2, BATCH).await;
        amend(root, "bob", 2, "UPDATE runs SET cancel=1").await;
        let (engine, state) = learning_state(root, NOW).await;
        state.reconcile_learning().await.unwrap();
        let first = fetch(&state, "receive-bob").await;
        let mut receiver = Receiver::resume(
            policy.learning_grants[1].delivery.as_ref().unwrap().channel,
            BTreeSet::from([enrolled()]),
            0,
        );
        assert!(receiver.accept(first.clone(), NOW.unix_timestamp()));
        assert_eq!(
            first.estimates[0].sample,
            Support::Available(Sample {
                observations: 17,
                failures: 6
            })
        );
        assert_eq!(
            fetch(&state, "receive-alice").await.estimates[0].sample,
            Support::Suppressed
        );
        assert_eq!(
            after(&state, first.version + 1).await.status(),
            StatusCode::CONFLICT
        );

        amend(root, "bob", 3, BATCH).await;
        engine.sync_once().await.unwrap();
        state.reconcile_learning().await.unwrap();
        assert_eq!(fetch(&state, "receive-bob").await, first);
        assert_eq!(
            fetch(&state, "receive-alice").await.estimates[0].sample,
            Support::Available(Sample {
                observations: 15,
                failures: 5
            })
        );
        drop((state, engine));

        // Even a still-supported correction cannot reveal a one-run delta.
        amend(
            root,
            "alice",
            3,
            "UPDATE runs SET cancel=1 WHERE id='extra-1'",
        )
        .await;
        let (_engine, state) = learning_state(root, NOW).await;
        state.reconcile_learning().await.unwrap();
        assert_eq!(prior(&state, "bob").await, Some((16, 5)));
        let next = fetch(&state, "receive-bob").await;
        assert_eq!(next.estimates[0].sample, Support::Suppressed);
        assert!(receiver.accept(next, NOW.unix_timestamp()));
        assert_eq!(after(&state, first.version).await.status(), StatusCode::OK);
        let disk = fs::read_to_string(root.join("work/learning-cursors-v1.json")).unwrap();
        for private in [
            "observations",
            "failures",
            "alice",
            "extra-",
            "receive-",
            "org/alpha",
        ] {
            assert!(!disk.contains(private));
        }
    }

    #[tokio::test]
    async fn a_restart_cannot_release_moved_observations_under_a_new_day_or_cohort() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        setup_learning(root).await;
        let mut policy = private_policy();
        set_policy(root, &policy);
        amend(root, "alice", 2, BATCH).await;
        let (engine, state) = learning_state(root, NOW).await;
        state.reconcile_learning().await.unwrap();
        let first = fetch(&state, "receive-bob").await;
        assert_eq!(
            first.estimates[0].sample,
            Support::Available(Sample {
                observations: 17,
                failures: 6
            })
        );
        drop((state, engine));

        // Both totals pass the support thresholds. Publishing the second one
        // would reveal the cancelled run's outcome by simple subtraction.
        amend(
            root,
            "alice",
            3,
            r#"
            UPDATE runs SET cancel=1 WHERE id='extra-1';
            UPDATE rounds SET started=replace(started,'12-20','12-19'),
                finished=replace(finished,'12-20','12-19') WHERE run_id<>'extra-1';
            UPDATE verifier_stage_receipts SET recorded_at=replace(recorded_at,'12-20','12-19')
                WHERE run_id<>'extra-1';
        "#,
        )
        .await;
        let (engine, state) = learning_state(root, NOW).await;
        state.reconcile_learning().await.unwrap();
        assert_eq!(prior(&state, "bob").await, Some((16, 5)));
        let corrected = fetch(&state, "receive-bob").await;
        assert!(corrected.version > first.version);
        assert_eq!(corrected.estimates[0].sample, Support::Suppressed);
        drop((state, engine));

        let revised = LearningCohort {
            profile_hash: "revised".into(),
            ..enrolled()
        };
        for grant in &mut policy.learning_grants {
            grant.cohorts = BTreeSet::from([revised.clone()]);
        }
        set_policy(root, &policy);
        amend(
            root,
            "alice",
            4,
            r#"
            UPDATE runs SET profile_hash='revised';
            UPDATE rounds SET detail=json_set(detail,'$.profile_hash','revised')
                WHERE kind='full' AND json_valid(detail);
        "#,
        )
        .await;
        let (_engine, state) = learning_state(root, NOW).await;
        state.reconcile_learning().await.unwrap();
        let counts = state
            .organization_counts_for(
                "tok-alpha",
                &source("bob").kitchen_id,
                "org/alpha",
                &revised,
            )
            .await
            .unwrap();
        assert_eq!(
            counts,
            VerificationCounts {
                observations: 16,
                failures: 5
            }
        );
        let moved = fetch(&state, "receive-bob").await;
        assert_eq!(moved.estimates[0].cohort, revised);
        assert_eq!(moved.estimates[0].sample, Support::Suppressed);
    }

    #[tokio::test]
    async fn midnight_and_reconnect_replace_the_entire_window_without_new_transactions() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        setup_learning(root).await;
        set_policy(root, &private_policy());
        amend(root, "alice", 2, BATCH).await;
        let start = NOW - time::Duration::minutes(1);
        let (engine, state) = learning_state(root, start).await;
        state.reconcile_learning().await.unwrap();
        let initial = fetch(&state, "receive-bob").await;
        assert_eq!(initial.estimates[0].sample, Support::Suppressed);
        assert_eq!(initial.expires, NOW.unix_timestamp());
        drop((state, engine));

        let mut receiver = Receiver::resume(
            initial.channel,
            BTreeSet::from([enrolled()]),
            initial.version,
        );
        for step in 0..=2 {
            let now = NOW + time::Duration::minutes(step);
            let (_engine, state) = learning_state(root, now).await;
            state.reconcile_learning().await.unwrap();
            if step == 2 {
                let reply = after(&state, initial.version).await;
                assert_eq!(reply.status(), StatusCode::OK);
                let snapshot: Snapshot =
                    serde_json::from_slice(&reply.into_body().collect().await.unwrap().to_bytes())
                        .unwrap();
                assert!(snapshot.version > initial.version + 1);
                assert!(matches!(
                    snapshot.estimates[0].sample,
                    Support::Available(_)
                ));
                assert!(receiver.accept(snapshot, now.unix_timestamp()));
            }
        }
    }

    #[tokio::test]
    async fn a_shared_trainer_cannot_mix_two_organizations_with_identical_cohorts() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        setup_learning(root).await;
        let mut policy = private_policy();
        let mut other = source("carol");
        other.target_repositories = BTreeMap::from([("alpha".into(), "other/alpha".into())]);
        let user = reader("receive-carol", &["carol"], &["other/alpha"]);
        policy.tokens[0].allowed_repos.insert("other/alpha".into());
        policy.learning_grants.push(LearningGrant {
            developer: other.dev_id.clone(),
            kitchen_id: other.kitchen_id.clone(),
            organization: "other".into(),
            repository: "other/alpha".into(),
            delivery: Some(LearningDelivery {
                subject: user.subject.clone(),
                channel: uuid::Uuid::new_v4(),
            }),
            ..policy.learning_grants[0].clone()
        });
        policy.sources.push(other);
        policy.delivery_tokens.push(user);
        set_policy(root, &policy);
        let image = snapshot(root, "carol").await;
        write_ltx_file(
            &root.join("store"),
            "carol",
            1,
            &encode_sqlite_snapshot_as_ltx(&image, 1000).unwrap(),
        );
        amend(root, "carol", 2, BATCH).await;
        amend(root, "alice", 2, BATCH).await;
        let (_engine, state) = learning_state_with_policy(root, NOW, policy).await;
        state.reconcile_learning().await.unwrap();
        assert_eq!(
            fetch(&state, "receive-carol").await.estimates[0].sample,
            Support::Suppressed
        );
        assert_eq!(
            fetch(&state, "receive-bob").await.estimates[0].sample,
            Support::Available(Sample {
                observations: 17,
                failures: 6
            })
        );
    }

    #[tokio::test]
    async fn explicit_recipient_only_and_pending_request_rechecks_live_grants() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        setup_learning(root).await;
        let (_engine, state) = learning_state(root, NOW).await;
        state.reconcile_learning().await.unwrap();
        let app = router(state.clone());
        assert_eq!(
            get(&app, ROUTE, "tok-alpha").await.status(),
            StatusCode::UNAUTHORIZED
        );
        let policy = private_policy();
        set_policy(root, &policy);
        state.reconcile_learning().await.unwrap();
        assert_eq!(
            get(&app, ROUTE, "no-such-token").await.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            get(&app, ROUTE, "tok-alpha").await.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            get(&app, "/api/v1/fleet/digest", "receive-bob")
                .await
                .status(),
            StatusCode::UNAUTHORIZED
        );
        let current = fetch(&state, "receive-bob").await;
        assert_eq!(current.estimates[0].sample, Support::Suppressed);
        let slots = state.available_learning_slots();
        let request = after(&state, current.version);
        tokio::pin!(request);
        // A watch receiver exists even before authorization. Only the acquired
        // permit proves we are waiting on a previously authorized snapshot.
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::select! {
                response = &mut request => panic!("unexpected response {}", response.status()),
                _ = async {
                    while state.available_learning_slots() == slots {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }
        })
        .await
        .expect("authorized request never entered the long poll");
        assert_eq!(state.available_learning_slots(), slots - 1);
        let mut revoked = policy.clone();
        revoked
            .delivery_tokens
            .last_mut()
            .unwrap()
            .allowed_repos
            .clear();
        set_policy(root, &revoked);
        let (denied, refreshed) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(request, state.reconcile_learning())
        })
        .await
        .unwrap();
        refreshed.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert_eq!(state.available_learning_slots(), slots);
        assert!(axum::body::to_bytes(denied.into_body(), 1)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            after(&state, current.version).await.status(),
            StatusCode::FORBIDDEN
        );
        for i in 0..6 {
            let mut wrong = policy.clone();
            match i {
                0 => wrong
                    .delivery_tokens
                    .last_mut()
                    .unwrap()
                    .allowed_developers
                    .clear(),
                1 => wrong.learning_grants[1].organization = "unrelated".into(),
                2 => wrong.learning_grants[1].expires_at_unix = NOW.unix_timestamp(),
                3 => wrong.learning_grants[1].delivery = wrong.learning_grants[0].delivery.clone(),
                4 => wrong.learning_grants[1].delivery = None,
                _ => wrong.tokens[0].allowed_developers.clear(),
            }
            set_policy(root, &wrong);
            assert_eq!(
                get(&app, ROUTE, "receive-bob").await.status(),
                StatusCode::FORBIDDEN
            );
        }
    }
}
