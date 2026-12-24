use super::*;
use order_up_fleet::config::LearningGrant;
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
