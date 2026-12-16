use super::*;

#[test]
fn replay_before_blocked_head_preserves_its_single_bypass() {
    let mut state = Shadow::default();
    let queue = [
        ticket("held", Coding, 1),
        ticket("large", Coding, 3),
        ticket("small", Coding, 1),
        ticket("later", Coding, 1),
    ];
    let first = state.evaluate(&sample(NOW, 3), Coding, &queue, NOW);
    assert_eq!(first[0], Decision::Admit);
    assert!(matches!(first[1], Decision::Wait(_)));
    assert_eq!(first[2], Decision::Admit);
    assert_eq!(first[3], Decision::BehindHead);

    for now in [NOW + 1, NOW + 2] {
        let replay = state.evaluate(&sample(now, 3), Coding, &queue, now);
        assert_eq!(replay[0], Decision::Admit);
        assert_eq!(replay[3], Decision::BehindHead);
        assert_eq!(state.coding.reserved_count(Coding, now), 2);
    }
}

#[tokio::test]
async fn delayed_writer_cannot_extend_or_resurrect_a_verifier_hold() {
    let dir = tempfile::tempdir().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("runs.sqlite3"), 16, None)
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(writer.run(cancel.clone()));
    let (held, resume) = db.mutations().hold();
    held.await.unwrap();
    let clock = db.mutations().clock();
    clock.pin(Some(OffsetDateTime::from_unix_timestamp(NOW).unwrap()));
    let mut pending = ticket("pending", Verification, 1);
    pending.request.ttl_secs = 10;
    let mut expired = ticket("expired", Verification, 1);
    expired.request.ttl_secs = 5;
    let write = compare(&db, sample(NOW, 2), Verification, vec![pending, expired]);
    tokio::pin!(write);
    tokio::select! {
        biased;
        () = &mut write => panic!("writer should be paused"),
        () = std::future::ready(()) => {}
    }
    clock.pin(Some(OffsetDateTime::from_unix_timestamp(NOW + 5).unwrap()));
    resume.send(()).unwrap();
    write.await;
    let (pending, expired) = update(&db, "dev", |state| {
        (
            state.workers.release("pending"),
            state.workers.release("expired"),
        )
    })
    .await
    .unwrap();
    assert_eq!(pending.unwrap().expires_at, NOW + 10);
    assert_eq!(expired, None);
    cancel.cancel();
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn successful_delete_returns_before_the_writer_can_release_the_hold() {
    let dir = tempfile::tempdir().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("runs.sqlite3"), 16, None)
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(writer.run(cancel.clone()));
    let backend = ShadowBackend {
        client: Arc::new(Claims),
        db: Arc::new(db),
        namespace: "dev".into(),
    };
    let db = &backend.db;
    let claim = WorkerTaskHandle {
        claim_name: "worker-a".into(),
        claim_uid: Some("uid".into()),
        task_id: "a".into(),
        namespace: "dev".into(),
        sandbox_name: None,
    };
    let decision = update(db, "dev", |state| {
        let queue = [ticket("worker-a", Verification, 1)];
        state.evaluate(&sample(NOW, 1), Verification, &queue, NOW)
    })
    .await
    .unwrap();
    assert_eq!(decision, [Decision::Admit]);
    let (held, resume) = db.mutations().hold();
    held.await.unwrap();
    tokio::select! {
        biased;
        result = backend.cancel_verifier(&claim) => result.unwrap(),
        () = std::future::ready(()) => panic!("DELETE waited for the shadow write"),
    }
    resume.send(()).unwrap();
    let count = update(db, "dev", |state| {
        state.workers.reserved_count(Verification, NOW)
    })
    .await
    .unwrap();
    assert_eq!(count, 0);
    cancel.cancel();
    handle.await.unwrap().unwrap();
}
