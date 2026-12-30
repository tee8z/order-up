use super::*;

#[tokio::test]
async fn primary_second_and_specialists_overlap_concurrently_and_merge_identically() {
    let h = setup_harness_with_config(
        CoderBehavior::AddMultiDomainFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.state.join("mixed.toml");
            std::fs::write(&path, MIXED_POLICY).unwrap();
            cfg.agents_policy_file = Some(path);
            cfg.review_fanout = order_up_controller::ReviewFanoutPolicy {
                enabled: true,
                min_changed_files: 3,
                max_specialists: 3,
                ..order_up_controller::ReviewFanoutPolicy::default()
            };
        },
    )
    .await;

    // 1 primary + 1 second-opinion + 3 matched specialists = 5 concurrent units.
    // All 5 must reach this barrier simultaneously, proving unthrottled concurrency.
    let barrier = Arc::new(tokio::sync::Barrier::new(5));
    {
        let barrier = Arc::clone(&barrier);
        *h.paseo.review_hook.lock().unwrap() = Some(Arc::new(move |_req| {
            let barrier = Arc::clone(&barrier);
            Box::pin(async move {
                tokio::time::timeout(Duration::from_secs(5), barrier.wait())
                    .await
                    .expect("all 5 review units (primary + second + 3 specialists) must overlap concurrently");
                None
            })
        }));
    }

    h.paseo.set_role_verdict(
        "review",
        json!({
            "verdict": "pass",
            "findings": [
                {"severity": "minor", "file": "src/auth.rs", "line": 10, "summary": "prefer constant-time compare"}
            ],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "ok"
            },
            "within_task_scope": true
        }),
    );
    h.paseo.set_role_verdict(
        "second-review",
        json!({
            "verdict": "pass",
            "findings": [
                {"severity": "minor", "file": "src/auth.rs", "line": 11, "summary": "constant-time compare needed"},
                {"severity": "minor", "file": "src/lib.rs", "line": 5, "summary": "document edge behavior"}
            ],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "ok"
            },
            "within_task_scope": true
        }),
    );
    h.paseo.set_role_verdict(
        "review_specialist:security",
        json!({
            "verdict": "changes",
            "summary": "Add length guard before token comparison",
            "findings": [{
                "severity": "major",
                "file": "src/auth.rs",
                "line": 20,
                "summary": "Reject oversized bearer tokens before hashing"
            }]
        }),
    );
    h.paseo.set_role_verdict(
        "review_specialist:migrations",
        json!({
            "verdict": "pass",
            "summary": "Migration clean",
            "findings": []
        }),
    );
    h.paseo.set_role_verdict(
        "review_specialist:test_integrity",
        json!({
            "verdict": "pass",
            "summary": "Tests clean",
            "findings": []
        }),
    );

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // `changes` queues bounded revision round (attempt 2, stage `queued`).
    // Step until the first review round is persisted.
    let mut review_rounds = Vec::new();
    for _ in 0..16 {
        let Some(row) = h.db.read_handle().run_by_id(&run_id).await.unwrap() else {
            break;
        };
        if row.stage == "review_queued" {
            h.controller
                .pipeline_context()
                .step_run(&row, CancellationToken::new())
                .await
                .unwrap();
            review_rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
            if !review_rounds.is_empty() {
                break;
            }
        } else {
            h.controller
                .pipeline_context()
                .step_run(&row, CancellationToken::new())
                .await
                .unwrap();
        }
    }

    assert_eq!(
        h.paseo.review_peak_in_flight.load(Ordering::SeqCst),
        5,
        "expected peak concurrency of 5 (primary + second + 3 specialists)"
    );
    assert_eq!(review_rounds.len(), 1);
    assert_eq!(review_rounds[0].outcome.as_deref(), Some("changes"));

    let detail: Value = serde_json::from_str(review_rounds[0].detail.as_deref().unwrap()).unwrap();
    assert!(detail.get("promoted_early").is_none());
    assert_eq!(detail["primary"]["decision"], "pass");
    assert_eq!(detail["second_review"]["decision"], "pass");
    assert_eq!(
        detail["second_review"]["overlap"],
        json!({"first_only": 0, "second_only": 1, "both": 1})
    );
    assert_eq!(detail["specialists"].as_array().unwrap().len(), 3);
    assert_eq!(detail["synthesis"]["upgraded_by_specialist"], true);
    assert_eq!(detail["synthesis"]["primary_decision"], "pass");
    assert_eq!(detail["synthesis"]["final_decision"], "changes");
    let findings = detail["verdict"]["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 4);
    assert!(
        findings
            .iter()
            .any(|f| f["lens"].as_str() == Some("security") && f["line"].as_u64() == Some(20)),
        "expected specialist finding merged with lens attribution: {findings:?}"
    );

    // Unbiased pairing + overlap metrics must be emitted when all reviewers finish.
    let metrics = order_up_controller::metrics_export::render_snapshot(&h.db.read_handle(), 0.0)
        .await
        .unwrap();
    for (name, suffix) in [
        (
            "kitchen_review_pairing_verdicts_total",
            r#"role="review",independence="other-provider",verdict="pass"} 1"#,
        ),
        (
            "kitchen_review_pairing_verdicts_total",
            r#"role="second-review",independence="fresh-session",verdict="pass"} 1"#,
        ),
        ("kitchen_review_overlap_total", r#"match="both"} 1"#),
        ("kitchen_review_overlap_total", r#"match="second_only"} 1"#),
    ] {
        assert!(
            metrics
                .lines()
                .any(|line| line.starts_with(name) && line.ends_with(suffix)),
            "missing metric `{name}` ending with `{suffix}`:\n{metrics}"
        );
    }

    close_writer(h.writer).await;
}

#[tokio::test]
async fn early_escalate_from_specialist_cancels_siblings_stops_agents_and_transitions_needs_you() {
    let h = setup_harness_with_config(
        CoderBehavior::AddMultiDomainFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.state.join("mixed.toml");
            std::fs::write(&path, MIXED_POLICY).unwrap();
            cfg.agents_policy_file = Some(path);
            cfg.review_fanout = order_up_controller::ReviewFanoutPolicy {
                enabled: true,
                min_changed_files: 3,
                max_specialists: 3,
                ..order_up_controller::ReviewFanoutPolicy::default()
            };
        },
    )
    .await;

    // Synchronize all 5 concurrent units so every reviewer has launched and
    // registered its Paseo agent ID before `security` escalates immediately and
    // the other 4 stall indefinitely until cancelled by `PromoteEarly`.
    let barrier = Arc::new(tokio::sync::Barrier::new(5));
    {
        let barrier = Arc::clone(&barrier);
        *h.paseo.review_hook.lock().unwrap() = Some(Arc::new(move |req| {
            let barrier = Arc::clone(&barrier);
            Box::pin(async move {
                tokio::time::timeout(Duration::from_secs(5), barrier.wait())
                    .await
                    .expect("all 5 review units must start concurrently");
                if req.role == "review_specialist:security" {
                    Some(Ok(json!({
                        "verdict": "escalate",
                        "summary": "Critical auth bypass",
                        "findings": [{
                            "severity": "blocker",
                            "file": "src/auth.rs",
                            "line": 1,
                            "summary": "Accepts any non-empty bearer token"
                        }]
                    })))
                } else {
                    std::future::pending::<()>().await;
                    unreachable!()
                }
            })
        }));
    }

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // Seed an unrelated run's active review agent to verify cross-run stop isolation.
    let unrelated_run_id = Uuid::new_v4();
    let unrelated_session = Uuid::new_v4();
    let unrelated_agent_id = Uuid::new_v4();
    h.paseo
        .review_agent_ids
        .lock()
        .unwrap()
        .insert(unrelated_session, (unrelated_run_id, unrelated_agent_id));

    let (stage, summary) = tokio::time::timeout(
        Duration::from_secs(10),
        run_until_stage(&h, &run_id, "needs_you", 16),
    )
    .await
    .expect("early escalation must cancel hung siblings and transition to needs_you promptly");
    assert_eq!(stage, "needs_you", "summary: {summary}");
    assert!(
        summary.contains("Accepts any non-empty bearer token"),
        "expected blocker finding in needs_you summary, got: {summary}"
    );

    // Every cancelled sibling's Paseo agent ID must have been stopped; the
    // completed escalating specialist and unrelated runs' agents must NOT be stopped.
    let role_agents = h.paseo.review_role_agent_ids.lock().unwrap().clone();
    let stopped = h.paseo.stopped_agents.lock().unwrap().clone();
    for cancelled_role in [
        "review",
        "second-review",
        "review_specialist:migrations",
        "review_specialist:test_integrity",
    ] {
        let aid = role_agents
            .get(cancelled_role)
            .unwrap_or_else(|| panic!("missing agent id for `{cancelled_role}`"));
        assert!(
            stopped.contains(aid),
            "expected stop_agent for cancelled sibling `{cancelled_role}` ({aid}); stopped={stopped:?}"
        );
    }
    let security_aid = role_agents.get("review_specialist:security").unwrap();
    assert!(
        !stopped.contains(security_aid),
        "completed escalating specialist should not be stopped"
    );
    assert!(
        !stopped.contains(&unrelated_agent_id),
        "unrelated run's active review agent must never be stopped by sibling cancellation; stopped={stopped:?}"
    );

    // Worker session rows must reflect `cancelled` for siblings and `done` for security.
    let sessions =
        h.db.read_handle()
            .run_worker_sessions(&run_id)
            .await
            .unwrap();
    for cancelled_role in [
        "review",
        "second-review",
        "review_specialist:migrations",
        "review_specialist:test_integrity",
    ] {
        let row = sessions
            .iter()
            .find(|s| s.role == cancelled_role)
            .unwrap_or_else(|| panic!("missing worker_session for `{cancelled_role}`"));
        assert_eq!(
            row.status, "cancelled",
            "expected cancelled worker_session for `{cancelled_role}`, got {row:?}"
        );
    }
    let sec_row = sessions
        .iter()
        .find(|s| s.role == "review_specialist:security")
        .expect("missing worker_session for security specialist");
    assert_eq!(sec_row.status, "done");
    assert_eq!(sec_row.outcome.as_deref(), Some("escalate"));

    // Review round must record early promotion, cancelled siblings, and NO biased second_review overlap.
    let review_rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
    assert_eq!(review_rounds.len(), 1);
    assert_eq!(review_rounds[0].outcome.as_deref(), Some("escalate"));
    let detail: Value = serde_json::from_str(review_rounds[0].detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["promoted_early"], true);
    assert_eq!(
        detail["cancelled_siblings"],
        json!([
            "review",
            "second-review",
            "review_specialist:migrations",
            "review_specialist:test_integrity"
        ])
    );
    assert_eq!(detail["primary"]["decision"], "cancelled");
    assert!(
        detail.get("second_review").is_none(),
        "cancelled second-review must not emit partial second_review record: {detail}"
    );
    assert_eq!(detail["specialists"].as_array().unwrap().len(), 1);
    assert_eq!(detail["synthesis"]["final_decision"], "escalate");

    // Metrics must not emit partial overlap or falsely credit cancelled reviewers.
    let metrics = order_up_controller::metrics_export::render_snapshot(&h.db.read_handle(), 0.0)
        .await
        .unwrap();
    assert!(
        !metrics
            .lines()
            .any(|l| l.starts_with("kitchen_review_overlap_total{")),
        "cancelled second-review must not emit overlap metrics:\n{metrics}"
    );
    assert!(
        !metrics
            .lines()
            .any(|l| l.starts_with("kitchen_review_pairing_verdicts_total{")),
        "cancelled primary and second-review must not be credited with verdicts:\n{metrics}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn early_escalate_from_primary_cancels_second_and_specialists_without_overlap() {
    let h = setup_harness_with_config(
        CoderBehavior::AddMultiDomainFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.state.join("mixed.toml");
            std::fs::write(&path, MIXED_POLICY).unwrap();
            cfg.agents_policy_file = Some(path);
            cfg.review_fanout = order_up_controller::ReviewFanoutPolicy {
                enabled: true,
                min_changed_files: 3,
                max_specialists: 3,
                ..order_up_controller::ReviewFanoutPolicy::default()
            };
        },
    )
    .await;

    let barrier = Arc::new(tokio::sync::Barrier::new(5));
    {
        let barrier = Arc::clone(&barrier);
        *h.paseo.review_hook.lock().unwrap() = Some(Arc::new(move |req| {
            let barrier = Arc::clone(&barrier);
            Box::pin(async move {
                tokio::time::timeout(Duration::from_secs(5), barrier.wait())
                    .await
                    .expect("all 5 review units must start concurrently");
                if req.role == "review" {
                    Some(Ok(json!({
                        "verdict": "escalate",
                        "findings": [{
                            "severity": "blocker",
                            "file": "src/auth.rs",
                            "line": 1,
                            "summary": "Primary reviewer detected auth bypass"
                        }],
                        "test_integrity": {
                            "weakened": false,
                            "hardcoded_or_special_cased": false,
                            "notes": "ok"
                        },
                        "within_task_scope": true
                    })))
                } else {
                    std::future::pending::<()>().await;
                    unreachable!()
                }
            })
        }));
    }

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = tokio::time::timeout(
        Duration::from_secs(10),
        run_until_stage(&h, &run_id, "needs_you", 16),
    )
    .await
    .expect("primary early escalation must cancel hung siblings promptly");
    assert_eq!(stage, "needs_you", "summary: {summary}");

    let role_agents = h.paseo.review_role_agent_ids.lock().unwrap().clone();
    let stopped = h.paseo.stopped_agents.lock().unwrap().clone();
    for cancelled_role in [
        "second-review",
        "review_specialist:security",
        "review_specialist:migrations",
        "review_specialist:test_integrity",
    ] {
        let aid = role_agents.get(cancelled_role).unwrap();
        assert!(
            stopped.contains(aid),
            "expected stop_agent for `{cancelled_role}`"
        );
    }
    assert!(!stopped.contains(role_agents.get("review").unwrap()));

    let review_rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
    assert_eq!(review_rounds.len(), 1);
    assert_eq!(review_rounds[0].outcome.as_deref(), Some("escalate"));
    let detail: Value = serde_json::from_str(review_rounds[0].detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["promoted_early"], true);
    assert_eq!(
        detail["cancelled_siblings"],
        json!([
            "second-review",
            "review_specialist:security",
            "review_specialist:migrations",
            "review_specialist:test_integrity"
        ])
    );
    assert_eq!(detail["primary"]["decision"], "escalate");
    assert!(detail.get("second_review").is_none());

    let metrics = order_up_controller::metrics_export::render_snapshot(&h.db.read_handle(), 0.0)
        .await
        .unwrap();
    assert!(
        metrics.lines().any(|l| {
            l.starts_with("kitchen_review_pairing_verdicts_total")
                && l.ends_with(
                    r#"role="review",independence="other-provider",verdict="escalate"} 1"#,
                )
        }),
        "expected primary escalate pairing metric:\n{metrics}"
    );
    assert!(
        !metrics
            .lines()
            .any(|l| l.starts_with("kitchen_review_overlap_total{")),
        "cancelled second-review must not emit overlap metrics:\n{metrics}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn review_specialists_skipped_on_routine_upkeep_unless_sensitive_or_pinned() {
    // 1. Routine non-security/non-migration dependency-update skips unpinned specialists.
    let h = setup_harness_with_config(
        CoderBehavior::AddRoutineUpkeepFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.review_fanout = order_up_controller::ReviewFanoutPolicy {
                enabled: true,
                min_changed_files: 3,
                max_specialists: 3,
                ..order_up_controller::ReviewFanoutPolicy::default()
            };
        },
    )
    .await;

    let issue = h.tracker.issues().await.unwrap().remove(0);
    let inserted =
        h.db.insert_run(order_up_db::InsertRunRequest {
            run_id: None,
            issue_id: issue.id,
            identifier: issue.identifier,
            title: "Bump dependency".to_owned(),
            instructions: "Update serde patch version.".to_owned(),
            fingerprint: "dep-update-upkeep-routine-1".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: h.controller.config().load_registry().targets["demo"].digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(json!({"inputs": {"kind": "dependency-update"}}).to_string()),
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "queued".to_owned(),
            initial_summary: "Queued mechanical dependency update.".to_owned(),
        })
        .await
        .unwrap();
    let run_id = inserted.run_id;

    let (stage, summary) = run_until_stage(&h, &run_id, "ready", 16).await;
    assert_eq!(stage, "ready", "summary: {summary}");
    assert_eq!(
        h.paseo.review_prompts.lock().unwrap().len(),
        1,
        "routine non-security dependency-update must skip unpinned review specialists"
    );
    close_writer(h.writer).await;

    // 2. Unpinned dependency-update touching security/migration files MUST still run
    //    Security and Migrations specialists (skipping only non-critical lenses).
    let h_sec = setup_harness_with_config(
        CoderBehavior::AddMultiDomainFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.review_fanout = order_up_controller::ReviewFanoutPolicy {
                enabled: true,
                min_changed_files: 3,
                max_specialists: 3,
                ..order_up_controller::ReviewFanoutPolicy::default()
            };
        },
    )
    .await;
    for role in ["review_specialist:security", "review_specialist:migrations"] {
        h_sec.paseo.set_role_verdict(
            role,
            json!({
                "verdict": "pass",
                "summary": "Clean",
                "findings": []
            }),
        );
    }

    let issue = h_sec.tracker.issues().await.unwrap().remove(0);
    let inserted = h_sec
        .db
        .insert_run(order_up_db::InsertRunRequest {
            run_id: None,
            issue_id: issue.id,
            identifier: issue.identifier,
            title: "Bump auth dependency".to_owned(),
            instructions: "Update auth crate and token schema.".to_owned(),
            fingerprint: "dep-update-upkeep-security-1".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: h_sec.controller.config().load_registry().targets["demo"].digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(json!({"inputs": {"kind": "dependency-update"}}).to_string()),
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "queued".to_owned(),
            initial_summary: "Queued security-touching dependency update.".to_owned(),
        })
        .await
        .unwrap();
    let run_id = inserted.run_id;

    let (stage, summary) = run_until_stage(&h_sec, &run_id, "ready", 16).await;
    assert_eq!(stage, "ready", "summary: {summary}");
    let roles: std::collections::BTreeSet<String> = h_sec
        .paseo
        .review_role_agent_ids
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert!(roles.contains("review"), "roles={roles:?}");
    assert!(
        roles.contains("review_specialist:security"),
        "security specialist must not be skipped on security-touching upkeep: roles={roles:?}"
    );
    assert!(
        roles.contains("review_specialist:migrations"),
        "migrations specialist must not be skipped on migration-touching upkeep: roles={roles:?}"
    );
    assert!(
        !roles.contains("review_specialist:test_integrity"),
        "non-critical test_integrity specialist should stay skipped on unpinned dependency-update: roles={roles:?}"
    );
    close_writer(h_sec.writer).await;

    // 3. Explicit target pin (`review_fanout.targets`) runs all matched specialists even
    //    on routine upkeep paths.
    let h_pin = setup_harness_with_config(
        CoderBehavior::AddRoutineUpkeepFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.review_fanout = order_up_controller::ReviewFanoutPolicy {
                enabled: true,
                min_changed_files: 3,
                max_specialists: 3,
                targets: vec!["demo".to_owned()],
                ..order_up_controller::ReviewFanoutPolicy::default()
            };
        },
    )
    .await;
    for role in [
        "review_specialist:concurrency",
        "review_specialist:test_integrity",
    ] {
        h_pin.paseo.set_role_verdict(
            role,
            json!({
                "verdict": "pass",
                "summary": "Clean",
                "findings": []
            }),
        );
    }

    let issue = h_pin.tracker.issues().await.unwrap().remove(0);
    let inserted = h_pin
        .db
        .insert_run(order_up_db::InsertRunRequest {
            run_id: None,
            issue_id: issue.id,
            identifier: issue.identifier,
            title: "Pinned dependency bump".to_owned(),
            instructions: "Update worker dependency.".to_owned(),
            fingerprint: "dep-update-upkeep-pinned-1".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: h_pin.controller.config().load_registry().targets["demo"].digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(json!({"inputs": {"kind": "dependency-update"}}).to_string()),
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "queued".to_owned(),
            initial_summary: "Queued target-pinned dependency update.".to_owned(),
        })
        .await
        .unwrap();
    let run_id = inserted.run_id;

    let (stage, summary) = run_until_stage(&h_pin, &run_id, "ready", 16).await;
    assert_eq!(stage, "ready", "summary: {summary}");
    let roles: std::collections::BTreeSet<String> = h_pin
        .paseo
        .review_role_agent_ids
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert!(roles.contains("review"), "roles={roles:?}");
    assert!(
        roles.contains("review_specialist:concurrency"),
        "target-pinned upkeep must run matched concurrency specialist: roles={roles:?}"
    );
    assert!(
        roles.contains("review_specialist:test_integrity"),
        "target-pinned upkeep must run matched test_integrity specialist: roles={roles:?}"
    );
    close_writer(h_pin.writer).await;
}

#[tokio::test]
async fn mandatory_second_review_panic_fails_closed_and_reconciles_worker_sessions() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.state.join("mixed.toml");
            std::fs::write(&path, MIXED_POLICY).unwrap();
            cfg.agents_policy_file = Some(path);
        },
    )
    .await;

    *h.paseo.review_hook.lock().unwrap() = Some(Arc::new(|req| {
        Box::pin(async move {
            if req.role == "second-review" {
                panic!("simulated mandatory second-review task panic");
            }
            None
        })
    }));

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "needs_you", 16).await;
    assert_eq!(stage, "needs_you", "summary: {summary}");
    assert!(
        summary.contains("Second-opinion review task did not complete."),
        "expected fail-closed second-review error in needs_you summary, got: {summary}"
    );
    assert!(
        h.db.rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty(),
        "panicked mandatory second-review must not record a passing review round"
    );

    // Neither primary nor panicked second-review may stay stuck in `running`.
    let sessions =
        h.db.read_handle()
            .run_worker_sessions(&run_id)
            .await
            .unwrap();
    let primary_row = sessions
        .iter()
        .find(|s| s.role == "review")
        .expect("missing primary review worker session");
    assert_eq!(primary_row.status, "done", "primary={primary_row:?}");
    let second_row = sessions
        .iter()
        .find(|s| s.role == "second-review")
        .expect("missing second-review worker session");
    assert_eq!(second_row.status, "failed", "second={second_row:?}");
    assert_eq!(second_row.outcome.as_deref(), Some("task_failed"));
    assert!(
        !sessions.iter().any(|s| s.status == "running"),
        "no review worker session may stay stuck in running: {sessions:?}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn security_specialist_routes_to_maple_from_agents_toml_policy() {
    let h = setup_harness_with_config(
        CoderBehavior::AddMultiDomainFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.state.join("maple-security.toml");
            std::fs::write(
                &path,
                r#"
version = 2
cooldown_hours = 4
enrolled = ["kitchen-codex", "kitchen-antigravity", "kitchen-maple"]

[defaults]
coder = ["kitchen-codex", "kitchen-antigravity", "kitchen-maple"]
reviewer = "other-provider"

[review_fanout]
enabled = true
min_changed_files = 1
lenses = ["security"]
wait_timeout = "8m"

[review_fanout.lens_providers]
security = ["kitchen-maple"]

[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.3-astra"]
review_model = "gpt-6.3-astra"

[providers.kitchen-antigravity]
adapter = "antigravity"
family = "google"
models = ["gemini-4-neon-high"]
review_model = "gemini-4-neon-high"

[providers.kitchen-maple]
adapter = "opencode"
family = "moonshotai"
models = ["maple/kimi-k3-1-pro", "maple/glm-5-3"]
review_model = "maple/kimi-k3-1-pro"

[providers.kitchen-maple.model_families]
"maple/glm-5-3" = "zai"
"#,
            )
            .unwrap();
            cfg.agents_policy_file = Some(path);
        },
    )
    .await;

    *h.paseo.custom_providers.lock().unwrap() = Some(vec![
        ProviderInfo {
            provider: "kitchen-codex".to_owned(),
            available: Some(true),
            extra: Map::new(),
        },
        ProviderInfo {
            provider: "kitchen-antigravity".to_owned(),
            available: Some(true),
            extra: Map::new(),
        },
        ProviderInfo {
            provider: "kitchen-maple".to_owned(),
            available: Some(true),
            extra: Map::new(),
        },
    ]);

    type DispatchedReview = (String, String, String, String);
    let dispatched: Arc<Mutex<Vec<DispatchedReview>>> = Arc::new(Mutex::new(Vec::new()));
    {
        let dispatched = Arc::clone(&dispatched);
        *h.paseo.review_hook.lock().unwrap() = Some(Arc::new(move |req| {
            dispatched.lock().unwrap().push((
                req.role.clone(),
                req.provider.clone(),
                req.model.clone(),
                req.mode.clone(),
            ));
            Box::pin(async { None })
        }));
    }

    h.paseo.set_role_verdict(
        "review",
        json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "ok"
            },
            "within_task_scope": true
        }),
    );
    h.paseo.set_role_verdict(
        "review_specialist:security",
        json!({
            "verdict": "pass",
            "summary": "No security issues",
            "findings": []
        }),
    );

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "ready", 16).await;
    assert_eq!(stage, "ready", "summary: {summary}");

    let calls = dispatched.lock().unwrap().clone();
    assert!(
        calls.iter().any(|(role, provider, model, mode)| {
            role == "review"
                && provider == "kitchen-antigravity"
                && model == "gemini-4-neon-high"
                && mode == "plan"
        }),
        "expected primary review on kitchen-antigravity, got: {calls:?}"
    );
    assert!(
        calls.iter().any(|(role, provider, model, mode)| {
            role == "review_specialist:security"
                && provider == "kitchen-maple"
                && model == "maple/kimi-k3-1-pro"
                && mode == "plan"
        }),
        "expected security specialist routed to kitchen-maple (plan mode), got: {calls:?}"
    );

    close_writer(h.writer).await;
}
