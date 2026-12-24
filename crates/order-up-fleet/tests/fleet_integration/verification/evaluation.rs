use super::*;
use order_up_fleet::engine::verification::evaluation::{Coverage, ShadowEvaluation};

// Two verified decisions on distinct days. The selected model is second.
// A replay also has all three scores and must never enter any denominator.
const SCORED: &str = r#"
UPDATE rounds SET started='2026-12-20T09:55:05+00:00',finished='2026-12-20T09:55:05+00:00'
WHERE kind='coder_assignment' AND run_id IN ('pass','fail','replay');
UPDATE rounds SET started=replace(started,'12-20','12-19'),finished=replace(finished,'12-20','12-19')
WHERE run_id='pass';
UPDATE rounds SET detail=json_set(detail,
  '$.routing.selected_index',1,
  '$.routing.candidates',json('[{"adapter":"other","model":"m-2"},{"adapter":"codex","model":"m-1"}]'),
  '$.routing.shadow',json_object('model','first_full_failure_beta_v1','status','overlap',
    'scores',json_array(json_object('observations',30,'failure_probability',0.9),
      json_object('observations',18,'failure_probability',CASE run_id WHEN 'pass' THEN 0.2 ELSE 0.6 END))),
  '$.routing.learning',json_object('version',1,'fleet_version',7,'age_seconds',5,
    'scored_at',unixepoch(started),
    'window_end',unixepoch(started,'start of day'),
    'calibration','unvalidated','scores',json_array(null,
      json_object('fleet_observations',18,'fleet_probability',0.4,
        'combined_probability',CASE run_id WHEN 'pass' THEN 0.3 ELSE 0.5 END))))
WHERE kind='coder_assignment' AND run_id IN ('pass','fail','replay');
UPDATE verifier_stage_receipts SET recorded_at=replace(recorded_at,'12-20','12-19') WHERE run_id='pass';
"#;

async fn report(state: &FleetAppState) -> Option<ShadowEvaluation> {
    state
        .shadow_evaluation_for(
            "tok-alpha",
            &source("alice").kitchen_id,
            "org/alpha",
            &enrolled(),
        )
        .await
        .unwrap()
}

fn close(actual: f64, expected: f64) {
    assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
}

#[tokio::test]
async fn paired_scores_follow_selected_verified_outcomes_and_live_withdrawals() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    amend(root, "alice", 2, SCORED).await;
    let (_, state) = learning_state(root, datetime!(2026-12-21 00:00 UTC)).await;
    let first = report(&state).await.unwrap();
    assert_eq!(report(&state).await.unwrap(), first);
    let all = &first.overall;
    assert_eq!(all.verified, 2);
    assert_eq!(
        all.local,
        Coverage {
            scored: 2,
            abstained: 0
        }
    );
    assert_eq!(all.local, all.fleet);
    assert_eq!(all.local, all.combined);
    let paired = all.paired.as_ref().unwrap();
    assert_eq!((paired.observations, paired.failures), (2, 1));
    close(paired.local.brier, 0.10);
    close(paired.fleet.brier, 0.26);
    close(paired.combined.brier, 0.17);
    close(paired.combined.mean_probability, 0.4);
    assert_eq!(first.by_day.len(), 2);
    let day = datetime!(2026-12-19 00:00 UTC).unix_timestamp();
    let pass = first.by_day[&day].paired.as_ref().unwrap();
    assert_eq!((pass.observations, pass.failures), (1, 0));
    close(pass.local.brier, 0.04);

    let mut policy = enrolled_policy();
    policy.learning_grants[0]
        .withdrawn_runs
        .insert("pass".into());
    set_policy(root, &policy);
    let remaining = report(&state).await.unwrap();
    assert_eq!(remaining.overall.verified, 1);
    assert!(!remaining.by_day.contains_key(&day));
    close(remaining.overall.paired.unwrap().combined.brier, 0.25);
    policy.learning_grants[0].cohorts.clear();
    set_policy(root, &policy);
    assert!(report(&state).await.is_none());
    let mut denied = enrolled_policy();
    denied.tokens[0].allowed_repos.clear();
    set_policy(root, &denied);
    assert!(report(&state).await.is_none());
}

#[tokio::test]
async fn abstentions_do_not_change_training_or_bias_the_paired_sample() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    let (engine, state) = learning_state(root, datetime!(2026-12-21 00:00 UTC)).await;
    let legacy = report(&state).await.unwrap().overall;
    assert_eq!(legacy.verified, 2);
    assert!(legacy.paired.is_none());
    assert_eq!(legacy.local.abstained, 2);
    assert_eq!(legacy.fleet.abstained, 2);

    amend(root, "alice", 2, SCORED).await;
    amend(
        root,
        "alice",
        3,
        r#"
        UPDATE rounds SET detail=json_set(detail,
            '$.routing.shadow.status','insufficient_history',
            '$.routing.shadow.scores[1].observations',4,
            '$.routing.shadow.scores[1].failure_probability',null,
            '$.routing.learning.scores[1].local_probability',0.1)
        WHERE kind='coder_assignment' AND run_id='pass';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(
        all.local,
        Coverage {
            scored: 1,
            abstained: 1
        }
    );
    assert_eq!(all.fleet.scored, 2);
    assert_eq!(all.combined.scored, 2);
    let paired = all.paired.unwrap();
    assert_eq!((paired.observations, paired.failures), (1, 1));
    close(paired.local.brier, 0.16);
    close(paired.fleet.brier, 0.36);
    close(paired.combined.brier, 0.25);

    amend(root, "alice", 4, r#"
        UPDATE rounds SET detail=json_set(detail,'$.routing.learning.scores[1].combined_probability',1.1)
        WHERE kind='coder_assignment' AND run_id='fail';
        UPDATE rounds SET detail=json_set(detail,'$.routing.learning.scores[1].fleet_probability','0.4')
        WHERE kind='coder_assignment' AND run_id='pass';
    "#).await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(all.local.scored, 1);
    assert_eq!(all.fleet.scored, 1);
    assert_eq!(all.combined.abstained, 2);
    assert!(all.paired.is_none());
    let counts = state
        .verification_counts_for(
            "tok-alpha",
            &source("alice").kitchen_id,
            "org/alpha",
            &cohort(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!((counts.observations, counts.failures), (2, 1));
}

#[tokio::test]
async fn incompatible_or_disjoint_scores_cannot_form_a_pair() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    amend(root, "alice", 2, SCORED).await;
    let (engine, state) = learning_state(root, datetime!(2026-12-21 00:00 UTC)).await;
    amend(
        root,
        "alice",
        3,
        r#"
        UPDATE rounds SET detail=json_set(detail,'$.routing.learning.version',2)
        WHERE kind='coder_assignment' AND run_id='pass';
        UPDATE rounds SET detail=json_set(detail,'$.routing.shadow.model','other')
        WHERE kind='coder_assignment' AND run_id='fail';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(
        all.local,
        Coverage {
            scored: 1,
            abstained: 1
        }
    );
    assert_eq!(all.fleet, all.local);
    assert_eq!(all.combined, all.local);
    assert!(all.paired.is_none());

    amend(
        root,
        "alice",
        4,
        r#"
        UPDATE rounds SET detail=json_remove(detail,'$.routing.shadow.scores[0]')
        WHERE kind='coder_assignment' AND run_id='pass';
        UPDATE rounds SET detail=json_set(detail,'$.routing.learning.age_seconds',120)
        WHERE kind='coder_assignment' AND run_id='fail';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(
        all.local,
        Coverage {
            scored: 0,
            abstained: 2
        }
    );
    assert_eq!(all.fleet, all.local);
    assert_eq!(all.combined, all.local);
    assert!(all.paired.is_none());
}

#[tokio::test]
async fn fleet_window_is_bound_to_the_decision_even_across_midnight() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    amend(root, "alice", 2, SCORED).await;
    let (engine, state) = learning_state(root, datetime!(2026-12-21 00:00 UTC)).await;
    // The pass cites a window after verification. The failure was assigned
    // yesterday but cites today's window, before verification yet after selection.
    amend(
        root,
        "alice",
        3,
        r#"
        UPDATE rounds SET detail=json_set(detail,'$.routing.learning.window_end',
            unixepoch('2026-12-20T00:00:00+00:00'))
        WHERE kind='coder_assignment' AND run_id='pass';
        UPDATE rounds SET started='2026-12-19T23:59:05+00:00',finished='2026-12-19T23:59:05+00:00',
            detail=json_set(detail,'$.routing.learning.scored_at',unixepoch('2026-12-19T23:59:05+00:00'))
        WHERE kind='coder_assignment' AND run_id='fail';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(all.local.scored, 2);
    assert_eq!(all.fleet.abstained, 2);
    assert_eq!(all.combined.abstained, 2);
    assert!(all.paired.is_none());

    // Correcting the window restores only the crossing decision. The other
    // record is missing its window entirely, despite a plausible age.
    amend(
        root,
        "alice",
        4,
        r#"
        UPDATE rounds SET detail=json_remove(detail,'$.routing.learning.window_end')
        WHERE kind='coder_assignment' AND run_id='pass';
        UPDATE rounds SET detail=json_set(detail,'$.routing.learning.window_end',
            unixepoch(started,'start of day'))
        WHERE kind='coder_assignment' AND run_id='fail';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(all.fleet.scored, 1);
    let paired = all.paired.unwrap();
    assert_eq!((paired.observations, paired.failures), (1, 1));

    // Even with the right UTC boundary, the reported age cannot put the
    // snapshot before that boundary. An assignment after verification is invalid.
    amend(root, "alice", 5, r#"
        UPDATE rounds SET started='2026-12-19T00:00:02+00:00',finished='2026-12-19T00:00:02+00:00',
            detail=json_set(detail,'$.routing.learning.scored_at',unixepoch('2026-12-19T00:00:02+00:00'))
        WHERE kind='coder_assignment' AND run_id='fail';
        UPDATE rounds SET started='2026-12-19T10:01:05+00:00',finished='2026-12-19T10:01:05+00:00',
            detail=json_set(detail,'$.routing.learning.window_end',unixepoch(started,'start of day'))
        WHERE kind='coder_assignment' AND run_id='pass';
    "#).await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(all.local.scored, 1);
    assert_eq!(all.fleet.abstained, 2);
    assert_eq!(all.combined.abstained, 2);
    assert!(all.paired.is_none());
}

#[tokio::test]
async fn insufficient_history_can_only_score_when_another_candidate_is_sparse() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    amend(root, "alice", 2, SCORED).await;
    let (engine, state) = learning_state(root, datetime!(2026-12-21 00:00 UTC)).await;
    amend(
        root,
        "alice",
        3,
        r#"
        UPDATE rounds SET detail=json_set(detail,'$.routing.shadow.status','insufficient_history')
        WHERE kind='coder_assignment' AND run_id IN ('pass','fail');
        UPDATE rounds SET detail=json_set(detail,
            '$.routing.shadow.scores[0].observations',4,
            '$.routing.shadow.scores[0].failure_probability',null)
        WHERE kind='coder_assignment' AND run_id='pass';
        UPDATE rounds SET detail=json_set(json_remove(detail,
            '$.routing.candidates[0]','$.routing.shadow.scores[0]','$.routing.learning.scores[0]'),
            '$.routing.selected_index',0)
        WHERE kind='coder_assignment' AND run_id='fail';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(
        all.local,
        Coverage {
            scored: 1,
            abstained: 1
        }
    );
    assert_eq!(all.fleet.scored, 2);
    assert_eq!(all.combined.scored, 2);
    let paired = all.paired.unwrap();
    assert_eq!((paired.observations, paired.failures), (1, 0));
    close(paired.local.brier, 0.04);
    // A valid single-candidate forecast must still participate.
    amend(
        root,
        "alice",
        4,
        r#"
        UPDATE rounds SET detail=json_set(detail,'$.routing.shadow.status','score_only')
        WHERE kind='coder_assignment' AND run_id='fail';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.paired.unwrap().observations, 2);
}

#[tokio::test]
async fn ranked_and_overlap_require_support_for_every_candidate() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    amend(root, "alice", 2, SCORED).await;
    let (engine, state) = learning_state(root, datetime!(2026-12-21 00:00 UTC)).await;
    // Both selected forecasts are supported. Only the unselected alternative is sparse.
    amend(
        root,
        "alice",
        3,
        r#"
        UPDATE rounds SET detail=json_set(detail,
            '$.routing.shadow.status','ranked','$.routing.shadow.recommended_index',1)
        WHERE kind='coder_assignment' AND run_id='pass';
        UPDATE rounds SET detail=json_set(detail,
            '$.routing.shadow.scores[0].observations',4,
            '$.routing.shadow.scores[0].failure_probability',null)
        WHERE kind='coder_assignment' AND run_id IN ('pass','fail');
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(all.local.abstained, 2);
    assert_eq!(all.fleet.scored, 2);
    assert_eq!(all.combined.scored, 2);
    assert!(all.paired.is_none());

    // Once support is restored, a malformed probability still invalidates
    // the overlap pool. The ranked pool is valid again.
    amend(root, "alice", 4, r#"
        UPDATE rounds SET detail=json_set(detail,
            '$.routing.shadow.scores[0].observations',30,
            '$.routing.shadow.scores[0].failure_probability',CASE run_id WHEN 'pass' THEN 0.9 ELSE '0.9' END)
        WHERE kind='coder_assignment' AND run_id IN ('pass','fail');
    "#).await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.local.scored, 1);
    let pair = all.paired.unwrap();
    assert_eq!((pair.observations, pair.failures), (1, 0));

    // An out-of-range recommendation and a non-object alternative must
    // each abstain without aborting evaluation of the verified labels.
    amend(
        root,
        "alice",
        5,
        r#"
        UPDATE rounds SET detail=json_set(detail,'$.routing.shadow.recommended_index',2)
        WHERE kind='coder_assignment' AND run_id='pass';
        UPDATE rounds SET detail=json_set(detail,'$.routing.shadow.scores[0]','invalid')
        WHERE kind='coder_assignment' AND run_id='fail';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(all.local.abstained, 2);
    assert_eq!(all.fleet.scored, 2);
    assert!(all.paired.is_none());
}

#[tokio::test]
async fn snapshot_alignment_uses_scoring_time_instead_of_writer_time() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    setup_learning(root).await;
    amend(root, "alice", 2, SCORED).await;
    let (engine, state) = learning_state(root, datetime!(2026-12-21 00:00 UTC)).await;
    // At 09:55:05 an age of four seconds implies an invalid 09:55:01 snapshot.
    // The other decision used a valid snapshot, then waited a second to commit.
    amend(
        root,
        "alice",
        3,
        r#"
        UPDATE rounds SET detail=json_set(detail,'$.routing.learning.age_seconds',4)
        WHERE kind='coder_assignment' AND run_id='pass';
        UPDATE rounds SET started='2026-12-20T09:55:06+00:00',finished='2026-12-20T09:55:06+00:00'
        WHERE kind='coder_assignment' AND run_id='fail';
    "#,
    )
    .await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.verified, 2);
    assert_eq!(all.local.scored, 2);
    assert_eq!(
        all.fleet,
        Coverage {
            scored: 1,
            abstained: 1
        }
    );
    assert_eq!(all.combined, all.fleet);
    let pair = all.paired.unwrap();
    assert_eq!((pair.observations, pair.failures), (1, 1));

    // A missing timestamp cannot be inferred from the writer. A timestamp
    // after verification cannot supply a prospective forecast.
    amend(root, "alice", 4, r#"
        UPDATE rounds SET detail=json_remove(detail,'$.routing.learning.scored_at')
        WHERE kind='coder_assignment' AND run_id='fail';
        UPDATE rounds SET started='2026-12-19T10:00:00+00:00',finished='2026-12-19T10:00:00+00:00',
            detail=json_set(detail,'$.routing.learning.scored_at',unixepoch('2026-12-19T10:00:04+00:00'))
        WHERE kind='coder_assignment' AND run_id='pass';
    "#).await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    assert_eq!(all.local.scored, 2);
    assert_eq!(all.fleet.abstained, 2);
    assert_eq!(all.combined.abstained, 2);
    assert!(all.paired.is_none());

    // Idle-coder selection can happen inside the writer transaction. Its
    // timestamp can therefore precede scoring by a second.
    amend(root, "alice", 5, r#"
        UPDATE rounds SET started='2026-12-19T09:55:03+00:00',finished='2026-12-19T09:55:03+00:00',
            detail=json_set(detail,'$.routing.learning.scored_at',unixepoch('2026-12-19T09:55:04+00:00'))
        WHERE kind='coder_assignment' AND run_id='pass';
    "#).await;
    engine.sync_once().await.unwrap();
    let all = report(&state).await.unwrap().overall;
    let pair = all.paired.unwrap();
    assert_eq!((pair.observations, pair.failures), (1, 0));
}
