use super::*;
use order_up_core::fleet_learning::{Estimate, DAY, WINDOW};
use uuid::Uuid;

pub(super) const NOW: i64 = WINDOW + DAY;

pub(super) fn snapshot(version: u64) -> Snapshot {
    Snapshot {
        schema: 1,
        channel: Uuid::new_v4(),
        version,
        estimator: "first_full_failure_beta_v1".into(),
        calibration: "unvalidated".into(),
        valid_from: NOW,
        expires: NOW + PERIOD * 2,
        window_start: NOW - WINDOW,
        window_end: NOW,
        estimates: vec![Estimate {
            cohort: LearningCohort {
                target: "alpha".into(),
                profile_hash: "profile".into(),
                stage_hash: "manifest".into(),
                task_kind: "implement".into(),
                adapter: "codex".into(),
                model: "m1".into(),
            },
            sample: Support::Available(Sample {
                observations: 10,
                failures: 3,
            }),
        }],
    }
}

fn comparison(cache: &Cache, history: &[CoderOutcomes]) -> Option<Comparison> {
    cache.prepare(
        Scope {
            repository: "org/project",
            target: "alpha",
            profile_hash: "profile",
            stage_hash: "manifest",
            task_kind: "implement",
        },
        &AgentPolicy::default(),
        &[AgentActor {
            provider: "codex".into(),
            model: "m1".into(),
        }],
        Some(history),
    )
}

#[test]
fn continuous_updates_reach_both_cold_and_mature_kitchens() {
    let cache = Cache::default();
    assert!(comparison(&cache, &[]).is_none());
    let mut next = snapshot(1);
    let history = [CoderOutcomes {
        provider: "codex".into(),
        model: "m1".into(),
        observations: 500,
        failures: 50,
    }];
    let local = 51.0 / 502.0;
    let mut previous = None;
    for (version, failures) in [(1, 3), (3, 7), (4, 4), (5, 6)] {
        next.version = version;
        next.estimates[0].sample = Support::Available(Sample {
            observations: 10,
            failures,
        });
        cache.replace("org/project", &next, NOW, Instant::now());
        let cold = comparison(&cache, &[]).unwrap().scores(NOW).unwrap();
        let cold = &cold["scores"][0];
        assert_eq!(cold["combined_probability"], cold["fleet_probability"]);
        assert!(cold["local_probability"].is_null());
        let mature = comparison(&cache, &history).unwrap().scores(NOW).unwrap();
        assert_eq!(mature["fleet_version"], version);
        let score = &mature["scores"][0];
        let combined = score["combined_probability"].as_f64().unwrap();
        assert!(combined > local && combined < score["fleet_probability"].as_f64().unwrap());
        assert_ne!(previous, Some(combined));
        previous = Some(combined);
        assert!(!mature.to_string().contains(&next.channel.to_string()));
        assert!(mature.get("recommended_index").is_none());
    }
}

#[test]
fn queued_decision_reads_the_latest_replacement_and_preserves_candidate_order() {
    let cache = Cache::default();
    let mut next = snapshot(1);
    cache.replace("org/project", &next, NOW, Instant::now());
    let pool = [
        AgentActor {
            provider: "codex".into(),
            model: "other".into(),
        },
        AgentActor {
            provider: "codex".into(),
            model: "m1".into(),
        },
    ];
    let prepare = |history| {
        cache.prepare(
            Scope {
                repository: "org/project",
                target: "alpha",
                profile_hash: "profile",
                stage_hash: "manifest",
                task_kind: "implement",
            },
            &AgentPolicy::default(),
            &pool,
            history,
        )
    };
    // A local read failure must not be confused with a new kitchen.
    assert!(prepare(None).is_none());
    let pending = prepare(Some(&[])).unwrap();
    next.version = 3;
    next.estimates[0].sample = Support::Available(Sample {
        observations: 10,
        failures: 7,
    });
    cache.replace("org/project", &next, NOW, Instant::now());
    let scores = pending.scores(NOW + 5).unwrap();
    assert_eq!(scores["scored_at"], NOW + 5);
    assert_eq!(scores["age_seconds"], 5);
    assert_eq!(scores["fleet_version"], 3);
    assert!(scores["scores"][0].is_null());
    assert_eq!(scores["scores"][1]["combined_probability"], 8.0 / 12.0);
    assert!(scores.get("selected_index").is_none());
}

#[test]
fn fresh_supported_consensus_gets_more_weight_than_stale_sparse_or_conflicting_data() {
    let local = Sample {
        observations: 100,
        failures: 30,
    };
    let weight = |n, f, age| {
        blend(
            Some(&local),
            &Sample {
                observations: n,
                failures: f,
            },
            age,
        )["fleet_weight"]
            .as_f64()
            .unwrap()
    };
    let fresh = weight(20, 6, 0);
    assert!(fresh > weight(10, 3, 0));
    assert!(fresh > weight(20, 6, PERIOD));
    assert!(fresh > weight(20, 17, 0));
    assert!(fresh <= 20.0 / 120.0);
}

#[tokio::test(start_paused = true)]
async fn queued_assignment_rechecks_grant_and_both_expiry_clocks() {
    let cache = Cache::default();
    let repo = "org/project";
    let live = snapshot(1);
    cache.replace(repo, &live, NOW, Instant::now());
    let pending = comparison(&cache, &[]).unwrap();
    cache.invalidate(repo);
    assert!(pending.scores(NOW).is_none());
    cache.replace(repo, &live, NOW, Instant::now());
    assert!(comparison(&cache, &[])
        .unwrap()
        .scores(live.expires)
        .is_none());
    assert!(comparison(&cache, &[]).unwrap().scores(NOW).is_none());
    let newer = snapshot(2);
    cache.replace(repo, &newer, NOW, Instant::now());
    assert!(comparison(&cache, &[]).unwrap().scores(NOW).is_some());
    tokio::time::advance(std::time::Duration::from_secs((2 * PERIOD) as u64)).await;
    assert!(comparison(&cache, &[]).unwrap().scores(NOW).is_none());
}

#[test]
fn suppressed_and_unrelated_cohorts_never_supply_a_score() {
    let cache = Cache::default();
    let mut live = snapshot(1);
    cache.replace("other/project", &live, NOW, Instant::now());
    assert!(comparison(&cache, &[]).is_none());
    for field in 0..7 {
        let mut candidate = live.clone();
        let c = &mut candidate.estimates[0].cohort;
        match field {
            0 => c.target.push('x'),
            1 => c.profile_hash.push('x'),
            2 => c.stage_hash.push('x'),
            3 => c.task_kind.push('x'),
            4 => c.adapter.push('x'),
            5 => c.model.push('x'),
            _ => candidate.estimates[0].sample = Support::Suppressed,
        }
        cache.replace("org/project", &candidate, NOW, Instant::now());
        assert!(comparison(&cache, &[]).unwrap().scores(NOW).is_none());
    }
    live.version += 1;
    cache.replace("org/project", &live, NOW, Instant::now());
    assert!(comparison(&cache, &[]).unwrap().scores(NOW).unwrap()["scores"][0].is_object());
}
