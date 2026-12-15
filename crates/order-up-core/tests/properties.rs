use proptest::prelude::*;

use order_up_core::actor::{is_valid_actor_name, permits, Actor, Decider};
use order_up_core::amendments::canonical_json;
use order_up_core::delivery::OrderRunsOverview;
use order_up_core::digest::{
    filter_fleet_snapshot, repo_allowed, ActivityDigest, DigestItem, DigestWindowSummary,
    FleetLandQueueItem, FleetReplicaHealth, FleetReplicaStatus, FleetSnapshot,
    DIGEST_SCHEMA_VERSION, FLEET_SCHEMA_VERSION,
};
use order_up_core::format_epoch_seconds;
use order_up_core::kinds::{station_type, type_of_stage, STATION_TYPES};
use order_up_core::land_queue::{
    decide_blocked_child, would_create_stack_cycle, LandQueueState, ParentPrState, StackDecision,
};
use order_up_core::test_health::{
    decide_flaky_retry, FlakyRetryDecision, TestHealthCounts, TestHealthEntry, TestHealthReport,
    TestHealthStatus, MAX_FLAKY_RETRIES,
};
use std::collections::{BTreeMap, BTreeSet};
use time::macros::datetime;

fn valid_actor_name() -> impl Strategy<Value = String> {
    "[A-Za-z0-9][A-Za-z0-9._-]{0,31}"
}

fn arb_actor() -> impl Strategy<Value = Actor> {
    prop_oneof![
        Just(Actor::Owner),
        Just(Actor::Agent(None)),
        valid_actor_name().prop_map(|n| Actor::Agent(Some(n))),
        valid_actor_name().prop_map(Actor::Person),
    ]
}

fn arb_decider() -> impl Strategy<Value = Decider> {
    prop_oneof![
        Just(Decider::Controller),
        Just(Decider::Agent),
        Just(Decider::Owner),
        valid_actor_name().prop_map(Decider::Person),
    ]
}

proptest! {
    #[test]
    fn flaky_retry_is_bounded_and_needs_every_failure_flaky(
        names in prop::collection::vec("[a-z]{1,6}::[a-z]{1,6}", 0..6),
        flaky_mask in prop::collection::vec(any::<bool>(), 6),
        used in 0u32..6,
        max in 0u32..6,
    ) {
        let health = |t: &str| {
            let idx = t.bytes().map(usize::from).sum::<usize>() % flaky_mask.len();
            if flaky_mask[idx] { TestHealthStatus::Flaky } else { TestHealthStatus::Healthy }
        };
        let decision = decide_flaky_retry(&names, health, used, max);
        if decision == FlakyRetryDecision::Retry {
            prop_assert!(!names.is_empty());
            prop_assert!(names.iter().all(|n| health(n) == TestHealthStatus::Flaky));
            prop_assert!(used < max.min(MAX_FLAKY_RETRIES));
        }
        if !names.is_empty() && names.iter().all(|n| health(n) == TestHealthStatus::Flaky)
            && used < max.min(MAX_FLAKY_RETRIES)
        {
            prop_assert_eq!(decision, FlakyRetryDecision::Retry);
        }
    }

    #[test]
    fn actor_parse_display_round_trips(actor in arb_actor()) {
        let rendered = actor.to_string();
        let reparsed = Actor::parse(&rendered).expect("valid actor must re-parse");
        prop_assert_eq!(reparsed, actor);
    }

    #[test]
    fn decider_parse_display_round_trips(decider in arb_decider()) {
        let rendered = decider.to_string();
        let reparsed = Decider::parse(&rendered).expect("valid decider must re-parse");
        prop_assert_eq!(reparsed, decider);
    }

    #[test]
    fn actor_parse_never_accepts_invalid_names_or_control_chars(raw in "\\PC*") {
        if let Ok(parsed) = Actor::parse(&raw) {
            prop_assert_eq!(parsed.to_string(), raw);
            match parsed {
                Actor::Owner | Actor::Agent(None) => {}
                Actor::Agent(Some(ref n)) | Actor::Person(ref n) => {
                    prop_assert!(is_valid_actor_name(n));
                }
            }
        }
    }

    #[test]
    fn permits_enforces_owner_supremacy_and_person_isolation(
        decider in arb_decider(),
        actor in arb_actor(),
    ) {
        let d_str = decider.to_string();
        let a_str = actor.to_string();
        let allowed = permits(&d_str, &a_str);
        match (&decider, &actor) {
            (_, Actor::Owner) => prop_assert!(allowed, "owner must always be permitted"),
            (Decider::Controller, _) => prop_assert!(!allowed, "only owner may override controller"),
            (Decider::Owner, _) => prop_assert!(!allowed, "non-owner cannot decide owner station"),
            (Decider::Agent, Actor::Agent(_)) => prop_assert!(allowed),
            (Decider::Agent, Actor::Person(_)) => prop_assert!(!allowed),
            (Decider::Person(dp), Actor::Person(ap)) => prop_assert_eq!(allowed, dp == ap),
            (Decider::Person(_), Actor::Agent(_)) => prop_assert!(!allowed),
        }
    }

    #[test]
    fn format_epoch_seconds_never_panics_and_produces_iso8601(epoch in any::<f64>()) {
        if let Some(formatted) = format_epoch_seconds(epoch) {
            prop_assert!(epoch.is_finite());
            prop_assert!(formatted.ends_with("+00:00"), "got {formatted}");
            prop_assert!(formatted.contains('T'), "got {formatted}");
        }
    }

    #[test]
    fn format_epoch_seconds_valid_modern_range_always_succeeds(secs in 0i64..=4_102_444_800i64, frac in 0.0f64..0.9999f64) {
        let formatted = format_epoch_seconds(secs as f64 + frac).expect("valid modern epoch");
        prop_assert_eq!(formatted.len(), 25);
        prop_assert!(formatted.ends_with("+00:00"));
    }

    #[test]
    fn classify_stage_is_total_and_bounded(stage in ".*") {
        let cls = OrderRunsOverview::classify_stage(&stage);
        prop_assert!(matches!(cls, "done" | "merged" | "closed" | "cancelled" | "needs_call" | "active"));
    }

    #[test]
    fn canonical_json_is_key_order_independent(
        k1 in "[a-z]{1,8}",
        k2 in "[a-z]{1,8}",
        v1 in any::<i64>(),
        v2 in any::<i64>(),
    ) {
        prop_assume!(k1 != k2);
        let mut a = serde_json::Map::new();
        a.insert(k1.clone(), serde_json::json!(v1));
        a.insert(k2.clone(), serde_json::json!(v2));
        let mut b = serde_json::Map::new();
        b.insert(k2, serde_json::json!(v2));
        b.insert(k1, serde_json::json!(v1));
        prop_assert_eq!(
            canonical_json(&serde_json::Value::Object(a)),
            canonical_json(&serde_json::Value::Object(b))
        );
    }

    #[test]
    fn fleet_snapshot_acl_filter_is_strictly_fail_closed(
        item_repos in proptest::collection::vec(prop_oneof![Just(None), "[a-z]{2,6}/[a-z]{2,6}".prop_map(Some)], 0..16),
        allowed_list in proptest::collection::vec("[a-z]{2,6}/[a-z]{2,6}", 0..8),
    ) {
        let now = datetime!(2026-12-12 12:00:00 UTC);
        let allowed: BTreeSet<String> = allowed_list.into_iter().collect();

        let items: Vec<DigestItem> = item_repos.iter().enumerate().map(|(idx, repo)| DigestItem {
            source: format!("dev{idx}"),
            run_id: format!("run-{idx}"),
            target_id: format!("t{idx}"),
            repository: repo.clone(),
            identifier: format!("LAB-{idx}"),
            title: format!("Task {idx}"),
            stage: "coding".to_owned(),
            pr_url: None,
            created: "2026-12-12T11:00:00+00:00".to_owned(),
            updated: "2026-12-12T11:30:00+00:00".to_owned(),
            active: true,
            needs_you: false,
        }).collect();

        let land_queue: Vec<FleetLandQueueItem> = item_repos.iter().enumerate().filter_map(|(idx, repo)| {
            repo.as_ref().map(|r| FleetLandQueueItem {
                source: format!("dev{idx}"),
                repository: r.clone(),
                pr_number: idx as u64 + 1,
                pr_url: format!("https://github.com/{r}/pull/{}", idx + 1),
                branch: "feat/x".to_owned(),
                base_branch: "main".to_owned(),
                state: LandQueueState::Queued,
                batch_id: None,
                run_id: Some(format!("run-{idx}")),
                queued_by: format!("dev{idx}"),
                queued_at: "2026-12-12T11:00:00+00:00".to_owned(),
                updated_at: "2026-12-12T11:30:00+00:00".to_owned(),
            })
        }).collect();

        let tests: Vec<TestHealthEntry> = item_repos.iter().enumerate().filter_map(|(idx, repo)| {
            repo.as_ref().map(|r| TestHealthEntry {
                repository: r.clone(),
                test_name: format!("test_{idx}"),
                health_status: TestHealthStatus::Flaky,
                pass_count: 1,
                fail_count: 1,
                flake_count: 1,
                hung_count: 0,
                distinct_heads_failed: 1,
                last_outcome: "flaky".to_owned(),
                last_observed: "2026-12-12T11:30:00+00:00".to_owned(),
                last_head: None,
                last_url: None,
                open_flake_issue: None,
            })
        }).collect();

        let replicas: Vec<FleetReplicaStatus> = item_repos.iter().enumerate().map(|(idx, repo)| FleetReplicaStatus {
            dev_id: format!("dev{idx}"),
            owner: None,
            host_alias: None,
            last_txid: Some(1),
            last_synced_at: Some("2026-12-12T11:59:00+00:00".to_owned()),
            lag_secs: Some(60),
            health: FleetReplicaHealth::Healthy,
            last_error: None,
            repositories: repo.iter().cloned().collect(),
        }).collect();

        let snap = FleetSnapshot {
            schema_version: FLEET_SCHEMA_VERSION,
            observed_at: "2026-12-12T12:00:00+00:00".to_owned(),
            window_hours: 24,
            digest: ActivityDigest {
                schema_version: DIGEST_SCHEMA_VERSION,
                host_alias: None,
                public_url: None,
                observed_at: "2026-12-12T12:00:00+00:00".to_owned(),
                window_hours: 24,
                sources: (0..item_repos.len()).map(|i| format!("dev{i}")).collect(),
                active_count: items.len(),
                needs_you_count: 0,
                stage_counts: BTreeMap::new(),
                window_summary: DigestWindowSummary::default(),
                items,
            },
            land_queue,
            test_health: TestHealthReport {
                window_days: 14,
                repository: None,
                query: None,
                counts: TestHealthCounts { healthy: 0, flaky: tests.len(), broken: 0, unknown: 0 },
                tests,
            },
            replicas,
        };

        let filtered = filter_fleet_snapshot(&snap, now, 24, Some(&allowed));
        for item in &filtered.digest.items {
            prop_assert!(repo_allowed(item.repository.as_deref(), Some(&allowed)));
        }
        for lq in &filtered.land_queue {
            prop_assert!(repo_allowed(Some(&lq.repository), Some(&allowed)));
        }
        for th in &filtered.test_health.tests {
            prop_assert!(repo_allowed(Some(&th.repository), Some(&allowed)));
        }
        for rep in &filtered.replicas {
            prop_assert!(!rep.repositories.is_empty());
            for r in &rep.repositories {
                prop_assert!(repo_allowed(Some(r), Some(&allowed)));
            }
        }
        if allowed.is_empty() {
            prop_assert!(filtered.digest.items.is_empty());
            prop_assert!(filtered.land_queue.is_empty());
            prop_assert!(filtered.test_health.tests.is_empty());
            prop_assert!(filtered.replicas.is_empty());
        }
    }
}

#[test]
fn station_types_stage_ownership_is_disjoint_and_invertible() {
    let mut seen = std::collections::HashSet::new();
    for info in STATION_TYPES {
        assert_eq!(station_type(info.id), Some(info));
        for &stage in info.waiting.iter().chain(info.at.iter()) {
            assert!(
                seen.insert(stage),
                "stage {stage} owned by multiple station types"
            );
            assert_eq!(type_of_stage(stage), Some(info.id));
        }
    }
}

fn arb_queue_state() -> impl Strategy<Value = Option<LandQueueState>> {
    prop_oneof![
        Just(None),
        Just(Some(LandQueueState::Queued)),
        Just(Some(LandQueueState::Rebasing)),
        Just(Some(LandQueueState::Verifying)),
        Just(Some(LandQueueState::WaitingChecks)),
        Just(Some(LandQueueState::Merging)),
        Just(Some(LandQueueState::Blocked)),
        Just(Some(LandQueueState::Merged)),
        Just(Some(LandQueueState::Dequeued)),
        Just(Some(LandQueueState::Cancelled)),
    ]
}

fn arb_parent_pr() -> impl Strategy<Value = ParentPrState> {
    prop_oneof![
        Just(ParentPrState::Open),
        Just(ParentPrState::Merged),
        Just(ParentPrState::Closed),
        Just(ParentPrState::Unknown),
    ]
}

proptest! {
    #[test]
    fn blocked_child_decision_invariants(pr in 1u64..10_000, q in arb_queue_state(), g in arb_parent_pr()) {
        let d = decide_blocked_child(pr, q, g, true);
        let needle = format!("#{pr}");
        let merged = q == Some(LandQueueState::Merged) || g == ParentPrState::Merged;
        let closed = g == ParentPrState::Closed;
        let cancelled = q == Some(LandQueueState::Cancelled);
        match d {
            StackDecision::Resume => prop_assert!(merged),
            StackDecision::Dequeue { reason } => {
                prop_assert!(!merged && (closed || cancelled));
                prop_assert!(reason.contains(&needle));
            }
            StackDecision::Wait { reason } => {
                prop_assert!(!merged && !closed && !cancelled);
                prop_assert!(reason.contains(&needle));
            }
        }
        // A merely dequeued/unqueued parent on an open PR never dequeues or resumes the child.
        if matches!(q, None | Some(LandQueueState::Dequeued)) && matches!(g, ParentPrState::Open | ParentPrState::Unknown) {
            let waits = matches!(decide_blocked_child(pr, q, g, true), StackDecision::Wait { .. });
            prop_assert!(waits);
        }
    }

    #[test]
    fn stack_cycle_check_never_admits_cycles(parents in proptest::collection::vec(0u64..8, 8), child in 0u64..8, parent in 0u64..8) {
        // Build an acyclic forest: node i may only depend on a smaller node.
        let edges: Vec<(u64, u64)> = parents
            .iter()
            .enumerate()
            .filter(|(i, p)| **p < *i as u64)
            .map(|(i, p)| (i as u64, *p))
            .collect();
        if !would_create_stack_cycle(&edges, child, parent) {
            let mut next = edges.clone();
            next.retain(|(c, _)| *c != child);
            next.push((child, parent));
            // Following parents from any node must terminate without revisiting.
            for start in 0u64..8 {
                let mut cur = start;
                let mut steps = 0;
                while let Some((_, p)) = next.iter().find(|(c, _)| *c == cur) {
                    cur = *p;
                    steps += 1;
                    prop_assert!(steps <= 9, "cycle admitted");
                }
            }
        }
    }
}
