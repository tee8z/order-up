use std::collections::BTreeSet;

use proptest::prelude::*;

use order_up_controller::integrity::protected_paths;
use order_up_controller::stages::{
    choose_manifest, glob_match, parse_manifest, stage_matches_paths, LEGACY_MANIFEST, MANIFEST,
    ORDERUP_MANIFEST,
};
use order_up_core::land_queue::{
    bisect_batch, can_carry_forward_review, plan_culprit, plan_land_batch, plan_speculative_train,
    resolve_speculative_train, CulpritPlan, LandQueueEntry, LandQueueState, SpeculativeLaneOutcome,
};

fn stage_name() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9-]{1,10}"
}

proptest! {
    #[test]
    fn choose_manifest_enforces_order_up_then_orderup_then_kitchen_precedence(
        has_order_up in any::<bool>(),
        has_orderup in any::<bool>(),
        has_kitchen in any::<bool>(),
    ) {
        let mut present = BTreeSet::new();
        if has_order_up { present.insert(MANIFEST); }
        if has_orderup { present.insert(ORDERUP_MANIFEST); }
        if has_kitchen { present.insert(LEGACY_MANIFEST); }

        let (chosen, ignored) = choose_manifest(&present);
        match (has_order_up, has_orderup, has_kitchen) {
            (true, _, _) => prop_assert_eq!(chosen, Some(MANIFEST)),
            (false, true, _) => prop_assert_eq!(chosen, Some(ORDERUP_MANIFEST)),
            (false, false, true) => prop_assert_eq!(chosen, Some(LEGACY_MANIFEST)),
            (false, false, false) => {
                prop_assert_eq!(chosen, None);
                prop_assert_eq!(ignored, None);
            }
        }
        if present.len() <= 1 {
            prop_assert_eq!(ignored, None);
        } else {
            prop_assert!(ignored.is_some());
        }
    }

    #[test]
    fn parse_manifest_preserves_non_alphabetical_stage_and_phase_order_and_hashes_deterministically(
        names in prop::collection::hash_set(stage_name(), 2..=5),
        phases in prop::collection::hash_set(stage_name(), 2..=4),
    ) {
        // Deliberately emit in reverse-sorted order so alphabetical sorting would visibly break it.
        let mut stage_names: Vec<String> = names.into_iter().collect();
        stage_names.sort();
        stage_names.reverse();

        let mut phase_names: Vec<String> = phases.into_iter().collect();
        phase_names.sort();
        phase_names.reverse();

        let mut doc = String::from("version = 2\n");
        for (idx, sname) in stage_names.iter().enumerate() {
            doc.push_str(&format!(
                "[stages.{sname}]\nname = \"{sname}\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\n"
            ));
            if idx == 0 {
                for pname in &phase_names {
                    doc.push_str(&format!(
                        "[stages.{sname}.phases.{pname}]\nname = \"{pname}\"\nargv = [\"true\"]\nmem_per_shard_gb = 1\njobs_per_shard = 1\nfixtures = \"checkout\"\n"
                    ));
                }
            }
        }

        let plan1 = parse_manifest(Some(&doc), None, Some(MANIFEST), None, None)
            .expect("valid manifest must parse");
        let plan2 = parse_manifest(Some(&doc), None, Some(MANIFEST), None, None)
            .expect("valid manifest must parse twice");

        prop_assert_eq!(&plan1.stage_order, &stage_names);
        prop_assert_eq!(
            plan1.phase_order.get(&stage_names[0]).unwrap(),
            &phase_names
        );
        prop_assert_eq!(&plan1.hash, &plan2.hash);
        prop_assert_eq!(plan1.hash.len(), 64);
        prop_assert!(plan1.hash.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn parse_manifest_never_panics_on_arbitrary_input(raw in "\\PC{0,512}") {
        let _ = parse_manifest(Some(&raw), None, Some(MANIFEST), None, None);
    }

    #[test]
    fn protected_paths_always_catches_manifests_and_workflows(
        workflow in "[a-z0-9_-]{1,16}",
        noise in prop::collection::vec("[a-z0-9_/.-]{1,24}", 0..=8),
    ) {
        let wf = format!(".github/workflows/{workflow}.yml");
        let mut all = noise;
        all.push(MANIFEST.to_string());
        all.push(ORDERUP_MANIFEST.to_string());
        all.push(LEGACY_MANIFEST.to_string());
        all.push(wf.clone());

        let flagged = protected_paths(&all);
        prop_assert!(flagged.contains(&MANIFEST.to_string()));
        prop_assert!(flagged.contains(&ORDERUP_MANIFEST.to_string()));
        prop_assert!(flagged.contains(&LEGACY_MANIFEST.to_string()));
        prop_assert!(flagged.contains(&wf));
    }

    #[test]
    fn glob_match_never_panics_and_matches_literal_and_prefix_doublestar(
        dir in "[a-z0-9_-]{1,8}",
        sub in prop::collection::vec("[a-z0-9_-]{1,8}", 0..=4),
        file in "[a-z0-9_-]{1,10}\\.[a-z]{1,4}",
        arbitrary_pat in "[a-z0-9_/*?.-]{0,48}",
    ) {
        let mut parts = vec![dir.clone()];
        parts.extend(sub);
        parts.push(file);
        let path = parts.join("/");

        prop_assert!(glob_match(&path, &path));
        let prefix = format!("{dir}/**");
        prop_assert!(glob_match(&prefix, &path));
        prop_assert!(glob_match("**", &path));
        let _ = glob_match(&arbitrary_pat, &path);
    }

    #[test]
    fn filter_stages_for_paths_partitions_without_loss_or_reordering(
        changed in prop::collection::vec("[a-z]{1,4}/[a-z]{1,6}\\.rs", 0..=5),
    ) {
        let stages = vec![
            (
                "unscoped".to_owned(),
                serde_json::json!({"name": "Unscoped", "trigger": ["verification"], "argv": ["true"]}),
            ),
            (
                "crates".to_owned(),
                serde_json::json!({"name": "Crates", "trigger": ["verification"], "argv": ["true"], "paths": ["a/**"]}),
            ),
            (
                "plugin".to_owned(),
                serde_json::json!({"name": "Plugin", "trigger": ["verification"], "argv": ["true"], "paths": ["b/**"]}),
            ),
        ];
        let mut selected = Vec::with_capacity(stages.len());
        let mut skipped = Vec::new();
        for (key, stage) in stages.clone() {
            if stage_matches_paths(&stage, &changed) {
                selected.push((key, stage));
            } else {
                skipped.push(key);
            }
        }
        prop_assert_eq!(selected.len() + skipped.len(), stages.len());
        // Unscoped stage always runs regardless of changed paths.
        prop_assert!(selected.iter().any(|(k, _)| k == "unscoped"));
        if changed.is_empty() {
            prop_assert!(skipped.is_empty());
        }
    }

    #[test]
    fn can_carry_forward_review_forbids_overlap_mismatch_and_manifests(
        pid_a in "[0-9a-f]{40}",
        pid_b in "[0-9a-f]{40}",
        file_a in "src/[a-z]{1,8}\\.rs",
        file_b in "docs/[a-z]{1,8}\\.md",
    ) {
        // Identical patch-id + strictly disjoint non-manifest files -> allowed.
        prop_assert!(can_carry_forward_review(
            &pid_a,
            &pid_a,
            std::slice::from_ref(&file_a),
            std::slice::from_ref(&file_b),
        ));
        // Any file overlap -> forbidden.
        prop_assert!(!can_carry_forward_review(
            &pid_a,
            &pid_a,
            std::slice::from_ref(&file_a),
            std::slice::from_ref(&file_a),
        ));
        // Any intervening manifest/lockfile touch -> forbidden.
        prop_assert!(!can_carry_forward_review(
            &pid_a,
            &pid_a,
            std::slice::from_ref(&file_a),
            &["Cargo.toml".to_owned()],
        ));
        // Different patch-ids -> forbidden.
        if pid_a != pid_b {
            prop_assert!(!can_carry_forward_review(
                &pid_a,
                &pid_b,
                std::slice::from_ref(&file_a),
                std::slice::from_ref(&file_b),
            ));
        }
    }

    #[test]
    fn plan_culprit_suspect_only_when_unique_and_in_scope(
        members in proptest::collection::vec(
            proptest::collection::vec("(src|docs|ci)/[a-z]{3,6}\\.rs", 0..3), 0..5),
        globs in proptest::option::of(proptest::collection::vec("(src|docs|ci)/\\*\\*", 1..3)),
        tests in proptest::collection::vec("[a-z]{3,6}::t", 0..3),
    ) {
        let plan = plan_culprit(globs.as_deref(), &tests, &members, glob_match);
        let in_scope: Vec<usize> = (0..members.len())
            .filter(|&i| match &globs {
                None => true,
                Some(g) => members[i].iter().any(|p| g.iter().any(|x| glob_match(x, p))),
            })
            .collect();
        match plan {
            CulpritPlan::Suspect(i) => {
                // Never a suspect for fewer than two members, and always in scope.
                prop_assert!(members.len() >= 2);
                prop_assert!(in_scope.contains(&i));
                if in_scope.len() > 1 {
                    // Multi-candidate suspects require a test-name match.
                    prop_assert!(!tests.is_empty());
                }
            }
            CulpritPlan::Bisect => {
                // Unique in-scope member of a real batch is never missed.
                prop_assert!(!(members.len() >= 2 && in_scope.len() == 1));
            }
        }
    }

    #[test]
    fn bisect_and_plan_land_batch_preserve_order_and_strictly_shrink(
        n in 0usize..=8,
        batch_size in 0usize..=6,
    ) {
        let entries: Vec<LandQueueEntry> = (0..n)
            .map(|i| LandQueueEntry {
                id: (i + 1) as i64,
                repository: "example/demo".to_owned(),
                target_id: "demo".to_owned(),
                pr_number: (i + 1) as u64,
                pr_url: format!("https://github.com/example/demo/pull/{}", i + 1),
                branch: format!("feat/p{i}"),
                base_branch: "main".to_owned(),
                queued_head: format!("{i:040x}"),
                rebased_head: None,
                patch_id: None,
                run_id: None,
                state: LandQueueState::Queued,
                reason: String::new(),
                failing_checks: Vec::new(),
                failure_card: None,
                batch_id: None,
                queued_by: "operator".to_owned(),
                queued_at: "2026-12-11T00:00:00+00:00".to_owned(),
                updated_at: "2026-12-11T00:00:00+00:00".to_owned(),
                depends_on_pr: None,
                stack_base: None,
            })
            .collect();
        let planned = plan_land_batch(&entries, batch_size);
        let expected_len = n.min(batch_size.max(1));
        prop_assert_eq!(planned.len(), expected_len);
        for (pos, idx) in planned.iter().enumerate() {
            prop_assert_eq!(*idx, pos);
        }
        if n < 2 {
            prop_assert!(bisect_batch(&entries).is_none());
        } else {
            let (left, right) = bisect_batch(&entries).expect("n >= 2 must split");
            prop_assert!(!left.is_empty());
            prop_assert!(!right.is_empty());
            prop_assert!(left.len() < n);
            prop_assert!(right.len() < n);
            prop_assert_eq!(left.len() + right.len(), n);
        }
    }

    #[test]
    fn resolve_speculative_train_strictly_partitions_lanes_and_only_dequeues_failures(
        tags in prop::collection::vec(0u8..=3u8, 0..=8),
    ) {
        let outcomes: Vec<SpeculativeLaneOutcome> = tags
            .iter()
            .map(|&t| match t {
                0 => SpeculativeLaneOutcome::Passed,
                1 => SpeculativeLaneOutcome::Failed {
                    stage: "unit".into(),
                    tail: "err".into(),
                },
                2 => SpeculativeLaneOutcome::Cancelled,
                _ => SpeculativeLaneOutcome::Errored("io".into()),
            })
            .collect();
        let res = resolve_speculative_train(&outcomes);
        let n = outcomes.len();

        // `promote_indices` is always a contiguous prefix 0..k of `Passed` lanes.
        for (pos, &idx) in res.promote_indices.iter().enumerate() {
            prop_assert_eq!(idx, pos);
            prop_assert!(matches!(outcomes[idx], SpeculativeLaneOutcome::Passed));
        }

        // `dequeue_index` is only set for an explicit `Failed` lane right after the passing prefix.
        if let Some(bad) = res.dequeue_index {
            prop_assert_eq!(bad, res.promote_indices.len());
            let is_failed = matches!(outcomes[bad], SpeculativeLaneOutcome::Failed { .. });
            prop_assert!(is_failed);
        }

        // Every lane index 0..n appears in exactly one bucket.
        let mut seen = BTreeSet::new();
        for &i in &res.promote_indices {
            prop_assert!(seen.insert(i));
        }
        if let Some(bad) = res.dequeue_index {
            prop_assert!(seen.insert(bad));
        }
        for &i in &res.invalidate_indices {
            prop_assert!(seen.insert(i));
        }
        prop_assert_eq!(seen.len(), n);
        if n > 0 {
            prop_assert_eq!(*seen.first().unwrap(), 0);
            prop_assert_eq!(*seen.last().unwrap(), n - 1);
        }
    }

    #[test]
    fn plan_speculative_train_respects_cap_and_order(
        n in 0usize..=10,
        max_lanes in 0usize..=12,
    ) {
        let entries: Vec<LandQueueEntry> = (0..n)
            .map(|i| LandQueueEntry {
                id: (i + 1) as i64,
                repository: "example/demo".to_owned(),
                target_id: "demo".to_owned(),
                pr_number: (i + 1) as u64,
                pr_url: format!("https://github.com/example/demo/pull/{}", i + 1),
                branch: format!("feat/s{i}"),
                base_branch: "main".to_owned(),
                queued_head: format!("{i:040x}"),
                rebased_head: None,
                patch_id: None,
                run_id: None,
                state: LandQueueState::Queued,
                reason: String::new(),
                failing_checks: Vec::new(),
                failure_card: None,
                batch_id: None,
                queued_by: "operator".to_owned(),
                queued_at: "2026-12-11T00:00:00+00:00".to_owned(),
                updated_at: "2026-12-11T00:00:00+00:00".to_owned(),
                depends_on_pr: None,
                stack_base: None,
            })
            .collect();
        let planned = plan_speculative_train(&entries, max_lanes);
        prop_assert_eq!(planned.len(), n.min(max_lanes.max(1)));
        for (pos, &idx) in planned.iter().enumerate() {
            prop_assert_eq!(idx, pos);
        }
    }
}
