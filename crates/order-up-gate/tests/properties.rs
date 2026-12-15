use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use serde_json::{Map, Value, json};

use order_up_gate::cleanup::{cgroup_events_empty, is_valid_gate_unit};
use order_up_gate::history::{
    COMMAND_LIMIT, LABEL_LIMIT, NAME_LIMIT, PATH_LIMIT, clip, describe, redacted, shlex_join,
    shlex_quote,
};
use order_up_gate::slots::{
    BACKGROUND_JOBS, BACKGROUND_MEMORY_GB, MAX_GATES, MAX_SHARDS, SHARED_MAX_GB, SHARED_MAX_JOBS,
    SHARED_RESERVE_GB, SMALL_JOBS, SMALL_MEMORY_GB, StageContract, conflicts, fits_shared,
    fnmatchcase, gate_admission, shape_request, small_request, validate_policy,
};
use order_up_gate::watchdog::{
    HungTestDetector, MAX_TIMEOUT_SECONDS, format_duration, parse_duration_seconds,
    parse_optional_duration_seconds,
};

fn secret_token() -> impl Strategy<Value = String> {
    // High-entropy token without shell/value delimiter characters.
    "[A-Za-z0-9_.-]{10,36}".prop_filter("avoid trivial substrings", |s| {
        !s.contains("***") && !s.starts_with('-')
    })
}

fn claim_map(
    project: Option<String>,
    lane: &str,
    mem_gb: usize,
    jobs: usize,
    locks: Vec<String>,
) -> Map<String, Value> {
    let mut m = Map::new();
    if let Some(p) = project {
        m.insert("project".into(), Value::String(p));
    }
    m.insert("lane".into(), Value::String(lane.into()));
    m.insert("mem_gb".into(), json!(mem_gb));
    m.insert("jobs".into(), json!(jobs));
    m.insert("locks".into(), json!(locks));
    m
}

fn arb_claim() -> impl Strategy<Value = Map<String, Value>> {
    (
        prop::option::of(prop_oneof![
            Just("alpha".to_string()),
            Just("beta".to_string()),
            Just("gamma".to_string()),
        ]),
        prop_oneof![Just("ordinary"), Just("background"), Just("exclusive"),],
        1usize..=12,
        1usize..=16,
        prop::collection::vec(
            prop_oneof![
                Just("/wt/a".to_string()),
                Just("/wt/b".to_string()),
                Just("/wt/c".to_string()),
                Just("@project-fixtures:alpha".to_string()),
            ],
            0..=3,
        ),
    )
        .prop_map(|(p, lane, mem, jobs, locks)| claim_map(p, lane, mem, jobs, locks))
}

proptest! {
    #[test]
    fn secret_values_never_leak_through_redaction(secret in secret_token()) {
        let forms: Vec<Vec<String>> = vec![
            vec!["env".into(), format!("API_TOKEN={secret}"), "cargo".into(), "test".into()],
            vec!["tool".into(), format!("--token={secret}")],
            vec!["tool".into(), "--password".into(), secret.clone()],
            vec!["git".into(), "clone".into(), format!("https://user:{secret}@github.com/o/r")],
            vec!["curl".into(), "-H".into(), format!("Authorization: Bearer {secret}")],
            vec!["curl".into(), "-H".into(), format!("X-Api-Key: {secret}")],
            vec!["curl".into(), "-u".into(), format!("user:{secret}")],
            vec!["nix".into(), "build".into(), "--option".into(), "extra-access-tokens".into(), secret.clone()],
            vec!["bash".into(), "-c".into(), format!("GH_TOKEN=\"{secret}\" cargo test")],
        ];

        for argv in forms {
            // Check the entire command before clipping. Calling describe here would
            // spawn Git for every form of every generated token.
            let cmd = shlex_join(&redacted(&argv));
            prop_assert!(
                !cmd.contains(&secret),
                "secret {secret:?} leaked in redacted command {cmd:?} from argv={argv:?}"
            );
        }
    }

    #[test]
    fn describe_bounds_lengths_and_strips_control_chars(
        argv in prop::collection::vec("\\PC{0,80}", 0..=20),
        label in prop::option::of("\\PC{0,160}"),
        caller in prop::option::of("\\PC{0,260}"),
        paseo_agent in prop::option::of("\\PC{0,260}"),
        paseo_pw in "\\PC{8,32}",
    ) {
        let mut env = HashMap::new();
        env.insert("PASEO_PASSWORD".to_string(), paseo_pw);
        if let Some(ref a) = paseo_agent {
            env.insert("PASEO_AGENT_ID".to_string(), a.clone());
        }
        let desc = describe(
            &argv,
            Path::new("/tmp/workspace"),
            &env,
            caller.as_deref(),
            label.as_deref(),
        );
        let cmd = desc["command"].as_str().unwrap();
        prop_assert!(cmd.chars().count() <= COMMAND_LIMIT);
        prop_assert!(!cmd.chars().any(char::is_control));

        if let Some(l) = desc["label"].as_str() {
            prop_assert!(l.chars().count() <= LABEL_LIMIT);
            prop_assert!(!l.chars().any(char::is_control));
        }
        if let Some(c) = desc["cwd"].as_str() {
            prop_assert!(c.chars().count() <= PATH_LIMIT);
            prop_assert!(!c.chars().any(char::is_control));
        }
        if let Some(ca) = desc["caller"].as_str() {
            prop_assert!(ca.chars().count() <= NAME_LIMIT);
            prop_assert!(!ca.chars().any(char::is_control));
        }
        if let Some(pa) = desc["paseo_agent"].as_str() {
            prop_assert!(pa.chars().count() <= NAME_LIMIT);
            prop_assert!(!pa.chars().any(char::is_control));
        }
        let _ = redacted(&argv);
        let _ = clip(cmd, 32);
        let _ = shlex_quote(cmd);
    }

    #[test]
    fn fnmatchcase_invariants_and_panic_freedom(
        text in "\\PC{0,32}",
        pattern in "[a-zA-Z0-9*?\\[\\]!-]{0,24}",
    ) {
        prop_assert!(fnmatchcase(&text, "*"));
        let qmarks = "?".repeat(text.chars().count());
        prop_assert!(fnmatchcase(&text, &qmarks));
        if !text.contains(['*', '?', '[']) {
            prop_assert!(fnmatchcase(&text, &text));
        }
        let _ = fnmatchcase(&text, &pattern);
    }

    #[test]
    fn conflicts_is_symmetric(a in arb_claim(), b in arb_claim()) {
        prop_assert_eq!(conflicts(&a, &b), conflicts(&b, &a));
    }

    #[test]
    fn fits_shared_never_violates_pool_limits_or_lane_rules(
        req in arb_claim(),
        active in prop::collection::vec(arb_claim(), 0..=4),
    ) {
        if fits_shared(&req, &active) {
            prop_assert!(active.len() < MAX_GATES);
            prop_assert_ne!(req["lane"].as_str(), Some("exclusive"));
            let active_mem: usize = active.iter().map(|i| i["mem_gb"].as_u64().unwrap() as usize).sum();
            let active_jobs: usize = active.iter().map(|i| i["jobs"].as_u64().unwrap() as usize).sum();
            let req_mem = req["mem_gb"].as_u64().unwrap() as usize;
            let req_jobs = req["jobs"].as_u64().unwrap() as usize;
            prop_assert!(active_mem + req_mem <= SHARED_MAX_GB);
            prop_assert!(active_jobs + req_jobs <= SHARED_MAX_JOBS);

            let bg_active = active.iter().any(|i| i["lane"].as_str() == Some("background"));
            if req["lane"].as_str() == Some("background") {
                prop_assert!(!bg_active);
            }
            if req["lane"].as_str() == Some("ordinary") && bg_active {
                prop_assert!(small_request(&req));
                prop_assert!(req_mem <= SMALL_MEMORY_GB && req_jobs <= SMALL_JOBS);
            }
        }
    }

    #[test]
    fn shape_request_respects_bounds_and_shard_cap(
        mem_per_shard in prop::option::of(1usize..=32),
        jobs_per_shard in prop::option::of(1usize..=24),
        shardable in any::<bool>(),
        pool_mem in 1usize..=64,
        pool_jobs in 1usize..=64,
        used_mem_frac in 0usize..=64,
        used_jobs_frac in 0usize..=64,
    ) {
        let free_mem = pool_mem.saturating_sub(used_mem_frac.min(pool_mem));
        let free_jobs = pool_jobs.saturating_sub(used_jobs_frac.min(pool_jobs));
        let stage = StageContract {
            mem_per_shard_gb: mem_per_shard,
            jobs_per_shard,
            shardable,
            shard_blocked_by: false,
            exclusive: false,
        };
        if let Ok((shards, mem, jobs)) = shape_request(&stage, free_mem, free_jobs, pool_mem, pool_jobs) {
            prop_assert!((1..=MAX_SHARDS).contains(&shards));
            prop_assert!(mem <= pool_mem);
            prop_assert!(jobs <= pool_jobs);
            if (free_mem, free_jobs) != (pool_mem, pool_jobs) {
                prop_assert!(mem <= free_mem);
                prop_assert!(jobs <= free_jobs);
            }
        }
    }

    #[test]
    fn small_hosts_never_enable_shared_lanes(
        cores in 1usize..=32,
        total_mem in 1usize..=SHARED_RESERVE_GB,
        req_mem in 1usize..=8,
        req_jobs in 1usize..=8,
        ordinary in any::<bool>(),
        background in any::<bool>(),
    ) {
        let stage = StageContract {
            mem_per_shard_gb: Some(req_mem),
            jobs_per_shard: Some(req_jobs),
            ..Default::default()
        };
        let res = gate_admission(&stage, ordinary, background, Some((cores, total_mem)), &[]);
        if background {
            prop_assert!(res.is_err());
        } else {
            let adm = res.unwrap();
            prop_assert_eq!(adm["lane"].as_str(), Some("exclusive"));
        }
    }

    #[test]
    fn background_admission_rejects_oversized_budgets(
        req_mem in 1usize..=20,
        req_jobs in 1usize..=20,
    ) {
        let stage = StageContract {
            mem_per_shard_gb: Some(req_mem),
            jobs_per_shard: Some(req_jobs),
            ..Default::default()
        };
        let res = gate_admission(&stage, false, true, Some((24, 31)), &[]);
        if req_mem > BACKGROUND_MEMORY_GB || req_jobs > BACKGROUND_JOBS {
            prop_assert!(res.is_err());
        } else {
            let adm = res.unwrap();
            prop_assert_eq!(adm["lane"].as_str(), Some("background"));
        }
    }

    #[test]
    fn gate_unit_validator_rejects_path_traversal_and_non_gate_names(raw in "\\PC*") {
        if is_valid_gate_unit(&raw) {
            prop_assert!(raw.starts_with("lab-gate-"));
            prop_assert!(raw.ends_with(".service"));
            prop_assert!(!raw.contains('/'));
            prop_assert!(!raw.contains(".."));
            prop_assert!(!raw.contains('\0'));
        }
    }

    #[test]
    fn policy_and_cgroup_parsers_never_panic(raw in "\\PC{0,256}") {
        if let Ok(val) = toml::from_str::<toml::Value>(&raw) {
            let _ = validate_policy(&val);
        }
        let _ = cgroup_events_empty(&raw);
        let _ = parse_duration_seconds(&raw);
        let _ = parse_optional_duration_seconds(&raw);
    }

    #[test]
    fn watchdog_duration_format_and_parse_round_trip(secs in 1u64..=MAX_TIMEOUT_SECONDS) {
        let formatted = format_duration(secs);
        prop_assert_eq!(parse_duration_seconds(&formatted).unwrap(), secs);
        prop_assert_eq!(parse_optional_duration_seconds(&formatted).unwrap(), Some(secs));
        prop_assert_eq!(parse_duration_seconds(&secs.to_string()).unwrap(), secs);
    }

    #[test]
    fn watchdog_duration_rejects_zero_and_above_max(extra in 1u64..=100_000u64) {
        prop_assert!(parse_duration_seconds("0").is_err());
        prop_assert!(parse_duration_seconds("0s").is_err());
        let too_large = (MAX_TIMEOUT_SECONDS + extra).to_string();
        prop_assert!(parse_duration_seconds(&too_large).is_err());
        prop_assert!(parse_optional_duration_seconds(&too_large).is_err());
        for off in ["0", "0s", "0m", "0h", "off", "OFF", "none", "disabled"] {
            prop_assert_eq!(parse_optional_duration_seconds(off).unwrap(), None);
        }
    }

    #[test]
    fn hung_test_detector_never_panics_and_clears_completed_tests(
        test_name in "[a-z_]{3,20}::[a-z_]{3,20}",
        noise in prop::collection::vec(any::<u8>(), 0..512),
        grace_secs in 1u64..=600u64,
    ) {
        let t0 = Instant::now();
        let mut detector = HungTestDetector::new(t0);
        detector.feed(&noise, t0);
        detector.feed(b"\n", t0);
        // Flag one test via libtest slow warning; before grace it must not fire, at grace it must fire.
        let warn_line = format!("test {test_name} has been running for over 60 seconds\n");
        let t1 = t0 + Duration::from_secs(1);
        detector.feed(warn_line.as_bytes(), t1);
        let grace = Duration::from_secs(grace_secs);
        prop_assert!(detector.check_hung(t1 + grace - Duration::from_millis(1), grace).is_none());
        let alert = detector.check_hung(t1 + grace, grace);
        prop_assert!(alert.is_some());
        prop_assert!(alert.unwrap().tests.iter().any(|t| t == &test_name));

        // Finishing the test clears the flag so check_hung returns None.
        let ok_line = format!("test {test_name} ... ok\n");
        detector.feed(ok_line.as_bytes(), t1 + Duration::from_secs(2));
        prop_assert!(detector.check_hung(t1 + grace + Duration::from_secs(10), grace).is_none());
    }
}
