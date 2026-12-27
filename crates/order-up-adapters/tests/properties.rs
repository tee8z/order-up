use std::io::Write;

use proptest::prelude::*;
use tempfile::NamedTempFile;

use order_up_adapters::github::{
    classify_ci_billing, classify_ci_runner_image, extract_step_test_names, parse_pr_url,
    parse_rfc3339_utc, TestOutcome,
};
use order_up_adapters::paseo::classify_provider_failure;
use order_up_adapters::verifier::{
    parse_control_record, strip_ansi_and_bound_tail, VerifierPhase, VerifierRequest,
};

proptest! {
    #[test]
    fn parse_pr_url_round_trips_valid_github_urls(
        owner in "[a-zA-Z0-9][a-zA-Z0-9-]{0,20}",
        repo in "[a-zA-Z0-9][a-zA-Z0-9._-]{0,23}",
        number in prop_oneof![1u64..1_000_000u64, 1u64..=u64::MAX],
        trailing_slash in any::<bool>(),
    ) {
        let slash = if trailing_slash { "/" } else { "" };
        let url = format!("https://github.com/{owner}/{repo}/pull/{number}{slash}");
        let (parsed_repo, parsed_num) = parse_pr_url(&url).unwrap();
        prop_assert_eq!(parsed_repo, format!("{owner}/{repo}").to_ascii_lowercase());
        prop_assert_eq!(parsed_num, number);
    }

    #[test]
    fn parse_pr_url_and_rfc3339_never_panic_on_arbitrary_input(raw in "\\PC{0,160}") {
        if let Ok((repo, num)) = parse_pr_url(&raw) {
            prop_assert!(repo.contains('/'));
            prop_assert!(num > 0);
        }
        let _ = parse_rfc3339_utc(&raw);
    }

    #[test]
    fn strip_ansi_and_bound_tail_respects_line_and_byte_caps_and_strips_controls(
        raw in prop::collection::vec(any::<u8>(), 0..32_768),
    ) {
        let cleaned = strip_ansi_and_bound_tail(&raw);
        prop_assert!(cleaned.len() <= 12 * 1024);
        prop_assert!(cleaned.lines().count() <= 200);
        prop_assert!(!cleaned.chars().any(|c| c.is_control() && c != '\n' && c != '\t'));
    }

    #[test]
    fn ci_and_provider_classifiers_never_panic(
        status in "\\PC{0,32}",
        message in "\\PC{0,256}",
    ) {
        let start = parse_rfc3339_utc("2026-01-01T00:00:00Z").unwrap();
        let end = parse_rfc3339_utc("2026-01-01T01:00:00Z").unwrap();
        let _ = classify_ci_billing(&message);
        let _ = classify_ci_runner_image(message.as_bytes(), start, end);
        let _ = classify_provider_failure(&status, &message);
        let passed = extract_step_test_names(message.as_bytes(), start, end, TestOutcome::Ok);
        let failed = extract_step_test_names(message.as_bytes(), start, end, TestOutcome::Failed);
        // A test name cannot have sole outcome both Ok and Failed in the same window.
        prop_assert!(passed.is_disjoint(&failed));
    }

    #[test]
    fn parse_control_record_rejects_mismatched_exit_code_and_never_panics(
        raw in prop::collection::vec(any::<u8>(), 0..512),
        exit_code in -5i32..=10i32,
    ) {
        let mut log = NamedTempFile::new().unwrap();
        writeln!(log, "sample log line").unwrap();
        let req = VerifierRequest {
            head: "a".repeat(40),
            phase: VerifierPhase::Verification,
            target_id: Some("order-up".into()),
            expected_stages: vec![],
            part: None,
            browser: None,
            attempt: Some(1),
            round: Some(1),
            generation: Some(1),
            result_format: None,
            payload: serde_json::Map::new(),
        };
        let res = parse_control_record(&raw, log.as_file_mut(), 0, 16, &req, exit_code);
        if let Ok(evidence) = res {
            prop_assert_eq!(evidence.passed, exit_code == 0);
        }
    }
}
