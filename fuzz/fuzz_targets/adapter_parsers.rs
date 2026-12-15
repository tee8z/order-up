#![no_main]

use libfuzzer_sys::fuzz_target;
use order_up_adapters::github::{
    TestOutcome, classify_ci_billing, classify_ci_runner_image, extract_step_test_names,
    parse_pr_url, parse_rfc3339_utc,
};
use order_up_adapters::paseo::classify_provider_failure;
use order_up_adapters::verifier::strip_ansi_and_bound_tail;

fuzz_target!(|data: &[u8]| {
    let cleaned = strip_ansi_and_bound_tail(data);
    assert!(cleaned.len() <= 12 * 1024);
    assert!(cleaned.lines().count() <= 200);
    assert!(!cleaned.chars().any(|c| c.is_control() && c != '\n' && c != '\t'));

    let text = String::from_utf8_lossy(data);
    if let Ok((repo, num)) = parse_pr_url(&text) {
        assert!(repo.contains('/'));
        assert!(num > 0);
    }
    let _ = parse_rfc3339_utc(&text);
    let _ = classify_ci_billing(&text);
    let start = parse_rfc3339_utc("2026-01-01T00:00:00Z").unwrap();
    let end = parse_rfc3339_utc("2026-01-01T01:00:00Z").unwrap();
    let _ = classify_ci_runner_image(data, start, end);
    let passed = extract_step_test_names(data, start, end, TestOutcome::Ok);
    let failed = extract_step_test_names(data, start, end, TestOutcome::Failed);
    assert!(passed.is_disjoint(&failed));
    if let Some((status, message)) = text.split_once('\0') {
        let _ = classify_provider_failure(status, message);
    } else {
        let _ = classify_provider_failure("error", &text);
    }
});
