#![no_main]

use std::time::{Duration, Instant};

use libfuzzer_sys::fuzz_target;
use order_up_gate::watchdog::{
    HungTestDetector, MAX_TIMEOUT_SECONDS, format_duration, parse_duration_seconds,
    parse_optional_duration_seconds,
};

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    if let Ok(secs) = parse_duration_seconds(&text) {
        assert!((1..=MAX_TIMEOUT_SECONDS).contains(&secs));
        let formatted = format_duration(secs);
        assert_eq!(parse_duration_seconds(&formatted).unwrap(), secs);
    }
    if let Ok(Some(secs)) = parse_optional_duration_seconds(&text) {
        assert!((1..=MAX_TIMEOUT_SECONDS).contains(&secs));
    }

    let t0 = Instant::now();
    let mut detector = HungTestDetector::new(t0);
    // Feed in small chunks across multiple stream IDs to exercise partial-line buffering and stream caps.
    for (idx, chunk) in data.chunks(19).enumerate() {
        let now = t0 + Duration::from_millis((idx as u64).saturating_mul(50));
        detector.feed_stream((idx % 24) as u64, chunk, now);
    }
    if let Some(alert) = detector.check_hung(t0 + Duration::from_secs(600), Duration::from_secs(30)) {
        assert!(!alert.tests.is_empty());
        assert!(alert.tests.len() <= 128);
    }
});
