#![no_main]

use libfuzzer_sys::fuzz_target;
use order_up_gate::cleanup::{cgroup_events_empty, is_valid_gate_unit, run_cleanup};

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    let _ = cgroup_events_empty(&text);

    if is_valid_gate_unit(&text) {
        assert!(text.starts_with("lab-gate-"));
        assert!(text.ends_with(".service"));
        assert!(!text.contains('/'));
        assert!(!text.contains(".."));
    }

    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(data) {
        // Never panics; only the probe or properly authorized root caller succeeds.
        let _ = run_cleanup("nonexistent-fuzz-operator", &val);
    }
});
