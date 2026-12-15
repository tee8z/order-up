#![no_main]

use libfuzzer_sys::fuzz_target;
use order_up_controller::stages::{MANIFEST, parse_manifest};

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    if let Ok(plan1) = parse_manifest(Some(&text), None, Some(MANIFEST), None, None) {
        let plan2 = parse_manifest(Some(&text), None, Some(MANIFEST), None, None)
            .expect("manifest parsing must be deterministic");
        assert_eq!(plan1.hash, plan2.hash);
        assert_eq!(plan1.stage_order, plan2.stage_order);
        assert_eq!(plan1.phase_order, plan2.phase_order);
    }
});
