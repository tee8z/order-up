#![no_main]

use std::path::{Component, Path};

use libfuzzer_sys::fuzz_target;
use order_up_board::source::Record;
use order_up_core::actor::{Actor, Decider, permits};
use order_up_core::amendments::canonical_json;
use order_up_verifier::candidate_paths::{bundle_name, identity, round_number, workspace};

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    if let Ok(actor) = Actor::parse(&text) {
        assert_eq!(Actor::parse(&actor.to_string()).unwrap(), actor);
        let _ = permits("agent", &actor.to_string());
    }
    if let Ok(decider) = Decider::parse(&text) {
        assert_eq!(Decider::parse(&decider.to_string()).unwrap(), decider);
    }

    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(data) {
        let _ = canonical_json(&val);
        let _ = Record::from_value(&val);
        let _ = identity(&val);
        let _ = round_number(&val);
        let _ = bundle_name(&val, "candidate");
        let _ = bundle_name(&val, "base");

        let root = Path::new("/var/lib/paseo-factory/checks");
        if let Ok(path) = workspace(root, &val, "verification", None) {
            assert!(path.starts_with(root));
            assert!(!path.components().any(|c| matches!(c, Component::ParentDir)));
        }
    }
});
