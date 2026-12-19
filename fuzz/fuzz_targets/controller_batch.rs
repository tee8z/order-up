#![no_main]

use libfuzzer_sys::fuzz_target;
use order_up_db::controller_events::{ObserverScope, decode_batch};
use serde_json::json;

fuzz_target!(|data: &[u8]| {
    if let Ok(batch) = decode_batch(data) {
        let _ = batch.authorize(ObserverScope::owner("k".into()));
    }
    // Also reach the scope checks from the first input, without a JSON corpus.
    let runs = &data[..data.len().min(32)];
    let rows: Vec<_> = runs
        .iter()
        .enumerate()
        .map(|(i, run)| {
            json!({
                "schema_version": 1, "observer": "gate", "kind": "point",
                "source_event_id": i.to_string(), "kitchen_id": "k", "repo": "org/app",
                "run_id": (run % 2).to_string(), "source_time_ns": 1
            })
        })
        .collect();
    let mut scope = ObserverScope::owner("k".into());
    scope.run_id = Some("0".into());
    let result =
        decode_batch(&serde_json::to_vec(&rows).unwrap()).and_then(|batch| batch.authorize(scope));
    assert_eq!(
        result.is_ok(),
        !runs.is_empty() && runs.iter().all(|r| r % 2 == 0)
    );
});
