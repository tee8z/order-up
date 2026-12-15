use std::path::{Component, Path};

use proptest::prelude::*;
use serde_json::{json, Value};
use uuid::Uuid;

use order_up_verifier::candidate_paths::{bundle_name, identity, round_number, workspace};

proptest! {
    #[test]
    fn workspace_always_stays_strictly_inside_root_without_parent_traversal(
        run_bytes in any::<[u8; 16]>(),
        attempt in 1i64..=3,
        round in prop::option::of(1i64..=10_000),
        generation in prop::option::of(2i64..=100),
        phase in prop_oneof![
            Just("verification"),
            Just("quick"),
            Just("extended"),
        ],
    ) {
        let rid = Uuid::from_bytes(run_bytes).hyphenated().to_string();
        let mut req = json!({ "run_id": rid, "attempt": attempt });
        if let Some(r) = round {
            req["round"] = json!(r);
        }
        if let Some(g) = generation {
            req["generation"] = json!(g);
        }

        let root = Path::new("/var/lib/paseo-factory/checks");
        let res = workspace(root, &req, phase, None);
        if generation.is_some() && !matches!(phase, "quick" | "verification") {
            prop_assert!(res.is_err());
        } else {
            let path = res.expect("valid workspace request must resolve");
            prop_assert!(path.starts_with(root));
            prop_assert!(!path.components().any(|c| matches!(c, Component::ParentDir)));
            let rel = path.strip_prefix(root).unwrap();
            let parts: Vec<_> = rel.components().collect();
            prop_assert_eq!(parts.len(), 2);
        }
    }

    #[test]
    fn identity_and_round_reject_out_of_range_and_booleans(
        run_bytes in any::<[u8; 16]>(),
        bad_attempt in prop_oneof![i64::MIN..=0, 4..=i64::MAX],
        bad_round in i64::MIN..=0,
        bool_val in any::<bool>(),
    ) {
        let rid = Uuid::from_bytes(run_bytes).hyphenated().to_string();
        let req_bad_attempt = json!({ "run_id": rid, "attempt": bad_attempt });
        let req_bool_attempt = json!({ "run_id": rid, "attempt": bool_val });
        let req_bad_round = json!({ "round": bad_round });
        let req_bool_round = json!({ "round": bool_val });
        prop_assert!(identity(&req_bad_attempt).is_err());
        prop_assert!(identity(&req_bool_attempt).is_err());
        prop_assert!(round_number(&req_bad_round).is_err());
        prop_assert!(round_number(&req_bool_round).is_err());
    }

    #[test]
    fn bundle_name_forbids_base_with_round_and_rejects_bad_kinds(
        run_bytes in any::<[u8; 16]>(),
        attempt in 1i64..=3,
        round in 1i64..=100,
        bad_kind in "[a-z]{1,12}".prop_filter("not base/candidate", |s| s != "base" && s != "candidate"),
    ) {
        let rid = Uuid::from_bytes(run_bytes).hyphenated().to_string();
        let with_round = json!({ "run_id": rid, "attempt": attempt, "round": round });
        prop_assert!(bundle_name(&with_round, "base").is_err());
        let cand = bundle_name(&with_round, "candidate").unwrap();
        prop_assert!(cand.ends_with("-candidate.bundle"));
        prop_assert!(!cand.contains('/'));
        prop_assert!(!cand.contains(".."));
        prop_assert!(bundle_name(&with_round, &bad_kind).is_err());
    }

    #[test]
    fn non_uuid_run_id_is_always_rejected(raw in "\\PC{0,64}") {
        if Uuid::parse_str(&raw).is_err() {
            let req = Value::Object({
                let mut m = serde_json::Map::new();
                m.insert("run_id".into(), Value::String(raw));
                m.insert("attempt".into(), json!(1));
                m
            });
            prop_assert!(identity(&req).is_err());
        }
    }
}
