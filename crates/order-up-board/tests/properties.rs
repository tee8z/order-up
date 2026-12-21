use proptest::prelude::*;
use serde_json::Value;

use order_up_board::board::{
    self, paseo_app_deep_link, paseo_thread_url, Layout, Live, SignalState, MAX_GATES,
};
use order_up_board::render::{clock, coarse_age, duration, fragment, gb, page};
use order_up_board::source::{
    is_safe_path_segment, paseo_base_url, Entry, Event, Host, Ledger, Record,
};

fn arb_record() -> impl Strategy<Value = Record> {
    (
        prop_oneof![
            Just("example/order-up".to_string()),
            Just("example/demo".to_string()),
            Just("<script>alert(1)</script>".to_string()),
        ],
        prop_oneof![
            Just("ordinary".to_string()),
            Just("background".to_string()),
            Just("exclusive".to_string()),
        ],
        0i64..=100i64,
        prop::option::of(1.0f64..=24.0f64),
        prop::option::of(1u64..=16u64),
        "[-a-zA-Z0-9_ /<>\"']{1,40}",
        1_700_000_000.0f64..1_800_000_000.0f64,
    )
        .prop_map(
            |(project, lane, priority, mem_gb, jobs, label, ts)| Record {
                project: Some(project),
                lane: Some(lane),
                class: Some("normal".to_string()),
                priority: Some(priority),
                mem_gb,
                jobs,
                label: Some(label),
                command: Some("cargo test".to_string()),
                cwd: Some("/tmp/repo".to_string()),
                branch: Some("feat/prop".to_string()),
                caller: Some("lab-job-prop.service".to_string()),
                paseo_agent: None,
                order_up_run: None,
                owner: None,
                queued_at: Some(ts),
                typical_secs: None,
                admitted_at: Some(ts + 5.0),
                order: None,
            },
        )
}

fn arb_entry(idx: usize) -> impl Strategy<Value = Entry> {
    arb_record().prop_map(move |record| Entry {
        file: format!("entry-{idx:03}.json"),
        record,
    })
}

proptest! {
    #[test]
    fn safe_path_segment_rejects_traversal_slashes_and_controls(raw in "\\PC{0,128}", max_len in 1usize..=64usize) {
        if is_safe_path_segment(&raw, max_len) {
            prop_assert!(!raw.is_empty());
            prop_assert!(raw.len() <= max_len);
            prop_assert!(!raw.contains('/'));
            prop_assert!(!raw.contains('\\'));
            prop_assert!(!raw.contains(".."));
            prop_assert!(!raw.chars().any(char::is_control));
        }
    }

    #[test]
    fn paseo_base_url_rejects_credentials_and_non_http_schemes(raw in "\\PC{0,160}") {
        if let Some(clean) = paseo_base_url(&raw) {
            prop_assert!(clean.starts_with("http://") || clean.starts_with("https://"));
            prop_assert!(!clean.contains('@'));
            prop_assert!(!clean.ends_with('/'));
        }
    }

    #[test]
    fn paseo_links_only_emit_validated_urls(
        base in prop::option::of("\\PC{0,80}"),
        server in prop::option::of("\\PC{0,40}"),
        agent in "\\PC{0,40}",
    ) {
        if let Some(url) = paseo_thread_url(base.as_deref(), server.as_deref(), &agent) {
            prop_assert!(url.starts_with("http://") || url.starts_with("https://"));
            prop_assert!(url.contains("/h/"));
            prop_assert!(url.contains("/agent/"));
        }
        if let Some(deep) = paseo_app_deep_link(server.as_deref(), &agent) {
            prop_assert!(deep.starts_with("paseo://h/"));
            prop_assert!(!deep.contains(".."));
        }
    }

    #[test]
    fn board_build_and_render_preserve_queue_order_slot_bounds_and_strict_csp(
        claims in prop::collection::vec(arb_entry(0), 0..=3),
        tickets in prop::collection::vec(arb_entry(1), 0..=6),
    ) {
        // Assign distinct deterministic file names and FIFO order numbers.
        let claims: Vec<Entry> = claims
            .into_iter()
            .enumerate()
            .map(|(i, mut e)| {
                e.file = format!("claim-{i:02}.json");
                e.record.order = Some(Value::from(i as u64));
                e
            })
            .collect();
        let tickets: Vec<Entry> = tickets
            .into_iter()
            .enumerate()
            .map(|(i, mut e)| {
                e.file = format!("wait-{i:02}.json");
                e.record.order = Some(Value::from((i + 1) as u64));
                e
            })
            .collect();

        let ledger = Ledger {
            claims,
            tickets,
            unreadable: Vec::new(),
        };
        let host = Host {
            cores: 24,
            mem_total_gb: 31,
        };
        let built = board::build(&ledger, &[], &Live::default(), host, 50, 1_800_000_100.0);

        prop_assert_eq!(built.waiting_count, built.waiting.len());
        match &built.layout {
            Layout::Exclusive { items } => {
                prop_assert_eq!(built.running_count, items.len());
            }
            Layout::Shared { slots, .. } => {
                prop_assert!(slots.len() <= MAX_GATES);
                let occupied = slots.iter().filter(|s| s.is_some()).count();
                prop_assert_eq!(built.running_count, occupied);
            }
        }

        // Waiting queue must be sorted by priority descending with contiguous 1-based positions.
        for (idx, item) in built.waiting.iter().enumerate() {
            prop_assert_eq!(item.queue_position(), Some(idx + 1));
            if idx > 0 {
                prop_assert!(built.waiting[idx - 1].priority >= item.priority);
            }
        }

        // Strict CSP & XSS invariants on rendered HTML.
        let frag_html = fragment(&built).into_string();
        let page_html = page(&built).into_string();
        prop_assert!(!frag_html.contains("style="), "inline style leaked into fragment");
        prop_assert!(!frag_html.contains("<script>"), "inline script leaked into fragment");
        prop_assert!(!page_html.contains("style="), "inline style leaked into page");
        prop_assert!(!page_html.contains("<script>alert(1)</script>"), "raw XSS leaked into page");
    }

    #[test]
    fn formatters_never_panic_on_arbitrary_finite_floats(v in -1e9f64..1e9f64) {
        let g = gb(v);
        prop_assert!(!g.starts_with("-0"));
        let _ = duration(v);
        let _ = coarse_age(v);
        let c = clock(v);
        prop_assert_eq!(c.len(), 8);
    }

    #[test]
    fn record_and_event_json_parsers_never_panic(raw in "\\PC{0,256}") {
        if let Ok(val) = serde_json::from_str::<Value>(&raw) {
            let _ = Record::from_value(&val);
            let _ = Event::from_value(&val);
        }
    }
}

#[test]
fn signal_state_ranks_are_strictly_ordered() {
    let ordered = [
        SignalState::Stopped,
        SignalState::Decision,
        SignalState::Moving,
        SignalState::Waiting,
        SignalState::Idle,
    ];
    for pair in ordered.windows(2) {
        assert!(pair[0].rank() < pair[1].rank());
    }
}
