#![no_main]

use libfuzzer_sys::fuzz_target;
use order_up_board::board::{self, Layout, Live, MAX_GATES};
use order_up_board::render::{fragment, page};
use order_up_board::source::{Entry, Event, Host, Ledger, Record, is_safe_path_segment, paseo_base_url};
use serde_json::Value;

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    if is_safe_path_segment(&text, 64) {
        assert!(!text.is_empty());
        assert!(!text.contains('/'));
        assert!(!text.contains(".."));
    }
    if let Some(url) = paseo_base_url(&text) {
        assert!(url.starts_with("http://") || url.starts_with("https://"));
        assert!(!url.contains('@'));
    }

    if let Ok(Value::Array(items)) = serde_json::from_slice::<Value>(data) {
        let mut claims = Vec::new();
        let mut tickets = Vec::new();
        let mut events = Vec::new();
        for (i, val) in items.iter().take(12).enumerate() {
            if let Some(rec) = Record::from_value(val) {
                let entry = Entry {
                    file: format!("fuzz-{i:02}.json"),
                    record: rec,
                };
                if i % 2 == 0 {
                    claims.push(entry);
                } else {
                    tickets.push(entry);
                }
            }
            if let Some(ev) = Event::from_value(val) {
                events.push(ev);
            }
        }
        let ledger = Ledger {
            claims,
            tickets,
            unreadable: Vec::new(),
        };
        let built = board::build(
            &ledger,
            &events,
            &Live::default(),
            Host {
                cores: 24,
                mem_total_gb: 31,
            },
            50,
            1_800_000_000.0,
        );
        assert_eq!(built.waiting_count, built.waiting.len());
        if let Layout::Shared { ref slots, .. } = built.layout {
            assert!(slots.len() <= MAX_GATES);
        }
        let frag_html = fragment(&built).into_string();
        assert!(!frag_html.contains("style="));
        assert!(!frag_html.contains("<script>"));
        let page_html = page(&built).into_string();
        assert!(!page_html.contains("style="));
    }
});
