use proptest::prelude::*;
use serde_json::Value;

use order_up_server::pages::{encode_segment, render_forecast_scores};

proptest! {
    #[test]
    fn encode_segment_emits_only_url_safe_alphanumeric_and_percent_escapes(raw in "\\PC{0,160}") {
        let encoded = encode_segment(&raw);
        for ch in encoded.chars() {
            prop_assert!(
                ch.is_ascii_alphanumeric() || ch == '%',
                "unexpected char {ch:?} in encoded segment {encoded:?}"
            );
        }
        prop_assert!(!encoded.contains('/'));
        prop_assert!(!encoded.contains('?'));
        prop_assert!(!encoded.contains('#'));
        prop_assert!(!encoded.contains(".."));
    }

    #[test]
    fn render_forecast_scores_escapes_html_and_honors_strict_csp(raw in "\\PC{0,256}") {
        let value = serde_json::from_str::<Value>(&raw).unwrap_or(Value::String(raw));
        let rendered = render_forecast_scores(&value).into_string();
        prop_assert!(!rendered.contains("style="));
        prop_assert!(!rendered.contains("<script>"));
    }
}
