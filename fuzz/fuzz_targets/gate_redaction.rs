#![no_main]

use libfuzzer_sys::fuzz_target;
use order_up_gate::history::{
    COMMAND_LIMIT, clip, hidden_text, redacted, shlex_join, shlex_quote,
};

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    let _ = hidden_text(&text);
    let _ = clip(&text, 64);
    let _ = shlex_quote(&text);

    let argv: Vec<String> = text.split('\0').map(str::to_string).collect();
    let red = redacted(&argv);
    let joined = clip(&shlex_join(&red), COMMAND_LIMIT);
    assert!(joined.chars().count() <= COMMAND_LIMIT);
    assert!(!joined.chars().any(char::is_control));

    // Injected canary secret in env var, option, URL, and header must never survive redaction.
    const CANARY: &str = "ORDER_UP_FUZZ_CANARY_9f8a7b6c";
    let injected = vec![
        format!("API_TOKEN={CANARY}"),
        format!("--token={CANARY}"),
        format!("https://u:{CANARY}@example.test/r"),
        format!("Authorization: Bearer {CANARY}"),
        text.into_owned(),
    ];
    let safe = shlex_join(&redacted(&injected));
    assert!(
        !safe.contains(CANARY),
        "canary leaked into redacted output: {safe}"
    );
});
