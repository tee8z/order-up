#![no_main]

use libfuzzer_sys::fuzz_target;
use order_up_gate::slots::{classify, fnmatchcase, validate_policy};

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);

    if let Some((a, b)) = text.split_once('\0') {
        let _ = fnmatchcase(a, b);
    }

    if let Ok(val) = toml::from_str::<toml::Value>(&text)
        && let Ok(policy) = validate_policy(&val)
    {
        let cmd = vec!["cargo".to_string(), "test".to_string()];
        let cls = classify(&policy, "owner/repo", &cmd, Some("lab-job-a.service"), None)
            .expect("validated policy must always classify default fallback");
        assert!(policy.classes.contains_key(&cls.class));
    }
});
