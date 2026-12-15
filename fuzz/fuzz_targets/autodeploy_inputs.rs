#![no_main]

use std::path::Path;

use libfuzzer_sys::fuzz_target;
use order_up_autodeploy::DeployedRecord;
use order_up_autodeploy::fs_ops::validate_store_path;
use order_up_autodeploy::git_ops::{validate_branch, validate_repo, validate_sha};

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    if validate_sha(&text).is_ok() {
        assert_eq!(text.len(), 40);
        assert!(text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    }
    if validate_branch(&text).is_ok() {
        assert!(!text.is_empty());
        assert!(!text.starts_with('-'));
        assert!(!text.contains(".."));
        assert!(!text.ends_with('/'));
    }
    if validate_repo(&text).is_ok() {
        assert!(!text.is_empty());
        assert!(!text.starts_with('-'));
        assert!(!text.bytes().any(|b| b < 0x20 || b == 0x7f));
    }
    if !text.contains('\0') && !text.starts_with("/nix/store/") {
        assert!(validate_store_path(Path::new(text.as_ref())).is_none());
    }
    let _ = serde_json::from_slice::<DeployedRecord>(data);
});
