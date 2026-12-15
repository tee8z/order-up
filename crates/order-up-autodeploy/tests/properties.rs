use std::os::unix::fs::symlink;
use std::path::Path;

use proptest::prelude::*;
use tempfile::TempDir;

use order_up_autodeploy::fs_ops::{KEEP_GC_ROOTS, prune_gc_roots, validate_store_path};
use order_up_autodeploy::git_ops::{validate_branch, validate_repo, validate_sha};

proptest! {
    #[test]
    fn validate_sha_accepts_only_40_lowercase_hex_chars(raw in "\\PC{0,64}") {
        let ok = validate_sha(&raw).is_ok();
        let expected = raw.len() == 40
            && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        prop_assert_eq!(ok, expected);
    }

    #[test]
    fn validate_sha_accepts_all_valid_40_hex_strings(sha in "[0-9a-f]{40}") {
        prop_assert!(validate_sha(&sha).is_ok());
    }

    #[test]
    fn validate_branch_rejects_option_injection_traversal_and_controls(raw in "\\PC{0,80}") {
        if validate_branch(&raw).is_ok() {
            prop_assert!(!raw.is_empty());
            prop_assert!(!raw.starts_with('-'));
            prop_assert!(!raw.contains(".."));
            prop_assert!(!raw.ends_with('/'));
            prop_assert!(raw.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-')));
        }
    }

    #[test]
    fn validate_repo_rejects_option_injection_and_controls(raw in "\\PC{0,120}") {
        if validate_repo(&raw).is_ok() {
            prop_assert!(!raw.is_empty());
            prop_assert!(!raw.starts_with('-'));
            prop_assert!(!raw.bytes().any(|b| b < 0x20 || b == 0x7f));
        }
    }

    #[test]
    fn validate_store_path_never_accepts_non_store_paths(raw in "[a-zA-Z0-9._/-]{1,64}") {
        if !raw.starts_with("/nix/store/") {
            prop_assert!(validate_store_path(Path::new(&raw)).is_none());
        }
    }

    #[test]
    fn prune_gc_roots_bounds_count_and_preserves_active_target(
        total in 1usize..=10usize,
        keep in 1usize..=KEEP_GC_ROOTS,
    ) {
        let tmp = TempDir::new().unwrap();
        let root_dir = tmp.path().join("gc-roots");
        std::fs::create_dir_all(&root_dir).unwrap();

        let mut targets = Vec::new();
        for i in 0..total {
            let target = tmp.path().join(format!("target-{i}"));
            std::fs::create_dir_all(&target).unwrap();
            let link = root_dir.join(format!("server-{i:02}"));
            symlink(&target, &link).unwrap();
            targets.push(target);
        }

        let active = &targets[0];
        prune_gc_roots(&root_dir, "server-", std::slice::from_ref(active), keep).unwrap();

        let remaining: Vec<_> = std::fs::read_dir(&root_dir)
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        // Active target's link must never be pruned; total remaining <= keep + 1 (if active wasn't in newest `keep`).
        prop_assert!(remaining.len() <= keep + 1);
        let keeps_active = remaining.iter().any(|entry| {
            std::fs::canonicalize(entry.path()).ok().as_deref()
                == std::fs::canonicalize(active).ok().as_deref()
        });
        prop_assert!(keeps_active, "active GC root was unexpectedly pruned");
    }
}
