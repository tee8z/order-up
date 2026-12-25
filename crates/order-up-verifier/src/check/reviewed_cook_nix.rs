//! Change set for a reviewed cook provider Nix update. Never filter out unprotected paths.
//!
//! The cook provider registry and launcher decide how Kitchen agent sessions
//! start and which sandbox they get. They live under the protected `nix/`
//! tree, so ordinary verification refuses them. This scope admits a reviewed
//! PR that only edits those files in place, optionally with an in-place edit
//! to the provider registry VM test.

use anyhow::{ensure, Result};
use order_up_policy::integrity::RawDiffEntry;

/// Protected files this scope may edit. At least one must change.
const COOK_NIX: [&str; 2] = [
    "nix/order-up-cook-launcher.nix",
    "nix/order-up-cook-registry.nix",
];

/// Unprotected fixture that may change with them. Other tests land separately.
const VM_TEST: &str = "tests/order-up-provider-registry-vm.nix";

pub(super) fn check_diff(entries: &[RawDiffEntry]) -> Result<()> {
    let mut seen = std::collections::BTreeSet::new();
    let mut cook_nix_changed = false;
    for entry in entries {
        let cook_nix = COOK_NIX.contains(&entry.path.as_str());
        ensure!(
            (cook_nix || entry.path == VM_TEST)
                && entry.is_regular_in_place_edit()
                && seen.insert(entry.path.as_str()),
            "Verification policy changes require manual review (unexpected cook Nix diff)"
        );
        cook_nix_changed |= cook_nix;
    }
    ensure!(
        cook_nix_changed,
        "Verification policy changes require manual review (expected a cook provider Nix edit)"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::checked_policy_revision;
    use super::*;
    use order_up_policy::integrity::{parse_git_diff_raw_z, GitDiffStatus, GitFileMode};
    use serde_json::{json, Value};

    fn diff() -> Vec<RawDiffEntry> {
        parse_git_diff_raw_z(concat!(
            ":100644 100644 a b M\0nix/order-up-cook-launcher.nix\0",
            ":100644 100644 a b M\0nix/order-up-cook-registry.nix\0",
            ":100644 100644 a b M\0tests/order-up-provider-registry-vm.nix\0",
        ))
        .unwrap()
    }

    fn one(path: &str) -> Vec<RawDiffEntry> {
        parse_git_diff_raw_z(&format!(":100644 100644 a b M\0{path}\0")).unwrap()
    }

    #[test]
    fn both_passes_require_an_explicit_pinned_cook_nix_review() {
        let base = "a".repeat(40);
        let head = "b".repeat(40);
        let profile = json!({"policy_review":{
            "pr":42, "base":base, "head":head, "scope":"cook-nix"
        }});
        let entries = diff();
        let check = |req: &Value, target: &Value| {
            checked_policy_revision(req, target, &base, &head, &entries)
        };
        let mut request = json!({"reviewed_pr":42, "tier":"full"});
        for (phase, revision) in [("quick", &base), ("verification", &head)] {
            request["phase"] = json!(phase);
            request["policy_revision"] = json!(revision);
            assert_eq!(check(&request, &profile).unwrap(), revision.as_str());
        }
        // Without a request for the review, the protected paths are refused.
        assert!(check(&json!({}), &profile).is_err());
        assert!(check(&request, &json!({})).is_err());
        // Other scopes do not admit cook Nix edits.
        for scope in [json!(null), json!("doctest-ci")] {
            let mut other = profile.clone();
            other["policy_review"]["scope"] = scope;
            assert!(check(&request, &other).is_err());
        }
        for (key, value) in [
            ("pr", json!(43)),
            ("base", json!("c".repeat(40))),
            ("head", json!("c".repeat(40))),
        ] {
            let mut stale = profile.clone();
            stale["policy_review"][key] = value;
            assert!(check(&request, &stale).is_err(), "{key}");
        }
        // The scope does not admit other policy files.
        for path in ["nix/options.nix", ".order-up.toml"] {
            assert!(checked_policy_revision(&request, &profile, &base, &head, &one(path)).is_err());
        }
        request["tier"] = json!("scoped");
        assert!(check(&request, &profile).is_err());
    }

    #[test]
    fn only_in_place_cook_nix_and_registry_fixture_edits_pass() {
        let entries = diff();
        check_diff(&entries).unwrap();
        let mut reversed = entries.clone();
        reversed.reverse();
        check_diff(&reversed).unwrap();
        check_diff(&one("nix/order-up-cook-registry.nix")).unwrap();
        check_diff(&one("nix/order-up-cook-launcher.nix")).unwrap();

        // A VM test edit alone needs no review, so the scope rejects it.
        assert!(check_diff(&one(VM_TEST)).is_err());
        assert!(check_diff(&[]).is_err());

        for path in [
            "nix/order-up-cook.nix",
            "nix/order-up-cook-login.nix",
            "nix/order-up-cook-register.mjs",
            "nix/options.nix",
            "nix/order-up-cook-registry.nix.old",
            "flake.nix",
            "flake.lock",
            ".order-up.toml",
            "justfile",
            "scripts/ci/unit.sh",
            "AGENTS.md",
            "tests/AGENTS.md",
            "tests/order-up-coder-vm.nix",
            "tests/order-up-stack-modes-vm.nix",
            "tests/sub/order-up-provider-registry-vm.nix",
            "tests/order-up-provider-registry-vm.nix.old",
            "README.md",
            "crates/order-up-verifier/src/check.rs",
        ] {
            let mut changed = entries.clone();
            changed.extend(one(path));
            assert!(check_diff(&changed).is_err(), "{path}");
        }

        let mut duplicate = entries.clone();
        duplicate.push(entries[0].clone());
        assert!(check_diff(&duplicate).is_err());

        for index in 0..entries.len() {
            for mode in [
                GitFileMode::Executable,
                GitFileMode::Symlink,
                GitFileMode::Gitlink,
                GitFileMode::Absent,
            ] {
                let mut changed = entries.clone();
                changed[index].new_mode = mode;
                assert!(check_diff(&changed).is_err());
                let mut changed = entries.clone();
                changed[index].old_mode = mode;
                assert!(check_diff(&changed).is_err());
            }
            for status in ["A", "D", "R100", "C100", "T"] {
                let mut changed = entries.clone();
                changed[index].status = GitDiffStatus::parse(status).unwrap();
                assert!(check_diff(&changed).is_err(), "{status}");
            }
        }
    }
}
