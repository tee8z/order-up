//! Exact change set for the reviewed doctest rollout. Never filter out unprotected paths.

use anyhow::{ensure, Result};
use order_up_policy::integrity::{GitDiffStatus, GitFileMode, RawDiffEntry};

pub(super) fn check_diff(entries: &[RawDiffEntry]) -> Result<()> {
    use GitDiffStatus::{Added, Modified};
    use GitFileMode::{Absent, Executable, Regular};

    let expected = [
        ("TESTING.md", Modified, Regular, Regular),
        (
            "scripts/ci/build-archive.sh",
            Modified,
            Executable,
            Executable,
        ),
        ("scripts/ci/doctests.sh", Added, Absent, Regular),
        ("scripts/ci/test_stages.py", Modified, Regular, Regular),
        ("scripts/ci/unit.sh", Modified, Regular, Regular),
        ("scripts/run-tests.sh", Modified, Executable, Executable),
    ];
    // Each distinct expectation must be present. Equal lengths then rule out
    // duplicates and additions regardless of Git's diff ordering.
    ensure!(
        entries.len() == expected.len()
            && expected
                .iter()
                .all(|expected_entry| entries.iter().any(|e| {
                    (e.path.as_str(), e.status, e.old_mode, e.new_mode) == *expected_entry
                })),
        "Verification policy changes require manual review (unexpected doctest CI diff)"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::checked_policy_revision;
    use super::*;
    use order_up_policy::integrity::parse_git_diff_raw_z;
    use serde_json::{json, Value};

    fn diff() -> Vec<RawDiffEntry> {
        parse_git_diff_raw_z(concat!(
            ":100644 100644 a b M\0TESTING.md\0",
            ":100755 100755 a b M\0scripts/ci/build-archive.sh\0",
            ":000000 100644 a b A\0scripts/ci/doctests.sh\0",
            ":100644 100644 a b M\0scripts/ci/test_stages.py\0",
            ":100644 100644 a b M\0scripts/ci/unit.sh\0",
            ":100755 100755 a b M\0scripts/run-tests.sh\0",
        ))
        .unwrap()
    }

    #[test]
    fn both_passes_require_an_explicit_pinned_review_from_the_target_registry() {
        let base = "a".repeat(40);
        let head = "b".repeat(40);
        let profile = json!({"policy_review":{
            "pr":42, "base":base, "head":head, "scope":"doctest-ci"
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
        assert!(check(&json!({}), &profile).is_err());
        assert!(check(&request, &json!({})).is_err());
        let ordinary = json!({"policy_review":{"pr":42, "base":base, "head":head}});
        assert!(check(&request, &ordinary).is_err());
        for (key, value) in [
            ("pr", json!(43)),
            ("base", json!("c".repeat(40))),
            ("head", json!("c".repeat(40))),
            ("scope", json!("scripts")),
        ] {
            let mut stale = profile.clone();
            stale["policy_review"][key] = value;
            assert!(check(&request, &stale).is_err(), "{key}");
        }
        for path in ["nix/options.nix", ".order-up.toml"] {
            let other = parse_git_diff_raw_z(&format!(":100644 100644 a b M\0{path}\0")).unwrap();
            assert!(checked_policy_revision(&request, &profile, &base, &head, &other).is_err());
        }
        request["tier"] = json!("scoped");
        assert!(check(&request, &profile).is_err());
    }

    #[test]
    fn every_path_operation_and_mode_must_match() {
        let mut entries = diff();
        entries.reverse();
        check_diff(&entries).unwrap();
        for index in 0..entries.len() {
            let mut changed = entries.clone();
            changed.remove(index);
            assert!(check_diff(&changed).is_err());
            changed.push(changed[0].clone());
            assert!(check_diff(&changed).is_err());
            let mut changed = entries.clone();
            changed[index].path.push_str(".old");
            assert!(check_diff(&changed).is_err());
            for mode in [
                GitFileMode::Executable,
                GitFileMode::Regular,
                GitFileMode::Symlink,
                GitFileMode::Gitlink,
            ] {
                let mut changed = entries.clone();
                changed[index].new_mode = mode;
                assert_eq!(
                    check_diff(&changed).is_ok(),
                    entries[index].new_mode == mode
                );
                let mut changed = entries.clone();
                changed[index].old_mode = mode;
                assert_eq!(
                    check_diff(&changed).is_ok(),
                    entries[index].old_mode == mode
                );
            }
            let mut changed = entries.clone();
            changed[index].status = GitDiffStatus::parse("R100").unwrap();
            assert!(check_diff(&changed).is_err());
        }
        for path in ["README.md", ".order-up.toml", "scripts/ci/other.sh"] {
            let mut changed = entries.clone();
            changed
                .extend(parse_git_diff_raw_z(&format!(":100644 100644 a b M\0{path}\0")).unwrap());
            assert!(check_diff(&changed).is_err());
        }
    }
}
