//! Change set for a reviewed NixOS module and flake update.
//!
//! Files under `nix/`, `flake.nix`, and `flake.lock` are protected because they
//! shape host services, sandbox rules, packages, and checks. This scope admits
//! an operator-pinned, reviewed PR that modifies, adds, or deletes regular
//! `100644` `.nix` files under `nix/` or edits `flake.nix`/`flake.lock` in
//! place, optionally paired with regular `100644` changes to unprotected paths
//! (such as `crates/**`, `tests/**`, or `docs/**`). Because the verifier runs
//! `git diff --raw --no-renames -z`, any rename decomposes into a deletion plus
//! an addition so both endpoints are checked independently (renaming between
//! allowed regular `.nix` paths passes, while renaming `flake.nix`, `flake.lock`,
//! or any disallowed protected path is refused). Every other protected path
//! (`.order-up.toml`, `justfile`, `.github/**`, `scripts/**`, non-`.nix`
//! scripts under `nix/`, `AGENTS.md`, etc.) and every executable, symlink,
//! gitlink, or mode/type change stays strictly refused.

use anyhow::{bail, ensure, Result};
use order_up_policy::integrity::{is_protected_path, GitDiffStatus, GitFileMode, RawDiffEntry};

fn is_clean_relative_path(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\\')
        && !path.contains('\0')
        && path
            .split('/')
            .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

const fn is_regular_file_change(entry: &RawDiffEntry) -> bool {
    entry.is_regular_in_place_edit()
        || entry.is_regular_deletion()
        || matches!(
            (entry.old_mode, entry.new_mode, entry.status),
            (
                GitFileMode::Absent,
                GitFileMode::Regular,
                GitDiffStatus::Added
            )
        )
}

fn is_nix_module_file(path: &str) -> bool {
    path.starts_with("nix/")
        && path
            .rsplit('/')
            .next()
            .is_some_and(|file| file.len() > 4 && file.ends_with(".nix"))
}

pub(super) fn check_diff(entries: &[RawDiffEntry]) -> Result<()> {
    let mut seen = std::collections::BTreeSet::new();
    let mut nix_changed = false;
    for entry in entries {
        ensure!(
            is_clean_relative_path(&entry.path) && seen.insert(entry.path.as_str()),
            "Verification policy changes require manual review (unexpected Nix modules diff)"
        );
        if is_protected_path(&entry.path) {
            match entry.path.as_str() {
                "flake.nix" | "flake.lock" => {
                    ensure!(
                        entry.is_regular_in_place_edit(),
                        "Verification policy changes require manual review (flake files require regular in-place edits)"
                    );
                    nix_changed = true;
                }
                path if is_nix_module_file(path) => {
                    ensure!(
                        is_regular_file_change(entry),
                        "Verification policy changes require manual review (unexpected Nix module mode or status)"
                    );
                    nix_changed = true;
                }
                _ => {
                    bail!(
                        "Verification policy changes require manual review (unexpected protected path in Nix modules diff)"
                    );
                }
            }
        } else {
            ensure!(
                is_regular_file_change(entry),
                "Verification policy changes require manual review (unexpected unprotected file mode or status)"
            );
        }
    }
    ensure!(
        nix_changed,
        "Verification policy changes require manual review (expected a Nix module or flake edit)"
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
            ":100644 100644 a b M\0crates/order-up-core/src/autonomy.rs\0",
            ":100644 100644 a b M\0flake.nix\0",
            ":100644 100644 a b M\0nix/options.nix\0",
            ":100644 100644 a b M\0nix/order-up-cook.nix\0",
            ":100644 100644 a b M\0tests/order-up-coder-adapters-vm.nix\0",
        ))
        .unwrap()
    }

    fn one(path: &str) -> Vec<RawDiffEntry> {
        parse_git_diff_raw_z(&format!(":100644 100644 a b M\0{path}\0")).unwrap()
    }

    fn added(path: &str) -> Vec<RawDiffEntry> {
        parse_git_diff_raw_z(&format!(":000000 100644 0 b A\0{path}\0")).unwrap()
    }

    fn deleted(path: &str) -> Vec<RawDiffEntry> {
        parse_git_diff_raw_z(&format!(":100644 000000 a 0 D\0{path}\0")).unwrap()
    }

    #[test]
    fn both_passes_require_an_explicit_pinned_nix_modules_review() {
        let base = "a".repeat(40);
        let head = "b".repeat(40);
        let profile = json!({"policy_review":{
            "pr":42, "base":base, "head":head, "scope":"nix-modules"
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
        // Without a request or registry review, protected paths remain refused.
        assert!(check(&json!({}), &profile).is_err());
        assert!(check(&request, &json!({})).is_err());
        // Narrower scopes do not admit a combined Nix modules diff.
        for scope in [json!(null), json!("doctest-ci"), json!("cook-nix")] {
            let mut other = profile.clone();
            other["policy_review"]["scope"] = scope.clone();
            assert!(check(&request, &other).is_err(), "{scope}");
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
        // Other protected policy files stay refused even under nix-modules.
        for path in [
            ".order-up.toml",
            "justfile",
            "nix/order-up-doc-check.sh",
            "nix/order-up-cook-register.mjs",
            ".github/workflows/ci.yml",
            "AGENTS.md",
        ] {
            assert!(
                checked_policy_revision(&request, &profile, &base, &head, &one(path)).is_err(),
                "{path}"
            );
        }
        request["tier"] = json!("scoped");
        assert!(check(&request, &profile).is_err());
    }

    #[test]
    fn only_regular_nix_modules_flake_and_unprotected_changes_pass() {
        let entries = diff();
        check_diff(&entries).unwrap();
        let mut reversed = entries.clone();
        reversed.reverse();
        check_diff(&reversed).unwrap();
        check_diff(&one("flake.nix")).unwrap();
        check_diff(&one("flake.lock")).unwrap();
        check_diff(&one("nix/options.nix")).unwrap();
        check_diff(&one("nix/sub/module.nix")).unwrap();
        check_diff(&added("nix/new-provider.nix")).unwrap();
        check_diff(&deleted("nix/old-provider.nix")).unwrap();

        let mut with_added_unprotected = one("nix/options.nix");
        with_added_unprotected.extend(added("crates/order-up-core/src/new_file.rs"));
        with_added_unprotected.extend(deleted("crates/order-up-core/src/old_file.rs"));
        check_diff(&with_added_unprotected).unwrap();

        // Unprotected-only or empty diffs need no policy review, so reject them.
        assert!(check_diff(&[]).is_err());
        assert!(check_diff(&one("crates/order-up-core/src/autonomy.rs")).is_err());
        assert!(check_diff(&one("tests/order-up-coder-adapters-vm.nix")).is_err());

        // Flake files cannot be added or deleted under this scope.
        for path in ["flake.nix", "flake.lock"] {
            assert!(check_diff(&added(path)).is_err(), "added {path}");
            assert!(check_diff(&deleted(path)).is_err(), "deleted {path}");
        }

        // Disallowed protected paths and malformed path shapes.
        for path in [
            "nix/.nix",
            "nix/order-up-doc-check.sh",
            "nix/order-up-cook-register.mjs",
            "nix/sub/helper.py",
            "nix/AGENTS.md",
            "v2/nix/options.nix",
            "v2/flake.nix",
            "v2/flake.lock",
            "nixos/builder.nix",
            ".order-up.toml",
            ".orderup.toml",
            ".kitchen.toml",
            "justfile",
            "Justfile",
            "Makefile",
            ".cargo/config.toml",
            ".mbx.toml",
            ".github/workflows/ci.yml",
            ".gitmodules",
            "scripts/ci/unit.sh",
            "AGENTS.md",
            "crates/AGENTS.md",
            ".agents/skills/demo/SKILL.md",
            "nix/../flake.nix",
            "/nix/options.nix",
            "nix//options.nix",
        ] {
            let mut changed = entries.clone();
            changed.extend(one(path));
            assert!(check_diff(&changed).is_err(), "{path}");
        }

        let mut duplicate = entries.clone();
        duplicate.push(entries[0].clone());
        assert!(check_diff(&duplicate).is_err());

        // Reject executable, symlink, gitlink, tree, and rename/copy/typechange
        // across both protected and unprotected entries.
        for index in 0..entries.len() {
            for mode in [
                GitFileMode::Executable,
                GitFileMode::Symlink,
                GitFileMode::Gitlink,
                GitFileMode::Tree,
                GitFileMode::Other(0o100_600),
            ] {
                let mut changed = entries.clone();
                changed[index].new_mode = mode;
                assert!(check_diff(&changed).is_err(), "new {index} {mode:?}");
                let mut changed = entries.clone();
                changed[index].old_mode = mode;
                assert!(check_diff(&changed).is_err(), "old {index} {mode:?}");
            }
            for status in ["R100", "C100", "T"] {
                let mut changed = entries.clone();
                changed[index].status = GitDiffStatus::parse(status).unwrap();
                assert!(check_diff(&changed).is_err(), "{index} {status}");
            }
        }
    }

    #[test]
    fn real_git_no_renames_diff_validates_both_rename_endpoints_and_modes() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        use std::process::Command;

        let dir = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| -> String {
            let out = Command::new("git")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .current_dir(dir.path())
                .args(args)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap()
        };

        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.name", "Test"]);
        git(&["config", "user.email", "test@example.com"]);
        std::fs::create_dir_all(dir.path().join("nix")).unwrap();
        std::fs::write(dir.path().join("flake.nix"), "{ }\n").unwrap();
        std::fs::write(dir.path().join(".order-up.toml"), "version = 2\n").unwrap();
        std::fs::write(dir.path().join("nix/old.nix"), "{ }\n").unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-q", "--no-gpg-sign", "-m", "base"]);
        let base = git(&["rev-parse", "HEAD"]).trim().to_owned();

        let eval_branch = |name: &str, setup: &dyn Fn(&std::path::Path)| -> Result<()> {
            git(&["checkout", "-q", "-B", name, &base]);
            setup(dir.path());
            git(&["add", "-A"]);
            git(&["commit", "-q", "--no-gpg-sign", "-m", name]);
            let head = git(&["rev-parse", "HEAD"]).trim().to_owned();
            let raw = git(&["diff", "--raw", "--no-renames", "-z", &base, &head]);
            let entries = parse_git_diff_raw_z(&raw)?;
            check_diff(&entries)
        };

        // Rename between two allowed regular `.nix` files under `nix/` validates
        // both the deletion and addition under `--no-renames` and passes.
        eval_branch("rename-allowed", &|root| {
            std::fs::rename(root.join("nix/old.nix"), root.join("nix/new.nix")).unwrap();
        })
        .unwrap();

        // Renaming `flake.nix` into `nix/` deletes `flake.nix` and is refused.
        assert!(eval_branch("rename-flake", &|root| {
            std::fs::rename(root.join("flake.nix"), root.join("nix/moved-flake.nix")).unwrap();
        })
        .is_err());

        // Renaming a disallowed protected file into `nix/` is refused.
        assert!(eval_branch("rename-protected", &|root| {
            std::fs::rename(root.join(".order-up.toml"), root.join("nix/moved.nix")).unwrap();
        })
        .is_err());

        // Renaming a `.nix` file to a non-`.nix` script under `nix/` is refused.
        assert!(eval_branch("rename-to-sh", &|root| {
            std::fs::rename(root.join("nix/old.nix"), root.join("nix/script.sh")).unwrap();
        })
        .is_err());

        // Making a `.nix` file executable (`100755`) is refused.
        assert!(eval_branch("chmod-exec", &|root| {
            let p = root.join("nix/old.nix");
            let mut perms = std::fs::metadata(&p).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&p, perms).unwrap();
        })
        .is_err());

        // Replacing a `.nix` file with a symlink (`120000`) is refused.
        assert!(eval_branch("replace-symlink", &|root| {
            std::fs::remove_file(root.join("nix/old.nix")).unwrap();
            symlink("flake.nix", root.join("nix/old.nix")).unwrap();
        })
        .is_err());
    }
}
