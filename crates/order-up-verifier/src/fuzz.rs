//! Sandboxed autonomous UI fuzzing orchestration (`order-up-ui-fuzz`) backed by
//! `antithesishq/bombadil` over direct CDP inside `bwrap --unshare-all --cap-drop ALL`.

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use order_up_adapters::verifier::UiFuzzEvidence;
use order_up_policy::stages::{AppFuzzConfig, UI_FUZZ_STAGE};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

use crate::browser::{BrowserUnavailable, UnavailableKind};

pub const STAGE: &str = UI_FUZZ_STAGE;

const MAX_SPEC_FILE_BYTES: usize = 256 * 1024;
const MAX_SPEC_DIR_FILES: usize = 32;
const MAX_SPEC_DIR_TOTAL_BYTES: usize = 1024 * 1024;

/// Derives a deterministic non-zero `u64` seed from `(target_id, base, head)`.
pub fn derive_deterministic_seed(target_id: &str, base: &str, head: &str) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(b"order-up/ui-fuzz/v1\0");
    hasher.update(target_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(base.as_bytes());
    hasher.update(b"\0");
    hasher.update(head.as_bytes());
    let digest = hasher.finalize();
    let raw = u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ]);
    if raw == 0 {
        1
    } else {
        raw
    }
}

/// Synthesizes a Bombadil TypeScript specification enforcing the selected
/// universal UI invariants (`no_uncaught_exceptions`, `no_unhandled_promise_rejections`,
/// `no_console_errors`, `no_http_error_codes`, `no_http_5xx`, `no_dead_routes`).
pub fn synthesize_universal_spec(invariants: &[String]) -> String {
    let mut lines = vec![
        "// Synthesized by order-up-verifier for base-frozen universal UI invariants.".to_owned(),
        "export { defaultActions } from \"@antithesishq/bombadil/browser/defaults\";".to_owned(),
    ];
    let needs_nav_status = invariants
        .iter()
        .any(|inv| matches!(inv.as_str(), "no_http_5xx" | "no_dead_routes"));
    if needs_nav_status {
        lines.push("import { always, type Formula } from \"@antithesishq/bombadil\";".to_owned());
        lines.push("import { extract } from \"@antithesishq/bombadil/browser\";".to_owned());
        lines.push(
            "const _orderUpNavStatus = extract((state) => {\n  const first = state.window.performance.getEntriesByType(\"navigation\")[0];\n  return first && first instanceof PerformanceNavigationTiming ? first.responseStatus : null;\n});"
                .to_owned(),
        );
    }

    for inv in invariants {
        match inv.as_str() {
            "no_uncaught_exceptions" => lines.push(
                "export { noUncaughtExceptions } from \"@antithesishq/bombadil/browser/defaults\";"
                    .to_owned(),
            ),
            "no_unhandled_promise_rejections" => lines.push(
                "export { noUnhandledPromiseRejections } from \"@antithesishq/bombadil/browser/defaults\";"
                    .to_owned(),
            ),
            "no_console_errors" => lines.push(
                "export { noConsoleErrors } from \"@antithesishq/bombadil/browser/defaults\";"
                    .to_owned(),
            ),
            "no_http_error_codes" => lines.push(
                "export { noHttpErrorCodes } from \"@antithesishq/bombadil/browser/defaults\";"
                    .to_owned(),
            ),
            "no_http_5xx" => lines.push(
                "export const noHttp5xx: Formula = always(() => (_orderUpNavStatus.current ?? 0) < 500);"
                    .to_owned(),
            ),
            "no_dead_routes" => lines.push(
                "export const noDeadRoutes: Formula = always(() => { const s = _orderUpNavStatus.current ?? 0; return s !== 404 && s < 500; });"
                    .to_owned(),
            ),
            _ => {}
        }
    }
    lines.push(String::new());
    lines.join("\n")
}

fn read_git_blob_bounded(bare_repo: &Path, rev_spec: &str, max_bytes: usize) -> Result<Vec<u8>> {
    let size_out = Command::new("git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "--git-dir",
            bare_repo
                .to_str()
                .ok_or_else(|| anyhow!("non-UTF-8 bare repo path"))?,
            "cat-file",
            "-s",
            rev_spec,
        ])
        .output()
        .with_context(|| format!("git cat-file -s {rev_spec}"))?;
    ensure!(
        size_out.status.success(),
        "Base-frozen UI fuzz spec `{rev_spec}` could not be read from base commit"
    );
    let size: usize = String::from_utf8_lossy(&size_out.stdout)
        .trim()
        .parse()
        .map_err(|_| anyhow!("Invalid git blob size for `{rev_spec}`"))?;
    ensure!(
        size <= max_bytes,
        "Base-frozen UI fuzz spec `{rev_spec}` exceeds {max_bytes} byte limit ({size} bytes)"
    );

    let out = Command::new("git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "--git-dir",
            bare_repo
                .to_str()
                .ok_or_else(|| anyhow!("non-UTF-8 bare repo path"))?,
            "show",
            rev_spec,
        ])
        .output()
        .with_context(|| format!("git show {rev_spec}"))?;
    ensure!(
        out.status.success() && out.stdout.len() <= max_bytes,
        "Failed to read base-frozen UI fuzz spec `{rev_spec}`"
    );
    Ok(out.stdout)
}

/// Base-frozen Bombadil specification files held in verifier process memory until
/// immediately before `bwrap` execution so earlier same-UID build stages cannot
/// tamper with the specification directory on disk.
#[derive(Debug, Clone)]
pub struct FrozenFuzzSpec {
    files: std::collections::BTreeMap<String, Vec<u8>>,
    entry_rel: String,
}

impl FrozenFuzzSpec {
    /// Materializes the base-frozen spec files into a fresh verifier-private
    /// read-only temporary directory (`0o500` directories, `0o400` files).
    pub fn materialize_in(&self, parent: Option<&Path>) -> Result<(ReadonlySpecDirGuard, String)> {
        let dir = match parent {
            Some(p) => tempfile::Builder::new()
                .prefix("order-up-fuzz-spec-")
                .tempdir_in(p)?,
            None => TempDir::with_prefix("order-up-fuzz-spec-")?,
        };
        // Construct the guard before mutating permissions so early I/O errors
        // still restore writable permissions and clean up cleanly on drop.
        let guard = ReadonlySpecDirGuard { dir: Some(dir) };
        let root = guard.dir.as_ref().unwrap().path();
        let mut subdirs = std::collections::BTreeSet::new();
        for (rel, bytes) in &self.files {
            let dest = root.join(rel);
            if let Some(parent_dir) = dest.parent() {
                if parent_dir != root {
                    std::fs::create_dir_all(parent_dir)?;
                    let mut cur = parent_dir;
                    while cur != root {
                        subdirs.insert(cur.to_path_buf());
                        match cur.parent() {
                            Some(p) => cur = p,
                            None => break,
                        }
                    }
                }
            }
            std::fs::write(&dest, bytes)?;
            std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o400))?;
        }
        // Restrict nested directories deepest-first, then the root spec directory.
        let mut ordered_subdirs: Vec<_> = subdirs.into_iter().collect();
        ordered_subdirs.sort_by(|a, b| {
            b.components()
                .count()
                .cmp(&a.components().count())
                .then_with(|| a.cmp(b))
        });
        for sub in ordered_subdirs {
            std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o500))?;
        }
        std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o500))?;
        Ok((guard, self.entry_rel.clone()))
    }

    /// Materializes the base-frozen spec files into a fresh read-only temporary directory.
    pub fn materialize(&self) -> Result<(ReadonlySpecDirGuard, String)> {
        self.materialize_in(None)
    }

    /// Returns the lowercase hex SHA-256 digest of every base-frozen spec file.
    pub fn sha256_manifest(&self) -> std::collections::BTreeMap<String, String> {
        self.files
            .iter()
            .map(|(rel, bytes)| (rel.clone(), hex::encode(Sha256::digest(bytes))))
            .collect()
    }

    /// Defense-in-depth check that materialized spec files on disk still match
    /// the in-memory base-frozen bytes after fuzz execution completes.
    pub fn verify_materialized(&self, spec_dir: &Path) -> Result<()> {
        for (rel, expected) in &self.files {
            let path = spec_dir.join(rel);
            let meta = std::fs::symlink_metadata(&path)
                .with_context(|| format!("missing materialized UI fuzz spec `{rel}`"))?;
            ensure!(
                meta.file_type().is_file(),
                "materialized UI fuzz spec `{rel}` is not a regular file"
            );
            let actual = std::fs::read(&path)
                .with_context(|| format!("read materialized UI fuzz spec `{rel}`"))?;
            ensure!(
                actual == *expected,
                "materialized UI fuzz spec `{rel}` was modified during verification"
            );
        }
        Ok(())
    }
}

/// Loads the base-frozen Bombadil spec (or synthesizes the universal invariants
/// spec when `cfg.spec` is `None`) strictly from `bare_repo` at `base` into memory.
pub fn load_base_frozen_spec(
    bare_repo: &Path,
    base: &str,
    cfg: &AppFuzzConfig,
) -> Result<FrozenFuzzSpec> {
    let mut files = std::collections::BTreeMap::new();
    if let Some(ref spec_path) = cfg.spec {
        let git_dir_str = bare_repo
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 bare repo path"))?;
        let spec_parent = Path::new(spec_path)
            .parent()
            .and_then(|p| p.to_str())
            .filter(|p| !p.is_empty());

        let list_target = spec_parent.unwrap_or(spec_path.as_str());
        let ls_out = Command::new("git")
            .args([
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "core.quotepath=false",
                "--git-dir",
                git_dir_str,
                "ls-tree",
                "-r",
                base,
                "--",
                list_target,
            ])
            .output()
            .with_context(|| format!("git ls-tree {base} -- {list_target}"))?;
        ensure!(
            ls_out.status.success(),
            "Failed to inspect base commit `{base}` for UI fuzz spec `{spec_path}`"
        );
        let stdout = String::from_utf8(ls_out.stdout)
            .map_err(|_| anyhow!("Non-UTF-8 git ls-tree output for `{spec_path}`"))?;

        let mut total_bytes = 0usize;
        let mut exported_files = 0usize;
        let mut found_target = false;
        let mut target_rel = None;

        for line in stdout.lines() {
            let Some((meta, repo_rel)) = line.split_once('\t') else {
                continue;
            };
            let mode = meta.split_whitespace().next().unwrap_or("");
            let is_target = repo_rel == spec_path;
            let is_sibling_script = repo_rel.ends_with(".ts") || repo_rel.ends_with(".js");
            if !is_target && !is_sibling_script {
                continue;
            }
            if !matches!(mode, "100644" | "100755") {
                if is_target {
                    bail!(
                        "Base-frozen UI fuzz spec `{spec_path}` has disallowed git mode `{mode}` (expected regular file)"
                    );
                }
                continue;
            }
            exported_files += 1;
            ensure!(
                exported_files <= MAX_SPEC_DIR_FILES,
                "Base-frozen UI fuzz spec directory exceeds {MAX_SPEC_DIR_FILES} file limit"
            );

            let rel_inside = match spec_parent {
                Some(parent) => repo_rel
                    .strip_prefix(parent)
                    .and_then(|s| s.strip_prefix('/'))
                    .unwrap_or(repo_rel),
                None => repo_rel,
            };
            ensure!(
                !rel_inside.is_empty()
                    && !rel_inside.starts_with('/')
                    && !rel_inside
                        .split('/')
                        .any(|seg| seg.is_empty() || seg == "." || seg == ".."),
                "Unsafe relative UI fuzz spec path `{rel_inside}`"
            );

            let bytes = read_git_blob_bounded(
                bare_repo,
                &format!("{base}:{repo_rel}"),
                MAX_SPEC_FILE_BYTES,
            )?;
            total_bytes = total_bytes.saturating_add(bytes.len());
            ensure!(
                total_bytes <= MAX_SPEC_DIR_TOTAL_BYTES,
                "Base-frozen UI fuzz spec directory exceeds {MAX_SPEC_DIR_TOTAL_BYTES} byte limit"
            );

            files.insert(rel_inside.to_owned(), bytes);
            if is_target {
                found_target = true;
                target_rel = Some(rel_inside.to_owned());
            }
        }
        ensure!(
            found_target,
            "Base-frozen UI fuzz spec `{spec_path}` was not found in base commit `{base}`"
        );
        Ok(FrozenFuzzSpec {
            files,
            entry_rel: target_rel.unwrap(),
        })
    } else {
        files.insert(
            "universal.ts".to_owned(),
            synthesize_universal_spec(&cfg.invariants).into_bytes(),
        );
        Ok(FrozenFuzzSpec {
            files,
            entry_rel: "universal.ts".to_owned(),
        })
    }
}

/// Exports the base-frozen Bombadil spec (or synthesizes the universal invariants
/// spec when `cfg.spec` is `None`) into a read-only verifier-owned temporary
/// directory mounted at `/spec` inside `bwrap`.
///
/// Returns `(ReadonlySpecDirGuard, relative_spec_path_inside_spec_dir)` so
/// dropping the guard restores writable permissions before removing the directory.
pub fn prepare_base_frozen_spec_dir(
    bare_repo: &Path,
    base: &str,
    cfg: &AppFuzzConfig,
) -> Result<(ReadonlySpecDirGuard, String)> {
    let loaded = load_base_frozen_spec(bare_repo, base, cfg)?;
    loaded.materialize()
}

/// Runs `ORDER_UP_FUZZ_DRIVER` against `work` and base-frozen `spec_dir` with a
/// hard wall-clock budget derived from `[app.fuzz]`.
pub fn evaluate(
    work: &Path,
    spec_dir: &Path,
    spec_rel: &str,
    spec_sha256: &std::collections::BTreeMap<String, String>,
    app: &Value,
    cfg: &AppFuzzConfig,
    seed: u64,
) -> std::result::Result<UiFuzzEvidence, BrowserUnavailable> {
    let driver = std::env::var("ORDER_UP_FUZZ_DRIVER").map_err(|_| BrowserUnavailable {
        kind: UnavailableKind::Driver,
    })?;
    let payload = json!({
        "app": app,
        "fuzz": {
            "spec_rel": spec_rel,
            "spec_label": cfg.spec.clone().unwrap_or_else(|| "universal".to_owned()),
            "spec_sha256": spec_sha256,
            "seed": seed,
            "time_budget_secs": cfg.time_budget_secs,
            "max_steps": cfg.max_steps,
            "shrink_budget_secs": cfg.shrink_budget_secs,
            "invariants": cfg.invariants,
            "shadow": cfg.shadow,
        }
    });
    let input = serde_json::to_vec(&payload).map_err(|_| BrowserUnavailable {
        kind: UnavailableKind::Driver,
    })?;

    let mut child = Command::new(&driver)
        .arg(work)
        .arg(spec_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|_| BrowserUnavailable {
            kind: UnavailableKind::Driver,
        })?;

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(&input);
    }

    let mut stdout_pipe = child.stdout.take().ok_or(BrowserUnavailable {
        kind: UnavailableKind::Driver,
    })?;
    let reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = std::io::Read::read_to_end(&mut stdout_pipe, &mut buf);
        buf
    });

    // Hard outer deadline: fuzz budget + shrink budget + 60s headroom for app & browser startup.
    let budget_secs = cfg
        .time_budget_secs
        .saturating_add(cfg.shrink_budget_secs)
        .saturating_add(60);
    let deadline = Instant::now() + Duration::from_secs(budget_secs);
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = reader.join();
                    return Err(BrowserUnavailable {
                        kind: UnavailableKind::Timeout,
                    });
                }
                order_up_gate::wait_for_child_exit(
                    [child.id()],
                    deadline.saturating_duration_since(Instant::now()),
                );
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = reader.join();
                return Err(BrowserUnavailable {
                    kind: UnavailableKind::Driver,
                });
            }
        }
    };
    let stdout = reader.join().unwrap_or_default();
    if !status.success() {
        return Err(BrowserUnavailable {
            kind: if status.code() == Some(2) {
                UnavailableKind::Startup
            } else {
                UnavailableKind::Driver
            },
        });
    }

    let mut parsed: UiFuzzEvidence =
        serde_json::from_slice(&stdout).map_err(|_| BrowserUnavailable {
            kind: UnavailableKind::Driver,
        })?;
    // Enforce deterministic fields owned by the verifier policy regardless of driver output.
    parsed.seed = seed;
    parsed.shadow = cfg.shadow;
    parsed.spec = Some(cfg.spec.clone().unwrap_or_else(|| "universal".to_owned()));
    parsed.invariants = cfg.invariants.clone();

    if parsed.passed {
        println!(
            "UI_FUZZ passed (seed={seed}, steps={}, spec={})",
            parsed.steps_executed,
            parsed.spec.as_deref().unwrap_or("universal"),
        );
    } else {
        let mode = if parsed.shadow { "shadow" } else { "enforced" };
        println!(
            "UI_FUZZ {mode} violation (seed={seed}, properties={}, shrunk={}, steps={}->{})",
            parsed.violated_properties.join(","),
            parsed.shrunk,
            parsed.original_steps.unwrap_or(parsed.steps_executed),
            parsed.shrunk_steps.unwrap_or(parsed.steps_executed),
        );
    }
    let _ = std::io::stdout().flush();

    Ok(parsed)
}

/// Restores write bits on a read-only `TempDir` before drop so temp cleanup succeeds cleanly.
#[derive(Debug)]
pub struct ReadonlySpecDirGuard {
    pub dir: Option<TempDir>,
}

impl Drop for ReadonlySpecDirGuard {
    fn drop(&mut self) {
        if let Some(dir) = self.dir.take() {
            let root = dir.path();
            let _ = restore_writable_recursive(root);
            drop(dir);
        }
    }
}

fn restore_writable_recursive(path: &Path) -> std::io::Result<()> {
    let meta = std::fs::symlink_metadata(path)?;
    if meta.file_type().is_dir() {
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let _ = restore_writable_recursive(&entry.path());
        }
    } else if meta.file_type().is_file() {
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_seed_is_stable_and_sensitive_to_inputs() {
        let s1 = derive_deterministic_seed("demo", "aaa", "bbb");
        let s2 = derive_deterministic_seed("demo", "aaa", "bbb");
        let s3 = derive_deterministic_seed("demo", "aaa", "ccc");
        let s4 = derive_deterministic_seed("other", "aaa", "bbb");
        assert_eq!(s1, s2);
        assert_ne!(s1, 0);
        assert_ne!(s1, s3);
        assert_ne!(s1, s4);
    }

    #[test]
    fn synthesize_universal_spec_includes_only_requested_invariants() {
        let spec = synthesize_universal_spec(&[
            "no_uncaught_exceptions".to_owned(),
            "no_http_5xx".to_owned(),
            "no_dead_routes".to_owned(),
        ]);
        assert!(spec.contains("export { defaultActions }"));
        assert!(spec.contains("export { noUncaughtExceptions }"));
        assert!(spec.contains("export const noHttp5xx: Formula"));
        assert!(spec.contains("export const noDeadRoutes: Formula"));
        assert!(!spec.contains("noConsoleErrors"));
        assert!(!spec.contains("noHttpErrorCodes"));
    }

    #[test]
    fn prepare_base_frozen_spec_dir_reads_only_base_commit_and_rejects_symlinks() {
        let repo_dir = TempDir::new().unwrap();
        let repo = repo_dir.path();
        let git = |args: &[&str]| {
            let out = Command::new("git")
                .current_dir(repo)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        git(&["init", "-q"]);
        std::fs::create_dir_all(repo.join(".order-up/fuzz")).unwrap();
        std::fs::write(
            repo.join(".order-up/fuzz/spec.ts"),
            "// base frozen spec v1\nexport * from \"@antithesishq/bombadil/browser/defaults\";\n",
        )
        .unwrap();
        git(&["add", "."]);
        git(&[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.org",
            "commit",
            "-qm",
            "base",
        ]);
        let base = git(&["rev-parse", "HEAD"]);

        // Candidate tampers with spec.ts — verifier must still read base!
        std::fs::write(
            repo.join(".order-up/fuzz/spec.ts"),
            "// tampered candidate\n",
        )
        .unwrap();
        git(&["add", "."]);
        git(&[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.org",
            "commit",
            "-qm",
            "candidate",
        ]);

        let cfg = AppFuzzConfig {
            trigger: vec!["scheduled".to_owned()],
            spec: Some(".order-up/fuzz/spec.ts".to_owned()),
            seed: Some(42),
            time_budget_secs: 30,
            max_steps: 100,
            shrink_budget_secs: 10,
            invariants: vec!["no_uncaught_exceptions".to_owned()],
            shadow: true,
        };
        let (guard, rel) = prepare_base_frozen_spec_dir(&repo.join(".git"), &base, &cfg).unwrap();
        let exported =
            std::fs::read_to_string(guard.dir.as_ref().unwrap().path().join(&rel)).unwrap();
        assert!(
            exported.contains("base frozen spec v1"),
            "exported:\n{exported}"
        );
        assert!(!exported.contains("tampered candidate"));
        drop(guard);

        // Symlink spec in base commit is rejected.
        let mut sym_cfg = cfg.clone();
        sym_cfg.spec = Some(".order-up/fuzz/link.ts".to_owned());
        #[cfg(unix)]
        std::os::unix::fs::symlink("spec.ts", repo.join(".order-up/fuzz/link.ts")).unwrap();
        git(&["add", "."]);
        git(&[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.org",
            "commit",
            "-qm",
            "symlink",
        ]);
        let sym_base = git(&["rev-parse", "HEAD"]);
        let err = prepare_base_frozen_spec_dir(&repo.join(".git"), &sym_base, &sym_cfg)
            .unwrap_err()
            .to_string();
        assert!(err.contains("disallowed git mode"), "err: {err}");
    }
}
