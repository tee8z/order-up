//! Git mirror management, commit archive extraction, and diff helpers.

use std::collections::HashMap;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail};

pub const NIX_HOST_PATHS: &[&str] = &["nix", "flake.nix", "flake.lock"];
pub const SERVER_INPUT_PATHS: &[&str] = &["Cargo.toml", "Cargo.lock", "crates"];
pub const BOARD_INPUT_PATHS: &[&str] = &["Cargo.toml", "Cargo.lock", "crates/order-up-board"];

pub fn validate_sha(value: &str) -> Result<()> {
    if value.len() != 40
        || !value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        bail!("invalid git revision sha: {value:?}");
    }
    Ok(())
}

pub fn validate_branch(value: &str) -> Result<()> {
    if value.is_empty()
        || value.starts_with('-')
        || value.contains("..")
        || value.ends_with('/')
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'))
    {
        bail!("invalid git branch: {value:?}");
    }
    Ok(())
}

pub fn validate_repo(value: &str) -> Result<()> {
    if value.is_empty() || value.starts_with('-') || value.bytes().any(|b| b < 0x20 || b == 0x7f) {
        bail!("invalid git repository URL or path: {value:?}");
    }
    Ok(())
}

/// Ensure a bare mirror exists at `mirror` and fetch `branch` from `repo`, returning its 40-hex SHA.
pub fn fetch_branch(
    mirror: &Path,
    repo: &str,
    branch: &str,
    env: &HashMap<String, String>,
) -> Result<String> {
    validate_repo(repo)?;
    validate_branch(branch)?;
    if !mirror.join("HEAD").is_file() {
        if let Some(parent) = mirror.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let status = Command::new("git")
            .args(["init", "-q", "--bare"])
            .arg(mirror)
            .envs(env)
            .status()
            .context("spawn git init --bare")?;
        if !status.success() {
            bail!("git init --bare failed with status {status}");
        }
    }
    let refspec = format!("+refs/heads/{branch}:refs/heads/{branch}");
    let out = Command::new("git")
        .arg("-C")
        .arg(mirror)
        .args(["fetch", "-q", "--no-tags", "--", repo, &refspec])
        .envs(env)
        .output()
        .context("spawn git fetch")?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        bail!("git fetch failed: {}", stderr.trim());
    }
    let rev = Command::new("git")
        .arg("-C")
        .arg(mirror)
        .args([
            "rev-parse",
            "--verify",
            &format!("refs/heads/{branch}^{{commit}}"),
        ])
        .envs(env)
        .output()
        .context("spawn git rev-parse")?;
    if !rev.status.success() {
        let stderr = String::from_utf8_lossy(&rev.stderr);
        bail!("git rev-parse failed: {}", stderr.trim());
    }
    let sha = String::from_utf8_lossy(&rev.stdout).trim().to_string();
    validate_sha(&sha)?;
    Ok(sha)
}

pub fn git_commit_exists(mirror: &Path, sha: &str, env: &HashMap<String, String>) -> bool {
    if validate_sha(sha).is_err() || !mirror.join("HEAD").is_file() {
        return false;
    }
    Command::new("git")
        .arg("-C")
        .arg(mirror)
        .args(["cat-file", "-e", &format!("{sha}^{{commit}}")])
        .envs(env)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Return changed file paths between `base_sha` and `target_sha` restricted to `paths`,
/// or `None` if git diff could not run (for example when `base_sha` is absent from the mirror).
pub fn git_diff_paths(
    mirror: &Path,
    base_sha: &str,
    target_sha: &str,
    paths: &[&str],
    env: &HashMap<String, String>,
) -> Option<Vec<String>> {
    if validate_sha(base_sha).is_err() || validate_sha(target_sha).is_err() {
        return None;
    }
    let mut cmd = Command::new("git");
    cmd.arg("-C")
        .arg(mirror)
        .args(["diff", "--name-only", base_sha, target_sha, "--"]);
    for p in paths {
        cmd.arg(p);
    }
    let out = cmd.envs(env).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let files = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect();
    Some(files)
}

/// Extract `sha` from bare `mirror` into `dest_dir` via `git archive` piped to `tar`.
pub fn extract_commit_archive(
    mirror: &Path,
    sha: &str,
    dest_dir: &Path,
    env: &HashMap<String, String>,
) -> Result<()> {
    validate_sha(sha)?;
    std::fs::create_dir_all(dest_dir)?;
    let mut archive = Command::new("git")
        .arg("-C")
        .arg(mirror)
        .args(["archive", "--format=tar", sha])
        .envs(env)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("spawn git archive")?;

    let archive_stdout = archive
        .stdout
        .take()
        .context("capture git archive stdout")?;
    let tar_out = Command::new("tar")
        .arg("-xf")
        .arg("-")
        .arg("-C")
        .arg(dest_dir)
        .envs(env)
        .stdin(Stdio::from(archive_stdout))
        .output()
        .context("spawn tar")?;

    let archive_out = archive.wait_with_output().context("wait git archive")?;
    if !archive_out.status.success() {
        bail!(
            "git archive failed: {}",
            String::from_utf8_lossy(&archive_out.stderr).trim()
        );
    }
    if !tar_out.status.success() {
        bail!(
            "tar extract failed: {}",
            String::from_utf8_lossy(&tar_out.stderr).trim()
        );
    }
    Ok(())
}

/// Read the NixOS-activated revision SHA from `host_revision_file` if present and valid.
pub fn read_host_revision(host_revision_file: &Path) -> Option<String> {
    let text = std::fs::read_to_string(host_revision_file).ok()?;
    let sha = text.trim();
    if validate_sha(sha).is_ok() {
        Some(sha.to_string())
    } else {
        None
    }
}

/// Compute NixOS host-level files changed between `host_revision_file` and `sha`.
pub fn compute_nix_pending(
    mirror: &Path,
    host_revision_file: &Path,
    sha: &str,
    env: &HashMap<String, String>,
) -> (Option<String>, Vec<String>) {
    let Some(host_rev) = read_host_revision(host_revision_file) else {
        return (None, Vec::new());
    };
    if host_rev == sha {
        return (Some(host_rev), Vec::new());
    }
    if !git_commit_exists(mirror, &host_rev, env) {
        return (Some(host_rev), Vec::new());
    }
    let pending = git_diff_paths(mirror, &host_rev, sha, NIX_HOST_PATHS, env).unwrap_or_default();
    (Some(host_rev), pending)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_shas_and_branches() {
        assert!(validate_sha(&"a".repeat(40)).is_ok());
        assert!(validate_sha("short").is_err());
        assert!(validate_sha(&"G".repeat(40)).is_err());
        assert!(validate_branch("main").is_ok());
        assert!(validate_branch("feat/order-up").is_ok());
        assert!(validate_branch("../oops").is_err());
        assert!(validate_branch("-flag").is_err());
        assert!(validate_branch("trailing/").is_err());
        assert!(validate_repo("-evil").is_err());
        assert!(validate_repo("https://github.com/example/order-up.git").is_ok());
        // Control bytes (< 0x20) and DEL (0x7f) must be rejected while space (0x20) is permitted.
        assert!(validate_repo("/tmp/my repo").is_ok());
        assert!(validate_repo("bad\x1frepo").is_err());
        assert!(validate_repo("bad\x00repo").is_err());
        assert!(validate_repo("bad\x7frepo").is_err());
    }

    #[test]
    fn git_commit_exists_and_diff_paths_validate_inputs() {
        let tmp = tempfile::tempdir().unwrap();
        let mirror = tmp.path().join("mirror.git");
        let env = HashMap::new();
        let sha_a = "a".repeat(40);
        let sha_b = "b".repeat(40);
        // Non-existent mirror or invalid SHA must return false / error.
        assert!(!git_commit_exists(&mirror, &sha_a, &env));
        assert!(!git_commit_exists(&mirror, "not-a-sha", &env));
        assert!(git_diff_paths(&mirror, "bad", &sha_b, NIX_HOST_PATHS, &env).is_none());
        assert!(git_diff_paths(&mirror, &sha_a, "bad", NIX_HOST_PATHS, &env).is_none());

        // Real git mirror: `HEAD` is a valid git ref but NOT a 40-hex SHA; both guards must reject it.
        let seed = tmp.path().join("seed");
        std::fs::create_dir_all(&seed).unwrap();
        let run_git = |dir: &Path, args: &[&str]| {
            let st = Command::new("git")
                .args([
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.hooksPath=/dev/null",
                ])
                .arg("-C")
                .arg(dir)
                .args(args)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@example.invalid")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@example.invalid")
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        run_git(&seed, &["init", "-q", "-b", "main"]);
        std::fs::write(seed.join("flake.nix"), "{ }\n").unwrap();
        run_git(&seed, &["add", "flake.nix"]);
        run_git(&seed, &["commit", "-q", "-m", "chore: init"]);
        let out = Command::new("git")
            .arg("-C")
            .arg(&seed)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap();
        let valid_sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let clone_st = Command::new("git")
            .args([
                "clone",
                "--bare",
                "-q",
                seed.to_str().unwrap(),
                mirror.to_str().unwrap(),
            ])
            .status()
            .unwrap();
        assert!(clone_st.success());

        assert!(git_commit_exists(&mirror, &valid_sha, &env));
        assert!(!git_commit_exists(&mirror, "HEAD", &env));
        assert!(git_diff_paths(&mirror, &valid_sha, "HEAD", NIX_HOST_PATHS, &env).is_none());
        assert!(git_diff_paths(&mirror, "HEAD", &valid_sha, NIX_HOST_PATHS, &env).is_none());
    }
}
