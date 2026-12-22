//! Deterministic lockfile-keyed cache resolution for read-only dependency and contract indexes.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::store::{hash_file_sha256, open_regular_file_beneath_root, SafeOpenError};

/// Supported dependency/contract ecosystems for lockfile-keyed cache files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheEcosystem {
    Cargo,
    Npm,
    Python,
    Gomod,
    Contract,
}

impl CacheEcosystem {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cargo => "cargo",
            Self::Npm => "npm",
            Self::Python => "python",
            Self::Gomod => "gomod",
            Self::Contract => "contract",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "cargo" | "rust" => Some(Self::Cargo),
            "npm" | "pnpm" | "ts" | "typescript" => Some(Self::Npm),
            "python" | "pypi" | "uv" => Some(Self::Python),
            "gomod" | "go" => Some(Self::Gomod),
            "contract" | "contracts" => Some(Self::Contract),
            _ => None,
        }
    }
}

/// Deterministic cache lookup result returned by `order-up code-intel cache-path`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheLookup {
    pub ecosystem: CacheEcosystem,
    pub lockfile_sha: String,
    pub path: PathBuf,
    pub exists: bool,
}

/// Compute the deterministic read-only cache file path for a lockfile/spec input:
/// `<cache_dir>/deps-<ecosystem>-<sha256_prefix_16>.sqlite` (or `contracts-<sha16>.sqlite`).
pub fn resolve_cache_entry(
    cache_dir: &Path,
    ecosystem: CacheEcosystem,
    lockfile: &Path,
) -> Result<CacheLookup> {
    if cache_dir.as_os_str().is_empty() {
        bail!("cache directory must not be empty");
    }
    let sha = hash_file_sha256(lockfile)
        .with_context(|| format!("hash lockfile {}", lockfile.display()))?;
    let prefix = &sha[..16.min(sha.len())];
    let filename = match ecosystem {
        CacheEcosystem::Contract => format!("contracts-{prefix}.sqlite"),
        other => format!("deps-{}-{prefix}.sqlite", other.as_str()),
    };
    let path = cache_dir.join(&filename);
    let exists = inspect_cache_entry(cache_dir, &filename, &path)?;
    Ok(CacheLookup {
        ecosystem,
        lockfile_sha: sha,
        path,
        exists,
    })
}

fn inspect_cache_entry(cache_dir: &Path, filename: &str, full_path: &Path) -> Result<bool> {
    match open_regular_file_beneath_root(cache_dir, filename) {
        Ok(_file) => Ok(true),
        Err(SafeOpenError::NotFound) => Ok(false),
        Err(SafeOpenError::PathRejected(reason)) => {
            bail!("unsafe cache entry {}: {reason}", full_path.display())
        }
        Err(SafeOpenError::Io(err)) => {
            Err(err).with_context(|| format!("inspect cache entry {}", full_path.display()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_deterministic_cache_paths_and_detects_hits() {
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join("Cargo.lock");
        std::fs::write(&lock, "version = 4\n").unwrap();
        let cache = dir.path().join("cache");
        std::fs::create_dir_all(&cache).unwrap();

        let miss = resolve_cache_entry(&cache, CacheEcosystem::Cargo, &lock).unwrap();
        assert!(!miss.exists);
        assert_eq!(miss.lockfile_sha.len(), 64);
        assert!(miss
            .path
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("deps-cargo-"));

        std::fs::write(&miss.path, b"placeholder").unwrap();
        let hit = resolve_cache_entry(&cache, CacheEcosystem::Cargo, &lock).unwrap();
        assert!(hit.exists);
        assert_eq!(hit.path, miss.path);

        // Non-existent cache directory reports a clean miss (not an error).
        let absent_dir = dir.path().join("does-not-exist");
        let absent_miss = resolve_cache_entry(&absent_dir, CacheEcosystem::Cargo, &lock).unwrap();
        assert!(!absent_miss.exists);
    }

    #[cfg(unix)]
    #[test]
    fn cache_lookup_rejects_outward_dangling_symlinks_and_special_files() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join("Cargo.lock");
        std::fs::write(&lock, "version = 4\n").unwrap();
        let outside = dir.path().join("outside.sqlite");
        std::fs::write(&outside, b"outside").unwrap();

        let cache = dir.path().join("cache");
        std::fs::create_dir_all(&cache).unwrap();
        let computed = resolve_cache_entry(&cache, CacheEcosystem::Cargo, &lock)
            .unwrap()
            .path;

        // 1. Outward symlink at computed cache entry must fail explicitly.
        symlink(&outside, &computed).unwrap();
        let err = resolve_cache_entry(&cache, CacheEcosystem::Cargo, &lock)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unsafe cache entry"), "unexpected err: {err}");
        std::fs::remove_file(&computed).unwrap();

        // 2. Dangling symlink at computed cache entry must also fail explicitly (not silent miss).
        symlink(dir.path().join("missing.sqlite"), &computed).unwrap();
        let err = resolve_cache_entry(&cache, CacheEcosystem::Cargo, &lock)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unsafe cache entry"), "unexpected err: {err}");
        std::fs::remove_file(&computed).unwrap();

        // 3. FIFO at computed cache entry must fail nonblocking without hanging.
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &computed,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            0,
        )
        .unwrap();
        let err = resolve_cache_entry(&cache, CacheEcosystem::Cargo, &lock)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unsafe cache entry"), "unexpected err: {err}");
    }
}
