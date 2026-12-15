//! Safe filesystem operations for order up user-space auto-deployment.
//!
//! All state mutations use atomic write-and-rename, validate canonical `/nix/store`
//! package paths (rejecting symlinks outside `/nix/store` and paths containing
//! embedded control characters), and preserve `node_modules` and `.git` inside
//! the Paseo plugin directory.

use std::collections::HashSet;
use std::fs;
use std::io::Write;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Serialize;

pub const KEEP_GC_ROOTS: usize = 3;
pub const PLUGIN_PRESERVE_TOP: &[&str] = &["node_modules", ".git"];
pub const PLUGIN_MANIFEST_FILE: &str = ".order-up-autodeploy-manifest.json";

/// Pure string validator for canonical `/nix/store/<32-nixbase32>-<name>` paths without
/// control characters.
pub(crate) fn is_valid_store_path_str(raw: &str) -> bool {
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return false;
    }
    let Some(rest) = raw.strip_prefix("/nix/store/") else {
        return false;
    };
    let Some(entry) = rest.split('/').next() else {
        return false;
    };
    if entry.len() < 34 {
        return false;
    }
    let (hash, tail) = entry.split_at(32);
    if !tail.starts_with('-') || tail.len() < 2 {
        return false;
    }
    hash.bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'd' | b'f'..=b'n' | b'p'..=b's' | b'v'..=b'z'))
}

/// Validate a canonical `/nix/store/<32-nixbase32>-<name>` path without control characters.
pub fn validate_store_path(path: &Path) -> Option<PathBuf> {
    let resolved = fs::canonicalize(path).ok()?;
    let raw = resolved.to_str()?;
    is_valid_store_path_str(raw).then_some(resolved)
}

/// Check that `candidate` resolves to a regular executable file inside `root` (and when
/// `require_store` is true, that the resolved binary is also a valid `/nix/store` path).
fn validate_binary_in_root(
    resolved_root: &Path,
    bin_names: &[&str],
    require_store: bool,
) -> Option<PathBuf> {
    if !resolved_root.is_dir() {
        return None;
    }
    for bin_name in bin_names {
        let candidate = resolved_root.join("bin").join(bin_name);
        let Ok(resolved_bin) = fs::canonicalize(&candidate) else {
            continue;
        };
        if require_store && validate_store_path(&resolved_bin).is_none() {
            continue;
        }
        let Ok(meta) = fs::metadata(&resolved_bin) else {
            continue;
        };
        if meta.is_file() && (meta.permissions().mode() & 0o111) != 0 {
            return Some(resolved_root.to_path_buf());
        }
    }
    None
}

/// Validate that `package_root` resolves to a `/nix/store` directory containing at least one
/// executable binary from `bin_names` under `bin/`.
pub fn validate_binary_package(package_root: &Path, bin_names: &[&str]) -> Option<PathBuf> {
    let resolved_root = validate_store_path(package_root)?;
    validate_binary_in_root(&resolved_root, bin_names, true)
}

/// Write JSON atomically with mode 0600 (creating parent directories as needed).
pub fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create directory {}", parent.display()))?;
    }
    let bytes = serde_json::to_vec_pretty(value).context("serialize json")?;
    let parent = path
        .parent()
        .context("target path has no parent directory")?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".tmp-")
        .tempfile_in(parent)
        .with_context(|| format!("create tempfile in {}", parent.display()))?;
    tmp.write_all(&bytes)?;
    tmp.write_all(b"\n")?;
    tmp.as_file().sync_all()?;
    let mut perms = tmp.as_file().metadata()?.permissions();
    perms.set_mode(0o600);
    tmp.as_file().set_permissions(perms)?;
    tmp.persist(path)
        .map_err(|e| e.error)
        .with_context(|| format!("persist {}", path.display()))?;
    Ok(())
}

/// Atomically create or replace symlink `link_path -> target`.
pub fn atomic_symlink(target: &Path, link_path: &Path) -> Result<()> {
    let parent = link_path
        .parent()
        .context("symlink path has no parent directory")?;
    fs::create_dir_all(parent)?;
    let tmp_name = format!(
        ".tmp-link-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let tmp_path = parent.join(tmp_name);
    let _ = fs::remove_file(&tmp_path);
    symlink(target, &tmp_path)
        .with_context(|| format!("symlink {} -> {}", tmp_path.display(), target.display()))?;
    if let Err(err) = fs::rename(&tmp_path, link_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err).with_context(|| format!("replace symlink {}", link_path.display()));
    }
    Ok(())
}

/// Remove a file, symlink, or directory tree cleanly (ignoring NotFound).
pub fn remove_tree(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("stat {}", path.display())),
        Ok(meta) => {
            if meta.file_type().is_dir() {
                fs::remove_dir_all(path).with_context(|| format!("remove dir {}", path.display()))
            } else {
                fs::remove_file(path).with_context(|| format!("remove file {}", path.display()))
            }
        }
    }
}

/// Copy a directory tree without following symlinks, skipping top-level entries in `skip_top`.
pub fn copy_tree_no_symlinks(src: &Path, dst: &Path, skip_top: &[&str]) -> Result<()> {
    let skip: HashSet<&str> = skip_top.iter().copied().collect();
    copy_dir_recursive(src, dst, &skip, true)
}

fn copy_dir_recursive(
    src: &Path,
    dst: &Path,
    skip_top: &HashSet<&str>,
    is_top: bool,
) -> Result<()> {
    fs::create_dir_all(dst).with_context(|| format!("create dir {}", dst.display()))?;
    for entry in fs::read_dir(src).with_context(|| format!("read dir {}", src.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        if is_top && name.to_str().is_some_and(|s| skip_top.contains(s)) {
            continue;
        }
        let src_path = entry.path();
        let dst_path = dst.join(&name);
        let meta = fs::symlink_metadata(&src_path)?;
        if meta.file_type().is_symlink() {
            bail!(
                "refusing symlink inside managed tree: {}",
                src_path.display()
            );
        }
        if meta.file_type().is_dir() {
            copy_dir_recursive(&src_path, &dst_path, skip_top, false)?;
        } else if meta.file_type().is_file() {
            fs::copy(&src_path, &dst_path).with_context(|| {
                format!("copy {} -> {}", src_path.display(), dst_path.display())
            })?;
            let mut perms = fs::metadata(&dst_path)?.permissions();
            let src_mode = meta.permissions().mode();
            perms.set_mode(src_mode & 0o777);
            fs::set_permissions(&dst_path, perms)?;
        }
    }
    Ok(())
}

/// Synchronize `source_plugin` into `target_plugin`, replacing all top-level entries
/// except `node_modules` and `.git` (which are preserved untouched).
pub fn sync_plugin_dir(source_plugin: &Path, target_plugin: &Path) -> Result<()> {
    if !source_plugin.is_dir() {
        bail!(
            "source plugin directory missing: {}",
            source_plugin.display()
        );
    }
    fs::create_dir_all(target_plugin)
        .with_context(|| format!("create plugin dir {}", target_plugin.display()))?;

    let skip: HashSet<&str> = PLUGIN_PRESERVE_TOP.iter().copied().collect();
    let mut desired_top: HashSet<String> = HashSet::new();
    for entry in fs::read_dir(source_plugin)? {
        let entry = entry?;
        if let Some(name) = entry.file_name().to_str()
            && !skip.contains(name)
        {
            desired_top.insert(name.to_string());
        }
    }

    // Remove stale entries no longer present in the new commit (preserving node_modules and .git).
    for entry in fs::read_dir(target_plugin)? {
        let entry = entry?;
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        if skip.contains(name) || name == PLUGIN_MANIFEST_FILE {
            continue;
        }
        if !desired_top.contains(name) {
            remove_tree(&entry.path())?;
        }
    }

    // Copy fresh files over (removing existing non-preserved target entries first so type swaps work).
    for name in &desired_top {
        let src_path = source_plugin.join(name);
        let dst_path = target_plugin.join(name);
        let src_meta = fs::symlink_metadata(&src_path)?;
        if src_meta.file_type().is_symlink() {
            bail!(
                "refusing symlink inside plugin source: {}",
                src_path.display()
            );
        }
        remove_tree(&dst_path)?;
        if src_meta.file_type().is_dir() {
            copy_dir_recursive(&src_path, &dst_path, &HashSet::new(), false)?;
        } else if src_meta.file_type().is_file() {
            fs::copy(&src_path, &dst_path)?;
            let mut perms = fs::metadata(&dst_path)?.permissions();
            perms.set_mode(src_meta.permissions().mode() & 0o777);
            fs::set_permissions(&dst_path, perms)?;
        }
    }
    Ok(())
}

/// Snapshot `target_plugin` (excluding `node_modules` and `.git`) into `backup_dir`.
pub fn backup_plugin_dir(target_plugin: &Path, backup_dir: &Path) -> Result<()> {
    remove_tree(backup_dir)?;
    if !target_plugin.is_dir() {
        return Ok(());
    }
    copy_tree_no_symlinks(target_plugin, backup_dir, PLUGIN_PRESERVE_TOP)
}

/// Restore `target_plugin` from `backup_dir` (preserving `node_modules` and `.git`).
pub fn restore_plugin_from_backup(backup_dir: &Path, target_plugin: &Path) -> Result<()> {
    if !backup_dir.is_dir() {
        return Ok(());
    }
    sync_plugin_dir(backup_dir, target_plugin)
}

/// Prune old GC root symlinks in `roots_dir` matching `prefix`, keeping any link
/// whose resolved target is in `keep_targets`, plus the newest `keep_count` entries.
pub fn prune_gc_roots(
    roots_dir: &Path,
    prefix: &str,
    keep_targets: &[PathBuf],
    keep_count: usize,
) -> Result<()> {
    if !roots_dir.is_dir() {
        return Ok(());
    }
    let kept: HashSet<PathBuf> = keep_targets
        .iter()
        .filter_map(|p| fs::canonicalize(p).ok())
        .collect();

    let mut entries: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for entry in fs::read_dir(roots_dir)? {
        let entry = entry?;
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        if !name.starts_with(prefix) {
            continue;
        }
        let path = entry.path();
        let mtime = fs::symlink_metadata(&path)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        entries.push((mtime, path));
    }
    entries.sort_by_key(|b| std::cmp::Reverse(b.0));

    for (idx, (_, path)) in entries.into_iter().enumerate() {
        if idx < keep_count {
            continue;
        }
        if let Ok(resolved) = fs::canonicalize(&path)
            && kept.contains(&resolved)
        {
            continue;
        }
        let _ = fs::remove_file(&path);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_non_store_and_control_char_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let fake = tmp.path().join("bin");
        fs::create_dir_all(&fake).unwrap();
        let exe = fake.join("order-up-server");
        fs::write(&exe, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o755)).unwrap();

        assert!(validate_store_path(tmp.path()).is_none());
        assert!(validate_binary_package(tmp.path(), &["order-up-server"]).is_none());
    }

    #[test]
    fn sync_plugin_preserves_node_modules_and_git() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        fs::create_dir_all(dst.join("node_modules/pkg")).unwrap();
        fs::write(dst.join("node_modules/pkg/index.js"), "keep").unwrap();
        fs::create_dir_all(dst.join(".git")).unwrap();
        fs::write(dst.join(".git/HEAD"), "ref: refs/heads/main").unwrap();
        fs::write(dst.join("stale.ts"), "old").unwrap();

        fs::create_dir_all(&src).unwrap();
        fs::write(src.join("index.client.tsx"), "v2").unwrap();
        fs::write(src.join("paseo-plugin.json"), r#"{"id":"lific-inbox"}"#).unwrap();

        sync_plugin_dir(&src, &dst).unwrap();

        assert_eq!(
            fs::read_to_string(dst.join("index.client.tsx")).unwrap(),
            "v2"
        );
        assert_eq!(
            fs::read_to_string(dst.join("node_modules/pkg/index.js")).unwrap(),
            "keep"
        );
        assert_eq!(
            fs::read_to_string(dst.join(".git/HEAD")).unwrap(),
            "ref: refs/heads/main"
        );
        assert!(!dst.join("stale.ts").exists());
        let mode = fs::metadata(dst.join("index.client.tsx"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_ne!(mode, 0o777, "sync_plugin_dir must mask mode, not OR 0o777");
    }

    #[test]
    fn store_path_str_validates_nixbase32_length_and_control_chars() {
        let valid_hash = "0123456789abcdfghijklmnpqrsvwxyz";
        assert_eq!(valid_hash.len(), 32);
        // Exact minimum entry length 34: 32 hash + '-' + 1 char name.
        assert!(is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-a"
        )));
        assert!(is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-order-up-server-0.1.0/bin/order-up-server"
        )));
        // Printable space (0x20) and '~' (0x7e) allowed; control chars (< 0x20, 0x7f) rejected.
        assert!(is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-pkg/a ~b"
        )));
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-pkg\n/nix/store/{valid_hash}-ok"
        )));
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-pkg\x1f"
        )));
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-pkg\x7f"
        )));
        // Length 33 ("-" with empty name) and missing hyphen rejected.
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-"
        )));
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}_pkg"
        )));
        // Invalid nixbase32 characters (e, o, t, u) rejected.
        assert!(!is_valid_store_path_str(
            "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-pkg"
        ));
        assert!(!is_valid_store_path_str("/tmp/not-store"));
    }

    #[test]
    fn validate_binary_in_root_requires_regular_executable_file() {
        let tmp = tempfile::tempdir().unwrap();
        let pkg = tmp.path().join("pkg");
        let bin_dir = pkg.join("bin");
        fs::create_dir_all(&bin_dir).unwrap();

        // Not a directory -> None.
        let plain_file = tmp.path().join("plain");
        fs::write(&plain_file, "x").unwrap();
        assert!(validate_binary_in_root(&plain_file, &["order-up-server"], false).is_none());

        // Non-executable regular file (0o644) -> None.
        let exe = bin_dir.join("order-up-server");
        fs::write(&exe, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(validate_binary_in_root(&pkg, &["order-up-server"], false).is_none());

        // Directory with 0o755 named like a binary -> None (not a regular file).
        let fake_dir = bin_dir.join("dir-bin");
        fs::create_dir_all(&fake_dir).unwrap();
        fs::set_permissions(&fake_dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(validate_binary_in_root(&pkg, &["dir-bin"], false).is_none());

        // Executable regular file (0o755 and 0o100) -> Some(pkg).
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            validate_binary_in_root(&pkg, &["order-up-server"], false),
            Some(fs::canonicalize(&pkg).unwrap())
        );

        // If running on NixOS with a real /nix/store package containing bin/sh, test full store path!
        if let Ok(sh_real) = fs::canonicalize("/bin/sh")
            && sh_real.starts_with("/nix/store/")
            && let Some(store_pkg) = sh_real.parent().and_then(Path::parent)
        {
            assert!(validate_store_path(store_pkg).is_some());
            assert_eq!(
                validate_binary_package(store_pkg, &["sh"]),
                Some(store_pkg.to_path_buf())
            );
        }
    }

    #[test]
    fn atomic_symlink_and_copy_permissions_and_prune_gc_roots() {
        let tmp = tempfile::tempdir().unwrap();
        let t1 = tmp.path().join("t1");
        let t2 = tmp.path().join("t2");
        let t3 = tmp.path().join("t3");
        let t4 = tmp.path().join("t4");
        for t in [&t1, &t2, &t3, &t4] {
            fs::write(t, "x").unwrap();
        }

        // atomic_symlink creates and atomically swaps symlink targets.
        let link = tmp.path().join("links/current");
        atomic_symlink(&t1, &link).unwrap();
        assert_eq!(fs::read_link(&link).unwrap(), t1);
        atomic_symlink(&t2, &link).unwrap();
        assert_eq!(fs::read_link(&link).unwrap(), t2);

        // remove_tree ignores NotFound but surfaces non-NotFound errors (e.g. ENOTDIR).
        remove_tree(&tmp.path().join("does-not-exist")).unwrap();
        assert!(remove_tree(&t1.join("impossible-child")).is_err());

        // copy_tree_no_symlinks preserves 0o644 file permissions (does not OR 0o777).
        let src_tree = tmp.path().join("tree-src");
        let dst_tree = tmp.path().join("tree-dst");
        fs::create_dir_all(&src_tree).unwrap();
        let f = src_tree.join("data.txt");
        fs::write(&f, "hello").unwrap();
        fs::set_permissions(&f, fs::Permissions::from_mode(0o644)).unwrap();
        copy_tree_no_symlinks(&src_tree, &dst_tree, &[]).unwrap();
        let copied_mode = fs::metadata(dst_tree.join("data.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(copied_mode, 0o644);

        // prune_gc_roots handles missing directory cleanly.
        prune_gc_roots(&tmp.path().join("missing-roots"), "server-", &[], 2).unwrap();

        // prune_gc_roots keeps newest `keep_count` matching prefix, keeps pinned targets,
        // and leaves unrelated prefixes untouched.
        let roots = tmp.path().join("roots");
        fs::create_dir_all(&roots).unwrap();
        let keep_pinned = roots.join("server-01-pinned");
        let old_drop = roots.join("server-02-drop");
        let mid_keep = roots.join("server-03-keep");
        let new_keep = roots.join("server-04-keep");
        let other_prefix = roots.join("board-01-other");
        for (idx, (p, target)) in [
            (&keep_pinned, &t1),
            (&old_drop, &t2),
            (&mid_keep, &t3),
            (&new_keep, &t4),
            (&other_prefix, &t4),
        ]
        .into_iter()
        .enumerate()
        {
            symlink(target, p).unwrap();
            // Sleep slightly to guarantee distinct mtime ordering on filesystems with coarse ticks.
            if idx < 4 {
                std::thread::sleep(std::time::Duration::from_millis(15));
            }
        }

        prune_gc_roots(&roots, "server-", std::slice::from_ref(&t1), 2).unwrap();
        assert!(keep_pinned.is_symlink(), "pinned target must survive");
        assert!(!old_drop.exists(), "oldest unpinned root must be pruned");
        assert!(mid_keep.is_symlink(), "2nd newest must survive");
        assert!(new_keep.is_symlink(), "newest must survive");
        assert!(other_prefix.is_symlink(), "unrelated prefix must survive");
    }
}
