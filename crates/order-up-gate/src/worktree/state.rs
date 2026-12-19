//! Persistent per-repository worktree metadata, `[worktree]` config parsing,
//! deterministic port-slot allocation, and 24-hour trash index.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::slots::{flock_ex, flock_un};

pub const DEFAULT_PORT_BASE: u16 = 10_000;
pub const DEFAULT_PORT_STRIDE: u16 = 20;
pub const DEFAULT_TRASH_TTL_HOURS: u64 = 24;
pub const MAX_TRASH_TTL_HOURS: u64 = 720;
pub const TRASH_DIR_NAME: &str = ".order-up-trash";
const STATE_SUBDIR: &str = "order-up-worktree";
const STATE_VERSION: u32 = 1;
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
const MANIFEST_NAMES: &[&str] = &[".order-up.toml", ".orderup.toml", ".kitchen.toml"];

/// Optional `[worktree]` configuration loaded from a repository's `.order-up.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeConfig {
    /// Optional argv executed inside a worktree before stopping/removing it.
    pub teardown: Option<Vec<String>>,
    /// Base port for `ORDER_UP_PORT_BASE` (`port_base + slot * port_stride`).
    pub port_base: u16,
    /// Number of ports reserved per worktree slot (`ORDER_UP_PORT_OFFSET = slot * port_stride`).
    pub port_stride: u16,
    /// Default retention period for trashed worktrees before `gc` removes them.
    pub trash_ttl_hours: u64,
}

impl Default for WorktreeConfig {
    fn default() -> Self {
        Self {
            teardown: None,
            port_base: DEFAULT_PORT_BASE,
            port_stride: DEFAULT_PORT_STRIDE,
            trash_ttl_hours: DEFAULT_TRASH_TTL_HOURS,
        }
    }
}

/// Validate a `[worktree]` TOML table and parse it into [`WorktreeConfig`].
pub fn parse_worktree_table(table: &toml::map::Map<String, toml::Value>) -> Result<WorktreeConfig> {
    const ALLOWED: &[&str] = &["teardown", "port_base", "port_stride", "trash_ttl_hours"];
    for key in table.keys() {
        ensure!(
            ALLOWED.contains(&key.as_str()),
            "Unsupported [worktree] field `{key}` (allowed: {})",
            ALLOWED.join(", ")
        );
    }

    let mut cfg = WorktreeConfig::default();

    if let Some(raw_teardown) = table.get("teardown") {
        let arr = raw_teardown
            .as_array()
            .ok_or_else(|| anyhow!("[worktree].teardown must be an array of non-empty strings"))?;
        ensure!(
            !arr.is_empty(),
            "[worktree].teardown must not be an empty array"
        );
        let mut argv = Vec::with_capacity(arr.len());
        for item in arr {
            let s = item
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("[worktree].teardown entries must be non-empty strings"))?;
            argv.push(s.to_owned());
        }
        cfg.teardown = Some(argv);
    }

    if let Some(raw_base) = table.get("port_base") {
        let n = raw_base
            .as_integer()
            .ok_or_else(|| anyhow!("[worktree].port_base must be an integer"))?;
        ensure!(
            (1024..=60_000).contains(&n),
            "[worktree].port_base must be between 1024 and 60000"
        );
        cfg.port_base = n as u16;
    }

    if let Some(raw_stride) = table.get("port_stride") {
        let n = raw_stride
            .as_integer()
            .ok_or_else(|| anyhow!("[worktree].port_stride must be an integer"))?;
        ensure!(
            (1..=1000).contains(&n),
            "[worktree].port_stride must be between 1 and 1000"
        );
        cfg.port_stride = n as u16;
    }

    if let Some(raw_ttl) = table.get("trash_ttl_hours") {
        let n = raw_ttl
            .as_integer()
            .ok_or_else(|| anyhow!("[worktree].trash_ttl_hours must be an integer"))?;
        ensure!(
            (1..=MAX_TRASH_TTL_HOURS as i64).contains(&n),
            "[worktree].trash_ttl_hours must be between 1 and {MAX_TRASH_TTL_HOURS}"
        );
        cfg.trash_ttl_hours = n as u64;
    }

    Ok(cfg)
}

/// Compute `(port_offset, port_base)` for a worktree slot while bounding
/// `ORDER_UP_PORT_BASE` strictly to `<= 65535` (`u16::MAX`).
pub fn compute_port_window(cfg: &WorktreeConfig, slot: u32) -> (u32, u16) {
    let base = u32::from(cfg.port_base);
    let stride = u32::from(cfg.port_stride).max(1);
    let max_slots = (u32::from(u16::MAX).saturating_sub(base) / stride) + 1;
    let effective_slot = if slot < max_slots {
        slot
    } else if max_slots > 1 {
        1 + ((slot - 1) % (max_slots - 1))
    } else {
        0
    };
    let offset = effective_slot.saturating_mul(stride);
    let port_base = base.saturating_add(offset).min(u32::from(u16::MAX)) as u16;
    (offset, port_base)
}

fn read_bounded_regular_file(path: &Path, max_bytes: u64, label: &str) -> Result<String> {
    let meta = fs::symlink_metadata(path)
        .with_context(|| format!("inspect {label} at {}", path.display()))?;
    if meta.file_type().is_symlink() {
        bail!("refusing to read symlinked {label} at {}", path.display());
    }
    if !meta.file_type().is_file() {
        bail!("{label} at {} is not a regular file", path.display());
    }
    if meta.len() > max_bytes {
        bail!(
            "{label} at {} exceeds maximum size of {max_bytes} bytes",
            path.display()
        );
    }

    let mut open_opts = OpenOptions::new();
    open_opts.read(true);
    #[cfg(unix)]
    open_opts.custom_flags(libc::O_NOFOLLOW);
    let file = open_opts
        .open(path)
        .with_context(|| format!("open {label} at {}", path.display()))?;

    let mut buf = Vec::new();
    file.take(max_bytes + 1)
        .read_to_end(&mut buf)
        .with_context(|| format!("read {label} at {}", path.display()))?;
    if buf.len() as u64 > max_bytes {
        bail!(
            "{label} at {} exceeds maximum size of {max_bytes} bytes",
            path.display()
        );
    }
    String::from_utf8(buf)
        .with_context(|| format!("{label} at {} is not valid UTF-8", path.display()))
}

/// Load optional `[worktree]` configuration from a committed git ref (e.g. `repo.base_ref`)
/// via `git ls-tree` + `git cat-file -s` + `git show` so uncommitted edits or an untrusted
/// branch checked out in `main_worktree` cannot override `[worktree]` settings.
pub(crate) fn load_worktree_config_at_ref(
    repo_dir: &Path,
    git_ref: &str,
) -> Result<WorktreeConfig> {
    if git_ref.is_empty() || git_ref.starts_with('-') {
        bail!("invalid git ref `{git_ref}` for worktree manifest");
    }
    let git_cmd = |args: &[&str]| -> Result<std::process::Output> {
        std::process::Command::new("git")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_ATTR_NOSYSTEM", "1")
            .args([
                "--no-replace-objects",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "core.hooksPath=/dev/null",
                "-C",
            ])
            .arg(repo_dir)
            .args(args)
            .stdin(std::process::Stdio::null())
            .output()
            .with_context(|| format!("run git {:?} in {}", args, repo_dir.display()))
    };
    let commit_spec = format!("{git_ref}^{{commit}}");
    let commit_out = git_cmd(&[
        "rev-parse",
        "--verify",
        "--quiet",
        "--end-of-options",
        &commit_spec,
    ])?;
    if !commit_out.status.success() {
        return Ok(WorktreeConfig::default());
    }
    let base_sha = String::from_utf8_lossy(&commit_out.stdout)
        .trim()
        .to_owned();
    if base_sha.is_empty() {
        return Ok(WorktreeConfig::default());
    }

    for name in MANIFEST_NAMES {
        let ls = git_cmd(&["ls-tree", &base_sha, "--", name])?;
        if !ls.status.success() || ls.stdout.is_empty() {
            continue;
        }
        let meta = String::from_utf8_lossy(&ls.stdout);
        ensure!(
            meta.starts_with("100644 blob "),
            "{name} at {base_sha} must be a regular non-executable blob"
        );
        let obj = format!("{base_sha}:{name}");
        let size_out = git_cmd(&["cat-file", "-s", &obj])?;
        ensure!(size_out.status.success(), "stat {obj} failed");
        let size: u64 = String::from_utf8_lossy(&size_out.stdout)
            .trim()
            .parse()
            .with_context(|| format!("parse size for {obj}"))?;
        ensure!(
            size <= MAX_MANIFEST_BYTES,
            "{name} at {base_sha} exceeds maximum size of {MAX_MANIFEST_BYTES} bytes"
        );

        let show = git_cmd(&["show", &obj])?;
        ensure!(show.status.success(), "read {obj} failed");
        ensure!(
            show.stdout.len() as u64 <= MAX_MANIFEST_BYTES,
            "{name} at {base_sha} exceeds maximum size of {MAX_MANIFEST_BYTES} bytes"
        );
        let raw =
            String::from_utf8(show.stdout).with_context(|| format!("{obj} is not valid UTF-8"))?;
        let parsed: toml::Value =
            toml::from_str(&raw).with_context(|| format!("parse TOML in {obj}"))?;
        if let Some(wt_val) = parsed.get("worktree") {
            let tbl = wt_val
                .as_table()
                .ok_or_else(|| anyhow!("[worktree] in {obj} must be a table"))?;
            return parse_worktree_table(tbl)
                .with_context(|| format!("validate [worktree] in {obj}"));
        }
        return Ok(WorktreeConfig::default());
    }
    Ok(WorktreeConfig::default())
}

/// Load optional `[worktree]` configuration from the repository's main checkout manifest.
pub fn load_worktree_config(main_worktree: &Path) -> Result<WorktreeConfig> {
    for name in MANIFEST_NAMES {
        let path = main_worktree.join(name);
        match fs::symlink_metadata(&path) {
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("inspect worktree config {}", path.display()));
            }
        }
        let raw = read_bounded_regular_file(&path, MAX_MANIFEST_BYTES, "worktree manifest")?;
        let parsed: toml::Value =
            toml::from_str(&raw).with_context(|| format!("parse TOML in {}", path.display()))?;
        if let Some(wt_val) = parsed.get("worktree") {
            let tbl = wt_val
                .as_table()
                .ok_or_else(|| anyhow!("[worktree] in {} must be a table", path.display()))?;
            return parse_worktree_table(tbl)
                .with_context(|| format!("validate [worktree] in {}", path.display()));
        }
        return Ok(WorktreeConfig::default());
    }
    Ok(WorktreeConfig::default())
}

/// Stable identity and deterministic port slot assigned to a worktree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeIdentity {
    pub id: String,
    pub slot: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SlotFile {
    version: u32,
    worktrees: BTreeMap<String, WorktreeIdentity>,
}

impl Default for SlotFile {
    fn default() -> Self {
        Self {
            version: STATE_VERSION,
            worktrees: BTreeMap::new(),
        }
    }
}

/// Metadata persisted for a worktree moved into the 24h trash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrashEntry {
    pub id: String,
    pub repo_common_dir: PathBuf,
    pub original_path: PathBuf,
    pub trash_dir: PathBuf,
    pub worktree_name: String,
    pub branch: Option<String>,
    pub head_oid: String,
    pub merge_reason: String,
    pub trashed_at_unix: i64,
    pub expires_at_unix: i64,
    pub disk_bytes: u64,
    pub worktree_id: String,
    pub port_slot: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TrashIndexFile {
    version: u32,
    entries: Vec<TrashEntry>,
}

impl Default for TrashIndexFile {
    fn default() -> Self {
        Self {
            version: STATE_VERSION,
            entries: Vec::new(),
        }
    }
}

/// Advisory file lock guarding reads/writes of per-repository worktree metadata.
pub struct RepoStateLock {
    file: File,
}

impl RepoStateLock {
    pub fn acquire(git_common_dir: &Path) -> Result<Self> {
        let dir = state_dir(git_common_dir);
        fs::create_dir_all(&dir)
            .with_context(|| format!("create worktree state dir {}", dir.display()))?;
        let lock_path = dir.join("state.lock");
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&lock_path)
            .with_context(|| format!("open {}", lock_path.display()))?;
        flock_ex(&file).with_context(|| format!("lock {}", lock_path.display()))?;
        Ok(Self { file })
    }
}

impl Drop for RepoStateLock {
    fn drop(&mut self) {
        let _ = flock_un(&self.file);
    }
}

pub fn state_dir(git_common_dir: &Path) -> PathBuf {
    git_common_dir.join(STATE_SUBDIR)
}

fn slot_file_path(git_common_dir: &Path) -> PathBuf {
    state_dir(git_common_dir).join("state.json")
}

fn trash_index_path(git_common_dir: &Path) -> PathBuf {
    state_dir(git_common_dir).join("trash.json")
}

/// Canonicalize a path if it exists, otherwise return it as-is.
pub fn normalize_path(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create parent dir {}", parent.display()))?;
    }
    let tmp = path.with_file_name(format!(
        ".{}.tmp-{}-{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("state"),
        std::process::id(),
        Uuid::new_v4().simple()
    ));
    let mut text = serde_json::to_string_pretty(value)?;
    text.push('\n');
    fs::write(&tmp, text).with_context(|| format!("write temp file {}", tmp.display()))?;
    fs::rename(&tmp, path)
        .with_context(|| format!("rename {} -> {}", tmp.display(), path.display()))?;
    Ok(())
}

fn deterministic_id(key: &str, used_ids: &BTreeSet<String>) -> String {
    let mut salt = 0u32;
    loop {
        let input = if salt == 0 {
            key.to_owned()
        } else {
            format!("{key}#{salt}")
        };
        let uuid = Uuid::new_v5(&Uuid::NAMESPACE_OID, input.as_bytes());
        let candidate = uuid.simple().to_string()[..8].to_owned();
        if !used_ids.contains(&candidate) {
            return candidate;
        }
        salt += 1;
    }
}

fn lowest_free_slot(used: &BTreeSet<u32>) -> u32 {
    let mut slot = 0u32;
    while used.contains(&slot) {
        slot += 1;
    }
    slot
}

fn load_slot_file(git_common_dir: &Path) -> Result<SlotFile> {
    let path = slot_file_path(git_common_dir);
    if !path.is_file() {
        return Ok(SlotFile::default());
    }
    let raw = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    let parsed: SlotFile =
        serde_json::from_str(&raw).with_context(|| format!("parse {}", path.display()))?;
    Ok(parsed)
}

/// Ensure every active worktree has a stable `WorktreeIdentity` (ID + port slot),
/// dropping stale paths that are no longer registered worktrees.
pub fn reconcile_identities(
    git_common_dir: &Path,
    active_paths: &[PathBuf],
    _lock: &RepoStateLock,
) -> Result<BTreeMap<PathBuf, WorktreeIdentity>> {
    let mut store = load_slot_file(git_common_dir)?;
    let active_keys: Vec<(PathBuf, String)> = active_paths
        .iter()
        .map(|p| {
            let norm = normalize_path(p);
            let key = norm.to_string_lossy().into_owned();
            (norm, key)
        })
        .collect();
    let active_key_set: BTreeSet<&str> = active_keys.iter().map(|(_, k)| k.as_str()).collect();

    let mut changed = false;
    let before = store.worktrees.len();
    store
        .worktrees
        .retain(|k, _| active_key_set.contains(k.as_str()));
    if store.worktrees.len() != before {
        changed = true;
    }

    let mut used_slots: BTreeSet<u32> = store.worktrees.values().map(|v| v.slot).collect();
    let mut used_ids: BTreeSet<String> = store.worktrees.values().map(|v| v.id.clone()).collect();

    for (_, key) in &active_keys {
        if !store.worktrees.contains_key(key) {
            let slot = lowest_free_slot(&used_slots);
            let id = deterministic_id(key, &used_ids);
            used_slots.insert(slot);
            used_ids.insert(id.clone());
            store
                .worktrees
                .insert(key.clone(), WorktreeIdentity { id, slot });
            changed = true;
        }
    }

    if changed || !slot_file_path(git_common_dir).is_file() {
        write_json_atomic(&slot_file_path(git_common_dir), &store)?;
    }

    let mut out = BTreeMap::new();
    for (norm, key) in active_keys {
        if let Some(ident) = store.worktrees.get(&key) {
            out.insert(norm, ident.clone());
        }
    }
    Ok(out)
}

/// Restore a preferred identity/slot (from a trashed worktree) if unused.
pub fn register_restored_identity(
    git_common_dir: &Path,
    path: &Path,
    preferred_id: &str,
    preferred_slot: u32,
    _lock: &RepoStateLock,
) -> Result<WorktreeIdentity> {
    let mut store = load_slot_file(git_common_dir)?;
    let norm = normalize_path(path);
    let key = norm.to_string_lossy().into_owned();

    let used_slots: BTreeSet<u32> = store.worktrees.values().map(|v| v.slot).collect();
    let used_ids: BTreeSet<String> = store.worktrees.values().map(|v| v.id.clone()).collect();

    let slot = if !used_slots.contains(&preferred_slot) {
        preferred_slot
    } else {
        lowest_free_slot(&used_slots)
    };
    let id = if !preferred_id.is_empty() && !used_ids.contains(preferred_id) {
        preferred_id.to_owned()
    } else {
        deterministic_id(&key, &used_ids)
    };
    let ident = WorktreeIdentity { id, slot };
    store.worktrees.insert(key, ident.clone());
    write_json_atomic(&slot_file_path(git_common_dir), &store)?;
    Ok(ident)
}

/// Remove a worktree's slot entry once it has been moved to trash.
pub fn release_identity(git_common_dir: &Path, path: &Path, _lock: &RepoStateLock) -> Result<()> {
    let mut store = load_slot_file(git_common_dir)?;
    let norm = normalize_path(path);
    let key = norm.to_string_lossy().into_owned();
    if store.worktrees.remove(&key).is_some() {
        write_json_atomic(&slot_file_path(git_common_dir), &store)?;
    }
    Ok(())
}

pub fn load_trash_index(git_common_dir: &Path) -> Result<Vec<TrashEntry>> {
    let path = trash_index_path(git_common_dir);
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let raw = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    let parsed: TrashIndexFile =
        serde_json::from_str(&raw).with_context(|| format!("parse {}", path.display()))?;
    Ok(parsed.entries)
}

pub fn save_trash_index(
    git_common_dir: &Path,
    entries: &[TrashEntry],
    _lock: &RepoStateLock,
) -> Result<()> {
    let payload = TrashIndexFile {
        version: STATE_VERSION,
        entries: entries.to_vec(),
    };
    write_json_atomic(&trash_index_path(git_common_dir), &payload)
}

pub fn write_trash_manifest(entry: &TrashEntry) -> Result<()> {
    write_json_atomic(&entry.trash_dir.join("manifest.json"), entry)
}

/// Strictly validate a trash ID (`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`).
pub fn validate_trash_id(trash_id: &str) -> Result<()> {
    let bytes = trash_id.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        bail!("invalid trash id `{trash_id}`");
    }
    if !bytes[0].is_ascii_alphanumeric() {
        bail!("invalid trash id `{trash_id}`");
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
    {
        bail!("invalid trash id `{trash_id}`");
    }
    Ok(())
}

pub fn make_trash_id(worktree_name: &str) -> String {
    let sanitized: String = worktree_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = sanitized.trim_matches(|c| c == '-' || c == '_');
    let prefix = if trimmed.is_empty() {
        "worktree"
    } else {
        &trimmed[..trimmed.len().min(32)]
    };
    let short_uuid = &Uuid::new_v4().simple().to_string()[..8];
    format!("{prefix}-{short_uuid}")
}

fn verify_trash_root_if_present(trash_root: &Path) -> Result<()> {
    match fs::symlink_metadata(trash_root) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!(
                    "refusing to use symlinked trash directory {}",
                    trash_root.display()
                );
            }
            if !meta.file_type().is_dir() {
                bail!(
                    "trash path {} exists and is not a directory",
                    trash_root.display()
                );
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("inspect {}", trash_root.display())),
    }
}

/// Create (if absent) and verify `.order-up-trash` under `parent` is a regular
/// non-symlink directory.
pub fn ensure_safe_trash_root(parent: &Path) -> Result<PathBuf> {
    let trash_root = parent.join(TRASH_DIR_NAME);
    verify_trash_root_if_present(&trash_root)?;
    match fs::create_dir(&trash_root) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
        Err(err) => {
            return Err(err).with_context(|| format!("create trash root {}", trash_root.display()));
        }
    }
    let meta = fs::symlink_metadata(&trash_root)
        .with_context(|| format!("verify trash root {}", trash_root.display()))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        bail!(
            "refusing to use non-directory or symlinked trash root {}",
            trash_root.display()
        );
    }
    Ok(trash_root)
}

/// Compute the same-filesystem trash directory for a worktree path, rejecting
/// invalid trash IDs or a symlinked `.order-up-trash` root.
pub fn trash_entry_dir(original_worktree_path: &Path, trash_id: &str) -> Result<PathBuf> {
    let parent = original_worktree_path.parent().ok_or_else(|| {
        anyhow!(
            "cannot determine parent directory for worktree {}",
            original_worktree_path.display()
        )
    })?;
    validate_trash_id(trash_id)?;
    let trash_root = parent.join(TRASH_DIR_NAME);
    verify_trash_root_if_present(&trash_root)?;
    Ok(trash_root.join(trash_id))
}

/// Verify that `entry.trash_dir` is a direct non-symlink child of a non-symlink
/// `.order-up-trash` directory and carries a matching `manifest.json` for
/// `expected_repo_common_dir` before removing or restoring it.
pub fn verify_safe_trash_entry_dir(
    entry: &TrashEntry,
    expected_repo_common_dir: &Path,
) -> Result<()> {
    validate_trash_id(&entry.id)?;
    if entry
        .trash_dir
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        bail!(
            "trash directory {} contains parent traversal component",
            entry.trash_dir.display()
        );
    }
    if entry.trash_dir.file_name() != Some(OsStr::new(&entry.id)) {
        bail!(
            "trash directory {} does not match trash id `{}`",
            entry.trash_dir.display(),
            entry.id
        );
    }
    let trash_root = entry.trash_dir.parent().ok_or_else(|| {
        anyhow!(
            "trash directory {} has no parent",
            entry.trash_dir.display()
        )
    })?;
    if trash_root.file_name() != Some(OsStr::new(TRASH_DIR_NAME)) {
        bail!(
            "trash directory {} is not a direct child of {}",
            entry.trash_dir.display(),
            TRASH_DIR_NAME
        );
    }
    let root_meta = fs::symlink_metadata(trash_root)
        .with_context(|| format!("inspect trash root {}", trash_root.display()))?;
    if root_meta.file_type().is_symlink() || !root_meta.file_type().is_dir() {
        bail!(
            "trash root {} is not a regular non-symlink directory",
            trash_root.display()
        );
    }
    let entry_meta = fs::symlink_metadata(&entry.trash_dir)
        .with_context(|| format!("inspect trash dir {}", entry.trash_dir.display()))?;
    if entry_meta.file_type().is_symlink() || !entry_meta.file_type().is_dir() {
        bail!(
            "trash dir {} is not a regular non-symlink directory",
            entry.trash_dir.display()
        );
    }

    let expected_common = normalize_path(expected_repo_common_dir);
    if normalize_path(&entry.repo_common_dir) != expected_common {
        bail!(
            "trash entry `{}` belongs to different repo ({})",
            entry.id,
            entry.repo_common_dir.display()
        );
    }

    let manifest_path = entry.trash_dir.join("manifest.json");
    let manifest_raw =
        read_bounded_regular_file(&manifest_path, MAX_MANIFEST_BYTES, "trash manifest")?;
    let manifest: TrashEntry = serde_json::from_str(&manifest_raw)
        .with_context(|| format!("parse trash manifest {}", manifest_path.display()))?;
    if manifest.id != entry.id {
        bail!(
            "trash manifest id `{}` does not match index id `{}`",
            manifest.id,
            entry.id
        );
    }
    if normalize_path(&manifest.repo_common_dir) != expected_common {
        bail!(
            "trash manifest repo `{}` does not match expected repo `{}`",
            manifest.repo_common_dir.display(),
            expected_common.display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_worktree_table_validates_defaults_and_bounds() {
        let empty = toml::map::Map::new();
        assert_eq!(
            parse_worktree_table(&empty).unwrap(),
            WorktreeConfig::default()
        );

        let parsed: toml::Value = toml::from_str(
            r#"
            teardown = ["docker", "compose", "down"]
            port_base = 12000
            port_stride = 50
            trash_ttl_hours = 48
            "#,
        )
        .unwrap();
        let cfg = parse_worktree_table(parsed.as_table().unwrap()).unwrap();
        assert_eq!(
            cfg.teardown,
            Some(vec!["docker".into(), "compose".into(), "down".into()])
        );
        assert_eq!(cfg.port_base, 12000);
        assert_eq!(cfg.port_stride, 50);
        assert_eq!(cfg.trash_ttl_hours, 48);

        for bad in [
            "unknown = 1",
            "teardown = []",
            "teardown = \"echo hi\"",
            "port_base = 80",
            "port_stride = 0",
            "trash_ttl_hours = 0",
            "trash_ttl_hours = 1000",
        ] {
            let v: toml::Value = toml::from_str(bad).unwrap();
            assert!(
                parse_worktree_table(v.as_table().unwrap()).is_err(),
                "expected error for {bad}"
            );
        }
    }

    #[test]
    fn slot_allocation_is_stable_and_recycles_removed_worktrees() {
        let td = tempfile::tempdir().unwrap();
        let common = td.path().join(".git");
        fs::create_dir_all(&common).unwrap();
        let a = td.path().join("wt-a");
        let b = td.path().join("wt-b");
        let c = td.path().join("wt-c");
        fs::create_dir_all(&a).unwrap();
        fs::create_dir_all(&b).unwrap();
        fs::create_dir_all(&c).unwrap();

        let lock = RepoStateLock::acquire(&common).unwrap();
        let first = reconcile_identities(&common, &[a.clone(), b.clone()], &lock).unwrap();
        let a_id = first[&normalize_path(&a)].clone();
        let b_id = first[&normalize_path(&b)].clone();
        assert_eq!(a_id.slot, 0);
        assert_eq!(b_id.slot, 1);
        assert_ne!(a_id.id, b_id.id);

        // Removing wt-a frees slot 0 while wt-b keeps slot 1 and its ID.
        let second = reconcile_identities(&common, &[b.clone(), c.clone()], &lock).unwrap();
        assert_eq!(second[&normalize_path(&b)], b_id);
        assert_eq!(second[&normalize_path(&c)].slot, 0);
    }

    #[test]
    fn validate_trash_id_enforces_strict_pattern() {
        for good in ["a", "0", "feat-1_2-abcdef12", &"a".repeat(64)] {
            assert!(validate_trash_id(good).is_ok(), "expected ok for `{good}`");
        }
        for bad in [
            "",
            "-bad",
            "_bad",
            ".hidden",
            "..",
            "a/b",
            "a..b",
            "a b",
            &"a".repeat(65),
        ] {
            assert!(validate_trash_id(bad).is_err(), "expected err for `{bad}`");
        }
        let generated = make_trash_id("___weird/name..");
        assert!(
            validate_trash_id(&generated).is_ok(),
            "generated `{generated}`"
        );
    }

    #[test]
    fn compute_port_window_bounds_port_base_to_u16_max() {
        let cfg = WorktreeConfig {
            port_base: 60_000,
            port_stride: 1000,
            ..Default::default()
        };
        for slot in [0, 1, 5, 6, 10, 1000, u32::MAX] {
            let (offset, port_base) = compute_port_window(&cfg, slot);
            assert!(
                u32::from(port_base) <= u32::from(u16::MAX),
                "slot {slot}: port_base {port_base}"
            );
            assert_eq!(
                u32::from(port_base),
                u32::from(cfg.port_base) + offset,
                "slot {slot}"
            );
            if slot > 0 {
                assert!(
                    offset > 0,
                    "wrapped non-main slot {slot} should not collide with slot 0"
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn load_worktree_config_rejects_symlink_and_oversized_manifest() {
        use std::os::unix::fs::symlink;

        let td = tempfile::tempdir().unwrap();
        let target = td.path().join("real.toml");
        fs::write(&target, "version = 2\n").unwrap();
        let repo_sym = td.path().join("repo-sym");
        fs::create_dir_all(&repo_sym).unwrap();
        symlink(&target, repo_sym.join(".order-up.toml")).unwrap();
        let err = load_worktree_config(&repo_sym).unwrap_err();
        assert!(
            err.to_string().contains("symlink"),
            "expected symlink error, got: {err:#}"
        );

        let repo_big = td.path().join("repo-big");
        fs::create_dir_all(&repo_big).unwrap();
        let huge = format!("version = 2\n# {}\n", "x".repeat(70 * 1024));
        fs::write(repo_big.join(".order-up.toml"), huge).unwrap();
        let err = load_worktree_config(&repo_big).unwrap_err();
        assert!(
            err.to_string().contains("exceeds maximum size"),
            "expected size limit error, got: {err:#}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn trash_entry_dir_rejects_symlinked_trash_root() {
        use std::os::unix::fs::symlink;

        let td = tempfile::tempdir().unwrap();
        let outside = td.path().join("outside");
        fs::create_dir_all(&outside).unwrap();
        let parent = td.path().join("worktrees");
        fs::create_dir_all(&parent).unwrap();
        symlink(&outside, parent.join(TRASH_DIR_NAME)).unwrap();

        let err = trash_entry_dir(&parent.join("wt-a"), "wt-a-12345678").unwrap_err();
        assert!(
            err.to_string().contains("symlink"),
            "expected symlink rejection, got: {err:#}"
        );
    }
}
