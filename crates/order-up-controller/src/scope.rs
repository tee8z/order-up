//! Native workspace blast-radius planner (`LAB-166`).
//!
//! Evaluates `.order-up.toml` v2 `[scope]` / `[scope.virtual.<name>]` rules,
//! Cargo workspace member & transitive reverse-dependency (`rdeps`) graphs,
//! and per-stage / per-phase `paths`, `always_on`, and `only_tiers` filters
//! fail-closed without external scripts or executing untrusted repo code.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::integrity::is_protected_path;
use crate::stages::{
    glob_match, is_valid_cargo_package_name, stage_matches_paths, ScopedStages, StageEntry,
    StagePlan, VirtualScope,
};

/// Maximum size in bytes of a single `Cargo.toml` read during workspace discovery.
pub const MAX_WORKSPACE_MANIFEST_BYTES: usize = 1024 * 1024;
/// Maximum number of Cargo workspace packages discovered in one repository.
pub const MAX_WORKSPACE_PACKAGES: usize = 512;
/// Maximum byte size of `ORDER_UP_SCOPE_JSON` exported to child processes (`ARG_MAX` guard).
pub const MAX_ENV_SCOPE_JSON_BYTES: usize = 32 * 1024;
/// Maximum byte size of `ORDER_UP_CHANGED_FILES` exported to child processes.
pub const MAX_ENV_CHANGED_FILES_BYTES: usize = 32 * 1024;
/// Maximum byte size of `scope_json` stored on `verification_receipts`.
pub const MAX_RECEIPT_SCOPE_JSON_BYTES: usize = 16 * 1024;

/// Verifier environment variable names exported for native scope planning.
///
/// - `ORDER_UP_SCOPE_JSON`: compact deterministic JSON of the resolved scope
/// - `ORDER_UP_TIER`: effective tier (`scoped`, `full`, `quick`, `extended`, `scheduled`, `pre-release`)
/// - `ORDER_UP_PACKAGES`: space-separated sorted list of affected Cargo workspace package names
/// - `ORDER_UP_CARGO_P_ARGS`: `-p <pkg>` flag list for affected Cargo workspace packages
/// - `ORDER_UP_NEXTEST_FILTER`: validated cargo-nextest filterset expression (empty when unfiltered)
/// - `ORDER_UP_CHANGED_FILES`: newline-separated sorted repo-relative changed file list (bounded)
/// - `ORDER_UP_CRAP_SCOPE`: resolved CRAP scope (`changed-files`, `full`, or empty when ignored)
/// - `ORDER_UP_DEAD_DEPENDENCY_ITEMS`: PR diff dead-dependency check mode (`off`, `warn`, `fail`)
/// - `ORDER_UP_DEAD_DEPENDENCY_ITEMS_SCHEDULED`: scheduled full-sweep mode (`off`, `warn`, `fail`)
pub const ENV_SCOPE_JSON: &str = "ORDER_UP_SCOPE_JSON";
pub const ENV_TIER: &str = "ORDER_UP_TIER";
pub const ENV_PACKAGES: &str = "ORDER_UP_PACKAGES";
pub const ENV_CARGO_P_ARGS: &str = "ORDER_UP_CARGO_P_ARGS";
pub const ENV_NEXTEST_FILTER: &str = "ORDER_UP_NEXTEST_FILTER";
pub const ENV_CHANGED_FILES: &str = "ORDER_UP_CHANGED_FILES";
pub const ENV_CRAP_SCOPE: &str = "ORDER_UP_CRAP_SCOPE";
pub const ENV_DEAD_DEPENDENCY_ITEMS: &str = "ORDER_UP_DEAD_DEPENDENCY_ITEMS";
pub const ENV_DEAD_DEPENDENCY_ITEMS_SCHEDULED: &str = "ORDER_UP_DEAD_DEPENDENCY_ITEMS_SCHEDULED";

/// One discovered Cargo workspace package.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspacePackage {
    pub name: String,
    /// Repository-relative directory using `/` separators (`""` for root package).
    pub rel_dir: String,
    /// All direct workspace-internal package names this crate depends on (normal + build + dev).
    pub workspace_deps: BTreeSet<String>,
    /// Direct non-dev workspace-internal dependencies (`dependencies` + `build-dependencies`).
    pub normal_workspace_deps: BTreeSet<String>,
    /// True when the package declares or contains a binary target (`src/main.rs`, `src/bin/`, `[[bin]]`).
    pub has_binary_target: bool,
    /// True when `[lib] proc-macro = true`.
    pub is_proc_macro: bool,
    /// Explicit `[lib].path` relative to package dir if declared in `Cargo.toml` (defaults to `src/lib.rs`).
    pub lib_target_path: Option<String>,
}

/// Resolved Cargo workspace package & reverse-dependency (`rdeps`) graph.
#[derive(Debug, Clone, Default)]
pub struct CargoWorkspaceGraph {
    pub packages: BTreeMap<String, WorkspacePackage>,
    /// Reverse adjacency map (normal + build + dev): `dep_pkg -> { dependent workspace packages }`.
    pub reverse_deps: BTreeMap<String, BTreeSet<String>>,
    /// Non-dev reverse adjacency map (`dependencies` + `build-dependencies`): `dep_pkg -> { dependent workspace packages }`.
    pub normal_reverse_deps: BTreeMap<String, BTreeSet<String>>,
    /// Normalized `[workspace].exclude` directory patterns from root `Cargo.toml`.
    pub excludes: Vec<String>,
    /// Explicit root `[package]` target paths (`[package].build`, `[lib].path`, `[[bin]]`, etc.).
    pub root_target_paths: BTreeSet<String>,
}

impl CargoWorkspaceGraph {
    /// All workspace package names in deterministic sorted order.
    pub fn package_names(&self) -> Vec<String> {
        self.packages.keys().cloned().collect()
    }

    fn is_root_package_path(&self, rel_path: &str) -> bool {
        if rel_path == "Cargo.lock"
            || rel_path.ends_with("/Cargo.toml")
            || rel_path.ends_with("/Cargo.lock")
        {
            return false;
        }
        rel_path == "Cargo.toml"
            || rel_path == "build.rs"
            || rel_path == "src"
            || rel_path.starts_with("src/")
            || rel_path == "tests"
            || rel_path.starts_with("tests/")
            || rel_path == "benches"
            || rel_path.starts_with("benches/")
            || rel_path == "examples"
            || rel_path.starts_with("examples/")
            || self.root_target_paths.contains(rel_path)
    }

    /// Maps a normalized repository-relative file path to its owning workspace package
    /// using longest-prefix directory matching, returning `None` for excluded directories
    /// and non-root-crate paths (including nested `Cargo.toml`/`Cargo.lock` or deleted crates).
    pub fn package_for_path(&self, rel_path: &str) -> Option<&WorkspacePackage> {
        if is_excluded_path(rel_path, &self.excludes) {
            return None;
        }
        let mut best: Option<&WorkspacePackage> = None;
        for pkg in self.packages.values() {
            let matches = if pkg.rel_dir.is_empty() {
                self.is_root_package_path(rel_path)
            } else {
                rel_path == pkg.rel_dir
                    || rel_path
                        .strip_prefix(&pkg.rel_dir)
                        .is_some_and(|rest| rest.starts_with('/'))
            };
            if matches {
                let is_better = match best {
                    None => true,
                    Some(prev) => pkg.rel_dir.len() > prev.rel_dir.len(),
                };
                if is_better {
                    best = Some(pkg);
                }
            }
        }
        best
    }

    /// Computes `seeds` plus all transitive reverse dependents (cycle-safe BFS).
    pub fn transitive_rdeps(&self, seeds: &BTreeSet<String>) -> BTreeSet<String> {
        let mut visited: BTreeSet<String> = BTreeSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();
        for seed in seeds {
            if self.packages.contains_key(seed) && visited.insert(seed.clone()) {
                queue.push_back(seed.clone());
            }
        }
        while let Some(curr) = queue.pop_front() {
            if let Some(dependents) = self.reverse_deps.get(&curr) {
                for dep in dependents {
                    if visited.insert(dep.clone()) {
                        queue.push_back(dep.clone());
                    }
                }
            }
        }
        visited
    }

    /// Computes all strict transitive non-dev workspace dependencies of `seeds`
    /// (excluding a seed itself unless another seed depends on it).
    pub fn transitive_normal_deps(&self, seeds: &BTreeSet<String>) -> BTreeSet<String> {
        let mut deps: BTreeSet<String> = BTreeSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();
        for seed in seeds {
            if let Some(pkg) = self.packages.get(seed) {
                for dep in &pkg.normal_workspace_deps {
                    if self.packages.contains_key(dep) && deps.insert(dep.clone()) {
                        queue.push_back(dep.clone());
                    }
                }
            }
        }
        while let Some(curr) = queue.pop_front() {
            if let Some(pkg) = self.packages.get(&curr) {
                for dep in &pkg.normal_workspace_deps {
                    if self.packages.contains_key(dep) && deps.insert(dep.clone()) {
                        queue.push_back(dep.clone());
                    }
                }
            }
        }
        deps
    }

    /// Workspace library crates depended on ONLY via `[dev-dependencies]` (including transitive
    /// non-binary support crates whose only normal dependents are themselves dev-only).
    pub fn dev_only_packages(&self) -> BTreeSet<String> {
        let mut dev_only: BTreeSet<String> = self
            .packages
            .values()
            .filter(|pkg| {
                !pkg.has_binary_target
                    && self
                        .normal_reverse_deps
                        .get(&pkg.name)
                        .is_none_or(BTreeSet::is_empty)
                    && self
                        .reverse_deps
                        .get(&pkg.name)
                        .is_some_and(|r| !r.is_empty())
            })
            .map(|pkg| pkg.name.clone())
            .collect();

        loop {
            let mut progressed = false;
            for pkg in self.packages.values() {
                if pkg.has_binary_target || dev_only.contains(&pkg.name) {
                    continue;
                }
                let Some(norm_rdeps) = self.normal_reverse_deps.get(&pkg.name) else {
                    continue;
                };
                if !norm_rdeps.is_empty() && norm_rdeps.iter().all(|dep| dev_only.contains(dep)) {
                    dev_only.insert(pkg.name.clone());
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }
        dev_only
    }

    /// Workspace library crates consumed by at least one non-dev-only workspace crate via normal/build dependencies.
    pub fn internal_library_packages(&self) -> BTreeSet<String> {
        let dev_only = self.dev_only_packages();
        self.packages
            .values()
            .filter(|pkg| {
                !pkg.is_proc_macro
                    && !dev_only.contains(&pkg.name)
                    && self
                        .normal_reverse_deps
                        .get(&pkg.name)
                        .is_some_and(|r| r.iter().any(|d| !dev_only.contains(d)))
            })
            .map(|pkg| pkg.name.clone())
            .collect()
    }
}

#[derive(Debug, Clone)]
struct WorkspaceDepRef {
    package_name: String,
    rel_path: Option<String>,
}

/// Pure-Rust Cargo workspace manifest resolver (no external `cargo` binary required,
/// executes zero repository code, and enforces strict repository-root containment).
pub fn resolve_cargo_workspace(repo_root: &Path) -> Result<CargoWorkspaceGraph> {
    let canon_root = std::fs::canonicalize(repo_root)
        .map_err(|err| anyhow!("canonicalize repo root {}: {err}", repo_root.display()))?;
    let root_manifest = read_contained_toml(&canon_root, Path::new("Cargo.toml"))?;

    let root_tbl = root_manifest
        .as_table()
        .ok_or_else(|| anyhow!("Root Cargo.toml must be a TOML table"))?;
    let workspace_tbl = root_tbl.get("workspace").and_then(toml::Value::as_table);
    let has_root_package = root_tbl
        .get("package")
        .and_then(toml::Value::as_table)
        .is_some();

    ensure!(
        workspace_tbl.is_some() || has_root_package,
        "Root Cargo.toml declares neither [workspace] nor [package]"
    );

    let mut workspace_deps_map: BTreeMap<String, WorkspaceDepRef> = BTreeMap::new();
    let mut excludes: Vec<String> = Vec::new();
    let mut member_dirs: BTreeSet<String> = BTreeSet::new();

    if let Some(ws) = workspace_tbl {
        if let Some(ex_arr) = ws.get("exclude").and_then(toml::Value::as_array) {
            for item in ex_arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| anyhow!("[workspace].exclude entries must be strings"))?;
                let norm = normalize_member_pattern(s)?;
                excludes.push(norm);
            }
        }
        if let Some(wdeps) = ws.get("dependencies").and_then(toml::Value::as_table) {
            for (dep_key, spec) in wdeps {
                let (pkg_name, rel_path) = match spec.as_table() {
                    Some(tbl) => {
                        let name = tbl
                            .get("package")
                            .and_then(toml::Value::as_str)
                            .unwrap_or(dep_key)
                            .to_owned();
                        let path = match tbl.get("path").and_then(toml::Value::as_str) {
                            Some(p) => resolve_contained_rel_dir(&canon_root, "", p)?,
                            None => None,
                        };
                        (name, path)
                    }
                    None => (dep_key.clone(), None),
                };
                workspace_deps_map.insert(
                    dep_key.clone(),
                    WorkspaceDepRef {
                        package_name: pkg_name,
                        rel_path,
                    },
                );
            }
        }
        if has_root_package && !is_excluded_dir("", &excludes) {
            member_dirs.insert(String::new());
        }
        if let Some(mem_arr) = ws.get("members").and_then(toml::Value::as_array) {
            for item in mem_arr {
                let pat_raw = item
                    .as_str()
                    .ok_or_else(|| anyhow!("[workspace].members entries must be strings"))?;
                let pat = normalize_member_pattern(pat_raw)?;
                if pat.contains('*') || pat.contains('?') {
                    let matched = expand_member_glob(&canon_root, &pat, &excludes)?;
                    ensure!(
                        !matched.is_empty(),
                        "Cargo workspace member glob `{pat_raw}` matched no crates"
                    );
                    member_dirs.extend(matched);
                } else if !is_excluded_dir(&pat, &excludes) {
                    let manifest_rel = if pat.is_empty() {
                        PathBuf::from("Cargo.toml")
                    } else {
                        PathBuf::from(&pat).join("Cargo.toml")
                    };
                    let manifest_abs = canon_root.join(&manifest_rel);
                    ensure!(
                        manifest_abs.symlink_metadata().is_ok(),
                        "Cargo workspace member `{pat_raw}` has no Cargo.toml"
                    );
                    member_dirs.insert(pat);
                }
            }
        }
    } else if has_root_package {
        member_dirs.insert(String::new());
    }

    ensure!(
        !member_dirs.is_empty(),
        "Cargo workspace resolved zero member packages"
    );

    // Discover implicit workspace members referenced via in-repo path dependencies
    // (including path dependencies inherited from `[workspace.dependencies]`),
    // matching Cargo's workspace member discovery rules and failing closed on
    // symlink escapes, oversized manifests, or malformed TOML.
    let mut parsed_manifests: BTreeMap<String, toml::Value> = BTreeMap::new();
    let mut pending: VecDeque<String> = member_dirs.iter().cloned().collect();
    while let Some(rel_dir) = pending.pop_front() {
        if parsed_manifests.contains_key(&rel_dir) {
            continue;
        }
        ensure!(
            parsed_manifests.len() < MAX_WORKSPACE_PACKAGES,
            "Cargo workspace exceeds maximum supported {MAX_WORKSPACE_PACKAGES} packages"
        );
        let manifest_rel = if rel_dir.is_empty() {
            PathBuf::from("Cargo.toml")
        } else {
            PathBuf::from(&rel_dir).join("Cargo.toml")
        };
        let doc = if rel_dir.is_empty() {
            root_manifest.clone()
        } else {
            read_contained_toml(&canon_root, &manifest_rel)?
        };
        for (dep_key, dep_spec) in iter_manifest_dependencies(&doc) {
            let Some(tbl) = dep_spec.as_table() else {
                continue;
            };
            let target_dir_opt =
                if tbl.get("workspace").and_then(toml::Value::as_bool) == Some(true) {
                    workspace_deps_map
                        .get(dep_key)
                        .and_then(|wref| wref.rel_path.clone())
                } else if let Some(path_str) = tbl.get("path").and_then(toml::Value::as_str) {
                    resolve_contained_rel_dir(&canon_root, &rel_dir, path_str)?
                } else {
                    None
                };
            let Some(target_dir) = target_dir_opt else {
                continue;
            };
            if is_excluded_dir(&target_dir, &excludes)
                || parsed_manifests.contains_key(&target_dir)
                || member_dirs.contains(&target_dir)
            {
                continue;
            }
            let candidate_manifest = if target_dir.is_empty() {
                PathBuf::from("Cargo.toml")
            } else {
                PathBuf::from(&target_dir).join("Cargo.toml")
            };
            let candidate_abs = canon_root.join(&candidate_manifest);
            match std::fs::symlink_metadata(&candidate_abs) {
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    return Err(anyhow!(
                        "cannot inspect Cargo manifest `{}`: {err}",
                        candidate_manifest.display()
                    ));
                }
                Ok(_) => {}
            }
            let sub_doc = read_contained_toml(&canon_root, &candidate_manifest)?;
            let has_pkg = sub_doc
                .get("package")
                .and_then(toml::Value::as_table)
                .is_some();
            let has_own_ws = sub_doc
                .get("workspace")
                .and_then(toml::Value::as_table)
                .is_some();
            if has_pkg && (!has_own_ws || target_dir.is_empty()) {
                member_dirs.insert(target_dir.clone());
                pending.push_back(target_dir);
            }
        }
        parsed_manifests.insert(rel_dir, doc);
    }

    let mut dir_to_name: BTreeMap<String, String> = BTreeMap::new();
    let mut norm_name_to_pkg: BTreeMap<String, String> = BTreeMap::new();
    let mut packages: BTreeMap<String, WorkspacePackage> = BTreeMap::new();

    for (rel_dir, doc) in &parsed_manifests {
        let pkg_name = doc
            .get("package")
            .and_then(toml::Value::as_table)
            .and_then(|p| p.get("name"))
            .and_then(toml::Value::as_str)
            .filter(|s| is_valid_cargo_package_name(s))
            .ok_or_else(|| {
                anyhow!(
                    "Cargo member `{}` missing valid [package].name",
                    if rel_dir.is_empty() { "." } else { rel_dir }
                )
            })?
            .to_owned();
        ensure!(
            !packages.contains_key(&pkg_name),
            "Duplicate Cargo workspace package name `{pkg_name}`"
        );
        dir_to_name.insert(rel_dir.clone(), pkg_name.clone());
        norm_name_to_pkg.insert(pkg_name.replace('_', "-"), pkg_name.clone());
        let has_binary_target = package_has_binary_target(&canon_root, rel_dir, doc);
        let is_proc_macro = doc
            .get("lib")
            .and_then(toml::Value::as_table)
            .and_then(|lib| lib.get("proc-macro").or_else(|| lib.get("proc_macro")))
            .and_then(toml::Value::as_bool)
            .unwrap_or(false);
        let lib_target_path = doc
            .get("lib")
            .and_then(toml::Value::as_table)
            .and_then(|lib| lib.get("path"))
            .and_then(toml::Value::as_str)
            .map(|s| s.trim_start_matches("./").replace('\\', "/"));
        packages.insert(
            pkg_name.clone(),
            WorkspacePackage {
                name: pkg_name,
                rel_dir: rel_dir.clone(),
                workspace_deps: BTreeSet::new(),
                normal_workspace_deps: BTreeSet::new(),
                has_binary_target,
                is_proc_macro,
                lib_target_path,
            },
        );
    }

    // Second pass: wire workspace-internal dependencies and build reverse adjacency graphs.
    let mut reverse_deps: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut normal_reverse_deps: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (rel_dir, doc) in &parsed_manifests {
        let pkg_name = dir_to_name
            .get(rel_dir)
            .expect("package registered in first pass")
            .clone();
        let mut resolved_deps: BTreeSet<String> = BTreeSet::new();
        let mut resolved_normal_deps: BTreeSet<String> = BTreeSet::new();
        for (dep_key, dep_spec, is_dev) in iter_manifest_dependencies_classified(doc) {
            let mut target_pkg: Option<String> = None;
            if let Some(tbl) = dep_spec.as_table() {
                if tbl.get("workspace").and_then(toml::Value::as_bool) == Some(true) {
                    let wref = workspace_deps_map.get(dep_key).ok_or_else(|| {
                        anyhow!(
                            "Package `{pkg_name}` references missing [workspace.dependencies] entry `{dep_key}`"
                        )
                    })?;
                    if let Some(ref p) = wref.rel_path {
                        if let Some(found) = dir_to_name.get(p) {
                            target_pkg = Some(found.clone());
                        }
                    }
                    if target_pkg.is_none() {
                        target_pkg =
                            lookup_workspace_pkg(&packages, &norm_name_to_pkg, &wref.package_name);
                    }
                } else if let Some(path_str) = tbl.get("path").and_then(toml::Value::as_str) {
                    if let Some(target_dir) =
                        resolve_contained_rel_dir(&canon_root, rel_dir, path_str)?
                    {
                        if let Some(found) = dir_to_name.get(&target_dir) {
                            target_pkg = Some(found.clone());
                        }
                    }
                } else {
                    let candidate = tbl
                        .get("package")
                        .and_then(toml::Value::as_str)
                        .unwrap_or(dep_key);
                    target_pkg = lookup_workspace_pkg(&packages, &norm_name_to_pkg, candidate);
                }
            } else {
                target_pkg = lookup_workspace_pkg(&packages, &norm_name_to_pkg, dep_key);
            }

            if let Some(dep_pkg) = target_pkg {
                if dep_pkg != pkg_name {
                    resolved_deps.insert(dep_pkg.clone());
                    reverse_deps
                        .entry(dep_pkg.clone())
                        .or_default()
                        .insert(pkg_name.clone());
                    if !is_dev {
                        resolved_normal_deps.insert(dep_pkg.clone());
                        normal_reverse_deps
                            .entry(dep_pkg)
                            .or_default()
                            .insert(pkg_name.clone());
                    }
                }
            }
        }
        if let Some(pkg) = packages.get_mut(&pkg_name) {
            pkg.workspace_deps = resolved_deps;
            pkg.normal_workspace_deps = resolved_normal_deps;
        }
    }

    let root_target_paths = if has_root_package {
        collect_root_target_paths(&root_manifest)
    } else {
        BTreeSet::new()
    };

    Ok(CargoWorkspaceGraph {
        packages,
        reverse_deps,
        normal_reverse_deps,
        excludes,
        root_target_paths,
    })
}

fn lookup_workspace_pkg(
    packages: &BTreeMap<String, WorkspacePackage>,
    norm_name_to_pkg: &BTreeMap<String, String>,
    candidate: &str,
) -> Option<String> {
    if packages.contains_key(candidate) {
        Some(candidate.to_owned())
    } else {
        norm_name_to_pkg.get(&candidate.replace('_', "-")).cloned()
    }
}

fn collect_root_target_paths(root_manifest: &toml::Value) -> BTreeSet<String> {
    let mut paths = BTreeSet::new();
    let Some(root_tbl) = root_manifest.as_table() else {
        return paths;
    };
    let mut record = |raw: &str| {
        if let Ok(norm) = normalize_member_pattern(raw) {
            if !norm.is_empty()
                && norm != "Cargo.lock"
                && !norm.ends_with("/Cargo.toml")
                && !norm.ends_with("/Cargo.lock")
            {
                paths.insert(norm);
            }
        }
    };
    if let Some(build_str) = root_tbl
        .get("package")
        .and_then(toml::Value::as_table)
        .and_then(|p| p.get("build"))
        .and_then(toml::Value::as_str)
    {
        record(build_str);
    }
    if let Some(lib_path) = root_tbl
        .get("lib")
        .and_then(toml::Value::as_table)
        .and_then(|l| l.get("path"))
        .and_then(toml::Value::as_str)
    {
        record(lib_path);
    }
    for section in ["bin", "test", "bench", "example"] {
        if let Some(arr) = root_tbl.get(section).and_then(toml::Value::as_array) {
            for item in arr {
                if let Some(p) = item
                    .as_table()
                    .and_then(|t| t.get("path"))
                    .and_then(toml::Value::as_str)
                {
                    record(p);
                }
            }
        }
    }
    paths
}

fn read_contained_toml(canon_root: &Path, rel_file: &Path) -> Result<toml::Value> {
    let joined = canon_root.join(rel_file);
    let canon = std::fs::canonicalize(&joined)
        .map_err(|err| anyhow!("cannot read {}: {err}", rel_file.display()))?;
    ensure!(
        canon.starts_with(canon_root),
        "Cargo manifest `{}` escapes repository root",
        rel_file.display()
    );
    let meta = std::fs::metadata(&canon)?;
    ensure!(
        meta.is_file() && meta.len() as usize <= MAX_WORKSPACE_MANIFEST_BYTES,
        "Cargo manifest `{}` must be a regular file under 1 MiB",
        rel_file.display()
    );
    let raw = std::fs::read_to_string(&canon)?;
    toml::from_str(&raw).map_err(|err| {
        anyhow!(
            "failed to parse Cargo manifest `{}`: {err}",
            rel_file.display()
        )
    })
}

fn normalize_member_pattern(raw: &str) -> Result<String> {
    ensure!(
        !raw.is_empty() && !raw.starts_with('/') && !raw.contains('\0') && !raw.contains('\\'),
        "Invalid Cargo workspace member pattern `{raw}`"
    );
    ensure!(
        !Path::new(raw)
            .components()
            .any(|c| c == Component::ParentDir),
        "Cargo workspace member pattern `{raw}` escapes repository root"
    );
    let trimmed = raw.trim_start_matches("./").trim_end_matches('/');
    if trimmed == "." {
        Ok(String::new())
    } else {
        Ok(trimmed.to_owned())
    }
}

fn is_excluded_dir(rel_dir: &str, excludes: &[String]) -> bool {
    excludes.iter().any(|ex| {
        if ex.is_empty() {
            rel_dir.is_empty()
        } else {
            rel_dir == ex
                || rel_dir
                    .strip_prefix(ex)
                    .is_some_and(|rest| rest.starts_with('/'))
                || (!rel_dir.is_empty() && glob_match(ex, rel_dir))
        }
    })
}

fn is_excluded_path(rel_path: &str, excludes: &[String]) -> bool {
    if excludes.is_empty() {
        return false;
    }
    if is_excluded_dir(rel_path, excludes) {
        return true;
    }
    let mut cur = rel_path;
    while let Some((parent, _)) = cur.rsplit_once('/') {
        if is_excluded_dir(parent, excludes) {
            return true;
        }
        cur = parent;
    }
    false
}

fn expand_member_glob(
    canon_root: &Path,
    pattern: &str,
    excludes: &[String],
) -> Result<Vec<String>> {
    let mut matches = Vec::new();
    let mut stack: Vec<(PathBuf, String)> = vec![(canon_root.to_path_buf(), String::new())];
    while let Some((dir, rel_dir)) = stack.pop() {
        let mut entries: Vec<_> = std::fs::read_dir(&dir)?
            .filter_map(std::result::Result::ok)
            .collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let ft = entry.file_type()?;
            if !ft.is_dir() || ft.is_symlink() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if matches!(
                name.as_str(),
                ".git" | "target" | "node_modules" | ".direnv"
            ) {
                continue;
            }
            let child_rel = if rel_dir.is_empty() {
                name
            } else {
                format!("{rel_dir}/{name}")
            };
            if is_excluded_dir(&child_rel, excludes) {
                continue;
            }
            let child_path = entry.path();
            if glob_match(pattern, &child_rel)
                && child_path.join("Cargo.toml").symlink_metadata().is_ok()
            {
                matches.push(child_rel.clone());
            }
            stack.push((child_path, child_rel));
        }
    }
    matches.sort();
    matches.dedup();
    Ok(matches)
}

fn resolve_contained_rel_dir(
    canon_root: &Path,
    base_rel_dir: &str,
    rel_target: &str,
) -> Result<Option<String>> {
    if rel_target.is_empty() || rel_target.contains('\0') || rel_target.starts_with('/') {
        return Ok(None);
    }
    let mut parts: Vec<String> = if base_rel_dir.is_empty() {
        Vec::new()
    } else {
        base_rel_dir.split('/').map(ToOwned::to_owned).collect()
    };
    for comp in Path::new(rel_target).components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if parts.pop().is_none() {
                    // External path dependency outside repository root: ignore safely.
                    return Ok(None);
                }
            }
            Component::Normal(seg) => {
                parts.push(seg.to_string_lossy().into_owned());
            }
            Component::RootDir | Component::Prefix(_) => return Ok(None),
        }
    }
    let rel = parts.join("/");
    let candidate = if rel.is_empty() {
        canon_root.to_path_buf()
    } else {
        canon_root.join(&rel)
    };
    match std::fs::canonicalize(&candidate) {
        Ok(canon_cand) => {
            if !canon_cand.starts_with(canon_root) {
                bail!("Cargo path dependency `{rel_target}` escapes repository root via symlink");
            }
        }
        Err(_) => {
            if std::fs::symlink_metadata(&candidate).is_ok_and(|m| m.file_type().is_symlink()) {
                bail!("Cargo path dependency `{rel_target}` is a broken symlink");
            }
        }
    }
    Ok(Some(rel))
}

fn package_has_binary_target(canon_root: &Path, rel_dir: &str, doc: &toml::Value) -> bool {
    if doc
        .get("bin")
        .and_then(toml::Value::as_array)
        .is_some_and(|bins| !bins.is_empty())
    {
        return true;
    }
    let pkg_dir = if rel_dir.is_empty() {
        canon_root.to_path_buf()
    } else {
        canon_root.join(rel_dir)
    };
    if pkg_dir.join("src/main.rs").is_file() {
        return true;
    }
    let bin_dir = pkg_dir.join("src/bin");
    if let Ok(entries) = std::fs::read_dir(&bin_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("rs") && p.is_file() {
                return true;
            }
            if p.is_dir() && p.join("main.rs").is_file() {
                return true;
            }
        }
    }
    false
}

fn iter_manifest_dependencies(doc: &toml::Value) -> Vec<(&str, &toml::Value)> {
    iter_manifest_dependencies_classified(doc)
        .into_iter()
        .map(|(k, v, _)| (k, v))
        .collect()
}

fn iter_manifest_dependencies_classified(doc: &toml::Value) -> Vec<(&str, &toml::Value, bool)> {
    let mut out = Vec::new();
    let Some(root) = doc.as_table() else {
        return out;
    };
    for (section, is_dev) in [
        ("dependencies", false),
        ("dev-dependencies", true),
        ("build-dependencies", false),
    ] {
        if let Some(tbl) = root.get(section).and_then(toml::Value::as_table) {
            for (k, v) in tbl {
                out.push((k.as_str(), v, is_dev));
            }
        }
    }
    if let Some(targets) = root.get("target").and_then(toml::Value::as_table) {
        for (_cfg, target_val) in targets {
            if let Some(target_tbl) = target_val.as_table() {
                for (section, is_dev) in [
                    ("dependencies", false),
                    ("dev-dependencies", true),
                    ("build-dependencies", false),
                ] {
                    if let Some(tbl) = target_tbl.get(section).and_then(toml::Value::as_table) {
                        for (k, v) in tbl {
                            out.push((k.as_str(), v, is_dev));
                        }
                    }
                }
            }
        }
    }
    out
}

/// Complete deterministic blast-radius plan computed from `.order-up.toml`,
/// the repository checkout, changed files, and requested tier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedScope {
    /// Effective tier (`"scoped"`, `"full"`, `"quick"`, `"extended"`, `"scheduled"`, `"pre-release"`).
    pub tier: String,
    /// True when full workspace + full phases were forced (fail-closed).
    pub escalated: bool,
    /// Human-readable reason for escalation, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation_reason: Option<String>,
    /// True when all changed files matched `[scope].ignore` (and none were protected or escalated).
    pub ignored_only: bool,
    /// Sorted, deduplicated repo-relative changed file paths.
    pub changed_files: Vec<String>,
    /// Direct Cargo workspace crates touched by `changed_files`.
    pub direct_packages: Vec<String>,
    /// Transitive reverse-dependent packages (excluding `direct_packages`).
    pub rdep_packages: Vec<String>,
    /// All affected Cargo workspace packages (`direct_packages ∪ rdep_packages`, or full workspace).
    pub affected_packages: Vec<String>,
    /// Active narrowed `[scope.virtual.<name>]` names (empty for crates that fell back to full).
    pub virtual_scopes: Vec<String>,
    /// Optional validated cargo-nextest filter expression (`None` = run all tests in affected packages).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nextest_filter: Option<String>,
    /// Resolved CRAP scope (`"changed-files"` or `"full"`, or `None` when `ignored_only`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crap_scope: Option<String>,
    /// Configured PR diff-scoped dead-dependency check mode (`"warn"` / `"fail"`, `None` when `"off"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_dependency_items: Option<String>,
    /// Configured scheduled full-sweep dead-dependency check mode (`"warn"` / `"fail"`, `None` when `"off"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_dependency_items_scheduled: Option<String>,
    /// Selected stage keys in manifest declaration order.
    pub selected_stages: Vec<String>,
    /// Skipped stage keys in manifest declaration order.
    pub skipped_stages: Vec<String>,
    /// Selected phases (`"<stage>/<phase>"` for phased stages, or `"<stage>"` for unphased stages).
    pub selected_phases: Vec<String>,
    /// Skipped phases (`"<stage>/<phase>"` or `"<stage>"`).
    pub skipped_phases: Vec<String>,
    /// Skip reasons keyed by stage key or `"<stage>/<phase>"`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub skip_reasons: BTreeMap<String, String>,
}

impl ResolvedScope {
    /// Returns true when phase `phase_name` of `stage_key` is selected in this scope.
    pub fn is_phase_selected(&self, stage_key: &str, phase_name: &str) -> bool {
        let qualified = format!("{stage_key}/{phase_name}");
        self.selected_phases.iter().any(|p| p == &qualified)
    }

    /// Returns the recorded skip reason for `stage_key`/`phase_name` (or `stage_key`), if any.
    pub fn phase_skip_reason(&self, stage_key: &str, phase_name: &str) -> Option<&str> {
        let qualified = format!("{stage_key}/{phase_name}");
        self.skip_reasons
            .get(&qualified)
            .or_else(|| self.skip_reasons.get(stage_key))
            .map(String::as_str)
    }

    /// Deterministic bounded compact JSON suitable for `verification_receipts.scope_json`.
    pub fn to_receipt_json(&self) -> String {
        serialize_bounded_json(self, MAX_RECEIPT_SCOPE_JSON_BYTES)
    }

    /// Deterministic environment variables exported to verifier stages and phases.
    pub fn to_env_vars(&self) -> BTreeMap<String, String> {
        let safe_packages: Vec<&str> = self
            .affected_packages
            .iter()
            .map(String::as_str)
            .filter(|p| is_valid_cargo_package_name(p))
            .collect();
        let packages_str = safe_packages.join(" ");
        let cargo_p_args = safe_packages
            .iter()
            .map(|p| format!("-p {p}"))
            .collect::<Vec<_>>()
            .join(" ");
        let (changed_files_env, changed_files_truncated) =
            format_bounded_lines(&self.changed_files, MAX_ENV_CHANGED_FILES_BYTES);
        let crap_scope_opt = if changed_files_truncated && !self.ignored_only {
            Some("full".to_owned())
        } else {
            self.crap_scope.clone()
        };
        let scope_json = if crap_scope_opt != self.crap_scope {
            let mut escalated_view = self.clone();
            escalated_view.crap_scope = crap_scope_opt.clone();
            serialize_bounded_json(&escalated_view, MAX_ENV_SCOPE_JSON_BYTES)
        } else {
            serialize_bounded_json(self, MAX_ENV_SCOPE_JSON_BYTES)
        };

        let mut env = BTreeMap::new();
        env.insert(ENV_SCOPE_JSON.to_owned(), scope_json);
        env.insert(ENV_TIER.to_owned(), self.tier.clone());
        env.insert(ENV_PACKAGES.to_owned(), packages_str);
        env.insert(ENV_CARGO_P_ARGS.to_owned(), cargo_p_args);
        env.insert(
            ENV_NEXTEST_FILTER.to_owned(),
            self.nextest_filter.clone().unwrap_or_default(),
        );
        env.insert(ENV_CHANGED_FILES.to_owned(), changed_files_env);
        env.insert(
            ENV_CRAP_SCOPE.to_owned(),
            crap_scope_opt.unwrap_or_default(),
        );
        env.insert(
            ENV_DEAD_DEPENDENCY_ITEMS.to_owned(),
            self.dead_dependency_items
                .clone()
                .unwrap_or_else(|| "off".to_owned()),
        );
        env.insert(
            ENV_DEAD_DEPENDENCY_ITEMS_SCHEDULED.to_owned(),
            self.dead_dependency_items_scheduled
                .clone()
                .unwrap_or_else(|| "off".to_owned()),
        );
        env
    }
}

fn serialize_trimmed_with_truncated(scope: &ResolvedScope) -> Option<String> {
    let mut val = serde_json::to_value(scope).ok()?;
    val.as_object_mut()?
        .insert("truncated".to_owned(), Value::Bool(true));
    serde_json::to_string(&val).ok()
}

fn serialize_bounded_json(scope: &ResolvedScope, max_bytes: usize) -> String {
    if let Ok(full) = serde_json::to_string(scope) {
        if full.len() <= max_bytes {
            return full;
        }
    }
    let mut trimmed = scope.clone();
    // 1. Shrink changed_files first (largest dynamic field) while keeping deterministic prefix.
    while !trimmed.changed_files.is_empty() {
        let half = trimmed.changed_files.len() / 2;
        trimmed.changed_files.truncate(half);
        if let Some(s) = serialize_trimmed_with_truncated(&trimmed) {
            if s.len() <= max_bytes {
                return s;
            }
        }
    }
    // 2. Drop skip_reasons.
    if !trimmed.skip_reasons.is_empty() {
        trimmed.skip_reasons.clear();
        if let Some(s) = serialize_trimmed_with_truncated(&trimmed) {
            if s.len() <= max_bytes {
                return s;
            }
        }
    }
    // 3. Drop nextest_filter.
    if trimmed.nextest_filter.is_some() {
        trimmed.nextest_filter = None;
        if let Some(s) = serialize_trimmed_with_truncated(&trimmed) {
            if s.len() <= max_bytes {
                return s;
            }
        }
    }
    // 4. Drop package lists progressively (direct/rdep first, then affected_packages).
    if !trimmed.direct_packages.is_empty() || !trimmed.rdep_packages.is_empty() {
        trimmed.direct_packages.clear();
        trimmed.rdep_packages.clear();
        if let Some(s) = serialize_trimmed_with_truncated(&trimmed) {
            if s.len() <= max_bytes {
                return s;
            }
        }
    }
    if !trimmed.affected_packages.is_empty() {
        trimmed.affected_packages.clear();
        if let Some(s) = serialize_trimmed_with_truncated(&trimmed) {
            if s.len() <= max_bytes {
                return s;
            }
        }
    }
    // 5. Minimal fallback guaranteed <= max_bytes.
    let minimal = serde_json::json!({
        "tier": scope.tier,
        "escalated": scope.escalated,
        "ignored_only": scope.ignored_only,
        "truncated": true,
    })
    .to_string();
    if minimal.len() <= max_bytes {
        return minimal;
    }
    let tiny = serde_json::json!({
        "escalated": scope.escalated,
        "ignored_only": scope.ignored_only,
        "truncated": true,
    })
    .to_string();
    if tiny.len() <= max_bytes {
        return tiny;
    }
    if max_bytes >= 2 {
        "{}".to_owned()
    } else {
        String::new()
    }
}

fn format_bounded_lines(items: &[String], max_bytes: usize) -> (String, bool) {
    let mut out = String::new();
    let mut truncated = false;
    for item in items {
        if item.contains(['\0', '\n', '\r']) {
            truncated = true;
            continue;
        }
        let needed = item.len() + usize::from(!out.is_empty());
        if out.len() + needed > max_bytes {
            truncated = true;
            break;
        }
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(item);
    }
    (out, truncated)
}

/// Returns true when the requested tier always forces full workspace & full phase scope.
pub fn is_full_requested_tier(requested_tier: &str) -> bool {
    matches!(
        requested_tier,
        "full" | "extended" | "scheduled" | "pre-release"
    )
}

/// Returns true when a stage or phase's `only_tiers` allows execution for
/// `(requested_tier, effective_tier)`.
///
/// Escalating a PR from `"scoped"` to `"full"` runs both `"scoped"` and `"full"` phases
/// (fail-closed) while still respecting explicit `"scheduled"`, `"pre-release"`, or `"extended"`
/// tier gates.
pub fn tier_matches_only_tiers(
    requested_tier: &str,
    effective_tier: &str,
    only_tiers: &[String],
) -> bool {
    if only_tiers.is_empty() {
        return true;
    }
    let active: &[&str] = if requested_tier == "quick" {
        if effective_tier == "full" {
            &["quick", "scoped", "pr", "full"]
        } else {
            &["quick", "scoped", "pr"]
        }
    } else if requested_tier == "scheduled" {
        &["scheduled", "full", "scoped", "pr", "verification"]
    } else if requested_tier == "pre-release" {
        &["pre-release", "full", "scoped", "pr", "verification"]
    } else {
        match effective_tier {
            "scoped" | "pr" | "verification" => &["scoped", "pr", "verification"],
            "full" => &["full", "scoped", "pr", "verification"],
            "extended" => &["extended", "full", "scoped", "pr", "verification"],
            "scheduled" => &["scheduled", "full", "scoped", "pr", "verification"],
            "pre-release" => &["pre-release", "full", "scoped", "pr", "verification"],
            "quick" => &["quick", "scoped", "pr"],
            _ => &["full", "scoped", "pr", "verification"],
        }
    };
    only_tiers.iter().any(|t| active.contains(&t.as_str()))
}

fn normalize_changed_paths(raw: &[String]) -> std::result::Result<Vec<String>, String> {
    let mut set = BTreeSet::new();
    for item in raw {
        if item.contains(['\0', '\n', '\r']) {
            return Err("changed diff contains control characters".to_owned());
        }
        let mut s = item.as_str().trim_start_matches('/');
        while let Some(rest) = s.strip_prefix("./") {
            s = rest;
        }
        if s.is_empty() {
            continue;
        }
        if Path::new(s).components().any(|c| c == Component::ParentDir) {
            return Err(format!("changed path `{item}` escapes repository root"));
        }
        set.insert(s.to_owned());
    }
    Ok(set.into_iter().collect())
}

fn matches_any_glob(globs: &[String], path: &str) -> bool {
    globs.iter().any(|pat| glob_match(pat, path))
}

fn is_crate_boundary_file(pkg: &WorkspacePackage, rel_path: &str) -> bool {
    let crate_rel = if pkg.rel_dir.is_empty() {
        rel_path
    } else {
        rel_path
            .strip_prefix(&pkg.rel_dir)
            .and_then(|r| r.strip_prefix('/'))
            .unwrap_or(rel_path)
    };
    matches!(crate_rel, "Cargo.toml" | "build.rs")
}

fn is_unmapped_rust_or_cargo_path(path: &str) -> bool {
    path.ends_with(".rs")
        || path == "Cargo.toml"
        || path.ends_with("/Cargo.toml")
        || path == "Cargo.lock"
        || path.ends_with("/Cargo.lock")
}

fn is_manifest_or_build_script_path(path: &str) -> bool {
    path == "Cargo.toml"
        || path.ends_with("/Cargo.toml")
        || path == "Cargo.lock"
        || path.ends_with("/Cargo.lock")
        || path == "build.rs"
        || path.ends_with("/build.rs")
}

fn value_string_list(obj: &Value, field: &str) -> Vec<String> {
    obj.get(field)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn ordered_phase_entries<'a>(
    policy: &StagePlan,
    stage_key: &str,
    stage: &'a Value,
) -> Option<Vec<(String, &'a Value)>> {
    let phases = stage.get("phases").and_then(Value::as_object)?;
    let ordered_names: Vec<&String> = match policy.phase_order.get(stage_key) {
        Some(order) if order.len() == phases.len() => order.iter().collect(),
        _ => phases.keys().collect(),
    };
    Some(
        ordered_names
            .into_iter()
            .filter_map(|name| phases.get(name).map(|def| (name.clone(), def)))
            .collect(),
    )
}

/// Resolve blast-radius scope for a specific trigger (`"quick"`, `"verification"`, `"extended"`,
/// `"scheduled"`, `"pre-release"`, `"scoped"`, `"pr"`, or `"full"`).
pub fn resolve_scope(
    policy: &StagePlan,
    repo_root: Option<&Path>,
    changed_paths: Option<&[String]>,
    requested_tier: &str,
) -> ResolvedScope {
    let candidates = candidate_stages_for_tier(policy, requested_tier);
    resolve_scope_for_stages(
        policy,
        &candidates,
        repo_root,
        changed_paths,
        requested_tier,
    )
}

/// Returns candidate stages from `policy` for `requested_tier` in declaration order.
pub fn candidate_stages_for_tier(policy: &StagePlan, requested_tier: &str) -> Vec<StageEntry> {
    match requested_tier {
        "verification" | "scoped" | "pr" | "full" => policy
            .verification_stages()
            .unwrap_or_else(|_| policy.runnable("verification")),
        "extended" | "scheduled" | "pre-release" => {
            let direct = policy.runnable(requested_tier);
            let verif = policy
                .verification_stages()
                .unwrap_or_else(|_| policy.runnable("verification"));
            if direct.is_empty() {
                return verif;
            }
            let mut seen: BTreeSet<String> = BTreeSet::new();
            let mut combined = Vec::new();
            for (k, v) in verif {
                let has_tier_phase =
                    v.get("phases")
                        .and_then(Value::as_object)
                        .is_some_and(|phases| {
                            phases.values().any(|p| {
                                value_string_list(p, "only_tiers")
                                    .iter()
                                    .any(|t| t == requested_tier)
                            })
                        });
                if has_tier_phase && seen.insert(k.clone()) {
                    combined.push((k, v));
                }
            }
            for (k, v) in direct {
                if seen.insert(k.clone()) {
                    combined.push((k, v));
                }
            }
            combined
        }
        other => policy.runnable(other),
    }
}

/// Partition `stages` using `[scope]` rules (`ignore` / `escalate_all`), `only_tiers`,
/// and per-stage / per-phase `paths` / `always_on` declarations without reading `Cargo.toml`.
pub fn select_stages_for_paths(
    policy: &StagePlan,
    stages: Vec<StageEntry>,
    trigger: &str,
    changed_paths: &[String],
) -> ScopedStages {
    let scope = resolve_scope_for_stages(policy, &stages, None, Some(changed_paths), trigger);
    partition_stages_by_scope(stages, &scope)
}

/// Partition `stages` into `(selected, skipped_keys)` matching `scope.selected_stages`.
pub fn partition_stages_by_scope(stages: Vec<StageEntry>, scope: &ResolvedScope) -> ScopedStages {
    let selected_set: BTreeSet<&str> = scope.selected_stages.iter().map(String::as_str).collect();
    let mut selected = Vec::with_capacity(stages.len());
    let mut skipped = Vec::new();
    for (key, stage) in stages {
        if selected_set.contains(key.as_str()) {
            selected.push((key, stage));
        } else {
            skipped.push(key);
        }
    }
    (selected, skipped)
}

fn narrowed_crate_virtuals(
    policy: &StagePlan,
    scope: &ResolvedScope,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    if scope.nextest_filter.is_none() || scope.virtual_scopes.is_empty() {
        return out;
    }
    let Some(cfg) = policy.scope.as_ref() else {
        return out;
    };
    let mut by_crate: BTreeMap<String, Vec<&String>> = BTreeMap::new();
    for vname in &scope.virtual_scopes {
        if let Some(vs) = cfg.virtual_scopes.get(vname) {
            by_crate
                .entry(vs.crate_name.clone())
                .or_default()
                .push(vname);
        }
    }
    for (crate_name, vnames) in by_crate {
        let all_have_filter = vnames.iter().all(|vname| {
            cfg.virtual_scopes
                .get(*vname)
                .and_then(VirtualScope::effective_nextest_filter)
                .is_some()
        });
        if all_have_filter {
            out.insert(
                crate_name,
                vnames.into_iter().cloned().collect::<BTreeSet<_>>(),
            );
        }
    }
    out
}

/// Return any scoped verification requirements from individual batch `members` that are NOT
/// covered by the combined batch's `net` scope.
///
/// Checks stages, phases, affected Cargo packages, full-crate (un-narrowed) requirements,
/// active virtual scopes, escalation, and full CRAP scope so cancelling batch diffs always
/// fall back to individual PR verification.
pub fn uncovered_batch_scope(
    policy: &StagePlan,
    net: &ResolvedScope,
    members: &[ResolvedScope],
) -> Vec<String> {
    let net_stages: BTreeSet<&str> = net.selected_stages.iter().map(String::as_str).collect();
    let net_phases: BTreeSet<&str> = net.selected_phases.iter().map(String::as_str).collect();
    let net_packages: BTreeSet<&str> = net.affected_packages.iter().map(String::as_str).collect();
    let net_narrowed = narrowed_crate_virtuals(policy, net);

    let mut missing: BTreeSet<String> = BTreeSet::new();
    for member in members {
        for stage in &member.selected_stages {
            if !net_stages.contains(stage.as_str()) {
                missing.insert(stage.clone());
            }
        }
        for phase in &member.selected_phases {
            if phase.contains('/') && !net_phases.contains(phase.as_str()) {
                missing.insert(format!("phase:{phase}"));
            }
        }
        if member.escalated && !net.escalated {
            missing.insert("escalation".to_owned());
        }
        if member.crap_scope.as_deref() == Some("full") && net.crap_scope.as_deref() != Some("full")
        {
            missing.insert("crap:full".to_owned());
        }
        let member_narrowed = narrowed_crate_virtuals(policy, member);
        for pkg in &member.affected_packages {
            if !net_packages.contains(pkg.as_str()) {
                missing.insert(format!("package:{pkg}"));
                continue;
            }
            match (member_narrowed.get(pkg), net_narrowed.get(pkg)) {
                // Member required full (un-narrowed) crate testing, but net narrowed it.
                (None, Some(_)) => {
                    missing.insert(format!("full-crate:{pkg}"));
                }
                // Both narrowed: every virtual scope required by member must be active in net.
                (Some(member_v), Some(net_v)) => {
                    for vname in member_v {
                        if !net_v.contains(vname) {
                            missing.insert(format!("virtual:{vname}"));
                        }
                    }
                }
                // Net runs full crate (covers both full and narrowed member requirements).
                (_, None) => {}
            }
        }
        if !member.ignored_only
            && member.affected_packages.is_empty()
            && member.nextest_filter.is_none()
            && net.nextest_filter.is_some()
        {
            missing.insert("un-narrowed-scope".to_owned());
        }
    }
    missing.into_iter().collect()
}

/// Resolve blast-radius scope against an explicit list of candidate stages.
pub fn resolve_scope_for_stages(
    policy: &StagePlan,
    candidate_stages: &[StageEntry],
    repo_root: Option<&Path>,
    changed_paths: Option<&[String]>,
    requested_tier: &str,
) -> ResolvedScope {
    let mut escalated = false;
    let mut escalation_reason: Option<String> = None;
    let mut ignored_only = false;

    let normalized_paths: Vec<String> = match changed_paths {
        None => {
            escalated = true;
            escalation_reason = Some("changed files could not be determined".to_owned());
            Vec::new()
        }
        Some(raw) => match normalize_changed_paths(raw) {
            Ok(paths) => {
                if paths.is_empty() {
                    escalated = true;
                    escalation_reason = Some("empty diff (fail-closed to full scope)".to_owned());
                }
                paths
            }
            Err(err) => {
                escalated = true;
                escalation_reason = Some(err);
                Vec::new()
            }
        },
    };

    if is_full_requested_tier(requested_tier) && !escalated {
        escalated = true;
        escalation_reason = Some(format!(
            "requested tier `{requested_tier}` requires full scope"
        ));
    }

    let scope_cfg = policy.scope.as_ref();

    if !normalized_paths.is_empty() {
        if let Some(cfg) = scope_cfg {
            if !escalated {
                if let Some(hit) = normalized_paths
                    .iter()
                    .find(|p| matches_any_glob(&cfg.escalate_all, p))
                {
                    escalated = true;
                    escalation_reason =
                        Some(format!("changed file `{hit}` matched [scope].escalate_all"));
                }
            }
            if !escalated
                && (cfg.cargo_workspace || !cfg.virtual_scopes.is_empty())
                && normalized_paths
                    .iter()
                    .any(|p| p == "Cargo.toml" || p == "Cargo.lock")
            {
                escalated = true;
                escalation_reason = Some("root Cargo.toml or Cargo.lock changed".to_owned());
            }
            if !escalated
                && !cfg.ignore.is_empty()
                && normalized_paths
                    .iter()
                    .all(|p| !is_protected_path(p) && matches_any_glob(&cfg.ignore, p))
            {
                ignored_only = true;
            }
        }
    }

    // Load Cargo workspace graph when configured and not already ignored_only.
    let mut workspace_graph: Option<CargoWorkspaceGraph> = None;
    if !ignored_only && scope_cfg.is_some_and(|c| c.cargo_workspace) {
        if let Some(root) = repo_root {
            match resolve_cargo_workspace(root) {
                Ok(graph) => {
                    if let Some(cfg) = scope_cfg {
                        for (vname, vscope) in &cfg.virtual_scopes {
                            if !graph.packages.contains_key(&vscope.crate_name) {
                                escalated = true;
                                escalation_reason = Some(format!(
                                    "virtual scope `{vname}` references unknown workspace crate `{}`",
                                    vscope.crate_name
                                ));
                                break;
                            }
                        }
                    }
                    workspace_graph = Some(graph);
                }
                Err(err) => {
                    escalated = true;
                    escalation_reason = Some(format!(
                        "cargo workspace resolution failed (fail-closed): {err}"
                    ));
                }
            }
        } else if scope_cfg.is_some_and(|c| !c.virtual_scopes.is_empty())
            || normalized_paths
                .iter()
                .any(|p| is_unmapped_rust_or_cargo_path(p))
        {
            escalated = true;
            escalation_reason =
                Some("cargo_workspace enabled without repository root (fail-closed)".to_owned());
        }
    }

    let mut direct_packages: BTreeSet<String> = BTreeSet::new();
    let mut affected_packages: Vec<String> = Vec::new();
    let mut rdep_packages: Vec<String> = Vec::new();
    let mut virtual_scopes: Vec<String> = Vec::new();
    let mut nextest_filter: Option<String> = None;
    let mut crap_scope: Option<String> = None;

    if !ignored_only {
        let effective_paths: Vec<&String> = normalized_paths
            .iter()
            .filter(|p| {
                scope_cfg.is_none_or(|cfg| {
                    cfg.ignore.is_empty()
                        || is_protected_path(p)
                        || ((cfg.cargo_workspace || !cfg.virtual_scopes.is_empty())
                            && (p.as_str() == "Cargo.toml" || p.as_str() == "Cargo.lock"))
                        || matches_any_glob(&cfg.escalate_all, p)
                        || !matches_any_glob(&cfg.ignore, p)
                })
            })
            .collect();

        if escalated {
            if let Some(ref graph) = workspace_graph {
                for path in &effective_paths {
                    if let Some(pkg) = graph.package_for_path(path) {
                        direct_packages.insert(pkg.name.clone());
                    }
                }
                affected_packages = graph.package_names();
                rdep_packages = affected_packages
                    .iter()
                    .filter(|p| !direct_packages.contains(*p))
                    .cloned()
                    .collect();
            }
            crap_scope = Some("full".to_owned());
        } else {
            let mut full_crate_seeds: BTreeSet<String> = BTreeSet::new();
            let mut virtual_hits_by_crate: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
            let mut any_virtual_crate_fallback = false;

            if let Some(ref graph) = workspace_graph {
                let mut virtuals_by_crate: BTreeMap<&str, Vec<(&String, &VirtualScope)>> =
                    BTreeMap::new();
                if let Some(cfg) = scope_cfg {
                    for (vname, vscope) in &cfg.virtual_scopes {
                        virtuals_by_crate
                            .entry(vscope.crate_name.as_str())
                            .or_default()
                            .push((vname, vscope));
                    }
                }

                for path in &effective_paths {
                    if let Some(pkg) = graph.package_for_path(path) {
                        direct_packages.insert(pkg.name.clone());
                        let crate_virtuals = virtuals_by_crate.get(pkg.name.as_str());
                        if is_crate_boundary_file(pkg, path) {
                            full_crate_seeds.insert(pkg.name.clone());
                            if crate_virtuals.is_some() {
                                any_virtual_crate_fallback = true;
                            }
                            continue;
                        }
                        if let Some(vlist) = crate_virtuals {
                            let crate_rel = if pkg.rel_dir.is_empty() {
                                path.as_str()
                            } else {
                                path.strip_prefix(&pkg.rel_dir)
                                    .and_then(|r| r.strip_prefix('/'))
                                    .unwrap_or(path.as_str())
                            };
                            let matched: Vec<&String> = vlist
                                .iter()
                                .filter(|(_, vs)| {
                                    matches_any_glob(&vs.paths, path)
                                        || matches_any_glob(&vs.paths, crate_rel)
                                })
                                .map(|(vname, _)| *vname)
                                .collect();
                            if matched.is_empty() {
                                // CRITICAL FAIL-CLOSED INVARIANT: any file inside a crate not
                                // covered by a virtual scope escalates to full crate + rdeps.
                                full_crate_seeds.insert(pkg.name.clone());
                                any_virtual_crate_fallback = true;
                            } else {
                                let entry =
                                    virtual_hits_by_crate.entry(pkg.name.clone()).or_default();
                                for vname in matched {
                                    entry.insert(vname.clone());
                                }
                            }
                        } else {
                            full_crate_seeds.insert(pkg.name.clone());
                        }
                    } else if is_unmapped_rust_or_cargo_path(path) {
                        escalated = true;
                        escalation_reason = Some(format!(
                            "unmapped Rust/Cargo file `{path}` outside workspace members"
                        ));
                        break;
                    }
                }
            } else if let Some(cfg) = scope_cfg.filter(|c| !c.virtual_scopes.is_empty()) {
                let mut any_unmatched = false;
                for path in &effective_paths {
                    let matched: Vec<(&String, &VirtualScope)> = cfg
                        .virtual_scopes
                        .iter()
                        .filter(|(_, vs)| matches_any_glob(&vs.paths, path))
                        .collect();
                    if path.as_str() == "Cargo.toml"
                        || path.as_str() == "Cargo.lock"
                        || (matched.is_empty() && is_unmapped_rust_or_cargo_path(path))
                    {
                        escalated = true;
                        escalation_reason = Some(format!(
                            "unmapped Rust/Cargo file `{path}` with cargo_workspace = false (fail-closed)"
                        ));
                        direct_packages.clear();
                        virtual_hits_by_crate.clear();
                        full_crate_seeds.clear();
                        break;
                    } else if is_manifest_or_build_script_path(path) {
                        any_unmatched = true;
                        for (_, vs) in matched {
                            direct_packages.insert(vs.crate_name.clone());
                        }
                    } else if matched.is_empty() {
                        any_unmatched = true;
                    } else {
                        for (vname, vs) in matched {
                            direct_packages.insert(vs.crate_name.clone());
                            virtual_hits_by_crate
                                .entry(vs.crate_name.clone())
                                .or_default()
                                .insert(vname.clone());
                        }
                    }
                }
                if !escalated && any_unmatched {
                    any_virtual_crate_fallback = true;
                    virtual_hits_by_crate.clear();
                    full_crate_seeds.extend(direct_packages.iter().cloned());
                }
            }

            if escalated {
                if let Some(ref graph) = workspace_graph {
                    affected_packages = graph.package_names();
                    rdep_packages = affected_packages
                        .iter()
                        .filter(|p| !direct_packages.contains(*p))
                        .cloned()
                        .collect();
                }
                crap_scope = Some("full".to_owned());
            } else {
                let mut full_packages: BTreeSet<String> = match workspace_graph {
                    Some(ref graph) => graph.transitive_rdeps(&full_crate_seeds),
                    None => full_crate_seeds,
                };

                // Any crate promoted to full (directly or via transitive rdeps) MUST NOT
                // remain narrowed by virtual scopes.
                for pkg_name in &full_packages {
                    if virtual_hits_by_crate.remove(pkg_name).is_some() {
                        any_virtual_crate_fallback = true;
                    }
                }

                let mut affected_set: BTreeSet<String> = full_packages.clone();
                affected_set.extend(virtual_hits_by_crate.keys().cloned());
                affected_set.extend(direct_packages.iter().cloned());

                rdep_packages = affected_set
                    .iter()
                    .filter(|p| !direct_packages.contains(*p))
                    .cloned()
                    .collect();
                affected_packages = affected_set.into_iter().collect();

                let mut active_virtuals: BTreeSet<String> = BTreeSet::new();
                let mut narrowed_crate_exprs: BTreeMap<String, String> = BTreeMap::new();
                let mut virtual_requested_full_crap = false;

                if let Some(cfg) = scope_cfg {
                    for (crate_name, vnames) in &virtual_hits_by_crate {
                        let mut exprs: Vec<String> = Vec::new();
                        let mut all_have_filter = true;
                        for vname in vnames {
                            active_virtuals.insert(vname.clone());
                            if let Some(vscope) = cfg.virtual_scopes.get(vname) {
                                if vscope.crap_scope.as_deref() == Some("full") {
                                    virtual_requested_full_crap = true;
                                }
                                match vscope.effective_nextest_filter() {
                                    Some(expr) => {
                                        if !exprs.contains(&expr) {
                                            exprs.push(expr);
                                        }
                                    }
                                    None => {
                                        all_have_filter = false;
                                    }
                                }
                            } else {
                                all_have_filter = false;
                            }
                        }
                        if all_have_filter && !exprs.is_empty() {
                            let combined = if exprs.len() == 1 {
                                exprs.remove(0)
                            } else {
                                exprs
                                    .into_iter()
                                    .map(|e| format!("({e})"))
                                    .collect::<Vec<_>>()
                                    .join(" or ")
                            };
                            narrowed_crate_exprs.insert(crate_name.clone(), combined);
                        } else {
                            // Virtual scope declared no filter: run all tests in this crate.
                            full_packages.insert(crate_name.clone());
                        }
                    }
                }

                virtual_scopes = active_virtuals.into_iter().collect();

                if !narrowed_crate_exprs.is_empty() {
                    if full_packages.is_empty() && narrowed_crate_exprs.len() == 1 {
                        nextest_filter = narrowed_crate_exprs.into_values().next();
                    } else {
                        let mut clauses: Vec<String> = full_packages
                            .iter()
                            .map(|p| format!("package({p})"))
                            .collect();
                        for (crate_name, expr) in narrowed_crate_exprs {
                            clauses.push(format!("(package({crate_name}) and ({expr}))"));
                        }
                        nextest_filter = Some(clauses.join(" or "));
                    }
                }

                let (_, changed_files_truncated) =
                    format_bounded_lines(&normalized_paths, MAX_ENV_CHANGED_FILES_BYTES);
                crap_scope = if any_virtual_crate_fallback
                    || virtual_requested_full_crap
                    || changed_files_truncated
                {
                    Some("full".to_owned())
                } else {
                    Some("changed-files".to_owned())
                };
            }
        }
    }

    let effective_tier = if is_full_requested_tier(requested_tier) {
        requested_tier.to_owned()
    } else if escalated {
        "full".to_owned()
    } else if requested_tier == "quick" {
        "quick".to_owned()
    } else {
        "scoped".to_owned()
    };

    let mut selected_stages = Vec::new();
    let mut skipped_stages = Vec::new();
    let mut selected_phases = Vec::new();
    let mut skipped_phases = Vec::new();
    let mut skip_reasons: BTreeMap<String, String> = BTreeMap::new();

    for (stage_key, stage_val) in candidate_stages {
        let phases_opt = ordered_phase_entries(policy, stage_key, stage_val);
        if ignored_only {
            let reason = "all changed files matched [scope].ignore".to_owned();
            skipped_stages.push(stage_key.clone());
            skip_reasons.insert(stage_key.clone(), reason.clone());
            if let Some(phases) = phases_opt {
                for (pname, _) in phases {
                    let q = format!("{stage_key}/{pname}");
                    skipped_phases.push(q.clone());
                    skip_reasons.insert(q, reason.clone());
                }
            } else {
                skipped_phases.push(stage_key.clone());
            }
            continue;
        }

        let stage_only_tiers = value_string_list(stage_val, "only_tiers");
        if !tier_matches_only_tiers(requested_tier, &effective_tier, &stage_only_tiers) {
            let reason = format!(
                "tier `{effective_tier}` not in only_tiers ({})",
                stage_only_tiers.join(", ")
            );
            skipped_stages.push(stage_key.clone());
            skip_reasons.insert(stage_key.clone(), reason.clone());
            if let Some(phases) = phases_opt {
                for (pname, _) in phases {
                    let q = format!("{stage_key}/{pname}");
                    skipped_phases.push(q.clone());
                    skip_reasons.insert(q, reason.clone());
                }
            } else {
                skipped_phases.push(stage_key.clone());
            }
            continue;
        }

        if !escalated && !stage_matches_paths(stage_val, &normalized_paths) {
            let reason = "no matching changed paths".to_owned();
            skipped_stages.push(stage_key.clone());
            skip_reasons.insert(stage_key.clone(), reason.clone());
            if let Some(phases) = phases_opt {
                for (pname, _) in phases {
                    let q = format!("{stage_key}/{pname}");
                    skipped_phases.push(q.clone());
                    skip_reasons.insert(q, reason.clone());
                }
            } else {
                skipped_phases.push(stage_key.clone());
            }
            continue;
        }

        if let Some(phases) = phases_opt {
            let mut stage_selected_count = 0usize;
            for (pname, pdef) in phases {
                let q = format!("{stage_key}/{pname}");
                let phase_only_tiers = value_string_list(pdef, "only_tiers");
                if !tier_matches_only_tiers(requested_tier, &effective_tier, &phase_only_tiers) {
                    let reason = format!(
                        "tier `{effective_tier}` not in only_tiers ({})",
                        phase_only_tiers.join(", ")
                    );
                    skipped_phases.push(q.clone());
                    skip_reasons.insert(q, reason);
                    continue;
                }
                if !escalated && !stage_matches_paths(pdef, &normalized_paths) {
                    let reason = "no matching changed paths".to_owned();
                    skipped_phases.push(q.clone());
                    skip_reasons.insert(q, reason);
                    continue;
                }
                selected_phases.push(q);
                stage_selected_count += 1;
            }
            if stage_selected_count == 0 {
                skipped_stages.push(stage_key.clone());
                skip_reasons.insert(stage_key.clone(), "all phases skipped".to_owned());
            } else {
                selected_stages.push(stage_key.clone());
            }
        } else {
            selected_stages.push(stage_key.clone());
            selected_phases.push(stage_key.clone());
        }
    }

    let dead_dependency_items = scope_cfg
        .map(|c| c.effective_dead_dependency_items())
        .filter(|m| m.is_enabled())
        .map(|m| m.as_str().to_owned());
    let dead_dependency_items_scheduled = scope_cfg
        .map(|c| c.effective_dead_dependency_items_scheduled())
        .filter(|m| m.is_enabled())
        .map(|m| m.as_str().to_owned());

    ResolvedScope {
        tier: effective_tier,
        escalated,
        escalation_reason,
        ignored_only,
        changed_files: normalized_paths,
        direct_packages: direct_packages.into_iter().collect(),
        rdep_packages,
        affected_packages,
        virtual_scopes,
        nextest_filter,
        crap_scope,
        dead_dependency_items,
        dead_dependency_items_scheduled,
        selected_stages,
        skipped_stages,
        selected_phases,
        skipped_phases,
        skip_reasons,
    }
}

/// Resolve scope for a `scheduled` or `pre-release` trigger while exporting
/// `exported_tier` (e.g. `"full"` -> `ORDER_UP_TIER=full`) so stages/phases
/// declaring `only_tiers = ["scheduled"]` (or `["pre-release"]`) are selected
/// instead of skipped during scheduled nightly runs.
pub fn resolve_scope_for_scheduled_trigger(
    policy: &StagePlan,
    candidate_stages: &[StageEntry],
    repo_root: Option<&Path>,
    changed_paths: Option<&[String]>,
    trigger: &str,
    exported_tier: &str,
) -> ResolvedScope {
    let scope_tier = if matches!(trigger, "scheduled" | "pre-release") && exported_tier == "full" {
        trigger
    } else {
        exported_tier
    };
    let mut scope = resolve_scope_for_stages(
        policy,
        candidate_stages,
        repo_root,
        changed_paths,
        scope_tier,
    );
    if scope_tier != exported_tier {
        scope.tier = exported_tier.to_owned();
    }
    scope
}

/// Combined PR preview plan emitted by `order-up-verifier plan` / `order-up-pr plan`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrScopePlan {
    pub requested_tier: String,
    pub tier: String,
    pub escalated: bool,
    #[serde(default)]
    pub escalation_reason: Option<String>,
    pub ignored_only: bool,
    pub changed_files: Vec<String>,
    pub direct_packages: Vec<String>,
    pub rdep_packages: Vec<String>,
    pub affected_packages: Vec<String>,
    pub virtual_scopes: Vec<String>,
    #[serde(default)]
    pub nextest_filter: Option<String>,
    #[serde(default)]
    pub crap_scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_dependency_items: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_dependency_items_scheduled: Option<String>,
    pub selected_stages: Vec<String>,
    pub skipped_stages: Vec<String>,
    pub selected_phases: Vec<String>,
    pub skipped_phases: Vec<String>,
    #[serde(default)]
    pub skip_reasons: BTreeMap<String, String>,
    pub env: BTreeMap<String, String>,
}

/// Resolve a full developer-facing preview plan for `order-up-pr plan`.
///
/// For PR tiers (`"verification"`, `"scoped"`, `"pr"`, `"full"`), evaluates both `quick`
/// and `verification` stages together so the user sees the entire PR execution plan; for
/// single-trigger tiers (`"quick"`, `"extended"`, `"scheduled"`, `"pre-release"`),
/// evaluates that trigger's stages directly.
pub fn resolve_pr_plan(
    policy: &StagePlan,
    repo_root: Option<&Path>,
    changed_paths: Option<&[String]>,
    requested_tier: &str,
) -> PrScopePlan {
    let candidates = match requested_tier {
        "verification" | "scoped" | "pr" | "full" => {
            let mut seen = BTreeSet::new();
            let mut combined = Vec::new();
            for (k, v) in policy.runnable("quick") {
                if seen.insert(k.clone()) {
                    combined.push((k, v));
                }
            }
            for (k, v) in policy
                .verification_stages()
                .unwrap_or_else(|_| policy.runnable("verification"))
            {
                if seen.insert(k.clone()) {
                    combined.push((k, v));
                }
            }
            combined
        }
        other => candidate_stages_for_tier(policy, other),
    };

    let scope = resolve_scope_for_stages(
        policy,
        &candidates,
        repo_root,
        changed_paths,
        requested_tier,
    );
    let env = scope.to_env_vars();
    PrScopePlan {
        requested_tier: requested_tier.to_owned(),
        tier: scope.tier,
        escalated: scope.escalated,
        escalation_reason: scope.escalation_reason,
        ignored_only: scope.ignored_only,
        changed_files: scope.changed_files,
        direct_packages: scope.direct_packages,
        rdep_packages: scope.rdep_packages,
        affected_packages: scope.affected_packages,
        virtual_scopes: scope.virtual_scopes,
        nextest_filter: scope.nextest_filter,
        crap_scope: scope.crap_scope,
        dead_dependency_items: scope.dead_dependency_items,
        dead_dependency_items_scheduled: scope.dead_dependency_items_scheduled,
        selected_stages: scope.selected_stages,
        skipped_stages: scope.skipped_stages,
        selected_phases: scope.selected_phases,
        skipped_phases: scope.skipped_phases,
        skip_reasons: scope.skip_reasons,
        env,
    }
}

/// Fail-closed verdict deciding whether a verified PR receipt can be delta-carried
/// across an intervening base-branch move (`old_base..new_base`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CarryEligibility {
    Eligible,
    Denied { reason: String },
}

impl CarryEligibility {
    pub fn is_eligible(&self) -> bool {
        matches!(self, Self::Eligible)
    }
}

/// Strictly parses a persisted `verification_receipts.scope_json` for delta `--carry`.
///
/// Fails closed if the JSON is empty, malformed, missing required `ResolvedScope` fields,
/// or carries `"truncated": true` (or any non-false `"truncated"` value).
pub fn parse_carry_scope_json(raw: &str) -> std::result::Result<ResolvedScope, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("missing receipt scope_json".to_owned());
    }
    let val: Value = serde_json::from_str(trimmed)
        .map_err(|err| format!("malformed receipt scope_json: {err}"))?;
    let Some(obj) = val.as_object() else {
        return Err("receipt scope_json is not a JSON object".to_owned());
    };
    if obj.is_empty() {
        return Err("receipt scope_json is empty".to_owned());
    }
    if let Some(trunc) = obj.get("truncated") {
        if trunc != &Value::Bool(false) {
            return Err("receipt scope_json was truncated".to_owned());
        }
    }
    let scope: ResolvedScope = serde_json::from_value(val)
        .map_err(|err| format!("incomplete receipt scope_json: {err}"))?;
    if !scope.ignored_only && scope.changed_files.is_empty() {
        return Err("receipt scope_json has empty changed_files".to_owned());
    }
    Ok(scope)
}

/// Returns `true` when `path` is non-ignored under `[scope]` rules.
fn is_non_ignored_path(policy: &StagePlan, path: &str) -> bool {
    let Some(cfg) = policy.scope.as_ref() else {
        return true;
    };
    cfg.ignore.is_empty()
        || is_protected_path(path)
        || ((cfg.cargo_workspace || !cfg.virtual_scopes.is_empty())
            && (path == "Cargo.toml" || path == "Cargo.lock"))
        || matches_any_glob(&cfg.escalate_all, path)
        || !matches_any_glob(&cfg.ignore, path)
}

fn target_stage_and_phase_defs<'a>(
    policy: &'a StagePlan,
    target_key: &str,
) -> Option<Vec<&'a Value>> {
    if let Some((stage_key, phase_name)) = target_key.split_once('/') {
        let parent = policy.stages.get(stage_key)?;
        let child = parent.get("phases")?.as_object()?.get(phase_name)?;
        Some(vec![child, parent])
    } else {
        Some(vec![policy.stages.get(target_key)?])
    }
}

fn matches_stage_or_phase_globs(def: &Value, path: &str) -> bool {
    let paths = value_string_list(def, "paths");
    let always_on = value_string_list(def, "always_on");
    if paths.is_empty() && always_on.is_empty() {
        return true;
    }
    matches_any_glob(&paths, path) || matches_any_glob(&always_on, path)
}

fn matches_stage_or_phase_always_on(def: &Value, path: &str) -> bool {
    let always_on = value_string_list(def, "always_on");
    !always_on.is_empty() && matches_any_glob(&always_on, path)
}

/// Checks whether two non-escalated `ResolvedScope`s are strictly disjoint for a single
/// stage set (`"verification"` or `"quick"`).
fn check_scope_pair_disjointness(
    policy: &StagePlan,
    workspace_graph: Option<&CargoWorkspaceGraph>,
    pr_scope: &ResolvedScope,
    moved_scope: &ResolvedScope,
    label: &str,
) -> CarryEligibility {
    if pr_scope.escalated {
        return CarryEligibility::Denied {
            reason: format!(
                "PR {label} scope was escalated ({})",
                pr_scope
                    .escalation_reason
                    .as_deref()
                    .unwrap_or("full scope")
            ),
        };
    }
    if moved_scope.escalated {
        return CarryEligibility::Denied {
            reason: format!(
                "base-branch delta {label} scope escalated ({})",
                moved_scope
                    .escalation_reason
                    .as_deref()
                    .unwrap_or("full scope")
            ),
        };
    }

    let pr_files: BTreeSet<&str> = pr_scope.changed_files.iter().map(String::as_str).collect();
    if let Some(dup_file) = moved_scope
        .changed_files
        .iter()
        .find(|p| pr_files.contains(p.as_str()))
    {
        return CarryEligibility::Denied {
            reason: format!("overlapping changed file `{dup_file}`"),
        };
    }

    if pr_scope.ignored_only || moved_scope.ignored_only {
        return CarryEligibility::Eligible;
    }

    let cargo_ws_enabled = policy.scope.as_ref().is_some_and(|c| c.cargo_workspace);
    let pr_pkgs_raw: BTreeSet<String> = pr_scope.affected_packages.iter().cloned().collect();
    let moved_pkgs_raw: BTreeSet<String> = moved_scope.affected_packages.iter().cloned().collect();

    if cargo_ws_enabled
        && workspace_graph.is_none()
        && (!pr_pkgs_raw.is_empty() || !moved_pkgs_raw.is_empty())
    {
        return CarryEligibility::Denied {
            reason: format!(
                "{label} Cargo package disjointness check requires an active workspace graph"
            ),
        };
    }

    // Expand BOTH sides through transitive reverse dependencies BEFORE checking
    // package intersection AND before any stage/phase early return so virtual-scope
    // narrowed crates (whose `affected_packages` omits downstream rdeps) and
    // cross-stage crate dependencies always fail closed in both directions.
    let mut pr_pkgs_expanded = pr_pkgs_raw.clone();
    let mut moved_pkgs_expanded = moved_pkgs_raw.clone();
    if let Some(graph) = workspace_graph {
        pr_pkgs_expanded.extend(graph.transitive_rdeps(&pr_pkgs_raw));
        moved_pkgs_expanded.extend(graph.transitive_rdeps(&moved_pkgs_raw));
    }

    let overlapping_pkgs: Vec<&str> = moved_pkgs_expanded
        .iter()
        .filter(|p| pr_pkgs_expanded.contains(*p))
        .map(String::as_str)
        .collect();
    if !overlapping_pkgs.is_empty() {
        return CarryEligibility::Denied {
            reason: format!(
                "overlapping affected Cargo packages ({})",
                overlapping_pkgs.join(", ")
            ),
        };
    }

    let pr_phases: BTreeSet<&str> = pr_scope
        .selected_phases
        .iter()
        .map(String::as_str)
        .collect();
    let overlapping_phases: Vec<&str> = moved_scope
        .selected_phases
        .iter()
        .map(String::as_str)
        .filter(|p| pr_phases.contains(p))
        .collect();
    let pr_stages: BTreeSet<&str> = pr_scope
        .selected_stages
        .iter()
        .map(String::as_str)
        .collect();
    let overlapping_stages: Vec<&str> = moved_scope
        .selected_stages
        .iter()
        .map(String::as_str)
        .filter(|s| pr_stages.contains(s))
        .collect();

    if overlapping_phases.is_empty() && overlapping_stages.is_empty() {
        return CarryEligibility::Eligible;
    }

    // Both sides selected at least one common stage/phase. Carrying is safe ONLY when:
    // 1. Cargo workspace scoping is enabled and its package graph is loaded;
    // 2. Both sides have non-empty, disjoint (rdep-expanded) `affected_packages`;
    // 3. No non-ignored file on either side triggers `always_on` for the overlapping stage/phase
    //    (including parent stage tables for qualified `stage/phase` targets);
    // 4. Every non-ignored file on either side that matched an overlapping stage/phase
    //    (child phase OR parent stage) maps strictly to a workspace crate in that side's
    //    `affected_packages`.
    if pr_scope.affected_packages.is_empty() || moved_scope.affected_packages.is_empty() {
        let overlap_desc = if !overlapping_phases.is_empty() {
            overlapping_phases.join(", ")
        } else {
            overlapping_stages.join(", ")
        };
        return CarryEligibility::Denied {
            reason: format!(
                "overlapping {label} stage/phase ({overlap_desc}) with empty/unscoped package lists"
            ),
        };
    }

    let Some(graph) = workspace_graph.filter(|_| cargo_ws_enabled) else {
        return CarryEligibility::Denied {
            reason: format!(
                "overlapping {label} stage/phase requires an enabled Cargo workspace graph"
            ),
        };
    };

    let targets: Vec<&str> = if !overlapping_phases.is_empty() {
        overlapping_phases
    } else {
        overlapping_stages
    };

    let pr_pkgs: BTreeSet<&str> = pr_pkgs_raw.iter().map(String::as_str).collect();
    let moved_pkgs: BTreeSet<&str> = moved_pkgs_raw.iter().map(String::as_str).collect();

    for target_key in targets {
        let Some(defs) = target_stage_and_phase_defs(policy, target_key) else {
            return CarryEligibility::Denied {
                reason: format!(
                    "overlapping {label} stage/phase `{target_key}` missing from manifest"
                ),
            };
        };
        for (side_name, files, side_pkgs) in [
            ("PR", &pr_scope.changed_files, &pr_pkgs),
            ("base delta", &moved_scope.changed_files, &moved_pkgs),
        ] {
            for path in files.iter().filter(|p| is_non_ignored_path(policy, p)) {
                for def in &defs {
                    if matches_stage_or_phase_always_on(def, path) {
                        return CarryEligibility::Denied {
                            reason: format!(
                                "{side_name} file `{path}` matched always_on for overlapping {label} `{target_key}`"
                            ),
                        };
                    }
                    if matches_stage_or_phase_globs(def, path) {
                        match graph.package_for_path(path) {
                            Some(pkg) if side_pkgs.contains(pkg.name.as_str()) => {}
                            _ => {
                                return CarryEligibility::Denied {
                                    reason: format!(
                                        "{side_name} non-crate file `{path}` matched overlapping {label} `{target_key}`"
                                    ),
                                };
                            }
                        }
                    }
                }
            }
        }
    }

    CarryEligibility::Eligible
}

/// Fail-closed delta `--carry` scope evaluator for Land Queue receipt promotion.
///
/// Validates:
/// - `pr_scope_json` is present, valid, non-truncated, and covers `pr_changed_paths`
/// - Zero protected paths changed on `pr_changed_paths`/`pr_scope`, `rebased_changed_paths`/`rebased_pr_scope`, or `moved_paths`/`moved_scope`
/// - Neither `pr_scope`, `rebased_pr_scope`, nor `moved_scope` escalated to full scope
/// - `rebased_pr_scope` is completely covered by `pr_scope` (`uncovered_batch_scope` is empty,
///   catching new workspace dependencies added on `main` after the prior receipt)
/// - Verification scopes AND (when declared) quick scopes are strictly disjoint against `moved_scope`
///   for BOTH the prior `pr_scope` and the `rebased_pr_scope`
#[allow(clippy::too_many_arguments)]
pub fn evaluate_receipt_carry(
    policy: &StagePlan,
    repo_root: Option<&Path>,
    pr_scope_json: &str,
    pr_changed_paths: &[String],
    rebased_changed_paths: &[String],
    rebased_pr_scope: &ResolvedScope,
    moved_paths: &[String],
    moved_scope: &ResolvedScope,
) -> CarryEligibility {
    let pr_scope = match parse_carry_scope_json(pr_scope_json) {
        Ok(s) => s,
        Err(reason) => return CarryEligibility::Denied { reason },
    };

    if !crate::integrity::protected_paths(pr_changed_paths).is_empty()
        || !crate::integrity::protected_paths(&pr_scope.changed_files).is_empty()
    {
        return CarryEligibility::Denied {
            reason: "PR touched protected verification-policy paths".to_owned(),
        };
    }
    if !crate::integrity::protected_paths(rebased_changed_paths).is_empty()
        || !crate::integrity::protected_paths(&rebased_pr_scope.changed_files).is_empty()
    {
        return CarryEligibility::Denied {
            reason: "rebased PR touched protected verification-policy paths".to_owned(),
        };
    }
    if rebased_pr_scope.escalated {
        return CarryEligibility::Denied {
            reason: format!(
                "rebased PR verification scope escalated ({})",
                rebased_pr_scope
                    .escalation_reason
                    .as_deref()
                    .unwrap_or("full scope")
            ),
        };
    }
    if moved_paths.is_empty() {
        return CarryEligibility::Denied {
            reason: "base-branch delta paths are empty".to_owned(),
        };
    }
    if !crate::integrity::protected_paths(moved_paths).is_empty()
        || !crate::integrity::protected_paths(&moved_scope.changed_files).is_empty()
    {
        return CarryEligibility::Denied {
            reason: "base-branch delta touched protected verification-policy paths".to_owned(),
        };
    }

    // Fail closed if `pr_changed_paths` contains normalized paths missing from `pr_scope.changed_files`
    // (catches legacy receipts whose `changed_files` were truncated before `"truncated": true` was emitted).
    match normalize_changed_paths(pr_changed_paths) {
        Ok(norm_pr) => {
            let scope_set: BTreeSet<&str> =
                pr_scope.changed_files.iter().map(String::as_str).collect();
            if norm_pr.iter().any(|p| !scope_set.contains(p.as_str())) {
                return CarryEligibility::Denied {
                    reason: "receipt scope_json changed_files is incomplete or truncated"
                        .to_owned(),
                };
            }
        }
        Err(err) => {
            return CarryEligibility::Denied {
                reason: format!("invalid PR changed paths: {err}"),
            };
        }
    }

    match normalize_changed_paths(rebased_changed_paths) {
        Ok(norm_rebased) => {
            let rebased_set: BTreeSet<&str> = rebased_pr_scope
                .changed_files
                .iter()
                .map(String::as_str)
                .collect();
            if norm_rebased
                .iter()
                .any(|p| !rebased_set.contains(p.as_str()))
            {
                return CarryEligibility::Denied {
                    reason: "rebased PR scope changed_files is incomplete".to_owned(),
                };
            }
        }
        Err(err) => {
            return CarryEligibility::Denied {
                reason: format!("invalid rebased PR changed paths: {err}"),
            };
        }
    }

    let uncovered =
        uncovered_batch_scope(policy, &pr_scope, std::slice::from_ref(rebased_pr_scope));
    if !uncovered.is_empty() {
        return CarryEligibility::Denied {
            reason: format!(
                "rebased PR verification scope exceeds prior receipt coverage ({})",
                uncovered.join(", ")
            ),
        };
    }

    let workspace_graph = if policy.scope.as_ref().is_some_and(|c| c.cargo_workspace) {
        repo_root.and_then(|root| resolve_cargo_workspace(root).ok())
    } else {
        None
    };

    let verif_check = check_scope_pair_disjointness(
        policy,
        workspace_graph.as_ref(),
        &pr_scope,
        moved_scope,
        "verification",
    );
    if !verif_check.is_eligible() {
        return verif_check;
    }

    let rebased_verif_check = check_scope_pair_disjointness(
        policy,
        workspace_graph.as_ref(),
        rebased_pr_scope,
        moved_scope,
        "verification",
    );
    if !rebased_verif_check.is_eligible() {
        return rebased_verif_check;
    }

    // Also ensure quick stages (e.g. `plugin`, `fmt`, `clippy`) do not silently collide
    // across non-Cargo files that have no verification-trigger stage, and that rebased
    // quick scope does not exceed prior coverage.
    let quick_stages = policy.runnable("quick");
    if !quick_stages.is_empty() {
        let pr_quick = resolve_scope_for_stages(
            policy,
            &quick_stages,
            repo_root,
            Some(&pr_scope.changed_files),
            "quick",
        );
        let rebased_quick = resolve_scope_for_stages(
            policy,
            &quick_stages,
            repo_root,
            Some(rebased_changed_paths),
            "quick",
        );
        let moved_quick =
            resolve_scope_for_stages(policy, &quick_stages, repo_root, Some(moved_paths), "quick");

        let uncovered_quick =
            uncovered_batch_scope(policy, &pr_quick, std::slice::from_ref(&rebased_quick));
        if !uncovered_quick.is_empty() {
            return CarryEligibility::Denied {
                reason: format!(
                    "rebased PR quick scope exceeds prior receipt coverage ({})",
                    uncovered_quick.join(", ")
                ),
            };
        }

        let quick_check = check_scope_pair_disjointness(
            policy,
            workspace_graph.as_ref(),
            &pr_quick,
            &moved_quick,
            "quick",
        );
        if !quick_check.is_eligible() {
            return quick_check;
        }

        let rebased_quick_check = check_scope_pair_disjointness(
            policy,
            workspace_graph.as_ref(),
            &rebased_quick,
            &moved_quick,
            "quick",
        );
        if !rebased_quick_check.is_eligible() {
            return rebased_quick_check;
        }
    }

    CarryEligibility::Eligible
}

/// Embeds carry audit metadata (`carry_from_receipt_id`, `carry_from_base_sha`,
/// `carry_from_tree_sha`) into a non-truncated `ResolvedScope` JSON string for a
/// carried verification receipt. Returns `None` if adding metadata would exceed
/// `MAX_RECEIPT_SCOPE_JSON_BYTES` (fail-closed).
pub fn attach_carry_metadata_to_scope_json(
    scope: &ResolvedScope,
    carry_from_receipt_id: i64,
    carry_from_base_sha: &str,
    carry_from_tree_sha: &str,
) -> Option<String> {
    let mut val = serde_json::to_value(scope).ok()?;
    let obj = val.as_object_mut()?;
    obj.insert(
        "carry_from_receipt_id".to_owned(),
        Value::Number(carry_from_receipt_id.into()),
    );
    obj.insert(
        "carry_from_base_sha".to_owned(),
        Value::String(carry_from_base_sha.to_owned()),
    );
    obj.insert(
        "carry_from_tree_sha".to_owned(),
        Value::String(carry_from_tree_sha.to_owned()),
    );
    let encoded = serde_json::to_string(&val).ok()?;
    (encoded.len() <= MAX_RECEIPT_SCOPE_JSON_BYTES).then_some(encoded)
}

/// Splits a qualified `"<stage>/<phase>"` key into `(stage_key, phase_name)`.
pub fn split_stage_phase_key(qualified: &str) -> (String, String) {
    if let Some((stage, phase)) = qualified.split_once('/') {
        (stage.to_owned(), phase.to_owned())
    } else {
        (qualified.to_owned(), qualified.to_owned())
    }
}

/// Context for building per-phase verification telemetry rows (`0014_compatible_phase_telemetry`).
pub struct PhaseTelemetryContext<'a> {
    pub target_id: &'a str,
    pub repository: &'a str,
    pub source: order_up_core::land_queue::PhaseTelemetrySource,
    pub tier: &'a str,
    pub run_id: Option<&'a str>,
    pub pr_number: Option<u64>,
    pub head_sha: Option<&'a str>,
}

/// Builds `RecordPhaseTelemetryRequest` entries capturing both executed phase/stage durations
/// and skipped phases (with skip reasons) after a verifier invocation completes.
pub fn build_phase_telemetry_requests(
    ctx: &PhaseTelemetryContext<'_>,
    scope: Option<&ResolvedScope>,
    executed_stages: &[String],
    evidence: Option<&order_up_adapters::verifier::VerificationEvidence>,
    wall_elapsed_ms: u64,
    passed: bool,
    failed_stage: Option<&str>,
) -> Vec<order_up_db::RecordPhaseTelemetryRequest> {
    use order_up_core::land_queue::PhaseTelemetryOutcome;
    let mut rows = Vec::new();
    let effective_tier = scope.map_or(ctx.tier, |s| s.tier.as_str());

    let durations = evidence
        .map(|ev| &ev.phase_durations_ms)
        .filter(|m| !m.is_empty());

    if let Some(dur_map) = durations {
        for (qualified, &duration_ms) in dur_map {
            let (stage_key, phase_name) = split_stage_phase_key(qualified);
            let outcome = if passed {
                PhaseTelemetryOutcome::Passed
            } else if failed_stage.is_some_and(|fs| fs == stage_key || fs == qualified.as_str()) {
                PhaseTelemetryOutcome::Failed
            } else {
                PhaseTelemetryOutcome::Passed
            };
            rows.push(order_up_db::RecordPhaseTelemetryRequest {
                target_id: ctx.target_id.to_owned(),
                repository: ctx.repository.to_owned(),
                source: ctx.source,
                tier: effective_tier.to_owned(),
                stage_key,
                phase_name,
                outcome,
                duration_ms,
                skip_reason: None,
                run_id: ctx.run_id.map(ToOwned::to_owned),
                pr_number: ctx.pr_number,
                head_sha: ctx.head_sha.map(ToOwned::to_owned),
            });
        }
    } else if !executed_stages.is_empty() {
        let matches_failed = |stage_key: &str, fs: &str| {
            fs == stage_key
                || fs
                    .split_once('/')
                    .is_some_and(|(stage_only, _)| stage_only == stage_key)
        };
        let ran_stages: &[String] = if passed {
            executed_stages
        } else if let Some(fs) = failed_stage {
            match executed_stages
                .iter()
                .position(|s| matches_failed(s.as_str(), fs))
            {
                Some(idx) => &executed_stages[..=idx],
                None => executed_stages,
            }
        } else {
            executed_stages
        };
        let per_stage_ms = wall_elapsed_ms / (ran_stages.len() as u64).max(1);
        for stage_key in ran_stages {
            let is_failed =
                !passed && failed_stage.is_some_and(|fs| matches_failed(stage_key.as_str(), fs));
            let outcome = if is_failed {
                PhaseTelemetryOutcome::Failed
            } else {
                PhaseTelemetryOutcome::Passed
            };
            rows.push(order_up_db::RecordPhaseTelemetryRequest {
                target_id: ctx.target_id.to_owned(),
                repository: ctx.repository.to_owned(),
                source: ctx.source,
                tier: effective_tier.to_owned(),
                stage_key: stage_key.clone(),
                phase_name: stage_key.clone(),
                outcome,
                duration_ms: per_stage_ms,
                skip_reason: None,
                run_id: ctx.run_id.map(ToOwned::to_owned),
                pr_number: ctx.pr_number,
                head_sha: ctx.head_sha.map(ToOwned::to_owned),
            });
            if is_failed {
                break;
            }
        }
    }

    let mut seen_skipped: BTreeSet<String> = BTreeSet::new();
    if let Some(sc) = scope {
        for qualified in &sc.skipped_phases {
            if !seen_skipped.insert(qualified.clone()) {
                continue;
            }
            let (stage_key, phase_name) = split_stage_phase_key(qualified);
            let skip_reason = sc
                .skip_reasons
                .get(qualified)
                .or_else(|| sc.skip_reasons.get(&stage_key))
                .cloned();
            rows.push(order_up_db::RecordPhaseTelemetryRequest {
                target_id: ctx.target_id.to_owned(),
                repository: ctx.repository.to_owned(),
                source: ctx.source,
                tier: effective_tier.to_owned(),
                stage_key,
                phase_name,
                outcome: PhaseTelemetryOutcome::Skipped,
                duration_ms: 0,
                skip_reason,
                run_id: ctx.run_id.map(ToOwned::to_owned),
                pr_number: ctx.pr_number,
                head_sha: ctx.head_sha.map(ToOwned::to_owned),
            });
        }
    } else if let Some(ev) = evidence {
        for qualified in &ev.skipped_phases {
            if !seen_skipped.insert(qualified.clone()) {
                continue;
            }
            let (stage_key, phase_name) = split_stage_phase_key(qualified);
            rows.push(order_up_db::RecordPhaseTelemetryRequest {
                target_id: ctx.target_id.to_owned(),
                repository: ctx.repository.to_owned(),
                source: ctx.source,
                tier: effective_tier.to_owned(),
                stage_key,
                phase_name,
                outcome: PhaseTelemetryOutcome::Skipped,
                duration_ms: 0,
                skip_reason: None,
                run_id: ctx.run_id.map(ToOwned::to_owned),
                pr_number: ctx.pr_number,
                head_sha: ctx.head_sha.map(ToOwned::to_owned),
            });
        }
    }

    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stages::{parse_manifest, MANIFEST};
    use tempfile::TempDir;

    fn write_file(path: &Path, content: &str) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, content).unwrap();
    }

    fn seed_workspace_abc() -> TempDir {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        write_file(
            &root.join("Cargo.toml"),
            r#"[workspace]
members = ["crates/*"]
resolver = "2"

[workspace.dependencies]
pkg-a = { path = "crates/a" }
"#,
        );
        write_file(
            &root.join("crates/a/Cargo.toml"),
            r#"[package]
name = "pkg-a"
version = "0.1.0"
edition = "2021"
"#,
        );
        write_file(&root.join("crates/a/src/lib.rs"), "pub fn a() {}\n");

        write_file(
            &root.join("crates/b/Cargo.toml"),
            r#"[package]
name = "pkg-b"
version = "0.1.0"
edition = "2021"

[dependencies]
pkg-a = { workspace = true }
"#,
        );
        write_file(&root.join("crates/b/src/lib.rs"), "pub fn b() {}\n");

        write_file(
            &root.join("crates/c/Cargo.toml"),
            r#"[package]
name = "pkg-c"
version = "0.1.0"
edition = "2021"

[dependencies]
b_alias = { package = "pkg-b", path = "../b" }
"#,
        );
        write_file(&root.join("crates/c/src/lib.rs"), "pub fn c() {}\n");

        write_file(
            &root.join("crates/independent/Cargo.toml"),
            r#"[package]
name = "pkg-ind"
version = "0.1.0"
edition = "2021"
"#,
        );
        write_file(
            &root.join("crates/independent/src/lib.rs"),
            "pub fn ind() {}\n",
        );

        dir
    }

    fn omnibus_manifest() -> &'static str {
        r#"version = 2

[scope]
cargo_workspace = true
ignore = ["**/*.md", "docs/**"]
escalate_all = ["Cargo.toml", "Cargo.lock", "flake.nix", "flake.lock", "migrations/**"]

[scope.virtual.billing]
crate = "pkg-a"
paths = ["crates/a/src/billing/**"]
nextest_filter = "test(billing::)"
crap_scope = "changed-files"

[scope.virtual.auth]
crate = "pkg-a"
paths = ["src/auth/**"]
nextest_filter = "test(auth::)"
crap_scope = "changed-files"

[scope.virtual.payments]
crate = "pkg-a"
paths = ["src/payments/**"]
cargo_test_filter = "payments::"
crap_scope = "full"

[stages.fmt]
name = "Fmt"
trigger = ["quick"]
argv = ["cargo", "fmt", "--check"]
paths = ["crates/**"]

[stages.gate]
name = "Phased gate"
trigger = ["verification"]
argv = ["true"]

[stages.gate.phases.rust]
name = "Rust tests"
argv = ["cargo", "test"]
paths = ["crates/**"]
always_on = ["rust-toolchain.toml"]

[stages.gate.phases.ui]
name = "UI tests"
argv = ["npm", "test"]
paths = ["ui/**"]

[stages.gate.phases.full-extra]
name = "Full integration"
argv = ["cargo", "test", "--ignored"]
only_tiers = ["full", "scheduled"]

[stages.gate.phases.nightly-soak]
name = "Nightly soak"
argv = ["cargo", "test", "--release"]
only_tiers = ["scheduled"]
"#
    }

    #[test]
    fn ignore_only_docs_change_selects_zero_phases_unless_protected() {
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();

        let docs_only = vec!["README.md".to_owned(), "docs/architecture.md".to_owned()];
        let scope = resolve_scope(&plan, Some(ws.path()), Some(&docs_only), "verification");
        assert!(scope.ignored_only);
        assert!(!scope.escalated);
        assert_eq!(scope.tier, "scoped");
        assert!(scope.selected_stages.is_empty());
        assert!(scope.selected_phases.is_empty());
        assert_eq!(scope.skipped_stages, vec!["gate"]);
        assert_eq!(
            scope.skipped_phases,
            vec![
                "gate/rust",
                "gate/ui",
                "gate/full-extra",
                "gate/nightly-soak"
            ]
        );
        assert!(scope.affected_packages.is_empty());
        assert_eq!(scope.crap_scope, None);

        // Protected file matching `**/*.md` (AGENTS.md) must NOT be ignored.
        let agents_edit = vec!["AGENTS.md".to_owned()];
        let scope_prot = resolve_scope(&plan, Some(ws.path()), Some(&agents_edit), "verification");
        assert!(!scope_prot.ignored_only);
    }

    #[test]
    fn escalate_all_forces_full_workspace_and_full_phases() {
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();

        let changed = vec!["migrations/0001_init.sql".to_owned()];
        let scope = resolve_scope(&plan, Some(ws.path()), Some(&changed), "verification");
        assert!(scope.escalated);
        assert!(!scope.ignored_only);
        assert_eq!(scope.tier, "full");
        assert_eq!(
            scope.affected_packages,
            vec!["pkg-a", "pkg-b", "pkg-c", "pkg-ind"]
        );
        assert_eq!(scope.nextest_filter, None);
        assert_eq!(scope.crap_scope.as_deref(), Some("full"));
        // `rust`, `ui` (paths bypassed), and `full-extra` (`only_tiers = ["full", "scheduled"]`) run;
        // `nightly-soak` (`only_tiers = ["scheduled"]`) stays skipped on PR full!
        assert_eq!(
            scope.selected_phases,
            vec!["gate/rust", "gate/ui", "gate/full-extra"]
        );
        assert_eq!(scope.skipped_phases, vec!["gate/nightly-soak"]);

        // Scheduled tier runs nightly-soak too.
        let sched = resolve_scope(&plan, Some(ws.path()), Some(&changed), "scheduled");
        assert!(sched.escalated);
        assert_eq!(sched.tier, "scheduled");
        assert_eq!(
            sched.selected_phases,
            vec![
                "gate/rust",
                "gate/ui",
                "gate/full-extra",
                "gate/nightly-soak"
            ]
        );
        assert!(sched.skipped_phases.is_empty());
    }

    #[test]
    fn cargo_workspace_computes_transitive_rdeps_and_handles_dev_cycles() {
        let ws = seed_workspace_abc();
        // Add a dev-dependency cycle: pkg-a -> pkg-c (dev-dep), while pkg-c -> pkg-b -> pkg-a.
        write_file(
            &ws.path().join("crates/a/Cargo.toml"),
            r#"[package]
name = "pkg-a"
version = "0.1.0"
edition = "2021"

[dev-dependencies]
pkg-c = { path = "../c" }
"#,
        );
        let manifest = r#"version = 2
[scope]
cargo_workspace = true

[stages.test]
name = "Tests"
trigger = ["verification"]
argv = ["cargo", "test"]
"#;
        let plan = parse_manifest(Some(manifest), None, Some(MANIFEST), None, None).unwrap();

        // Editing pkg-b pulls in pkg-c (and via dev-dep cycle, pkg-a), NOT pkg-ind!
        let changed_b = vec!["crates/b/src/lib.rs".to_owned()];
        let scope_b = resolve_scope(&plan, Some(ws.path()), Some(&changed_b), "verification");
        assert!(!scope_b.escalated);
        assert_eq!(scope_b.direct_packages, vec!["pkg-b"]);
        assert_eq!(scope_b.rdep_packages, vec!["pkg-a", "pkg-c"]);
        assert_eq!(scope_b.affected_packages, vec!["pkg-a", "pkg-b", "pkg-c"]);

        // Editing independent crate only touches pkg-ind.
        let changed_ind = vec!["crates/independent/src/lib.rs".to_owned()];
        let scope_ind = resolve_scope(&plan, Some(ws.path()), Some(&changed_ind), "verification");
        assert_eq!(scope_ind.direct_packages, vec!["pkg-ind"]);
        assert!(scope_ind.rdep_packages.is_empty());
        assert_eq!(scope_ind.affected_packages, vec!["pkg-ind"]);
    }

    #[test]
    fn virtual_scope_narrows_without_rdeps_and_unions_multiple_virtual_scopes() {
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();

        // 1. Single virtual scope hit (repo-relative glob) + ignored doc file.
        let changed = vec![
            "crates/a/src/billing/invoice.rs".to_owned(),
            "README.md".to_owned(),
        ];
        let scope = resolve_scope(&plan, Some(ws.path()), Some(&changed), "verification");
        assert!(!scope.escalated);
        assert!(!scope.ignored_only);
        assert_eq!(scope.tier, "scoped");
        assert_eq!(scope.direct_packages, vec!["pkg-a"]);
        assert!(scope.rdep_packages.is_empty(), "must not blow up to rdeps");
        assert_eq!(scope.affected_packages, vec!["pkg-a"]);
        assert_eq!(scope.virtual_scopes, vec!["billing"]);
        assert_eq!(scope.nextest_filter.as_deref(), Some("test(billing::)"));
        assert_eq!(scope.crap_scope.as_deref(), Some("changed-files"));
        assert_eq!(scope.selected_phases, vec!["gate/rust"]);
        assert_eq!(
            scope.skipped_phases,
            vec!["gate/ui", "gate/full-extra", "gate/nightly-soak"]
        );

        // 2. Multiple virtual scopes in same crate (repo-relative + crate-relative + cargo_test_filter).
        let multi = vec![
            "crates/a/src/billing/invoice.rs".to_owned(),
            "crates/a/src/auth/login.rs".to_owned(),
            "crates/a/src/payments/charge.rs".to_owned(),
        ];
        let scope_multi = resolve_scope(&plan, Some(ws.path()), Some(&multi), "verification");
        assert_eq!(scope_multi.affected_packages, vec!["pkg-a"]);
        assert_eq!(
            scope_multi.virtual_scopes,
            vec!["auth", "billing", "payments"]
        );
        assert_eq!(
            scope_multi.nextest_filter.as_deref(),
            Some("(test(auth::)) or (test(billing::)) or (test(payments::))")
        );
        // `payments` requested `crap_scope = "full"` -> fail-closed union yields `"full"`.
        assert_eq!(scope_multi.crap_scope.as_deref(), Some("full"));

        // 3. Virtual scope in pkg-a + independent full crate pkg-ind -> clean union without rdeps(pkg-a).
        let mixed_ind = vec![
            "crates/a/src/billing/invoice.rs".to_owned(),
            "crates/independent/src/lib.rs".to_owned(),
        ];
        let scope_mixed = resolve_scope(&plan, Some(ws.path()), Some(&mixed_ind), "verification");
        assert_eq!(scope_mixed.direct_packages, vec!["pkg-a", "pkg-ind"]);
        assert!(scope_mixed.rdep_packages.is_empty());
        assert_eq!(scope_mixed.affected_packages, vec!["pkg-a", "pkg-ind"]);
        assert_eq!(scope_mixed.virtual_scopes, vec!["billing"]);
        assert_eq!(
            scope_mixed.nextest_filter.as_deref(),
            Some("package(pkg-ind) or (package(pkg-a) and (test(billing::)))")
        );
    }

    #[test]
    fn non_virtual_file_in_omnibus_crate_fails_closed_to_full_crate_and_rdeps() {
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();

        // Untouched-by-virtual file inside pkg-a (alongside a billing file) -> full pkg-a + rdeps!
        let changed = vec![
            "crates/a/src/billing/invoice.rs".to_owned(),
            "crates/a/src/lib.rs".to_owned(),
        ];
        let scope = resolve_scope(&plan, Some(ws.path()), Some(&changed), "verification");
        assert!(!scope.escalated);
        assert_eq!(scope.direct_packages, vec!["pkg-a"]);
        assert_eq!(scope.rdep_packages, vec!["pkg-b", "pkg-c"]);
        assert_eq!(scope.affected_packages, vec!["pkg-a", "pkg-b", "pkg-c"]);
        assert!(scope.virtual_scopes.is_empty());
        assert_eq!(scope.nextest_filter, None);
        assert_eq!(scope.crap_scope.as_deref(), Some("full"));

        // Crate Cargo.toml inside pkg-a also fails closed to full crate + rdeps.
        let manifest_edit = vec!["crates/a/Cargo.toml".to_owned()];
        let scope_m = resolve_scope(&plan, Some(ws.path()), Some(&manifest_edit), "verification");
        assert_eq!(scope_m.affected_packages, vec!["pkg-a", "pkg-b", "pkg-c"]);
        assert!(scope_m.virtual_scopes.is_empty());
        assert_eq!(scope_m.nextest_filter, None);
        assert_eq!(scope_m.crap_scope.as_deref(), Some("full"));

        // When a dependency of `pkg-a` changes alongside a virtual file in `pkg-a`,
        // `pkg-a` is promoted to full crate (and pulls in pkg-b, pkg-c) with no virtual filter.
        write_file(
            &ws.path().join("crates/a/Cargo.toml"),
            r#"[package]
name = "pkg-a"
version = "0.1.0"
edition = "2021"

[dependencies]
pkg-ind = { path = "../independent" }
"#,
        );
        let dep_and_virtual = vec![
            "crates/independent/src/lib.rs".to_owned(),
            "crates/a/src/billing/invoice.rs".to_owned(),
        ];
        let scope_dep = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&dep_and_virtual),
            "verification",
        );
        assert_eq!(
            scope_dep.affected_packages,
            vec!["pkg-a", "pkg-b", "pkg-c", "pkg-ind"]
        );
        assert!(scope_dep.virtual_scopes.is_empty());
        assert_eq!(scope_dep.nextest_filter, None);
        assert_eq!(scope_dep.crap_scope.as_deref(), Some("full"));
    }

    #[test]
    fn phase_always_on_and_all_phases_skipped_drops_stage_before_gate() {
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();

        // Phase `always_on = ["rust-toolchain.toml"]` selects only `gate/rust`.
        let tc = vec!["rust-toolchain.toml".to_owned()];
        let scope_tc = resolve_scope(&plan, Some(ws.path()), Some(&tc), "verification");
        assert_eq!(scope_tc.selected_stages, vec!["gate"]);
        assert_eq!(scope_tc.selected_phases, vec!["gate/rust"]);
        assert_eq!(
            scope_tc.skipped_phases,
            vec!["gate/ui", "gate/full-extra", "gate/nightly-soak"]
        );

        // Non-ignored file matching zero phase paths drops `gate` itself so no lab-gate slot is claimed.
        let other = vec!["assets/logo.svg".to_owned()];
        let scope_none = resolve_scope(&plan, Some(ws.path()), Some(&other), "verification");
        assert!(!scope_none.ignored_only);
        assert!(scope_none.selected_stages.is_empty());
        assert_eq!(scope_none.skipped_stages, vec!["gate"]);
        assert!(scope_none.selected_phases.is_empty());
        assert_eq!(
            scope_none.skip_reasons.get("gate").map(String::as_str),
            Some("all phases skipped")
        );
    }

    #[test]
    fn broken_cargo_workspace_or_unknown_diff_fails_closed() {
        let broken_dir = TempDir::new().unwrap();
        write_file(&broken_dir.path().join("Cargo.toml"), "not valid = [ toml");
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();

        let changed = vec!["crates/a/src/billing/invoice.rs".to_owned()];
        let scope = resolve_scope(
            &plan,
            Some(broken_dir.path()),
            Some(&changed),
            "verification",
        );
        assert!(scope.escalated);
        assert_eq!(scope.tier, "full");
        assert_eq!(scope.nextest_filter, None);
        assert_eq!(scope.crap_scope.as_deref(), Some("full"));
        assert!(scope
            .escalation_reason
            .as_deref()
            .is_some_and(|r| r.contains("cargo workspace resolution failed")));

        // Unknown changed files (`None`) fails closed.
        let ws = seed_workspace_abc();
        let unknown = resolve_scope(&plan, Some(ws.path()), None, "verification");
        assert!(unknown.escalated);
        assert_eq!(unknown.tier, "full");
        assert_eq!(
            unknown.affected_packages,
            vec!["pkg-a", "pkg-b", "pkg-c", "pkg-ind"]
        );
    }

    #[test]
    fn env_var_exports_are_deterministic_and_well_formed() {
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();
        let changed = vec!["crates/a/src/billing/invoice.rs".to_owned()];
        let scope = resolve_scope(&plan, Some(ws.path()), Some(&changed), "verification");
        let env = scope.to_env_vars();

        assert_eq!(env.get(ENV_TIER).map(String::as_str), Some("scoped"));
        assert_eq!(env.get(ENV_PACKAGES).map(String::as_str), Some("pkg-a"));
        assert_eq!(
            env.get(ENV_CARGO_P_ARGS).map(String::as_str),
            Some("-p pkg-a")
        );
        assert_eq!(
            env.get(ENV_NEXTEST_FILTER).map(String::as_str),
            Some("test(billing::)")
        );
        assert_eq!(
            env.get(ENV_CHANGED_FILES).map(String::as_str),
            Some("crates/a/src/billing/invoice.rs")
        );
        assert_eq!(
            env.get(ENV_CRAP_SCOPE).map(String::as_str),
            Some("changed-files")
        );
        let parsed: Value = serde_json::from_str(env.get(ENV_SCOPE_JSON).unwrap()).unwrap();
        assert_eq!(parsed["tier"], "scoped");
        assert_eq!(parsed["escalated"], false);
        assert_eq!(parsed["ignored_only"], false);
        assert_eq!(parsed["direct_packages"], serde_json::json!(["pkg-a"]));
        assert_eq!(parsed["affected_packages"], serde_json::json!(["pkg-a"]));
        assert_eq!(parsed["virtual_scopes"], serde_json::json!(["billing"]));
        assert_eq!(parsed["selected_phases"], serde_json::json!(["gate/rust"]));
        assert_eq!(parsed["crap_scope"], "changed-files");
    }

    #[test]
    fn pr_scope_plan_json_always_emits_nullable_fields() {
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();
        let changed = vec!["crates/a/src/lib.rs".to_owned()];
        let pr_plan = resolve_pr_plan(&plan, Some(ws.path()), Some(&changed), "verification");
        let val = serde_json::to_value(&pr_plan).unwrap();
        assert_eq!(val.get("nextest_filter"), Some(&Value::Null));
        assert_eq!(val.get("escalation_reason"), Some(&Value::Null));
        assert_eq!(
            val.get("crap_scope"),
            Some(&Value::String("full".to_owned()))
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlink_manifest_and_path_dep_escape_fail_closed() {
        use std::os::unix::fs::symlink;

        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();
        let changed = vec!["crates/a/src/billing/invoice.rs".to_owned()];

        // 1. Root Cargo.toml is a symlink escaping the repository root -> fail closed.
        let outside = TempDir::new().unwrap();
        write_file(
            &outside.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/*\"]\n",
        );
        let ws_root_sym = TempDir::new().unwrap();
        symlink(
            outside.path().join("Cargo.toml"),
            ws_root_sym.path().join("Cargo.toml"),
        )
        .unwrap();
        assert!(resolve_cargo_workspace(ws_root_sym.path()).is_err());
        let scope_root_sym = resolve_scope(
            &plan,
            Some(ws_root_sym.path()),
            Some(&changed),
            "verification",
        );
        assert!(scope_root_sym.escalated);
        assert_eq!(scope_root_sym.tier, "full");

        // 2. Implicit path-dep whose Cargo.toml is a symlink escaping repo root -> fail closed (must NOT skip!).
        let outside_crate = TempDir::new().unwrap();
        write_file(
            &outside_crate.path().join("Cargo.toml"),
            "[package]\nname = \"evil\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        let ws_dep_manifest = TempDir::new().unwrap();
        write_file(
            &ws_dep_manifest.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/a\"]\n",
        );
        write_file(
            &ws_dep_manifest.path().join("crates/a/Cargo.toml"),
            "[package]\nname = \"pkg-a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nevil = { path = \"../evil\" }\n",
        );
        std::fs::create_dir_all(ws_dep_manifest.path().join("crates/evil")).unwrap();
        symlink(
            outside_crate.path().join("Cargo.toml"),
            ws_dep_manifest.path().join("crates/evil/Cargo.toml"),
        )
        .unwrap();
        let err = resolve_cargo_workspace(ws_dep_manifest.path()).unwrap_err();
        assert!(
            err.to_string().contains("escapes repository root"),
            "unexpected error: {err:#}"
        );
        let scope_dep_sym = resolve_scope(
            &plan,
            Some(ws_dep_manifest.path()),
            Some(&changed),
            "verification",
        );
        assert!(scope_dep_sym.escalated);
        assert_eq!(scope_dep_sym.tier, "full");

        // 3. Implicit path-dep directory itself is a symlink escaping repo root -> fail closed.
        let ws_dep_dir = TempDir::new().unwrap();
        write_file(
            &ws_dep_dir.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/a\"]\n",
        );
        write_file(
            &ws_dep_dir.path().join("crates/a/Cargo.toml"),
            "[package]\nname = \"pkg-a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nevil = { path = \"../evil\" }\n",
        );
        symlink(outside_crate.path(), ws_dep_dir.path().join("crates/evil")).unwrap();
        let err_dir = resolve_cargo_workspace(ws_dep_dir.path()).unwrap_err();
        assert!(
            err_dir.to_string().contains("escapes repository root"),
            "unexpected error: {err_dir:#}"
        );

        // 4. Implicit path-dep with malformed Cargo.toml -> fail closed (must NOT skip!).
        let ws_malformed = TempDir::new().unwrap();
        write_file(
            &ws_malformed.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/a\"]\n",
        );
        write_file(
            &ws_malformed.path().join("crates/a/Cargo.toml"),
            "[package]\nname = \"pkg-a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nbroken = { path = \"../broken\" }\n",
        );
        write_file(
            &ws_malformed.path().join("crates/broken/Cargo.toml"),
            "not valid = [ toml",
        );
        assert!(resolve_cargo_workspace(ws_malformed.path()).is_err());

        // 5. Missing Cargo.toml in path-dep target (ErrorKind::NotFound) is skipped cleanly.
        let ws_missing = TempDir::new().unwrap();
        write_file(
            &ws_missing.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/a\"]\n",
        );
        write_file(
            &ws_missing.path().join("crates/a/Cargo.toml"),
            "[package]\nname = \"pkg-a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nabsent = { path = \"../absent\" }\n",
        );
        let graph_missing = resolve_cargo_workspace(ws_missing.path()).unwrap();
        assert_eq!(graph_missing.package_names(), vec!["pkg-a"]);
    }

    #[test]
    fn hybrid_root_package_workspace_rejects_excluded_and_unmapped_paths() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        write_file(
            &root.join("Cargo.toml"),
            r#"[package]
name = "root-app"
version = "0.1.0"
edition = "2021"

[dependencies]
pkg-a = { path = "crates/a" }

[workspace]
members = ["crates/a"]
exclude = ["excluded-crate", "tools/*"]
resolver = "2"
"#,
        );
        write_file(&root.join("src/lib.rs"), "pub fn root() {}\n");
        write_file(
            &root.join("crates/a/Cargo.toml"),
            "[package]\nname = \"pkg-a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write_file(&root.join("crates/a/src/lib.rs"), "pub fn a() {}\n");
        write_file(
            &root.join("excluded-crate/Cargo.toml"),
            "[package]\nname = \"excluded-crate\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write_file(&root.join("excluded-crate/src/lib.rs"), "pub fn ex() {}\n");
        write_file(
            &root.join("tools/gen/Cargo.toml"),
            "[package]\nname = \"gen\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write_file(&root.join("tools/gen/src/main.rs"), "fn main() {}\n");

        let graph = resolve_cargo_workspace(root).unwrap();
        assert_eq!(graph.package_names(), vec!["pkg-a", "root-app"]);
        assert_eq!(
            graph
                .package_for_path("src/lib.rs")
                .map(|p| p.name.as_str()),
            Some("root-app")
        );
        assert_eq!(
            graph
                .package_for_path("tests/integration.rs")
                .map(|p| p.name.as_str()),
            Some("root-app")
        );
        assert_eq!(
            graph.package_for_path("build.rs").map(|p| p.name.as_str()),
            Some("root-app")
        );
        assert_eq!(
            graph
                .package_for_path("crates/a/src/lib.rs")
                .map(|p| p.name.as_str()),
            Some("pkg-a")
        );
        // Excluded dirs, non-root-crate dirs, deleted members, and nested manifests MUST return None.
        assert!(graph
            .package_for_path("excluded-crate/src/lib.rs")
            .is_none());
        assert!(graph.package_for_path("tools/gen/src/main.rs").is_none());
        assert!(graph.package_for_path("ui/app.ts").is_none());
        assert!(graph
            .package_for_path("crates/deleted/src/lib.rs")
            .is_none());
        assert!(graph.package_for_path("examples/sub/Cargo.toml").is_none());
        assert!(graph.package_for_path("sub/Cargo.lock").is_none());

        let manifest = r#"version = 2
[scope]
cargo_workspace = true

[stages.test]
name = "Tests"
trigger = ["verification"]
argv = ["cargo", "test"]
"#;
        let plan = parse_manifest(Some(manifest), None, Some(MANIFEST), None, None).unwrap();

        // Non-Rust non-root path (`ui/app.ts`) must NOT map to `root-app` or escalate workspace.
        let ui_scope = resolve_scope(
            &plan,
            Some(root),
            Some(&["ui/app.ts".to_owned()]),
            "verification",
        );
        assert!(!ui_scope.escalated);
        assert!(ui_scope.direct_packages.is_empty());
        assert!(ui_scope.affected_packages.is_empty());

        // Excluded crate `.rs`, deleted member `.rs`, and nested `Cargo.toml` must all fail closed!
        for unmapped in [
            "excluded-crate/src/lib.rs",
            "tools/gen/src/main.rs",
            "crates/deleted/src/lib.rs",
            "examples/sub/Cargo.toml",
            "sub/Cargo.lock",
        ] {
            let scope = resolve_scope(
                &plan,
                Some(root),
                Some(&[unmapped.to_owned()]),
                "verification",
            );
            assert!(
                scope.escalated,
                "expected `{unmapped}` to escalate fail-closed"
            );
            assert_eq!(scope.tier, "full");
            assert_eq!(scope.affected_packages, vec!["pkg-a", "root-app"]);
        }
    }

    #[test]
    fn implicit_workspace_deps_target_cfg_build_deps_and_underscore_normalization() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        write_file(
            &root.join("Cargo.toml"),
            r#"[workspace]
members = ["crates/app", "crates/under-core"]
resolver = "2"

[workspace.dependencies]
ws-helper = { path = "crates/ws-helper" }
"#,
        );
        write_file(
            &root.join("crates/app/Cargo.toml"),
            r#"[package]
name = "app"
version = "0.1.0"
edition = "2021"

[dependencies]
ws-helper = { workspace = true }

[build-dependencies]
build-tool = { path = "../build-tool" }

[target.'cfg(unix)'.dependencies]
unix-only = { path = "../unix-only" }
"#,
        );
        write_file(&root.join("crates/app/src/lib.rs"), "");

        // Implicit member discovered via `[workspace.dependencies]` + underscore-normalized dep!
        write_file(
            &root.join("crates/ws-helper/Cargo.toml"),
            r#"[package]
name = "ws-helper"
version = "0.1.0"
edition = "2021"

[dependencies]
under_core = "0.1"
"#,
        );
        write_file(&root.join("crates/ws-helper/src/lib.rs"), "");

        write_file(
            &root.join("crates/build-tool/Cargo.toml"),
            r#"[package]
name = "build-tool"
version = "0.1.0"
edition = "2021"

[dependencies]
aliased = { package = "under_core", version = "0.1" }
"#,
        );
        write_file(&root.join("crates/build-tool/src/lib.rs"), "");

        write_file(
            &root.join("crates/unix-only/Cargo.toml"),
            "[package]\nname = \"unix-only\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write_file(&root.join("crates/unix-only/src/lib.rs"), "");

        write_file(
            &root.join("crates/under-core/Cargo.toml"),
            "[package]\nname = \"under-core\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write_file(&root.join("crates/under-core/src/lib.rs"), "");

        let graph = resolve_cargo_workspace(root).unwrap();
        assert_eq!(
            graph.package_names(),
            vec!["app", "build-tool", "under-core", "unix-only", "ws-helper"]
        );

        let manifest = r#"version = 2
[scope]
cargo_workspace = true

[stages.test]
name = "Tests"
trigger = ["verification"]
argv = ["cargo", "test"]
"#;
        let plan = parse_manifest(Some(manifest), None, Some(MANIFEST), None, None).unwrap();

        let ws_scope = resolve_scope(
            &plan,
            Some(root),
            Some(&["crates/ws-helper/src/lib.rs".to_owned()]),
            "verification",
        );
        assert_eq!(ws_scope.affected_packages, vec!["app", "ws-helper"]);

        let build_scope = resolve_scope(
            &plan,
            Some(root),
            Some(&["crates/build-tool/src/lib.rs".to_owned()]),
            "verification",
        );
        assert_eq!(build_scope.affected_packages, vec!["app", "build-tool"]);

        let cfg_scope = resolve_scope(
            &plan,
            Some(root),
            Some(&["crates/unix-only/src/lib.rs".to_owned()]),
            "verification",
        );
        assert_eq!(cfg_scope.affected_packages, vec!["app", "unix-only"]);

        // Underscore-normalized string dep (`under_core = "0.1"`) and renamed table dep
        // (`aliased = { package = "under_core", ... }`) both wire rdeps to `under-core`!
        let core_scope = resolve_scope(
            &plan,
            Some(root),
            Some(&["crates/under-core/src/lib.rs".to_owned()]),
            "verification",
        );
        assert_eq!(
            core_scope.affected_packages,
            vec!["app", "build-tool", "under-core", "ws-helper"]
        );
    }

    #[test]
    fn bounded_env_and_receipt_json_with_512_packages_and_crap_escalation() {
        let pkgs: Vec<String> = (0..MAX_WORKSPACE_PACKAGES)
            .map(|i| format!("workspace-service-package-name-{i:04}"))
            .collect();
        // > 40 KiB of changed file paths (exceeds MAX_ENV_CHANGED_FILES_BYTES = 32 KiB).
        let big_files: Vec<String> = (0..650)
            .map(|i| format!("crates/a/src/billing/very_long_invoice_module_file_name_{i:04}.rs"))
            .collect();
        let mut skip_reasons = BTreeMap::new();
        for i in 0..64 {
            skip_reasons.insert(
                format!("gate/phase-{i:02}"),
                "no matching changed paths for this phase".to_owned(),
            );
        }

        let scope = ResolvedScope {
            tier: "scoped".to_owned(),
            escalated: false,
            escalation_reason: None,
            ignored_only: false,
            changed_files: big_files.clone(),
            direct_packages: pkgs[..256].to_vec(),
            rdep_packages: pkgs[256..].to_vec(),
            affected_packages: pkgs.clone(),
            virtual_scopes: vec!["billing".to_owned()],
            nextest_filter: Some(
                pkgs.iter()
                    .map(|p| format!("package({p})"))
                    .collect::<Vec<_>>()
                    .join(" or "),
            ),
            crap_scope: Some("changed-files".to_owned()),
            dead_dependency_items: None,
            dead_dependency_items_scheduled: None,
            selected_stages: vec!["gate".to_owned()],
            skipped_stages: Vec::new(),
            selected_phases: vec!["gate/rust".to_owned()],
            skipped_phases: Vec::new(),
            skip_reasons,
        };

        let receipt = scope.to_receipt_json();
        assert!(
            receipt.len() <= MAX_RECEIPT_SCOPE_JSON_BYTES,
            "receipt len {} > {}",
            receipt.len(),
            MAX_RECEIPT_SCOPE_JSON_BYTES
        );
        let _: Value = serde_json::from_str(&receipt).expect("valid receipt JSON");

        let env = scope.to_env_vars();
        let env_json = env.get(ENV_SCOPE_JSON).unwrap();
        assert!(
            env_json.len() <= MAX_ENV_SCOPE_JSON_BYTES,
            "env scope json len {} > {}",
            env_json.len(),
            MAX_ENV_SCOPE_JSON_BYTES
        );
        let _: Value = serde_json::from_str(env_json).expect("valid env scope JSON");

        let env_files = env.get(ENV_CHANGED_FILES).unwrap();
        assert!(env_files.len() <= MAX_ENV_CHANGED_FILES_BYTES);
        assert!(env_files.lines().count() < big_files.len());
        // Overflowing ORDER_UP_CHANGED_FILES MUST escalate ORDER_UP_CRAP_SCOPE to `"full"`.
        assert_eq!(env.get(ENV_CRAP_SCOPE).map(String::as_str), Some("full"));

        // Tight bound forces minimal fallback JSON guaranteed <= max_bytes with `truncated: true`.
        let tiny_json = serialize_bounded_json(&scope, 128);
        assert!(tiny_json.len() <= 128, "tiny_json len {}", tiny_json.len());
        let tiny_val: Value = serde_json::from_str(&tiny_json).unwrap();
        assert_eq!(tiny_val["tier"], "scoped");
        assert_eq!(tiny_val["escalated"], false);
        assert_eq!(tiny_val["ignored_only"], false);
        assert_eq!(tiny_val["truncated"], true);

        // End-to-end `resolve_scope` with > 32 KiB of virtual-scoped files also escalates CRAP to `"full"`.
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();
        let resolved_big = resolve_scope(&plan, Some(ws.path()), Some(&big_files), "verification");
        assert_eq!(resolved_big.crap_scope.as_deref(), Some("full"));
        assert_eq!(
            resolved_big
                .to_env_vars()
                .get(ENV_CRAP_SCOPE)
                .map(String::as_str),
            Some("full")
        );
    }

    #[test]
    fn root_cargo_manifest_overrides_ignore_and_non_workspace_virtual_guards_manifests() {
        let ws = seed_workspace_abc();
        // Root Cargo.toml / Cargo.lock must escalate even if `[scope].ignore` matches `*.toml`/`Cargo.lock`.
        let ignore_toml = r#"version = 2
[scope]
cargo_workspace = true
ignore = ["**/*.toml", "Cargo.lock"]

[stages.test]
name = "Tests"
trigger = ["verification"]
argv = ["cargo", "test"]
"#;
        let plan_ig = parse_manifest(Some(ignore_toml), None, Some(MANIFEST), None, None).unwrap();
        for root_file in ["Cargo.toml", "Cargo.lock"] {
            let s = resolve_scope(
                &plan_ig,
                Some(ws.path()),
                Some(&[root_file.to_owned()]),
                "verification",
            );
            assert!(s.escalated, "{root_file} must escalate");
            assert!(!s.ignored_only, "{root_file} must not be ignored_only");
            assert_eq!(s.tier, "full");
        }

        // With `cargo_workspace = false`, broad virtual glob `crates/a/**` must NOT keep
        // `Cargo.toml` or `build.rs` edits narrowed!
        let non_ws_virt = r#"version = 2
[scope]
cargo_workspace = false

[scope.virtual.a]
crate = "pkg-a"
paths = ["crates/a/**"]
nextest_filter = "test(a::)"
crap_scope = "changed-files"

[stages.test]
name = "Tests"
trigger = ["verification"]
argv = ["cargo", "test"]
"#;
        let plan_nv = parse_manifest(Some(non_ws_virt), None, Some(MANIFEST), None, None).unwrap();
        let narrowed = resolve_scope(
            &plan_nv,
            None,
            Some(&["crates/a/src/foo.rs".to_owned()]),
            "verification",
        );
        assert_eq!(narrowed.nextest_filter.as_deref(), Some("test(a::)"));
        assert_eq!(narrowed.crap_scope.as_deref(), Some("changed-files"));

        for boundary in ["crates/a/Cargo.toml", "crates/a/build.rs"] {
            let s = resolve_scope(&plan_nv, None, Some(&[boundary.to_owned()]), "verification");
            assert!(
                s.virtual_scopes.is_empty(),
                "{boundary} must not stay narrowed"
            );
            assert_eq!(
                s.nextest_filter, None,
                "{boundary} must clear nextest_filter"
            );
            assert_eq!(s.crap_scope.as_deref(), Some("full"));
            assert_eq!(s.affected_packages, vec!["pkg-a"]);
        }
    }

    #[test]
    fn uncovered_batch_scope_catches_phases_packages_and_full_crate_narrowing() {
        let ws = seed_workspace_abc();
        let plan =
            parse_manifest(Some(omnibus_manifest()), None, Some(MANIFEST), None, None).unwrap();

        // 1. Cancelling phase (`gate/ui` required by member 1, absent from net).
        let m_ui = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&[
                "ui/app.ts".to_owned(),
                "crates/a/src/billing/mod.rs".to_owned(),
            ]),
            "verification",
        );
        let net_rust_only = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&["crates/a/src/billing/mod.rs".to_owned()]),
            "verification",
        );
        assert!(uncovered_batch_scope(&plan, &net_rust_only, &[m_ui])
            .contains(&"phase:gate/ui".to_owned()));

        // 2. Cancelling full-crate requirement into virtual scope narrowing on same crate.
        let m_full_a = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&["crates/a/src/lib.rs".to_owned()]),
            "verification",
        );
        let net_narrow_a = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&[
                "crates/a/src/billing/mod.rs".to_owned(),
                "crates/b/src/lib.rs".to_owned(),
            ]),
            "verification",
        );
        let missing_full = uncovered_batch_scope(&plan, &net_narrow_a, &[m_full_a]);
        assert!(
            missing_full.contains(&"full-crate:pkg-a".to_owned()),
            "expected full-crate:pkg-a in {missing_full:?}"
        );

        // 3. Cancelling one virtual scope (`auth` + `billing` -> `billing`).
        let m_both_virt = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&[
                "crates/a/src/billing/mod.rs".to_owned(),
                "crates/a/src/auth/mod.rs".to_owned(),
            ]),
            "verification",
        );
        let missing_virt = uncovered_batch_scope(&plan, &net_rust_only, &[m_both_virt]);
        assert!(
            missing_virt.contains(&"virtual:auth".to_owned()),
            "expected virtual:auth in {missing_virt:?}"
        );

        // 4. Disjoint valid batch (narrowed `pkg-a` billing + full `pkg-ind`) is fully covered!
        let m_bill = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&["crates/a/src/billing/mod.rs".to_owned()]),
            "verification",
        );
        let m_ind = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&["crates/independent/src/lib.rs".to_owned()]),
            "verification",
        );
        let net_disjoint = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&[
                "crates/a/src/billing/mod.rs".to_owned(),
                "crates/independent/src/lib.rs".to_owned(),
            ]),
            "verification",
        );
        assert!(uncovered_batch_scope(&plan, &net_disjoint, &[m_bill, m_ind]).is_empty());
    }

    #[test]
    fn non_workspace_virtual_scopes_escalate_on_unmapped_rust_and_root_manifests() {
        let toml = r#"
version = 2

[scope]
cargo_workspace = false
ignore = ["**/*.toml", "Cargo.lock", "docs/**"]

[scope.virtual.billing]
crate = "pkg-a"
paths = ["crates/a/src/billing/**"]
nextest_filter = "test(billing::)"
crap_scope = "changed-files"

[stages.test]
name = "Tests"
trigger = ["verification"]
argv = ["true"]
"#;
        let plan = parse_manifest(Some(toml), None, Some(MANIFEST), None, None).unwrap();

        // (a) Virtual-matched file + unmatched Rust file in another crate must fail closed to full.
        let mixed = resolve_scope(
            &plan,
            None,
            Some(&[
                "crates/a/src/billing/mod.rs".to_owned(),
                "crates/other/src/lib.rs".to_owned(),
            ]),
            "verification",
        );
        assert!(mixed.escalated, "mixed scope must escalate: {mixed:?}");
        assert_eq!(mixed.tier, "full");
        assert!(mixed.affected_packages.is_empty());
        assert_eq!(mixed.crap_scope.as_deref(), Some("full"));
        let env = mixed.to_env_vars();
        assert_eq!(
            env.get("ORDER_UP_CARGO_P_ARGS").map(String::as_str),
            Some("")
        );
        assert_eq!(env.get("ORDER_UP_TIER").map(String::as_str), Some("full"));

        // (b) Root Cargo.toml / Cargo.lock must override [scope].ignore even when cargo_workspace = false.
        let root_toml = resolve_scope(
            &plan,
            None,
            Some(&[
                "crates/a/src/billing/mod.rs".to_owned(),
                "Cargo.toml".to_owned(),
            ]),
            "verification",
        );
        assert!(root_toml.escalated);
        assert!(!root_toml.ignored_only);
        assert_eq!(root_toml.tier, "full");
        assert!(root_toml.affected_packages.is_empty());

        let only_root_lock = resolve_scope(
            &plan,
            None,
            Some(&["Cargo.lock".to_owned()]),
            "verification",
        );
        assert!(only_root_lock.escalated);
        assert!(!only_root_lock.ignored_only);
        assert_eq!(only_root_lock.tier, "full");
    }

    #[test]
    fn cargo_workspace_without_repo_root_fails_closed() {
        let toml = r#"
version = 2

[scope]
cargo_workspace = true

[scope.virtual.billing]
crate = "pkg-a"
paths = ["crates/a/src/billing/**"]
nextest_filter = "test(billing::)"

[stages.test]
name = "Tests"
trigger = ["verification"]
argv = ["true"]
"#;
        let plan = parse_manifest(Some(toml), None, Some(MANIFEST), None, None).unwrap();
        let resolved = resolve_scope(
            &plan,
            None,
            Some(&["crates/a/src/billing/mod.rs".to_owned()]),
            "verification",
        );
        assert!(resolved.escalated);
        assert_eq!(resolved.tier, "full");
        assert!(
            resolved
                .escalation_reason
                .as_deref()
                .is_some_and(|r| r.contains("without repository root")),
            "unexpected reason: {:?}",
            resolved.escalation_reason
        );
        assert!(resolved.affected_packages.is_empty());
    }

    fn seed_workspace_ab_c() -> TempDir {
        // Workspace where `pkg-b` depends on `pkg-a`, and `pkg-c` is completely independent.
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        write_file(
            &root.join("Cargo.toml"),
            r#"[workspace]
members = ["crates/*"]
resolver = "2"
"#,
        );
        write_file(
            &root.join("crates/a/Cargo.toml"),
            r#"[package]
name = "pkg-a"
version = "0.1.0"
edition = "2021"
"#,
        );
        write_file(
            &root.join("crates/a/src/lib.rs"),
            "pub fn a() -> i32 { 1 }\n",
        );
        write_file(
            &root.join("crates/b/Cargo.toml"),
            r#"[package]
name = "pkg-b"
version = "0.1.0"
edition = "2021"

[dependencies]
pkg-a = { path = "../a" }
"#,
        );
        write_file(
            &root.join("crates/b/src/lib.rs"),
            "pub fn b() -> i32 { pkg_a::a() + 1 }\n",
        );
        write_file(
            &root.join("crates/c/Cargo.toml"),
            r#"[package]
name = "pkg-c"
version = "0.1.0"
edition = "2021"
"#,
        );
        write_file(
            &root.join("crates/c/src/lib.rs"),
            "pub fn c() -> i32 { 3 }\n",
        );
        dir
    }

    fn carry_workspace_manifest() -> &'static str {
        r#"version = 2

[scope]
cargo_workspace = true
ignore = ["docs/**", "*.md"]
escalate_all = ["flake.nix", "flake.lock"]

[stages.plugin]
name = "Plugin"
trigger = ["quick"]
argv = ["true"]
paths = ["plugin/**"]

[stages.test]
name = "Rust workspace tests"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/**", "Cargo.toml", "Cargo.lock"]
always_on = ["flake.nix"]

[stages.ui]
name = "UI checks"
trigger = ["verification"]
argv = ["true"]
paths = ["ui/**"]
"#
    }

    #[test]
    fn carry_scope_allows_disjoint_crates_disjoint_stacks_and_ignored_base_delta() {
        let ws = seed_workspace_ab_c();
        let plan = parse_manifest(
            Some(carry_workspace_manifest()),
            None,
            Some(MANIFEST),
            None,
            None,
        )
        .unwrap();

        let pr_paths = vec!["crates/b/src/lib.rs".to_owned()];
        let pr_scope = resolve_scope(&plan, Some(ws.path()), Some(&pr_paths), "verification");
        let pr_scope_json = pr_scope.to_receipt_json();
        assert!(!pr_scope.escalated);
        assert_eq!(pr_scope.affected_packages, vec!["pkg-b"]);

        // 1. Disjoint Cargo crate `pkg-c` (same stage `test`, zero package overlap): ELIGIBLE.
        let moved_c = vec!["crates/c/src/lib.rs".to_owned()];
        let moved_scope_c = resolve_scope(&plan, Some(ws.path()), Some(&moved_c), "verification");
        assert_eq!(
            evaluate_receipt_carry(
                &plan,
                Some(ws.path()),
                &pr_scope_json,
                &pr_paths,
                &pr_paths,
                &pr_scope,
                &moved_c,
                &moved_scope_c,
            ),
            CarryEligibility::Eligible
        );

        // 2. Disjoint stack `ui/app.ts` (different stage `ui`, zero overlap): ELIGIBLE.
        let moved_ui = vec!["ui/app.ts".to_owned()];
        let moved_scope_ui = resolve_scope(&plan, Some(ws.path()), Some(&moved_ui), "verification");
        assert_eq!(
            evaluate_receipt_carry(
                &plan,
                Some(ws.path()),
                &pr_scope_json,
                &pr_paths,
                &pr_paths,
                &pr_scope,
                &moved_ui,
                &moved_scope_ui,
            ),
            CarryEligibility::Eligible
        );

        // 3. Ignored-only base delta (`docs/guide.md`): ELIGIBLE.
        let moved_docs = vec!["docs/guide.md".to_owned()];
        let moved_scope_docs =
            resolve_scope(&plan, Some(ws.path()), Some(&moved_docs), "verification");
        assert!(moved_scope_docs.ignored_only);
        assert_eq!(
            evaluate_receipt_carry(
                &plan,
                Some(ws.path()),
                &pr_scope_json,
                &pr_paths,
                &pr_paths,
                &pr_scope,
                &moved_docs,
                &moved_scope_docs,
            ),
            CarryEligibility::Eligible
        );

        // 4. Carry audit metadata embeds and round-trips cleanly.
        let old_base = "a".repeat(40);
        let old_tree = "b".repeat(40);
        let carried_json =
            attach_carry_metadata_to_scope_json(&pr_scope, 42, &old_base, &old_tree).unwrap();
        let (parsed_base, parsed_tree) =
            order_up_core::land_queue::parse_carry_metadata_from_scope_json(&carried_json);
        assert_eq!(parsed_base.as_deref(), Some(old_base.as_str()));
        assert_eq!(parsed_tree.as_deref(), Some(old_tree.as_str()));
        // Carried receipt's `scope_json` remains valid for `parse_carry_scope_json`.
        assert!(parse_carry_scope_json(&carried_json).is_ok());
    }

    #[test]
    fn carry_scope_fails_closed_on_rdeps_escalation_truncation_protected_and_unscoped() {
        let ws = seed_workspace_ab_c();
        let plan = parse_manifest(
            Some(carry_workspace_manifest()),
            None,
            Some(MANIFEST),
            None,
            None,
        )
        .unwrap();

        let pr_paths = vec!["crates/b/src/lib.rs".to_owned()];
        let pr_scope = resolve_scope(&plan, Some(ws.path()), Some(&pr_paths), "verification");
        let pr_scope_json = pr_scope.to_receipt_json();

        // 1. Transitive rdep overlap: `main` touches `pkg-a` -> affects `[pkg-a, pkg-b]`, overlaps `pkg-b`.
        let moved_a = vec!["crates/a/src/lib.rs".to_owned()];
        let moved_scope_a = resolve_scope(&plan, Some(ws.path()), Some(&moved_a), "verification");
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &pr_scope_json,
            &pr_paths,
            &pr_paths,
            &pr_scope,
            &moved_a,
            &moved_scope_a,
        )
        .is_eligible());

        // 2. Escalated `moved_scope` (`Cargo.lock` changed on `main`): DENIED.
        let moved_lock = vec!["Cargo.lock".to_owned()];
        let moved_scope_lock =
            resolve_scope(&plan, Some(ws.path()), Some(&moved_lock), "verification");
        assert!(moved_scope_lock.escalated);
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &pr_scope_json,
            &pr_paths,
            &pr_paths,
            &pr_scope,
            &moved_lock,
            &moved_scope_lock,
        )
        .is_eligible());

        // 3. Truncated `scope_json` (`"truncated": true`) or empty `"{}"`: DENIED.
        let moved_c = vec!["crates/c/src/lib.rs".to_owned()];
        let moved_scope_c = resolve_scope(&plan, Some(ws.path()), Some(&moved_c), "verification");
        let truncated_json =
            r#"{"tier":"scoped","escalated":false,"ignored_only":false,"truncated":true}"#;
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            truncated_json,
            &pr_paths,
            &pr_paths,
            &pr_scope,
            &moved_c,
            &moved_scope_c,
        )
        .is_eligible());
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            "{}",
            &pr_paths,
            &pr_paths,
            &pr_scope,
            &moved_c,
            &moved_scope_c,
        )
        .is_eligible());

        // 4. Protected path touched on `main` (`.github/workflows/ci.yml`): DENIED.
        let moved_prot = vec![".github/workflows/ci.yml".to_owned()];
        let moved_scope_prot =
            resolve_scope(&plan, Some(ws.path()), Some(&moved_prot), "verification");
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &pr_scope_json,
            &pr_paths,
            &pr_paths,
            &pr_scope,
            &moved_prot,
            &moved_scope_prot,
        )
        .is_eligible());

        // 5. Overlapping non-Cargo stage (`ui/a.ts` vs `ui/b.ts` -> empty `affected_packages`): DENIED.
        let pr_ui = vec!["ui/a.ts".to_owned()];
        let pr_scope_ui = resolve_scope(&plan, Some(ws.path()), Some(&pr_ui), "verification");
        let moved_ui = vec!["ui/b.ts".to_owned()];
        let moved_scope_ui = resolve_scope(&plan, Some(ws.path()), Some(&moved_ui), "verification");
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &pr_scope_ui.to_receipt_json(),
            &pr_ui,
            &pr_ui,
            &pr_scope_ui,
            &moved_ui,
            &moved_scope_ui,
        )
        .is_eligible());

        // 6. Overlapping quick-only stage (`plugin/a.ts` vs `plugin/b.ts`): DENIED.
        let pr_plugin = vec!["plugin/a.ts".to_owned()];
        let pr_scope_plugin =
            resolve_scope(&plan, Some(ws.path()), Some(&pr_plugin), "verification");
        let moved_plugin = vec!["plugin/b.ts".to_owned()];
        let moved_scope_plugin =
            resolve_scope(&plan, Some(ws.path()), Some(&moved_plugin), "verification");
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &pr_scope_plugin.to_receipt_json(),
            &pr_plugin,
            &pr_plugin,
            &pr_scope_plugin,
            &moved_plugin,
            &moved_scope_plugin,
        )
        .is_eligible());
    }

    #[test]
    fn carry_scope_denies_virtual_scope_cross_crate_both_directions_and_cross_stage_rdeps() {
        let ws = seed_workspace_ab_c();
        write_file(
            &ws.path().join("crates/a/src/billing.rs"),
            "pub fn bill() -> i32 { 1 }\n",
        );

        let manifest = r#"version = 2

[scope]
cargo_workspace = true

[scope.virtual.billing]
crate = "pkg-a"
paths = ["crates/a/src/billing.rs"]
nextest_filter = "test(billing)"

[stages.test]
name = "Rust tests"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/**"]
"#;
        let plan = parse_manifest(Some(manifest), None, Some(MANIFEST), None, None).unwrap();

        let billing_paths = vec!["crates/a/src/billing.rs".to_owned()];
        let billing_scope =
            resolve_scope(&plan, Some(ws.path()), Some(&billing_paths), "verification");
        assert_eq!(billing_scope.affected_packages, vec!["pkg-a"]);
        assert_eq!(billing_scope.virtual_scopes, vec!["billing"]);

        let b_paths = vec!["crates/b/src/lib.rs".to_owned()];
        let b_scope = resolve_scope(&plan, Some(ws.path()), Some(&b_paths), "verification");
        assert_eq!(b_scope.affected_packages, vec!["pkg-b"]);

        // Direction 1: PR hits virtual scope `[scope.virtual.billing]` on `pkg-a`,
        // `main` edits dependent `pkg-b` -> DENIED via transitive rdep expansion.
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &billing_scope.to_receipt_json(),
            &billing_paths,
            &billing_paths,
            &billing_scope,
            &b_paths,
            &b_scope,
        )
        .is_eligible());

        // Direction 2: PR edits dependent `pkg-b`,
        // `main` hits virtual scope `[scope.virtual.billing]` on `pkg-a` -> DENIED.
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &b_scope.to_receipt_json(),
            &b_paths,
            &b_paths,
            &b_scope,
            &billing_paths,
            &billing_scope,
        )
        .is_eligible());

        // Disjoint crate `pkg-c` (no dependency on `pkg-a`) remains ELIGIBLE.
        let c_paths = vec!["crates/c/src/lib.rs".to_owned()];
        let c_scope = resolve_scope(&plan, Some(ws.path()), Some(&c_paths), "verification");
        assert_eq!(
            evaluate_receipt_carry(
                &plan,
                Some(ws.path()),
                &billing_scope.to_receipt_json(),
                &billing_paths,
                &billing_paths,
                &billing_scope,
                &c_paths,
                &c_scope,
            ),
            CarryEligibility::Eligible
        );

        // Cross-stage crate dependency: `stage-a` covers `crates/a/**`, `stage-b` covers `crates/b/**`
        // (zero overlapping stages), yet `pkg-b` depends on `pkg-a` -> DENIED BEFORE stage early return!
        let split_stage_manifest = r#"version = 2

[scope]
cargo_workspace = true

[scope.virtual.billing]
crate = "pkg-a"
paths = ["crates/a/src/billing.rs"]
nextest_filter = "test(billing)"

[stages.stage-a]
name = "Crate A"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/a/**"]

[stages.stage-b]
name = "Crate B"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/b/**"]
"#;
        let split_plan =
            parse_manifest(Some(split_stage_manifest), None, Some(MANIFEST), None, None).unwrap();
        let sa_scope = resolve_scope(
            &split_plan,
            Some(ws.path()),
            Some(&billing_paths),
            "verification",
        );
        let sb_scope = resolve_scope(&split_plan, Some(ws.path()), Some(&b_paths), "verification");
        assert_eq!(sa_scope.selected_stages, vec!["stage-a"]);
        assert_eq!(sb_scope.selected_stages, vec!["stage-b"]);
        assert!(!evaluate_receipt_carry(
            &split_plan,
            Some(ws.path()),
            &sa_scope.to_receipt_json(),
            &billing_paths,
            &billing_paths,
            &sa_scope,
            &b_paths,
            &sb_scope,
        )
        .is_eligible());
        assert!(!evaluate_receipt_carry(
            &split_plan,
            Some(ws.path()),
            &sb_scope.to_receipt_json(),
            &b_paths,
            &b_paths,
            &sb_scope,
            &billing_paths,
            &sa_scope,
        )
        .is_eligible());
    }

    #[test]
    fn carry_scope_denies_rebased_dependency_graph_expansion_and_rebased_protected_paths() {
        // Old workspace: `pkg-c` does NOT depend on `pkg-b`.
        let ws = seed_workspace_ab_c();
        let plan = parse_manifest(
            Some(carry_workspace_manifest()),
            None,
            Some(MANIFEST),
            None,
            None,
        )
        .unwrap();

        let pr_paths = vec!["crates/b/src/lib.rs".to_owned()];
        let prior_pr_scope = resolve_scope(&plan, Some(ws.path()), Some(&pr_paths), "verification");
        let prior_scope_json = prior_pr_scope.to_receipt_json();
        assert_eq!(prior_pr_scope.affected_packages, vec!["pkg-b"]);

        // Now `main` adds a workspace dependency `pkg-c -> pkg-b`!
        write_file(
            &ws.path().join("crates/c/Cargo.toml"),
            r#"[package]
name = "pkg-c"
version = "0.1.0"
edition = "2021"

[dependencies]
pkg-b = { path = "../b" }
"#,
        );
        let moved_paths = vec!["crates/c/Cargo.toml".to_owned()];
        let moved_scope = resolve_scope(&plan, Some(ws.path()), Some(&moved_paths), "verification");
        assert_eq!(moved_scope.affected_packages, vec!["pkg-c"]);
        assert!(!moved_scope.escalated);

        // Re-resolving PR scope on the rebased tree picks up `pkg-c` as an rdep of `pkg-b`!
        let rebased_pr_scope =
            resolve_scope(&plan, Some(ws.path()), Some(&pr_paths), "verification");
        assert_eq!(rebased_pr_scope.affected_packages, vec!["pkg-b", "pkg-c"]);

        let verdict = evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &prior_scope_json,
            &pr_paths,
            &pr_paths,
            &rebased_pr_scope,
            &moved_paths,
            &moved_scope,
        );
        assert!(
            !verdict.is_eligible(),
            "rebased dependency expansion adding pkg-c must deny carry: {verdict:?}"
        );

        // Also test when `rebased_changed_paths` contains a protected path even if prior did not.
        let ws_clean = seed_workspace_ab_c();
        let moved_c = vec!["crates/c/src/lib.rs".to_owned()];
        let moved_scope_c =
            resolve_scope(&plan, Some(ws_clean.path()), Some(&moved_c), "verification");
        let rebased_prot_paths = vec![
            "crates/b/src/lib.rs".to_owned(),
            ".github/workflows/ci.yml".to_owned(),
        ];
        let rebased_prot_scope = resolve_scope(
            &plan,
            Some(ws_clean.path()),
            Some(&rebased_prot_paths),
            "verification",
        );
        assert!(!evaluate_receipt_carry(
            &plan,
            Some(ws_clean.path()),
            &prior_scope_json,
            &pr_paths,
            &rebased_prot_paths,
            &rebased_prot_scope,
            &moved_c,
            &moved_scope_c,
        )
        .is_eligible());
    }

    #[test]
    fn carry_scope_denies_parent_stage_always_on_and_non_crate_globs_on_phased_stage() {
        let ws = seed_workspace_ab_c();
        let manifest = r#"version = 2

[scope]
cargo_workspace = true

[stages.gate]
name = "Phased Gate"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/**", "assets/**"]
always_on = ["shared.toml"]

[stages.gate.phases.rust]
name = "Rust tests"
argv = ["true"]
paths = ["crates/**"]
"#;
        let plan = parse_manifest(Some(manifest), None, Some(MANIFEST), None, None).unwrap();

        let pr_paths = vec!["crates/b/src/lib.rs".to_owned()];
        let pr_scope = resolve_scope(&plan, Some(ws.path()), Some(&pr_paths), "verification");
        assert_eq!(pr_scope.selected_phases, vec!["gate/rust"]);

        // 1. Disjoint crate `pkg-c` only: ELIGIBLE.
        let moved_ok = vec!["crates/c/src/lib.rs".to_owned()];
        let moved_ok_scope = resolve_scope(&plan, Some(ws.path()), Some(&moved_ok), "verification");
        assert_eq!(
            evaluate_receipt_carry(
                &plan,
                Some(ws.path()),
                &pr_scope.to_receipt_json(),
                &pr_paths,
                &pr_paths,
                &pr_scope,
                &moved_ok,
                &moved_ok_scope,
            ),
            CarryEligibility::Eligible
        );

        // 2. Parent stage `always_on` (`shared.toml`) matched on `main` alongside `crates/c`: DENIED.
        let moved_always_on = vec!["crates/c/src/lib.rs".to_owned(), "shared.toml".to_owned()];
        let moved_always_on_scope = resolve_scope(
            &plan,
            Some(ws.path()),
            Some(&moved_always_on),
            "verification",
        );
        assert_eq!(moved_always_on_scope.selected_phases, vec!["gate/rust"]);
        let verdict_always_on = evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &pr_scope.to_receipt_json(),
            &pr_paths,
            &pr_paths,
            &pr_scope,
            &moved_always_on,
            &moved_always_on_scope,
        );
        assert!(
            matches!(verdict_always_on, CarryEligibility::Denied { ref reason } if reason.contains("always_on")),
            "expected parent stage always_on denial, got {verdict_always_on:?}"
        );

        // 3. Parent stage non-crate `paths` (`assets/helper.txt`) matched alongside `crates/c`: DENIED.
        let moved_asset = vec![
            "crates/c/src/lib.rs".to_owned(),
            "assets/helper.txt".to_owned(),
        ];
        let moved_asset_scope =
            resolve_scope(&plan, Some(ws.path()), Some(&moved_asset), "verification");
        let verdict_asset = evaluate_receipt_carry(
            &plan,
            Some(ws.path()),
            &pr_scope.to_receipt_json(),
            &pr_paths,
            &pr_paths,
            &pr_scope,
            &moved_asset,
            &moved_asset_scope,
        );
        assert!(
            matches!(verdict_asset, CarryEligibility::Denied { ref reason } if reason.contains("non-crate")),
            "expected parent stage non-crate glob denial, got {verdict_asset:?}"
        );
    }

    #[test]
    fn scheduled_trigger_with_full_exported_tier_selects_scheduled_only_phases() {
        let ws = seed_workspace_ab_c();
        let manifest = r#"version = 2

[scope]
cargo_workspace = true

[stages.nightly]
name = "Nightly Phased"
trigger = ["verification", "scheduled"]
argv = ["true"]

[stages.nightly.phases.full-check]
name = "Full check"
argv = ["true"]
only_tiers = ["full"]

[stages.nightly.phases.soak]
name = "Nightly soak"
argv = ["true"]
only_tiers = ["scheduled"]

[stages.nightly.phases.release-only]
name = "Release only"
argv = ["true"]
only_tiers = ["pre-release"]
"#;
        let plan = parse_manifest(Some(manifest), None, Some(MANIFEST), None, None).unwrap();
        let stages = plan.runnable("scheduled");
        let scope = resolve_scope_for_scheduled_trigger(
            &plan,
            &stages,
            Some(ws.path()),
            Some(&[]),
            "scheduled",
            "full",
        );
        assert_eq!(scope.tier, "full");
        assert_eq!(
            scope.to_env_vars().get(ENV_TIER).map(String::as_str),
            Some("full")
        );
        assert_eq!(
            scope.selected_phases,
            vec!["nightly/full-check", "nightly/soak"]
        );
        assert_eq!(scope.skipped_phases, vec!["nightly/release-only"]);
        assert!(tier_matches_only_tiers(
            "scheduled",
            "full",
            &["scheduled".to_owned()]
        ));
        assert!(!tier_matches_only_tiers(
            "verification",
            "full",
            &["scheduled".to_owned()]
        ));
    }

    #[test]
    fn phase_telemetry_fallback_stops_at_failed_stage_and_divides_by_executed_count() {
        let ctx = PhaseTelemetryContext {
            target_id: "demo",
            repository: "example/demo",
            source: order_up_core::land_queue::PhaseTelemetrySource::LandQueue,
            tier: "scoped",
            run_id: Some("run-99"),
            pr_number: Some(42),
            head_sha: None,
        };
        let stages = vec!["lint".to_owned(), "unit".to_owned(), "e2e".to_owned()];
        let rows =
            build_phase_telemetry_requests(&ctx, None, &stages, None, 1_000, false, Some("unit"));
        assert_eq!(
            rows.len(),
            2,
            "unexecuted trailing stage must not be recorded"
        );
        assert_eq!(rows[0].stage_key, "lint");
        assert_eq!(
            rows[0].outcome,
            order_up_core::land_queue::PhaseTelemetryOutcome::Passed
        );
        assert_eq!(rows[0].duration_ms, 500);
        assert_eq!(rows[1].stage_key, "unit");
        assert_eq!(
            rows[1].outcome,
            order_up_core::land_queue::PhaseTelemetryOutcome::Failed
        );
        assert_eq!(rows[1].duration_ms, 500);
    }

    #[test]
    fn audit_scan_omnibus_crate_concentration_advisory_check() {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../nix/order-up-audit-scan.sh");
        assert!(script.is_file(), "missing script {}", script.display());

        // 1. Balanced 3-crate workspace: clean (33.3% LOC <= 40%, 33.3% tests <= 50%).
        let balanced = TempDir::new().unwrap();
        write_file(
            &balanced.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/*\"]\n",
        );
        for name in ["alpha", "beta", "gamma"] {
            write_file(
                &balanced.path().join(format!("crates/{name}/Cargo.toml")),
                &format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\n"),
            );
            write_file(
                &balanced.path().join(format!("crates/{name}/src/lib.rs")),
                "pub fn f() -> i32 { 1 }\n#[test]\nfn t1() {}\n#[test]\nfn t2() {}\n",
            );
        }
        let out_bal = std::process::Command::new("bash")
            .args(["-euo", "pipefail"])
            .arg(&script)
            .arg(balanced.path())
            .output()
            .expect("run audit-scan on balanced workspace");
        assert!(out_bal.status.success());
        let stdout_bal = String::from_utf8_lossy(&out_bal.stdout);
        assert!(
            stdout_bal.contains("omnibus-crates: ok"),
            "expected clean balanced output:\n{stdout_bal}"
        );

        // 2. Omnibus >40% LOC only (60% LOC, 40% tests): non-blocking advisory warning.
        let loc_heavy = TempDir::new().unwrap();
        write_file(
            &loc_heavy.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/*\"]\n",
        );
        for (name, lines, tests) in [("mega", 60, 2), ("small1", 20, 2), ("small2", 20, 1)] {
            write_file(
                &loc_heavy.path().join(format!("crates/{name}/Cargo.toml")),
                &format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\n"),
            );
            let mut body = String::new();
            for i in 0..lines {
                body.push_str(&format!("pub fn f{i}() {{}}\n"));
            }
            for i in 0..tests {
                body.push_str(&format!("#[test]\nfn t{i}() {{}}\n"));
            }
            write_file(
                &loc_heavy.path().join(format!("crates/{name}/src/lib.rs")),
                &body,
            );
        }
        let out_loc = std::process::Command::new("bash")
            .args(["-euo", "pipefail"])
            .arg(&script)
            .arg(loc_heavy.path())
            .output()
            .expect("run audit-scan on LOC-heavy workspace");
        assert!(
            out_loc.status.success(),
            "omnibus advisory must be non-blocking"
        );
        let stdout_loc = String::from_utf8_lossy(&out_loc.stdout);
        assert!(
            stdout_loc.contains("omnibus-crates: ADVISORY")
                && stdout_loc.contains("WARNING: mega")
                && stdout_loc.contains(">40% LOC")
                && stdout_loc.contains("HINT:"),
            "expected LOC advisory warning:\n{stdout_loc}"
        );

        // 3. Omnibus >50% #[test] only (35% LOC, 75% tests): non-blocking advisory warning.
        let test_heavy = TempDir::new().unwrap();
        write_file(
            &test_heavy.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/*\"]\n",
        );
        for (name, lines, tests) in [("monotests", 2, 6), ("peer1", 20, 1), ("peer2", 20, 1)] {
            write_file(
                &test_heavy.path().join(format!("crates/{name}/Cargo.toml")),
                &format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\n"),
            );
            let mut body = String::new();
            for i in 0..lines {
                body.push_str(&format!("pub fn f{i}() {{}}\n"));
            }
            for i in 0..tests {
                body.push_str(&format!("#[tokio::test]\nasync fn t{i}() {{}}\n"));
            }
            write_file(
                &test_heavy.path().join(format!("crates/{name}/src/lib.rs")),
                &body,
            );
        }
        let out_tests = std::process::Command::new("bash")
            .args(["-euo", "pipefail"])
            .arg(&script)
            .arg(test_heavy.path())
            .output()
            .expect("run audit-scan on test-heavy workspace");
        assert!(
            out_tests.status.success(),
            "omnibus advisory must be non-blocking"
        );
        let stdout_tests = String::from_utf8_lossy(&out_tests.stdout);
        assert!(
            stdout_tests.contains("omnibus-crates: ADVISORY")
                && stdout_tests.contains("WARNING: monotests")
                && stdout_tests.contains(">50% #[test]"),
            "expected #[test] advisory warning:\n{stdout_tests}"
        );
    }

    #[test]
    fn audit_scan_handles_hybrid_root_excludes_and_nested_crates_without_double_counting() {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../nix/order-up-audit-scan.sh");
        assert!(script.is_file(), "missing script {}", script.display());

        // Hybrid root [package] + [workspace] with 3 equal crates (root `.`, `crates/parent`,
        // nested `crates/parent/child`) plus an excluded huge crate `crates/excluded` and an
        // unlisted non-member huge crate `tools/unlisted`.
        // Without longest-prefix ownership & exclude/member filtering:
        // - root `.` would double-count all sub-crates and exceed >40% LOC;
        // - `crates/parent` would double-count `crates/parent/child` and exceed >40% LOC;
        // - `crates/excluded` / `tools/unlisted` would trigger false omnibus warnings!
        let ws = TempDir::new().unwrap();
        write_file(
            &ws.path().join("Cargo.toml"),
            r#"[package]
name = "hybrid-root"
version = "0.1.0"

[workspace]
members = [
    "crates/*",
    "crates/parent/child",
]
exclude = [
    "crates/excluded",
]
"#,
        );
        let equal_src = "pub fn a() {}\npub fn b() {}\n#[test]\nfn t1() {}\n";
        write_file(&ws.path().join("src/lib.rs"), equal_src);
        write_file(
            &ws.path().join("crates/parent/Cargo.toml"),
            "[package]\nname = \"parent\"\nversion = \"0.1.0\"\n",
        );
        write_file(&ws.path().join("crates/parent/src/lib.rs"), equal_src);
        write_file(
            &ws.path().join("crates/parent/child/Cargo.toml"),
            "[package]\nname = \"child\"\nversion = \"0.1.0\"\n",
        );
        write_file(&ws.path().join("crates/parent/child/src/lib.rs"), equal_src);

        // Huge excluded crate (must be ignored and NOT rolled into root).
        let huge_src: String = (0..200)
            .map(|i| format!("pub fn big{i}() {{}}\n"))
            .collect();
        write_file(
            &ws.path().join("crates/excluded/Cargo.toml"),
            "[package]\nname = \"excluded-giant\"\nversion = \"0.1.0\"\n",
        );
        write_file(&ws.path().join("crates/excluded/src/lib.rs"), &huge_src);

        // Huge unlisted non-member crate (must be ignored and NOT rolled into root).
        write_file(
            &ws.path().join("tools/unlisted/Cargo.toml"),
            "[package]\nname = \"unlisted-giant\"\nversion = \"0.1.0\"\n",
        );
        write_file(&ws.path().join("tools/unlisted/src/lib.rs"), &huge_src);

        let out = std::process::Command::new("bash")
            .args(["-euo", "pipefail"])
            .arg(&script)
            .arg(ws.path())
            .output()
            .expect("run audit-scan on hybrid workspace");
        assert!(out.status.success(), "audit-scan must exit 0");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains(
                "omnibus-crates: ok (3 workspace crates; max LOC 33.3%, max #[test] 33.3%)"
            ),
            "expected exact 3 balanced crates without double-counting or excluded leaks:\n{stdout}"
        );
    }
}
