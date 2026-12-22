//! TypeScript Layer 1 locked-dependency extractor (`frontend-turbo`).
//!
//! Pins the `node_modules` directory descriptor ONCE before discovery, enumerates
//! packages and `@scope` directories strictly through no-follow directory FDs,
//! follows pnpm store links only within the pinned `node_modules` root, and reads
//! `package.json` and declared `.d.ts` files from the same pinned package FD.

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::extractors::{
    format_synthetic_symbol_id, read_capped_utf8, read_capped_utf8_from_file, ExtractedEdge,
    ExtractedFile, ExtractedRecordBatch, ExtractedSymbol, DEFAULT_MAX_BATCH_BYTES,
    DEFAULT_MAX_EXTRACT_INPUT_BYTES, MAX_EXTRACTED_FILES,
};
use crate::model::{EdgeKind, IndexScope};
#[cfg(not(unix))]
use crate::store::open_regular_file_beneath_root;
#[cfg(unix)]
use crate::store::{
    open_direct_subdir_nofollow, open_pinned_dir, open_regular_file_beneath_dir_fd,
    open_subdir_beneath_pinned_root, read_dir_entry_names_from_fd, DirScanError,
};

const MAX_EXPORTS_DEPTH: usize = 8;
const MAX_DTS_PER_PACKAGE: usize = 32;
const MAX_SYMLINK_HOPS: usize = 16;
const MAX_RAW_DIR_SCAN: usize = 100_000;

/// Extract exported TypeScript API symbols from either a single `.d.ts` file or
/// a `node_modules` directory honoring `package.json` `exports` / `types`.
pub fn extract_ts_dts_path(
    input: &Path,
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
) -> Result<ExtractedRecordBatch> {
    extract_ts_dts_path_with_limits(
        input,
        scope,
        package_override,
        version_override,
        MAX_EXTRACTED_FILES,
        DEFAULT_MAX_BATCH_BYTES,
    )
}

/// Configurable variant of [`extract_ts_dts_path`] allowing tests and callers to
/// pin package discovery limits and shared batch byte budgets.
pub fn extract_ts_dts_path_with_limits(
    input: &Path,
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
    max_packages: usize,
    max_batch_bytes: usize,
) -> Result<ExtractedRecordBatch> {
    let meta = std::fs::metadata(input)
        .with_context(|| format!("stat ts-dts input {}", input.display()))?;
    if meta.is_file() {
        let mut batch =
            ExtractedRecordBatch::with_budget("order-up-ts-dts", "ts-dts-v1", max_batch_bytes);
        let content = read_capped_utf8(input, DEFAULT_MAX_EXTRACT_INPUT_BYTES)?;
        let pkg = package_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| input.file_stem().and_then(|s| s.to_str()))
            .unwrap_or("types");
        let ver = version_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(".");
        let rel = input
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("index.d.ts");
        parse_dts_source(&content, pkg, ver, rel, scope, &mut batch)?;
        return Ok(batch);
    }

    if !meta.is_dir() {
        bail!(
            "ts-dts input must be a regular file or directory: {}",
            input.display()
        );
    }

    #[cfg(unix)]
    {
        use rustix::fd::AsFd;
        // Pin `node_modules` ONCE BEFORE any discovery or extraction runs.
        let root_fd = open_pinned_dir(input).map_err(|_| {
            anyhow::anyhow!("unable to pin node_modules directory {}", input.display())
        })?;
        extract_ts_dts_from_pinned_root_fd(&root_fd.as_fd(), scope, max_packages, max_batch_bytes)
    }

    #[cfg(not(unix))]
    {
        let mut batch =
            ExtractedRecordBatch::with_budget("order-up-ts-dts", "ts-dts-v1", max_batch_bytes);
        let canonical_root = std::fs::canonicalize(input)
            .with_context(|| format!("canonicalize node_modules {}", input.display()))?;
        let raw_entries = collect_top_level_package_segments_nonunix(&canonical_root, &mut batch)?;
        let (pkg_segments, truncated) = select_bounded_package_entries(raw_entries, max_packages);
        batch.truncated_packages = truncated;

        let mut seen_packages: BTreeSet<(String, String)> = BTreeSet::new();
        let mut seen_files: BTreeSet<String> = BTreeSet::new();

        for segments in pkg_segments {
            let mut joined = canonical_root.clone();
            for seg in &segments {
                joined.push(seg);
            }
            let Ok(resolved_dir) = std::fs::canonicalize(&joined) else {
                continue;
            };
            if !resolved_dir.starts_with(&canonical_root) || !resolved_dir.is_dir() {
                continue;
            }
            let Ok(pkg_json_file) = open_regular_file_beneath_root(&resolved_dir, "package.json")
            else {
                continue;
            };
            let Ok(pkg_json_text) =
                read_capped_utf8_from_file(pkg_json_file, "package.json", 2 * 1024 * 1024)
            else {
                continue;
            };
            let Some((pkg_name, pkg_ver, dts_entries)) =
                parse_package_manifest(&pkg_json_text, &mut seen_packages, &mut batch)?
            else {
                continue;
            };
            for rel_entry in dts_entries.into_iter().take(MAX_DTS_PER_PACKAGE) {
                let Ok(dts_file) = open_regular_file_beneath_root(&resolved_dir, &rel_entry) else {
                    continue;
                };
                let rel_display = format!("{pkg_name}/{}", rel_entry.trim_start_matches("./"));
                if seen_files.contains(&rel_display) {
                    continue;
                }
                batch.charge_aux_bytes(std::mem::size_of::<String>() + rel_display.len())?;
                seen_files.insert(rel_display.clone());
                let Ok(content) =
                    read_capped_utf8_from_file(dts_file, &rel_display, 8 * 1024 * 1024)
                else {
                    continue;
                };
                parse_dts_source(
                    &content,
                    &pkg_name,
                    &pkg_ver,
                    &rel_display,
                    scope,
                    &mut batch,
                )?;
            }
        }
        Ok(batch)
    }
}

/// Discover and extract packages strictly beneath one already-pinned `node_modules` FD
/// (zero pathname lookups during discovery, scoped enumeration, manifest reads, or `.d.ts` reads).
#[cfg(unix)]
fn extract_ts_dts_from_pinned_root_fd(
    root_fd: &rustix::fd::BorrowedFd<'_>,
    scope: IndexScope,
    max_packages: usize,
    max_batch_bytes: usize,
) -> Result<ExtractedRecordBatch> {
    extract_ts_dts_from_pinned_root_fd_with_scan_limit(
        root_fd,
        scope,
        max_packages,
        max_batch_bytes,
        MAX_RAW_DIR_SCAN,
    )
}

#[cfg(unix)]
fn extract_ts_dts_from_pinned_root_fd_with_scan_limit(
    root_fd: &rustix::fd::BorrowedFd<'_>,
    scope: IndexScope,
    max_packages: usize,
    max_batch_bytes: usize,
    max_raw_scan: usize,
) -> Result<ExtractedRecordBatch> {
    use rustix::fd::AsFd;

    let mut batch =
        ExtractedRecordBatch::with_budget("order-up-ts-dts", "ts-dts-v1", max_batch_bytes);
    let raw_entries =
        collect_top_level_package_segments_from_fd(root_fd, max_raw_scan, &mut batch)?;
    let (pkg_segments, truncated) = select_bounded_package_entries(raw_entries, max_packages);
    batch.truncated_packages = truncated;

    let mut seen_packages: BTreeSet<(String, String)> = BTreeSet::new();
    let mut seen_files: BTreeSet<String> = BTreeSet::new();

    for segments in pkg_segments {
        let Ok(pkg_fd) = open_subdir_beneath_pinned_root(root_fd, &segments, MAX_SYMLINK_HOPS)
        else {
            continue;
        };
        extract_package_from_dir_fd(
            &pkg_fd.as_fd(),
            scope,
            &mut seen_packages,
            &mut seen_files,
            &mut batch,
        )?;
    }

    Ok(batch)
}

/// Enumerate top-level and `@scope/*` package segments directly from an already-pinned
/// `node_modules` directory FD, opening `@scope` directories strictly via `O_NOFOLLOW`.
/// Always propagates global scan-ceiling errors instead of swallowing them.
#[cfg(unix)]
fn collect_top_level_package_segments_from_fd(
    root_fd: &rustix::fd::BorrowedFd<'_>,
    max_raw_scan: usize,
    batch: &mut ExtractedRecordBatch,
) -> Result<Vec<Vec<String>>> {
    use rustix::fd::AsFd;

    let mut out = Vec::new();
    let mut scanned = 0usize;
    let top_names = match read_dir_entry_names_from_fd(root_fd, &mut scanned, max_raw_scan) {
        Ok(names) => names,
        Err(DirScanError::CeilingExceeded(limit)) => {
            bail!("node_modules exceeded raw scan ceiling ({limit} entries)")
        }
        Err(DirScanError::Io(err)) => return Err(err.into()),
    };

    for name in top_names {
        if name.starts_with('.') {
            continue;
        }
        if name.starts_with('@') {
            // Open `@scope` strictly via `O_DIRECTORY | O_NOFOLLOW` beneath `root_fd`.
            let Ok(scope_fd) = open_direct_subdir_nofollow(root_fd, &name) else {
                continue;
            };
            let sub_names =
                match read_dir_entry_names_from_fd(&scope_fd.as_fd(), &mut scanned, max_raw_scan) {
                    Ok(names) => names,
                    Err(DirScanError::CeilingExceeded(limit)) => {
                        bail!("node_modules exceeded raw scan ceiling ({limit} entries)")
                    }
                    Err(DirScanError::Io(_)) => continue,
                };
            for sub in sub_names {
                if sub.starts_with('.') {
                    continue;
                }
                batch.charge_aux_bytes(
                    std::mem::size_of::<Vec<String>>()
                        + 2 * std::mem::size_of::<String>()
                        + name.len()
                        + sub.len(),
                )?;
                out.push(vec![name.clone(), sub]);
            }
        } else {
            batch.charge_aux_bytes(
                std::mem::size_of::<Vec<String>>() + std::mem::size_of::<String>() + name.len(),
            )?;
            out.push(vec![name]);
        }
    }
    Ok(out)
}

#[cfg(not(unix))]
fn collect_top_level_package_segments_nonunix(
    root: &Path,
    batch: &mut ExtractedRecordBatch,
) -> Result<Vec<Vec<String>>> {
    let mut out = Vec::new();
    let mut scanned = 0usize;
    for entry in std::fs::read_dir(root)? {
        scanned += 1;
        if scanned > MAX_RAW_DIR_SCAN {
            bail!(
                "node_modules {} exceeded raw scan ceiling ({MAX_RAW_DIR_SCAN} entries)",
                root.display()
            );
        }
        let Ok(entry) = entry else { continue };
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.starts_with('.') {
            continue;
        }
        if name_str.starts_with('@') {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() || !ft.is_dir() {
                continue;
            }
            if let Ok(scoped_entries) = std::fs::read_dir(entry.path()) {
                for sub in scoped_entries.flatten() {
                    scanned += 1;
                    if scanned > MAX_RAW_DIR_SCAN {
                        bail!(
                            "node_modules {} exceeded raw scan ceiling ({MAX_RAW_DIR_SCAN} entries)",
                            root.display()
                        );
                    }
                    let sub_name = sub.file_name();
                    let Some(sub_str) = sub_name.to_str() else {
                        continue;
                    };
                    if sub_str.starts_with('.') {
                        continue;
                    }
                    batch.charge_aux_bytes(
                        std::mem::size_of::<Vec<String>>()
                            + 2 * std::mem::size_of::<String>()
                            + name_str.len()
                            + sub_str.len(),
                    )?;
                    out.push(vec![name_str.to_owned(), sub_str.to_owned()]);
                }
            }
        } else {
            batch.charge_aux_bytes(
                std::mem::size_of::<Vec<String>>() + std::mem::size_of::<String>() + name_str.len(),
            )?;
            out.push(vec![name_str.to_owned()]);
        }
    }
    Ok(out)
}

/// Extract `package.json` and declared `.d.ts` entries strictly from one already-pinned
/// package directory FD so directory swaps cannot redirect manifest or declaration reads.
#[cfg(unix)]
fn extract_package_from_dir_fd(
    pkg_fd: &rustix::fd::BorrowedFd<'_>,
    scope: IndexScope,
    seen_packages: &mut BTreeSet<(String, String)>,
    seen_files: &mut BTreeSet<String>,
    batch: &mut ExtractedRecordBatch,
) -> Result<()> {
    let Ok(pkg_json_file) = open_regular_file_beneath_dir_fd(pkg_fd, "package.json") else {
        return Ok(());
    };
    let Ok(pkg_json_text) =
        read_capped_utf8_from_file(pkg_json_file, "package.json", 2 * 1024 * 1024)
    else {
        return Ok(());
    };
    let Some((pkg_name, pkg_ver, dts_entries)) =
        parse_package_manifest(&pkg_json_text, seen_packages, batch)?
    else {
        return Ok(());
    };

    for rel_entry in dts_entries.into_iter().take(MAX_DTS_PER_PACKAGE) {
        let Ok(dts_file) = open_regular_file_beneath_dir_fd(pkg_fd, &rel_entry) else {
            continue;
        };
        let rel_display = format!("{pkg_name}/{}", rel_entry.trim_start_matches("./"));
        if seen_files.contains(&rel_display) {
            continue;
        }
        batch.charge_aux_bytes(std::mem::size_of::<String>() + rel_display.len())?;
        seen_files.insert(rel_display.clone());
        let Ok(content) = read_capped_utf8_from_file(dts_file, &rel_display, 8 * 1024 * 1024)
        else {
            continue;
        };
        parse_dts_source(&content, &pkg_name, &pkg_ver, &rel_display, scope, batch)?;
    }
    Ok(())
}

fn parse_package_manifest(
    pkg_json_text: &str,
    seen_packages: &mut BTreeSet<(String, String)>,
    batch: &mut ExtractedRecordBatch,
) -> Result<Option<(String, String, Vec<String>)>> {
    let Ok(pkg_json) = serde_json::from_str::<Value>(pkg_json_text) else {
        return Ok(None);
    };
    let pkg_name = pkg_json
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if pkg_name.is_empty() {
        return Ok(None);
    }
    let pkg_ver = pkg_json
        .get("version")
        .and_then(Value::as_str)
        .unwrap_or(".")
        .trim();
    let key = (pkg_name.to_owned(), pkg_ver.to_owned());
    if seen_packages.contains(&key) {
        return Ok(None);
    }
    // Charge auxiliary package dedup state BEFORE inserting so packages without declarations
    // still respect the shared batch byte budget.
    batch.charge_aux_bytes(std::mem::size_of::<(String, String)>() + key.0.len() + key.1.len())?;
    seen_packages.insert(key);
    let dts_entries = collect_package_dts_entries(&pkg_json);
    Ok(Some((pkg_name.to_owned(), pkg_ver.to_owned(), dts_entries)))
}

/// Deterministically sort all discovered package paths BEFORE applying `max_packages`
/// so filesystem enumeration order can never change the selected subset.
pub(crate) fn select_bounded_package_entries(
    mut entries: Vec<Vec<String>>,
    max_packages: usize,
) -> (Vec<Vec<String>>, usize) {
    entries.sort();
    entries.dedup();
    let total = entries.len();
    if total > max_packages {
        entries.truncate(max_packages);
        (entries, total - max_packages)
    } else {
        (entries, 0)
    }
}

/// Extract declared `.d.ts` entry paths from `package.json` `exports`, `types`, and `typings`.
fn collect_package_dts_entries(pkg_json: &Value) -> Vec<String> {
    let mut entries = BTreeSet::new();
    for key in ["types", "typings"] {
        if let Some(p) = pkg_json.get(key).and_then(Value::as_str) {
            if is_dts_path(p) {
                entries.insert(p.to_owned());
            }
        }
    }
    if let Some(exports) = pkg_json.get("exports") {
        collect_exports_types(exports, &mut entries, 0);
    }
    if entries.is_empty() {
        entries.insert("index.d.ts".to_owned());
    }
    entries.into_iter().collect()
}

fn collect_exports_types(val: &Value, out: &mut BTreeSet<String>, depth: usize) {
    if depth > MAX_EXPORTS_DEPTH || out.len() >= MAX_DTS_PER_PACKAGE {
        return;
    }
    match val {
        Value::String(s) if is_dts_path(s) && !s.contains('*') => {
            out.insert(s.clone());
        }
        Value::Array(arr) => {
            for v in arr {
                collect_exports_types(v, out, depth + 1);
            }
        }
        Value::Object(map) => {
            if let Some(types_val) = map.get("types") {
                collect_exports_types(types_val, out, depth + 1);
            }
            for (k, v) in map {
                if k != "types"
                    && (k.starts_with('.') || k == "import" || k == "default" || k == "require")
                {
                    collect_exports_types(v, out, depth + 1);
                }
            }
        }
        _ => {}
    }
}

fn is_dts_path(path: &str) -> bool {
    path.ends_with(".d.ts") || path.ends_with(".d.mts") || path.ends_with(".d.cts")
}

/// Parse exported declarations and JSDoc comments from TypeScript `.d.ts` source text.
pub fn parse_dts_source(
    source: &str,
    package: &str,
    version: &str,
    rel_path: &str,
    scope: IndexScope,
    batch: &mut ExtractedRecordBatch,
) -> Result<()> {
    batch.push_file(ExtractedFile {
        rel_path: rel_path.to_owned(),
        language: "typescript".to_owned(),
    })?;

    let mut in_jsdoc = false;
    let mut jsdoc_lines: Vec<String> = Vec::new();

    for (idx, raw_line) in source.lines().enumerate() {
        let line_num = u32::try_from(idx + 1).ok();
        let trimmed = raw_line.trim();

        if in_jsdoc {
            if let Some(end) = trimmed.find("*/") {
                let piece = trimmed[..end].trim_start_matches('*').trim();
                if !piece.is_empty() {
                    jsdoc_lines.push(piece.to_owned());
                }
                in_jsdoc = false;
            } else {
                let piece = trimmed.trim_start_matches('*').trim();
                if !piece.is_empty() {
                    jsdoc_lines.push(piece.to_owned());
                }
            }
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("/**") {
            jsdoc_lines.clear();
            if let Some(end) = rest.find("*/") {
                let piece = rest[..end].trim();
                if !piece.is_empty() {
                    jsdoc_lines.push(piece.to_owned());
                }
            } else {
                let piece = rest.trim();
                if !piece.is_empty() {
                    jsdoc_lines.push(piece.to_owned());
                }
                in_jsdoc = true;
            }
            continue;
        }
        if trimmed.is_empty() || trimmed.starts_with("//") {
            continue;
        }

        if let Some(decl) = parse_dts_export_line(trimmed) {
            let sym_id = format_synthetic_symbol_id(
                "ts-dts",
                "npm",
                package,
                version,
                &format!("{}{}", decl.name, decl.suffix),
            );
            let docs = jsdoc_lines.join("\n");
            jsdoc_lines.clear();

            batch.push_symbol(ExtractedSymbol {
                symbol: sym_id.clone(),
                scope,
                package: package.to_owned(),
                version: version.to_owned(),
                name: decl.name.to_owned(),
                kind: decl.kind.to_owned(),
                signature: decl.signature,
                docs,
                enclosing_symbol: String::new(),
                rel_path: Some(rel_path.to_owned()),
                line: line_num,
                col: Some(1),
            })?;

            for parent_type in decl.implements {
                let to_sym = format_synthetic_symbol_id(
                    "ts-dts",
                    "npm",
                    package,
                    version,
                    &format!("{parent_type}#"),
                );
                batch.push_edge(ExtractedEdge {
                    from_symbol: Some(sym_id.clone()),
                    to_symbol: to_sym,
                    kind: EdgeKind::Implements,
                    rel_path: Some(rel_path.to_owned()),
                    line: line_num,
                    col: Some(1),
                })?;
            }
        } else {
            jsdoc_lines.clear();
        }
    }
    Ok(())
}

struct DtsDecl<'a> {
    name: &'a str,
    kind: &'static str,
    suffix: &'static str,
    signature: String,
    implements: Vec<&'a str>,
}

fn parse_dts_export_line(trimmed: &str) -> Option<DtsDecl<'_>> {
    let mut rest = trimmed
        .strip_prefix("export ")
        .or_else(|| trimmed.strip_prefix("declare "))?;
    loop {
        if let Some(r) = rest.strip_prefix("declare ") {
            rest = r;
        } else if let Some(r) = rest.strip_prefix("default ") {
            rest = r;
        } else if let Some(r) = rest.strip_prefix("abstract ") {
            rest = r;
        } else if let Some(r) = rest.strip_prefix("async ") {
            rest = r;
        } else {
            break;
        }
    }

    let (kind, suffix, after_kw) = if let Some(r) = rest.strip_prefix("function ") {
        ("function", "().", r)
    } else if let Some(r) = rest.strip_prefix("interface ") {
        ("interface", "#", r)
    } else if let Some(r) = rest.strip_prefix("type ") {
        ("type_alias", "#", r)
    } else if let Some(r) = rest.strip_prefix("class ") {
        ("class", "#", r)
    } else if let Some(r) = rest.strip_prefix("const enum ") {
        ("enum", "#", r)
    } else if let Some(r) = rest.strip_prefix("enum ") {
        ("enum", "#", r)
    } else if let Some(r) = rest.strip_prefix("namespace ") {
        ("namespace", "/", r)
    } else if let Some(r) = rest
        .strip_prefix("const ")
        .or_else(|| rest.strip_prefix("let "))
        .or_else(|| rest.strip_prefix("var "))
    {
        ("constant", ".", r)
    } else {
        return None;
    };

    let name_len = after_kw
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$')
        .count();
    if name_len == 0 {
        return None;
    }
    let name = &after_kw[..name_len];
    let signature = trimmed
        .trim_end_matches('{')
        .trim_end_matches(';')
        .trim()
        .to_owned();

    let mut implements = Vec::new();
    for kw in [" implements ", " extends "] {
        if let Some(idx) = trimmed.find(kw) {
            let tail = &trimmed[idx + kw.len()..];
            let clause = tail.split(['{', ';']).next().unwrap_or("");
            for target in clause.split(',') {
                let ident = target.trim().split(['<', ' ']).next().unwrap_or("").trim();
                if !ident.is_empty() && ident != "implements" && ident != "extends" {
                    implements.push(ident);
                }
            }
        }
    }

    Some(DtsDecl {
        name,
        kind,
        suffix,
        signature,
        implements,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_ts_exports_honoring_package_json_exports_and_types() {
        let dir = tempfile::tempdir().unwrap();
        let nm = dir.path().join("node_modules");
        let pkg = nm.join("@acme").join("sdk");
        std::fs::create_dir_all(pkg.join("dist")).unwrap();
        std::fs::create_dir_all(pkg.join("internal")).unwrap();
        std::fs::write(
            pkg.join("package.json"),
            r#"{
                "name": "@acme/sdk",
                "version": "2.4.0",
                "exports": {
                    ".": { "types": "./dist/index.d.ts", "import": "./dist/index.js" }
                }
            }"#,
        )
        .unwrap();
        std::fs::write(
            pkg.join("dist/index.d.ts"),
            r#"
/** Create an authenticated SDK client. */
export declare function createClient(token: string): Client;
export interface Client extends Disposable {
    fetch(id: string): Promise<void>;
}
"#,
        )
        .unwrap();
        // Unexported internal file must NOT be crawled.
        std::fs::write(
            pkg.join("internal/secret.d.ts"),
            "export declare function internalOnly(): void;\n",
        )
        .unwrap();

        let batch = extract_ts_dts_path(&nm, IndexScope::Dep, None, None).unwrap();
        assert_eq!(batch.symbols.len(), 2);
        let f = batch
            .symbols
            .iter()
            .find(|s| s.name == "createClient")
            .unwrap();
        assert_eq!(f.package, "@acme/sdk");
        assert_eq!(f.version, "2.4.0");
        assert_eq!(f.docs, "Create an authenticated SDK client.");
        assert!(batch.symbols.iter().all(|s| s.name != "internalOnly"));
        assert_eq!(batch.edges.len(), 1);
        assert!(batch.edges[0].to_symbol.contains("Disposable#"));
    }

    #[cfg(unix)]
    #[test]
    fn handles_pnpm_symlinks_and_rejects_escaping_symlinks_and_fifos() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(
            outside.join("package.json"),
            r#"{"name":"evil","version":"1.0.0","types":"index.d.ts"}"#,
        )
        .unwrap();
        std::fs::write(
            outside.join("index.d.ts"),
            "export declare function leakedSecret(): void;\n",
        )
        .unwrap();

        let nm = dir.path().join("node_modules");
        // 1. Legitimate pnpm store target inside node_modules/.pnpm.
        let pnpm_pkg = nm.join(".pnpm/good@1.0.0/node_modules/good");
        std::fs::create_dir_all(&pnpm_pkg).unwrap();
        std::fs::write(
            pnpm_pkg.join("package.json"),
            r#"{"name":"good","version":"1.0.0","types":"index.d.ts"}"#,
        )
        .unwrap();
        std::fs::write(
            pnpm_pkg.join("index.d.ts"),
            "export declare function validExport(): string;\n",
        )
        .unwrap();
        symlink(".pnpm/good@1.0.0/node_modules/good", nm.join("good")).unwrap();

        // 2. Package symlink escaping node_modules + `@scope` symlink escaping -> must be skipped.
        symlink(&outside, nm.join("evil-pkg")).unwrap();
        symlink("../outside", nm.join("rel-evil-pkg")).unwrap();
        let outside_scope = dir.path().join("outside_scope");
        std::fs::create_dir_all(outside_scope.join("sneaky")).unwrap();
        std::fs::write(
            outside_scope.join("sneaky/package.json"),
            r#"{"name":"@evil/sneaky","version":"1.0.0","types":"index.d.ts"}"#,
        )
        .unwrap();
        std::fs::write(
            outside_scope.join("sneaky/index.d.ts"),
            "export declare function scopeEscapeFn(): void;\n",
        )
        .unwrap();
        symlink(&outside_scope, nm.join("@evil")).unwrap();

        // 3. In-tree package whose `.d.ts` is a symlink escaping package dir -> must be skipped.
        let escape_dts_pkg = nm.join("escape-dts");
        std::fs::create_dir_all(&escape_dts_pkg).unwrap();
        std::fs::write(
            escape_dts_pkg.join("package.json"),
            r#"{"name":"escape-dts","version":"1.0.0","types":"index.d.ts"}"#,
        )
        .unwrap();
        symlink(
            outside.join("index.d.ts"),
            escape_dts_pkg.join("index.d.ts"),
        )
        .unwrap();

        // 4. Package whose `.d.ts` is a FIFO -> must fail nonblocking without hanging.
        let fifo_pkg = nm.join("fifo-pkg");
        std::fs::create_dir_all(&fifo_pkg).unwrap();
        std::fs::write(
            fifo_pkg.join("package.json"),
            r#"{"name":"fifo-pkg","version":"1.0.0","types":"index.d.ts"}"#,
        )
        .unwrap();
        rustix::fs::mknodat(
            rustix::fs::CWD,
            fifo_pkg.join("index.d.ts"),
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            0,
        )
        .unwrap();

        let batch = extract_ts_dts_path(&nm, IndexScope::Dep, None, None).unwrap();
        assert_eq!(batch.symbols.len(), 1);
        assert_eq!(batch.symbols[0].name, "validExport");
        assert_eq!(batch.symbols[0].package, "good");
    }

    #[cfg(unix)]
    #[test]
    fn pinned_root_and_package_fds_immune_to_root_scope_and_package_replacement() {
        use rustix::fd::AsFd;
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let nm = dir.path().join("node_modules");
        let original = nm.join("@orig/pkg");
        let outside_nm = dir.path().join("outside_nm");
        let outside_pkg = outside_nm.join("@orig/pkg");
        std::fs::create_dir_all(&original).unwrap();
        std::fs::create_dir_all(&outside_pkg).unwrap();

        std::fs::write(
            original.join("package.json"),
            r#"{"name":"@orig/pkg","version":"1.0.0","types":"index.d.ts"}"#,
        )
        .unwrap();
        std::fs::write(
            original.join("index.d.ts"),
            "export declare function originalFn(): void;\n",
        )
        .unwrap();

        std::fs::write(
            outside_pkg.join("package.json"),
            r#"{"name":"@evil/pkg","version":"9.9.9","types":"index.d.ts"}"#,
        )
        .unwrap();
        std::fs::write(
            outside_pkg.join("index.d.ts"),
            "export declare function attackerFn(): void;\n",
        )
        .unwrap();

        // 1. Pin `node_modules` BEFORE discovery, then replace `node_modules` on disk
        // with a symlink to `outside_nm`! Discovery + extraction must use ONLY the pinned root!
        let root_fd = open_pinned_dir(&nm).unwrap();
        let moved_nm = dir.path().join("moved_nm");
        std::fs::rename(&nm, &moved_nm).unwrap();
        symlink(&outside_nm, &nm).unwrap();

        let batch =
            extract_ts_dts_from_pinned_root_fd(&root_fd.as_fd(), IndexScope::Dep, 100, 1024 * 1024)
                .unwrap();
        assert_eq!(batch.symbols.len(), 1);
        assert_eq!(batch.symbols[0].name, "originalFn");
        assert_eq!(batch.symbols[0].package, "@orig/pkg");

        // 2. Also verify replacing a pinned package dir itself between resolve and reads.
        let pkg_fd = open_subdir_beneath_pinned_root(
            &root_fd.as_fd(),
            &["@orig".to_owned(), "pkg".to_owned()],
            MAX_SYMLINK_HOPS,
        )
        .unwrap();
        let moved_pkg = dir.path().join("moved_pkg");
        std::fs::rename(moved_nm.join("@orig/pkg"), &moved_pkg).unwrap();
        symlink(&outside_pkg, moved_nm.join("@orig/pkg")).unwrap();

        let mut seen_pkgs = BTreeSet::new();
        let mut seen_files = BTreeSet::new();
        let mut pkg_batch = ExtractedRecordBatch::new("order-up-ts-dts", "ts-dts-v1");
        extract_package_from_dir_fd(
            &pkg_fd.as_fd(),
            IndexScope::Dep,
            &mut seen_pkgs,
            &mut seen_files,
            &mut pkg_batch,
        )
        .unwrap();
        assert_eq!(pkg_batch.symbols.len(), 1);
        assert_eq!(pkg_batch.symbols[0].name, "originalFn");
    }

    #[test]
    fn bounded_package_selection_is_independent_of_enumeration_order_and_charges_empty_manifests() {
        let forward = vec![
            vec!["alpha".to_owned()],
            vec!["beta".to_owned()],
            vec!["gamma".to_owned()],
        ];
        let reverse = vec![
            vec!["gamma".to_owned()],
            vec!["beta".to_owned()],
            vec!["alpha".to_owned()],
        ];
        let (sel_f, trunc_f) = select_bounded_package_entries(forward, 2);
        let (sel_r, trunc_r) = select_bounded_package_entries(reverse, 2);
        assert_eq!(sel_f, sel_r);
        assert_eq!(
            sel_f,
            vec![vec!["alpha".to_owned()], vec!["beta".to_owned()]]
        );
        assert_eq!(trunc_f, 1);
        assert_eq!(trunc_r, 1);

        // End-to-end check on a real directory with `max_packages = 2`.
        let dir = tempfile::tempdir().unwrap();
        let nm = dir.path().join("node_modules");
        for name in ["gamma", "alpha", "beta"] {
            let p = nm.join(name);
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(
                p.join("package.json"),
                format!(r#"{{"name":"{name}","version":"1.0.0","types":"index.d.ts"}}"#),
            )
            .unwrap();
            std::fs::write(
                p.join("index.d.ts"),
                format!("export declare function {name}Fn(): void;\n"),
            )
            .unwrap();
        }
        let batch =
            extract_ts_dts_path_with_limits(&nm, IndexScope::Dep, None, None, 2, 1024 * 1024)
                .unwrap();
        assert_eq!(batch.truncated_packages, 1);
        let names: Vec<&str> = batch.symbols.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["alphaFn", "betaFn"]);

        // Packages with NO `.d.ts` declarations must STILL charge auxiliary manifest state
        // against the shared batch byte budget.
        let empty_nm = dir.path().join("empty_node_modules");
        for i in 0..8 {
            let p = empty_nm.join(format!("empty-pkg-{i}"));
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(
                p.join("package.json"),
                format!(r#"{{"name":"empty-pkg-{i}-with-long-name","version":"1.0.0-alpha.{i}"}}"#),
            )
            .unwrap();
        }
        let err = extract_ts_dts_path_with_limits(&empty_nm, IndexScope::Dep, None, None, 100, 400)
            .unwrap_err()
            .to_string();
        assert!(err.contains("batch byte budget"), "unexpected err: {err}");
    }

    #[cfg(unix)]
    #[test]
    fn scoped_discovery_propagates_global_raw_scan_ceiling_in_both_orders() {
        use rustix::fd::AsFd;

        // Two scopes with 3 packages each = 2 top-level + 6 nested = 8 scanned entries.
        // Each scope individually fits a ceiling of 6 (1 top + 3 nested = 4 <= 6),
        // while together they exceed 6 -> must fail with raw scan ceiling error in BOTH orders!
        for order in [["@alpha", "@zeta"], ["@zeta", "@alpha"]] {
            let dir = tempfile::tempdir().unwrap();
            let nm = dir.path().join("node_modules");
            for scope in order {
                for i in 0..3 {
                    let pkg = nm.join(scope).join(format!("p{i}"));
                    std::fs::create_dir_all(&pkg).unwrap();
                    std::fs::write(
                        pkg.join("package.json"),
                        format!(
                            r#"{{"name":"{scope}/p{i}","version":"1.0.0","types":"index.d.ts"}}"#
                        ),
                    )
                    .unwrap();
                    std::fs::write(
                        pkg.join("index.d.ts"),
                        format!("export declare function f{i}(): void;\n"),
                    )
                    .unwrap();
                }
            }
            let root_fd = open_pinned_dir(&nm).unwrap();
            let err = extract_ts_dts_from_pinned_root_fd_with_scan_limit(
                &root_fd.as_fd(),
                IndexScope::Dep,
                100,
                1024 * 1024,
                6,
            )
            .unwrap_err()
            .to_string();
            assert!(
                err.contains("raw scan ceiling"),
                "order {order:?}: expected raw scan ceiling error, got: {err}"
            );
        }
    }
}
