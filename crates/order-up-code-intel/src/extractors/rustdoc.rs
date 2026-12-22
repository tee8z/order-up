//! Rust Layer 1 locked-dependency extractor from `rustdoc --output-format json`.
//!
//! Consumes rustdoc JSON files generated for `Cargo.lock` dependencies (e.g. via
//! pinned nightly or `RUSTC_BOOTSTRAP=1 cargo rustdoc -- -Z unstable-options --output-format json`)
//! without assuming a single rigid rustdoc schema version.

use std::collections::{BTreeSet, HashMap};

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::extractors::{
    format_synthetic_symbol_id, ExtractedEdge, ExtractedFile, ExtractedRecordBatch, ExtractedSymbol,
};
use crate::model::{EdgeKind, IndexScope};

const MAX_RUSTDOC_TYPE_DEPTH: usize = 16;
const MAX_RUSTDOC_TYPE_LEN: usize = 512;

/// Ownership info for items declared inside an `impl` block or `trait` declaration.
#[derive(Debug, Clone)]
struct MemberOwner {
    owner_qualified: String,
    owner_symbol_id: String,
    trait_qualified: Option<String>,
    inherits_public_visibility: bool,
}

/// Extract public items, signatures, docstrings, and trait implementations from a
/// `rustdoc` JSON document.
pub fn extract_rustdoc_json(
    json_bytes: &[u8],
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
) -> Result<ExtractedRecordBatch> {
    let root: Value = serde_json::from_slice(json_bytes).context("parse rustdoc JSON")?;
    let Some(obj) = root.as_object() else {
        bail!("rustdoc JSON root must be an object");
    };

    let format_version = obj
        .get("format_version")
        .and_then(Value::as_u64)
        .map(|v| format!("format-v{v}"))
        .unwrap_or_else(|| "unknown".to_owned());

    let Some(index_map) = obj.get("index").and_then(Value::as_object) else {
        bail!("rustdoc JSON missing 'index' map");
    };
    let paths_map = obj.get("paths").and_then(Value::as_object);

    // Determine crate name from root item or override.
    let root_id = id_to_string(obj.get("root"));
    let inferred_crate = root_id
        .as_deref()
        .and_then(|rid| index_map.get(rid))
        .and_then(|item| item.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let package = package_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(inferred_crate)
        .to_owned();
    let version = version_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| obj.get("crate_version").and_then(Value::as_str))
        .unwrap_or(".")
        .to_owned();

    // Pass 1: Precompute canonical `crate::mod::Item` path from `paths` map when present.
    let mut item_paths: HashMap<String, String> = HashMap::new();
    if let Some(paths) = paths_map {
        for (id, entry) in paths {
            if let Some(segs) = entry.get("path").and_then(Value::as_array) {
                let joined: Vec<&str> = segs.iter().filter_map(Value::as_str).collect();
                if !joined.is_empty() {
                    item_paths.insert(id.clone(), joined.join("::"));
                }
            }
        }
    }

    // Sort item IDs for deterministic multi-pass processing.
    let mut item_ids: Vec<&String> = index_map.keys().collect();
    item_ids.sort();

    // Pass 2: Build canonical `(qualified_path, symbol_id)` for every non-impl item
    // so both `impl` block child methods and `Implements` edges reference exact symbol IDs.
    let mut decl_qualified: HashMap<String, String> = HashMap::new();
    let mut decl_symbol_ids: HashMap<String, String> = HashMap::new();
    for id in &item_ids {
        let Some(item) = index_map.get(*id).and_then(Value::as_object) else {
            continue;
        };
        let Some(inner) = item.get("inner").and_then(Value::as_object) else {
            continue;
        };
        if inner.contains_key("impl") {
            continue;
        }
        let Some((kind_key, _)) = inner.iter().next() else {
            continue;
        };
        let Some((_, suffix)) = map_rustdoc_kind(kind_key) else {
            continue;
        };
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if name.is_empty() {
            continue;
        }
        let qualified = item_paths
            .get(*id)
            .cloned()
            .unwrap_or_else(|| format!("{package}::{name}"));
        let descriptor = format!("{}{suffix}", qualified.replace("::", "/"));
        let sym_id =
            format_synthetic_symbol_id("rustdoc", "cargo", &package, &version, &descriptor);
        decl_qualified.insert((*id).clone(), qualified);
        decl_symbol_ids.insert((*id).clone(), sym_id);
    }

    // Pass 3: Map `impl.items` AND public `trait.items` to their owning type/trait.
    let mut member_owners: HashMap<String, MemberOwner> = HashMap::new();
    for id in &item_ids {
        let Some(item) = index_map.get(*id).and_then(Value::as_object) else {
            continue;
        };
        let Some(inner) = item.get("inner").and_then(Value::as_object) else {
            continue;
        };
        if let Some(impl_obj) = inner.get("impl").and_then(Value::as_object) {
            let Some((owner_qual, owner_sym_id)) = resolve_impl_for_target(
                impl_obj.get("for"),
                &decl_qualified,
                &decl_symbol_ids,
                &item_paths,
                &package,
                &version,
            ) else {
                continue;
            };
            let trait_qual = impl_obj.get("trait").and_then(|t| {
                resolve_impl_trait_target(t, &decl_qualified, &decl_symbol_ids, &item_paths)
                    .map(|(q, _)| q)
            });
            let inherits_pub = trait_qual.is_some();
            if let Some(children) = impl_obj.get("items").and_then(Value::as_array) {
                for child in children {
                    if let Some(child_id) = id_to_string(Some(child)) {
                        member_owners.insert(
                            child_id,
                            MemberOwner {
                                owner_qualified: owner_qual.clone(),
                                owner_symbol_id: owner_sym_id.clone(),
                                trait_qualified: trait_qual.clone(),
                                inherits_public_visibility: inherits_pub,
                            },
                        );
                    }
                }
            }
        } else if let Some(trait_obj) = inner.get("trait").and_then(Value::as_object) {
            let trait_is_pub = item
                .get("visibility")
                .and_then(Value::as_str)
                .is_none_or(|v| v == "public");
            if let (Some(trait_qual), Some(trait_sym_id)) =
                (decl_qualified.get(*id), decl_symbol_ids.get(*id))
            {
                if let Some(children) = trait_obj.get("items").and_then(Value::as_array) {
                    for child in children {
                        if let Some(child_id) = id_to_string(Some(child)) {
                            member_owners.insert(
                                child_id,
                                MemberOwner {
                                    owner_qualified: trait_qual.clone(),
                                    owner_symbol_id: trait_sym_id.clone(),
                                    trait_qualified: None,
                                    inherits_public_visibility: trait_is_pub,
                                },
                            );
                        }
                    }
                }
            }
        }
    }

    let mut batch = ExtractedRecordBatch::new("order-up-rustdoc-json", format_version);
    let mut seen_files: BTreeSet<String> = BTreeSet::new();

    // Pass 4: Emit symbols and `Implements` edges using consistent IDs.
    for id in item_ids {
        let Some(item) = index_map.get(id).and_then(Value::as_object) else {
            continue;
        };
        let Some(inner) = item.get("inner").and_then(Value::as_object) else {
            continue;
        };

        if let Some(impl_obj) = inner.get("impl").and_then(Value::as_object) {
            if let (Some((_, from_sym)), Some((_, to_sym))) = (
                resolve_impl_for_target(
                    impl_obj.get("for"),
                    &decl_qualified,
                    &decl_symbol_ids,
                    &item_paths,
                    &package,
                    &version,
                ),
                impl_obj.get("trait").and_then(|t| {
                    resolve_impl_trait_target(t, &decl_qualified, &decl_symbol_ids, &item_paths)
                }),
            ) {
                let rel_path = extract_span_file(item);
                if let Some(ref f) = rel_path {
                    if seen_files.insert(f.clone()) {
                        batch.push_file(ExtractedFile {
                            rel_path: f.clone(),
                            language: "rust".to_owned(),
                        })?;
                    }
                }
                batch.push_edge(ExtractedEdge {
                    from_symbol: Some(from_sym),
                    to_symbol: to_sym,
                    kind: EdgeKind::Implements,
                    rel_path,
                    line: extract_span_line(item),
                    col: extract_span_col(item),
                })?;
            }
            continue;
        }

        // Skip non-public items when visibility is explicitly restricted
        // (methods declared in a public `trait` or trait `impl` have `visibility: "default"`
        // in rustdoc JSON and inherit visibility from their declaring trait).
        let owner = member_owners.get(id);
        let inherits_pub = owner.is_some_and(|o| o.inherits_public_visibility);
        if let Some(vis) = item.get("visibility") {
            let vis_str = vis.as_str().unwrap_or("");
            let is_pub = vis_str == "public" || (inherits_pub && vis_str == "default");
            if !is_pub {
                continue;
            }
        }

        let Some((kind_key, kind_body)) = inner.iter().next() else {
            continue;
        };
        let Some((base_kind, suffix)) = map_rustdoc_kind(kind_key) else {
            continue;
        };

        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if name.is_empty() {
            continue;
        }

        let (canonical_kind, qualified, enclosing_symbol) = if let Some(owner_info) = owner {
            let kind = if base_kind == "function" {
                "method"
            } else {
                base_kind
            };
            let qual = match &owner_info.trait_qualified {
                Some(tr) => format!("{}::{}::{name}", owner_info.owner_qualified, tr),
                None => format!("{}::{name}", owner_info.owner_qualified),
            };
            (kind, qual, owner_info.owner_symbol_id.clone())
        } else {
            let qual = decl_qualified
                .get(id)
                .cloned()
                .unwrap_or_else(|| format!("{package}::{name}"));
            (base_kind, qual, String::new())
        };

        let symbol_id = if owner.is_none() {
            decl_symbol_ids.get(id).cloned().unwrap_or_else(|| {
                let descriptor = format!("{}{suffix}", qualified.replace("::", "/"));
                format_synthetic_symbol_id("rustdoc", "cargo", &package, &version, &descriptor)
            })
        } else {
            let descriptor = format!("{}{suffix}", qualified.replace("::", "/"));
            format_synthetic_symbol_id("rustdoc", "cargo", &package, &version, &descriptor)
        };

        let signature = render_rustdoc_signature(canonical_kind, &qualified, kind_body);
        let docs = item
            .get("docs")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();

        let rel_path = extract_span_file(item);
        if let Some(ref f) = rel_path {
            if seen_files.insert(f.clone()) {
                batch.push_file(ExtractedFile {
                    rel_path: f.clone(),
                    language: "rust".to_owned(),
                })?;
            }
        }

        batch.push_symbol(ExtractedSymbol {
            symbol: symbol_id,
            scope,
            package: package.clone(),
            version: version.clone(),
            name: name.to_owned(),
            kind: canonical_kind.to_owned(),
            signature,
            docs,
            enclosing_symbol,
            rel_path,
            line: extract_span_line(item),
            col: extract_span_col(item),
        })?;
    }

    Ok(batch)
}

fn resolve_impl_for_target(
    val: Option<&Value>,
    decl_qualified: &HashMap<String, String>,
    decl_symbol_ids: &HashMap<String, String>,
    item_paths: &HashMap<String, String>,
    package: &str,
    version: &str,
) -> Option<(String, String)> {
    let val = val?;
    if let Some(rp) = val.get("resolved_path").and_then(Value::as_object) {
        if let Some(target_id) = id_to_string(rp.get("id")) {
            if let (Some(q), Some(sym)) = (
                decl_qualified.get(&target_id),
                decl_symbol_ids.get(&target_id),
            ) {
                return Some((q.clone(), sym.clone()));
            }
            if let Some(q) = item_paths.get(&target_id) {
                let sym = format_synthetic_symbol_id(
                    "rustdoc",
                    "cargo",
                    package,
                    version,
                    &format!("{}#", q.replace("::", "/")),
                );
                return Some((q.clone(), sym));
            }
        }
        let raw_path = rp
            .get("path")
            .or_else(|| rp.get("name"))
            .and_then(Value::as_str)?;
        let qualified = if raw_path.contains("::") {
            raw_path.to_owned()
        } else {
            format!("{package}::{raw_path}")
        };
        let sym = format_synthetic_symbol_id(
            "rustdoc",
            "cargo",
            package,
            version,
            &format!("{}#", qualified.replace("::", "/")),
        );
        return Some((qualified, sym));
    }
    if let Some(prim) = val.get("primitive").and_then(Value::as_str) {
        let sym = format_synthetic_symbol_id("rustdoc", "cargo", ".", ".", &format!("{prim}#"));
        return Some((prim.to_owned(), sym));
    }
    None
}

fn resolve_impl_trait_target(
    val: &Value,
    decl_qualified: &HashMap<String, String>,
    decl_symbol_ids: &HashMap<String, String>,
    item_paths: &HashMap<String, String>,
) -> Option<(String, String)> {
    if let Some(target_id) = id_to_string(val.get("id")) {
        if let (Some(q), Some(sym)) = (
            decl_qualified.get(&target_id),
            decl_symbol_ids.get(&target_id),
        ) {
            return Some((q.clone(), sym.clone()));
        }
        if let Some(q) = item_paths.get(&target_id) {
            let sym = format_synthetic_symbol_id(
                "rustdoc",
                "cargo",
                ".",
                ".",
                &format!("{}#", q.replace("::", "/")),
            );
            return Some((q.clone(), sym));
        }
    }
    let path = val
        .get("path")
        .or_else(|| val.get("name"))
        .and_then(Value::as_str)?;
    let sym = format_synthetic_symbol_id(
        "rustdoc",
        "cargo",
        ".",
        ".",
        &format!("{}#", path.replace("::", "/")),
    );
    Some((path.to_owned(), sym))
}

fn id_to_string(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn map_rustdoc_kind(kind_key: &str) -> Option<(&'static str, &'static str)> {
    match kind_key {
        "module" => Some(("module", "/")),
        "struct" => Some(("struct", "#")),
        "enum" => Some(("enum", "#")),
        "union" => Some(("union", "#")),
        "trait" => Some(("trait", "#")),
        "trait_alias" => Some(("trait", "#")),
        "type_alias" => Some(("type_alias", "#")),
        "function" => Some(("function", "().")),
        "constant" => Some(("constant", ".")),
        "static" => Some(("static_variable", ".")),
        "macro" | "proc_macro" => Some(("macro", "!")),
        "variant" => Some(("enum_member", ".")),
        "struct_field" => Some(("field", ".")),
        "assoc_type" => Some(("associated_type", "#")),
        "assoc_const" => Some(("constant", ".")),
        _ => None,
    }
}

fn render_rustdoc_signature(kind: &str, qualified: &str, body: &Value) -> String {
    match kind {
        "function" | "method" => {
            let sig = body.get("sig").or_else(|| body.get("decl"));
            let inputs: Vec<String> = sig
                .and_then(|s| s.get("inputs"))
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|pair| {
                            let pair = pair.as_array()?;
                            let arg_name = pair.first()?.as_str()?;
                            let arg_ty = render_rustdoc_type(pair.get(1)?);
                            Some(format!("{arg_name}: {arg_ty}"))
                        })
                        .collect()
                })
                .unwrap_or_default();
            let output = sig
                .and_then(|s| s.get("output"))
                .filter(|v| !v.is_null())
                .map(render_rustdoc_type);
            let is_async = body
                .get("header")
                .and_then(|h| h.get("is_async"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let async_kw = if is_async { "async " } else { "" };
            match output {
                Some(ret) => format!(
                    "pub {async_kw}fn {qualified}({}) -> {ret}",
                    inputs.join(", ")
                ),
                None => format!("pub {async_kw}fn {qualified}({})", inputs.join(", ")),
            }
        }
        "struct" => format!("pub struct {qualified}"),
        "enum" => format!("pub enum {qualified}"),
        "union" => format!("pub union {qualified}"),
        "trait" => format!("pub trait {qualified}"),
        "type_alias" => {
            if let Some(ty) = body.get("type").map(render_rustdoc_type) {
                format!("pub type {qualified} = {ty}")
            } else {
                format!("pub type {qualified}")
            }
        }
        "constant" => {
            if let Some(ty) = body.get("type").map(render_rustdoc_type) {
                format!("pub const {qualified}: {ty}")
            } else {
                format!("pub const {qualified}")
            }
        }
        "static_variable" => {
            if let Some(ty) = body.get("type").map(render_rustdoc_type) {
                format!("pub static {qualified}: {ty}")
            } else {
                format!("pub static {qualified}")
            }
        }
        "macro" => format!("macro_rules! {qualified}"),
        "module" => format!("pub mod {qualified}"),
        _ => format!("{kind} {qualified}"),
    }
}

fn render_rustdoc_type(val: &Value) -> String {
    let rendered = render_rustdoc_type_inner(val, 0);
    if rendered.len() > MAX_RUSTDOC_TYPE_LEN {
        let mut out: String = rendered.chars().take(128).collect();
        out.push_str("...");
        out
    } else {
        rendered
    }
}

fn render_rustdoc_type_inner(val: &Value, depth: usize) -> String {
    if depth >= MAX_RUSTDOC_TYPE_DEPTH {
        return "_".to_owned();
    }
    if let Some(prim) = val.get("primitive").and_then(Value::as_str) {
        return prim.to_owned();
    }
    if let Some(generic) = val.get("generic").and_then(Value::as_str) {
        return generic.to_owned();
    }
    if let Some(rp) = val.get("resolved_path").and_then(Value::as_object) {
        let name = rp
            .get("path")
            .or_else(|| rp.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("_");
        return name.to_owned();
    }
    if let Some(br) = val.get("borrowed_ref").and_then(Value::as_object) {
        let mut_kw = if br
            .get("is_mutable")
            .or_else(|| br.get("mutable"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            "mut "
        } else {
            ""
        };
        let inner = br
            .get("type")
            .map(|t| render_rustdoc_type_inner(t, depth + 1))
            .unwrap_or_else(|| "_".to_owned());
        return format!("&{mut_kw}{inner}");
    }
    if let Some(slice) = val.get("slice") {
        return format!("[{}]", render_rustdoc_type_inner(slice, depth + 1));
    }
    if let Some(tuple) = val.get("tuple").and_then(Value::as_array) {
        let parts: Vec<String> = tuple
            .iter()
            .take(16)
            .map(|t| render_rustdoc_type_inner(t, depth + 1))
            .collect();
        return format!("({})", parts.join(", "));
    }
    "_".to_owned()
}

fn extract_span_file(item: &serde_json::Map<String, Value>) -> Option<String> {
    item.get("span")
        .and_then(|s| s.get("filename"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn extract_span_line(item: &serde_json::Map<String, Value>) -> Option<u32> {
    item.get("span")
        .and_then(|s| s.get("begin"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
}

fn extract_span_col(item: &serde_json::Map<String, Value>) -> Option<u32> {
    item.get("span")
        .and_then(|s| s.get("begin"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.get(1))
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ScopeFilter, SymbolLookup};
    use crate::store::{BuildMetadata, CodeIntelStore, IndexBuilder, NoopFreshnessChecker};
    use serde_json::json;

    #[test]
    fn extracts_public_items_signatures_and_trait_impls_from_rustdoc_json() {
        let fixture = json!({
            "format_version": 42,
            "root": 0,
            "crate_version": "0.9.1",
            "index": {
                "0": { "name": "sqlx", "visibility": "public", "inner": { "module": {} } },
                "1": {
                    "name": "connect",
                    "visibility": "public",
                    "docs": "Open a database connection.",
                    "span": { "filename": "src/lib.rs", "begin": [12, 0] },
                    "inner": {
                        "function": {
                            "header": { "is_async": true },
                            "sig": {
                                "inputs": [["url", { "borrowed_ref": { "is_mutable": false, "type": { "primitive": "str" } } }]],
                                "output": { "resolved_path": { "path": "Result" } }
                            }
                        }
                    }
                },
                "2": {
                    "name": "secret_helper",
                    "visibility": "default",
                    "inner": { "function": {} }
                },
                "3": {
                    "inner": {
                        "impl": {
                            "trait": { "path": "core::fmt::Debug" },
                            "for": { "resolved_path": { "path": "Pool" } }
                        }
                    }
                }
            },
            "paths": {
                "1": { "path": ["sqlx", "connect"] }
            }
        });

        let batch =
            extract_rustdoc_json(fixture.to_string().as_bytes(), IndexScope::Dep, None, None)
                .unwrap();
        // Private `secret_helper` excluded; root module + public `connect` included.
        assert_eq!(batch.symbols.len(), 2);
        let connect = batch.symbols.iter().find(|s| s.name == "connect").unwrap();
        assert_eq!(connect.package, "sqlx");
        assert_eq!(connect.version, "0.9.1");
        assert_eq!(
            connect.signature,
            "pub async fn sqlx::connect(url: &str) -> Result"
        );
        assert_eq!(connect.docs, "Open a database connection.");
        assert_eq!(connect.line, Some(12));

        assert_eq!(batch.edges.len(), 1);
        assert_eq!(batch.edges[0].kind, EdgeKind::Implements);
        assert!(batch.edges[0].to_symbol.contains("core/fmt/Debug#"));
    }

    #[tokio::test]
    async fn rustdoc_methods_stay_distinct_per_owner_and_local_trait_impl_edge_matches_declarations(
    ) {
        let fixture = json!({
            "format_version": 42,
            "root": 0,
            "crate_version": "0.4.0",
            "index": {
                "0": { "name": "engine", "visibility": "public", "inner": { "module": {} } },
                "10": { "name": "Alpha", "visibility": "public", "inner": { "struct": {} } },
                "11": { "name": "Beta", "visibility": "public", "inner": { "struct": {} } },
                "12": { "name": "Runner", "visibility": "public", "inner": { "trait": {} } },
                "20": {
                    "inner": {
                        "impl": {
                            "for": { "resolved_path": { "id": 10, "path": "Alpha" } },
                            "items": [30]
                        }
                    }
                },
                "21": {
                    "inner": {
                        "impl": {
                            "for": { "resolved_path": { "id": 11, "path": "Beta" } },
                            "items": [31]
                        }
                    }
                },
                "22": {
                    "inner": {
                        "impl": {
                            "trait": { "id": 12, "path": "Runner" },
                            "for": { "resolved_path": { "id": 10, "path": "Alpha" } },
                            "items": [32]
                        }
                    }
                },
                "30": {
                    "name": "new",
                    "visibility": "public",
                    "inner": { "function": { "sig": { "inputs": [], "output": { "resolved_path": { "path": "Alpha" } } } } }
                },
                "31": {
                    "name": "new",
                    "visibility": "public",
                    "inner": { "function": { "sig": { "inputs": [], "output": { "resolved_path": { "path": "Beta" } } } } }
                },
                "32": {
                    "name": "run",
                    "visibility": "default",
                    "inner": { "function": { "sig": { "inputs": [], "output": null } } }
                }
            },
            "paths": {
                "10": { "path": ["engine", "alpha", "Alpha"] },
                "11": { "path": ["engine", "beta", "Beta"] },
                "12": { "path": ["engine", "Runner"] }
            }
        });

        let batch =
            extract_rustdoc_json(fixture.to_string().as_bytes(), IndexScope::Dep, None, None)
                .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("rustdoc.sqlite");
        IndexBuilder::create_for(
            &db,
            BuildMetadata {
                scope: IndexScope::Dep,
                git_sha: String::new(),
                lockfile_sha: String::new(),
                repo_root: None,
            },
        )
        .await
        .unwrap()
        .ingest_records(&batch)
        .await
        .unwrap()
        .finalize(&db)
        .await
        .unwrap();

        let store = CodeIntelStore::open(&db, None, Box::new(NoopFreshnessChecker))
            .await
            .unwrap();

        // Both `Alpha::new` and `Beta::new` must exist as distinct methods (no collapse!).
        let methods = store
            .search_symbols("new", ScopeFilter::Dep, Some("engine"), 10, 0)
            .await
            .unwrap();
        assert_eq!(methods.items.len(), 2);
        assert!(methods
            .items
            .iter()
            .any(|s| s.symbol.contains("engine/alpha/Alpha/new().") && s.kind == "method"));
        assert!(methods
            .items
            .iter()
            .any(|s| s.symbol.contains("engine/beta/Beta/new().") && s.kind == "method"));

        // Local trait `Runner` and struct `Alpha` symbol IDs must match the `Implements` edge.
        let SymbolLookup::Found(runner) = store.get_symbol("Runner").await.unwrap() else {
            panic!("expected Runner symbol");
        };
        let SymbolLookup::Found(alpha) = store.get_symbol("Alpha").await.unwrap() else {
            panic!("expected Alpha symbol");
        };
        let impls = store
            .find_edges(&runner.symbol, EdgeKind::Implements, 10, 0)
            .await
            .unwrap();
        assert_eq!(impls.items.len(), 1);
        assert_eq!(
            impls.items[0].from_symbol.as_deref(),
            Some(alpha.symbol.as_str())
        );
    }

    #[tokio::test]
    async fn rustdoc_public_trait_declares_required_methods_without_any_implementing_type() {
        let fixture = json!({
            "format_version": 42,
            "root": 0,
            "crate_version": "0.5.0",
            "index": {
                "0": { "name": "ports", "visibility": "public", "inner": { "module": {} } },
                "10": {
                    "name": "Clock",
                    "visibility": "public",
                    "inner": { "trait": { "items": [11] } }
                },
                "11": {
                    "name": "now_ms",
                    "visibility": "default",
                    "docs": "Return current unix timestamp in milliseconds.",
                    "inner": { "function": { "sig": { "inputs": [], "output": { "primitive": "u64" } } } }
                },
                "20": {
                    "name": "InternalTrait",
                    "visibility": "default",
                    "inner": { "trait": { "items": [21] } }
                },
                "21": {
                    "name": "secret_method",
                    "visibility": "default",
                    "inner": { "function": { "sig": { "inputs": [], "output": null } } }
                }
            },
            "paths": {
                "10": { "path": ["ports", "Clock"] }
            }
        });

        let batch =
            extract_rustdoc_json(fixture.to_string().as_bytes(), IndexScope::Dep, None, None)
                .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("trait_methods.sqlite");
        IndexBuilder::create_for(
            &db,
            BuildMetadata {
                scope: IndexScope::Dep,
                git_sha: String::new(),
                lockfile_sha: String::new(),
                repo_root: None,
            },
        )
        .await
        .unwrap()
        .ingest_records(&batch)
        .await
        .unwrap()
        .finalize(&db)
        .await
        .unwrap();

        let store = CodeIntelStore::open(&db, None, Box::new(NoopFreshnessChecker))
            .await
            .unwrap();
        let expected_id = "rustdoc cargo ports 0.5.0 ports/Clock/now_ms().";
        let SymbolLookup::Found(method) = store.get_symbol(expected_id).await.unwrap() else {
            panic!("expected trait method {expected_id}");
        };
        assert_eq!(method.kind, "method");
        assert_eq!(method.name, "now_ms");
        assert!(method.signature.contains("ports::Clock::now_ms() -> u64"));
        assert_eq!(
            method.enclosing_symbol.as_deref(),
            Some("rustdoc cargo ports 0.5.0 ports/Clock#")
        );

        // Private trait method must remain excluded.
        let secret = store
            .search_symbols("secret_method", ScopeFilter::Dep, None, 10, 0)
            .await
            .unwrap();
        assert!(secret.items.is_empty());
    }
}
