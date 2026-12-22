//! Python Layer 1 locked-dependency extractor from `griffe dump` JSON (`voltage-api`).
//!
//! Consumes JSON emitted by `griffe dump <pkg>` inside a project's `.venv`,
//! capturing modules, classes, functions/methods, typed signatures, docstrings,
//! and base-class inheritance edges (including runtime-inspected dynamic APIs).

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::extractors::{
    format_synthetic_symbol_id, ExtractedEdge, ExtractedFile, ExtractedRecordBatch, ExtractedSymbol,
};
use crate::model::{EdgeKind, IndexScope};

const MAX_GRIFFE_DEPTH: usize = 32;

/// Extract Python symbols, signatures, docstrings, and base-class edges from `griffe dump` JSON.
pub fn extract_griffe_json(
    json_bytes: &[u8],
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
) -> Result<ExtractedRecordBatch> {
    let root: Value = serde_json::from_slice(json_bytes).context("parse griffe JSON")?;
    let Some(obj) = root.as_object() else {
        bail!("griffe JSON root must be an object");
    };

    let mut batch = ExtractedRecordBatch::new("order-up-griffe-json", "griffe-v1");
    let mut seen_files = std::collections::BTreeSet::new();
    let version = version_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(".");

    // `griffe dump pkg` outputs a single module object with `kind: "module"`,
    // while `griffe dump pkg1 pkg2` outputs a map `{ "pkg1": {...}, "pkg2": {...} }`.
    if obj.get("kind").and_then(Value::as_str).is_some() {
        let pkg = package_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| obj.get("name").and_then(Value::as_str))
            .unwrap_or("python");
        walk_griffe_node(
            &root,
            pkg,
            version,
            "",
            "",
            scope,
            0,
            &mut seen_files,
            &mut batch,
        )?;
    } else {
        let mut keys: Vec<&String> = obj.keys().collect();
        keys.sort();
        for key in keys {
            let pkg = package_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(key.as_str());
            if let Some(node) = obj.get(key) {
                walk_griffe_node(
                    node,
                    pkg,
                    version,
                    "",
                    "",
                    scope,
                    0,
                    &mut seen_files,
                    &mut batch,
                )?;
            }
        }
    }

    Ok(batch)
}

#[allow(clippy::too_many_arguments)]
fn walk_griffe_node(
    node: &Value,
    package: &str,
    version: &str,
    parent_path: &str,
    enclosing_symbol: &str,
    scope: IndexScope,
    depth: usize,
    seen_files: &mut std::collections::BTreeSet<String>,
    batch: &mut ExtractedRecordBatch,
) -> Result<()> {
    if depth > MAX_GRIFFE_DEPTH {
        return Ok(());
    }
    let Some(obj) = node.as_object() else {
        return Ok(());
    };
    let name = obj.get("name").and_then(Value::as_str).unwrap_or("").trim();
    if name.is_empty() {
        return Ok(());
    }
    // Skip private underscore internals except dunder constructors (`__init__`).
    if name.starts_with('_') && name != "__init__" {
        return Ok(());
    }

    let raw_kind = obj.get("kind").and_then(Value::as_str).unwrap_or("symbol");
    let (canonical_kind, suffix) = match raw_kind {
        "module" => ("module", "/"),
        "class" => ("class", "#"),
        "function" => {
            if !enclosing_symbol.is_empty() && enclosing_symbol.ends_with('#') {
                ("method", "().")
            } else {
                ("function", "().")
            }
        }
        "attribute" => ("property", "."),
        "alias" => ("type_alias", "."),
        _ => ("symbol", "."),
    };

    let qualified = if parent_path.is_empty() {
        name.to_owned()
    } else {
        format!("{parent_path}.{name}")
    };
    let descriptor = format!("{}{suffix}", qualified.replace('.', "/"));
    let sym_id = format_synthetic_symbol_id("griffe", "pypi", package, version, &descriptor);

    let signature = render_griffe_signature(raw_kind, &qualified, obj);
    let docs = obj
        .get("docstring")
        .and_then(|d| d.get("value"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();

    let rel_path = obj
        .get("relative_filepath")
        .or_else(|| obj.get("filepath"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(ref f) = rel_path {
        if seen_files.insert(f.clone()) {
            batch.push_file(ExtractedFile {
                rel_path: f.clone(),
                language: "python".to_owned(),
            })?;
        }
    }
    let line = obj
        .get("lineno")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());

    batch.push_symbol(ExtractedSymbol {
        symbol: sym_id.clone(),
        scope,
        package: package.to_owned(),
        version: version.to_owned(),
        name: name.to_owned(),
        kind: canonical_kind.to_owned(),
        signature,
        docs,
        enclosing_symbol: enclosing_symbol.to_owned(),
        rel_path: rel_path.clone(),
        line,
        col: line.map(|_| 1),
    })?;

    // Emit inheritance edges for Python class `bases`.
    if raw_kind == "class" {
        if let Some(bases) = obj.get("bases").and_then(Value::as_array) {
            for base in bases {
                if let Some(base_name) = render_griffe_expr(base) {
                    let to_sym = format_synthetic_symbol_id(
                        "griffe",
                        "pypi",
                        ".",
                        ".",
                        &format!("{}#", base_name.replace('.', "/")),
                    );
                    batch.push_edge(ExtractedEdge {
                        from_symbol: Some(sym_id.clone()),
                        to_symbol: to_sym,
                        kind: EdgeKind::Implements,
                        rel_path: rel_path.clone(),
                        line,
                        col: line.map(|_| 1),
                    })?;
                }
            }
        }
    }

    // Recurse into child members in deterministic order.
    if let Some(members) = obj.get("members").and_then(Value::as_object) {
        let mut keys: Vec<&String> = members.keys().collect();
        keys.sort();
        for key in keys {
            if let Some(child) = members.get(key) {
                walk_griffe_node(
                    child,
                    package,
                    version,
                    &qualified,
                    &sym_id,
                    scope,
                    depth + 1,
                    seen_files,
                    batch,
                )?;
            }
        }
    }
    Ok(())
}

fn render_griffe_signature(
    kind: &str,
    qualified: &str,
    obj: &serde_json::Map<String, Value>,
) -> String {
    match kind {
        "function" => {
            let params: Vec<String> = obj
                .get("parameters")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|p| {
                            let pname = p.get("name")?.as_str()?;
                            let ann = p.get("annotation").and_then(render_griffe_expr);
                            let default = p.get("default").and_then(render_griffe_expr);
                            let mut s = pname.to_owned();
                            if let Some(a) = ann {
                                s.push_str(": ");
                                s.push_str(&a);
                            }
                            if let Some(d) = default {
                                s.push_str(" = ");
                                s.push_str(&d);
                            }
                            Some(s)
                        })
                        .collect()
                })
                .unwrap_or_default();
            let ret = obj.get("returns").and_then(render_griffe_expr);
            let is_async = obj
                .get("labels")
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("async")));
            let async_kw = if is_async { "async " } else { "" };
            match ret {
                Some(r) => format!("{async_kw}def {qualified}({}) -> {r}", params.join(", ")),
                None => format!("{async_kw}def {qualified}({})", params.join(", ")),
            }
        }
        "class" => {
            let bases: Vec<String> = obj
                .get("bases")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(render_griffe_expr).collect())
                .unwrap_or_default();
            if bases.is_empty() {
                format!("class {qualified}")
            } else {
                format!("class {qualified}({})", bases.join(", "))
            }
        }
        "attribute" => {
            if let Some(ann) = obj.get("annotation").and_then(render_griffe_expr) {
                format!("{qualified}: {ann}")
            } else {
                qualified.to_owned()
            }
        }
        "module" => format!("module {qualified}"),
        _ => format!("{kind} {qualified}"),
    }
}

const MAX_GRIFFE_EXPR_DEPTH: usize = 16;

fn render_griffe_expr(val: &Value) -> Option<String> {
    render_griffe_expr_inner(val, 0)
}

fn render_griffe_expr_inner(val: &Value, depth: usize) -> Option<String> {
    if depth >= MAX_GRIFFE_EXPR_DEPTH {
        return None;
    }
    match val {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        Value::Object(map) => {
            if let Some(canonical) = map
                .get("canonical")
                .or_else(|| map.get("name"))
                .and_then(Value::as_str)
            {
                if !canonical.trim().is_empty() {
                    return Some(canonical.trim().to_owned());
                }
            }
            if let Some(parts) = map.get("parts").and_then(Value::as_array) {
                let text: String = parts
                    .iter()
                    .take(32)
                    .filter_map(|p| render_griffe_expr_inner(p, depth + 1))
                    .collect::<Vec<_>>()
                    .join("");
                if !text.is_empty() {
                    return Some(text);
                }
            }
            None
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extracts_python_classes_methods_signatures_and_bases_from_griffe_json() {
        let dump = json!({
            "kind": "module",
            "name": "fastapi",
            "relative_filepath": "fastapi/__init__.py",
            "lineno": 1,
            "members": {
                "FastAPI": {
                    "kind": "class",
                    "name": "FastAPI",
                    "lineno": 40,
                    "docstring": { "value": "Main FastAPI application class." },
                    "bases": [{ "canonical": "starlette.applications.Starlette" }],
                    "members": {
                        "get": {
                            "kind": "function",
                            "name": "get",
                            "lineno": 100,
                            "labels": ["async"],
                            "parameters": [
                                { "name": "self" },
                                { "name": "path", "annotation": "str" }
                            ],
                            "returns": "Callable"
                        },
                        "_internal": {
                            "kind": "function",
                            "name": "_internal",
                            "lineno": 200
                        }
                    }
                }
            }
        });

        let batch = extract_griffe_json(
            dump.to_string().as_bytes(),
            IndexScope::Dep,
            None,
            Some("0.115.0"),
        )
        .unwrap();
        // Module + FastAPI + get (private `_internal` skipped).
        assert_eq!(batch.symbols.len(), 3);
        let get_fn = batch.symbols.iter().find(|s| s.name == "get").unwrap();
        assert_eq!(get_fn.kind, "method");
        assert_eq!(
            get_fn.signature,
            "async def fastapi.FastAPI.get(self, path: str) -> Callable"
        );
        assert_eq!(batch.edges.len(), 1);
        assert!(batch.edges[0]
            .to_symbol
            .contains("starlette/applications/Starlette#"));
    }
}
