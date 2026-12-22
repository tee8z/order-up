//! Cross-repo contract extractors (`IndexScope::Contract`) for OpenAPI 3.x / JSON Schema and Protobuf (`.proto`).
//!
//! Uses one document-qualified RFC 6901 JSON Pointer identity function for both
//! declarations and `$ref` edges (preserving empty pointer tokens and distinguishing
//! `#/a~1b` from `#/a/b`), and enforces lexical scope + nesting depth + byte budgets
//! for Protobuf schemas.

use std::collections::BTreeSet;

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::extractors::{
    format_synthetic_symbol_id, ExtractedEdge, ExtractedFile, ExtractedRecordBatch,
    ExtractedSymbol, DEFAULT_MAX_BATCH_BYTES,
};
use crate::model::{EdgeKind, IndexScope};

const HTTP_METHODS: &[&str] = &[
    "get", "post", "put", "patch", "delete", "head", "options", "trace",
];
const MAX_PROTO_NESTING_DEPTH: usize = 32;

/// Extract endpoints, request/response schemas, standalone root JSON schemas, and
/// component/JSON-Schema definitions from an OpenAPI 3.x or JSON Schema document.
pub fn extract_openapi_or_schema(
    json_bytes: &[u8],
    rel_path: &str,
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
) -> Result<ExtractedRecordBatch> {
    let root: Value = serde_json::from_slice(json_bytes).context("parse OpenAPI/JSON Schema")?;
    let Some(obj) = root.as_object() else {
        bail!("OpenAPI/JSON Schema root must be an object");
    };

    let info = obj.get("info").and_then(Value::as_object);
    let inferred_pkg = info
        .and_then(|i| i.get("title"))
        .and_then(Value::as_str)
        .or_else(|| obj.get("title").and_then(Value::as_str))
        .unwrap_or("api-contract");
    let package = package_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(inferred_pkg)
        .to_owned();
    let version = version_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| info.and_then(|i| i.get("version")).and_then(Value::as_str))
        .unwrap_or(".")
        .to_owned();

    let spec_version = obj
        .get("openapi")
        .or_else(|| obj.get("$schema"))
        .and_then(Value::as_str)
        .unwrap_or("json-schema")
        .to_owned();

    let doc_segments = normalize_source_doc_segments(rel_path);
    let mut batch = ExtractedRecordBatch::new("order-up-openapi", spec_version);
    if !rel_path.is_empty() {
        batch.push_file(ExtractedFile {
            rel_path: rel_path.to_owned(),
            language: "json".to_owned(),
        })?;
    }

    // 1. OpenAPI paths/operations.
    let has_paths = obj.get("paths").and_then(Value::as_object).is_some();
    if let Some(paths) = obj.get("paths").and_then(Value::as_object) {
        let mut routes: Vec<&String> = paths.keys().collect();
        routes.sort();
        for route in routes {
            let Some(methods) = paths.get(route).and_then(Value::as_object) else {
                continue;
            };
            for &method in HTTP_METHODS {
                let Some(op) = methods.get(method).and_then(Value::as_object) else {
                    continue;
                };
                let method_upper = method.to_ascii_uppercase();
                let op_id = op
                    .get("operationId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("{method_upper} {route}"));
                let op_tokens = vec!["paths".to_owned(), route.clone(), method.to_owned()];
                let sym_id = json_pointer_symbol_id(
                    &doc_segments,
                    None,
                    &package,
                    &version,
                    &op_tokens,
                    "().",
                );
                let mut refs = BTreeSet::new();
                collect_json_refs(methods.get(method).unwrap_or(&Value::Null), &mut refs, 0);

                let params_summary = summarize_openapi_params(op);
                let responses_summary = summarize_openapi_responses(op);
                let signature =
                    format!("{method_upper} {route} ({params_summary}) -> {responses_summary}");
                let docs = [
                    op.get("summary").and_then(Value::as_str).unwrap_or(""),
                    op.get("description").and_then(Value::as_str).unwrap_or(""),
                ]
                .into_iter()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join("\n\n");

                batch.push_symbol(ExtractedSymbol {
                    symbol: sym_id.clone(),
                    scope,
                    package: package.clone(),
                    version: version.clone(),
                    name: op_id,
                    kind: "contract".to_owned(),
                    signature,
                    docs,
                    enclosing_symbol: String::new(),
                    rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
                    line: None,
                    col: None,
                })?;

                for r in refs {
                    let to_sym = resolve_json_ref_symbol(&r, &doc_segments, &package, &version);
                    batch.push_edge(ExtractedEdge {
                        from_symbol: Some(sym_id.clone()),
                        to_symbol: to_sym,
                        kind: EdgeKind::Reference,
                        rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
                        line: None,
                        col: None,
                    })?;
                }
            }
        }
    }

    // 2. OpenAPI `components.schemas` + JSON Schema `$defs` / `definitions` at exact JSON Pointer paths.
    let schema_containers = [
        (
            ["components", "schemas"].as_slice(),
            obj.get("components")
                .and_then(|c| c.get("schemas"))
                .and_then(Value::as_object),
        ),
        (
            ["$defs"].as_slice(),
            obj.get("$defs").and_then(Value::as_object),
        ),
        (
            ["definitions"].as_slice(),
            obj.get("definitions").and_then(Value::as_object),
        ),
    ];
    for (prefix, map_opt) in schema_containers {
        let Some(map) = map_opt else { continue };
        let mut names: Vec<&String> = map.keys().collect();
        names.sort();
        for name in names {
            let Some(schema) = map.get(name) else {
                continue;
            };
            let mut pointer_tokens: Vec<String> = prefix.iter().map(|s| (*s).to_owned()).collect();
            pointer_tokens.push(name.clone());
            emit_json_schema_symbol(
                name,
                schema,
                &doc_segments,
                &pointer_tokens,
                rel_path,
                scope,
                &package,
                &version,
                &mut batch,
            )?;
        }
    }

    // 3. Standalone root JSON Schema (emitted at root pointer `[]`, never suppressed by `$defs`).
    if !has_paths
        && (obj.contains_key("properties") || obj.contains_key("type") || obj.contains_key("enum"))
    {
        let root_name = obj
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&package);
        emit_json_schema_symbol(
            root_name,
            &root,
            &doc_segments,
            &[],
            rel_path,
            scope,
            &package,
            &version,
            &mut batch,
        )?;
    }

    Ok(batch)
}

#[allow(clippy::too_many_arguments)]
fn emit_json_schema_symbol(
    name: &str,
    schema: &Value,
    doc_segments: &[String],
    pointer_tokens: &[String],
    rel_path: &str,
    scope: IndexScope,
    package: &str,
    version: &str,
    batch: &mut ExtractedRecordBatch,
) -> Result<()> {
    let sym_id = json_pointer_symbol_id(doc_segments, None, package, version, pointer_tokens, "#");
    let signature = summarize_json_schema(name, schema);
    let docs = schema
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    batch.push_symbol(ExtractedSymbol {
        symbol: sym_id.clone(),
        scope,
        package: package.to_owned(),
        version: version.to_owned(),
        name: name.to_owned(),
        kind: "type".to_owned(),
        signature,
        docs,
        enclosing_symbol: String::new(),
        rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
        line: None,
        col: None,
    })?;

    // For root schemas (`pointer_tokens.is_empty()`), collect `$ref` edges from root properties
    // without re-walking `$defs` / `definitions` subtrees (those emit their own edges).
    let mut refs = BTreeSet::new();
    if pointer_tokens.is_empty() {
        if let Some(map) = schema.as_object() {
            for (k, v) in map {
                if k != "$defs" && k != "definitions" {
                    collect_json_refs(v, &mut refs, 0);
                }
            }
        }
    } else {
        collect_json_refs(schema, &mut refs, 0);
    }
    for r in refs {
        let to_sym = resolve_json_ref_symbol(&r, doc_segments, package, version);
        batch.push_edge(ExtractedEdge {
            from_symbol: Some(sym_id.clone()),
            to_symbol: to_sym,
            kind: EdgeKind::TypeDef,
            rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
            line: None,
            col: None,
        })?;
    }
    Ok(())
}

/// Canonical, injective, document-qualified symbol ID function shared by BOTH JSON
/// declarations and `$ref` targets.
///
/// Encodes each path segment and pointer token reversibly (`%` -> `%25`, `~` -> `~0`,
/// `/` -> `~1`, `' '` -> `%20`) and prefixes the document segment count (`doc<N>/...`)
/// so directory separators, literal backslashes, literal `%20`, and spaces never collide.
fn json_pointer_symbol_id(
    doc_segments: &[String],
    external_uri: Option<&str>,
    package: &str,
    version: &str,
    pointer_tokens: &[String],
    suffix: &str,
) -> String {
    let mut descriptor = format!("doc{}", doc_segments.len());
    for seg in doc_segments {
        descriptor.push('/');
        descriptor.push_str(&encode_json_pointer_token(seg));
    }
    descriptor.push_str("/ptr");
    for tok in pointer_tokens {
        descriptor.push('/');
        descriptor.push_str(&encode_json_pointer_token(tok));
    }
    descriptor.push_str(suffix);

    match external_uri {
        None => format_synthetic_symbol_id("openapi", "http", package, version, &descriptor),
        Some(uri) => format_synthetic_symbol_id("openapi", "external", uri, ".", &descriptor),
    }
}

/// Resolve a JSON `$ref` relative to `base_doc_segments`, percent-decoding BOTH relative
/// URI path segments and the URI fragment before normalizing segments and JSON Pointer tokens.
fn resolve_json_ref_symbol(
    ref_str: &str,
    base_doc_segments: &[String],
    package: &str,
    version: &str,
) -> String {
    let (doc_part, raw_fragment) = match ref_str.split_once('#') {
        Some((doc, frag)) => (doc.trim(), frag),
        None => (ref_str.trim(), ""),
    };

    let decoded_fragment = percent_decode_uri_fragment(raw_fragment);
    let tokens = parse_json_pointer_tokens(&decoded_fragment);

    if doc_part.is_empty() {
        return json_pointer_symbol_id(base_doc_segments, None, package, version, &tokens, "#");
    }

    if doc_part.contains("://") || doc_part.starts_with('/') {
        let ext_segs = vec![doc_part.to_owned()];
        return json_pointer_symbol_id(&ext_segs, Some(doc_part), package, version, &tokens, "#");
    }

    // Relative URI reference (e.g. `../b/common.json#/$defs/Money` or `a%20b.json#`):
    // percent-decode each URI path segment so `a%20b.json` targets `a b.json` and
    // `a%2520b.json` targets `a%20b.json`.
    let target_segs = resolve_relative_uri_doc_segments(base_doc_segments, doc_part);
    json_pointer_symbol_id(&target_segs, None, package, version, &tokens, "#")
}

/// Split a source document label strictly on `/` (preserving literal backslashes and
/// spaces inside Unix filename components) and apply `.` / `..` normalization.
fn normalize_source_doc_segments(rel_path: &str) -> Vec<String> {
    let mut stack: Vec<String> = Vec::new();
    for seg in rel_path.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if stack.last().is_some_and(|s| s != "..") {
                    stack.pop();
                } else {
                    stack.push("..".to_owned());
                }
            }
            other => stack.push(other.to_owned()),
        }
    }
    stack
}

fn resolve_relative_uri_doc_segments(base_doc_segments: &[String], rel_uri: &str) -> Vec<String> {
    let mut stack: Vec<String> = if base_doc_segments.len() > 1 {
        base_doc_segments[..base_doc_segments.len() - 1].to_vec()
    } else {
        Vec::new()
    };
    for raw_seg in rel_uri.split('/') {
        match raw_seg {
            "" | "." => {}
            ".." => {
                if stack.last().is_some_and(|s| s != "..") {
                    stack.pop();
                } else {
                    stack.push("..".to_owned());
                }
            }
            other => stack.push(percent_decode_uri_fragment(other)),
        }
    }
    stack
}

fn parse_json_pointer_tokens(pointer: &str) -> Vec<String> {
    if pointer.is_empty() {
        return Vec::new();
    }
    let body = pointer.strip_prefix('/').unwrap_or(pointer);
    body.split('/').map(decode_json_pointer_token).collect()
}

fn encode_json_pointer_token(token: &str) -> String {
    // Reversible token encoding: escape `%` FIRST so literal `%20` stays distinct from ` `,
    // then apply RFC 6901 `~` / `/` escaping and encode spaces for SCIP-like symbol IDs.
    token
        .replace('%', "%25")
        .replace('~', "~0")
        .replace('/', "~1")
        .replace(' ', "%20")
}

fn decode_json_pointer_token(token: &str) -> String {
    // RFC 6901: `~1` decodes to `/` BEFORE `~0` decodes to `~`.
    token.replace("~1", "/").replace("~0", "~")
}

fn percent_decode_uri_fragment(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| raw.to_owned())
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn summarize_openapi_params(op: &serde_json::Map<String, Value>) -> String {
    let mut parts = Vec::new();
    if let Some(params) = op.get("parameters").and_then(Value::as_array) {
        for p in params.iter().take(12) {
            if let Some(name) = p.get("name").and_then(Value::as_str) {
                let loc = p.get("in").and_then(Value::as_str).unwrap_or("param");
                parts.push(format!("{loc}:{name}"));
            }
        }
    }
    if op.contains_key("requestBody") {
        parts.push("body".to_owned());
    }
    parts.join(", ")
}

fn summarize_openapi_responses(op: &serde_json::Map<String, Value>) -> String {
    let Some(resps) = op.get("responses").and_then(Value::as_object) else {
        return "void".to_owned();
    };
    let mut keys: Vec<&str> = resps.keys().map(String::as_str).collect();
    keys.sort();
    keys.truncate(6);
    if keys.is_empty() {
        "void".to_owned()
    } else {
        keys.join("|")
    }
}

fn summarize_json_schema(name: &str, schema: &Value) -> String {
    if let Some(variants) = schema.get("enum").and_then(Value::as_array) {
        let vals: Vec<String> = variants
            .iter()
            .take(12)
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| v.to_string())
            })
            .collect();
        return format!("enum {name} = {}", vals.join(" | "));
    }
    if let Some(props) = schema.get("properties").and_then(Value::as_object) {
        let required: BTreeSet<&str> = schema
            .get("required")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let mut prop_keys: Vec<&String> = props.keys().collect();
        prop_keys.sort();
        let fields: Vec<String> = prop_keys
            .into_iter()
            .take(16)
            .filter_map(|k| {
                let v = props.get(k)?;
                let opt = if required.contains(k.as_str()) {
                    ""
                } else {
                    "?"
                };
                let ty = v
                    .get("$ref")
                    .and_then(Value::as_str)
                    .and_then(|r| r.rsplit('/').next())
                    .or_else(|| v.get("type").and_then(Value::as_str))
                    .unwrap_or("any");
                Some(format!("{k}{opt}: {ty}"))
            })
            .collect();
        return format!("schema {name} {{ {} }}", fields.join(", "));
    }
    let ty = schema
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("object");
    format!("schema {name}: {ty}")
}

fn collect_json_refs(val: &Value, out: &mut BTreeSet<String>, depth: usize) {
    if depth > 24 || out.len() >= 64 {
        return;
    }
    match val {
        Value::Object(map) => {
            if let Some(r) = map.get("$ref").and_then(Value::as_str) {
                out.insert(r.to_owned());
            }
            for v in map.values() {
                collect_json_refs(v, out, depth + 1);
            }
        }
        Value::Array(arr) => {
            for v in arr {
                collect_json_refs(v, out, depth + 1);
            }
        }
        _ => {}
    }
}

/// Extract `package`, `service`, `rpc`, `message`, and `enum` contracts from a `.proto` file
/// with full lexical nesting, nesting depth limits, and shared byte-budget accounting.
pub fn extract_proto(
    proto_text: &str,
    rel_path: &str,
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
) -> Result<ExtractedRecordBatch> {
    extract_proto_with_budget(
        proto_text,
        rel_path,
        scope,
        package_override,
        version_override,
        DEFAULT_MAX_BATCH_BYTES,
    )
}

/// Configurable variant of [`extract_proto`] allowing callers and tests to pin
/// the shared batch byte budget (including auxiliary lexical declaration tables).
pub fn extract_proto_with_budget(
    proto_text: &str,
    rel_path: &str,
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
    max_batch_bytes: usize,
) -> Result<ExtractedRecordBatch> {
    let mut package = package_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("")
        .to_owned();
    let version = version_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(".")
        .to_owned();

    // First scan for `package foo.bar;` if not overridden.
    if package.is_empty() {
        for raw_line in proto_text.lines() {
            let line = raw_line.trim();
            if let Some(rest) = line.strip_prefix("package ") {
                if let Some(pkg) = rest.split(';').next() {
                    let pkg = pkg.trim();
                    if !pkg.is_empty() {
                        package = pkg.to_owned();
                        break;
                    }
                }
            }
        }
        if package.is_empty() {
            package = "proto".to_owned();
        }
    }

    let mut batch = ExtractedRecordBatch::with_budget("order-up-proto", "proto3", max_batch_bytes);

    // Pass 1: Collect locally declared lexically-qualified type names (`A`, `A.Item`, etc.),
    // enforcing MAX_PROTO_NESTING_DEPTH and charging auxiliary memory against `batch`.
    let declared_local = collect_proto_declared_types(proto_text, &mut batch)?;

    if !rel_path.is_empty() {
        batch.push_file(ExtractedFile {
            rel_path: rel_path.to_owned(),
            language: "protobuf".to_owned(),
        })?;
    }

    let mut pending_docs: Vec<String> = Vec::new();
    let mut scope_stack: Vec<(usize, String, bool)> = Vec::new();
    let mut brace_depth: usize = 0;

    for (idx, raw_line) in proto_text.lines().enumerate() {
        let line_num = u32::try_from(idx + 1).ok();
        let trimmed = raw_line.trim();

        if let Some(comment) = trimmed.strip_prefix("//") {
            pending_docs.push(comment.trim().to_owned());
            continue;
        }
        if trimmed.is_empty() {
            pending_docs.clear();
            continue;
        }

        let code = trimmed.split("//").next().unwrap_or("").trim();

        let enclosing_path = join_scope_path(&scope_stack);
        let enclosing_symbol = if enclosing_path.is_empty() {
            String::new()
        } else {
            format_synthetic_symbol_id(
                "proto",
                "protobuf",
                &package,
                &version,
                &format!("{}#", enclosing_path.replace('.', "/")),
            )
        };

        let mut pushed_scope: Option<(String, bool)> = None;

        if let Some(rest) = code.strip_prefix("service ") {
            if let Some(name) = rest.split(['{', ' ']).next().filter(|s| !s.is_empty()) {
                let qualified = qualify_proto_name(&enclosing_path, name);
                let sym_id = format_synthetic_symbol_id(
                    "proto",
                    "protobuf",
                    &package,
                    &version,
                    &format!("{}#", qualified.replace('.', "/")),
                );
                batch.push_symbol(ExtractedSymbol {
                    symbol: sym_id,
                    scope,
                    package: package.clone(),
                    version: version.clone(),
                    name: name.to_owned(),
                    kind: "interface".to_owned(),
                    signature: format!("service {package}.{qualified}"),
                    docs: pending_docs.join("\n"),
                    enclosing_symbol,
                    rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
                    line: line_num,
                    col: Some(1),
                })?;
                pushed_scope = Some((name.to_owned(), true));
            }
            pending_docs.clear();
        } else if let Some(rest) = code.strip_prefix("rpc ") {
            if let Some((rpc_name, req_ty, resp_ty)) = parse_proto_rpc(rest) {
                let svc_prefix = if enclosing_path.is_empty() {
                    String::new()
                } else {
                    format!("{}/", enclosing_path.replace('.', "/"))
                };
                let sym_id = format_synthetic_symbol_id(
                    "proto",
                    "protobuf",
                    &package,
                    &version,
                    &format!("{svc_prefix}{rpc_name}()."),
                );
                batch.push_symbol(ExtractedSymbol {
                    symbol: sym_id.clone(),
                    scope,
                    package: package.clone(),
                    version: version.clone(),
                    name: rpc_name.to_owned(),
                    kind: "method".to_owned(),
                    signature: format!("rpc {rpc_name}({req_ty}) returns ({resp_ty})"),
                    docs: pending_docs.join("\n"),
                    enclosing_symbol,
                    rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
                    line: line_num,
                    col: Some(1),
                })?;

                for msg_ty in [req_ty, resp_ty] {
                    let clean_ty = msg_ty.trim_start_matches("stream ").trim();
                    if !clean_ty.is_empty() {
                        let to_sym = resolve_proto_type_ref(
                            clean_ty,
                            &package,
                            &version,
                            &enclosing_path,
                            &declared_local,
                        );
                        batch.push_edge(ExtractedEdge {
                            from_symbol: Some(sym_id.clone()),
                            to_symbol: to_sym,
                            kind: EdgeKind::Reference,
                            rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
                            line: line_num,
                            col: Some(1),
                        })?;
                    }
                }
            }
            pending_docs.clear();
        } else if let Some(rest) = code.strip_prefix("message ") {
            if let Some(name) = rest.split(['{', ' ']).next().filter(|s| !s.is_empty()) {
                let qualified = qualify_proto_name(&enclosing_path, name);
                let sym_id = format_synthetic_symbol_id(
                    "proto",
                    "protobuf",
                    &package,
                    &version,
                    &format!("{}#", qualified.replace('.', "/")),
                );
                batch.push_symbol(ExtractedSymbol {
                    symbol: sym_id,
                    scope,
                    package: package.clone(),
                    version: version.clone(),
                    name: name.to_owned(),
                    kind: "message".to_owned(),
                    signature: format!("message {package}.{qualified}"),
                    docs: pending_docs.join("\n"),
                    enclosing_symbol,
                    rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
                    line: line_num,
                    col: Some(1),
                })?;
                pushed_scope = Some((name.to_owned(), false));
            }
            pending_docs.clear();
        } else if let Some(rest) = code.strip_prefix("enum ") {
            if let Some(name) = rest.split(['{', ' ']).next().filter(|s| !s.is_empty()) {
                let qualified = qualify_proto_name(&enclosing_path, name);
                let sym_id = format_synthetic_symbol_id(
                    "proto",
                    "protobuf",
                    &package,
                    &version,
                    &format!("{}#", qualified.replace('.', "/")),
                );
                batch.push_symbol(ExtractedSymbol {
                    symbol: sym_id,
                    scope,
                    package: package.clone(),
                    version: version.clone(),
                    name: name.to_owned(),
                    kind: "enum".to_owned(),
                    signature: format!("enum {package}.{qualified}"),
                    docs: pending_docs.join("\n"),
                    enclosing_symbol,
                    rel_path: (!rel_path.is_empty()).then(|| rel_path.to_owned()),
                    line: line_num,
                    col: Some(1),
                })?;
                pushed_scope = Some((name.to_owned(), false));
            }
            pending_docs.clear();
        } else {
            pending_docs.clear();
        }

        let prev_depth = brace_depth;
        let opens = code.chars().filter(|&c| c == '{').count();
        let closes = code.chars().filter(|&c| c == '}').count();
        brace_depth = brace_depth.saturating_add(opens).saturating_sub(closes);
        if let Some((scope_name, is_svc)) = pushed_scope {
            if brace_depth > prev_depth {
                if scope_stack.len() >= MAX_PROTO_NESTING_DEPTH {
                    bail!(
                        "protobuf nesting depth exceeded MAX_PROTO_NESTING_DEPTH ({MAX_PROTO_NESTING_DEPTH})"
                    );
                }
                scope_stack.push((prev_depth, scope_name, is_svc));
            }
        }
        while let Some(&(start_depth, _, _)) = scope_stack.last() {
            if brace_depth <= start_depth {
                scope_stack.pop();
            } else {
                break;
            }
        }
    }

    Ok(batch)
}

fn collect_proto_declared_types(
    proto_text: &str,
    batch: &mut ExtractedRecordBatch,
) -> Result<BTreeSet<String>> {
    let mut declared = BTreeSet::new();
    let mut scope_stack: Vec<(usize, String)> = Vec::new();
    let mut brace_depth: usize = 0;

    for raw_line in proto_text.lines() {
        let code = raw_line.trim().split("//").next().unwrap_or("").trim();
        let enclosing = scope_stack
            .iter()
            .map(|(_, n)| n.as_str())
            .collect::<Vec<_>>()
            .join(".");
        let mut pushed = None;
        for prefix in ["message ", "enum ", "service "] {
            if let Some(rest) = code.strip_prefix(prefix) {
                if let Some(name) = rest.split(['{', ' ']).next().filter(|s| !s.is_empty()) {
                    let qualified = qualify_proto_name(&enclosing, name);
                    if !declared.contains(&qualified) {
                        batch.charge_aux_bytes(std::mem::size_of::<String>() + qualified.len())?;
                        declared.insert(qualified);
                    }
                    pushed = Some(name.to_owned());
                }
                break;
            }
        }
        let prev = brace_depth;
        let opens = code.chars().filter(|&c| c == '{').count();
        let closes = code.chars().filter(|&c| c == '}').count();
        brace_depth = brace_depth.saturating_add(opens).saturating_sub(closes);
        if let Some(name) = pushed {
            if brace_depth > prev {
                if scope_stack.len() >= MAX_PROTO_NESTING_DEPTH {
                    bail!(
                        "protobuf nesting depth exceeded MAX_PROTO_NESTING_DEPTH ({MAX_PROTO_NESTING_DEPTH})"
                    );
                }
                scope_stack.push((prev, name));
            }
        }
        while let Some(&(start_depth, _)) = scope_stack.last() {
            if brace_depth <= start_depth {
                scope_stack.pop();
            } else {
                break;
            }
        }
    }
    Ok(declared)
}

fn join_scope_path(stack: &[(usize, String, bool)]) -> String {
    stack
        .iter()
        .map(|(_, name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

fn qualify_proto_name(enclosing: &str, name: &str) -> String {
    if enclosing.is_empty() {
        name.to_owned()
    } else {
        format!("{enclosing}.{name}")
    }
}

fn resolve_proto_type_ref(
    raw_ty: &str,
    package: &str,
    version: &str,
    enclosing_path: &str,
    declared_local: &BTreeSet<String>,
) -> String {
    if let Some(fq) = raw_ty.strip_prefix('.') {
        let pkg_prefix = format!("{package}.");
        if let Some(local_rest) = fq.strip_prefix(&pkg_prefix) {
            return format_synthetic_symbol_id(
                "proto",
                "protobuf",
                package,
                version,
                &format!("{}#", local_rest.replace('.', "/")),
            );
        }
        return format_external_proto_type(fq);
    }

    if !enclosing_path.is_empty() {
        let parts: Vec<&str> = enclosing_path.split('.').collect();
        for len in (1..=parts.len()).rev() {
            let candidate = format!("{}.{raw_ty}", parts[..len].join("."));
            if declared_local.contains(&candidate) {
                return format_synthetic_symbol_id(
                    "proto",
                    "protobuf",
                    package,
                    version,
                    &format!("{}#", candidate.replace('.', "/")),
                );
            }
        }
    }
    if declared_local.contains(raw_ty) {
        return format_synthetic_symbol_id(
            "proto",
            "protobuf",
            package,
            version,
            &format!("{}#", raw_ty.replace('.', "/")),
        );
    }

    if raw_ty.contains('.') {
        return format_external_proto_type(raw_ty);
    }

    format_synthetic_symbol_id("proto", "protobuf", package, version, &format!("{raw_ty}#"))
}

fn format_external_proto_type(dotted: &str) -> String {
    let segments: Vec<&str> = dotted.split('.').collect();
    let split_idx = segments
        .iter()
        .position(|s| s.chars().next().is_some_and(char::is_uppercase))
        .unwrap_or_else(|| segments.len().saturating_sub(1));
    if split_idx == 0 {
        format_synthetic_symbol_id(
            "proto",
            "protobuf",
            ".",
            ".",
            &format!("{}#", segments.join("/")),
        )
    } else {
        let ext_pkg = segments[..split_idx].join(".");
        let ext_ty = segments[split_idx..].join("/");
        format_synthetic_symbol_id("proto", "protobuf", &ext_pkg, ".", &format!("{ext_ty}#"))
    }
}

fn parse_proto_rpc(rest: &str) -> Option<(&str, &str, &str)> {
    let open_req = rest.find('(')?;
    let name = rest[..open_req].trim();
    if name.is_empty() {
        return None;
    }
    let after_req_open = &rest[open_req + 1..];
    let close_req = after_req_open.find(')')?;
    let req_ty = after_req_open[..close_req].trim();
    let after_req = &after_req_open[close_req + 1..];
    let returns_pos = after_req.find("returns")?;
    let after_returns = &after_req[returns_pos + "returns".len()..];
    let open_resp = after_returns.find('(')?;
    let after_resp_open = &after_returns[open_resp + 1..];
    let close_resp = after_resp_open.find(')')?;
    let resp_ty = after_resp_open[..close_resp].trim();
    Some((name, req_ty, resp_ty))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ScopeFilter, SymbolLookup};
    use crate::store::{BuildMetadata, CodeIntelStore, IndexBuilder, NoopFreshnessChecker};
    use serde_json::json;

    #[test]
    fn extracts_openapi_operations_schemas_and_distinct_refs() {
        let spec = json!({
            "openapi": "3.1.0",
            "info": { "title": "voltage-api", "version": "1.2.0" },
            "paths": {
                "/v1/nodes/{id}": {
                    "get": {
                        "operationId": "getNode",
                        "summary": "Fetch node status",
                        "parameters": [{ "name": "id", "in": "path" }],
                        "responses": {
                            "200": {
                                "content": {
                                    "application/json": {
                                        "schema": { "$ref": "#/components/schemas/Node" }
                                    }
                                }
                            },
                            "400": { "$ref": "#/components/responses/Node" },
                            "500": { "$ref": "common.json#/components/schemas/Node" }
                        }
                    }
                }
            },
            "components": {
                "schemas": {
                    "Node": {
                        "type": "object",
                        "required": ["id"],
                        "properties": {
                            "id": { "type": "string" },
                            "alias": { "type": "string" }
                        }
                    }
                }
            }
        });

        let batch = extract_openapi_or_schema(
            spec.to_string().as_bytes(),
            "openapi.json",
            IndexScope::Contract,
            None,
            None,
        )
        .unwrap();
        assert_eq!(batch.symbols.len(), 2);
        let op = batch.symbols.iter().find(|s| s.name == "getNode").unwrap();
        assert_eq!(op.scope, IndexScope::Contract);
        assert!(op.signature.contains("GET /v1/nodes/{id}"));
        let schema = batch.symbols.iter().find(|s| s.name == "Node").unwrap();
        assert!(schema.signature.contains("id: string"));
        assert!(schema.signature.contains("alias?: string"));

        // Three distinct `$ref` targets: local schema, local response component, sibling document!
        assert_eq!(batch.edges.len(), 3);
        let targets: BTreeSet<&str> = batch.edges.iter().map(|e| e.to_symbol.as_str()).collect();
        assert_eq!(targets.len(), 3);
        assert!(targets.contains(schema.symbol.as_str()));
        assert!(targets
            .iter()
            .any(|t| t.contains("doc1/openapi.json/ptr/components/responses/Node#")));
        assert!(targets
            .iter()
            .any(|t| t.contains("doc1/common.json/ptr/components/schemas/Node#")));
    }

    #[tokio::test]
    async fn json_schema_root_self_ref_same_named_def_and_pointer_escaping_match_stored_graph() {
        // 1. Root schema with title "TreeNode" AND a `$defs` entry ALSO named "TreeNode"
        // 2. Root schema self-references `"$ref": "#"`
        // 3. Definitions named `"a b"` AND `"a%20b"` stay completely distinct!
        // 4. Properties reference `#/a~1b`, `#/a/b`, `#/%24defs/TreeNode`, `#/$defs/a%20b`,
        //    `#/$defs/a%2520b`, and `#/`!
        let schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "TreeNode",
            "type": "object",
            "properties": {
                "parent": { "$ref": "#" },
                "escaped_slash": { "$ref": "#/a~1b" },
                "nested_slash": { "$ref": "#/a/b" },
                "pct_def": { "$ref": "#/%24defs/TreeNode" },
                "space_def": { "$ref": "#/$defs/a%20b" },
                "literal_pct_def": { "$ref": "#/$defs/a%2520b" },
                "empty_key": { "$ref": "#/" }
            },
            "$defs": {
                "TreeNode": {
                    "type": "object",
                    "properties": { "leaf": { "type": "boolean" } }
                },
                "a b": { "type": "string" },
                "a%20b": { "type": "integer" }
            }
        });

        let batch = extract_openapi_or_schema(
            schema.to_string().as_bytes(),
            "schemas/tree.json",
            IndexScope::Contract,
            None,
            None,
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("json_schema.sqlite");
        IndexBuilder::create_for(
            &db,
            BuildMetadata {
                scope: IndexScope::Contract,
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

        let doc_prefix = "openapi http TreeNode . doc2/schemas/tree.json/ptr";
        let root_id = format!("{doc_prefix}#");
        let def_id = format!("{doc_prefix}/$defs/TreeNode#");
        let space_id = format!("{doc_prefix}/$defs/a%20b#");
        let literal_pct_id = format!("{doc_prefix}/$defs/a%2520b#");
        assert_ne!(space_id, literal_pct_id);

        for id in [&root_id, &def_id, &space_id, &literal_pct_id] {
            assert!(
                matches!(store.get_symbol(id).await.unwrap(), SymbolLookup::Found(_)),
                "missing expected symbol {id}"
            );
        }

        // Root self-reference `"$ref": "#"` resolves cleanly to `root_id`.
        let root_refs = store
            .find_edges(&root_id, EdgeKind::TypeDef, 10, 0)
            .await
            .unwrap();
        assert_eq!(root_refs.items.len(), 1);
        assert_eq!(
            root_refs.items[0].from_symbol.as_deref(),
            Some(root_id.as_str())
        );

        // Percent-encoded `#/%24defs/TreeNode`, `#/$defs/a%20b`, and `#/$defs/a%2520b` resolve to exact distinct targets!
        for target_id in [&def_id, &space_id, &literal_pct_id] {
            let refs = store
                .find_edges(target_id, EdgeKind::TypeDef, 10, 0)
                .await
                .unwrap();
            assert_eq!(refs.items.len(), 1, "expected 1 ref to {target_id}");
            assert_eq!(refs.items[0].from_symbol.as_deref(), Some(root_id.as_str()));
        }

        // `#/a~1b`, `#/a/b`, and `#/` produce THREE distinct edge targets!
        let escaped_id = format!("{doc_prefix}/a~1b#");
        let nested_id = format!("{doc_prefix}/a/b#");
        let empty_key_id = format!("{doc_prefix}/#");
        assert_ne!(escaped_id, nested_id);
        assert_ne!(empty_key_id, root_id);
        for target_id in [&escaped_id, &nested_id, &empty_key_id] {
            assert_eq!(
                store
                    .find_edges(target_id, EdgeKind::TypeDef, 10, 0)
                    .await
                    .unwrap()
                    .items
                    .len(),
                1,
                "expected 1 edge to {target_id}"
            );
        }
    }

    #[tokio::test]
    async fn two_json_schema_files_with_same_package_and_version_keep_distinct_roots_and_link_cross_file_refs(
    ) {
        let order_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "Order",
            "type": "object",
            "properties": {
                "parent": { "$ref": "#" },
                "total": { "$ref": "../b/common.json#/$defs/Money" }
            }
        });
        let common_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "Common",
            "type": "object",
            "properties": {
                "self_ref": { "$ref": "#" }
            },
            "$defs": {
                "Money": {
                    "type": "object",
                    "properties": { "sats": { "type": "integer" } }
                }
            }
        });

        let batch_a = extract_openapi_or_schema(
            order_schema.to_string().as_bytes(),
            "a/order.json",
            IndexScope::Contract,
            Some("billing"),
            Some("1.0.0"),
        )
        .unwrap();
        let batch_b = extract_openapi_or_schema(
            common_schema.to_string().as_bytes(),
            "b/common.json",
            IndexScope::Contract,
            Some("billing"),
            Some("1.0.0"),
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("multi_doc.sqlite");
        IndexBuilder::create_for(
            &db,
            BuildMetadata {
                scope: IndexScope::Contract,
                git_sha: String::new(),
                lockfile_sha: String::new(),
                repo_root: None,
            },
        )
        .await
        .unwrap()
        .ingest_records(&batch_a)
        .await
        .unwrap()
        .ingest_records(&batch_b)
        .await
        .unwrap()
        .finalize(&db)
        .await
        .unwrap();

        let store = CodeIntelStore::open(&db, None, Box::new(NoopFreshnessChecker))
            .await
            .unwrap();

        let root_a = "openapi http billing 1.0.0 doc2/a/order.json/ptr#";
        let root_b = "openapi http billing 1.0.0 doc2/b/common.json/ptr#";
        let money_b = "openapi http billing 1.0.0 doc2/b/common.json/ptr/$defs/Money#";

        assert!(matches!(
            store.get_symbol(root_a).await.unwrap(),
            SymbolLookup::Found(_)
        ));
        assert!(matches!(
            store.get_symbol(root_b).await.unwrap(),
            SymbolLookup::Found(_)
        ));
        assert!(matches!(
            store.get_symbol(money_b).await.unwrap(),
            SymbolLookup::Found(_)
        ));

        // Separate self-references land strictly on their own document roots.
        let refs_a = store
            .find_edges(root_a, EdgeKind::TypeDef, 10, 0)
            .await
            .unwrap();
        assert_eq!(refs_a.items.len(), 1);
        assert_eq!(refs_a.items[0].from_symbol.as_deref(), Some(root_a));

        let refs_b = store
            .find_edges(root_b, EdgeKind::TypeDef, 10, 0)
            .await
            .unwrap();
        assert_eq!(refs_b.items.len(), 1);
        assert_eq!(refs_b.items[0].from_symbol.as_deref(), Some(root_b));

        // Cross-file relative `$ref: "../b/common.json#/$defs/Money"` from `a/order.json`
        // resolves directly onto `b/common.json`'s `Money` declaration!
        let cross_refs = store
            .find_edges(money_b, EdgeKind::TypeDef, 10, 0)
            .await
            .unwrap();
        assert_eq!(cross_refs.items.len(), 1);
        assert_eq!(cross_refs.items[0].from_symbol.as_deref(), Some(root_a));
    }

    #[tokio::test]
    async fn relative_uri_percent_encoded_filenames_and_literal_backslashes_resolve_distinctly() {
        let space_doc = json!({
            "title": "SpaceDoc",
            "type": "object",
            "properties": { "s": { "type": "string" } }
        });
        let pct_doc = json!({
            "title": "PctDoc",
            "type": "object",
            "properties": { "p": { "type": "integer" } }
        });
        let index_doc = json!({
            "title": "Index",
            "type": "object",
            "properties": {
                "to_space": { "$ref": "a%20b.json#" },
                "to_pct": { "$ref": "a%2520b.json#" }
            }
        });
        let backslash_doc = json!({
            "title": "BackslashFile",
            "type": "object",
            "properties": { "self_ref": { "$ref": "#" } }
        });
        let subdir_doc = json!({
            "title": "SubdirFile",
            "type": "object",
            "properties": { "self_ref": { "$ref": "#" } }
        });

        let batches = [
            extract_openapi_or_schema(
                space_doc.to_string().as_bytes(),
                "a b.json",
                IndexScope::Contract,
                Some("docs"),
                Some("1.0"),
            )
            .unwrap(),
            extract_openapi_or_schema(
                pct_doc.to_string().as_bytes(),
                "a%20b.json",
                IndexScope::Contract,
                Some("docs"),
                Some("1.0"),
            )
            .unwrap(),
            extract_openapi_or_schema(
                index_doc.to_string().as_bytes(),
                "index.json",
                IndexScope::Contract,
                Some("docs"),
                Some("1.0"),
            )
            .unwrap(),
            extract_openapi_or_schema(
                backslash_doc.to_string().as_bytes(),
                r"a\b.json",
                IndexScope::Contract,
                Some("docs"),
                Some("1.0"),
            )
            .unwrap(),
            extract_openapi_or_schema(
                subdir_doc.to_string().as_bytes(),
                "a/b.json",
                IndexScope::Contract,
                Some("docs"),
                Some("1.0"),
            )
            .unwrap(),
        ];

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("uri_and_backslash.sqlite");
        let mut builder = IndexBuilder::create_for(
            &db,
            BuildMetadata {
                scope: IndexScope::Contract,
                git_sha: String::new(),
                lockfile_sha: String::new(),
                repo_root: None,
            },
        )
        .await
        .unwrap();
        for b in &batches {
            builder = builder.ingest_records(b).await.unwrap();
        }
        builder.finalize(&db).await.unwrap();

        let store = CodeIntelStore::open(&db, None, Box::new(NoopFreshnessChecker))
            .await
            .unwrap();

        // 1. `a%20b.json#` reaches `a b.json`, and `a%2520b.json#` reaches `a%20b.json`.
        let space_id = "openapi http docs 1.0 doc1/a%20b.json/ptr#";
        let pct_id = "openapi http docs 1.0 doc1/a%2520b.json/ptr#";
        let index_id = "openapi http docs 1.0 doc1/index.json/ptr#";
        assert!(matches!(
            store.get_symbol(space_id).await.unwrap(),
            SymbolLookup::Found(_)
        ));
        assert!(matches!(
            store.get_symbol(pct_id).await.unwrap(),
            SymbolLookup::Found(_)
        ));

        let refs_to_space = store
            .find_edges(space_id, EdgeKind::TypeDef, 10, 0)
            .await
            .unwrap();
        assert_eq!(refs_to_space.items.len(), 1);
        assert_eq!(
            refs_to_space.items[0].from_symbol.as_deref(),
            Some(index_id)
        );

        let refs_to_pct = store
            .find_edges(pct_id, EdgeKind::TypeDef, 10, 0)
            .await
            .unwrap();
        assert_eq!(refs_to_pct.items.len(), 1);
        assert_eq!(refs_to_pct.items[0].from_symbol.as_deref(), Some(index_id));

        // 2. Literal backslash file `a\b.json` and subdir file `a/b.json` have distinct roots and self-refs!
        let backslash_id = r"openapi http docs 1.0 doc1/a\b.json/ptr#";
        let subdir_id = "openapi http docs 1.0 doc2/a/b.json/ptr#";
        assert_ne!(backslash_id, subdir_id);
        assert!(matches!(
            store.get_symbol(backslash_id).await.unwrap(),
            SymbolLookup::Found(_)
        ));
        assert!(matches!(
            store.get_symbol(subdir_id).await.unwrap(),
            SymbolLookup::Found(_)
        ));
        let bs_self = store
            .find_edges(backslash_id, EdgeKind::TypeDef, 10, 0)
            .await
            .unwrap();
        assert_eq!(bs_self.items.len(), 1);
        assert_eq!(bs_self.items[0].from_symbol.as_deref(), Some(backslash_id));
        let sub_self = store
            .find_edges(subdir_id, EdgeKind::TypeDef, 10, 0)
            .await
            .unwrap();
        assert_eq!(sub_self.items.len(), 1);
        assert_eq!(sub_self.items[0].from_symbol.as_deref(), Some(subdir_id));
    }

    #[tokio::test]
    async fn extracts_nested_proto_messages_and_qualified_rpc_targets_without_collisions() {
        let proto = r#"
syntax = "proto3";
package volt.v1;

// Manages Lightning nodes.
service NodeService {
  // Query node info.
  rpc GetItem(A.Item) returns (google.protobuf.Empty);
}

message A {
  message Item {
    string a_id = 1;
  }
}

message B {
  message Item {
    string b_id = 1;
  }
}

enum NodeState {
  NODE_STATE_UNSPECIFIED = 0;
}
"#;
        let batch =
            extract_proto(proto, "proto/volt.proto", IndexScope::Contract, None, None).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("proto.sqlite");
        IndexBuilder::create_for(
            &db,
            BuildMetadata {
                scope: IndexScope::Contract,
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

        // Both nested `A.Item` and `B.Item` must exist as distinct message symbols.
        let items = store
            .search_symbols("Item", ScopeFilter::Contract, Some("volt.v1"), 10, 0)
            .await
            .unwrap();
        let messages: Vec<_> = items.items.iter().filter(|s| s.kind == "message").collect();
        assert_eq!(messages.len(), 2);
        let a_item = messages
            .iter()
            .find(|s| s.symbol.contains("A/Item#"))
            .unwrap();
        assert!(messages.iter().any(|s| s.symbol.contains("B/Item#")));

        // `GetItem` RPC reference edges point cleanly to `A/Item#` and `google.protobuf`'s `Empty#`.
        let refs_to_a = store
            .find_edges(&a_item.symbol, EdgeKind::Reference, 10, 0)
            .await
            .unwrap();
        assert_eq!(refs_to_a.items.len(), 1);
        assert!(refs_to_a.items[0]
            .from_symbol
            .as_deref()
            .unwrap()
            .contains("NodeService/GetItem()."));

        let ext_empty =
            format_synthetic_symbol_id("proto", "protobuf", "google.protobuf", ".", "Empty#");
        let refs_to_ext = store
            .find_edges(&ext_empty, EdgeKind::Reference, 10, 0)
            .await
            .unwrap();
        assert_eq!(refs_to_ext.items.len(), 1);
    }

    #[test]
    fn proto_enforces_nesting_depth_and_auxiliary_byte_budget() {
        // 1. Excessive nesting (> MAX_PROTO_NESTING_DEPTH) fails explicitly in declaration pass.
        let mut deep = String::from("syntax = \"proto3\";\npackage deep.v1;\n");
        for i in 0..40 {
            deep.push_str(&format!("message Level{i} {{\n"));
        }
        for _ in 0..40 {
            deep.push_str("}\n");
        }
        let depth_err = extract_proto(&deep, "deep.proto", IndexScope::Contract, None, None)
            .unwrap_err()
            .to_string();
        assert!(
            depth_err.contains("MAX_PROTO_NESTING_DEPTH"),
            "unexpected err: {depth_err}"
        );

        // 2. Shallow nested messages with a tiny budget fail during auxiliary `declared_local` collection.
        let mut wide = String::from("syntax = \"proto3\";\npackage wide.v1;\nmessage Outer {\n");
        for i in 0..20 {
            wide.push_str(&format!(
                "  message VeryLongNestedMessageNameNumber{i} {{}}\n"
            ));
        }
        wide.push_str("}\n");
        let budget_err =
            extract_proto_with_budget(&wide, "wide.proto", IndexScope::Contract, None, None, 300)
                .unwrap_err()
                .to_string();
        assert!(
            budget_err.contains("batch byte budget"),
            "unexpected err: {budget_err}"
        );
    }
}
