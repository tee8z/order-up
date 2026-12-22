//! Compact JSON-RPC 2.0 `stdio` MCP server for local static code intelligence.
//!
//! Enforces strict MCP 2024-11-05 / JSON-RPC 2.0 envelope parsing (`-32700` vs
//! `-32600` vs `-32602`), bounded request frames, bounded request IDs, streaming
//! response byte budgets, typed success/error wire payloads, and wrapped-struct
//! enum dispatch (`CodeIntelToolCall`).

use std::io::{BufRead, Write};

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::model::{
    BoundedList, EdgeKind, IndexStatusReport, ReferenceHit, ScopeFilter, SymbolDetail,
    SymbolLookup, SymbolSummary,
};
use crate::store::{CodeIntelStore, DEFAULT_LIMIT, MAX_LIMIT, MAX_OFFSET};

pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";
/// Maximum single JSON-RPC request frame read from stdin (256 KiB).
pub const MAX_REQUEST_BYTES: usize = 256 * 1024;
/// Maximum serialized JSON-RPC response payload size (64 KiB).
pub const MAX_RESPONSE_BYTES: usize = 64 * 1024;
/// Maximum serialized length of a JSON-RPC request ID string.
pub const MAX_RPC_ID_BYTES: usize = 256;

/// Typed MCP / JSON-RPC 2.0 response ID (`string`, integer `number`, or `null` for parse/envelope errors).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum RpcId {
    String(String),
    Number(serde_json::Number),
    Null,
}

impl RpcId {
    /// Parse an MCP 2024-11-05 `RequestId` (`string | integer`), rejecting `null`,
    /// fractional floats, non-scalar types, and oversized string IDs.
    fn parse_request_id(val: Value) -> Result<Self, &'static str> {
        match val {
            Value::String(s) => {
                if s.len() > MAX_RPC_ID_BYTES {
                    return Err("JSON-RPC string id exceeds 256 byte limit");
                }
                Ok(Self::String(s))
            }
            Value::Number(n) => {
                if !n.is_i64() && !n.is_u64() {
                    return Err("MCP request id must be a string or integer");
                }
                Ok(Self::Number(n))
            }
            Value::Null => Err("MCP request id must not be null"),
            _ => Err("MCP request id must be a string or integer"),
        }
    }
}

/// Validated JSON-RPC 2.0 request envelope.
#[derive(Debug, Clone)]
pub struct JsonRpcRequest {
    /// `None` iff the `"id"` member was absent (notification).
    pub id: Option<RpcId>,
    pub method: String,
    pub params: Option<Value>,
}

/// Wire-safe JSON-RPC 2.0 response payload making invalid dual-field states unrepresentable.
#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum JsonRpcPayload {
    Ok { result: Value },
    Err { error: JsonRpcError },
}

#[derive(Debug, Clone, Serialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: &'static str,
    pub id: RpcId,
    #[serde(flatten)]
    pub payload: JsonRpcPayload,
}

#[derive(Debug, Clone, Serialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
}

impl JsonRpcResponse {
    pub fn ok(id: RpcId, result: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            payload: JsonRpcPayload::Ok { result },
        }
    }

    pub fn err(id: RpcId, code: i32, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            payload: JsonRpcPayload::Err {
                error: JsonRpcError {
                    code,
                    message: message.into(),
                },
            },
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct InitializeParams {
    #[serde(rename = "protocolVersion")]
    protocol_version: String,
    capabilities: serde_json::Map<String, Value>,
    #[serde(rename = "clientInfo")]
    client_info: ClientInfo,
    #[serde(default, rename = "_meta")]
    _meta: Option<serde_json::Map<String, Value>>,
}

#[derive(Debug, Clone, Deserialize)]
struct ClientInfo {
    name: String,
    version: String,
}

/// Wrapped-struct enum partitioning per-tool argument schemas and execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeIntelToolCall {
    SearchSymbols(SearchSymbolsArgs),
    GetSymbol(GetSymbolArgs),
    FindReferences(FindReferencesArgs),
    FindImplementations(FindImplementationsArgs),
    ListPackageApi(ListPackageApiArgs),
    IndexStatus(IndexStatusArgs),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchSymbolsArgs {
    pub query: String,
    #[serde(default)]
    pub scope: ScopeFilter,
    #[serde(default)]
    pub package: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GetSymbolArgs {
    pub symbol: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FindReferencesArgs {
    pub symbol: String,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FindImplementationsArgs {
    pub symbol: String,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListPackageApiArgs {
    pub package: String,
    #[serde(default)]
    pub module: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexStatusArgs {}

fn default_limit() -> usize {
    DEFAULT_LIMIT
}

fn validate_str_len(field: &str, val: &str, min: usize, max: usize) -> Result<(), String> {
    let len = val.chars().count();
    if len < min || len > max {
        return Err(format!("{field} length must be between {min} and {max}"));
    }
    Ok(())
}

fn validate_page(limit: usize, offset: usize) -> Result<(), String> {
    if limit == 0 || limit > MAX_LIMIT {
        return Err(format!("limit must be between 1 and {MAX_LIMIT}"));
    }
    if offset > MAX_OFFSET {
        return Err(format!("offset must be between 0 and {MAX_OFFSET}"));
    }
    Ok(())
}

impl CodeIntelToolCall {
    fn parse(name: &str, arguments: Value) -> Result<Self, String> {
        let Some(obj) = arguments.as_object() else {
            return Err("tool arguments must be a JSON object".to_owned());
        };
        // Reject explicit `null` values for optional string/integer fields whose schema does not allow null.
        for (k, v) in obj {
            if v.is_null() {
                return Err(format!("argument '{k}' must not be null (omit instead)"));
            }
        }
        match name {
            "search_symbols" => {
                let args: SearchSymbolsArgs = serde_json::from_value(arguments)
                    .map_err(|e| format!("invalid search_symbols arguments: {e}"))?;
                validate_str_len("query", &args.query, 1, 200)?;
                if let Some(pkg) = &args.package {
                    validate_str_len("package", pkg, 1, 128)?;
                }
                validate_page(args.limit, args.offset)?;
                Ok(Self::SearchSymbols(args))
            }
            "get_symbol" => {
                let args: GetSymbolArgs = serde_json::from_value(arguments)
                    .map_err(|e| format!("invalid get_symbol arguments: {e}"))?;
                validate_str_len("symbol", &args.symbol, 1, 512)?;
                Ok(Self::GetSymbol(args))
            }
            "find_references" => {
                let args: FindReferencesArgs = serde_json::from_value(arguments)
                    .map_err(|e| format!("invalid find_references arguments: {e}"))?;
                validate_str_len("symbol", &args.symbol, 1, 512)?;
                validate_page(args.limit, args.offset)?;
                Ok(Self::FindReferences(args))
            }
            "find_implementations" => {
                let args: FindImplementationsArgs = serde_json::from_value(arguments)
                    .map_err(|e| format!("invalid find_implementations arguments: {e}"))?;
                validate_str_len("symbol", &args.symbol, 1, 512)?;
                validate_page(args.limit, args.offset)?;
                Ok(Self::FindImplementations(args))
            }
            "list_package_api" => {
                let args: ListPackageApiArgs = serde_json::from_value(arguments)
                    .map_err(|e| format!("invalid list_package_api arguments: {e}"))?;
                validate_str_len("package", &args.package, 1, 128)?;
                if let Some(module) = &args.module {
                    validate_str_len("module", module, 1, 200)?;
                }
                validate_page(args.limit, args.offset)?;
                Ok(Self::ListPackageApi(args))
            }
            "index_status" => serde_json::from_value(arguments)
                .map(Self::IndexStatus)
                .map_err(|e| format!("invalid index_status arguments: {e}")),
            other => Err(format!("unknown tool: {other}")),
        }
    }

    async fn execute(self, store: &CodeIntelStore) -> Result<(String, Value)> {
        match self {
            Self::SearchSymbols(args) => {
                let res = store
                    .search_symbols(
                        &args.query,
                        args.scope,
                        args.package.as_deref(),
                        args.limit,
                        args.offset,
                    )
                    .await?;
                ensure_symbol_list_fits_budget(&res)?;
                let text = format_symbol_list(&res)?;
                Ok((text, serde_json::to_value(res)?))
            }
            Self::GetSymbol(args) => {
                let lookup = store.get_symbol(&args.symbol).await?;
                ensure_symbol_lookup_fits_budget(&lookup)?;
                let text = format_symbol_lookup(&lookup)?;
                Ok((text, serde_json::to_value(lookup)?))
            }
            Self::FindReferences(args) => {
                let res = store
                    .find_edges(&args.symbol, EdgeKind::Reference, args.limit, args.offset)
                    .await?;
                ensure_reference_list_fits_budget(&res)?;
                let text = format_reference_list(&res)?;
                Ok((text, serde_json::to_value(res)?))
            }
            Self::FindImplementations(args) => {
                let res = store
                    .find_edges(&args.symbol, EdgeKind::Implements, args.limit, args.offset)
                    .await?;
                ensure_reference_list_fits_budget(&res)?;
                let text = format_reference_list(&res)?;
                Ok((text, serde_json::to_value(res)?))
            }
            Self::ListPackageApi(args) => {
                let res = store
                    .list_package_api(
                        &args.package,
                        args.module.as_deref(),
                        args.limit,
                        args.offset,
                    )
                    .await?;
                ensure_symbol_list_fits_budget(&res)?;
                let text = format_symbol_list(&res)?;
                Ok((text, serde_json::to_value(res)?))
            }
            Self::IndexStatus(_) => {
                let report = store.status().await?;
                ensure_status_fits_budget(&report)?;
                let text = format_status(&report)?;
                Ok((text, serde_json::to_value(report)?))
            }
        }
    }
}

/// Static MCP tool schema catalog exposed via `tools/list`.
pub fn tool_definitions() -> Value {
    let limit_prop = json!({
        "type": "integer",
        "minimum": 1,
        "maximum": MAX_LIMIT,
        "default": DEFAULT_LIMIT
    });
    let offset_prop = json!({
        "type": "integer",
        "minimum": 0,
        "maximum": MAX_OFFSET,
        "default": 0
    });
    json!({
        "tools": [
            {
                "name": "search_symbols",
                "description": "Search local static code-intelligence index (FTS5 over symbol names, packages, signatures, and docs). Returns compact signature summaries and flags files modified since indexing.",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["query"],
                    "properties": {
                        "query": { "type": "string", "minLength": 1, "maxLength": 200 },
                        "scope": { "type": "string", "enum": ["all", "workspace", "dep", "contract"], "default": "all" },
                        "package": { "type": "string", "minLength": 1, "maxLength": 128 },
                        "limit": limit_prop,
                        "offset": offset_prop
                    }
                }
            },
            {
                "name": "get_symbol",
                "description": "Inspect one symbol by exact SCIP symbol ID or unique short name (returns candidate list if ambiguous): signature, docs, implemented traits/interfaces, source location, and live staleness status.",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["symbol"],
                    "properties": {
                        "symbol": { "type": "string", "minLength": 1, "maxLength": 512 }
                    }
                }
            },
            {
                "name": "find_references",
                "description": "Find compiler-resolved callsites and references to a SCIP symbol ID.",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["symbol"],
                    "properties": {
                        "symbol": { "type": "string", "minLength": 1, "maxLength": 512 },
                        "limit": limit_prop,
                        "offset": offset_prop
                    }
                }
            },
            {
                "name": "find_implementations",
                "description": "Find types/symbols implementing a trait, interface, or protocol SCIP symbol ID.",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["symbol"],
                    "properties": {
                        "symbol": { "type": "string", "minLength": 1, "maxLength": 512 },
                        "limit": limit_prop,
                        "offset": offset_prop
                    }
                }
            },
            {
                "name": "list_package_api",
                "description": "Browse indexed symbols exported by a workspace crate, locked dependency package, or sibling contract.",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["package"],
                    "properties": {
                        "package": { "type": "string", "minLength": 1, "maxLength": 128 },
                        "module": { "type": "string", "minLength": 1, "maxLength": 200 },
                        "limit": limit_prop,
                        "offset": offset_prop
                    }
                }
            },
            {
                "name": "index_status",
                "description": "Report mounted code-intel database metadata (git_sha, lockfile_sha, counts) and count of locally modified stale files.",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {}
                }
            }
        ]
    })
}

/// Parse raw JSON text into a validated [`JsonRpcRequest`], distinguishing
/// syntax errors (`-32700`) from malformed MCP / JSON-RPC envelopes (`-32600`).
pub fn parse_raw_rpc_line(line: &str) -> Result<JsonRpcRequest, JsonRpcResponse> {
    let val: Value = serde_json::from_str(line)
        .map_err(|e| JsonRpcResponse::err(RpcId::Null, -32700, format!("parse error: {e}")))?;

    let Some(mut obj) = val.as_object().cloned() else {
        return Err(JsonRpcResponse::err(
            RpcId::Null,
            -32600,
            "invalid request: expected JSON object",
        ));
    };

    let id = match obj.remove("id") {
        None => None,
        Some(raw_id) => match RpcId::parse_request_id(raw_id) {
            Ok(valid) => Some(valid),
            Err(msg) => {
                return Err(JsonRpcResponse::err(
                    RpcId::Null,
                    -32600,
                    format!("invalid request: {msg}"),
                ));
            }
        },
    };
    let err_id = id.clone().unwrap_or(RpcId::Null);

    match obj.get("jsonrpc").and_then(Value::as_str) {
        Some("2.0") => {}
        _ => {
            return Err(JsonRpcResponse::err(
                err_id,
                -32600,
                "invalid request: jsonrpc must be \"2.0\"",
            ));
        }
    }

    let Some(method) = obj
        .get("method")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .map(str::to_owned)
    else {
        return Err(JsonRpcResponse::err(
            err_id,
            -32600,
            "invalid request: method must be a non-empty string",
        ));
    };

    let params = match obj.remove("params") {
        None => None,
        Some(p) if p.is_object() || p.is_array() => Some(p),
        Some(_) => {
            return Err(JsonRpcResponse::err(
                err_id,
                -32600,
                "invalid request: params must be an object or array when present",
            ));
        }
    };

    Ok(JsonRpcRequest { id, method, params })
}

/// Dispatch one validated JSON-RPC 2.0 MCP request; returns `None` only for valid notifications.
pub async fn handle_rpc(store: &CodeIntelStore, req: JsonRpcRequest) -> Option<JsonRpcResponse> {
    let id = req.id?;

    let resp = match req.method.as_str() {
        "initialize" => handle_initialize(id, req.params),
        "ping" => JsonRpcResponse::ok(id, json!({})),
        "tools/list" => JsonRpcResponse::ok(id, tool_definitions()),
        "tools/call" => handle_tool_call(store, id, req.params).await,
        other => JsonRpcResponse::err(id, -32601, format!("method not found: {other}")),
    };
    Some(resp)
}

fn handle_initialize(id: RpcId, params: Option<Value>) -> JsonRpcResponse {
    let Some(params_val) = params else {
        return JsonRpcResponse::err(id, -32602, "initialize requires params object");
    };
    let parsed: InitializeParams = match serde_json::from_value(params_val) {
        Ok(p) => p,
        Err(err) => {
            return JsonRpcResponse::err(id, -32602, format!("invalid initialize params: {err}"));
        }
    };
    if parsed.protocol_version.trim().is_empty()
        || parsed.client_info.name.trim().is_empty()
        || parsed.client_info.version.trim().is_empty()
    {
        return JsonRpcResponse::err(
            id,
            -32602,
            "initialize requires non-empty protocolVersion, clientInfo.name, and clientInfo.version",
        );
    }
    let _ = parsed.capabilities;
    let _ = parsed._meta;
    JsonRpcResponse::ok(
        id,
        json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": { "tools": {} },
            "serverInfo": {
                "name": "order-up-code-intel",
                "version": env!("CARGO_PKG_VERSION")
            }
        }),
    )
}

async fn handle_tool_call(
    store: &CodeIntelStore,
    id: RpcId,
    params: Option<Value>,
) -> JsonRpcResponse {
    let Some(Value::Object(mut obj)) = params else {
        return JsonRpcResponse::err(id, -32602, "tools/call params must be an object");
    };
    let Some(name) = obj
        .remove("name")
        .and_then(|v| v.as_str().map(str::to_owned))
    else {
        return JsonRpcResponse::err(id, -32602, "missing tool name");
    };
    let arguments = match obj.remove("arguments") {
        None => json!({}),
        Some(v) => v,
    };
    if let Some(meta) = obj.remove("_meta") {
        if !meta.is_object() {
            return JsonRpcResponse::err(id, -32602, "tools/call _meta must be an object");
        }
    }
    if !obj.is_empty() {
        return JsonRpcResponse::err(id, -32602, "unexpected extra fields in tools/call params");
    }

    let call = match CodeIntelToolCall::parse(&name, arguments) {
        Ok(c) => c,
        Err(msg) => return JsonRpcResponse::err(id, -32602, msg),
    };

    match call.execute(store).await {
        Ok((text, structured)) => JsonRpcResponse::ok(
            id,
            json!({
                "isError": false,
                "content": [{ "type": "text", "text": text }],
                "structuredContent": structured
            }),
        ),
        Err(err) => JsonRpcResponse::ok(
            id,
            json!({
                "isError": true,
                "content": [{ "type": "text", "text": format!("error: {err:#}") }]
            }),
        ),
    }
}

/// Serve line-delimited JSON-RPC 2.0 MCP requests over any `BufRead`/`Write` pair
/// with hard per-frame request (`MAX_REQUEST_BYTES`) and response (`MAX_RESPONSE_BYTES`) limits.
pub async fn serve_stdio_io<R: BufRead, W: Write>(
    store: &CodeIntelStore,
    mut reader: R,
    mut writer: W,
) -> Result<()> {
    let mut frame = Vec::new();
    loop {
        match read_bounded_line(&mut reader, &mut frame, MAX_REQUEST_BYTES)? {
            LineRead::Eof => break,
            LineRead::TooLong => {
                let resp = JsonRpcResponse::err(
                    RpcId::Null,
                    -32600,
                    format!("request frame exceeded {MAX_REQUEST_BYTES} byte limit"),
                );
                write_bounded_response(&mut writer, &resp)?;
                continue;
            }
            LineRead::Line => {
                let line = match std::str::from_utf8(&frame) {
                    Ok(s) => s.trim(),
                    Err(_) => {
                        let resp = JsonRpcResponse::err(
                            RpcId::Null,
                            -32700,
                            "parse error: invalid UTF-8 in request frame",
                        );
                        write_bounded_response(&mut writer, &resp)?;
                        continue;
                    }
                };
                if line.is_empty() {
                    continue;
                }
                let response = match parse_raw_rpc_line(line) {
                    Ok(req) => handle_rpc(store, req).await,
                    Err(err_resp) => Some(err_resp),
                };
                if let Some(resp) = response {
                    write_bounded_response(&mut writer, &resp)?;
                }
            }
        }
    }
    Ok(())
}

enum LineRead {
    Eof,
    Line,
    TooLong,
}

/// Read one `\n`-terminated line without ever allocating beyond `max_bytes`.
fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<LineRead> {
    buf.clear();
    let mut exceeded = false;
    let mut saw_any = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if !saw_any {
                LineRead::Eof
            } else if exceeded {
                LineRead::TooLong
            } else {
                LineRead::Line
            });
        }
        saw_any = true;
        let newline_pos = available.iter().position(|&b| b == b'\n');
        let chunk_len = newline_pos.map_or(available.len(), |pos| pos + 1);
        if !exceeded {
            if buf.len() + chunk_len <= max_bytes {
                buf.extend_from_slice(&available[..chunk_len]);
            } else {
                exceeded = true;
                buf.clear();
            }
        }
        reader.consume(chunk_len);
        if newline_pos.is_some() {
            return Ok(if exceeded {
                LineRead::TooLong
            } else {
                LineRead::Line
            });
        }
    }
}

/// Streaming serializer buffer that aborts immediately if `MAX_RESPONSE_BYTES` is exceeded.
struct BoundedBuf {
    buf: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl BoundedBuf {
    fn new(limit: usize) -> Self {
        Self {
            buf: Vec::with_capacity(limit.min(4096)),
            limit,
            exceeded: false,
        }
    }
}

impl Write for BoundedBuf {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.buf.len().saturating_add(data.len()) > self.limit {
            self.exceeded = true;
            return Err(std::io::Error::other("response byte budget exceeded"));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Serialize `resp` under `MAX_RESPONSE_BYTES` without unbounded allocation;
/// falls back to a tiny bounded error response if the payload exceeds budget.
fn write_bounded_response<W: Write>(writer: &mut W, resp: &JsonRpcResponse) -> Result<()> {
    let mut bounded = BoundedBuf::new(MAX_RESPONSE_BYTES);
    let fit = serde_json::to_writer(&mut bounded, resp).is_ok() && !bounded.exceeded;
    if fit {
        writer.write_all(&bounded.buf)?;
        writer.write_all(b"\n")?;
        writer.flush()?;
        return Ok(());
    }

    let fallback = match resp.payload {
        JsonRpcPayload::Ok { .. } => JsonRpcResponse::ok(
            resp.id.clone(),
            json!({
                "isError": true,
                "content": [{
                    "type": "text",
                    "text": format!("response exceeded {MAX_RESPONSE_BYTES} byte budget; retry with a smaller limit or narrower filter")
                }]
            }),
        ),
        JsonRpcPayload::Err { ref error } => JsonRpcResponse::err(
            resp.id.clone(),
            error.code,
            format!("error message exceeded {MAX_RESPONSE_BYTES} byte budget"),
        ),
    };
    serde_json::to_writer(&mut *writer, &fallback)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

fn check_estimated_budget(bytes: usize) -> Result<()> {
    if bytes > MAX_RESPONSE_BYTES {
        bail!("response exceeded {MAX_RESPONSE_BYTES} byte budget; retry with a smaller limit or narrower filter");
    }
    Ok(())
}

fn estimate_symbol_summary_bytes(item: &SymbolSummary) -> usize {
    item.symbol.len()
        + item.package.len()
        + item.version.len()
        + item.name.len()
        + item.kind.len()
        + item.signature.len()
        + item.file.as_deref().map_or(0, str::len)
        + 128
}

fn ensure_symbol_list_fits_budget(list: &BoundedList<SymbolSummary>) -> Result<()> {
    let mut est = 256usize;
    for item in &list.items {
        // Account for both text rendering and structured JSON copy.
        est = est.saturating_add(estimate_symbol_summary_bytes(item).saturating_mul(2));
        check_estimated_budget(est)?;
    }
    Ok(())
}

fn ensure_symbol_lookup_fits_budget(lookup: &SymbolLookup) -> Result<()> {
    let est = match lookup {
        SymbolLookup::NotFound(m) => m.symbol.len().saturating_mul(2).saturating_add(256),
        SymbolLookup::Ambiguous(amb) => {
            let mut total = amb.query.len().saturating_mul(2).saturating_add(256);
            for c in &amb.candidates {
                total = total.saturating_add(estimate_symbol_summary_bytes(c).saturating_mul(2));
                check_estimated_budget(total)?;
            }
            total
        }
        SymbolLookup::Found(d) => {
            let impl_bytes: usize = d.implements.iter().map(String::len).sum();
            let td_bytes: usize = d.type_definitions.iter().map(String::len).sum();
            let freshness_bytes = match &d.freshness {
                crate::model::FileFreshness::Fresh(f) => f.indexed_sha256.len(),
                crate::model::FileFreshness::Modified(m) => {
                    m.indexed_sha256.len() + m.current_sha256.len()
                }
                crate::model::FileFreshness::Deleted(del) => del.indexed_sha256.len(),
                crate::model::FileFreshness::Unchecked(u) => u.reason.len(),
            };
            (d.symbol.len()
                + d.package.len()
                + d.version.len()
                + d.name.len()
                + d.kind.len()
                + d.signature.len()
                + d.docs.len()
                + d.enclosing_symbol.as_deref().map_or(0, str::len)
                + d.file.as_deref().map_or(0, str::len)
                + impl_bytes
                + td_bytes
                + freshness_bytes)
                .saturating_mul(2)
                .saturating_add(512)
        }
    };
    check_estimated_budget(est)
}

fn ensure_reference_list_fits_budget(list: &BoundedList<ReferenceHit>) -> Result<()> {
    let mut est = 256usize;
    for hit in &list.items {
        let item_bytes = hit.symbol.len()
            + hit.from_symbol.as_deref().map_or(0, str::len)
            + hit.file.as_deref().map_or(0, str::len)
            + 96;
        est = est.saturating_add(item_bytes.saturating_mul(2));
        check_estimated_budget(est)?;
    }
    Ok(())
}

fn ensure_status_fits_budget(report: &IndexStatusReport) -> Result<()> {
    let mut est = 256usize;
    for db in &report.databases {
        let bytes = db.db_role.len()
            + db.scope.len()
            + db.git_sha.len()
            + db.lockfile_sha.len()
            + db.tool_name.len()
            + db.tool_version.len()
            + db.indexed_at.len()
            + 128;
        est = est.saturating_add(bytes.saturating_mul(2));
        check_estimated_budget(est)?;
    }
    for path in &report.stale_files_sample {
        est = est.saturating_add(path.len().saturating_mul(2).saturating_add(16));
        check_estimated_budget(est)?;
    }
    Ok(())
}

fn push_bounded(out: &mut String, piece: &str) -> Result<()> {
    if out.len().saturating_add(piece.len()) > MAX_RESPONSE_BYTES {
        bail!("formatted text exceeded {MAX_RESPONSE_BYTES} byte budget; retry with a smaller limit or narrower filter");
    }
    out.push_str(piece);
    Ok(())
}

fn format_symbol_list(list: &BoundedList<SymbolSummary>) -> Result<String> {
    if list.items.is_empty() {
        return Ok("0 matches".to_owned());
    }
    let approx = if list.total_is_approximate { "~" } else { "" };
    let mut out = format!(
        "{} shown of {}{} matched{}",
        list.items.len(),
        approx,
        list.total_matched,
        if list.stale_hits > 0 {
            format!(" ({} stale)", list.stale_hits)
        } else {
            String::new()
        }
    );
    for item in &list.items {
        let loc = match (&item.file, item.line) {
            (Some(f), Some(l)) => format!(" ({f}:{l})"),
            (Some(f), None) => format!(" ({f})"),
            _ => String::new(),
        };
        let stale = if item.stale { " [STALE]" } else { "" };
        push_bounded(
            &mut out,
            &format!(
                "\n- [{}] {} {} :: {}{}{}",
                item.scope.as_str(),
                item.package,
                item.kind,
                item.signature,
                loc,
                stale
            ),
        )?;
    }
    if let Some(next) = list.next_offset {
        push_bounded(
            &mut out,
            &format!("\n(truncated; pass offset={next} for more)"),
        )?;
    }
    Ok(out)
}

fn format_symbol_lookup(lookup: &SymbolLookup) -> Result<String> {
    match lookup {
        SymbolLookup::Found(detail) => format_symbol_detail(detail),
        SymbolLookup::NotFound(missing) => Ok(format!("symbol not found: {}", missing.symbol)),
        SymbolLookup::Ambiguous(amb) => {
            let mut out = format!(
                "ambiguous symbol '{}' ({} candidates; pass an exact SCIP symbol ID):",
                amb.query,
                amb.candidates.len()
            );
            for c in &amb.candidates {
                push_bounded(
                    &mut out,
                    &format!(
                        "\n- [{}] {} {} :: {}",
                        c.scope.as_str(),
                        c.package,
                        c.kind,
                        c.symbol
                    ),
                )?;
            }
            Ok(out)
        }
    }
}

fn format_symbol_detail(detail: &SymbolDetail) -> Result<String> {
    let mut out = String::new();
    push_bounded(
        &mut out,
        &format!(
            "{} [{}] {} ({})\nID: {}",
            detail.name,
            detail.scope.as_str(),
            detail.kind,
            detail.package,
            detail.symbol
        ),
    )?;
    if let Some(file) = &detail.file {
        let pos = match (detail.line, detail.col) {
            (Some(l), Some(c)) => format!("{file}:{l}:{c}"),
            (Some(l), None) => format!("{file}:{l}"),
            _ => file.clone(),
        };
        push_bounded(&mut out, &format!("\nLocation: {pos}"))?;
    }
    if let Some(note) = detail.freshness.short_note() {
        push_bounded(&mut out, &format!("\nWarning: {note}"))?;
    }
    if !detail.signature.is_empty() {
        push_bounded(&mut out, &format!("\nSignature: {}", detail.signature))?;
    }
    if !detail.implements.is_empty() {
        push_bounded(
            &mut out,
            &format!("\nImplements: {}", detail.implements.join(", ")),
        )?;
    }
    if !detail.docs.is_empty() {
        push_bounded(&mut out, &format!("\n\n{}", detail.docs))?;
    }
    Ok(out)
}

fn format_reference_list(list: &BoundedList<ReferenceHit>) -> Result<String> {
    if list.items.is_empty() {
        return Ok("0 matches".to_owned());
    }
    let approx = if list.total_is_approximate { "~" } else { "" };
    let mut out = format!(
        "{} shown of {}{} matched",
        list.items.len(),
        approx,
        list.total_matched
    );
    for hit in &list.items {
        let loc = match (&hit.file, hit.line, hit.col) {
            (Some(f), Some(l), Some(c)) => format!("{f}:{l}:{c}"),
            (Some(f), Some(l), None) => format!("{f}:{l}"),
            (Some(f), None, _) => f.clone(),
            _ => "<external>".to_owned(),
        };
        let from = hit
            .from_symbol
            .as_deref()
            .map(|s| format!(" from {s}"))
            .unwrap_or_default();
        let stale = if hit.stale { " [STALE]" } else { "" };
        push_bounded(&mut out, &format!("\n- {loc}{from}{stale}"))?;
    }
    if let Some(next) = list.next_offset {
        push_bounded(
            &mut out,
            &format!("\n(truncated; pass offset={next} for more)"),
        )?;
    }
    Ok(out)
}

fn format_status(report: &IndexStatusReport) -> Result<String> {
    let mut out = format!(
        "mounted={} repo_checked={} stale_files={}",
        report.databases.len(),
        report.repo_root_checked,
        report.stale_files_count
    );
    for db in &report.databases {
        push_bounded(
            &mut out,
            &format!(
                "\n- {} (scope={}, git={}, lock={}, files={}, symbols={}, edges={})",
                db.db_role,
                db.scope,
                if db.git_sha.is_empty() {
                    "-"
                } else {
                    &db.git_sha
                },
                if db.lockfile_sha.is_empty() {
                    "-"
                } else {
                    &db.lockfile_sha
                },
                db.files_count,
                db.symbols_count,
                db.edges_count
            ),
        )?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::IndexScope;
    use crate::scip::{
        ScipDocument, ScipIndex, ScipOccurrence, ScipSignature, ScipSymbolInformation, SourceSpan,
    };
    use crate::store::{BuildMetadata, IndexBuilder, NoopFreshnessChecker};
    use std::io::Cursor;

    #[tokio::test]
    async fn stdio_mcp_validates_mcp_2024_11_05_envelopes_meta_and_null_fields() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("code-intel.sqlite");
        let builder = IndexBuilder::create_for(
            &db,
            BuildMetadata {
                scope: IndexScope::Workspace,
                git_sha: "abc1234".to_owned(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        builder
            .ingest_scip(&ScipIndex {
                metadata: None,
                documents: vec![ScipDocument {
                    relative_path: "src/lib.rs".to_owned(),
                    language: "rust".to_owned(),
                    position_encoding: 1,
                    occurrences: vec![ScipOccurrence {
                        typed_range: Some(SourceSpan {
                            start_line: 3,
                            start_col: 0,
                            end_line: 3,
                            end_col: 8,
                        }),
                        symbol: "rust-analyzer cargo demo 0.1.0 greet().".to_owned(),
                        symbol_roles: ScipOccurrence::ROLE_DEFINITION,
                        ..Default::default()
                    }],
                    symbols: vec![ScipSymbolInformation {
                        symbol: "rust-analyzer cargo demo 0.1.0 greet().".to_owned(),
                        documentation: vec!["Says hello.".to_owned()],
                        relationships: vec![],
                        kind: 17,
                        display_name: "greet".to_owned(),
                        signature_documentation: Some(ScipSignature {
                            language: "rust".to_owned(),
                            text: "pub fn greet(name: &str) -> String".to_owned(),
                        }),
                        enclosing_symbol: String::new(),
                    }],
                }],
                external_symbols: vec![],
            })
            .await
            .unwrap()
            .finalize(&db)
            .await
            .unwrap();

        let store = CodeIntelStore::open(&db, None, Box::new(NoopFreshnessChecker))
            .await
            .unwrap();

        let oversized_id = "x".repeat(MAX_RPC_ID_BYTES + 1);
        let input = [
            // 0. Valid initialize (with clientInfo.version and _meta)
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": { "name": "test-client", "version": "1.0" },
                    "_meta": { "progressToken": 1 }
                }
            })
            .to_string(),
            // (suppressed) Valid notification (absent id)
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}).to_string(),
            // 1. Explicit `"id": null` -> rejected as invalid MCP request ID (-32600, NOT suppressed!)
            json!({"jsonrpc":"2.0","id":null,"method":"ping"}).to_string(),
            // 2. Fractional float id -> rejected (-32600)
            json!({"jsonrpc":"2.0","id":1.5,"method":"ping"}).to_string(),
            // 3. Oversized string id -> rejected (-32600) with id=null
            json!({"jsonrpc":"2.0","id":oversized_id,"method":"ping"}).to_string(),
            // 4. Malformed JSON syntax -> -32700
            "{not valid json".to_owned(),
            // 5. Initialize missing clientInfo.version -> -32602
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": { "name": "test-client" }
                }
            })
            .to_string(),
            // 6. Explicit null optional field `package: null` -> -32602
            json!({"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"search_symbols","arguments":{"query":"greet","package":null}}}).to_string(),
            // 7. Explicit null optional field `module: null` -> -32602
            json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"list_package_api","arguments":{"package":"demo","module":null}}}).to_string(),
            // 8. Valid tools/call carrying standard MCP `_meta` and omitted optional fields
            json!({"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"search_symbols","arguments":{"query":"greet"},"_meta":{"progressToken":"p1"}}}).to_string(),
        ]
        .join("\n")
            + "\n";

        let mut out = Vec::new();
        serve_stdio_io(&store, Cursor::new(input.as_bytes()), &mut out)
            .await
            .unwrap();

        let lines: Vec<Value> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 9);
        assert_eq!(
            lines[0]["result"]["serverInfo"]["name"],
            "order-up-code-intel"
        );
        assert_eq!(lines[1]["error"]["code"], -32600);
        assert_eq!(lines[2]["error"]["code"], -32600);
        assert_eq!(lines[3]["error"]["code"], -32600);
        assert!(lines[3]["id"].is_null());
        assert_eq!(lines[4]["error"]["code"], -32700);
        assert_eq!(lines[5]["error"]["code"], -32602);
        assert_eq!(lines[6]["error"]["code"], -32602);
        assert_eq!(lines[7]["error"]["code"], -32602);
        assert_eq!(lines[8]["result"]["isError"], false);
        assert_eq!(
            lines[8]["result"]["structuredContent"]["items"][0]["name"],
            "greet"
        );
    }

    #[tokio::test]
    async fn rejects_oversized_request_frame_without_allocating() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("empty.sqlite");
        IndexBuilder::create_for(&db, BuildMetadata::default())
            .await
            .unwrap()
            .finalize(&db)
            .await
            .unwrap();
        let store = CodeIntelStore::open(&db, None, Box::new(NoopFreshnessChecker))
            .await
            .unwrap();

        let mut huge = vec![b'a'; MAX_REQUEST_BYTES + 128];
        huge.push(b'\n');
        let mut out = Vec::new();
        serve_stdio_io(&store, Cursor::new(huge), &mut out)
            .await
            .unwrap();
        let resp: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(resp["error"]["code"], -32600);
        assert!(out.len() <= MAX_RESPONSE_BYTES);
    }

    #[test]
    fn bounded_writer_caps_oversized_ok_and_error_responses_preserving_id() {
        let big_ok = JsonRpcResponse::ok(
            RpcId::Number(42.into()),
            json!({ "blob": "a".repeat(MAX_RESPONSE_BYTES + 2048) }),
        );
        let mut ok_wire = Vec::new();
        write_bounded_response(&mut ok_wire, &big_ok).unwrap();
        assert!(ok_wire.len() <= MAX_RESPONSE_BYTES);
        let ok_lines: Vec<&str> = std::str::from_utf8(&ok_wire).unwrap().lines().collect();
        assert_eq!(ok_lines.len(), 1);
        let ok_json: Value = serde_json::from_str(ok_lines[0]).unwrap();
        assert_eq!(ok_json["id"], 42);
        assert_eq!(ok_json["result"]["isError"], true);

        let big_err = JsonRpcResponse::err(
            RpcId::String("req-err-1".to_owned()),
            -32602,
            "b".repeat(MAX_RESPONSE_BYTES + 2048),
        );
        let mut err_wire = Vec::new();
        write_bounded_response(&mut err_wire, &big_err).unwrap();
        assert!(err_wire.len() <= MAX_RESPONSE_BYTES);
        let err_lines: Vec<&str> = std::str::from_utf8(&err_wire).unwrap().lines().collect();
        assert_eq!(err_lines.len(), 1);
        let err_json: Value = serde_json::from_str(err_lines[0]).unwrap();
        assert_eq!(err_json["id"], "req-err-1");
        assert_eq!(err_json["error"]["code"], -32602);
    }
}
