//! Strictly read-only MCP (Model Context Protocol) JSON-RPC 2.0 endpoint for
//! Paseo Personal Assistant & Buzz agents.
//!
//! Exposes the 5 read-only tools specified in LAB-110, enforcing fail-closed
//! caller `allowed_repos` on every call:
//! - `fleet_digest`
//! - `active_work`
//! - `company_usage`
//! - `test_health`
//! - `land_queue_status`

use order_up_core::digest::{clamp_window_hours, FleetAnalyticsWindow};
use order_up_core::test_health::{test_name_matches, TestHealthStatus};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::auth::CallerIdentity;
use crate::engine::FleetEngine;
use crate::warehouse::AnalyticsError;

#[derive(Debug, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Serialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: &'static str,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
}

impl JsonRpcResponse {
    fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: Some(result),
            error: None,
        }
    }

    fn err(id: Value, code: i32, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
            }),
        }
    }
}

/// Returns the static MCP tool descriptor list for `tools/list`.
pub fn tool_definitions() -> Value {
    json!({
        "tools": [
            {
                "name": "fleet_digest",
                "description": "Rolling company activity summary across authorized repositories (non-sensitive runs, Land Queue, Test Health, and replica freshness).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "hours": { "type": "integer", "minimum": 1, "maximum": 168, "description": "Lookback window in hours (default 24)." }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "active_work",
                "description": "Live in-flight runs and open PRs across developers in authorized repositories to help avoid duplicate work.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "repository": { "type": "string", "description": "Optional owner/repo filter (must be in caller allowed_repos)." }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "company_usage",
                "description": "DuckDB company-wide velocity, shipping throughput, station cycle times, model review and verifier recovery metrics, cross-host eval scorecards, and self-correction repeat-violation hotspots.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "window": { "type": "string", "enum": ["24h", "7d", "30d", "90d"], "description": "Analytics window (default 24h)." },
                        "repository": { "type": "string", "description": "Optional owner/repo filter (must be in caller allowed_repos)." },
                        "developer": { "type": "string", "description": "Optional developer ID filter." },
                        "provider": { "type": "string", "description": "Exact provider filter for models and recovery." },
                        "model": { "type": "string", "description": "Exact model filter for models and recovery." }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "test_health",
                "description": "Org-wide flaky and broken test verdicts aggregated across all developers' runs in authorized repositories.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "repository": { "type": "string", "description": "Optional owner/repo filter (must be in caller allowed_repos)." },
                        "query": { "type": "string", "description": "Optional test name or wildcard pattern (e.g. *auth*)." },
                        "status": { "type": "string", "enum": ["flaky", "broken", "healthy", "unknown"] }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "land_queue_status",
                "description": "Active and recent Land Queue entries across authorized repositories.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "repository": { "type": "string", "description": "Optional owner/repo filter (must be in caller allowed_repos)." },
                        "active_only": { "type": "boolean", "description": "When true, return only currently active Land Queue items." }
                    },
                    "additionalProperties": false
                }
            }
        ]
    })
}

/// Dispatches one authenticated JSON-RPC 2.0 MCP call against [`FleetEngine`].
pub async fn handle_mcp_request(
    engine: &FleetEngine,
    caller: &CallerIdentity,
    req: JsonRpcRequest,
) -> JsonRpcResponse {
    let id = req.id.unwrap_or(Value::Null);
    if req.jsonrpc != "2.0" {
        return JsonRpcResponse::err(id, -32600, "invalid JSON-RPC version");
    }

    match req.method.as_str() {
        "initialize" => JsonRpcResponse::ok(
            id,
            json!({
                "protocolVersion": "2025-03-26",
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "order-up-fleet",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        ),
        "notifications/initialized" | "ping" => JsonRpcResponse::ok(id, json!({})),
        "tools/list" => JsonRpcResponse::ok(id, tool_definitions()),
        "tools/call" => {
            let name = req.params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = req
                .params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match call_tool(engine, caller, name, &args).await {
                Ok(payload) => {
                    let text = serde_json::to_string_pretty(&payload)
                        .unwrap_or_else(|_| payload.to_string());
                    JsonRpcResponse::ok(
                        id,
                        json!({
                            "content": [{ "type": "text", "text": text }],
                            "structuredContent": payload,
                            "isError": false
                        }),
                    )
                }
                Err((code, msg)) => JsonRpcResponse::err(id, code, msg),
            }
        }
        other => JsonRpcResponse::err(id, -32601, format!("unknown MCP method `{other}`")),
    }
}

fn validate_optional_repo(
    caller: &CallerIdentity,
    args: &Value,
) -> std::result::Result<Option<String>, (i32, String)> {
    let Some(raw) = args.get("repository").and_then(Value::as_str) else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if !caller.allows_repo(trimmed) {
        return Err((
            -32003,
            format!("repository `{trimmed}` is not authorized for caller"),
        ));
    }
    Ok(Some(trimmed.to_owned()))
}

async fn call_tool(
    engine: &FleetEngine,
    caller: &CallerIdentity,
    name: &str,
    args: &Value,
) -> std::result::Result<Value, (i32, String)> {
    match name {
        "fleet_digest" => {
            let hours = clamp_window_hours(
                args.get("hours")
                    .and_then(Value::as_u64)
                    .map(|v| v.min(u32::MAX as u64) as u32),
            );
            let snap = engine.snapshot_for(caller, hours).await;
            serde_json::to_value(snap).map_err(|e| (-32603, e.to_string()))
        }
        "active_work" => {
            let repo_filter = validate_optional_repo(caller, args)?;
            let snap = engine.snapshot_for(caller, 24).await;
            let active_items: Vec<_> = snap
                .digest
                .items
                .into_iter()
                .filter(|item| {
                    (item.active || item.needs_you || item.stage == "pr_open")
                        && repo_filter.as_deref().is_none_or(|rf| {
                            item.repository
                                .as_deref()
                                .is_some_and(|r| r.eq_ignore_ascii_case(rf))
                        })
                })
                .collect();
            Ok(json!({
                "observed_at": snap.observed_at,
                "active_count": active_items.len(),
                "items": active_items,
                "replicas": snap.replicas,
            }))
        }
        "company_usage" => {
            let window = FleetAnalyticsWindow::parse(args.get("window").and_then(Value::as_str))
                .ok_or_else(|| {
                    (
                        -32602,
                        "invalid `window` (expected one of 24h, 7d, 30d, 90d)".to_owned(),
                    )
                })?;
            let repo_filter = validate_optional_repo(caller, args)?;
            let dev_filter = args
                .get("developer")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
            let mut analytics = engine
                .analytics_for(caller, window, repo_filter, dev_filter)
                .await
                .map_err(|e| match e {
                    AnalyticsError::ForbiddenRepo(r) => {
                        (-32003, format!("repository `{r}` is not authorized"))
                    }
                    AnalyticsError::ForbiddenDeveloper => {
                        (-32003, "developer is not authorized".into())
                    }
                    AnalyticsError::Internal(_) => (-32603, "analytics unavailable".into()),
                })?;
            analytics.filter_agent_metrics(
                args.get("provider").and_then(Value::as_str),
                args.get("model").and_then(Value::as_str),
            );
            serde_json::to_value(analytics).map_err(|e| (-32603, e.to_string()))
        }
        "test_health" => {
            let repo_filter = validate_optional_repo(caller, args)?;
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let status_filter = match args.get("status").and_then(Value::as_str) {
                Some(raw) => Some(
                    TestHealthStatus::parse(raw)
                        .ok_or_else(|| (-32602, format!("invalid status `{raw}`")))?,
                ),
                None => None,
            };
            let snap = engine.snapshot_for(caller, 24).await;
            let tests: Vec<_> = snap
                .test_health
                .tests
                .into_iter()
                .filter(|t| {
                    repo_filter
                        .as_deref()
                        .is_none_or(|rf| t.repository.eq_ignore_ascii_case(rf))
                        && query.is_none_or(|q| test_name_matches(q, &t.test_name))
                        && status_filter.is_none_or(|st| t.health_status == st)
                })
                .collect();
            Ok(json!({
                "observed_at": snap.observed_at,
                "window_days": snap.test_health.window_days,
                "count": tests.len(),
                "tests": tests,
            }))
        }
        "land_queue_status" => {
            let repo_filter = validate_optional_repo(caller, args)?;
            let active_only = args
                .get("active_only")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let snap = engine.snapshot_for(caller, 24).await;
            let items: Vec<_> = snap
                .land_queue
                .into_iter()
                .filter(|lq| {
                    (!active_only || lq.state.is_active())
                        && repo_filter
                            .as_deref()
                            .is_none_or(|rf| lq.repository.eq_ignore_ascii_case(rf))
                })
                .collect();
            Ok(json!({
                "observed_at": snap.observed_at,
                "count": items.len(),
                "items": items,
            }))
        }
        other => Err((-32602, format!("unknown read-only MCP tool `{other}`"))),
    }
}
