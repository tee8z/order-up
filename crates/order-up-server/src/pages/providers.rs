//! Providers, routing assignments (Coding, Review, Advisor, Recon), and inline model scorecards (`/providers`).

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::Response;
use maud::{html, Markup};
use order_up_core::evals::ModelPerformanceRow;
use order_up_webkit::components::{empty_state, ref_badge, signal_chip, Tone};
use order_up_webkit::NavItem;
use serde_json::Value;

use crate::actor::Actor;
use crate::api::compute_model_performance_report;
use crate::pages::render_view;
use crate::state::AppState;

fn strip_ascii_prefix_ci<'a>(raw: &'a str, prefix: &str) -> Option<&'a str> {
    let bytes = prefix.len();
    if raw.len() >= bytes
        && raw.is_char_boundary(bytes)
        && raw[..bytes].eq_ignore_ascii_case(prefix)
    {
        Some(raw[bytes..].trim())
    } else {
        None
    }
}

fn normalized_provider_name(provider: &str, label: Option<&str>) -> String {
    if let Some(raw) = label.map(str::trim).filter(|s| !s.is_empty()) {
        let stripped = strip_ascii_prefix_ci(raw, "kitchen ")
            .or_else(|| strip_ascii_prefix_ci(raw, "order up "))
            .or_else(|| strip_ascii_prefix_ci(raw, "order-up "))
            .or_else(|| strip_ascii_prefix_ci(raw, "orderup "))
            .unwrap_or(raw);
        if !stripped.is_empty() {
            return stripped.to_owned();
        }
    }
    let bare = provider
        .trim()
        .strip_prefix("kitchen-")
        .unwrap_or(provider.trim());
    match bare.to_ascii_lowercase().as_str() {
        "antigravity" => "Antigravity".to_owned(),
        "claude" => "Claude".to_owned(),
        "codex" => "Codex".to_owned(),
        "copilot" => "GitHub Copilot".to_owned(),
        "gemini" => "Gemini".to_owned(),
        "grok" => "Grok".to_owned(),
        "maple" => "Maple".to_owned(),
        "opencode" => "OpenCode".to_owned(),
        "openrouter" => "OpenRouter".to_owned(),
        _ => bare.to_owned(),
    }
}

fn provider_family_badge(provider: &str, info: Option<&Value>, is_catalog: bool) -> Option<String> {
    let bare = provider
        .trim()
        .strip_prefix("kitchen-")
        .unwrap_or(provider.trim());
    if bare.eq_ignore_ascii_case("openrouter") {
        return Some("Multi-vendor".to_owned());
    }
    let adapter = info
        .and_then(|v| v.get("adapter"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if is_catalog && adapter.eq_ignore_ascii_case("opencode") {
        return Some("Multi-vendor".to_owned());
    }
    let fam = info
        .and_then(|v| v.get("family"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match fam.map(|s| s.to_ascii_lowercase()).as_deref() {
        Some("anthropic") => Some("Anthropic".to_owned()),
        Some("openai") => Some("OpenAI".to_owned()),
        Some("google") => Some("Google · Gemini".to_owned()),
        Some("moonshotai") => Some("Moonshot AI".to_owned()),
        Some("x-ai") | Some("xai") => Some("xAI".to_owned()),
        Some(_) => fam.map(ToOwned::to_owned),
        None if adapter.eq_ignore_ascii_case("antigravity")
            || adapter.eq_ignore_ascii_case("gemini") =>
        {
            Some("Google · Gemini".to_owned())
        }
        None if adapter.eq_ignore_ascii_case("grok") => Some("xAI".to_owned()),
        None => None,
    }
}

fn status_chip(status: &str) -> Markup {
    match status {
        "available" => signal_chip(Tone::Done, "Ready on builder"),
        "error" => signal_chip(Tone::Stopped, "Error on builder"),
        "disabled" => signal_chip(Tone::Decision, "Disabled in Paseo"),
        "unavailable" => signal_chip(Tone::Decision, "Unavailable"),
        "not_registered" => signal_chip(Tone::Decision, "Not registered"),
        _ => signal_chip(Tone::Idle, "Enrolled"),
    }
}

fn find_perf<'a>(
    rows: &'a [ModelPerformanceRow],
    provider: &str,
    model: Option<&str>,
) -> Option<&'a ModelPerformanceRow> {
    let provider = provider.trim();
    let model = model?.trim();
    if provider.is_empty() || model.is_empty() {
        return None;
    }
    let bare = provider.strip_prefix("kitchen-").unwrap_or(provider);
    let isolated = format!("kitchen-{bare}");
    rows.iter()
        .find(|r| r.provider.eq_ignore_ascii_case(provider) && r.model.eq_ignore_ascii_case(model))
        .or_else(|| {
            rows.iter().find(|r| {
                r.model.eq_ignore_ascii_case(model)
                    && (r.provider.eq_ignore_ascii_case(bare)
                        || r.provider.eq_ignore_ascii_case(&isolated))
            })
        })
}

fn render_assignment_card(
    title: &str,
    actor: Option<&Value>,
    error: Option<&str>,
    pinned: Option<&str>,
    policy_note: Option<String>,
) -> Markup {
    let card_cls = if error.is_some() {
        "item-card stopped"
    } else if actor.is_some() {
        "item-card moving"
    } else {
        "item-card waiting"
    };
    html! {
        article class=(card_cls) {
            div class="row-between" {
                span class="section-title" { (title) }
                @if pinned.is_some() {
                    span class="pass-tag" { "PINNED" }
                }
            }
            @if let Some(a) = actor {
                @let prov = a.get("provider").and_then(Value::as_str).unwrap_or("");
                @let label = a.get("label").and_then(Value::as_str);
                @let model = a.get("model").and_then(Value::as_str).unwrap_or("");
                @let fam = a.get("family").and_then(Value::as_str);
                @let ind = a.get("independence").and_then(Value::as_str);
                strong { (normalized_provider_name(prov, label)) }
                div class="mono small" { (model) }
                div class="muted small" {
                    @if let Some(f) = fam { "family " (f) }
                    @if let Some(i) = ind { " · " (i) }
                    @if let Some(note) = &policy_note { " · " (note) }
                }
            } @else if let Some(err) = error {
                strong { "Unavailable" }
                p class="muted small" { (err) }
            } @else {
                strong { "Not configured" }
                @if let Some(note) = &policy_note {
                    p class="muted small" { (note) }
                }
            }
        }
    }
}

fn render_connection_chips(conn: &Value) -> Markup {
    let auth_state = conn
        .get("auth")
        .and_then(|v| v.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("missing");
    let auth_chip = match auth_state {
        "connected" => signal_chip(Tone::Done, "Auth: connected"),
        "awaiting_user" => signal_chip(Tone::Decision, "Auth: awaiting sign-in"),
        "locked" => signal_chip(Tone::Decision, "Auth: locked"),
        "expired" => signal_chip(Tone::Stopped, "Auth: reconnect required"),
        _ => signal_chip(Tone::Idle, "Auth: missing"),
    };
    let ver_obj = conn.get("verification").and_then(Value::as_object);
    let ver_state = ver_obj
        .and_then(|v| v.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("never_checked");
    let ver_chip = match ver_state {
        "passed" => signal_chip(Tone::Done, "Coding: verified"),
        "running" => signal_chip(Tone::Decision, "Coding: verifying"),
        "failed" => {
            let saved = ver_obj
                .and_then(|v| v.get("credential_saved"))
                .and_then(Value::as_bool)
                .unwrap_or(true);
            signal_chip(
                Tone::Stopped,
                if saved {
                    "Credential saved; verification failed"
                } else {
                    "Coding: verification failed"
                },
            )
        }
        _ => signal_chip(Tone::Idle, "Coding: unverified"),
    };
    let usage_state = conn
        .get("usage")
        .and_then(|v| v.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("unsupported");
    let usage_chip = match usage_state {
        "fresh" => signal_chip(Tone::Done, "Usage: connected"),
        "stale" => signal_chip(Tone::Decision, "Usage: stale"),
        "rate_limited" => signal_chip(Tone::Decision, "Usage: rate limited"),
        "needs_authorization" => signal_chip(Tone::Decision, "Usage: connect"),
        "insufficient_scope" => signal_chip(Tone::Decision, "Usage: scope required"),
        "unavailable" => signal_chip(Tone::Decision, "Usage: unavailable"),
        _ => signal_chip(Tone::Idle, "Usage: unsupported"),
    };
    html! {
        div class="meta-row small" {
            (auth_chip)
            (ver_chip)
            (usage_chip)
        }
    }
}

fn render_providers_page(
    snapshot: &Value,
    agents: &Value,
    read_only: bool,
    perf_rows: &[ModelPerformanceRow],
) -> Markup {
    let host_mode = snapshot
        .get("host_mode")
        .and_then(Value::as_str)
        .unwrap_or("local_builder");
    let usage_stale = snapshot
        .get("usage_stale")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let connections_by_id: std::collections::BTreeMap<&str, &Value> = snapshot
        .get("connections")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|c| Some((c.get("provider_id")?.as_str()?, c)))
                .collect()
        })
        .unwrap_or_default();
    let usage_reports: Vec<&Value> = snapshot
        .get("usage_reports")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().collect())
        .unwrap_or_default();
    let order: Vec<&str> = agents
        .get("order")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let disabled: Vec<&str> = agents
        .get("disabled")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let catalog_providers: Vec<&str> = agents
        .get("catalog_providers")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let provider_info = agents.get("provider_info").and_then(Value::as_object);
    let pinned_models = agents.get("pinned_models").and_then(Value::as_object);
    let catalog_models = agents.get("catalog_models").and_then(Value::as_object);
    let builder_providers: Vec<&Value> = agents
        .get("builder_providers")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|v| !v.get("isolated").and_then(Value::as_bool).unwrap_or(false))
                .collect()
        })
        .unwrap_or_default();

    let advisor_policy_note = agents
        .get("advisor_policy")
        .and_then(Value::as_object)
        .map(|ap| {
            if ap.get("enabled").and_then(Value::as_bool).unwrap_or(false) {
                let max_calls = ap.get("max_calls").and_then(Value::as_u64).unwrap_or(0);
                let checkpoints: Vec<&str> = ap
                    .get("checkpoints")
                    .and_then(Value::as_array)
                    .map(|a| a.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                if checkpoints.is_empty() {
                    format!("max {max_calls} calls")
                } else {
                    format!("max {max_calls} calls · {}", checkpoints.join(", "))
                }
            } else {
                "Disabled in policy".to_owned()
            }
        });
    let recon_policy_note = agents
        .get("recon_policy")
        .and_then(Value::as_object)
        .map(|rp| {
            if rp.get("enabled").and_then(Value::as_bool).unwrap_or(false) {
                "Enabled before planning".to_owned()
            } else {
                "Disabled in policy".to_owned()
            }
        });

    html! {
        div class="page-head" {
            div {
                h1 { "Providers & model routing" }
                p class="subtitle" {
                    "Choose a Line Cook for coding and a Sous Chef from a different model family for independent review."
                }
            }
            a class="btn" href="/evals" { "View full Evals scorecard →" }
        }

        @if host_mode == "ghost_kitchen_remote" {
            div class="banner info" {
                "Ghost Kitchen remote host mode — hosted provider accounts are connected and renewed in Ghost Kitchen Setup."
            }
        }

        @if read_only {
            div class="banner info" {
                "Read-only snapshot from SQLite. Open Paseo's Providers tab on the live host to change routing or refresh catalogs."
            }
        }

        section class="section" {
            h2 class="section-title" { "01 · Active routing assignments" }
            div class="grid-cards" {
                (render_assignment_card(
                    "Line Cook",
                    agents.get("effective_coder").filter(|v| !v.is_null()),
                    agents.get("effective_coder_error").and_then(Value::as_str),
                    agents.get("coder").and_then(Value::as_str),
                    None,
                ))
                (render_assignment_card(
                    "Sous Chef",
                    agents.get("effective_reviewer").filter(|v| !v.is_null()),
                    agents.get("effective_reviewer_error").and_then(Value::as_str),
                    agents.get("reviewer").and_then(Value::as_str),
                    None,
                ))
                (render_assignment_card(
                    "Cross-Provider Advisor",
                    agents.get("effective_advisor").filter(|v| !v.is_null()),
                    agents.get("effective_advisor_error").and_then(Value::as_str),
                    agents.get("advisor").and_then(Value::as_str),
                    advisor_policy_note,
                ))
                (render_assignment_card(
                    "Codebase Recon",
                    agents.get("effective_recon").filter(|v| !v.is_null()),
                    agents.get("effective_recon_error").and_then(Value::as_str),
                    agents.get("recon").and_then(Value::as_str),
                    recon_policy_note,
                ))
            }
        }

        section class="section" {
            h2 class="section-title" { "02 · Order up providers (" (order.len()) ")" }
            @if order.is_empty() {
                (empty_state(
                    "No providers configured yet",
                    "Configure enrolled providers in agents.toml and start the controller to populate provider assignments."
                ))
            } @else {
                div class="grid-cards single" {
                    @for (idx, provider) in order.iter().enumerate() {
                        @let info = provider_info.and_then(|m| m.get(*provider));
                        @let is_disabled = disabled.contains(provider);
                        @let is_catalog = catalog_providers.contains(provider);
                        @let status = info.and_then(|v| v.get("status")).and_then(Value::as_str).unwrap_or("unknown");
                        @let label = info.and_then(|v| v.get("label")).and_then(Value::as_str);
                        @let error_detail = info.and_then(|v| v.get("error_detail")).and_then(Value::as_str);
                        @let coding_model = info.and_then(|v| v.get("coding_model")).and_then(Value::as_str);
                        @let review_model = info.and_then(|v| v.get("review_model")).and_then(Value::as_str);
                        @let advisor_model = info.and_then(|v| v.get("advisor_model")).and_then(Value::as_str);
                        @let family = provider_family_badge(provider, info, is_catalog);
                        @let perf = find_perf(perf_rows, provider, coding_model);
                        @let pinned: Vec<&str> = pinned_models
                            .and_then(|m| m.get(*provider))
                            .and_then(Value::as_array)
                            .map(|a| a.iter().filter_map(Value::as_str).collect())
                            .unwrap_or_default();
                        @let catalog: Vec<(&str, &str)> = catalog_models
                            .and_then(|m| m.get(*provider))
                            .and_then(Value::as_array)
                            .map(|a| {
                                a.iter()
                                    .filter_map(|e| {
                                        let id = e.get("id").and_then(Value::as_str)?;
                                        let lbl = e.get("label").and_then(Value::as_str).unwrap_or(id);
                                        Some((id, lbl))
                                    })
                                    .collect()
                            })
                            .unwrap_or_default();
                        @let card_cls = if status == "error" {
                            "item-card stopped"
                        } else if is_disabled {
                            "item-card idle"
                        } else {
                            "item-card done"
                        };

                        article class=(card_cls) {
                            div class="row-between" {
                                div class="meta-row" {
                                    (ref_badge(&format!("#{}", idx + 1)))
                                    strong { (normalized_provider_name(provider, label)) }
                                    span class="mono muted small" { (provider) }
                                    @if let Some(fam) = &family {
                                        span class="pass-tag" { (fam) }
                                    }
                                    @if is_disabled {
                                        (signal_chip(Tone::Idle, "Disabled"))
                                    }
                                }
                                (status_chip(status))
                            }

                            div class="meta-row small" {
                                @if let Some(cm) = coding_model {
                                    span { "Coding: " span class="mono" { (cm) } }
                                }
                                @if let Some(rm) = review_model {
                                    @if Some(rm) != coding_model {
                                        span { "Review: " span class="mono" { (rm) } }
                                    }
                                }
                                @if let Some(am) = advisor_model {
                                    @if Some(am) != coding_model {
                                        span { "Advisor: " span class="mono" { (am) } }
                                    }
                                }
                            }

                            @if let Some(conn) = connections_by_id.get(*provider) {
                                (render_connection_chips(conn))
                            }

                            @if let Some(err) = error_detail {
                                p class="small" { (signal_chip(Tone::Stopped, err)) }
                            }

                            @if let Some(p) = perf {
                                div class="meta-row small" {
                                    @if let Some(pct) = p.coding_pass_rate_pct {
                                        (signal_chip(
                                            if pct >= 80.0 { Tone::Done } else if pct >= 60.0 { Tone::Decision } else { Tone::Stopped },
                                            &format!("Coding {:.0}% ({}/{})", pct, p.coding_verified, p.coding_runs)
                                        ))
                                    }
                                    @if let Some(pct) = p.gate_pass_rate_pct {
                                        (signal_chip(
                                            if pct >= 80.0 { Tone::Done } else if pct >= 60.0 { Tone::Decision } else { Tone::Stopped },
                                            &format!("Gates {:.0}% ({})", pct, p.gates)
                                        ))
                                    }
                                    @if let Some(rev) = &p.latest_review_eval {
                                        (signal_chip(
                                            if rev.false_holds == 0 && rev.defects_passed == 0 { Tone::Done } else { Tone::Decision },
                                            &format!("RevEval {} FH · {} miss", rev.false_holds, rev.defects_passed)
                                        ))
                                    }
                                    @if let Some(b) = &p.latest_benchmark {
                                        (signal_chip(
                                            if b.pass_rate_pct >= 80.0 { Tone::Done } else { Tone::Decision },
                                            &format!("Bench {:.0}% ({}/{})", b.pass_rate_pct, b.passed, b.trials)
                                        ))
                                    }
                                    a href="/evals" { "Scorecard →" }
                                }
                            }

                            @let total_models = if is_catalog { catalog.len().max(pinned.len()) } else { pinned.len() };
                            @if total_models > 0 {
                                details class="small" {
                                    summary class="muted" { "Models (" (total_models) ")" }
                                    div class="waiting-list" {
                                        @if is_catalog && !catalog.is_empty() {
                                            @for (id, lbl) in catalog.iter().take(40) {
                                                span class="waiting-item mono" {
                                                    @if lbl != id { (lbl) " (" (id) ")" } @else { (id) }
                                                }
                                            }
                                        } @else {
                                            @for id in &pinned {
                                                span class="waiting-item mono" { (id) }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        @if !builder_providers.is_empty() {
            section class="panel section" {
                h2 { "03 · Builder Paseo interactive host providers" }
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Provider" }
                                th { "Status" }
                                th { "Diagnostic" }
                            }
                        }
                        tbody {
                            @for entry in &builder_providers {
                                @let prov = entry.get("provider").and_then(Value::as_str).unwrap_or("");
                                @let label = entry.get("label").and_then(Value::as_str);
                                @let status = entry.get("status").and_then(Value::as_str).unwrap_or("unknown");
                                @let err = entry.get("error_detail").and_then(Value::as_str);
                                tr {
                                    td {
                                        strong { (normalized_provider_name(prov, label)) }
                                        " "
                                        span class="mono muted small" { (prov) }
                                    }
                                    td { (status_chip(status)) }
                                    td class="small muted" { (err.unwrap_or("—")) }
                                }
                            }
                        }
                    }
                }
            }
        }
        @if !usage_reports.is_empty() {
            section class="panel section" {
                h2 {
                    "04 · Account usage & billing meters (" (usage_reports.len()) ")"
                    @if usage_stale { " · stale" }
                }
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Source" }
                                th { "Plan" }
                                th { "Billing scope" }
                                th { "Freshness" }
                            }
                        }
                        tbody {
                            @for report in &usage_reports {
                                @let src = report.get("source_label").and_then(Value::as_str).unwrap_or("Unknown");
                                @let plan = report.get("plan_label").and_then(Value::as_str).unwrap_or("—");
                                @let scope = report.get("billing_scope").and_then(Value::as_str).unwrap_or("unknown");
                                @let stale = report.get("is_stale").and_then(Value::as_bool).unwrap_or(false);
                                tr {
                                    td { strong { (src) } }
                                    td { (plan) }
                                    td class="mono small" { (scope) }
                                    td {
                                        @if stale {
                                            (signal_chip(Tone::Decision, "Stale"))
                                        } @else {
                                            (signal_chip(Tone::Done, "Fresh"))
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `GET /providers` — SSR HTML view of provider assignments, enrolled providers, and inline scorecards.
pub async fn page(_actor: Actor, State(state): State<AppState>, headers: HeaderMap) -> Response {
    let (snapshot_val, read_only) = if let Some(ref controller) = state.controller {
        (controller.providers_snapshot(false).await, false)
    } else {
        let stored = state.db.setting_json("agents").await.ok().flatten();
        (
            serde_json::json!({
                "host_mode": "local_builder",
                "usage_stale": false,
                "agents": stored.unwrap_or_else(|| serde_json::json!({})),
                "connections": [],
                "usage_reports": [],
            }),
            true,
        )
    };
    let agents = snapshot_val
        .get("agents")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let perf_rows = compute_model_performance_report(&state, 14, 48)
        .await
        .map(|r| r.models)
        .unwrap_or_default();

    let body = render_providers_page(&snapshot_val, &agents, read_only, &perf_rows);
    render_view(
        &state,
        &headers,
        "Providers",
        Some(NavItem::Providers),
        &[],
        body,
    )
    .await
}
