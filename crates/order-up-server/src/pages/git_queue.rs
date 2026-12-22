//! The Pass on Orders and Flow. Only the loopback owner can authorize landing.
use crate::{actor::Actor, state::AppState};
use axum::{
    extract::{Form, State},
    http::StatusCode,
    response::{IntoResponse, Redirect, Response},
};
use maud::{html, Markup};
use serde::Deserialize;

pub(super) async fn panel(state: &AppState, target: Option<&str>) -> Markup {
    queue_panel(state, target, false).await
}

pub(super) async fn calls(state: &AppState) -> Markup {
    queue_panel(state, None, true).await
}

async fn queue_panel(state: &AppState, target: Option<&str>, attention_only: bool) -> Markup {
    let Some(controller) = state.controller.as_ref() else {
        return html! {};
    };
    let Ok(result) = controller
        .handle_rpc_with_origin(
            order_up_controller::rpc::ControllerRpcRequest::QueueStatus,
            order_up_controller::rpc::TrustedRpcOrigin::default(),
        )
        .await
    else {
        return html! {p class="banner" {"The Pass queue is unavailable."}};
    };
    let rows: Vec<_> = result["git_queue"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| target.is_none_or(|t| row["target"] == t))
        .filter(|row| {
            !attention_only
                || matches!(
                    row["state"].as_str(),
                    Some("needs_you" | "stale" | "failed" | "approval")
                )
        })
        .filter(|row| !matches!(row["state"].as_str(), Some("merged" | "cancelled")))
        .collect();
    if rows.is_empty() {
        return html! {};
    }
    html! {
        h2 class="section-title" {"The Pass · Git queue"}
        @for row in rows {
            @let head=row["source_head"].as_str().unwrap_or_default();
            div class="meta-row" {
                @if let Some(n)=row["position"].as_u64() { strong {"#" (n)} }
                strong {(row["target"].as_str().unwrap_or_default())}
                (row["source_ref"].as_str().unwrap_or_default()) " → " (row["target_ref"].as_str().unwrap_or_default())
                code title=(head) {(head.get(..12).unwrap_or(head))}
                span class="pass-tag" {(row["state"].as_str().unwrap_or_default())}
                @if let Some(candidate)=row["candidate"].as_str() {
                    "Candidate " code title=(candidate) {(candidate.get(..12).unwrap_or(candidate))}
                }
                @if let Some(message)=row["message"].as_str() { span {(message)} }
                @if let Some(run)=row["run_id"].as_str() {
                    a href=(format!("/runs/{}", super::encode_segment(run))) {"Inspect run"}
                    @if row["can_approve"]==true || row["can_enqueue"]==true {
                        form class="inline-form" method="post" action="/git-queue/approve" {
                            input type="hidden" name="run_id" value=(run);
                            input type="hidden" name="head" value=(head);
                            button class="btn primary small" type="submit" { @if row["can_approve"]==true { "Approve this head" } @else { "Queue this head" } }
                        }
                    }
                }
            }
        }
    }
}

#[derive(Deserialize)]
pub struct Approval {
    run_id: String,
    head: String,
}

pub async fn approve(
    Actor::Owner { host }: Actor,
    State(state): State<AppState>,
    Form(form): Form<Approval>,
) -> Response {
    if !crate::router::loopback_name(&host) {
        return (
            StatusCode::FORBIDDEN,
            "Git approval requires a loopback host.",
        )
            .into_response();
    }
    let Some(controller) = state.controller.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match controller
        .handle_rpc_with_origin(
            order_up_controller::rpc::ControllerRpcRequest::Enqueue(
                order_up_controller::rpc::GitEnqueueRpcRequest {
                    run_id: form.run_id,
                    head: form.head,
                },
            ),
            order_up_controller::rpc::TrustedRpcOrigin::default(),
        )
        .await
    {
        Ok(_) => Redirect::to("/").into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
    }
}
