//! Request actor extraction seam.
//!
//! Phase 1 runs behind the single-owner tunnel + `--allow-host` guard and resolves every
//! verified request to [`Actor::Owner`]. Keeping this extractor on handlers from day one
//! lets Phase 2/3 write handlers and any future session-based auth swap in cleanly without
//! changing handler signatures.

use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use order_up_db::controller_events::ObserverScope;

/// Marker inserted into request extensions by the `Host` allow-list middleware once the
/// request's `Host` header has been verified as loopback or an allowed tunnel host.
#[derive(Debug, Clone)]
pub struct VerifiedHost(pub String);

/// Marker inserted into request extensions when `POST /api/v1/events` or
/// `POST /api/v1/job-events` presents a verified scoped observer bearer token.
#[derive(Debug, Clone)]
pub struct VerifiedObserverScope(pub ObserverScope);

/// Rejection returned when a handler requires a verified scoped observer bearer token.
#[derive(Debug)]
pub struct ObserverAuthRejection;

impl IntoResponse for ObserverAuthRejection {
    fn into_response(self) -> Response {
        (
            StatusCode::UNAUTHORIZED,
            "missing or invalid observer bearer token\n",
        )
            .into_response()
    }
}

impl<S: Send + Sync> FromRequestParts<S> for VerifiedObserverScope {
    type Rejection = ObserverAuthRejection;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<VerifiedObserverScope>()
            .cloned()
            .ok_or(ObserverAuthRejection)
    }
}

/// Caller identity for `POST /api/v1/events`: either a scoped observer token or the
/// loopback owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventCaller {
    Owner { host: String },
    Observer(ObserverScope),
}

impl<S: Send + Sync> FromRequestParts<S> for EventCaller {
    type Rejection = ActorRejection;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        if let Some(VerifiedObserverScope(scope)) = parts.extensions.get::<VerifiedObserverScope>()
        {
            return Ok(Self::Observer(scope.clone()));
        }
        let Some(VerifiedHost(host)) = parts.extensions.get::<VerifiedHost>() else {
            return Err(ActorRejection);
        };
        Ok(Self::Owner { host: host.clone() })
    }
}

/// Authenticated actor for an order up HTTP request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Actor {
    /// Single-owner operator accessing order up over loopback or the configured tunnel host.
    Owner { host: String },
}

impl Actor {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Owner { .. } => "owner",
        }
    }
}

/// Rejection returned when a handler demands [`Actor`] without a verified host extension.
#[derive(Debug)]
pub struct ActorRejection;

impl IntoResponse for ActorRejection {
    fn into_response(self) -> Response {
        (StatusCode::MISDIRECTED_REQUEST, "unverified request host\n").into_response()
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Actor {
    type Rejection = ActorRejection;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let Some(VerifiedHost(host)) = parts.extensions.get::<VerifiedHost>() else {
            return Err(ActorRejection);
        };
        Ok(Self::Owner { host: host.clone() })
    }
}
