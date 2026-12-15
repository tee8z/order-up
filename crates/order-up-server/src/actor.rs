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

/// Marker inserted into request extensions by the `Host` allow-list middleware once the
/// request's `Host` header has been verified as loopback or an allowed tunnel host.
#[derive(Debug, Clone)]
pub struct VerifiedHost(pub String);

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
