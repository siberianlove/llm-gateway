//! Gateway error → OpenAI-shaped HTTP error mapping (Phase 6).
//!
//! Every error leaves the gateway as an OpenAI-style envelope
//! (`{"error": {message, type, param?, code?}}`) with a standard status.
//! Retryable conditions carry `Retry-After`.

use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::error::{GatewayError, TimeoutKind};

/// Fully-mapped HTTP error: status, optional `Retry-After`, envelope body.
pub struct ApiErrorResponse {
    pub status: StatusCode,
    pub retry_after: Option<u64>,
    pub body: serde_json::Value,
}

impl ApiErrorResponse {
    pub fn from_error(e: &GatewayError) -> Self {
        let (status, retry_after) = match e {
            GatewayError::InvalidRequest { .. } => (StatusCode::BAD_REQUEST, None),
            GatewayError::ModelNotFound { .. } => (StatusCode::NOT_FOUND, None),
            GatewayError::VisionUnsupported { .. } => (StatusCode::BAD_REQUEST, None),
            GatewayError::QueueFull { retry_after_secs } => {
                (StatusCode::TOO_MANY_REQUESTS, Some(*retry_after_secs))
            }
            GatewayError::SessionPendingLimit { retry_after_secs } => {
                (StatusCode::TOO_MANY_REQUESTS, Some(*retry_after_secs))
            }
            GatewayError::PayloadTooLarge { .. } => (StatusCode::PAYLOAD_TOO_LARGE, None),
            GatewayError::ShuttingDown => (StatusCode::SERVICE_UNAVAILABLE, Some(5)),
            GatewayError::BackendSuspended { retry_after_secs } => {
                (StatusCode::SERVICE_UNAVAILABLE, Some(*retry_after_secs))
            }
            GatewayError::Timeout {
                which: TimeoutKind::QueueWait,
            } => (StatusCode::GATEWAY_TIMEOUT, None),
            GatewayError::Timeout {
                which: TimeoutKind::TotalRequest,
            } => (StatusCode::GATEWAY_TIMEOUT, None),
            // Client is gone; the response is best-effort (and usually
            // dropped by the server). 400 keeps the envelope well-formed.
            GatewayError::Cancelled => (StatusCode::BAD_REQUEST, None),
            GatewayError::Upstream { status, .. } => {
                // Preserve the upstream status when it is a sane HTTP code.
                let st = StatusCode::from_u16(*status).unwrap_or(StatusCode::BAD_GATEWAY);
                if (400..600).contains(status) {
                    (st, None)
                } else {
                    (StatusCode::BAD_GATEWAY, None)
                }
            }
            GatewayError::UpstreamUnreachable { .. } => (StatusCode::BAD_GATEWAY, None),
            GatewayError::Internal { .. } => (StatusCode::INTERNAL_SERVER_ERROR, None),
        };
        Self {
            status,
            retry_after,
            body: e.to_api_error().envelope(),
        }
    }
}

impl IntoResponse for ApiErrorResponse {
    fn into_response(self) -> Response {
        let mut builder = Response::builder().status(self.status);
        if let Some(secs) = self.retry_after
            && let Ok(v) = HeaderValue::from_str(&secs.to_string())
        {
            builder = builder.header("retry-after", v);
        }
        builder
            .body(axum::body::Body::from(
                serde_json::to_vec(&self.body).unwrap_or_default(),
            ))
            .unwrap_or_else(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    axum::body::Body::from("{}"),
                )
                    .into_response()
            })
    }
}

impl From<&GatewayError> for ApiErrorResponse {
    fn from(e: &GatewayError) -> Self {
        Self::from_error(e)
    }
}

/// Convenience: map any `GatewayError` straight into a response.
impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        ApiErrorResponse::from_error(&self).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_and_retry_after() {
        let cases: Vec<(GatewayError, StatusCode, Option<u64>)> = vec![
            (
                GatewayError::InvalidRequest {
                    message: "x".into(),
                    param: None,
                },
                StatusCode::BAD_REQUEST,
                None,
            ),
            (
                GatewayError::ModelNotFound { model: "m".into() },
                StatusCode::NOT_FOUND,
                None,
            ),
            (
                GatewayError::VisionUnsupported {
                    profile: "p".into(),
                },
                StatusCode::BAD_REQUEST,
                None,
            ),
            (
                GatewayError::QueueFull {
                    retry_after_secs: 5,
                },
                StatusCode::TOO_MANY_REQUESTS,
                Some(5),
            ),
            (
                GatewayError::ShuttingDown,
                StatusCode::SERVICE_UNAVAILABLE,
                Some(5),
            ),
            (
                GatewayError::Timeout {
                    which: TimeoutKind::QueueWait,
                },
                StatusCode::GATEWAY_TIMEOUT,
                None,
            ),
            (
                GatewayError::Upstream {
                    status: 429,
                    message: "x".into(),
                },
                StatusCode::TOO_MANY_REQUESTS,
                None,
            ),
            (
                GatewayError::Upstream {
                    status: 0,
                    message: "x".into(),
                },
                StatusCode::BAD_GATEWAY,
                None,
            ),
            (
                GatewayError::UpstreamUnreachable {
                    message: "x".into(),
                },
                StatusCode::BAD_GATEWAY,
                None,
            ),
            (
                GatewayError::Internal {
                    message: "x".into(),
                },
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
            ),
        ];
        for (err, status, retry) in cases {
            let mapped = ApiErrorResponse::from_error(&err);
            assert_eq!(mapped.status, status, "{err:?}");
            assert_eq!(mapped.retry_after, retry, "{err:?}");
            assert!(
                mapped.body.get("error").is_some(),
                "{err:?} must keep the envelope"
            );
        }
    }
}
