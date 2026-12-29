//! OpenAI-shaped error bodies and gateway error taxonomy.
//!
//! Pure domain types — no axum coupling. HTTP status mapping lives in
//! `api::errors` (Phase 6).

use serde::Serialize;

/// OpenAI-style error envelope: `{ "error": { message, type, param, code } }`.
#[derive(Debug, Clone, Serialize)]
pub struct ApiError {
    pub message: String,
    #[serde(rename = "type")]
    pub error_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub param: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

impl ApiError {
    pub fn new(message: impl Into<String>, error_type: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            error_type: error_type.into(),
            param: None,
            code: None,
        }
    }

    pub fn with_param(mut self, param: impl Into<String>) -> Self {
        self.param = Some(param.into());
        self
    }

    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = Some(code.into());
        self
    }

    /// Wrap in the OpenAI envelope: `{ "error": {...} }`.
    pub fn envelope(self) -> serde_json::Value {
        serde_json::json!({ "error": self })
    }
}

/// Gateway-level error taxonomy used across modules.
#[derive(Debug, Clone)]
pub enum GatewayError {
    /// Malformed client request (bad JSON, missing fields, unknown model...).
    InvalidRequest {
        message: String,
        param: Option<String>,
    },
    /// Requested model id (profile/alias) does not exist or is not routable.
    ModelNotFound { model: String },
    /// ADR-021: the request carries image content parts but the profile has
    /// no backend that can serve them (every target is declared
    /// `multimodal: false`). Rejected at submit — modality never changes
    /// while queued.
    VisionUnsupported { profile: String },
    /// Global queue is full; retryable.
    QueueFull { retry_after_secs: u64 },
    /// Too many pending requests for one session (`max_per_session_pending`);
    /// retryable with backoff.
    SessionPendingLimit { retry_after_secs: u64 },
    /// Request body exceeds `server.request_body_limit_bytes` (Phase 9);
    /// the client must send a smaller body. Not retryable as-is.
    PayloadTooLarge { limit_bytes: u64 },
    /// Gateway is shutting down; retryable.
    ShuttingDown,
    /// ADR-028: the backend(s) that could serve this request are suspended
    /// (managed process stopped/stopping); retryable with backoff.
    BackendSuspended { retry_after_secs: u64 },
    /// Queue wait or total request timeout expired.
    Timeout { which: TimeoutKind },
    /// Client cancelled the request.
    Cancelled,
    /// Upstream backend returned an error (status preserved where possible).
    Upstream { status: u16, message: String },
    /// Upstream unreachable / connection-level failure.
    UpstreamUnreachable { message: String },
    /// Internal gateway fault.
    Internal { message: String },
}

#[derive(Debug, Clone, Copy)]
pub enum TimeoutKind {
    QueueWait,
    TotalRequest,
}

impl GatewayError {
    pub fn to_api_error(&self) -> ApiError {
        match self {
            GatewayError::InvalidRequest { message, param } => {
                let mut e = ApiError::new(message.clone(), "invalid_request_error");
                if let Some(p) = param {
                    e = e.with_param(p.clone());
                }
                e.with_code("invalid_request")
            }
            GatewayError::ModelNotFound { model } => ApiError::new(
                format!("The model '{model}' does not exist or is not routable"),
                "invalid_request_error",
            )
            .with_param("model")
            .with_code("model_not_found"),
            GatewayError::VisionUnsupported { profile } => ApiError::new(
                format!(
                    "The request contains image content, but no backend of profile '{profile}' supports multimodal input (all targets are declared `multimodal: false`)"
                ),
                "invalid_request_error",
            )
            .with_param("messages")
            .with_code("vision_not_supported"),
            GatewayError::QueueFull { .. } => ApiError::new(
                "The gateway queue is full; please retry later",
                "server_error",
            )
            .with_code("queue_full"),
            GatewayError::SessionPendingLimit { retry_after_secs } => ApiError::new(
                format!(
                    "Too many pending requests for this session; retry after {retry_after_secs}s"
                ),
                "server_error",
            )
            .with_code("session_pending_limit"),
            GatewayError::PayloadTooLarge { limit_bytes } => ApiError::new(
                format!("Request body exceeds the configured limit of {limit_bytes} bytes"),
                "invalid_request_error",
            )
            .with_code("request_too_large"),
            GatewayError::ShuttingDown => ApiError::new(
                "The gateway is shutting down; new requests are not accepted",
                "server_error",
            )
            .with_code("shutting_down"),
            GatewayError::BackendSuspended { retry_after_secs } => ApiError::new(
                format!(
                    "The backend serving this request is stopped or restarting; retry after {retry_after_secs}s"
                ),
                "server_error",
            )
            .with_code("backend_suspended"),
            GatewayError::Timeout { which } => {
                let (msg, code) = match which {
                    TimeoutKind::QueueWait => {
                        ("Request timed out waiting for a backend", "queue_timeout")
                    }
                    TimeoutKind::TotalRequest => {
                        ("Request exceeded the total timeout", "request_timeout")
                    }
                };
                ApiError::new(msg, "server_error").with_code(code)
            }
            GatewayError::Cancelled => {
                ApiError::new("Request was cancelled", "server_error").with_code("cancelled")
            }
            GatewayError::Upstream { status, message } => ApiError::new(
                format!("Backend error ({status}): {message}"),
                "server_error",
            )
            .with_code("upstream_error"),
            GatewayError::UpstreamUnreachable { message } => {
                ApiError::new(format!("Backend unreachable: {message}"), "server_error")
                    .with_code("backend_unreachable")
            }
            GatewayError::Internal { message } => {
                ApiError::new(message.clone(), "server_error").with_code("internal_error")
            }
        }
    }

    /// Whether the client may retry this error (maps to 5xx/429 semantics).
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            GatewayError::QueueFull { .. }
                | GatewayError::SessionPendingLimit { .. }
                | GatewayError::ShuttingDown
                | GatewayError::BackendSuspended { .. }
                | GatewayError::Timeout { .. }
                | GatewayError::UpstreamUnreachable { .. }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_envelope_shape() {
        let e = GatewayError::ModelNotFound {
            model: "qwen4".into(),
        }
        .to_api_error()
        .envelope();
        assert!(e["error"]["message"].is_string());
        assert_eq!(e["error"]["type"], "invalid_request_error");
        assert_eq!(e["error"]["param"], "model");
        assert_eq!(e["error"]["code"], "model_not_found");
    }

    #[test]
    fn retryable_classification() {
        assert!(
            GatewayError::QueueFull {
                retry_after_secs: 5
            }
            .is_retryable()
        );
        assert!(GatewayError::ShuttingDown.is_retryable());
        assert!(
            GatewayError::UpstreamUnreachable {
                message: "x".into()
            }
            .is_retryable()
        );
        assert!(
            !GatewayError::Internal {
                message: "x".into()
            }
            .is_retryable()
        );
        assert!(!GatewayError::Cancelled.is_retryable());
    }
}
