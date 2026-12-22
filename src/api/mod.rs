//! OpenAI-compatible API layer (Phase 6): `/v1/models` and
//! `/v1/chat/completions`, wired onto the scheduler actor.
//!
//! The API layer never holds scheduler state: every request goes through
//! `SchedulerHandle::submit` and the `SubmitEvent` protocol (ADR-005/007).
//! Queued streaming requests follow ADR-007 strategy A: the connection is
//! held open until the scheduler dispatches a backend; no pseudo SSE events
//! are emitted.

pub mod admin;
pub mod chat;
pub mod errors;
pub mod metrics;
pub mod ui;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::extract::State as AxumState;
use axum::http::StatusCode;
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use crate::backend::BackendClient;
use crate::config::GatewayConfig;
use crate::error::GatewayError;
use crate::monitor::NodeStates;
use crate::scheduler::SchedulerHandle;

/// Upstream connect timeout. Generations are long-lived, so no read timeout
/// is applied; streaming backpressure handles stalls.
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub struct AppState {
    pub config: Arc<GatewayConfig>,
    pub scheduler: SchedulerHandle,
    /// Monitor state shared with the API layer: ADR-023 endpoint selection
    /// reads the active address (first healthy in priority order) here.
    pub states: NodeStates,
    pub backend: BackendClient,
    /// Gateway start instant (uptime for /admin/status and /metrics).
    pub started_at: Instant,
    next_request_id: AtomicU64,
}

impl AppState {
    pub fn new(config: Arc<GatewayConfig>, scheduler: SchedulerHandle, states: NodeStates) -> Self {
        Self {
            config,
            scheduler,
            states,
            backend: BackendClient::new(UPSTREAM_CONNECT_TIMEOUT),
            started_at: Instant::now(),
            next_request_id: AtomicU64::new(1),
        }
    }

    /// Monotonic request IDs for the gateway lifetime (restart resets them;
    /// in-memory state is documented as ephemeral, ADR-001).
    pub fn next_request_id(&self) -> u64 {
        self.next_request_id.fetch_add(1, Ordering::Relaxed)
    }
}

/// Convert the bare 413 produced by `DefaultBodyLimit` into an OpenAI-shaped
/// error envelope (Phase 9: abusive/oversized inputs are rejected with a
/// well-formed error, not an empty 413).
async fn body_limit_envelope(
    AxumState(state): AxumState<Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let resp = next.run(req).await;
    if resp.status() == StatusCode::PAYLOAD_TOO_LARGE {
        let err = GatewayError::PayloadTooLarge {
            limit_bytes: state.config.server.request_body_limit_bytes,
        };
        return crate::api::errors::ApiErrorResponse::from_error(&err).into_response();
    }
    resp
}

/// The public API router. Only implemented, routable endpoints are
/// registered (skill: never advertise unimplemented API surfaces).
///
/// `/admin/*` and `/metrics` sit behind the bearer-auth middleware
/// (ADR-011): token required when configured, loopback-only otherwise.
/// The chat route enforces `server.request_body_limit_bytes` (413 +
/// OpenAI envelope on overflow).
pub fn router(state: AppState) -> Router {
    let state = Arc::new(state);
    let body_limit =
        usize::try_from(state.config.server.request_body_limit_bytes).unwrap_or(usize::MAX);
    let admin = Router::new()
        .route("/admin/status", get(admin::status))
        .route("/admin/config", get(admin::config_dump))
        .route("/metrics", get(metrics::prometheus))
        // llama.cpp-compatible slot view (ADR-020): same auth subtree, so a
        // chained gateway can read real downstream capacity with the same
        // bearer/loopback rule as /admin/* and /metrics.
        .route("/slots", get(admin::slots))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            admin::require_admin,
        ))
        .with_state(state.clone());
    let chat = Router::new()
        .route("/v1/chat/completions", post(chat::chat_completions))
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            body_limit_envelope,
        ))
        .with_state(state.clone());
    Router::new()
        .route("/v1/models", get(chat::list_models))
        .merge(chat)
        // Dashboard shell: public static HTML (no state inside); all data
        // comes from the bearer-protected /admin/* endpoints (ADR-017).
        .route("/ui", get(ui::dashboard))
        .route("/", get(ui::dashboard))
        .merge(admin)
        .with_state(state)
}
