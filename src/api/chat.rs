//! OpenAI Chat Completions + models endpoints (Phase 6).
//!
//! Flow per request (ADR-005/007/009/010):
//! 1. Validate the client body (model/profile, messages, stream flag).
//! 2. Extract the session key (ADR-006 precedence) — no session means no
//!    affinity and no per-chat serialization.
//! 3. Submit to the scheduler actor and wait for an assignment. Queued
//!    requests follow ADR-007 strategy A: the connection is held open until
//!    `Dispatched`; no pseudo SSE events are emitted.
//! 4. Call the upstream backend (`BackendClient`) and passthrough the body.
//!    Streaming responses are byte-for-byte passthrough; `[DONE]` is
//!    preserved.
//! 5. Report the terminal result exactly once via `SchedulerHandle::complete`
//!    (guards guarantee release even on client disconnect).
//!
//! Retries (ADR-009): at most one, only on connection-level failure before
//! any downstream byte is committed, and never onto the failed backend
//! (`QueuedRequest::avoid`). ADR-023 extends the retry: on a connection
//! failure the same backend is first tried on its next address (failover
//! within the priority list); only when no address remains does the retry
//! move to a different backend.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::Json;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::api::AppState;
use crate::api::errors::ApiErrorResponse;
use crate::backend::{UsageProbe, metrics_from_response};
use crate::error::{GatewayError, TimeoutKind};
use crate::scheduler::SchedulerHandle;
use crate::scheduler::affinity;
use crate::types::{Completion, QueuedRequest, RequestId, SessionKey, SubmitEvent};

/// ADR-024: short fixed timeout for the pre-dispatch `/slots` re-read
/// (JIT occupancy check). Fail-open: a timeout dispatches as usual.
const JIT_SLOTS_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

// ---------------------------------------------------------------------------
// GET /v1/models
// ---------------------------------------------------------------------------

/// Advertise every routable model id: profile ids plus configured aliases.
/// Only implemented/routable endpoints are advertised (skill rule); the
/// listing order is deterministic (profiles in config order, aliases sorted).
pub async fn list_models(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    // Expose only routable profiles (>=1 enabled target) and aliases that point
    // at one; unroutable ids are omitted (model IDs are routing profiles).
    let routable = state.config.routable_profiles();
    let mut data: Vec<Value> = Vec::new();
    for p in &routable {
        data.push(model_entry(&p.id));
    }
    let mut aliases: Vec<&String> = state.config.aliases.keys().collect();
    aliases.sort();
    for a in aliases {
        let routable_target = state
            .config
            .aliases
            .get(a)
            .is_some_and(|pid| routable.iter().any(|p| p.id == *pid));
        if routable_target {
            data.push(model_entry(a));
        }
    }
    debug!(count = data.len(), "model listing");
    (
        StatusCode::OK,
        Json(json!({ "object": "list", "data": data })),
    )
}

fn model_entry(id: &str) -> Value {
    json!({
        "id": id,
        "object": "model",
        "created": 0,
        "owned_by": "llm-gateway",
    })
}

// ---------------------------------------------------------------------------
// POST /v1/chat/completions
// ---------------------------------------------------------------------------

pub async fn chat_completions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    // --- validation -------------------------------------------------------
    let parsed: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(e) => {
            return invalid_request(format!("malformed JSON body: {e}"), None);
        }
    };
    let model = match parsed.get("model").and_then(Value::as_str) {
        Some(m) => m.to_string(),
        None => {
            return invalid_request("missing required field: `model`", Some("model"));
        }
    };
    let profile = match state.config.resolve_profile(&model) {
        Some(p) => p.clone(),
        None => {
            return ApiErrorResponse::from_error(&GatewayError::ModelNotFound { model })
                .into_response();
        }
    };
    match parsed.get("messages") {
        Some(Value::Array(m)) if !m.is_empty() => {}
        Some(_) => {
            return invalid_request("`messages` must be a non-empty array", Some("messages"));
        }
        None => {
            return invalid_request("missing required field: `messages`", Some("messages"));
        }
    }
    let want_stream = match parsed.get("stream") {
        None | Some(Value::Bool(_)) => parsed
            .get("stream")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        Some(_) => return invalid_request("`stream` must be a boolean", Some("stream")),
    };

    // ADR-021: image requests need a backend that can serve them. Modality
    // never changes while queued, so a request with nowhere to go is
    // rejected immediately instead of waiting in the queue (precedent:
    // queue-full 429 — bounded, deterministic rejection beats silent delay).
    let vision = requires_vision(&parsed);
    if vision && !profile_has_vision_backend(&state.config.backends, &profile) {
        return ApiErrorResponse::from_error(&GatewayError::VisionUnsupported {
            profile: profile.id.clone(),
        })
        .into_response();
    }

    // Session key (ADR-006): None => no affinity, no serialization.
    let mut header_pairs: Vec<(String, String)> = Vec::new();
    for (k, v) in headers.iter() {
        if let Ok(vs) = v.to_str() {
            header_pairs.push((k.as_str().to_string(), vs.to_string()));
        }
    }
    let pair_refs: Vec<(&str, &str)> = header_pairs
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let session: Option<SessionKey> =
        affinity::extract_session_key(&pair_refs, &parsed, state.config.session_header.as_deref());

    // --- submit -----------------------------------------------------------
    let request_id = state.next_request_id();
    let mut rx = state.scheduler.submit(build_request(
        &state,
        request_id,
        &profile,
        session.clone(),
        parsed.clone(),
        want_stream,
        Vec::new(),
    ));

    // Guard: client disconnect while queued/assigned removes the request
    // from the queue / releases the reservation exactly once (invariant 2).
    let token = CancellationToken::new();
    let mut guard = RequestGuard::queued(state.scheduler.clone(), request_id, token.clone());

    let backend_id = match wait_for_backend(&mut rx).await {
        Ok(b) => b,
        Err(e) => {
            guard.finish();
            return ApiErrorResponse::from_error(&e).into_response();
        }
    };
    guard.mark_assigned();
    info!(
        request_id,
        model = %model,
        backend = %backend_id,
        stream = want_stream,
        session = session.as_deref().map(affinity::redacted_label),
        "chat request assigned"
    );

    // --- upstream call with one connection-level retry (ADR-009) ----------
    let mut current_id = request_id;
    let mut backend_id = backend_id;
    let mut attempt: u8 = 0;
    // ADR-023: the address (index into `BackendConfig::endpoints`) the next
    // attempt goes to. Start from the monitor's active address — the first
    // healthy one in priority order; index 0 while unknown.
    let mut endpoint = state.states.active_endpoint(&backend_id).await.unwrap_or(0);
    loop {
        let backend = match state.config.backend(&backend_id) {
            Some(b) => b.clone(),
            None => {
                guard.finish();
                state.scheduler.complete(current_id, Completion::Err);
                return ApiErrorResponse::from_error(&GatewayError::Internal {
                    message: "backend vanished from config after assignment".into(),
                })
                .into_response();
            }
        };
        // ADR-023: keep the address index within the configured list.
        endpoint = endpoint.min(backend.endpoint_count() - 1);

        // ADR-024: opt-in pre-dispatch occupancy check. Re-read the
        // backend's `/slots` right before sending to close the
        // `probe_interval_secs` staleness window: a backend that became
        // busy after the last probe is not used — the assignment is
        // yielded and the request re-queued avoiding it. Fail-open: any
        // check failure (timeout, missing endpoint, malformed data)
        // dispatches as usual.
        if backend.check_slots_before_dispatch
            && let Some(observation) = jit_check_busy(&state, &backend, endpoint).await
        {
            warn!(
                request_id = current_id,
                backend = %backend_id,
                busy = observation.counts.as_ref().map(|c| c.busy),
                total = observation.counts.as_ref().map(|c| c.total),
                "pre-dispatch slot check: backend busy; yielding assignment"
            );
            // Feed the fresh observation back into the capacity policy so
            // the busy backend is not re-selected before the next probe
            // (anti ping-pong; the flag requires use_slots_for_capacity,
            // which is what makes the policy consume the observation).
            state.states.update_slots(&backend_id, observation).await;
            state.scheduler.yield_assignment(current_id);
            match resubmit_retry(
                &state,
                &profile,
                &session,
                &parsed,
                want_stream,
                backend_id.clone(),
                &mut guard,
            )
            .await
            {
                Ok((new_id, new_backend)) => {
                    current_id = new_id;
                    backend_id = new_backend;
                    // Fresh backend: start from its active address.
                    endpoint = state.states.active_endpoint(&backend_id).await.unwrap_or(0);
                    continue;
                }
                Err(e) => {
                    guard.finish();
                    return ApiErrorResponse::from_error(&e).into_response();
                }
            }
        }

        let body_for_call = parsed.clone();

        if want_stream {
            // Streaming: commit point is returning the response; failures
            // before that are retryable (connection-level only).
            match tokio::time::timeout(
                state.config.defaults.total_request_timeout,
                state
                    .backend
                    .chat_stream(&backend, endpoint, body_for_call, &token, None),
            )
            .await
            {
                Err(_) => {
                    let e = GatewayError::Timeout {
                        which: TimeoutKind::TotalRequest,
                    };
                    return finish_failed(&mut guard, &state, current_id, &backend_id, &e);
                }
                Ok(Ok(upstream)) => {
                    // Committed: StreamGuard owns completion from here.
                    guard.finish();
                    let stream = StreamGuard::new(
                        upstream.into_bytes(),
                        state.scheduler.clone(),
                        current_id,
                        token.clone(),
                    );
                    return Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "text/event-stream")
                        .header("cache-control", "no-cache")
                        .header("x-accel-buffering", "no")
                        .body(Body::from_stream(stream))
                        .unwrap_or_else(|_| internal_response());
                }
                Ok(Err(e)) => {
                    if is_connect_failure(&e) && attempt == 0 {
                        attempt += 1;
                        // ADR-023: fail over to the next address of the same
                        // backend — no bytes reached the client yet.
                        if let Some(next) = next_endpoint(&state, &backend, endpoint).await {
                            warn!(
                                request_id = current_id,
                                backend = %backend_id,
                                from = endpoint,
                                to = next,
                                "upstream connect failure; failing over to the next address"
                            );
                            endpoint = next;
                            continue;
                        }
                        warn!(
                            request_id = current_id,
                            backend = %backend_id,
                            "upstream connect failure; retrying once on another backend"
                        );
                        state.scheduler.complete(current_id, Completion::Err);
                        match resubmit_retry(
                            &state,
                            &profile,
                            &session,
                            &parsed,
                            want_stream,
                            backend_id.clone(),
                            &mut guard,
                        )
                        .await
                        {
                            Ok((new_id, new_backend)) => {
                                current_id = new_id;
                                backend_id = new_backend;
                                continue;
                            }
                            Err(e2) => {
                                guard.finish();
                                return ApiErrorResponse::from_error(&e2).into_response();
                            }
                        }
                    }
                    return finish_failed(&mut guard, &state, current_id, &backend_id, &e);
                }
            }
        } else {
            // Non-streaming: bounded by the total request timeout.
            let result = tokio::time::timeout(
                state.config.defaults.total_request_timeout,
                state
                    .backend
                    .chat(&backend, endpoint, body_for_call, &token, None),
            )
            .await;
            match result {
                Err(_) => {
                    let e = GatewayError::Timeout {
                        which: TimeoutKind::TotalRequest,
                    };
                    return finish_failed(&mut guard, &state, current_id, &backend_id, &e);
                }
                Ok(Ok(value)) => {
                    guard.finish();
                    // Side-channel metrics for the dashboard activity ring; the
                    // response body itself is forwarded unchanged.
                    let metrics = metrics_from_response(&value);
                    let metrics = if metrics.is_empty() {
                        None
                    } else {
                        Some(metrics)
                    };
                    state
                        .scheduler
                        .complete_with_metrics(current_id, Completion::Ok, metrics);
                    return (StatusCode::OK, Json(value)).into_response();
                }
                Ok(Err(e)) => {
                    if is_connect_failure(&e) && attempt == 0 {
                        attempt += 1;
                        // ADR-023: fail over to the next address of the same
                        // backend — no bytes reached the client yet.
                        if let Some(next) = next_endpoint(&state, &backend, endpoint).await {
                            warn!(
                                request_id = current_id,
                                backend = %backend_id,
                                from = endpoint,
                                to = next,
                                "upstream connect failure; failing over to the next address"
                            );
                            endpoint = next;
                            continue;
                        }
                        warn!(
                            request_id = current_id,
                            backend = %backend_id,
                            "upstream connect failure; retrying once on another backend"
                        );
                        state.scheduler.complete(current_id, Completion::Err);
                        match resubmit_retry(
                            &state,
                            &profile,
                            &session,
                            &parsed,
                            want_stream,
                            backend_id.clone(),
                            &mut guard,
                        )
                        .await
                        {
                            Ok((new_id, new_backend)) => {
                                current_id = new_id;
                                backend_id = new_backend;
                                continue;
                            }
                            Err(e2) => {
                                guard.finish();
                                return ApiErrorResponse::from_error(&e2).into_response();
                            }
                        }
                    }
                    return finish_failed(&mut guard, &state, current_id, &backend_id, &e);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

/// ADR-021: does this request carry image (non-text) content parts?
///
/// Pure structural scan of the already-parsed body: images are never
/// downloaded or validated — the gateway proxies bytes, it never fetches
/// URLs (no SSRF surface). A content part whose `type` is present and not
/// `"text"` (e.g. `image_url`), or one carrying an `image_url` field, marks
/// the request as requiring a multimodal backend. String content is pure
/// text.
fn requires_vision(body: &Value) -> bool {
    let Some(messages) = body.get("messages").and_then(Value::as_array) else {
        return false;
    };
    messages.iter().any(|msg| {
        let Some(parts) = msg.get("content").and_then(Value::as_array) else {
            return false; // string content is pure text
        };
        parts.iter().any(|part| {
            part.get("type")
                .and_then(Value::as_str)
                .is_some_and(|t| t != "text")
                || part.get("image_url").is_some()
        })
    })
}

/// ADR-021: does the profile have at least one enabled backend that can
/// serve image requests? Unset (`None`) capability counts as capable —
/// only an explicit `multimodal: false` restricts (user caveat: "не
/// указан — не ограничивать").
fn profile_has_vision_backend(
    backends: &[crate::config::BackendConfig],
    profile: &crate::config::ProfileConfig,
) -> bool {
    backends
        .iter()
        .any(|b| profile.targets.contains(&b.id) && b.enabled && b.multimodal != Some(false))
}

fn build_request(
    state: &AppState,
    id: RequestId,
    profile: &crate::config::ProfileConfig,
    session: Option<SessionKey>,
    body: Value,
    stream: bool,
    avoid: Vec<String>,
) -> Box<QueuedRequest> {
    // ADR-021: scan the body once here so every submit path (including the
    // connect-failure retry) carries the same capability flag.
    let requires_vision = requires_vision(&body);
    Box::new(QueuedRequest {
        id,
        profile: profile.id.clone(),
        session,
        submitted_at: Instant::now(),
        deadline: Instant::now() + state.config.defaults.total_request_timeout,
        stream,
        body: Arc::new(body),
        priority: profile.queue_priority,
        avoid,
        requires_vision,
        reply: None,
    })
}

/// Wait for the scheduler's assignment decision (ADR-007 strategy A: a
/// queued request holds its connection until `Dispatched`).
async fn wait_for_backend(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<SubmitEvent>,
) -> Result<String, GatewayError> {
    match rx.recv().await {
        Some(SubmitEvent::AcceptedAssigned { backend }) => Ok(backend),
        Some(SubmitEvent::AcceptedQueued) => {
            // Hold the connection; wait for exactly one terminal event.
            match rx.recv().await {
                Some(SubmitEvent::Dispatched { backend }) => Ok(backend),
                Some(SubmitEvent::Cancelled) => Err(GatewayError::Cancelled),
                Some(SubmitEvent::TimedOut) => Err(GatewayError::Timeout {
                    which: TimeoutKind::QueueWait,
                }),
                // ADR-028: the backend(s) that could serve this request
                // were suspended by process management.
                Some(SubmitEvent::Suspended { retry_after_secs }) => {
                    Err(GatewayError::BackendSuspended { retry_after_secs })
                }
                _ => Err(GatewayError::ShuttingDown),
            }
        }
        Some(SubmitEvent::Rejected(reason)) => Err(reject_to_error(reason)),
        _ => Err(GatewayError::ShuttingDown),
    }
}

fn reject_to_error(reason: crate::types::RejectReason) -> GatewayError {
    use crate::types::RejectReason as R;
    match reason {
        R::QueueFull { retry_after_secs } => GatewayError::QueueFull { retry_after_secs },
        R::SessionPendingLimit => GatewayError::SessionPendingLimit {
            retry_after_secs: 5,
        },
        R::ShuttingDown => GatewayError::ShuttingDown,
        R::AllTargetsSuspended { retry_after_secs } => {
            GatewayError::BackendSuspended { retry_after_secs }
        }
        R::UnknownProfile => GatewayError::Internal {
            message: "profile became unroutable after validation".into(),
        },
    }
}

/// Connection-level failure (refused / DNS / connect timeout) — the only
/// retryable upstream error before commit (ADR-009).
fn is_connect_failure(e: &GatewayError) -> bool {
    matches!(e, GatewayError::UpstreamUnreachable { .. })
}

/// ADR-023: the next address to try after a connection-level failure on
/// `current`. Strict priority order: the first *healthy* address after
/// `current` in the monitor's view (skipping addresses the monitor already
/// knows to be down). When the monitor has no health data, the next address
/// blindly. `None` when no address remains or the monitor already knows
/// every remaining one is down.
async fn next_endpoint(
    state: &AppState,
    backend: &crate::config::BackendConfig,
    current: usize,
) -> Option<usize> {
    let count = backend.endpoint_count();
    let snap = state.states.snapshot().await;
    let st = snap.get(&backend.id);
    // Prefer the first healthy address after `current`.
    if let Some(i) = (current + 1..count).find(|i| {
        st.and_then(|s| s.endpoints.get(*i))
            .is_some_and(|e| e.health == crate::monitor::NodeHealth::Healthy)
    }) {
        return Some(i);
    }
    // No healthy candidate known: take the next address unless the monitor
    // already knows it is down.
    let next = current + 1;
    if next < count
        && !st
            .and_then(|s| s.endpoints.get(next))
            .is_some_and(|e| e.health == crate::monitor::NodeHealth::Unavailable)
    {
        return Some(next);
    }
    None
}

/// ADR-024: pre-dispatch occupancy check. Re-reads the backend's `/slots`
/// just before sending. Returns `Some(fresh observation)` when the backend
/// is busy with work that is not this gateway's (the assignment should be
/// yielded); `None` means proceed — no slot data, or any failure
/// (fail-open: missing data never penalises, ADR-019/022).
///
/// Reservation-aware formula: the request being checked holds a
/// reservation but has not reached the backend yet, so the gateway's own
/// in-flight work accounts for `active - 1` busy slots. Defer when the
/// observed busy count exceeds that — the remainder is external load.
/// `max(1)` guards the (theoretically impossible) zero-reservation case.
async fn jit_check_busy(
    state: &Arc<AppState>,
    backend: &crate::config::BackendConfig,
    endpoint: usize,
) -> Option<crate::monitor::SlotsObservation> {
    let observation = crate::monitor::fetch_slot_counts(
        state.backend.slots_http(),
        backend,
        endpoint,
        JIT_SLOTS_CHECK_TIMEOUT,
    )
    .await?;
    let counts = observation.counts.as_ref()?; // no slot data (ADR-022) -> proceed
    let snap = state.scheduler.snapshot().await;
    let active = snap
        .backends
        .iter()
        .find(|b| b.backend_id == backend.id)
        .map(|b| b.active)
        .unwrap_or(0);
    if counts.busy >= active.max(1) {
        Some(observation)
    } else {
        None
    }
}

/// Release a failed assigned request and map the error to a response.
fn finish_failed(
    guard: &mut RequestGuard,
    state: &Arc<AppState>,
    id: RequestId,
    _backend: &str,
    e: &GatewayError,
) -> Response {
    guard.finish();
    state.scheduler.complete(id, Completion::Err);
    ApiErrorResponse::from_error(e).into_response()
}

fn invalid_request(message: impl Into<String>, param: Option<&str>) -> Response {
    let e = GatewayError::InvalidRequest {
        message: message.into(),
        param: param.map(String::from),
    };
    ApiErrorResponse::from_error(&e).into_response()
}

fn internal_response() -> Response {
    ApiErrorResponse::from_error(&GatewayError::Internal {
        message: "response construction failed".into(),
    })
    .into_response()
}

/// Resubmit after a connection-level failure with the failed backend added
/// to `avoid` (ADR-009: retry on a *different* backend). Returns the new
/// request id and its assigned backend.
#[allow(clippy::too_many_arguments)]
async fn resubmit_retry(
    state: &Arc<AppState>,
    profile: &crate::config::ProfileConfig,
    session: &Option<SessionKey>,
    body: &Value,
    stream: bool,
    failed_backend: String,
    guard: &mut RequestGuard,
) -> Result<(RequestId, String), GatewayError> {
    let new_id = state.next_request_id();
    let avoid = vec![failed_backend];
    let mut rx = state.scheduler.submit(build_request(
        state,
        new_id,
        profile,
        session.clone(),
        body.clone(),
        stream,
        avoid,
    ));
    guard.set_queued(new_id);
    match wait_for_backend(&mut rx).await {
        Ok(backend) => {
            guard.mark_assigned();
            Ok((new_id, backend))
        }
        Err(e) => Err(e),
    }
}

// ---------------------------------------------------------------------------
// guards — exactly-once reservation release (invariant 2)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GuardPhase {
    /// Request is in the scheduler queue; drop => cancel it there.
    Queued,
    /// Request is assigned; drop => release the reservation.
    Assigned,
    /// Terminal result already reported by the caller; drop is a no-op.
    Done,
}

/// Owns the lifecycle side-effects of one HTTP request. When the client
/// disconnects, axum drops the handler future mid-await; the guard's `Drop`
/// then cancels the queued request or releases the reservation, so neither
/// leaks.
struct RequestGuard {
    scheduler: SchedulerHandle,
    id: RequestId,
    token: CancellationToken,
    phase: GuardPhase,
}

impl RequestGuard {
    fn queued(scheduler: SchedulerHandle, id: RequestId, token: CancellationToken) -> Self {
        Self {
            scheduler,
            id,
            token,
            phase: GuardPhase::Queued,
        }
    }

    fn mark_assigned(&mut self) {
        self.phase = GuardPhase::Assigned;
    }

    /// Point the guard at a freshly resubmitted request (retry path).
    fn set_queued(&mut self, id: RequestId) {
        self.id = id;
        self.phase = GuardPhase::Queued;
    }

    /// The caller will report the terminal result itself; suppress guard
    /// side-effects.
    fn finish(&mut self) {
        self.phase = GuardPhase::Done;
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        match self.phase {
            GuardPhase::Queued => {
                // Client gone while queued: remove from the queue now.
                self.token.cancel();
                self.scheduler.cancel(self.id);
            }
            GuardPhase::Assigned => {
                // Client gone while assigned but the caller never reported:
                // release the reservation (the upstream call is cancelled
                // through the token).
                self.token.cancel();
                self.scheduler.complete(self.id, Completion::Cancelled);
            }
            GuardPhase::Done => {}
        }
    }
}

/// Wraps the upstream SSE byte stream so the terminal result is reported
/// exactly once: `Ok` on clean end, `Err` on mid-stream failure, `Cancelled`
/// when the client disconnects (stream dropped before the end).
///
/// A [`UsageProbe`] observes the bytes purely as a side channel: it captures
/// the terminal usage frame (when the client requested `include_usage`) for
/// the dashboard activity ring. The forwarded bytes are unchanged.
struct StreamGuard<S> {
    inner: S,
    scheduler: SchedulerHandle,
    id: RequestId,
    token: CancellationToken,
    done: bool,
    probe: UsageProbe,
}

impl<S> StreamGuard<S> {
    fn new(inner: S, scheduler: SchedulerHandle, id: RequestId, token: CancellationToken) -> Self {
        Self {
            inner,
            scheduler,
            id,
            token,
            done: false,
            probe: UsageProbe::new(),
        }
    }
}

impl<S> Stream for StreamGuard<S>
where
    S: Stream<Item = Result<Bytes, GatewayError>> + Unpin,
{
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.inner.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(b))) => {
                this.probe.feed(&b);
                Poll::Ready(Some(Ok(b)))
            }
            Poll::Ready(Some(Err(e))) => {
                // Upstream failed mid-stream: terminate the downstream
                // stream. Never retry after commit (ADR-009, skill rule).
                this.done = true;
                this.scheduler.complete(this.id, Completion::Err);
                Poll::Ready(Some(Err(std::io::Error::other(format!(
                    "upstream stream error: {e:?}"
                )))))
            }
            Poll::Ready(None) => {
                // Upstream finished cleanly (after `data: [DONE]`).
                this.done = true;
                let metrics = this.probe.metrics();
                this.scheduler
                    .complete_with_metrics(this.id, Completion::Ok, metrics);
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S> Drop for StreamGuard<S> {
    fn drop(&mut self) {
        if !self.done {
            // Client disconnected (or the response was aborted): cancel the
            // upstream connection and release the reservation exactly once.
            self.token.cancel();
            self.scheduler.complete(self.id, Completion::Cancelled);
        }
    }
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::router;
    use crate::config::{
        AdminConfig, BackendConfig, DefaultsConfig, EndpointConfig, GatewayConfig, HealthConfig,
        MaxParallel, ProfileConfig, ServerConfig, Strategy, UpdatesConfig,
    };
    use crate::monitor::{NodeHealth, NodeStates};
    use crate::scheduler;
    use crate::testutil::{spawn_mock, wait_until};
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    fn backend_cfg(id: &str, endpoint: String, max_parallel: u32, rank: u32) -> BackendConfig {
        BackendConfig {
            id: id.to_string(),
            endpoints: vec![EndpointConfig {
                url: endpoint.parse().unwrap(),
                authorization: None,
            }],
            model_family: Some("test-model".into()),
            backend_model: "test-model-gguf".into(),
            quantization: Some(format!("q{rank}")),
            quality_rank: rank,
            max_parallel: MaxParallel::Fixed(max_parallel),
            enabled: true,
            health: HealthConfig {
                path: "/health".into(),
                probe_interval: Duration::from_secs(30),
                probe_timeout: Duration::from_secs(1),
                failure_threshold: 2,
                recovery_threshold: 1,
            },
            slots_path: None,
            metrics_path: None,
            use_slots_for_capacity: false,
            check_slots_before_dispatch: false,
            probe_slots_interval: true,
            multimodal: None,
            process: None,
        }
    }

    fn profile_cfg(id: &str, targets: &[&str], strategy: Strategy) -> ProfileConfig {
        ProfileConfig {
            id: id.to_string(),
            display_name: id.to_string(),
            strategy,
            targets: targets.iter().map(|s| s.to_string()).collect(),
            max_rank: None,
            wait_for_better_model_ms: 0,
            queue_priority: 0,
        }
    }

    fn config_with(backends: Vec<BackendConfig>, profiles: Vec<ProfileConfig>) -> GatewayConfig {
        GatewayConfig {
            server: ServerConfig {
                bind: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
                request_body_limit_bytes: 32 * 1024 * 1024,
                shutdown_grace: Duration::from_secs(1),
            },
            admin: AdminConfig { token: None },
            defaults: DefaultsConfig {
                max_queued: 64,
                queue_wait_timeout: Duration::from_secs(300),
                total_request_timeout: Duration::from_secs(30),
                max_per_session_pending: 8,
            },
            session_header: None,
            backends,
            profiles,
            aliases: HashMap::new(),
            // ADR-026: disabled in tests - the update endpoints must never
            // reach the network from a test run.
            updates: UpdatesConfig {
                enabled: false,
                ..Default::default()
            },
            fullscreen: crate::config::FullscreenConfig::default(),
        }
    }

    /// Spawn the full gateway (scheduler + API) against already-running mock
    /// backends. Returns the base URL.
    async fn spawn_gateway(
        cfg: GatewayConfig,
        health: &[(&str, NodeHealth)],
    ) -> (String, scheduler::SchedulerHandle, CancellationToken) {
        let config = Arc::new(cfg);
        let ids: Vec<String> = config.backends.iter().map(|b| b.id.clone()).collect();
        let states = NodeStates::new(&ids);
        for (id, h) in health {
            states.force_health(id, *h).await;
        }
        let token = CancellationToken::new();
        let (handle, _join) = scheduler::spawn(
            config.clone(),
            states.clone(),
            None,
            token.clone(),
            Duration::from_millis(10),
        );
        let state = AppState::new(config, handle.clone(), states, token.clone());
        let app = router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), handle, token)
    }

    /// Mock upstream: non-streaming echo with usage + timings fields.
    fn echo_app() -> axum::Router {
        async fn echo(Json(body): Json<Value>) -> Json<Value> {
            Json(json!({
                "id": "chatcmpl-mock",
                "object": "chat.completion",
                "model": body.get("model").cloned().unwrap_or(Value::Null),
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "pong"},
                    "finish_reason": "stop"
                }],
                "usage": {"prompt_tokens": 7, "completion_tokens": 1, "total_tokens": 8},
                "timings": {"prompt_per_second": 10.5, "predicted_per_second": 42.25}
            }))
        }
        axum::Router::new().route("/v1/chat/completions", axum::routing::post(echo))
    }

    /// Mock upstream: SSE stream with two frames + [DONE].
    fn sse_app() -> axum::Router {
        async fn sse() -> Response {
            let frames = "data: {\"choices\":[{\"delta\":{\"content\":\"He\"}}]}\n\n\
                          data: {\"choices\":[{\"delta\":{\"content\":\"llo\"}}]}\n\n\
                          data: [DONE]\n\n";
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .body(Body::from(frames))
                .unwrap()
        }
        axum::Router::new().route("/v1/chat/completions", axum::routing::post(sse))
    }

    /// Mock upstream: SSE stream ending with a llama.cpp-style terminal
    /// usage frame (what a backend sends when the client requested
    /// `stream_options.include_usage`).
    fn sse_usage_app() -> axum::Router {
        async fn sse() -> Response {
            let frames = "data: {\"choices\":[{\"delta\":{\"content\":\"He\"}}]}\n\n\
                          data: {\"choices\":[],\"usage\":{\"prompt_tokens\":27,\"completion_tokens\":8,\"total_tokens\":35},\"timings\":{\"prompt_per_second\":10.77,\"predicted_per_second\":9.13}}\n\n\
                          data: [DONE]\n\n";
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .body(Body::from(frames))
                .unwrap()
        }
        axum::Router::new().route("/v1/chat/completions", axum::routing::post(sse))
    }

    fn chat_body(model: &str, stream: bool) -> String {
        json!({
            "model": model,
            "messages": [{"role": "user", "content": "ping"}],
            "stream": stream
        })
        .to_string()
    }

    /// Poll `/admin/status` until the activity ring has at least one entry
    /// (the completion is delivered to the actor asynchronously).
    async fn wait_status_with_activity(base: &str) -> Value {
        let client = reqwest::Client::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let v: Value = client
                .get(format!("{base}/admin/status"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if v["recent"].as_array().is_some_and(|r| !r.is_empty()) {
                return v;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "activity entry never appeared"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// ADR-021: structural vision scan (pure helper, no HTTP involved).
    #[test]
    fn requires_vision_scan_detects_image_parts() {
        // String content is pure text.
        let text = json!({"messages": [{"role": "user", "content": "hi"}]});
        assert!(!requires_vision(&text));

        // Mixed parts with an image_url part are vision.
        let image = json!({"messages": [{"role": "user", "content": [
            {"type": "text", "text": "what is this?"},
            {"type": "image_url", "image_url": {"url": "http://x/img.png"}}
        ]}]});
        assert!(requires_vision(&image));

        // image_url part without an explicit type is still an image.
        let typeless = json!({"messages": [{"role": "user", "content": [
            {"image_url": {"url": "http://x/img.png"}}
        ]}]});
        assert!(requires_vision(&typeless));

        // Multi-turn: vision in any message counts.
        let multi = json!({"messages": [
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "hello"},
            {"role": "user", "content": [{"type": "image_url", "image_url": {"url": "u"}}]}
        ]});
        assert!(requires_vision(&multi));
    }

    /// ADR-021: an image request with no capable backend is rejected at
    /// submit with 400 — it must not sit in the queue.
    #[tokio::test]
    async fn vision_request_without_capable_backend_returns_400() {
        let up = spawn_mock(echo_app()).await;
        let mut b1 = backend_cfg("b1", format!("http://{up}"), 1, 0);
        b1.multimodal = Some(false); // text-only
        let cfg = config_with(
            vec![b1],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&json!({
                "model": "p1",
                "messages": [{"role": "user", "content": [
                    {"type": "text", "text": "look"},
                    {"type": "image_url", "image_url": {"url": "http://x/i.png"}}
                ]}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["error"]["code"], "vision_not_supported");
        assert_eq!(v["error"]["type"], "invalid_request_error");
        token.cancel();
    }

    /// ADR-021 user caveat: unset capability = no restriction — an image
    /// request still routes to a backend without the `multimodal` key.
    #[tokio::test]
    async fn vision_request_reaches_unrestricted_backend() {
        let up = spawn_mock(echo_app()).await;
        // b1 has multimodal: None (unset).
        let cfg = config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 0)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&json!({
                "model": "p1",
                "messages": [{"role": "user", "content": [
                    {"type": "image_url", "image_url": {"url": "http://x/i.png"}}
                ]}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        token.cancel();
    }

    #[tokio::test]
    async fn models_lists_profiles_and_aliases() {
        let cfg = config_with(
            vec![backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1)],
            vec![profile_cfg("qwen-quality", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[]).await;
        let client = reqwest::Client::new();
        let resp: Value = client
            .get(format!("{base}/v1/models"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp["object"], "list");
        let ids: Vec<&str> = resp["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_str().unwrap())
            .collect();
        assert!(ids.contains(&"qwen-quality"));
        token.cancel();
    }

    /// Config variant with a small request-body limit (Phase 9 body-limit test).
    fn config_with_body_limit(
        backends: Vec<BackendConfig>,
        profiles: Vec<ProfileConfig>,
        limit: u64,
    ) -> GatewayConfig {
        let mut cfg = config_with(backends, profiles);
        cfg.server.request_body_limit_bytes = limit;
        cfg
    }

    #[tokio::test]
    async fn chat_oversized_body_returns_413_with_envelope() {
        let up = spawn_mock(echo_app()).await;
        let cfg = config_with_body_limit(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
            256, // tiny limit so the test body clearly overflows
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        // Body well over the 256-byte limit.
        let big = "x".repeat(1024);
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .body(
                json!({"model": "p1", "messages": [{"role": "user", "content": big}]}).to_string(),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["error"]["code"], "request_too_large");
        assert_eq!(v["error"]["type"], "invalid_request_error");
        token.cancel();
    }

    #[tokio::test]
    async fn chat_non_stream_success_passthrough() {
        let up = spawn_mock(echo_app()).await;
        let cfg = config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        // Upstream body passed through byte-for-byte (usage preserved).
        assert_eq!(v["usage"]["total_tokens"], 8);
        assert_eq!(v["choices"][0]["message"]["content"], "pong");
        token.cancel();
    }

    /// ADR-019: end-to-end, chat requests carry the backend's configured
    /// Authorization header; the upstream requires it.
    #[tokio::test]
    async fn chat_forwards_backend_authorization() {
        use axum::response::IntoResponse;
        async fn guarded(
            headers: axum::http::HeaderMap,
            Json(body): Json<Value>,
        ) -> axum::response::Response {
            let ok = headers.get("authorization").and_then(|v| v.to_str().ok())
                == Some("Bearer gw-token");
            if ok {
                axum::Json(json!({
                    "id": "chatcmpl-mock",
                    "object": "chat.completion",
                    "model": body.get("model").cloned().unwrap_or(Value::Null),
                    "choices": [{
                        "index": 0,
                        "message": {"role": "assistant", "content": "pong"},
                        "finish_reason": "stop"
                    }]
                }))
                .into_response()
            } else {
                axum::http::StatusCode::UNAUTHORIZED.into_response()
            }
        }
        let up = spawn_mock(
            axum::Router::new().route("/v1/chat/completions", axum::routing::post(guarded)),
        )
        .await;
        let mut backend = backend_cfg("b1", format!("http://{up}"), 1, 1);
        backend.endpoints[0].authorization = Some("Bearer gw-token".into());
        let cfg = config_with(
            vec![backend],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["choices"][0]["message"]["content"], "pong");
        token.cancel();
    }

    #[tokio::test]
    async fn chat_stream_passthrough_preserves_frames_and_done() {
        let up = spawn_mock(sse_app()).await;
        let cfg = config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", true)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            resp.headers()
                .get("content-type")
                .unwrap()
                .to_str()
                .unwrap()
                .contains("text/event-stream")
        );
        let body = resp.text().await.unwrap();
        assert!(body.contains("data: {"));
        assert!(body.contains("data: [DONE]"));
        assert_eq!(body.matches("data: ").count(), 3);
        token.cancel();
    }

    /// Dashboard metrics: a non-stream response's usage/timings are captured
    /// into the activity ring and served by `/admin/status`; the client body
    /// itself is unchanged.
    #[tokio::test]
    async fn chat_non_stream_records_metrics_in_activity() {
        let up = spawn_mock(echo_app()).await;
        let cfg = config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        // Passthrough intact.
        assert_eq!(v["usage"]["total_tokens"], 8);

        let st = wait_status_with_activity(&base).await;
        let m = &st["recent"][0]["metrics"];
        assert_eq!(m["prompt_tokens"], 7);
        assert_eq!(m["completion_tokens"], 1);
        assert!((m["prefill_tps"].as_f64().unwrap() - 10.5).abs() < 1e-9);
        assert!((m["decode_tps"].as_f64().unwrap() - 42.25).abs() < 1e-9);
        assert!(st["recent"][0]["finished_ago_ms"].is_number());
        token.cancel();
    }

    /// Dashboard metrics for streams: the terminal usage frame is captured
    /// by the observational probe while every frame still passes through
    /// byte-for-byte ([DONE] included).
    #[tokio::test]
    async fn chat_stream_records_metrics_from_usage_frame() {
        let up = spawn_mock(sse_usage_app()).await;
        let cfg = config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", true)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.text().await.unwrap();
        // Passthrough intact: content frame, usage frame, [DONE].
        assert_eq!(body.matches("data: ").count(), 3);
        assert!(body.contains("data: [DONE]"));
        assert!(body.contains("\"prompt_per_second\":10.77"));

        let st = wait_status_with_activity(&base).await;
        let m = &st["recent"][0]["metrics"];
        assert_eq!(m["prompt_tokens"], 27);
        assert_eq!(m["completion_tokens"], 8);
        assert!((m["prefill_tps"].as_f64().unwrap() - 10.77).abs() < 1e-9);
        assert!((m["decode_tps"].as_f64().unwrap() - 9.13).abs() < 1e-9);
        token.cancel();
    }

    #[tokio::test]
    async fn chat_validation_errors() {
        let cfg = config_with(
            vec![backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[]).await;
        let client = reqwest::Client::new();

        // malformed JSON
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .body("{not json")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["error"]["type"], "invalid_request_error");

        // unknown model
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&json!({"model": "nope", "messages": [{"role": "user", "content": "x"}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["error"]["code"], "model_not_found");

        // missing messages
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&json!({"model": "p1"}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // empty messages array
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&json!({"model": "p1", "messages": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        token.cancel();
    }

    #[tokio::test]
    async fn chat_upstream_error_status_preserved() {
        // Mock returns 500; the gateway must preserve it with an envelope.
        async fn boom() -> Response {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": {"message": "upstream exploded"}})),
            )
                .into_response()
        }
        let up = spawn_mock(
            axum::Router::new().route("/v1/chat/completions", axum::routing::post(boom)),
        )
        .await;
        let cfg = config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["error"]["code"], "upstream_error");
        token.cancel();
    }

    #[tokio::test]
    async fn chat_queue_full_returns_429_with_retry_after() {
        // All backends unavailable => everything queues; max_queued=1 makes
        // the second request fail fast with 429 + Retry-After.
        let cfg = {
            let mut c = config_with(
                vec![backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1)],
                vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
            );
            c.defaults.max_queued = 1;
            c
        };
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Unavailable)]).await;
        let client = reqwest::Client::new();
        let body = serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap();

        // First request occupies the queue slot (b1 unavailable => queued).
        let first = tokio::spawn({
            let client = client.clone();
            let base = base.clone();
            let body = body.clone();
            async move {
                client
                    .post(format!("{base}/v1/chat/completions"))
                    .json(&body)
                    .send()
                    .await
                    .unwrap()
                    .status()
            }
        });
        // Give the scheduler a moment to enqueue the first request.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(resp.headers().contains_key("retry-after"));
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["error"]["code"], "queue_full");

        // Cleanup: cancel the queued first request via the gateway shutdown.
        token.cancel();
        let _ = first.await;
    }

    #[tokio::test]
    async fn retry_on_connect_failure_uses_different_backend() {
        // b1 (rank 1) refuses connections; b2 (rank 2) serves. ADR-009: one
        // retry, on a different backend, before committing bytes.
        let up = spawn_mock(echo_app()).await;
        let dead = "http://127.0.0.1:9".to_string(); // discard port: refused
        let cfg = config_with(
            vec![
                backend_cfg("a-dead", dead, 1, 1),
                backend_cfg("b-live", format!("http://{up}"), 1, 2),
            ],
            vec![profile_cfg("p1", &["a-dead", "b-live"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(
            cfg,
            &[
                ("a-dead", NodeHealth::Healthy),
                ("b-live", NodeHealth::Healthy),
            ],
        )
        .await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["choices"][0]["message"]["content"], "pong");
        token.cancel();
    }

    /// ADR-023: a backend with multiple addresses fails over to the next
    /// address when the first refuses connections — no byte reached the
    /// client yet. The dead address has higher priority (index 0).
    #[tokio::test]
    async fn chat_fails_over_to_next_endpoint_on_connect_failure() {
        let up = spawn_mock(echo_app()).await;
        let dead = "http://127.0.0.1:9".to_string(); // discard port: refused
        let mut b1 = backend_cfg("b1", format!("http://{up}"), 1, 1);
        b1.endpoints.insert(
            0,
            EndpointConfig {
                url: dead.parse().unwrap(),
                authorization: None,
            },
        );
        let cfg = config_with(
            vec![b1],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["choices"][0]["message"]["content"], "pong");
        token.cancel();
    }

    /// ADR-023: dispatch starts from the monitor's active address (the
    /// first healthy one in priority order), not blindly from index 0 —
    /// here the monitor already knows address 0 is down.
    #[tokio::test]
    async fn chat_dispatches_to_monitor_active_endpoint() {
        let up = spawn_mock(echo_app()).await;
        let dead = "http://127.0.0.1:9".to_string(); // discard port: refused
        let mut b1 = backend_cfg("b1", format!("http://{up}"), 1, 1);
        b1.endpoints.insert(
            0,
            EndpointConfig {
                url: dead.parse().unwrap(),
                authorization: None,
            },
        );
        let cfg = config_with(
            vec![b1],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let config = Arc::new(cfg);
        let states = NodeStates::new(&["b1".to_string()]);
        // Monitor: address 0 down, address 1 (the live mock) active.
        states
            .force_health_active("b1", NodeHealth::Healthy, Some(1))
            .await;
        let token = CancellationToken::new();
        let (handle, _join) = scheduler::spawn(
            config.clone(),
            states.clone(),
            None,
            token.clone(),
            Duration::from_millis(10),
        );
        let state = AppState::new(config, handle.clone(), states, token.clone());
        let app = router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://{addr}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["choices"][0]["message"]["content"], "pong");
        token.cancel();
    }

    #[tokio::test]
    async fn stream_client_disconnect_cancels_upstream() {
        // Mock sends one frame then holds the stream open. The client reads
        // the first frame and disconnects; the gateway must drop the upstream
        // connection (observable via the mock's stream Drop).
        let gone = Arc::new(AtomicBool::new(false));
        let up = spawn_mock(slow_sse_app(gone.clone())).await;
        let cfg = config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", true)).unwrap())
            .send()
            .await
            .unwrap();
        // Read the first frame, then drop everything (client disconnect).
        let mut stream = resp.bytes_stream();
        let _first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("first frame in time")
            .expect("stream item")
            .expect("ok chunk");
        drop(stream);
        drop(_first);
        assert!(
            wait_until(|| gone.load(Ordering::SeqCst), Duration::from_secs(5)).await,
            "upstream stream was not cancelled after client disconnect"
        );
        token.cancel();
    }

    /// Mock SSE app: emits one frame, then holds the stream open. The
    /// wrapped stream's `Drop` fires when the gateway cancels the upstream
    /// connection (client disconnect).
    fn slow_sse_app(gone: Arc<AtomicBool>) -> axum::Router {
        async fn slow(State(gone): State<Arc<AtomicBool>>) -> Response {
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(OneFrameStream { gone, sent: false }))
                .unwrap()
        }
        axum::Router::new()
            .route("/v1/chat/completions", axum::routing::post(slow))
            .with_state(gone)
    }

    struct OneFrameStream {
        gone: Arc<AtomicBool>,
        sent: bool,
    }

    impl Stream for OneFrameStream {
        type Item = Result<Bytes, std::io::Error>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.get_mut();
            if !this.sent {
                this.sent = true;
                return Poll::Ready(Some(Ok(Bytes::from(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n",
                ))));
            }
            // Hold the stream open without a wake source; when the gateway
            // drops it (client disconnect), `Drop` below fires.
            Poll::Pending
        }
    }

    /// A-17 / ADR-009: once stream bytes are committed downstream, an
    /// upstream mid-stream failure must NOT trigger a retry — the stream
    /// terminates (with an error), and the upstream is contacted exactly
    /// once. A retry after commit would show up as a second hit.
    #[tokio::test]
    async fn no_retry_after_stream_bytes_committed() {
        let hits = Arc::new(AtomicUsize::new(0));
        let up = spawn_mock(flaky_sse_app(hits.clone())).await;
        let cfg = config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", true)).unwrap())
            .send()
            .await
            .unwrap();
        // Headers committed before any body byte: 200 + SSE.
        assert_eq!(resp.status(), StatusCode::OK);
        let mut stream = resp.bytes_stream();
        // First frame arrives downstream — the commit point is passed.
        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("first frame in time")
            .expect("stream item")
            .expect("ok chunk");
        assert!(first.starts_with(b"data: "));
        // Upstream then fails mid-stream: the stream must terminate (error
        // or abrupt end), never restart from the beginning.
        let second = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;
        match second {
            Ok(Some(Err(_))) | Ok(None) | Err(_) => {} // terminated as expected
            Ok(Some(Ok(chunk))) => {
                panic!("unexpected second frame after mid-stream failure: {chunk:?}")
            }
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "upstream must be contacted exactly once (no retry after commit, ADR-009)"
        );
        token.cancel();
    }

    /// Mock app: counts hits; each request emits one SSE frame, waits briefly
    /// (so the frame reaches the client — commit point passed), then the body
    /// stream fails hard (simulated mid-stream upstream failure).
    fn flaky_sse_app(hits: Arc<AtomicUsize>) -> axum::Router {
        use futures_util::stream;
        async fn flaky(State(hits): State<Arc<AtomicUsize>>) -> Response {
            hits.fetch_add(1, Ordering::SeqCst);
            let frame = stream::once(async {
                Ok::<Bytes, std::io::Error>(Bytes::from(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n",
                ))
            });
            let fail = stream::once(async {
                // Let hyper flush the frame downstream before failing; the
                // client must have committed bytes by the time this fires.
                tokio::time::sleep(Duration::from_millis(200)).await;
                Err(std::io::Error::other(
                    "simulated mid-stream upstream failure",
                ))
            });
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(frame.chain(fail)))
                .unwrap()
        }
        axum::Router::new()
            .route("/v1/chat/completions", axum::routing::post(flaky))
            .with_state(hits)
    }

    impl Drop for OneFrameStream {
        fn drop(&mut self) {
            self.gone.store(true, Ordering::SeqCst);
        }
    }

    // -----------------------------------------------------------------------
    // ADR-024: pre-dispatch occupancy check (check_slots_before_dispatch)
    // -----------------------------------------------------------------------

    /// Mock upstream: chat echo + a `/slots` endpoint with a fixed busy
    /// state; counts chat hits and slot reads separately.
    fn slots_echo_app(
        busy: bool,
        chat_hits: Arc<AtomicUsize>,
        slot_hits: Arc<AtomicUsize>,
    ) -> axum::Router {
        type SlotsState = (bool, Arc<AtomicUsize>, Arc<AtomicUsize>);
        async fn echo(
            State((_busy, chat_hits, _slot_hits)): State<SlotsState>,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            chat_hits.fetch_add(1, Ordering::SeqCst);
            Json(json!({
                "id": "chatcmpl-mock",
                "object": "chat.completion",
                "model": body.get("model").cloned().unwrap_or(Value::Null),
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "pong"},
                    "finish_reason": "stop"
                }],
                "usage": {"prompt_tokens": 7, "completion_tokens": 1, "total_tokens": 8}
            }))
        }
        async fn slots(State((busy, _chat_hits, slot_hits)): State<SlotsState>) -> Json<Value> {
            slot_hits.fetch_add(1, Ordering::SeqCst);
            Json(json!([{"id": 0, "is_processing": busy}]))
        }
        axum::Router::new()
            .route("/v1/chat/completions", axum::routing::post(echo))
            .route("/slots", axum::routing::get(slots))
            .with_state((busy, chat_hits, slot_hits))
    }

    /// ADR-024: the pre-dispatch check re-reads `/slots`; a backend busy
    /// with external work is not used even when better-ranked — the
    /// assignment is yielded and the request lands on the alternate.
    #[tokio::test]
    async fn jit_check_defers_busy_backend_to_alternate() {
        let (chat_a, slots_a) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let up_a = spawn_mock(slots_echo_app(true, chat_a.clone(), slots_a.clone())).await;
        let up_b = spawn_mock(echo_app()).await;
        let mut b1 = backend_cfg("a-busy", format!("http://{up_a}"), 1, 1);
        b1.slots_path = Some("/slots".into());
        b1.use_slots_for_capacity = true;
        b1.check_slots_before_dispatch = true;
        let b2 = backend_cfg("b-free", format!("http://{up_b}"), 1, 2);
        let cfg = config_with(
            vec![b1, b2],
            vec![profile_cfg("p1", &["a-busy", "b-free"], Strategy::Quality)],
        );
        let (base, h, token) = spawn_gateway(
            cfg,
            &[
                ("a-busy", NodeHealth::Healthy),
                ("b-free", NodeHealth::Healthy),
            ],
        )
        .await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["choices"][0]["message"]["content"], "pong");
        // The busy backend was checked (JIT read) but never served.
        assert_eq!(
            slots_a.load(Ordering::SeqCst),
            1,
            "JIT check must read /slots once"
        );
        assert_eq!(
            chat_a.load(Ordering::SeqCst),
            0,
            "busy backend must not serve"
        );
        // The request completed on the alternate backend.
        let snap = h.snapshot().await;
        let last = snap.recent.back().expect("activity entry");
        assert_eq!(last.entry.backend.as_deref(), Some("b-free"));
        token.cancel();
    }

    /// ADR-024: the check fails open — a backend whose `/slots` is missing
    /// (404) still serves; missing data never penalises (ADR-022).
    #[tokio::test]
    async fn jit_check_fail_open_when_slots_missing() {
        let up = spawn_mock(echo_app()).await; // no /slots route -> 404
        let mut b1 = backend_cfg("b1", format!("http://{up}"), 1, 1);
        b1.slots_path = Some("/slots".into());
        b1.use_slots_for_capacity = true;
        b1.check_slots_before_dispatch = true;
        let cfg = config_with(
            vec![b1],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "missing /slots must not block dispatch"
        );
        token.cancel();
    }

    /// ADR-024: a free slot passes the check; the backend serves.
    #[tokio::test]
    async fn jit_check_proceeds_when_slot_free() {
        let (chat_hits, slot_hits) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let up = spawn_mock(slots_echo_app(false, chat_hits.clone(), slot_hits.clone())).await;
        let mut b1 = backend_cfg("b1", format!("http://{up}"), 1, 1);
        b1.slots_path = Some("/slots".into());
        b1.use_slots_for_capacity = true;
        b1.check_slots_before_dispatch = true;
        let cfg = config_with(
            vec![b1],
            vec![profile_cfg("p1", &["b1"], Strategy::Quality)],
        );
        let (base, _h, token) = spawn_gateway(cfg, &[("b1", NodeHealth::Healthy)]).await;
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            slot_hits.load(Ordering::SeqCst),
            1,
            "JIT check must read /slots"
        );
        assert_eq!(
            chat_hits.load(Ordering::SeqCst),
            1,
            "backend serves exactly once"
        );
        token.cancel();
    }

    /// ADR-024: when every backend is busy, deferrals settle in the queue
    /// instead of cycling — the fed-back observations make the policy see
    /// both backends occupied (bounded JIT reads, no yield/resubmit hot
    /// loop), and the request waits like any all-busy request.
    #[tokio::test]
    async fn jit_check_all_busy_settles_in_queue() {
        let (chat_a, slots_a) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (chat_b, slots_b) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let up_a = spawn_mock(slots_echo_app(true, chat_a.clone(), slots_a.clone())).await;
        let up_b = spawn_mock(slots_echo_app(true, chat_b.clone(), slots_b.clone())).await;
        let mut b1 = backend_cfg("a-busy", format!("http://{up_a}"), 1, 1);
        b1.slots_path = Some("/slots".into());
        b1.use_slots_for_capacity = true;
        b1.check_slots_before_dispatch = true;
        let mut b2 = backend_cfg("b-busy", format!("http://{up_b}"), 1, 2);
        b2.slots_path = Some("/slots".into());
        b2.use_slots_for_capacity = true;
        b2.check_slots_before_dispatch = true;
        let cfg = config_with(
            vec![b1, b2],
            vec![profile_cfg("p1", &["a-busy", "b-busy"], Strategy::Quality)],
        );
        let (base, h, token) = spawn_gateway(
            cfg,
            &[
                ("a-busy", NodeHealth::Healthy),
                ("b-busy", NodeHealth::Healthy),
            ],
        )
        .await;
        let client = reqwest::Client::new();
        // The request must not complete while both backends are busy.
        let pending = tokio::time::timeout(
            Duration::from_millis(500),
            client
                .post(format!("{base}/v1/chat/completions"))
                .json(&serde_json::from_str::<Value>(&chat_body("p1", false)).unwrap())
                .send(),
        )
        .await;
        assert!(
            pending.is_err(),
            "request must wait in the queue, not complete"
        );
        let snap = h.snapshot().await;
        assert_eq!(snap.queued, 1, "deferrals must settle in the queue");
        // Bounded work: one JIT read per backend, then the policy sees both
        // occupied (fed-back observations) — no hot yield/resubmit loop.
        assert_eq!(
            slots_a.load(Ordering::SeqCst) + slots_b.load(Ordering::SeqCst),
            2,
            "exactly one JIT read per backend"
        );
        assert_eq!(
            chat_a.load(Ordering::SeqCst) + chat_b.load(Ordering::SeqCst),
            0,
            "busy backends must not serve"
        );
        token.cancel();
    }
}
