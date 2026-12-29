//! Domain types shared by the scheduler, queue, and admin surfaces.
//!
//! The domain layer is deliberately decoupled from axum/HTTP types (see
//! `references/architecture.md`): HTTP handlers convert requests into
//! `QueuedRequest` and convert scheduler results back to HTTP/SSE at the
//! boundary.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;

pub type RequestId = u64;
pub type BackendId = String;
pub type ProfileId = String;
/// Normalized, bounded session identity (see ADR-006). Never logged raw.
pub type SessionKey = String;

/// Lifecycle states of a gateway request. A request is in exactly one state
/// at a time (architecture invariant 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestState {
    /// Accepted, waiting for a backend.
    Queued,
    /// A backend slot is reserved; upstream call in progress.
    Assigned,
    /// Terminal: upstream finished successfully.
    Completed,
    /// Terminal: upstream failed.
    Failed,
    /// Terminal: client cancelled (while queued or running).
    Cancelled,
    /// Terminal: queue wait or total request deadline expired.
    TimedOut,
    /// Terminal: the backend(s) that could serve this request were
    /// suspended by process management (ADR-028) and the work could not
    /// be rerouted.
    Suspended,
}

/// Why a request is waiting instead of dispatched. Surfaced in the dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    /// No eligible backend currently has a free slot.
    NoCapacity,
    /// No eligible backend is healthy (all down / disabled / below floor).
    NoEligibleBackend,
    /// Another request from the same session is assigned (ordering guard).
    SessionBusy,
    /// quality strategy: waiting for the best-ranked backend within the
    /// configured wait-for-better budget (Phase-5 quality semantics).
    QualityWait,
}

/// A request accepted by the gateway, awaiting or holding a backend slot.
#[derive(Debug)]
pub struct QueuedRequest {
    pub id: RequestId,
    pub profile: ProfileId,
    /// `None` when the client supplied no stable session identity: the
    /// request is routable but gets no affinity and no serialization.
    pub session: Option<SessionKey>,
    pub submitted_at: Instant,
    /// Hard deadline (queue wait / total request timeout), absolute instant.
    pub deadline: Instant,
    pub stream: bool,
    /// ADR-021: the request carries image content parts. Dispatch only to
    /// backends not explicitly marked `multimodal: false` (unset capability
    /// = no restriction, "missing never penalises").
    pub requires_vision: bool,
    /// Client body JSON (model field already resolved; kept as-is for the
    /// backend client, which rewrites `model` upstream per ADR-010).
    pub body: std::sync::Arc<Value>,
    /// Configured bounded priority tie-breaker (profile `queue_priority`).
    pub priority: i32,
    /// Backends that failed at the connection level during this request's
    /// lifetime (ADR-009 retry: never retry onto the same backend). The
    /// selection policies exclude them.
    pub avoid: Vec<BackendId>,
    /// Event channel owned by the submitter. The scheduler sends the
    /// acceptance decision first, then (for queued requests) exactly one
    /// terminal scheduling event: `Dispatched`, `Cancelled`, or `TimedOut`.
    pub reply: Option<mpsc::UnboundedSender<SubmitEvent>>,
}

impl QueuedRequest {
    /// Age since submission.
    pub fn age(&self) -> Duration {
        self.submitted_at.elapsed()
    }
    /// Time remaining until the deadline (saturating at zero).
    pub fn time_left(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }
}

/// Events delivered to the submitter over `QueuedRequest::reply`.
///
/// Protocol: exactly one acceptance decision first (`AcceptedQueued`,
/// `AcceptedAssigned`, or `Rejected`), then — for queued requests only —
/// exactly one terminal scheduling event (`Dispatched`, `Cancelled`, or
/// `TimedOut`). This maps onto ADR-007 strategy A: the HTTP layer can hold
/// the connection and wait for `Dispatched` before committing a response.
#[derive(Debug, Clone)]
pub enum SubmitEvent {
    /// Accepted and waiting in the bounded queue.
    AcceptedQueued,
    /// Reserved slot on this backend; the caller performs the upstream call
    /// and must report the terminal result with `SchedulerHandle::complete`.
    AcceptedAssigned { backend: BackendId },
    /// Not accepted (see reason). Client should back off.
    Rejected(RejectReason),
    /// A queued request was dispatched to a backend.
    Dispatched { backend: BackendId },
    /// A queued request was cancelled by the client.
    Cancelled,
    /// A queued request's deadline expired.
    TimedOut,
    /// ADR-028: a queued request was failed because the backend that could
    /// serve it was suspended (process stopped by process management).
    /// `retry_after_secs` feeds the `Retry-After` hint for client backoff.
    Suspended { retry_after_secs: u64 },
}

#[derive(Debug, Clone)]
pub enum RejectReason {
    /// Global queue is full. `retry_after_secs` feeds the `Retry-After`
    /// header (ADR-008: default 5).
    QueueFull { retry_after_secs: u64 },
    /// Too many pending requests for this session.
    SessionPendingLimit,
    /// Gateway is draining/shutting down.
    ShuttingDown,
    /// Unknown model/profile id (also covers unroutable profiles).
    UnknownProfile,
    /// ADR-028: every backend that could serve the request's profile is
    /// suspended (managed process stopped/stopping). Retryable.
    AllTargetsSuspended { retry_after_secs: u64 },
}

/// Terminal result of an upstream call, reported back to the scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    Ok,
    Err,
    Cancelled,
}

/// Per-request usage/speed metrics reported by the backend. Every field
/// is optional: not every backend reports usage/timings, and the gateway
/// never fabricates values. Shapes (llama.cpp, verified against a live
/// node): `usage.prompt_tokens`, `usage.completion_tokens`,
/// `timings.prompt_per_second` (prefill), `timings.predicted_per_second`
/// (decode). Streaming responses only carry the terminal usage frame when
/// the client requested `stream_options.include_usage`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub struct RequestMetrics {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    /// Prefill speed, tokens/sec.
    pub prefill_tps: Option<f64>,
    /// Decode (generation) speed, tokens/sec.
    pub decode_tps: Option<f64>,
}

impl RequestMetrics {
    /// True when the backend reported nothing at all (no usage, no timings).
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Bounded recent-activity entry (dashboard/audit). Never contains prompt
/// bodies or raw session ids (only redacted labels).
#[derive(Debug, Clone, Serialize)]
pub struct ActivityEntry {
    pub request_id: RequestId,
    pub profile: ProfileId,
    pub backend: Option<BackendId>,
    pub session_label: Option<String>,
    pub state: RequestState,
    pub queued_ms: u64,
    pub total_ms: u64,
    /// Backend-reported metrics, when the backend reported any.
    pub metrics: Option<RequestMetrics>,
    /// When the request reached a terminal state (server monotonic clock;
    /// feeds `finished_ago_ms` in snapshots — never serialized).
    #[serde(skip)]
    pub finished_at: Instant,
}

/// Read-only view of a bounded activity entry for snapshots: the stored
/// entry plus the server-computed age since it finished (same clock
/// source as `ActiveInfo::running_ms`).
#[derive(Debug, Clone, Serialize)]
pub struct ActivityInfo {
    #[serde(flatten)]
    pub entry: ActivityEntry,
    /// Time since the request reached a terminal state.
    pub finished_ago_ms: u64,
}

/// Read-only queue view for admin/dashboard snapshots.
#[derive(Debug, Clone, Serialize)]
pub struct QueueInfo {
    pub request_id: RequestId,
    pub profile: ProfileId,
    pub session_label: Option<String>,
    pub age_ms: u64,
    pub reason: WaitReason,
    pub time_left_ms: u64,
}

/// Read-only view of a currently assigned (in-flight) request for
/// admin/dashboard snapshots. Never contains prompt bodies or raw session
/// ids (only redacted labels — same contract as `ActivityEntry`).
#[derive(Debug, Clone, Serialize)]
pub struct ActiveInfo {
    pub request_id: RequestId,
    pub profile: ProfileId,
    pub backend: BackendId,
    pub session_label: Option<String>,
    /// Time since the request was assigned to its backend.
    pub running_ms: u64,
    /// Total time since submission (queue wait + running).
    pub age_ms: u64,
    /// Whether the client asked for an SSE stream.
    pub stream: bool,
}

/// Read-only per-backend view for admin/dashboard snapshots.
#[derive(Debug, Clone, Serialize)]
pub struct BackendInfo {
    pub backend_id: BackendId,
    pub health: crate::monitor::NodeHealth,
    /// Active address base URL (ADR-023): the first healthy address in
    /// priority order. `None` while no address is healthy or the backend
    /// was never probed. URLs are never exported to Prometheus (ADR-023
    /// point 5): this is UI/admin-status only.
    pub active_base_url: Option<String>,
    pub active: usize,
    pub max_parallel: u32,
    /// `true` when this backend's `max_parallel` is `auto` (ADR-025): the
    /// capacity above is the resolved value (last observed `/slots` total,
    /// or 1 before the first observation), not a configured constant.
    pub max_parallel_auto: bool,
    pub quality_rank: u32,
    pub quantization: Option<String>,
    /// Backend-reported slot occupancy from the latest `/slots` observation
    /// (ADR-020): busy / total slots — the node's *real* occupancy,
    /// including work that did not come through this gateway. `None` when
    /// no valid observation exists (flag off, no `slots_path`, malformed or
    /// empty body — ADR-022: an empty array is "no data", not "zero").
    pub slots_busy: Option<usize>,
    pub slots_total: Option<usize>,
    /// Busy slots that are NOT this gateway's own work: the observed busy
    /// count minus the gateway's in-flight reservations on the backend,
    /// clamped at zero. `None` when there is no valid `/slots` observation.
    /// Display estimate only — the observation can lag the live reservation
    /// count — and never a scheduling input (architecture invariant 9).
    pub slots_busy_external: Option<usize>,
}

/// One consistent, immutable snapshot for dashboard/admin reads. Snapshots
/// can never reserve or release capacity (architecture invariant 9).
#[derive(Debug, Clone, Default, Serialize)]
pub struct Snapshot {
    pub active: usize,
    pub queued: usize,
    pub backends: Vec<BackendInfo>,
    /// Currently assigned (in-flight) requests, ordered by request id.
    pub active_requests: Vec<ActiveInfo>,
    pub queue: Vec<QueueInfo>,
    pub recent: VecDeque<ActivityInfo>,
}

/// Bounded capacity of the activity ring buffer.
pub const ACTIVITY_RING_MAX: usize = 128;

/// Newtype wrapper keeping activity entries bounded on push.
#[derive(Debug, Clone, Default)]
pub struct ActivityRing {
    entries: VecDeque<ActivityEntry>,
}

impl ActivityRing {
    pub fn push(&mut self, entry: ActivityEntry) {
        if self.entries.len() == ACTIVITY_RING_MAX {
            self.entries.pop_front();
        }
        self.entries.push_back(entry);
    }
    pub fn entries(&self) -> &VecDeque<ActivityEntry> {
        &self.entries
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
}
