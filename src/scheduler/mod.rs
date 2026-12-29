//! Scheduler actor (ADR-005): a single task owns all mutable scheduling
//! state — bounded queue, slot reservations, session gate, affinity map, and
//! the activity ring. External code exchanges `SchedulerCommand`s over an
//! mpsc channel; each submission carries its reply through
//! `QueuedRequest::reply`. No lock is ever held across upstream I/O because
//! the actor never performs I/O at all.
//!
//! Invariants enforced here (references/architecture.md):
//! 1. At most `max_parallel` reservations per backend.
//! 2. A reservation is acquired exactly once and released exactly once.
//! 3. No two requests of one session are assigned simultaneously.
//! 4. A request is in exactly one lifecycle state at a time.
//! 5. A request is queued or assigned, never both.
//! 6. Transitions are atomic (single owner, serialized mailbox).
//! 7. No lock held during network I/O (no I/O in the actor).
//! 8. The queue is bounded (`defaults.max_queued`).

pub mod affinity;
pub mod policy;
pub mod queue;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::{BackendConfig, GatewayConfig, MaxParallel};
use crate::monitor::{NodeHealth, NodeState, NodeStates};
use crate::types::{
    ActiveInfo, ActivityEntry, ActivityInfo, ActivityRing, BackendId, BackendInfo, Completion,
    ProfileId, QueuedRequest, RejectReason, RequestId, RequestMetrics, RequestState, SessionKey,
    Snapshot, SubmitEvent, WaitReason,
};

use affinity::AffinityMap;
use policy::PolicyDecision;
use queue::{BackendSel, Queue, QueueEntry};

/// Default affinity TTL. The skill requires a TTL; making it configurable is
/// deferred (recorded in WORK_LOG). Restart loses affinity by design.
const DEFAULT_AFFINITY_TTL: Duration = Duration::from_secs(30 * 60);

/// `Retry-After` advertised with queue-full rejections (ADR-008).
const QUEUE_FULL_RETRY_AFTER_SECS: u64 = 5;
/// ADR-028: `Retry-After` hint delivered when a request is failed because
/// its backend(s) are suspended. A managed process needs at least the
/// fullscreen debounce plus model load time to come back, so the hint is
/// deliberately generous.
pub const SUSPENDED_RETRY_AFTER_SECS: u64 = 30;

/// ADR-028: what happens to *queued* requests when a backend is suspended.
/// In-flight requests are never touched by suspension itself (they finish
/// or die with the process; ADR-009 forbids moving committed streams).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueuedAction {
    /// Leave the queue alone: entries keep waiting (they may still be
    /// rerouted to other eligible backends by normal dispatch, or fail on
    /// their own deadlines). Used by the `drain` policy.
    Keep,
    /// Fail queued entries whose profile has no other dispatchable target
    /// (they cannot run until the process returns). Entries with an
    /// alternative stay queued and get rerouted by normal dispatch. Used
    /// by the `redirect` policy.
    FailUnroutable,
    /// Fail every queued entry that targets this backend (among its
    /// profile's targets). Used by the `drop` policy.
    FailAll,
}

/// ADR-028: outcome of a suspension, for logs/tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct SuspendReport {
    /// Requests assigned to the backend at suspension time (left to finish
    /// or die with the process).
    pub in_flight: usize,
    /// Queued requests failed by the suspension.
    pub queued_failed: usize,
}

#[derive(Debug)]
pub enum SchedulerCommand {
    /// Accept (or reject) a request. The outcome is delivered through
    /// `req.reply` exactly once.
    Submit(Box<QueuedRequest>),
    /// Report the terminal result of an assigned upstream call. Releases the
    /// reservation exactly once; duplicate calls are ignored. `metrics`
    /// carries backend-reported usage/speed data (dashboard), when available.
    Complete {
        id: RequestId,
        completion: Completion,
        metrics: Option<RequestMetrics>,
    },
    /// Client cancellation. Removes queued requests immediately; for
    /// assigned requests the reservation is released when the caller later
    /// reports completion (the upstream call is aborted by the caller).
    Cancel { id: RequestId },
    /// ADR-024: the caller's pre-dispatch occupancy check found the assigned
    /// backend busy. Releases the reservation without a terminal report (no
    /// activity entry, no affinity update — the request is not failed); the
    /// caller resubmits it avoiding that backend. Duplicate/unknown ids are
    /// ignored (exactly-once release, same contract as `Complete`).
    Yield { id: RequestId },
    /// Consistent read-only snapshot for dashboard/admin.
    Snapshot(oneshot::Sender<Snapshot>),
    /// ADR-028: suspend a backend (its managed process is being stopped or
    /// is stopped): it is no longer dispatchable, and per `action` pending
    /// work is kept, failed-if-unroutable, or failed outright. The report
    /// comes back through `reply`.
    SuspendBackend {
        backend: BackendId,
        action: QueuedAction,
        reply: oneshot::Sender<SuspendReport>,
    },
    /// Begin draining: stop accepting, cancel the queued backlog.
    Shutdown,
}

/// Info kept for assigned requests (reservation + activity accounting).
#[derive(Debug, Clone)]
struct AssignedInfo {
    backend: BackendId,
    profile: ProfileId,
    session: Option<SessionKey>,
    submitted_at: Instant,
    assigned_at: Instant,
    /// Whether the client asked for an SSE stream (dashboard display).
    stream: bool,
}

struct Scheduler {
    config: Arc<GatewayConfig>,
    states: NodeStates,
    queue: Queue,
    /// backend id -> live reservations. Source of truth for capacity
    /// (gateway-owned; backend /slots is corroborating only).
    reservations: HashMap<BackendId, usize>,
    assigned: HashMap<RequestId, AssignedInfo>,
    /// Sessions with an assigned request (ordering guard).
    session_active: HashMap<SessionKey, RequestId>,
    affinity: AffinityMap,
    activity: ActivityRing,
    cancel_requested: HashSet<RequestId>,
    draining: bool,
    /// backend id -> when its reservation was last released
    /// (`handle_complete`). A `/slots` observation older than this may
    /// still count the request we just finished, so the Snapshot branch
    /// treats it as no data instead of showing a phantom external slot
    /// (phantom-slot fix, Option A).
    last_release_at: HashMap<BackendId, Instant>,
    /// Client for the post-completion `/slots` re-probe (Option B).
    /// `None` disables it (unit tests of the queuing logic). The re-probe
    /// is display-only and never a scheduling input (invariant 9).
    slots_http: Option<reqwest::Client>,
}

/// Phase-5 selection: delegate to the pure policy functions in `policy.rs`
/// with explicit inputs (fake-clock friendly). Returns the decision with a
/// diagnostic reason; `None` when nothing is dispatchable right now (queue
/// reasons are computed separately by `wait_reason`).
#[allow(clippy::too_many_arguments)]
fn select_backend(
    backends: &[BackendConfig],
    profile: &crate::config::ProfileConfig,
    snap: &HashMap<String, NodeState>,
    reservations: &HashMap<BackendId, usize>,
    affinity: &AffinityMap,
    session: Option<&str>,
    now: Instant,
    queued_since: Option<Instant>,
    avoid: &[BackendId],
    requires_vision: bool,
) -> Option<PolicyDecision> {
    let aff = session.and_then(|s| affinity.get(s, now).cloned());
    let input = policy::PolicyInput {
        now,
        backends,
        profile,
        states: snap,
        reservations,
        affinity: aff.as_ref(),
        queued_since,
        avoid,
        requires_vision,
    };
    match policy::decide(&input) {
        policy::PolicyOutcome::Selected(d) => Some(d),
        // WaitBetterModel (quality budget) and NothingDispatchable both mean
        // "not now" — the request stays queued and `wait_reason` explains it.
        policy::PolicyOutcome::WaitBetterModel { .. }
        | policy::PolicyOutcome::NothingDispatchable => None,
    }
}

impl Scheduler {
    fn new(
        config: Arc<GatewayConfig>,
        states: NodeStates,
        slots_http: Option<reqwest::Client>,
    ) -> Self {
        Self {
            queue: Queue::new(config.defaults.max_queued),
            reservations: HashMap::new(),
            assigned: HashMap::new(),
            session_active: HashMap::new(),
            affinity: AffinityMap::new(DEFAULT_AFFINITY_TTL),
            activity: ActivityRing::default(),
            cancel_requested: HashSet::new(),
            draining: false,
            last_release_at: HashMap::new(),
            slots_http,
            config,
            states,
        }
    }

    fn active_total(&self) -> usize {
        self.assigned.len()
    }

    fn reservation(&self, id: &BackendId) -> usize {
        self.reservations.get(id).copied().unwrap_or(0)
    }

    fn try_reserve(&mut self, id: &BackendId, capacity: usize) -> bool {
        let used = self.reservation(id);
        if used >= capacity {
            return false;
        }
        *self.reservations.entry(id.clone()).or_insert(0) += 1;
        true
    }

    /// Release exactly once: only requests present in `assigned` release.
    fn release(&mut self, id: RequestId) -> Option<AssignedInfo> {
        let info = self.assigned.remove(&id)?;
        let entry = self.reservations.entry(info.backend.clone()).or_insert(0);
        *entry = entry.saturating_sub(1);
        if *entry == 0 {
            self.reservations.remove(&info.backend);
        }
        if let Some(session) = &info.session {
            self.session_active.remove(session);
        }
        Some(info)
    }

    /// Attempt immediate dispatch of `req`; reserves a slot and records the
    /// assignment on success. Returns the chosen backend id.
    fn try_assign_now(
        &mut self,
        req: &mut Box<QueuedRequest>,
        snap: &HashMap<String, NodeState>,
    ) -> Option<BackendId> {
        let profile = self.config.resolve_profile(&req.profile)?.clone();
        if let Some(session) = &req.session
            && self.session_active.contains_key(session)
        {
            return None; // ordering guard: session already has work
        }
        let decision = select_backend(
            &self.config.backends,
            &profile,
            snap,
            &self.reservations,
            &self.affinity,
            req.session.as_deref(),
            Instant::now(),
            Some(req.submitted_at),
            &req.avoid,
            req.requires_vision,
        )?;
        debug!(
            request_id = req.id,
            backend = %decision.backend_id,
            reason = ?decision.reason,
            score = decision.score,
            "policy decision (fresh submit)"
        );
        let backend = self
            .config
            .backends
            .iter()
            .find(|b| b.id == decision.backend_id)?
            .clone();
        let capacity = backend
            .max_parallel
            .resolve(snap.get(&backend.id).and_then(|s| s.observed_total()));
        if !self.try_reserve(&backend.id, capacity) {
            return None;
        }
        let id = req.id;
        let backend_id = backend.id.clone();
        self.assigned.insert(
            id,
            AssignedInfo {
                backend: backend_id.clone(),
                profile: req.profile.clone(),
                session: req.session.clone(),
                submitted_at: req.submitted_at,
                assigned_at: Instant::now(),
                stream: req.stream,
            },
        );
        if let Some(session) = &req.session {
            self.session_active.insert(session.clone(), id);
        }
        Some(backend_id)
    }

    /// Why is a request not dispatchable right now? (dashboard reason)
    fn wait_reason(
        &self,
        req: &QueuedRequest,
        profile: &crate::config::ProfileConfig,
        snap: &HashMap<String, NodeState>,
    ) -> WaitReason {
        if let Some(session) = &req.session
            && self.session_active.contains_key(session)
        {
            return WaitReason::SessionBusy;
        }
        let now = Instant::now();
        let aff = req
            .session
            .as_deref()
            .and_then(|s| self.affinity.get(s, now).cloned());
        let input = policy::PolicyInput {
            now,
            backends: &self.config.backends,
            profile,
            states: snap,
            reservations: &self.reservations,
            affinity: aff.as_ref(),
            queued_since: Some(req.submitted_at),
            avoid: &req.avoid,
            requires_vision: req.requires_vision,
        };
        match policy::decide(&input) {
            // Defensive: decide said dispatchable but the caller queued it.
            policy::PolicyOutcome::Selected(_) => WaitReason::NoCapacity,
            policy::PolicyOutcome::WaitBetterModel { .. } => WaitReason::QualityWait,
            policy::PolicyOutcome::NothingDispatchable => {
                if policy::has_eligible(&input) {
                    WaitReason::NoCapacity
                } else {
                    WaitReason::NoEligibleBackend
                }
            }
        }
    }

    fn push_activity(&mut self, entry: ActivityEntry) {
        self.activity.push(entry);
    }

    async fn handle_submit(&mut self, mut req: Box<QueuedRequest>) {
        if self.draining {
            Self::send_event(&req, SubmitEvent::Rejected(RejectReason::ShuttingDown));
            return;
        }
        if self.config.resolve_profile(&req.profile).is_none() {
            Self::send_event(&req, SubmitEvent::Rejected(RejectReason::UnknownProfile));
            return;
        }

        // Per-session pending cap (queued + assigned).
        if let Some(session) = &req.session {
            let pending = self.queue.count_session(session)
                + self
                    .assigned
                    .values()
                    .filter(|a| a.session.as_deref() == Some(session.as_str()))
                    .count();
            if pending >= self.config.defaults.max_per_session_pending {
                Self::send_event(
                    &req,
                    SubmitEvent::Rejected(RejectReason::SessionPendingLimit),
                );
                return;
            }
        }

        let snap = self.states.snapshot().await;
        // Immediate dispatch attempt.
        if let Some(backend) = self.try_assign_now(&mut req, &snap) {
            Self::send_event(&req, SubmitEvent::AcceptedAssigned { backend });
            req.reply = None; // acceptance consumed; no terminal event follows
            return;
        }

        // ADR-028: when every backend that could serve this profile is
        // suspended (managed process stopped/stopping), fail fast instead
        // of queueing work that cannot run until a restart.
        {
            let profile = self.config.resolve_profile(&req.profile).unwrap();
            if !profile.targets.is_empty()
                && profile
                    .targets
                    .iter()
                    .all(|t| snap.get(t).map(|s| s.suspended).unwrap_or(false))
            {
                Self::send_event(
                    &req,
                    SubmitEvent::Rejected(RejectReason::AllTargetsSuspended {
                        retry_after_secs: SUSPENDED_RETRY_AFTER_SECS,
                    }),
                );
                return;
            }
        }

        if self.queue.is_full() {
            Self::send_event(
                &req,
                SubmitEvent::Rejected(RejectReason::QueueFull {
                    retry_after_secs: QUEUE_FULL_RETRY_AFTER_SECS,
                }),
            );
            return;
        }

        let profile = self.config.resolve_profile(&req.profile).unwrap();
        let reason = self.wait_reason(&req, profile, &snap);
        // Take the sender out, push, then hand a clone back to the entry so
        // later terminal events (Dispatched/Cancelled/TimedOut) can reach
        // the submitter. The acceptance decision is sent either way.
        let reply_tx = req.reply.take();
        if self.queue.push(req, reason, Instant::now()) {
            if let Some(tx) = &reply_tx {
                let _ = tx.send(SubmitEvent::AcceptedQueued);
                if let Some(back) = self.queue.back_mut() {
                    back.req.reply = Some(tx.clone());
                }
            }
        } else if let Some(tx) = reply_tx {
            let _ = tx.send(SubmitEvent::Rejected(RejectReason::QueueFull {
                retry_after_secs: QUEUE_FULL_RETRY_AFTER_SECS,
            }));
        }
    }

    fn send_event(req: &QueuedRequest, event: SubmitEvent) {
        if let Some(tx) = &req.reply {
            let _ = tx.send(event);
        }
    }

    async fn handle_complete(
        &mut self,
        id: RequestId,
        completion: Completion,
        metrics: Option<RequestMetrics>,
    ) {
        // Exactly-once release: unknown id => already terminal, ignore.
        let Some(info) = self.release(id) else {
            debug!(
                request_id = id,
                "complete for unknown/already-terminal request"
            );
            return;
        };
        self.cancel_requested.remove(&id);

        // Option A (phantom-slot fix): stamp the release. A `/slots`
        // observation taken before this instant may still count the
        // request we just freed, so the Snapshot branch treats it as
        // stale (no data) rather than phantom external work.
        self.last_release_at
            .insert(info.backend.clone(), Instant::now());

        let state = match completion {
            Completion::Ok => RequestState::Completed,
            Completion::Err => RequestState::Failed,
            Completion::Cancelled => RequestState::Cancelled,
        };

        // Affinity update rule (documented): a request that completed
        // successfully records its backend as the session's soft hint.
        if completion == Completion::Ok
            && let Some(session) = &info.session
        {
            self.affinity
                .set(session, info.backend.clone(), Instant::now());
        }

        let now = Instant::now();
        self.push_activity(ActivityEntry {
            request_id: id,
            profile: info.profile.clone(),
            backend: Some(info.backend.clone()),
            session_label: info.session.as_deref().map(affinity::redacted_label),
            state,
            queued_ms: info
                .assigned_at
                .duration_since(info.submitted_at)
                .as_millis() as u64,
            total_ms: now.duration_since(info.submitted_at).as_millis() as u64,
            metrics,
            finished_at: now,
        });
        debug!(request_id = id, ?state, "request completed");

        // Option B (phantom-slot fix): re-probe /slots so the stale
        // observation is refreshed promptly instead of lingering until
        // the next periodic probe. Fire-and-forget, display-only.
        self.spawn_slots_refresh(&info.backend);

        // Wake the queue: freed capacity may serve waiters.
        self.dispatch_pass().await;
    }

    /// Option B (phantom-slot fix): fire-and-forget `/slots` re-probe after
    /// this gateway's own request finished on `backend_id`. Refreshes the
    /// display observation so a stale reading (which may still count the
    /// finished request) does not linger as a phantom external slot. No
    /// I/O in the actor: the probe runs in a detached task. Gated on
    /// `probe_slots_interval` + `slots_path`, and on an injected client
    /// (`None` in unit tests disables it).
    fn spawn_slots_refresh(&self, backend_id: &BackendId) {
        let Some(http) = self.slots_http.as_ref() else {
            return;
        };
        let Some(backend) = self
            .config
            .backends
            .iter()
            .find(|b| b.id == *backend_id)
            .cloned()
        else {
            return;
        };
        // TTL backends are never probed (a probe could autoload an evicted
        // model); refresh_slots_once enforces this too, but skipping the
        // spawn here avoids a pointless task per completion.
        if !backend.probe_slots_interval || backend.slots_path.is_none() {
            return;
        }
        let http = http.clone();
        let states = self.states.clone();
        tokio::spawn(async move {
            crate::monitor::refresh_slots_once(&http, &backend, &states).await;
        });
    }

    /// ADR-024: release an assignment without marking the request terminal.
    /// The caller's pre-dispatch occupancy check found the backend busy with
    /// work that is not this gateway's; the request will be resubmitted
    /// avoiding that backend. No activity entry (the request did not fail),
    /// no affinity update. The freed capacity may serve waiters.
    async fn handle_yield(&mut self, id: RequestId) {
        // Exactly-once release: unknown id => already terminal/yielded.
        let Some(info) = self.release(id) else {
            debug!(
                request_id = id,
                "yield for unknown/already-terminal request"
            );
            return;
        };
        self.cancel_requested.remove(&id);
        debug!(
            request_id = id,
            backend = %info.backend,
            "assignment yielded by pre-dispatch slot check"
        );
        // Wake the queue: the released reservation may serve waiters.
        self.dispatch_pass().await;
    }

    fn handle_cancel(&mut self, id: RequestId) {
        if let Some(mut entry) = self.queue.remove(id) {
            if let Some(tx) = entry.req.reply.take() {
                let _ = tx.send(SubmitEvent::Cancelled);
            }
            let age = entry.req.age();
            let now = Instant::now();
            self.push_activity(ActivityEntry {
                request_id: id,
                profile: entry.req.profile.clone(),
                backend: None,
                session_label: entry.req.session.as_deref().map(affinity::redacted_label),
                state: RequestState::Cancelled,
                queued_ms: age.as_millis() as u64,
                total_ms: age.as_millis() as u64,
                metrics: None,
                finished_at: now,
            });
            debug!(request_id = id, "queued request cancelled");
            return;
        }
        if self.assigned.contains_key(&id) {
            // Upstream call still running in the caller; record intent. The
            // reservation is released when the caller reports completion.
            self.cancel_requested.insert(id);
            debug!(request_id = id, "cancel requested for assigned request");
        }
    }

    fn enforce_deadlines(&mut self) {
        let now = Instant::now();
        for entry in self.queue.expired(now) {
            self.expire_queued(entry, now);
        }
        // Independent queue-wait limit (ADR-008): waiting in the queue is
        // capped by `queue_wait_timeout` even when the total request
        // deadline is farther out.
        let wait_limit = self.config.defaults.queue_wait_timeout;
        for entry in self.queue.expire_wait_timeout(now, wait_limit) {
            self.expire_queued(entry, now);
        }
    }

    /// Emit the terminal `TimedOut` event and activity entry for a queued
    /// request that exceeded its wait budget.
    fn expire_queued(&mut self, mut entry: QueueEntry, now: Instant) {
        if let Some(tx) = entry.req.reply.take() {
            let _ = tx.send(SubmitEvent::TimedOut);
        }
        self.push_activity(ActivityEntry {
            request_id: entry.req.id,
            profile: entry.req.profile.clone(),
            backend: None,
            session_label: entry.req.session.as_deref().map(affinity::redacted_label),
            state: RequestState::TimedOut,
            queued_ms: now.duration_since(entry.enqueued_at).as_millis() as u64,
            total_ms: now.duration_since(entry.req.submitted_at).as_millis() as u64,
            metrics: None,
            finished_at: now,
        });
        warn!(request_id = entry.req.id, "queued request timed out");
    }

    /// ADR-028: suspend a backend and apply `action` to its queued work.
    /// In-flight requests are counted but left alone (they finish or die
    /// with the process). Suspension is orthogonal to probe health: the
    /// monitor keeps probing, and only the process manager clears the flag.
    async fn handle_suspend_backend(
        &mut self,
        backend: BackendId,
        action: QueuedAction,
        reply: oneshot::Sender<SuspendReport>,
    ) {
        self.states.set_suspended(&backend, true).await;

        let in_flight = self
            .assigned
            .values()
            .filter(|a| a.backend == backend)
            .count();

        let mut queued_failed = 0;
        if !matches!(action, QueuedAction::Keep) {
            let snap = self.states.snapshot().await;
            let config = self.config.clone();
            let now = Instant::now();
            // Same disjoint-capture pattern as `dispatch_pass`: the closure
            // touches only the cloned config; the receiver is `self.queue`.
            let doomed = self.queue.extract_matching(|entry| {
                let Some(profile) = config.resolve_profile(&entry.req.profile) else {
                    return false;
                };
                match action {
                    QueuedAction::FailAll => profile.targets.contains(&backend),
                    QueuedAction::FailUnroutable => {
                        // No other dispatchable target for this profile.
                        !profile
                            .targets
                            .iter()
                            .any(|t| snap.get(t).map(|s| s.dispatchable()).unwrap_or(false))
                    }
                    QueuedAction::Keep => false,
                }
            });
            for entry in doomed {
                self.fail_queued(entry, now);
                queued_failed += 1;
            }
        }

        info!(
            backend = %backend,
            ?action,
            in_flight,
            queued_failed,
            "backend suspended by process management"
        );
        let _ = reply.send(SuspendReport {
            in_flight,
            queued_failed,
        });
    }

    /// Emit the terminal `Suspended` event and activity entry for a queued
    /// request failed because its backend(s) are suspended (ADR-028).
    fn fail_queued(&mut self, mut entry: QueueEntry, now: Instant) {
        if let Some(tx) = entry.req.reply.take() {
            let _ = tx.send(SubmitEvent::Suspended {
                retry_after_secs: SUSPENDED_RETRY_AFTER_SECS,
            });
        }
        self.push_activity(ActivityEntry {
            request_id: entry.req.id,
            profile: entry.req.profile.clone(),
            backend: None,
            session_label: entry.req.session.as_deref().map(affinity::redacted_label),
            state: RequestState::Suspended,
            queued_ms: now.duration_since(entry.enqueued_at).as_millis() as u64,
            total_ms: now.duration_since(entry.req.submitted_at).as_millis() as u64,
            metrics: None,
            finished_at: now,
        });
        warn!(
            request_id = entry.req.id,
            "queued request failed: backend suspended"
        );
    }

    /// Try to dispatch as many queued requests as current state allows.
    /// Each iteration: snapshot monitor state, pick the best eligible entry
    /// (aging + fairness + session gate), reserve atomically (single owner →
    /// no race), record assignment, repeat until nothing is dispatchable.
    async fn dispatch_pass(&mut self) {
        loop {
            let snap = self.states.snapshot().await;
            let now = Instant::now();
            // Disjoint field borrows: receiver is `self.queue`, closures
            // touch only other fields (edition-2021 disjoint captures).
            let config = self.config.clone();
            let selected = self.queue.select(
                now,
                |session| {
                    !session
                        .map(|s| self.session_active.contains_key(s))
                        .unwrap_or(false)
                },
                |req| {
                    let profile = config.resolve_profile(&req.profile)?;
                    let decision = select_backend(
                        &config.backends,
                        profile,
                        &snap,
                        &self.reservations,
                        &self.affinity,
                        req.session.as_deref(),
                        now,
                        Some(req.submitted_at),
                        &req.avoid,
                        req.requires_vision,
                    )?;
                    debug!(
                        request_id = req.id,
                        backend = %decision.backend_id,
                        reason = ?decision.reason,
                        score = decision.score,
                        "policy decision (queued dispatch)"
                    );
                    Some(BackendSel {
                        backend_id: decision.backend_id,
                    })
                },
            );
            let Some((mut entry, sel)) = selected else {
                break;
            };

            let backend_cfg = self
                .config
                .backends
                .iter()
                .find(|b| b.id == sel.backend_id)
                .cloned();
            let Some(backend_cfg) = backend_cfg else {
                break;
            };
            let capacity = backend_cfg
                .max_parallel
                .resolve(snap.get(&backend_cfg.id).and_then(|s| s.observed_total()));
            if !self.try_reserve(&backend_cfg.id, capacity) {
                // Capacity vanished between select and reserve (cannot
                // happen inside the single-owner actor, but stay safe):
                // drop the dispatch and let the next pass retry. The entry
                // is already removed, so requeue it.
                warn!(
                    request_id = entry.req.id,
                    backend = %backend_cfg.id,
                    "reservation lost during dispatch; requeueing"
                );
                self.queue.push(entry.req, WaitReason::NoCapacity, now);
                break;
            }

            let id = entry.req.id;
            let assigned_at = Instant::now();
            self.assigned.insert(
                id,
                AssignedInfo {
                    backend: backend_cfg.id.clone(),
                    profile: entry.req.profile.clone(),
                    session: entry.req.session.clone(),
                    submitted_at: entry.req.submitted_at,
                    assigned_at,
                    stream: entry.req.stream,
                },
            );
            if let Some(session) = &entry.req.session {
                self.session_active.insert(session.clone(), id);
            }
            if let Some(tx) = entry.req.reply.take() {
                let _ = tx.send(SubmitEvent::Dispatched {
                    backend: backend_cfg.id.clone(),
                });
            }
            debug!(request_id = id, backend = %backend_cfg.id, "queued request dispatched");
        }
    }

    fn snapshot(&mut self) -> Snapshot {
        let now = Instant::now();
        // In-flight requests (dashboard "Active" view). Ordered by request
        // id: HashMap iteration order would make the table jump around.
        let mut active_requests: Vec<ActiveInfo> = self
            .assigned
            .iter()
            .map(|(id, info)| ActiveInfo {
                request_id: *id,
                profile: info.profile.clone(),
                backend: info.backend.clone(),
                session_label: info.session.as_deref().map(affinity::redacted_label),
                running_ms: now.duration_since(info.assigned_at).as_millis() as u64,
                age_ms: now.duration_since(info.submitted_at).as_millis() as u64,
                stream: info.stream,
            })
            .collect();
        active_requests.sort_by_key(|a| a.request_id);
        let backends = self
            .config
            .backends
            .iter()
            .map(|b| BackendInfo {
                backend_id: b.id.clone(),
                health: NodeHealth::Unknown, // caller attaches monitor health
                active_base_url: None,       // caller attaches monitor state
                active: self.reservation(&b.id),
                max_parallel: b.max_parallel.resolve(None) as u32,
                max_parallel_auto: matches!(b.max_parallel, MaxParallel::Auto),
                quality_rank: b.quality_rank,
                quantization: b.quantization.clone(),
                // Caller attaches the `/slots` observation (ADR-020).
                slots_busy: None,
                slots_total: None,
                slots_busy_external: None,
            })
            .collect();
        Snapshot {
            active: self.active_total(),
            queued: self.queue.len(),
            backends,
            active_requests,
            queue: self.queue.infos(now),
            // Activity entries gain their finish age at snapshot time; the
            // stored `finished_at` instant is not part of the JSON.
            recent: self
                .activity
                .entries()
                .iter()
                .map(|entry| ActivityInfo {
                    finished_ago_ms: now.saturating_duration_since(entry.finished_at).as_millis()
                        as u64,
                    entry: entry.clone(),
                })
                .collect(),
        }
    }
}

/// Handle for submitting work and reading snapshots. Cloning is cheap.
#[derive(Clone)]
pub struct SchedulerHandle {
    tx: mpsc::UnboundedSender<SchedulerCommand>,
}

impl SchedulerHandle {
    /// Submit a request; returns the event receiver. Protocol: one
    /// acceptance event, then (for queued requests) one terminal event.
    pub fn submit(&self, mut req: Box<QueuedRequest>) -> mpsc::UnboundedReceiver<SubmitEvent> {
        let (tx, rx) = mpsc::unbounded_channel();
        req.reply = Some(tx);
        let _ = self.tx.send(SchedulerCommand::Submit(req));
        rx
    }

    /// Report the terminal result of an assigned request (releases the
    /// reservation exactly once; duplicates are ignored).
    pub fn complete(&self, id: RequestId, completion: Completion) {
        self.complete_with_metrics(id, completion, None);
    }

    /// Report the terminal result together with backend-reported
    /// usage/speed metrics (dashboard activity ring).
    pub fn complete_with_metrics(
        &self,
        id: RequestId,
        completion: Completion,
        metrics: Option<RequestMetrics>,
    ) {
        let _ = self.tx.send(SchedulerCommand::Complete {
            id,
            completion,
            metrics,
        });
    }

    pub fn cancel(&self, id: RequestId) {
        let _ = self.tx.send(SchedulerCommand::Cancel { id });
    }

    /// ADR-024: release an assignment without a terminal report — the
    /// pre-dispatch occupancy check found the backend busy and the caller
    /// will resubmit the request avoiding it. Exactly-once; unknown ids are
    /// ignored.
    pub fn yield_assignment(&self, id: RequestId) {
        let _ = self.tx.send(SchedulerCommand::Yield { id });
    }

    /// Consistent read-only snapshot. Returns an empty snapshot if the
    /// actor is gone (shutdown).
    pub async fn snapshot(&self) -> Snapshot {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(SchedulerCommand::Snapshot(tx)).is_err() {
            return Snapshot::default();
        }
        rx.await.unwrap_or_default()
    }

    /// ADR-028: suspend a backend — it stops being dispatchable, and per
    /// `action` its queued work is kept, failed-if-unroutable, or failed
    /// outright. In-flight requests are left to finish or die with the
    /// process. Returns the report (or a default one if the actor is gone).
    pub async fn suspend_backend(
        &self,
        backend: impl Into<BackendId>,
        action: QueuedAction,
    ) -> SuspendReport {
        let backend = backend.into();
        let (tx, rx) = oneshot::channel();
        if self
            .tx
            .send(SchedulerCommand::SuspendBackend {
                backend,
                action,
                reply: tx,
            })
            .is_err()
        {
            return SuspendReport::default();
        }
        rx.await.unwrap_or_default()
    }

    pub fn shutdown(&self) {
        let _ = self.tx.send(SchedulerCommand::Shutdown);
    }
}

/// Spawn the scheduler actor. Returns the handle and the join handle.
pub fn spawn(
    config: Arc<GatewayConfig>,
    states: NodeStates,
    slots_http: Option<reqwest::Client>,
    shutdown: CancellationToken,
    tick: Duration,
) -> (SchedulerHandle, tokio::task::JoinHandle<()>) {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let handle = SchedulerHandle { tx };
    let join = tokio::spawn(async move {
        let mut sched = Scheduler::new(config, states.clone(), slots_http);
        let mut ticker = tokio::time::interval(tick);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                cmd = rx.recv() => {
                    match cmd {
                        None => break,
                        Some(SchedulerCommand::Submit(req)) => sched.handle_submit(req).await,
                        Some(SchedulerCommand::Complete {
                            id,
                            completion,
                            metrics,
                        }) => {
                            sched.handle_complete(id, completion, metrics).await;
                        }
                        Some(SchedulerCommand::Cancel { id }) => sched.handle_cancel(id),
                        Some(SchedulerCommand::Yield { id }) => sched.handle_yield(id).await,
                        Some(SchedulerCommand::Snapshot(tx)) => {
                            let mut snap = sched.snapshot();
                            let monitor = sched.states.snapshot().await;
                            for bi in &mut snap.backends {
                                if let Some(st) = monitor.get(&bi.backend_id) {
                                    bi.health = st.health;
                                    // ADR-023: expose the active address so
                                    // the dashboard shows which path is in use.
                                    bi.active_base_url = st.active_endpoint.and_then(|idx| {
                                        sched
                                            .config
                                            .backends
                                            .iter()
                                            .find(|b| b.id == bi.backend_id)
                                            .map(|b| b.base_url_at(idx))
                                    });
                                    // ADR-025: for `auto` backends the capacity
                                    // base is the last observed /slots total.
                                    // Total is a stable configuration value, so
                                    // the stale gate below (which guards busy
                                    // counts) does not apply here.
                                    if let Some(total) = st.observed_total()
                                        && bi.max_parallel_auto
                                    {
                                        bi.max_parallel = total as u32;
                                    }
                                    // ADR-020: expose the backend's real slot
                                    // occupancy (busy/total) so the dashboard
                                    // shows work that did not come through
                                    // this gateway. None without a valid
                                    // observation (ADR-022: empty = no data).
                                    if let Some(obs) = st.slots.as_ref() {
                                        // Option A (phantom-slot fix): a /slots
                                        // reading taken before our last release
                                        // on this backend may still count the
                                        // request we just finished. Treat it as
                                        // no data (ADR-022) rather than phantom
                                        // external work; the post-completion
                                        // re-probe (Option B) replaces it with a
                                        // fresh reading.
                                        let stale = sched
                                            .last_release_at
                                            .get(&bi.backend_id)
                                            .is_some_and(|rel| obs.observed_at < *rel);
                                        if let Some(counts) = obs.counts && !stale {
                                            bi.slots_busy = Some(counts.busy);
                                            bi.slots_total = Some(counts.total);
                                            // Busy slots that are not this
                                            // gateway's own: observed busy
                                            // minus our in-flight
                                            // reservations, clamped at zero.
                                            // Display estimate only (the
                                            // observation can lag the live
                                            // reservation count), never a
                                            // scheduling input (invariant 9).
                                            bi.slots_busy_external =
                                                Some(counts.busy.saturating_sub(bi.active));
                                        }
                                    }
                                }
                            }
                            let _ = tx.send(snap);
                        }
                        Some(SchedulerCommand::Shutdown) => {
                            // Drain the backlog but keep the actor alive to
                            // reject new submissions; the loop ends when the
                            // cancellation token fires or all senders drop.
                            sched.drain();
                        }
                        Some(SchedulerCommand::SuspendBackend {
                            backend,
                            action,
                            reply,
                        }) => {
                            sched.handle_suspend_backend(backend, action, reply).await;
                        }
                    }
                }
                _ = ticker.tick() => {
                    sched.enforce_deadlines();
                    sched.dispatch_pass().await;
                }
                _ = shutdown.cancelled() => {
                    sched.drain();
                    break;
                }
            }
        }
        debug!("scheduler actor stopped");
    });
    (handle, join)
}

impl Scheduler {
    /// Stop accepting, cancel the queued backlog, log the in-memory loss.
    /// Assigned requests keep their reservations until callers report
    /// completion (the process is exiting; Phase 9 wires the HTTP-layer
    /// grace period).
    fn drain(&mut self) {
        self.draining = true;
        let mut cancelled = 0;
        while let Some(mut entry) = self.queue.pop_any() {
            if let Some(tx) = entry.req.reply.take() {
                let _ = tx.send(SubmitEvent::Cancelled);
            }
            cancelled += 1;
        }
        if cancelled > 0 {
            info!(cancelled, "scheduler drained: in-memory queue discarded");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        AdminConfig, DefaultsConfig, EndpointConfig, HealthConfig, MaxParallel, ServerConfig,
        Strategy,
    };
    use crate::monitor::{NodeHealth, SlotCounts, SlotsObservation};
    use std::net::SocketAddr;

    fn backend_cfg(id: &str, max_parallel: u32, rank: u32) -> BackendConfig {
        BackendConfig {
            id: id.to_string(),
            endpoints: vec![EndpointConfig {
                url: "http://127.0.0.1:9".parse().unwrap(),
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

    /// ADR-025: an `auto` backend. Capacity is not configured; it resolves
    /// from the last observed `/slots` total (fallback 1 until then).
    fn backend_cfg_auto(id: &str, rank: u32) -> BackendConfig {
        let mut b = backend_cfg(id, 1, rank);
        b.max_parallel = MaxParallel::Auto;
        b.slots_path = Some("/slots".into());
        b
    }

    fn profile_cfg(id: &str, targets: &[&str]) -> crate::config::ProfileConfig {
        crate::config::ProfileConfig {
            id: id.to_string(),
            display_name: id.to_string(),
            strategy: Strategy::Quality,
            targets: targets.iter().map(|s| s.to_string()).collect(),
            max_rank: None,
            wait_for_better_model_ms: 0,
            queue_priority: 0,
        }
    }

    fn make_config(
        backends: Vec<BackendConfig>,
        profiles: Vec<crate::config::ProfileConfig>,
        max_queued: usize,
        session_cap: usize,
    ) -> Arc<GatewayConfig> {
        make_config_with_waits(
            backends,
            profiles,
            max_queued,
            session_cap,
            Duration::from_secs(300),
            Duration::from_secs(1800),
        )
    }

    /// Config variant with explicit queue-wait / total-request timeouts
    /// (Phase 9 timeout-matrix tests).
    fn make_config_with_waits(
        backends: Vec<BackendConfig>,
        profiles: Vec<crate::config::ProfileConfig>,
        max_queued: usize,
        session_cap: usize,
        queue_wait: Duration,
        total: Duration,
    ) -> Arc<GatewayConfig> {
        Arc::new(GatewayConfig {
            server: ServerConfig {
                bind: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
                request_body_limit_bytes: 32 * 1024 * 1024,
                shutdown_grace: Duration::from_secs(1),
            },
            admin: AdminConfig { token: None },
            defaults: DefaultsConfig {
                max_queued,
                queue_wait_timeout: queue_wait,
                total_request_timeout: total,
                max_per_session_pending: session_cap,
            },
            session_header: None,
            backends,
            profiles,
            aliases: HashMap::new(),
            updates: crate::config::UpdatesConfig {
                enabled: false,
                ..Default::default()
            },
            fullscreen: crate::config::FullscreenConfig::default(),
        })
    }

    fn test_request(
        id: u64,
        profile: &str,
        session: Option<&str>,
        deadline: Duration,
    ) -> Box<QueuedRequest> {
        let now = Instant::now();
        Box::new(QueuedRequest {
            id,
            profile: profile.to_string(),
            session: session.map(String::from),
            submitted_at: now,
            deadline: now + deadline,
            stream: false,
            body: Arc::new(serde_json::json!({"model": profile})),
            priority: 0,
            avoid: Vec::new(),
            requires_vision: false,
            reply: None,
        })
    }

    /// Spawn a scheduler with fast ticks; returns handle + monitor states.
    fn setup(
        config: Arc<GatewayConfig>,
    ) -> (
        SchedulerHandle,
        NodeStates,
        CancellationToken,
        tokio::task::JoinHandle<()>,
    ) {
        let ids: Vec<String> = config.backends.iter().map(|b| b.id.clone()).collect();
        let states = NodeStates::new(&ids);
        let shutdown = CancellationToken::new();
        let (handle, join) = spawn(
            config,
            states.clone(),
            None,
            shutdown.clone(),
            Duration::from_millis(10),
        );
        (handle, states, shutdown, join)
    }

    async fn event(rx: &mut mpsc::UnboundedReceiver<SubmitEvent>) -> SubmitEvent {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("event timed out")
            .expect("channel closed")
    }

    #[tokio::test]
    async fn single_slot_race_no_double_reservation() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        // Four concurrent submissions racing for one slot.
        let mut rxs: Vec<_> = (0..4)
            .map(|i| h.submit(test_request(i, "p1", None, Duration::from_secs(60))))
            .collect();
        let mut assigned = 0;
        let mut queued = 0;
        for rx in &mut rxs {
            match event(rx).await {
                SubmitEvent::AcceptedAssigned { .. } => assigned += 1,
                SubmitEvent::AcceptedQueued => queued += 1,
                other => panic!("unexpected event {other:?}"),
            }
        }
        assert_eq!(assigned, 1, "exactly one request may hold the only slot");
        assert_eq!(queued, 3);
        let snap = h.snapshot().await;
        assert_eq!(snap.active, 1);
        assert_eq!(snap.queued, 3);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn same_session_serialized() {
        let cfg = make_config(
            vec![backend_cfg("b1", 2, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;

        let mut rx1 = h.submit(test_request(
            1,
            "p1",
            Some("chat-a"),
            Duration::from_secs(60),
        ));
        let mut rx2 = h.submit(test_request(
            2,
            "p1",
            Some("chat-a"),
            Duration::from_secs(60),
        ));
        assert!(matches!(
            event(&mut rx1).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        // Second request of the same session must wait, even with free capacity.
        assert!(matches!(event(&mut rx2).await, SubmitEvent::AcceptedQueued));
        let snap = h.snapshot().await;
        assert_eq!(snap.queued, 1);
        assert_eq!(snap.queue[0].reason, WaitReason::SessionBusy);

        // Completing the first dispatches the second.
        h.complete(1, Completion::Ok);
        match event(&mut rx2).await {
            SubmitEvent::Dispatched { backend } => assert_eq!(backend, "b1"),
            other => panic!("expected Dispatched, got {other:?}"),
        }
        let snap = h.snapshot().await;
        assert_eq!(snap.active, 1);
        assert_eq!(snap.queued, 0);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn recovery_dispatches_queued_requests() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        // Node starts Unknown (not dispatchable).
        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(event(&mut rx).await, SubmitEvent::AcceptedQueued));

        // Node recovers -> queue must drain without new submissions.
        states.force_health("b1", NodeHealth::Healthy).await;
        match event(&mut rx).await {
            SubmitEvent::Dispatched { backend } => assert_eq!(backend, "b1"),
            other => panic!("expected Dispatched after recovery, got {other:?}"),
        }
        let snap = h.snapshot().await;
        assert_eq!(snap.active, 1);
        assert_eq!(snap.queued, 0);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn cancel_queued_request_removes_it() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, _states, sd, join) = setup(cfg);
        // Node down -> request queues.
        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(event(&mut rx).await, SubmitEvent::AcceptedQueued));

        h.cancel(1);
        match event(&mut rx).await {
            SubmitEvent::Cancelled => {}
            other => panic!("expected Cancelled, got {other:?}"),
        }
        let snap = h.snapshot().await;
        assert_eq!(snap.queued, 0, "cancelled request must leave the queue");
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn queue_full_rejects_with_retry_after() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            2,
            8,
        );
        let (h, _states, sd, join) = setup(cfg);
        // Node down: first two queue, third must be rejected.
        let mut rx1 = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        let mut rx2 = h.submit(test_request(2, "p1", None, Duration::from_secs(60)));
        let mut rx3 = h.submit(test_request(3, "p1", None, Duration::from_secs(60)));
        assert!(matches!(event(&mut rx1).await, SubmitEvent::AcceptedQueued));
        assert!(matches!(event(&mut rx2).await, SubmitEvent::AcceptedQueued));
        match event(&mut rx3).await {
            SubmitEvent::Rejected(RejectReason::QueueFull { retry_after_secs }) => {
                assert_eq!(retry_after_secs, 5);
            }
            other => panic!("expected QueueFull, got {other:?}"),
        }
        let snap = h.snapshot().await;
        assert_eq!(snap.queued, 2, "rejection must not consume queue space");
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn exactly_once_release_on_duplicate_complete() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));

        h.complete(1, Completion::Ok);
        h.complete(1, Completion::Ok); // duplicate must be a no-op
        h.complete(1, Completion::Err);
        let snap = h.snapshot().await;
        assert_eq!(snap.active, 0, "reservation must be released exactly once");
        assert_eq!(snap.backends[0].active, 0);
        // Capacity is usable again.
        let mut rx2 = h.submit(test_request(2, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx2).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn session_pending_cap_enforced() {
        let cfg = make_config(
            vec![backend_cfg("b1", 4, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            2, // max 2 pending per session
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;

        let mut rx1 = h.submit(test_request(1, "p1", Some("s1"), Duration::from_secs(60)));
        let mut rx2 = h.submit(test_request(2, "p1", Some("s1"), Duration::from_secs(60)));
        let mut rx3 = h.submit(test_request(3, "p1", Some("s1"), Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx1).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        assert!(matches!(event(&mut rx2).await, SubmitEvent::AcceptedQueued));
        match event(&mut rx3).await {
            SubmitEvent::Rejected(RejectReason::SessionPendingLimit) => {}
            other => panic!("expected SessionPendingLimit, got {other:?}"),
        }
        // Other sessions are unaffected.
        let mut rx4 = h.submit(test_request(4, "p1", Some("s2"), Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx4).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn queued_request_deadline_times_out() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, _states, sd, join) = setup(cfg);
        // Node down; deadline 50ms, tick 10ms -> timeout enforcement fires.
        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_millis(50)));
        assert!(matches!(event(&mut rx).await, SubmitEvent::AcceptedQueued));
        match event(&mut rx).await {
            SubmitEvent::TimedOut => {}
            other => panic!("expected TimedOut, got {other:?}"),
        }
        let snap = h.snapshot().await;
        assert_eq!(snap.queued, 0);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn queue_wait_timeout_is_independent_of_total_deadline() {
        // ADR-008: the queue-wait budget (`queue_wait_timeout`) is enforced
        // independently of the absolute per-request deadline. Here the total
        // deadline is an hour out, so only the 80ms wait budget can time the
        // request out while it sits queued behind a down node.
        let cfg = make_config_with_waits(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
            Duration::from_millis(80), // queue-wait budget
            Duration::from_secs(3600), // total (far out; must NOT fire first)
        );
        let (h, _states, sd, join) = setup(cfg);
        // Node down -> request stays queued; per-request deadline is an hour
        // out, so a TimedOut event can only come from the wait budget.
        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_secs(3600)));
        assert!(matches!(event(&mut rx).await, SubmitEvent::AcceptedQueued));
        match event(&mut rx).await {
            SubmitEvent::TimedOut => {}
            other => panic!("expected TimedOut from queue-wait budget, got {other:?}"),
        }
        let snap = h.snapshot().await;
        assert_eq!(snap.queued, 0);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn affinity_prefers_last_successful_backend() {
        // Phase-5 quality semantics (documented in scheduler/policy.rs):
        // quality honours the configured rank order; affinity only breaks
        // ties within the best rank tier. So when session s2's last backend
        // (b2, rank 2) frees up a *better-ranked* backend (b1, rank 1), the
        // next request moves to b1 — affinity is a locality hint, not a pin
        // (skill: "a chat can move between computers").
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1), backend_cfg("b2", 1, 2)],
            vec![profile_cfg("p1", &["b1", "b2"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        states.force_health("b2", NodeHealth::Healthy).await;

        // s1 occupies b1 (best rank) and completes there.
        let mut rx = h.submit(test_request(1, "p1", Some("s1"), Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b1"),
            other => panic!("unexpected {other:?}"),
        }
        h.complete(1, Completion::Ok);

        // Occupy b1 with a filler so s2 lands on b2 (rank 2 fallback).
        let mut rx_fill = h.submit(test_request(2, "p1", Some("sF"), Duration::from_secs(60)));
        match event(&mut rx_fill).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b1"),
            other => panic!("unexpected {other:?}"),
        }
        let mut rx = h.submit(test_request(3, "p1", Some("s2"), Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b2"),
            other => panic!("unexpected {other:?}"),
        }
        h.complete(3, Completion::Ok); // affinity s2 -> b2
        h.complete(2, Completion::Ok); // b1 free again

        // s2's next request: b1 (rank 1) is free again, so quality moves the
        // chat back to the better-ranked node despite the b2 affinity hint.
        let mut rx = h.submit(test_request(4, "p1", Some("s2"), Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b1"),
            other => panic!("expected rank order to win over affinity hint, got {other:?}"),
        }
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn quality_affinity_breaks_ties_within_best_rank() {
        // Same-rank backends: the affinity hint decides between them, while
        // a better rank always wins (tie-break only applies within the tier).
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1), backend_cfg("b2", 1, 1)],
            vec![profile_cfg("p1", &["b1", "b2"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        states.force_health("b2", NodeHealth::Healthy).await;

        // Occupy b1 (id tie-break winner) with a filler; sA lands on b2.
        let mut rx_fill = h.submit(test_request(1, "p1", Some("sF"), Duration::from_secs(60)));
        match event(&mut rx_fill).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b1"),
            other => panic!("unexpected {other:?}"),
        }
        let mut rx = h.submit(test_request(2, "p1", Some("sA"), Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b2"),
            other => panic!("unexpected {other:?}"),
        }
        h.complete(2, Completion::Ok); // affinity sA -> b2
        h.complete(1, Completion::Ok); // both free, same rank

        // sA again: both same-rank and free -> affinity tie-break picks b2
        // (without the hint, the id tie-break would pick b1).
        let mut rx = h.submit(test_request(3, "p1", Some("sA"), Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b2"),
            other => panic!("expected affinity tie-break within rank, got {other:?}"),
        }
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn affinity_does_not_pin_busy_backend() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 2), backend_cfg("b2", 1, 1)],
            vec![profile_cfg("p1", &["b1", "b2"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        states.force_health("b2", NodeHealth::Healthy).await;

        // First success for sX lands on b2 (better rank); affinity -> b2.
        let mut rx = h.submit(test_request(1, "p1", Some("sX"), Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b2"),
            other => panic!("unexpected {other:?}"),
        }
        h.complete(1, Completion::Ok);

        // sX's next request also prefers b2 (affinity), which is free.
        let mut rx = h.submit(test_request(2, "p1", Some("sX"), Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b2"),
            other => panic!("unexpected {other:?}"),
        }

        // b2 is now busy (cap 1). A different session must spill to b1 —
        // affinity never blocks useful capacity.
        let mut rx = h.submit(test_request(3, "p1", Some("sY"), Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b1"),
            other => panic!("unexpected {other:?}"),
        }
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn unknown_profile_rejected() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, _states, sd, join) = setup(cfg);
        let mut rx = h.submit(test_request(1, "nope", None, Duration::from_secs(60)));
        match event(&mut rx).await {
            SubmitEvent::Rejected(RejectReason::UnknownProfile) => {}
            other => panic!("expected UnknownProfile, got {other:?}"),
        }
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn shutdown_cancels_queued_backlog() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, _states, sd, join) = setup(cfg);
        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(event(&mut rx).await, SubmitEvent::AcceptedQueued));

        h.shutdown();
        // The queued backlog is cancelled and its waiters informed.
        match event(&mut rx).await {
            SubmitEvent::Cancelled => {}
            other => panic!("expected Cancelled on drain, got {other:?}"),
        }
        // After shutdown, new submissions are rejected.
        let mut rx2 = h.submit(test_request(2, "p1", None, Duration::from_secs(60)));
        match event(&mut rx2).await {
            SubmitEvent::Rejected(RejectReason::ShuttingDown) => {}
            other => panic!("expected ShuttingDown, got {other:?}"),
        }
        sd.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), join)
            .await
            .unwrap();
    }

    // --- ADR-028: backend suspension by process management ---

    #[tokio::test]
    async fn suspend_fail_all_fails_queued_and_reports_in_flight() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        let mut rx1 = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx1).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        let mut rx2 = h.submit(test_request(2, "p1", None, Duration::from_secs(60)));
        assert!(matches!(event(&mut rx2).await, SubmitEvent::AcceptedQueued));

        let report = h.suspend_backend("b1", QueuedAction::FailAll).await;
        assert_eq!(report.in_flight, 1, "in-flight request must be counted");
        assert_eq!(report.queued_failed, 1);
        match event(&mut rx2).await {
            SubmitEvent::Suspended { retry_after_secs } => {
                assert_eq!(retry_after_secs, SUSPENDED_RETRY_AFTER_SECS);
            }
            other => panic!("expected Suspended, got {other:?}"),
        }
        let snap = h.snapshot().await;
        assert_eq!(snap.queued, 0);
        assert!(states.is_suspended("b1").await);
        // The failed request shows up in the activity ring as suspended.
        assert!(
            snap.recent.iter().any(
                |a| a.entry.request_id == 2 && matches!(a.entry.state, RequestState::Suspended)
            ),
            "activity ring must record the suspended request"
        );
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn suspend_keep_holds_queue_and_resume_reroutes_away() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1), backend_cfg("b2", 1, 1)],
            vec![profile_cfg("p1", &["b1", "b2"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        states.force_health("b2", NodeHealth::Healthy).await;
        // Same session: req1 gets the slot, req2 waits on the session gate
        // even though b2 is free.
        let mut rx1 = h.submit(test_request(1, "p1", Some("s"), Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx1).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        let mut rx2 = h.submit(test_request(2, "p1", Some("s"), Duration::from_secs(60)));
        assert!(matches!(event(&mut rx2).await, SubmitEvent::AcceptedQueued));

        // `drain` policy: the queue is left untouched.
        let report = h.suspend_backend("b1", QueuedAction::Keep).await;
        assert_eq!(report.in_flight, 1);
        assert_eq!(report.queued_failed, 0);
        assert_eq!(h.snapshot().await.queued, 1);

        // Completing req1 lets the dispatch pass route req2 to b2 —
        // the suspended b1 is not dispatchable.
        h.complete(1, Completion::Ok);
        match event(&mut rx2).await {
            SubmitEvent::Dispatched { backend } => assert_eq!(backend, "b2"),
            other => panic!("expected Dispatched to b2, got {other:?}"),
        }
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn suspend_fail_unroutable_fails_entries_without_alternative() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1), backend_cfg("b2", 1, 1)],
            vec![profile_cfg("p1", &["b1", "b2"]), profile_cfg("p2", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        states.force_health("b2", NodeHealth::Unavailable).await;
        // req1 (p1) takes b1; req2 (p1) and req3 (p2) queue — b2 is not
        // dispatchable and p2 has no alternative at all.
        let mut rx1 = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx1).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        let mut rx2 = h.submit(test_request(2, "p1", None, Duration::from_secs(60)));
        assert!(matches!(event(&mut rx2).await, SubmitEvent::AcceptedQueued));
        let mut rx3 = h.submit(test_request(3, "p2", None, Duration::from_secs(60)));
        assert!(matches!(event(&mut rx3).await, SubmitEvent::AcceptedQueued));

        // `redirect` policy: both queued entries are unroutable (b2 is
        // unavailable, p2 targets only b1), so both fail.
        let report = h.suspend_backend("b1", QueuedAction::FailUnroutable).await;
        assert_eq!(report.in_flight, 1);
        assert_eq!(report.queued_failed, 2);
        assert!(matches!(
            event(&mut rx2).await,
            SubmitEvent::Suspended { .. }
        ));
        assert!(matches!(
            event(&mut rx3).await,
            SubmitEvent::Suspended { .. }
        ));
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn submit_rejected_when_all_targets_suspended() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1), backend_cfg("b2", 1, 1)],
            vec![profile_cfg("p1", &["b1", "b2"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        states.force_health("b2", NodeHealth::Healthy).await;
        h.suspend_backend("b1", QueuedAction::Keep).await;
        // One target still dispatchable: the submission goes right to b2.
        let mut rx1 = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        match event(&mut rx1).await {
            SubmitEvent::AcceptedAssigned { backend } => assert_eq!(backend, "b2"),
            other => panic!("expected assignment to b2, got {other:?}"),
        }
        // Now every target is suspended: fast-fail instead of queueing.
        h.suspend_backend("b2", QueuedAction::Keep).await;
        let mut rx2 = h.submit(test_request(2, "p1", None, Duration::from_secs(60)));
        match event(&mut rx2).await {
            SubmitEvent::Rejected(RejectReason::AllTargetsSuspended { retry_after_secs }) => {
                assert_eq!(retry_after_secs, SUSPENDED_RETRY_AFTER_SECS)
            }
            other => panic!("expected AllTargetsSuspended, got {other:?}"),
        }
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    #[tokio::test]
    async fn snapshot_reports_monitor_health() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1), backend_cfg("b2", 1, 2)],
            vec![profile_cfg("p1", &["b1", "b2"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        let b2 = snap.backends.iter().find(|b| b.backend_id == "b2").unwrap();
        assert_eq!(b1.health, NodeHealth::Healthy);
        assert_eq!(b2.health, NodeHealth::Unknown);
        assert_eq!(snap.active, 0);
        assert_eq!(snap.queued, 0);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    /// ADR-020: the snapshot carries the backend's real `/slots` occupancy
    /// (busy/total) so the dashboard shows work that did not come through
    /// this gateway. Without a valid observation the fields stay `None`
    /// (ADR-022: missing never fabricates data). `slots_busy_external` is
    /// the busy count minus the gateway's own reservations: it drops to 0
    /// while the gateway itself occupies a slot and returns once that work
    /// finishes.
    #[tokio::test]
    async fn snapshot_reports_slot_occupancy() {
        let cfg = make_config(
            vec![backend_cfg("b1", 2, 1), backend_cfg("b2", 1, 2)],
            vec![profile_cfg("p1", &["b1", "b2"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        states.force_health("b2", NodeHealth::Healthy).await;

        // No observation yet: no slot data (never "0/N").
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert_eq!(b1.slots_busy, None);
        assert_eq!(b1.slots_total, None);
        assert_eq!(b1.slots_busy_external, None);

        // b1's only slot is busy with external work (llama.cpp shape).
        states
            .update_slots(
                "b1",
                SlotsObservation {
                    text: r#"[{"id":0,"is_processing":true}]"#.into(),
                    counts: Some(SlotCounts { total: 1, busy: 1 }),
                    observed_at: Instant::now(),
                },
            )
            .await;
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert_eq!(b1.slots_busy, Some(1));
        assert_eq!(b1.slots_total, Some(1));
        // No gateway work on b1: the busy slot is entirely external.
        assert_eq!(b1.slots_busy_external, Some(1));
        // b2 still has no observation.
        let b2 = snap.backends.iter().find(|b| b.backend_id == "b2").unwrap();
        assert_eq!(b2.slots_busy, None);

        // A gateway request assigned to b1 accounts for the busy slot:
        // external occupancy drops to zero, and returns after completion.
        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert_eq!(
            b1.slots_busy_external,
            Some(0),
            "the gateway's own work is not external"
        );
        h.complete(1, Completion::Ok);
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        // Option A (phantom-slot fix): the observation predates the release we
        // just did, so it may still count the finished request. Treat it as no
        // data instead of phantom external work.
        assert_eq!(
            b1.slots_busy_external, None,
            "a stale observation is not shown as external work"
        );
        // A fresh observation (what the post-completion re-probe produces)
        // restores the external occupancy.
        states
            .update_slots(
                "b1",
                SlotsObservation {
                    text: r#"[{"id":0,"is_processing":true}]"#.into(),
                    counts: Some(SlotCounts { total: 1, busy: 1 }),
                    observed_at: Instant::now(),
                },
            )
            .await;
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert_eq!(
            b1.slots_busy_external,
            Some(1),
            "a fresh observation shows external occupancy again"
        );
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    /// ADR-025: an `auto` backend reports the resolved capacity (last observed
    /// /slots total) in the snapshot, flagged with `max_parallel_auto` so the
    /// UI can mark it. Without an observation the resolved value is the
    /// fallback of 1; a valid observation updates it; an empty `[]` keeps the
    /// learned total (sticky, ADR-022/ADR-025). A fixed backend is never
    /// flagged and reports its configured value.
    #[tokio::test]
    async fn snapshot_resolves_auto_capacity() {
        let cfg = make_config(
            vec![backend_cfg_auto("b1", 1), backend_cfg("b2", 3, 2)],
            vec![profile_cfg("p1", &["b1", "b2"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;

        // auto, no observation yet: fallback 1, flagged auto.
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert!(b1.max_parallel_auto);
        assert_eq!(b1.max_parallel, 1, "fallback before any observation");
        // fixed backend: not flagged, configured value.
        let b2 = snap.backends.iter().find(|b| b.backend_id == "b2").unwrap();
        assert!(!b2.max_parallel_auto);
        assert_eq!(b2.max_parallel, 3);

        // A valid observation sets the resolved capacity to the observed total.
        states
            .update_slots(
                "b1",
                SlotsObservation {
                    text: r#"[{"id":0},{"id":1},{"id":2},{"id":3}]"#.into(),
                    counts: Some(SlotCounts { total: 4, busy: 0 }),
                    observed_at: Instant::now(),
                },
            )
            .await;
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert_eq!(b1.max_parallel, 4, "resolved capacity = observed total");

        // An empty [] (counts: None) must not wipe the learned total.
        states
            .update_slots(
                "b1",
                SlotsObservation {
                    text: "[]".into(),
                    counts: None,
                    observed_at: Instant::now(),
                },
            )
            .await;
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert_eq!(b1.max_parallel, 4, "learned total survives []");

        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    /// ADR-023: the snapshot exposes the active address (first healthy
    /// address in priority order) so the dashboard shows which path is in
    /// use. `None` while no address is healthy.
    #[tokio::test]
    async fn snapshot_reports_active_base_url() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states
            .force_health_active("b1", NodeHealth::Healthy, Some(0))
            .await;
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert_eq!(
            b1.active_base_url.as_deref(),
            Some("http://127.0.0.1:9"),
            "active address must be exposed in the snapshot"
        );
        // No healthy address -> no active address exposed.
        states
            .force_health_active("b1", NodeHealth::Unavailable, None)
            .await;
        let snap = h.snapshot().await;
        let b1 = snap.backends.iter().find(|b| b.backend_id == "b1").unwrap();
        assert_eq!(b1.active_base_url, None);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    /// ADR-024: Yield releases the reservation exactly once, writes no
    /// activity entry (the request is not terminal), and the freed capacity
    /// serves the next submission. Duplicate/unknown yields are no-ops.
    #[tokio::test]
    async fn yield_releases_without_activity() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;
        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        assert_eq!(h.snapshot().await.backends[0].active, 1);

        h.yield_assignment(1);
        let snap = h.snapshot().await;
        assert_eq!(snap.active, 0, "yield must release the reservation");
        assert_eq!(snap.backends[0].active, 0);
        assert!(
            snap.recent.is_empty(),
            "yield must not write an activity entry"
        );

        // Duplicate yield is a no-op (exactly-once contract).
        h.yield_assignment(1);
        // Yielding an unknown id is harmless.
        h.yield_assignment(999);

        // Capacity is usable again: a fresh submission assigns.
        let mut rx2 = h.submit(test_request(2, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx2).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    /// The snapshot lists in-flight requests (id/backend/profile/session
    /// label/stream) for the dashboard "Active" view, and drops them on
    /// completion. Raw session ids never appear (keyed labels only).
    #[tokio::test]
    async fn snapshot_lists_active_requests() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;

        // One assigned request (stream, session sA) + one queued.
        let mut rx = h.submit(Box::new(QueuedRequest {
            id: 7,
            profile: "p1".to_string(),
            session: Some("sA".to_string()),
            submitted_at: Instant::now(),
            deadline: Instant::now() + Duration::from_secs(60),
            stream: true,
            body: Arc::new(serde_json::json!({"model": "p1"})),
            priority: 0,
            avoid: Vec::new(),
            requires_vision: false,
            reply: None,
        }));
        assert!(matches!(
            event(&mut rx).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        let mut rx2 = h.submit(test_request(8, "p1", None, Duration::from_secs(60)));
        assert!(matches!(event(&mut rx2).await, SubmitEvent::AcceptedQueued));

        let snap = h.snapshot().await;
        assert_eq!(
            snap.active_requests.len(),
            1,
            "only the in-flight request is listed"
        );
        let a = &snap.active_requests[0];
        assert_eq!(a.request_id, 7);
        assert_eq!(a.backend, "b1");
        assert_eq!(a.profile, "p1");
        assert!(a.stream, "stream flag must be carried through");
        let label = a.session_label.as_deref().unwrap();
        assert_eq!(label, affinity::redacted_label("sA"));
        assert_ne!(label, "sA", "raw session ids must not leak");

        // Completion drops it from the active list; the queued request is
        // then dispatched, so exactly the other one is listed now.
        h.complete(7, Completion::Ok);
        let snap = h.snapshot().await;
        assert_eq!(snap.active_requests.len(), 1);
        assert_eq!(snap.active_requests[0].request_id, 8);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }

    /// `complete_with_metrics` records backend-reported metrics in the
    /// activity entry; a plain `complete` records none. The snapshot exposes
    /// the finish age computed from the stored instant.
    #[tokio::test]
    async fn complete_records_metrics_and_finish_age() {
        let cfg = make_config(
            vec![backend_cfg("b1", 1, 1)],
            vec![profile_cfg("p1", &["b1"])],
            64,
            8,
        );
        let (h, states, sd, join) = setup(cfg);
        states.force_health("b1", NodeHealth::Healthy).await;

        let mut rx = h.submit(test_request(1, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        let metrics = RequestMetrics {
            prompt_tokens: Some(27),
            completion_tokens: Some(8),
            prefill_tps: Some(10.77),
            decode_tps: Some(9.13),
        };
        h.complete_with_metrics(1, Completion::Ok, Some(metrics));
        let snap = h.snapshot().await;
        let a = snap.recent.back().expect("activity entry");
        assert_eq!(a.entry.request_id, 1);
        assert_eq!(a.entry.metrics, Some(metrics));
        assert!(a.finished_ago_ms < 5_000, "finish age computed");

        // Plain complete() records no metrics (backends that report none).
        let mut rx2 = h.submit(test_request(2, "p1", None, Duration::from_secs(60)));
        assert!(matches!(
            event(&mut rx2).await,
            SubmitEvent::AcceptedAssigned { .. }
        ));
        h.complete(2, Completion::Ok);
        let snap = h.snapshot().await;
        let a = snap.recent.back().expect("activity entry");
        assert_eq!(a.entry.request_id, 2);
        assert_eq!(a.entry.metrics, None);
        h.shutdown();
        sd.cancel();
        let _ = join.await;
    }
}
