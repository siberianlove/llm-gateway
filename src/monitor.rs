//! Node health monitor.
//!
//! Periodically probes each backend's health endpoint and records a fresh,
//! time-stamped state. Optional `/slots` and `/metrics` observations are
//! tolerated: a missing or malformed optional endpoint never marks a node
//! offline (skill: llama-cpp integration notes). Gateway reservations remain
//! the source of truth for capacity; `/slots` counts become a capacity
//! *ceiling* only when the backend opts in via `use_slots_for_capacity`
//! (ADR-020) — they can reduce, never increase, dispatchable capacity.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::config::BackendConfig;

/// Bounded number of recent probe latencies kept for the `balanced` policy.
const MAX_LATENCY_SAMPLES: usize = 8;
/// Bounded number of Prometheus samples retained from `/metrics`.
const MAX_METRIC_SAMPLES: usize = 64;
/// Upper bound for backoff between probes of a failing node.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeHealth {
    /// Not yet probed (or gateway just started).
    Unknown,
    /// Last probe succeeded and recovery threshold met.
    Healthy,
    /// Failed probes reached the failure threshold.
    Unavailable,
    /// Explicitly disabled in config; never probed.
    Disabled,
}

/// Parsed `/slots` slot accounting (ADR-020). `total` is the number of slots
/// the backend reports; `busy` is how many are currently `is_processing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotCounts {
    pub total: usize,
    pub busy: usize,
}

/// `/slots` observation: bounded raw JSON text (for display) plus the parsed
/// slot counts used for capacity clamping (ADR-020). `counts` is `None` when
/// the body was not a valid llama.cpp `/slots` array or was empty (ADR-022:
/// an empty array reports no capacity data).
#[derive(Debug, Clone)]
pub struct SlotsObservation {
    pub text: String,
    pub counts: Option<SlotCounts>,
    /// Monotonic timestamp of this `/slots` read. The scheduler suppresses
    /// readings that predate its last reservation release, so a stale "busy"
    /// snapshot can never masquerade as external work (phantom-slot fix).
    pub observed_at: Instant,
}

/// Snapshot of one backend's monitor state. Read-only; safe to clone and
/// hand to the dashboard/scheduler without touching live state.
#[derive(Debug, Clone)]
pub struct NodeState {
    pub backend_id: String,
    /// Aggregate health (ADR-023): `Healthy` while at least one address is
    /// healthy; `Unavailable` only when every address is unavailable.
    pub health: NodeHealth,
    /// Per-address health, in the same order as `BackendConfig::endpoints`
    /// (ADR-023). Empty until the first probe of the backend.
    pub endpoints: Vec<EndpointState>,
    /// Index of the active address: the first healthy one in priority
    /// order (ADR-023). `None` when no address is healthy or the backend
    /// was never probed.
    pub active_endpoint: Option<usize>,
    pub last_checked_at: Option<SystemTime>,
    pub consecutive_failures: u32,
    pub consecutive_successes: u32,
    pub last_error: Option<String>,
    /// Latency of the most recent successful probe of the *active* address
    /// (ADR-023): the path requests actually take.
    pub probe_latency: Option<Duration>,
    pub latency_samples: VecDeque<Duration>,
    pub slots: Option<SlotsObservation>,
    /// Last valid `/slots` total (ADR-025): sticky across `[]`/malformed
    /// observations so a previously learned capacity is not lost (ADR-022:
    /// empty = no data). Only meaningful for `max_parallel: auto` backends.
    pub last_valid_total: Option<usize>,
    pub metrics: BTreeMap<String, f64>,
    /// ADR-028: the backend's process is being stopped or is stopped by
    /// operator intent (fullscreen trigger, shutdown). A suspended backend
    /// is never dispatched to, regardless of health; the monitor keeps
    /// probing it (the process may still be draining), and probes never
    /// clear this flag — only the process manager does.
    pub suspended: bool,
}

/// Per-address health (ADR-023). One entry per configured address, kept in
/// the same order as `BackendConfig::endpoints`. Failure/recovery thresholds
/// apply per address; the aggregate `NodeState::health` is derived from
/// these.
#[derive(Debug, Clone)]
pub struct EndpointState {
    pub health: NodeHealth,
    pub consecutive_failures: u32,
    pub consecutive_successes: u32,
    pub last_error: Option<String>,
    pub probe_latency: Option<Duration>,
}

impl Default for EndpointState {
    fn default() -> Self {
        Self {
            health: NodeHealth::Unknown,
            consecutive_failures: 0,
            consecutive_successes: 0,
            last_error: None,
            probe_latency: None,
        }
    }
}

impl NodeState {
    fn new(backend_id: &str) -> Self {
        Self {
            backend_id: backend_id.to_string(),
            health: NodeHealth::Unknown,
            endpoints: Vec::new(),
            active_endpoint: None,
            last_checked_at: None,
            consecutive_failures: 0,
            consecutive_successes: 0,
            last_error: None,
            probe_latency: None,
            latency_samples: VecDeque::new(),
            slots: None,
            last_valid_total: None,
            metrics: BTreeMap::new(),
            suspended: false,
        }
    }

    /// Whether the scheduler may consider this node for dispatch right now.
    /// ADR-028: a suspended backend (process being stopped/stopped by
    /// operator intent) is never dispatchable, even while healthy.
    pub fn dispatchable(&self) -> bool {
        self.health == NodeHealth::Healthy && !self.suspended
    }

    /// Last observed `/slots` total (array length), or `None` when no valid
    /// observation exists (ADR-022: empty/malformed = no data). This is the
    /// capacity base for `max_parallel: auto` (ADR-025).
    pub fn observed_total(&self) -> Option<usize> {
        self.last_valid_total
    }

    /// Store a `/slots` observation, keeping the last valid total sticky so a
    /// transient `[]` (ADR-022: no data) does not lose a previously learned
    /// capacity for `max_parallel: auto` backends (ADR-025).
    fn set_slots(&mut self, observation: SlotsObservation) {
        if let Some(counts) = &observation.counts {
            self.last_valid_total = Some(counts.total);
        }
        self.slots = Some(observation);
    }
}

/// Shared, lock-protected monitor state. The monitor task is the only writer;
/// readers take short-lived snapshots. No lock is ever held across network I/O
/// beyond the tiny state mutation.
#[derive(Clone)]
pub struct NodeStates {
    inner: Arc<Mutex<HashMap<String, NodeState>>>,
}

impl NodeStates {
    pub fn new(ids: &[String]) -> Self {
        let mut map = HashMap::new();
        for id in ids {
            map.insert(id.clone(), NodeState::new(id));
        }
        Self {
            inner: Arc::new(Mutex::new(map)),
        }
    }

    /// Consistent read-only snapshot of all node states.
    pub async fn snapshot(&self) -> HashMap<String, NodeState> {
        self.inner.lock().await.clone()
    }

    pub async fn get(&self, id: &str) -> Option<NodeState> {
        self.inner.lock().await.get(id).cloned()
    }

    /// The monitor's active address for a backend (ADR-023): the first
    /// healthy address in priority order. `None` when the backend has no
    /// healthy address or was never probed — dispatch then falls back to
    /// the highest-priority address (index 0).
    pub async fn active_endpoint(&self, id: &str) -> Option<usize> {
        self.inner
            .lock()
            .await
            .get(id)
            .and_then(|s| s.active_endpoint)
    }

    /// ADR-024: feed a fresh `/slots` observation back from the pre-dispatch
    /// occupancy check so the capacity policy sees a backend that is busy
    /// right now without waiting for the next scheduled probe. Only the slot
    /// observation changes; health, latency, and address state are untouched.
    pub async fn update_slots(&self, id: &str, observation: SlotsObservation) {
        let mut guard = self.inner.lock().await;
        if let Some(state) = guard.get_mut(id) {
            state.set_slots(observation);
        }
    }

    /// ADR-028: suspend or resume a backend for dispatch. Suspension is
    /// operator intent (process being stopped/stopped by a fullscreen
    /// trigger) and is orthogonal to probe health: the monitor keeps
    /// probing and updating health, but a suspended backend is never
    /// dispatchable. Only the process manager flips this flag; probes
    /// never clear it.
    pub async fn set_suspended(&self, id: &str, suspended: bool) {
        let mut guard = self.inner.lock().await;
        if let Some(state) = guard.get_mut(id) {
            state.suspended = suspended;
        }
    }

    /// ADR-028: whether a backend is currently suspended.
    pub async fn is_suspended(&self, id: &str) -> bool {
        self.inner
            .lock()
            .await
            .get(id)
            .map(|s| s.suspended)
            .unwrap_or(false)
    }

    /// ADR-028: reset the probe backoff counters for a backend so the next
    /// probe cycle runs at the base interval instead of the failure
    /// backoff. Called when a managed process is (re)started: the backend
    /// was "unavailable" only because its process was deliberately down,
    /// and rediscovery should not wait out a 30s backoff.
    pub async fn reset_backoff(&self, id: &str) {
        let mut guard = self.inner.lock().await;
        if let Some(state) = guard.get_mut(id) {
            state.consecutive_failures = 0;
            state.consecutive_successes = 0;
            for ep in state.endpoints.iter_mut() {
                ep.consecutive_failures = 0;
                ep.consecutive_successes = 0;
            }
        }
    }

    /// Test hook: force a health state without running the monitor loop
    /// (used by scheduler tests to simulate node recovery/failure).
    #[cfg(test)]
    pub(crate) async fn force_health(&self, id: &str, health: NodeHealth) {
        let mut guard = self.inner.lock().await;
        if let Some(state) = guard.get_mut(id) {
            state.health = health;
            state.last_checked_at = Some(SystemTime::now());
        }
    }

    /// Test hook: force health and active address (ADR-023) without
    /// running the monitor loop.
    #[cfg(test)]
    pub(crate) async fn force_health_active(
        &self,
        id: &str,
        health: NodeHealth,
        active: Option<usize>,
    ) {
        let mut guard = self.inner.lock().await;
        if let Some(state) = guard.get_mut(id) {
            state.health = health;
            state.active_endpoint = active;
            state.last_checked_at = Some(SystemTime::now());
        }
    }

    async fn set(&self, id: &str, state: NodeState) {
        self.inner.lock().await.insert(id.to_string(), state);
    }
}

/// One backend's monitor configuration (interval is injectable for tests).
#[derive(Debug, Clone)]
pub struct MonitorTarget {
    pub backend: BackendConfig,
    pub probe_interval: Duration,
}

/// Spawn the monitor loop for the given targets. Returns a cancellation token
/// to stop it. Probes run immediately on startup, then on interval (with
/// exponential backoff while a node is failing, capped at 30s).
pub fn spawn_monitor(
    targets: Vec<MonitorTarget>,
    states: NodeStates,
    http: reqwest::Client,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        for target in &targets {
            if !target.backend.enabled {
                let mut s = NodeState::new(&target.backend.id);
                s.health = NodeHealth::Disabled;
                states.set(&target.backend.id, s).await;
            }
        }
        loop {
            let mut intervals = Vec::new();
            for target in &targets {
                let id = target.backend.id.clone();
                let state = states.get(&id).await;
                let backoff = match &state {
                    Some(s) if s.consecutive_failures > 0 => {
                        let factor = 2u32.saturating_pow(s.consecutive_failures.min(5));
                        target
                            .probe_interval
                            .saturating_mul(factor)
                            .min(MAX_BACKOFF)
                    }
                    _ => target.probe_interval,
                };
                intervals.push(backoff);

                if !target.backend.enabled {
                    continue;
                }
                probe_once(&http, &target.backend, &states).await;
            }

            let cancel_fut = cancel.cancelled();
            tokio::pin!(cancel_fut);
            tokio::select! {
                _ = tokio::time::sleep(*intervals.iter().max().unwrap_or(&target_interval(&targets))) => {}
                _ = &mut cancel_fut => break,
            }
            if cancel.is_cancelled() {
                break;
            }
        }
        debug!("monitor loop stopped");
    })
}

fn target_interval(targets: &[MonitorTarget]) -> Duration {
    targets
        .iter()
        .map(|t| t.probe_interval)
        .min()
        .unwrap_or(Duration::from_secs(10))
}

/// GET with the address's effective `Authorization` header applied
/// (ADR-019/ADR-023), if any. Invalid values are skipped by
/// `auth_header_value` (never logged).
fn get_authed(
    http: &reqwest::Client,
    authorization: Option<&str>,
    url: &str,
) -> reqwest::RequestBuilder {
    let req = http.get(url);
    match crate::backend::auth_header_value(authorization) {
        Some(hv) => req.header(reqwest::header::AUTHORIZATION, hv),
        None => req,
    }
}

/// Probe a single backend once and update its state. Exposed for tests.
///
/// ADR-023: every address of the backend is probed, in priority order.
/// Health is tracked per address; the aggregate is derived: healthy while
/// at least one address is healthy, unavailable only when every address is
/// unavailable. The active address is the first (highest-priority) healthy
/// one; `/slots` and `/metrics` observations come from it.
pub async fn probe_once(http: &reqwest::Client, backend: &BackendConfig, states: &NodeStates) {
    if !backend.enabled {
        return;
    }
    let mut state = states
        .get(&backend.id)
        .await
        .unwrap_or_else(|| NodeState::new(&backend.id));
    state.last_checked_at = Some(SystemTime::now());
    // Keep per-address state in sync with the configured address list
    // (grow only; counters persist across probe cycles).
    state
        .endpoints
        .resize(backend.endpoint_count(), EndpointState::default());

    for (idx, ep) in backend.endpoints.iter().enumerate() {
        let url = format!("{}{}", backend.base_url_at(idx), backend.health.path);
        let started = SystemTime::now();
        let result = tokio::time::timeout(
            backend.health.probe_timeout,
            get_authed(http, ep.authorization.as_deref(), &url).send(),
        )
        .await;

        let es = &mut state.endpoints[idx];
        match result {
            Ok(Ok(resp)) if resp.status().is_success() => {
                let latency = started.elapsed().unwrap_or_default();
                es.consecutive_failures = 0;
                es.consecutive_successes += 1;
                es.probe_latency = Some(latency);
                es.last_error = None;
                if es.consecutive_successes >= backend.health.recovery_threshold {
                    es.health = NodeHealth::Healthy;
                }
            }
            Ok(Ok(resp)) => {
                // Non-success status (e.g. 503 while loading).
                es.consecutive_successes = 0;
                es.consecutive_failures += 1;
                es.last_error = Some(format!("health returned {}", resp.status()));
                if es.consecutive_failures >= backend.health.failure_threshold {
                    es.health = NodeHealth::Unavailable;
                }
            }
            Ok(Err(e)) => {
                es.consecutive_successes = 0;
                es.consecutive_failures += 1;
                es.last_error = Some(classify_probe_err(&e));
                if es.consecutive_failures >= backend.health.failure_threshold {
                    es.health = NodeHealth::Unavailable;
                }
            }
            Err(_) => {
                // Probe timeout.
                es.consecutive_successes = 0;
                es.consecutive_failures += 1;
                es.last_error = Some(format!(
                    "probe timeout after {:?}",
                    backend.health.probe_timeout
                ));
                if es.consecutive_failures >= backend.health.failure_threshold {
                    es.health = NodeHealth::Unavailable;
                }
            }
        }
    }

    // ADR-023 aggregate: the active address is the first healthy one in
    // priority order. A backend is Unavailable only when every address is
    // unavailable; while any address has not yet crossed its failure
    // threshold the aggregate stays Unknown (not dispatchable).
    let active = state
        .endpoints
        .iter()
        .position(|e| e.health == NodeHealth::Healthy);
    state.active_endpoint = active;
    match active {
        Some(idx) => {
            let es = &state.endpoints[idx];
            state.consecutive_failures = 0;
            state.consecutive_successes += 1;
            state.last_error = None;
            // Aggregate latency tracks the active address so the balanced
            // policy scores the path requests actually take.
            state.probe_latency = es.probe_latency;
            if let Some(l) = es.probe_latency {
                push_bounded(&mut state.latency_samples, l, MAX_LATENCY_SAMPLES);
            }
            state.health = NodeHealth::Healthy;
            // Optional observations come from the active address only;
            // failures here are ignored.
            observe_optional(http, backend, idx, &mut state).await;
        }
        None => {
            state.consecutive_successes = 0;
            // Drives the monitor's probe backoff while the backend is down.
            state.consecutive_failures += 1;
            state.last_error = state
                .endpoints
                .iter()
                .find(|e| e.health == NodeHealth::Unavailable)
                .and_then(|e| e.last_error.clone());
            let all_unavailable = !state.endpoints.is_empty()
                && state
                    .endpoints
                    .iter()
                    .all(|e| e.health == NodeHealth::Unavailable);
            state.health = if all_unavailable {
                NodeHealth::Unavailable
            } else {
                NodeHealth::Unknown
            };
        }
    }
    states.set(&backend.id, state).await;
}

fn classify_probe_err(e: &reqwest::Error) -> String {
    if e.is_connect() {
        "connect failed".to_string()
    } else if e.is_timeout() {
        "request timeout".to_string()
    } else {
        format!("probe error: {}", short(e.to_string()))
    }
}

/// Fetch optional `/slots` and `/metrics` from the active address
/// (ADR-023). Never changes health.
async fn observe_optional(
    http: &reqwest::Client,
    backend: &BackendConfig,
    active: usize,
    state: &mut NodeState,
) {
    let base = backend.base_url_at(active);
    let auth = backend.auth_at(active);
    // `probe_slots_interval: false` skips the periodic `/slots` poll
    // entirely: backends that unload idle models by TTL (llama-swap) must
    // not be autoloaded by the probe. Health and `/metrics` polling are
    // unaffected, and a previous JIT-fed observation (ADR-024) stays until
    // replaced — the monitor never fabricates or clears slot data here.
    if backend.probe_slots_interval
        && let Some(path) = &backend.slots_path
    {
        let url = format!("{base}{path}");
        match tokio::time::timeout(
            backend.health.probe_timeout,
            get_authed(http, auth, &url).send(),
        )
        .await
        {
            Ok(Ok(resp)) if resp.status().is_success() => {
                if let Ok(text) = resp.text().await {
                    // Parse the FULL body before truncation: `/slots`
                    // objects carry large `params` blobs, so parsing a
                    // truncated body would systematically fail
                    // (ADR-020).
                    let counts = parse_slot_counts(&text);
                    // Bound stored payload; raw JSON kept for display only.
                    let truncated: String = text.chars().take(2048).collect();
                    state.set_slots(SlotsObservation {
                        text: truncated,
                        counts,
                        observed_at: Instant::now(),
                    });
                }
            }
            _ => {
                // Missing/disabled/malformed /slots is not an error.
                state.slots = None;
            }
        }
    }
    if let Some(path) = &backend.metrics_path {
        let url = format!("{base}{path}");
        match tokio::time::timeout(
            backend.health.probe_timeout,
            get_authed(http, auth, &url).send(),
        )
        .await
        {
            Ok(Ok(resp)) if resp.status().is_success() => {
                if let Ok(text) = resp.text().await {
                    state.metrics = parse_prometheus_samples(&text, MAX_METRIC_SAMPLES);
                }
            }
            _ => {
                state.metrics = BTreeMap::new();
            }
        }
    }
}

/// ADR-024: a fresh `/slots` read for the pre-dispatch occupancy check
/// (chat.rs). Same URL/auth construction as the periodic observation, with
/// a caller-supplied short timeout. Returns the parsed observation, or
/// `None` on any failure (timeout, non-success status, malformed or empty
/// body — ADR-022) — the caller fails open: missing data never penalises.
pub(crate) async fn fetch_slot_counts(
    http: &reqwest::Client,
    backend: &BackendConfig,
    endpoint: usize,
    timeout: Duration,
) -> Option<SlotsObservation> {
    let path = backend.slots_path.as_ref()?;
    let url = format!("{}{}", backend.base_url_at(endpoint), path);
    let auth = backend.auth_at(endpoint);
    let resp = tokio::time::timeout(timeout, get_authed(http, auth, &url).send())
        .await
        .ok()?
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let text = resp.text().await.ok()?;
    // Parse the FULL body before truncation (same rule as observe_optional).
    let counts = parse_slot_counts(&text);
    let truncated: String = text.chars().take(2048).collect();
    Some(SlotsObservation {
        text: truncated,
        counts,
        observed_at: Instant::now(),
    })
}

/// Option B (phantom-slot fix): a one-shot fresh `/slots` read for a backend
/// the gateway just finished work on. Refreshes the stored observation so a
/// stale snapshot that still counted the just-finished request does not linger
/// as a phantom "external" slot on the dashboard. Fire-and-forget and
/// display-only: respects `probe_slots_interval` (a probe must never autoload
/// a TTL-evicted model) and fails open, so any error leaves the previous
/// observation untouched. Never touches reservations (invariant 9).
pub(crate) async fn refresh_slots_once(
    http: &reqwest::Client,
    backend: &BackendConfig,
    states: &NodeStates,
) {
    // TTL backends are never probed: a probe could autoload an evicted model.
    // Same rule as the periodic loop (observe_optional's gate).
    if !backend.probe_slots_interval || backend.slots_path.is_none() {
        return;
    }
    let endpoint = states.active_endpoint(&backend.id).await.unwrap_or(0);
    if let Some(observation) =
        fetch_slot_counts(http, backend, endpoint, backend.health.probe_timeout).await
    {
        states.update_slots(&backend.id, observation).await;
    }
}

/// Tolerant `/slots` parser (ADR-020, ADR-022): extract `(total, busy)` from
/// a llama.cpp `/slots` JSON array. Returns `None` for anything that is not
/// a **non-empty** JSON array of objects (malformed body, error page,
/// non-array — or an empty array: ADR-022 treats `[]` as "no slots yet",
/// e.g. Strata's lazy mode with the engine unloaded, not "zero capacity") —
/// callers then fall back to reservation-only capacity and never mark the
/// node down.
fn parse_slot_counts(text: &str) -> Option<SlotCounts> {
    let value: serde_json::Value = serde_json::from_str(text).ok()?;
    let slots = value.as_array()?;
    if slots.is_empty() {
        // ADR-022: empty = no observation. Zeroing capacity here would
        // deadlock lazy backends: no request is dispatched, the engine
        // never loads, and `/slots` stays empty forever.
        return None;
    }
    let mut busy = 0;
    for slot in slots {
        if !slot.is_object() {
            // Not a llama.cpp slots array (e.g. `[1,2,3]`): fall back.
            return None;
        }
        if slot.get("is_processing").and_then(|p| p.as_bool()) == Some(true) {
            busy += 1;
        }
    }
    Some(SlotCounts {
        total: slots.len(),
        busy,
    })
}

fn push_bounded<T>(q: &mut VecDeque<T>, item: T, max: usize) {
    q.push_back(item);
    while q.len() > max {
        q.pop_front();
    }
}

/// Minimal, tolerant Prometheus text parser: keeps `name -> value` for the
/// first `max` numeric samples, ignoring labels/help/comment lines. Metric
/// names vary by llama.cpp version, so we stay schema-agnostic.
pub fn parse_prometheus_samples(text: &str, max: usize) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        if out.len() >= max {
            break;
        }
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // Sample line: `metric_name{labels} value` or `metric_name value`.
        let (name_part, value_part) = match line.rsplit_once(' ') {
            Some((n, v)) => (n, v),
            None => continue,
        };
        let name = name_part.split('{').next().unwrap_or(name_part).trim();
        if name.is_empty() {
            continue;
        }
        // Value may carry a timestamp after it; take the first token.
        let value_tok = value_part.split_whitespace().next().unwrap_or("");
        if let Ok(v) = value_tok.parse::<f64>() {
            out.insert(name.to_string(), v);
        }
    }
    out
}

fn short(s: String) -> String {
    s.chars().take(200).collect()
}

/// Convenience: spawn a monitor and return its cancel handle.
#[allow(dead_code)]
pub fn spawn_with_handle(
    targets: Vec<MonitorTarget>,
    states: NodeStates,
    http: reqwest::Client,
) -> (tokio::task::JoinHandle<()>, CancellationToken) {
    let cancel = CancellationToken::new();
    let handle = spawn_monitor(targets, states, http, cancel.clone());
    (handle, cancel)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{EndpointConfig, HealthConfig, MaxParallel};
    use crate::testutil::spawn_mock;
    use axum::Router;
    use axum::routing::get;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    fn backend_with(port: u16, id: &str) -> BackendConfig {
        BackendConfig {
            id: id.to_string(),
            endpoints: vec![EndpointConfig {
                url: url::Url::parse(&format!("http://127.0.0.1:{port}")).unwrap(),
                authorization: None,
            }],
            model_family: None,
            backend_model: id.to_string(),
            quantization: None,
            quality_rank: 0,
            max_parallel: MaxParallel::Fixed(1),
            enabled: true,
            health: HealthConfig {
                path: "/health".into(),
                probe_interval: Duration::from_millis(50),
                probe_timeout: Duration::from_millis(200),
                failure_threshold: 2,
                recovery_threshold: 1,
            },
            slots_path: Some("/slots".into()),
            metrics_path: Some("/metrics".into()),
            use_slots_for_capacity: false,
            check_slots_before_dispatch: false,
            probe_slots_interval: true,
            multimodal: None,
            process: None,
        }
    }

    #[tokio::test]
    async fn healthy_node_marked_healthy() {
        let app = Router::new().route("/health", get(|| async { "ok" }));
        let addr = spawn_mock(app).await;
        let backend = backend_with(addr.port(), "n1");
        let ids = vec!["n1".to_string()];
        let states = NodeStates::new(&ids);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(s.health, NodeHealth::Healthy);
        assert!(s.probe_latency.is_some());
    }

    /// ADR-028: suspension blocks dispatch independently of probe health,
    /// and neither probes nor health updates clear the flag.
    #[tokio::test]
    async fn suspended_flag_blocks_dispatch_and_survives_health_updates() {
        let states = NodeStates::new(&["n1".to_string()]);
        states.force_health("n1", NodeHealth::Healthy).await;
        assert!(states.get("n1").await.unwrap().dispatchable());

        states.set_suspended("n1", true).await;
        assert!(states.is_suspended("n1").await);
        let s = states.get("n1").await.unwrap();
        assert_eq!(s.health, NodeHealth::Healthy, "health must be untouched");
        assert!(!s.dispatchable(), "suspended backend must not dispatch");

        // Health transitions (recovery, forced updates) never clear the
        // suspension — only the process manager resumes a backend.
        states.force_health("n1", NodeHealth::Unavailable).await;
        states.force_health("n1", NodeHealth::Healthy).await;
        assert!(states.is_suspended("n1").await);
        assert!(!states.get("n1").await.unwrap().dispatchable());

        // Resuming restores dispatchability.
        states.set_suspended("n1", false).await;
        assert!(!states.is_suspended("n1").await);
        assert!(states.get("n1").await.unwrap().dispatchable());
    }

    /// ADR-019: health probes send the configured Authorization header;
    /// the same endpoint rejects probes without it.
    #[tokio::test]
    async fn probe_sends_configured_authorization() {
        let app = Router::new().route(
            "/health",
            get(|headers: axum::http::HeaderMap| async move {
                let ok = headers.get("authorization").and_then(|v| v.to_str().ok())
                    == Some("Bearer probe-token");
                if ok {
                    (axum::http::StatusCode::OK, "ok")
                } else {
                    (axum::http::StatusCode::UNAUTHORIZED, "nope")
                }
            }),
        );
        let addr = spawn_mock(app).await;
        let mut backend = backend_with(addr.port(), "n1");
        backend.endpoints[0].authorization = Some("Bearer probe-token".into());
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        assert_eq!(states.get("n1").await.unwrap().health, NodeHealth::Healthy);

        // Without the header the same endpoint rejects -> not healthy.
        backend.endpoints[0].authorization = None;
        let states2 = NodeStates::new(&["n1".to_string()]);
        probe_once(&http, &backend, &states2).await;
        assert_ne!(states2.get("n1").await.unwrap().health, NodeHealth::Healthy);
    }

    #[tokio::test]
    async fn unavailable_after_failure_threshold() {
        let app = Router::new().route(
            "/health",
            get(|| async { (axum::http::StatusCode::SERVICE_UNAVAILABLE, "loading") }),
        );
        let addr = spawn_mock(app).await;
        let backend = backend_with(addr.port(), "n1");
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        // failure_threshold = 2
        probe_once(&http, &backend, &states).await;
        assert_eq!(states.get("n1").await.unwrap().health, NodeHealth::Unknown);
        probe_once(&http, &backend, &states).await;
        assert_eq!(
            states.get("n1").await.unwrap().health,
            NodeHealth::Unavailable
        );
    }

    #[tokio::test]
    async fn recovery_after_unavailable() {
        let up = Arc::new(AtomicBool::new(false));
        let up2 = Arc::clone(&up);
        let app = Router::new().route(
            "/health",
            get(move || {
                let up = up2;
                async move {
                    if up.load(Ordering::SeqCst) {
                        (axum::http::StatusCode::OK, "ok")
                    } else {
                        (axum::http::StatusCode::SERVICE_UNAVAILABLE, "loading")
                    }
                }
            }),
        );
        let addr = spawn_mock(app).await;
        let backend = backend_with(addr.port(), "n1");
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();

        probe_once(&http, &backend, &states).await;
        probe_once(&http, &backend, &states).await;
        assert_eq!(
            states.get("n1").await.unwrap().health,
            NodeHealth::Unavailable
        );

        up.store(true, Ordering::SeqCst);
        probe_once(&http, &backend, &states).await;
        assert_eq!(states.get("n1").await.unwrap().health, NodeHealth::Healthy);
    }

    #[tokio::test]
    async fn connect_refused_marks_unavailable() {
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let backend = backend_with(port, "n1");
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        probe_once(&http, &backend, &states).await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(s.health, NodeHealth::Unavailable);
        assert!(s.last_error.is_some());
    }

    #[tokio::test]
    async fn missing_optional_endpoints_do_not_mark_offline() {
        // /health ok, but /slots and /metrics return 404.
        let app = Router::new()
            .route("/health", get(|| async { "ok" }))
            .fallback(|| async { (axum::http::StatusCode::NOT_FOUND, "") });
        let addr = spawn_mock(app).await;
        let backend = backend_with(addr.port(), "n1");
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(
            s.health,
            NodeHealth::Healthy,
            "missing optional endpoints must not affect health"
        );
        assert!(s.slots.is_none());
        assert!(s.metrics.is_empty());
    }

    #[tokio::test]
    async fn slots_and_metrics_captured_when_present() {
        let app = Router::new()
            .route("/health", get(|| async { "ok" }))
            .route(
                "/slots",
                get(|| async { r#"[{"id":0,"is_processing":false}]"# }),
            )
            .route(
                "/metrics",
                get(|| async { "llama:tokens_predicted_total 42\n# comment\nother 1.5\n" }),
            );
        let addr = spawn_mock(app).await;
        let backend = backend_with(addr.port(), "n1");
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(s.health, NodeHealth::Healthy);
        let slots = s.slots.as_ref().expect("slots observation captured");
        assert!(slots.text.contains("is_processing"));
        assert_eq!(slots.counts, Some(SlotCounts { total: 1, busy: 0 }));
        assert_eq!(s.metrics.get("llama:tokens_predicted_total"), Some(&42.0));
        assert_eq!(s.metrics.get("other"), Some(&1.5));
    }

    /// `probe_slots_interval: false`: the periodic probe skips `/slots`
    /// entirely (a backend that unloads idle models by TTL must not be
    /// autoloaded by the interval probe). `/health` and `/metrics` polling
    /// are unaffected.
    #[tokio::test]
    async fn interval_slots_probe_disabled_skips_slots() {
        let app = Router::new()
            .route("/health", get(|| async { "ok" }))
            .route(
                "/slots",
                get(|| async { r#"[{"id":0,"is_processing":true}]"# }),
            )
            .route("/metrics", get(|| async { "llama:test_metric 7\n" }));
        let addr = spawn_mock(app).await;
        let mut backend = backend_with(addr.port(), "n1");
        backend.probe_slots_interval = false;
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(s.health, NodeHealth::Healthy);
        assert!(
            s.slots.is_none(),
            "interval /slots poll must be skipped when the flag is off"
        );
        assert_eq!(
            s.metrics.get("llama:test_metric"),
            Some(&7.0),
            "metrics polling must be unaffected by the flag"
        );
    }

    #[test]
    fn parse_slot_counts_tolerant() {
        // llama.cpp-shaped array, mixed busy/free slots.
        let text = r#"[
            {"id":0,"id_task":135,"n_ctx":65536,"speculative":false,"is_processing":true,
             "params":{"n_predict":-1,"seed":4294967295}},
            {"id":1,"id_task":-1,"n_ctx":65536,"speculative":false,"is_processing":false,
             "params":{}}
        ]"#;
        assert_eq!(
            parse_slot_counts(text),
            Some(SlotCounts { total: 2, busy: 1 })
        );

        // ADR-022: an empty array means "no slots yet" (lazy engine), not
        // zero capacity: no observation, fall back to the quota.
        assert_eq!(parse_slot_counts("[]"), None);

        // Missing or non-boolean is_processing counts as free; still parses.
        let text = r#"[{"id":0},{"id":1,"is_processing":"yes"},{"id":2,"is_processing":true}]"#;
        assert_eq!(
            parse_slot_counts(text),
            Some(SlotCounts { total: 3, busy: 1 })
        );

        // Anything else falls back to None (never health-impacting).
        assert_eq!(parse_slot_counts(""), None);
        assert_eq!(parse_slot_counts("not json"), None);
        assert_eq!(parse_slot_counts("{}"), None);
        assert_eq!(parse_slot_counts("[1,2,3]"), None);
        assert_eq!(parse_slot_counts("null"), None);
    }

    #[tokio::test]
    async fn probe_timeout_is_bounded() {
        let app = Router::new().route(
            "/health",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                "ok"
            }),
        );
        let addr = spawn_mock(app).await;
        let mut backend = backend_with(addr.port(), "n1");
        backend.health.probe_timeout = Duration::from_millis(100);
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        let started = std::time::Instant::now();
        probe_once(&http, &backend, &states).await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "probe must respect timeout"
        );
        let s = states.get("n1").await.unwrap();
        assert_eq!(s.consecutive_failures, 1);
    }

    #[test]
    fn prometheus_parser_ignores_comments_and_labels() {
        let text = "# HELP foo bar\n# TYPE foo counter\nfoo{label=\"x\"} 3\nbar 2.5\n\n";
        let m = parse_prometheus_samples(text, 10);
        assert_eq!(m.get("foo"), Some(&3.0));
        assert_eq!(m.get("bar"), Some(&2.5));
        assert_eq!(m.len(), 2);
    }

    #[tokio::test]
    async fn monitor_loop_marks_and_recovers_with_backoff() {
        let up = Arc::new(AtomicBool::new(false));
        let up2 = Arc::clone(&up);
        let app = Router::new().route(
            "/health",
            get(move || {
                let up = up2;
                async move {
                    if up.load(Ordering::SeqCst) {
                        (axum::http::StatusCode::OK, "ok")
                    } else {
                        (axum::http::StatusCode::SERVICE_UNAVAILABLE, "")
                    }
                }
            }),
        );
        let addr = spawn_mock(app).await;
        let backend = backend_with(addr.port(), "loop1");
        let states = NodeStates::new(&["loop1".to_string()]);
        let http = reqwest::Client::new();
        let cancel = CancellationToken::new();
        let target = MonitorTarget {
            backend,
            probe_interval: Duration::from_millis(40),
        };
        let handle = spawn_monitor(vec![target], states.clone(), http, cancel.clone());

        // Poll state directly until the node becomes unavailable (persistent 503s).
        let mut became_unavailable = false;
        for _ in 0..100 {
            if let Some(s) = states.get("loop1").await
                && s.health == NodeHealth::Unavailable
            {
                became_unavailable = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            became_unavailable,
            "node should become unavailable under persistent 503"
        );

        // Bring it back up; recovery_threshold=1 -> Healthy on next success.
        up.store(true, Ordering::SeqCst);
        let mut became_healthy = false;
        for _ in 0..100 {
            if let Some(s) = states.get("loop1").await
                && s.health == NodeHealth::Healthy
            {
                became_healthy = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            became_healthy,
            "node should recover when health returns 200"
        );

        cancel.cancel();
        handle.await.unwrap();
    }

    /// ADR-023: health is tracked per address. The aggregate stays healthy
    /// while any address is healthy, and the active address is the first
    /// healthy one in priority order; the backend is unavailable only when
    /// every address is unavailable.
    #[tokio::test]
    async fn per_address_health_and_active_endpoint() {
        let app = Router::new().route("/health", get(|| async { "ok" }));
        let addr = spawn_mock(app).await;
        // Two addresses: a dead one first (higher priority), a live second.
        let dead_port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let mut backend = backend_with(addr.port(), "n1");
        backend.endpoints.insert(
            0,
            EndpointConfig {
                url: url::Url::parse(&format!("http://127.0.0.1:{dead_port}")).unwrap(),
                authorization: None,
            },
        );
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(s.health, NodeHealth::Healthy);
        assert_eq!(
            s.active_endpoint,
            Some(1),
            "first healthy address in priority order must be active"
        );
        // The dead address must not have been marked healthy.
        assert_ne!(s.endpoints[0].health, NodeHealth::Healthy);

        // Both addresses down -> backend Unavailable (ADR-023 rule 2).
        let dead2 = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let mut b2 = backend_with(addr.port(), "n1");
        b2.endpoints = vec![
            EndpointConfig {
                url: url::Url::parse(&format!("http://127.0.0.1:{dead_port}")).unwrap(),
                authorization: None,
            },
            EndpointConfig {
                url: url::Url::parse(&format!("http://127.0.0.1:{dead2}")).unwrap(),
                authorization: None,
            },
        ];
        let states2 = NodeStates::new(&["n1".to_string()]);
        probe_once(&http, &b2, &states2).await;
        assert_eq!(
            states2.get("n1").await.unwrap().health,
            NodeHealth::Unknown,
            "failure_threshold not reached yet"
        );
        probe_once(&http, &b2, &states2).await;
        let s2 = states2.get("n1").await.unwrap();
        assert_eq!(s2.health, NodeHealth::Unavailable);
        assert_eq!(s2.active_endpoint, None);
    }

    /// ADR-023: `/slots` and `/metrics` are observed from the active
    /// address only — the highest-priority healthy one.
    #[tokio::test]
    async fn optional_observations_use_active_address() {
        // Address 0 (priority): /health only. Address 1: /health + /slots
        // + /metrics. If observations came from address 1, they would be
        // captured; the active address is 0, so nothing is captured.
        let app0 = Router::new().route("/health", get(|| async { "ok" }));
        let a0 = spawn_mock(app0).await;
        let app1 = Router::new()
            .route("/health", get(|| async { "ok" }))
            .route(
                "/slots",
                get(|| async { r#"[{"id":0,"is_processing":false}]"# }),
            )
            .route("/metrics", get(|| async { "llama:test_metric 7\n" }));
        let a1 = spawn_mock(app1).await;
        let backend = BackendConfig {
            endpoints: vec![
                EndpointConfig {
                    url: url::Url::parse(&format!("http://127.0.0.1:{}", a0.port())).unwrap(),
                    authorization: None,
                },
                EndpointConfig {
                    url: url::Url::parse(&format!("http://127.0.0.1:{}", a1.port())).unwrap(),
                    authorization: None,
                },
            ],
            ..backend_with(a0.port(), "n1")
        };
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(s.health, NodeHealth::Healthy);
        assert_eq!(s.active_endpoint, Some(0));
        assert!(
            s.slots.is_none(),
            "observations must come from the active address (no /slots there)"
        );
        assert!(s.metrics.is_empty());
    }

    /// ADR-024: the pre-dispatch check's fresh read parses like the
    /// periodic observation and fails open on missing/malformed data.
    #[tokio::test]
    async fn fetch_slot_counts_fresh_read_and_fail_open() {
        let app = Router::new()
            .route(
                "/slots",
                get(|| async { r#"[{"id":0,"is_processing":true}]"# }),
            )
            .route("/empty", get(|| async { "[]" }));
        let addr = spawn_mock(app).await;
        let mut backend = backend_with(addr.port(), "n1");
        let http = reqwest::Client::new();
        // Busy slot -> counts parsed.
        let obs = fetch_slot_counts(&http, &backend, 0, Duration::from_secs(1))
            .await
            .expect("fresh read must succeed");
        assert_eq!(obs.counts, Some(SlotCounts { total: 1, busy: 1 }));
        // ADR-022: empty array = no observation.
        backend.slots_path = Some("/empty".into());
        let obs = fetch_slot_counts(&http, &backend, 0, Duration::from_secs(1))
            .await
            .expect("observation returned");
        assert_eq!(obs.counts, None);
        // 404 -> fail open.
        backend.slots_path = Some("/missing".into());
        assert!(
            fetch_slot_counts(&http, &backend, 0, Duration::from_secs(1))
                .await
                .is_none()
        );
        // No slots_path configured -> no read at all.
        backend.slots_path = None;
        assert!(
            fetch_slot_counts(&http, &backend, 0, Duration::from_secs(1))
                .await
                .is_none()
        );
    }

    /// ADR-024: update_slots feeds the JIT observation into the policy view.
    #[tokio::test]
    async fn update_slots_feeds_observation() {
        let states = NodeStates::new(&["n1".to_string()]);
        states
            .update_slots(
                "n1",
                SlotsObservation {
                    text: r#"[{"id":0,"is_processing":true}]"#.into(),
                    counts: Some(SlotCounts { total: 1, busy: 1 }),
                    observed_at: Instant::now(),
                },
            )
            .await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(
            s.slots.unwrap().counts,
            Some(SlotCounts { total: 1, busy: 1 })
        );
        // Unknown id is a no-op (no panic).
        states
            .update_slots(
                "nope",
                SlotsObservation {
                    text: String::new(),
                    counts: None,
                    observed_at: Instant::now(),
                },
            )
            .await;
    }

    /// ADR-025: the learned `/slots` total is sticky. A valid observation sets
    /// `observed_total`; a later empty `[]` (counts: None, ADR-022: no data)
    /// must NOT wipe it, so a transient empty response does not drop an
    /// `auto` backend's capacity back to the fallback.
    #[tokio::test]
    async fn observed_total_survives_empty_observation() {
        let states = NodeStates::new(&["n1".to_string()]);
        // No observation yet.
        assert_eq!(states.get("n1").await.unwrap().observed_total(), None);
        // A valid observation learns the total.
        states
            .update_slots(
                "n1",
                SlotsObservation {
                    text: r#"[{"id":0},{"id":1},{"id":2},{"id":3}]"#.into(),
                    counts: Some(SlotCounts { total: 4, busy: 0 }),
                    observed_at: Instant::now(),
                },
            )
            .await;
        assert_eq!(states.get("n1").await.unwrap().observed_total(), Some(4));
        // An empty [] (counts: None) keeps the learned total sticky.
        states
            .update_slots(
                "n1",
                SlotsObservation {
                    text: "[]".into(),
                    counts: None,
                    observed_at: Instant::now(),
                },
            )
            .await;
        assert_eq!(
            states.get("n1").await.unwrap().observed_total(),
            Some(4),
            "a transient [] must not lose the learned capacity (ADR-025)"
        );
    }

    /// Option B (phantom-slot fix): refresh_slots_once re-reads `/slots` and
    /// feeds the observation into NodeStates, and respects the TTL gate (a
    /// backend with `probe_slots_interval: false` is never probed, so a probe
    /// cannot autoload a TTL-evicted model).
    #[tokio::test]
    async fn refresh_slots_once_updates_observation_and_respects_gate() {
        let app = Router::new().route(
            "/slots",
            get(|| async { r#"[{"id":0,"is_processing":true}]"# }),
        );
        let addr = spawn_mock(app).await;
        let backend = backend_with(addr.port(), "n1");
        let http = reqwest::Client::new();

        // Fresh read lands in NodeStates.
        let states = NodeStates::new(&["n1".to_string()]);
        refresh_slots_once(&http, &backend, &states).await;
        let s = states.get("n1").await.unwrap();
        assert_eq!(
            s.slots.as_ref().unwrap().counts,
            Some(SlotCounts { total: 1, busy: 1 })
        );

        // TTL backends are never probed: the observation is left untouched.
        let mut off = backend;
        off.probe_slots_interval = false;
        let states2 = NodeStates::new(&["n1".to_string()]);
        refresh_slots_once(&http, &off, &states2).await;
        let s2 = states2.get("n1").await.unwrap();
        assert!(
            s2.slots.is_none(),
            "probe_slots_interval=false must not probe"
        );
    }
}
