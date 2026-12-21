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
use std::time::{Duration, SystemTime};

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
}

/// Snapshot of one backend's monitor state. Read-only; safe to clone and
/// hand to the dashboard/scheduler without touching live state.
#[derive(Debug, Clone)]
pub struct NodeState {
    pub backend_id: String,
    pub health: NodeHealth,
    pub last_checked_at: Option<SystemTime>,
    pub consecutive_failures: u32,
    pub consecutive_successes: u32,
    pub last_error: Option<String>,
    pub probe_latency: Option<Duration>,
    pub latency_samples: VecDeque<Duration>,
    pub slots: Option<SlotsObservation>,
    pub metrics: BTreeMap<String, f64>,
}

impl NodeState {
    fn new(backend_id: &str) -> Self {
        Self {
            backend_id: backend_id.to_string(),
            health: NodeHealth::Unknown,
            last_checked_at: None,
            consecutive_failures: 0,
            consecutive_successes: 0,
            last_error: None,
            probe_latency: None,
            latency_samples: VecDeque::new(),
            slots: None,
            metrics: BTreeMap::new(),
        }
    }

    /// Whether the scheduler may consider this node for dispatch right now.
    pub fn dispatchable(&self) -> bool {
        self.health == NodeHealth::Healthy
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

/// GET with the backend's configured `Authorization` header applied (ADR-019),
/// if any. Invalid values are skipped by `auth_header_value` (never logged).
fn get_authed(
    http: &reqwest::Client,
    backend: &BackendConfig,
    url: &str,
) -> reqwest::RequestBuilder {
    let req = http.get(url);
    match crate::backend::auth_header_value(backend.authorization.as_deref()) {
        Some(hv) => req.header(reqwest::header::AUTHORIZATION, hv),
        None => req,
    }
}

/// Probe a single backend once and update its state. Exposed for tests.
pub async fn probe_once(http: &reqwest::Client, backend: &BackendConfig, states: &NodeStates) {
    if !backend.enabled {
        return;
    }
    let url = format!("{}{}", backend.base_url(), backend.health.path);
    let started = SystemTime::now();
    let result = tokio::time::timeout(
        backend.health.probe_timeout,
        get_authed(http, backend, &url).send(),
    )
    .await;

    let mut state = states
        .get(&backend.id)
        .await
        .unwrap_or_else(|| NodeState::new(&backend.id));
    state.last_checked_at = Some(SystemTime::now());

    match result {
        Ok(Ok(resp)) if resp.status().is_success() => {
            let latency = started.elapsed().unwrap_or_default();
            state.consecutive_failures = 0;
            state.consecutive_successes += 1;
            state.probe_latency = Some(latency);
            push_bounded(&mut state.latency_samples, latency, MAX_LATENCY_SAMPLES);
            state.last_error = None;
            if state.consecutive_successes >= backend.health.recovery_threshold {
                state.health = NodeHealth::Healthy;
            }
            // Optional observations — failures here are ignored.
            observe_optional(http, backend, &mut state).await;
        }
        Ok(Ok(resp)) => {
            // Non-success status (e.g. 503 while loading).
            state.consecutive_successes = 0;
            state.consecutive_failures += 1;
            state.last_error = Some(format!("health returned {}", resp.status()));
            if state.consecutive_failures >= backend.health.failure_threshold {
                state.health = NodeHealth::Unavailable;
            }
        }
        Ok(Err(e)) => {
            state.consecutive_successes = 0;
            state.consecutive_failures += 1;
            state.last_error = Some(classify_probe_err(&e));
            if state.consecutive_failures >= backend.health.failure_threshold {
                state.health = NodeHealth::Unavailable;
            }
        }
        Err(_) => {
            // Probe timeout.
            state.consecutive_successes = 0;
            state.consecutive_failures += 1;
            state.last_error = Some(format!(
                "probe timeout after {:?}",
                backend.health.probe_timeout
            ));
            if state.consecutive_failures >= backend.health.failure_threshold {
                state.health = NodeHealth::Unavailable;
            }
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

/// Fetch optional `/slots` and `/metrics`. Never changes health.
async fn observe_optional(http: &reqwest::Client, backend: &BackendConfig, state: &mut NodeState) {
    if let Some(path) = &backend.slots_path {
        let url = format!("{}{}", backend.base_url(), path);
        match tokio::time::timeout(
            backend.health.probe_timeout,
            get_authed(http, backend, &url).send(),
        )
        .await
        {
            Ok(Ok(resp)) if resp.status().is_success() => {
                if let Ok(text) = resp.text().await {
                    // Parse the FULL body before truncation: `/slots` objects
                    // carry large `params` blobs, so parsing a truncated body
                    // would systematically fail (ADR-020).
                    let counts = parse_slot_counts(&text);
                    // Bound stored payload; raw JSON kept for display only.
                    let truncated: String = text.chars().take(2048).collect();
                    state.slots = Some(SlotsObservation {
                        text: truncated,
                        counts,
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
        let url = format!("{}{}", backend.base_url(), path);
        match tokio::time::timeout(
            backend.health.probe_timeout,
            get_authed(http, backend, &url).send(),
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
    use crate::config::HealthConfig;
    use crate::testutil::spawn_mock;
    use axum::Router;
    use axum::routing::get;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    fn backend_with(port: u16, id: &str) -> BackendConfig {
        BackendConfig {
            id: id.to_string(),
            endpoint: url::Url::parse(&format!("http://127.0.0.1:{port}")).unwrap(),
            model_family: None,
            backend_model: id.to_string(),
            quantization: None,
            quality_rank: 0,
            max_parallel: 1,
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
            multimodal: None,
            authorization: None,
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
        backend.authorization = Some("Bearer probe-token".into());
        let states = NodeStates::new(&["n1".to_string()]);
        let http = reqwest::Client::new();
        probe_once(&http, &backend, &states).await;
        assert_eq!(states.get("n1").await.unwrap().health, NodeHealth::Healthy);

        // Without the header the same endpoint rejects -> not healthy.
        backend.authorization = None;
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
}
