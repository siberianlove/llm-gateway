//! Admin API (Phase 7): read-only status snapshots and sanitized config
//! dumps behind bearer auth (ADR-011).
//!
//! Security invariants:
//! - `/admin/*` and `/metrics` require `Authorization: Bearer <token>` when
//!   `admin.token` is configured; without a token they are loopback-only
//!   (config validation already rejects non-loopback binds without a token
//!   unless `insecure_admin_exposure: true`).
//! - Snapshots are read-only (architecture invariant 9): no mutation
//!   endpoints exist here.
//! - No prompt bodies, tokens, or raw session identifiers are ever rendered;
//!   session references use the scheduler's redacted labels.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::json;
use tracing::warn;

use crate::api::AppState;
use crate::error::GatewayError;

/// Auth middleware for the admin/metrics subtree.
pub async fn require_admin(
    State(state): State<Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if authorized(&state, req.headers()) {
        return next.run(req).await;
    }
    warn!("unauthorized admin/metrics request");
    let err = GatewayError::Internal {
        message: "admin authentication required".into(),
    };
    (
        StatusCode::UNAUTHORIZED,
        [(axum::http::header::WWW_AUTHENTICATE, "Bearer")],
        Json(err.to_api_error().envelope()),
    )
        .into_response()
}

fn authorized(state: &AppState, headers: &HeaderMap) -> bool {
    match state.config.admin.token.as_deref() {
        Some(token) => bearer_token(headers).is_some_and(|t| ct_eq(t, token)),
        // No token configured: allow loopback binds only. Non-loopback
        // without a token is rejected at config validation (ADR-011).
        None => state.config.server.bind.ip().is_loopback(),
    }
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let v = headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?;
    let (scheme, token) = v.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") && !token.is_empty() {
        Some(token)
    } else {
        None
    }
}

/// Constant-time string comparison (length is not secret; the token itself
/// is compared byte-wise without early exit).
fn ct_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

/// `GET /admin/status` — full read-only snapshot (ADR-014): global
/// active/queued counts, per-node health + capacity (including offline
/// nodes), queue view, bounded activity ring.
pub async fn status(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = state.scheduler.snapshot().await;
    let body = json!({
        "gateway": {
            "version": env!("CARGO_PKG_VERSION"),
            "bind": state.config.server.bind.to_string(),
            "uptime_secs": state.started_at.elapsed().as_secs(),
        },
        "active": snap.active,
        "queued": snap.queued,
        "backends": snap.backends,
        "active_requests": snap.active_requests,
        "queue": snap.queue,
        "recent": snap.recent,
        // Self-update state machine snapshot (ADR-026): the dashboard polls
        // this like everything else; the endpoints below are the only way
        // to drive it.
        "update": state.update.state().await,
        // ADR-028: managed process lifecycle (empty array when no backend
        // declares a `process` block). Never contains child env or args.
        "process": match &state.process {
            Some(pm) => serde_json::to_value(pm.status().await)
                .unwrap_or_else(|_| serde_json::Value::Array(Vec::new())),
            None => serde_json::Value::Array(Vec::new()),
        },
    });
    (StatusCode::OK, Json(body))
}

/// `GET /slots` — llama.cpp-compatible slot view of this gateway's own
/// capacity (ADR-020). One slot per `max_parallel` of each backend, in
/// configuration order; a slot is `is_processing: true` while covered by an
/// in-flight reservation. A downstream gateway in a chain can read this via
/// its monitor (opt-in `use_slots_for_capacity`) to cap dispatch at this
/// gateway's real free capacity instead of over-committing blindly.
///
/// Corroborating observation, never a source of truth: reservations remain
/// authoritative here as everywhere else. The count is a snapshot and may
/// lag reality by one probe interval. Same auth as the rest of the admin
/// subtree (ADR-011).
pub async fn slots(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = state.scheduler.snapshot().await;
    let mut slots = Vec::new();
    let mut id = 0usize;
    for b in &snap.backends {
        let busy = b.active.min(b.max_parallel as usize);
        for local in 0..b.max_parallel as usize {
            let processing = local < busy;
            slots.push(json!({
                "id": id,
                // Synthetic stand-in for a llama.cpp task id: positive while
                // the slot is reserved, -1 when idle. No real task ids exist
                // at gateway level.
                "id_task": if processing { id as i64 } else { -1 },
                "speculative": false,
                "is_processing": processing,
                "params": {},
            }));
            id += 1;
        }
    }
    (StatusCode::OK, Json(slots))
}

/// `GET /admin/config` — sanitized configuration dump built from an
/// explicit allowlist (same spirit as the upstream header allowlist,
/// ADR-010). `admin.token` is intentionally never rendered.
pub async fn config_dump(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let c = &state.config;
    let body = json!({
        "server": {
            "bind": c.server.bind.to_string(),
            "request_body_limit_bytes": c.server.request_body_limit_bytes,
            "shutdown_grace_secs": c.server.shutdown_grace.as_secs(),
        },
        "defaults": {
            "max_queued": c.defaults.max_queued,
            "queue_wait_timeout_secs": c.defaults.queue_wait_timeout.as_secs(),
            "total_request_timeout_secs": c.defaults.total_request_timeout.as_secs(),
            "max_per_session_pending": c.defaults.max_per_session_pending,
        },
        "session_header": c.session_header,
        "backends": c.backends.iter().map(|b| json!({
            "id": b.id,
            // ADR-023: ordered address list (priority order).
            "endpoints": b.endpoints.iter().map(|e| e.url.to_string()).collect::<Vec<_>>(),
            "model_family": b.model_family,
            "backend_model": b.backend_model,
            "quantization": b.quantization,
            "quality_rank": b.quality_rank,
            "max_parallel": b.max_parallel,
            "enabled": b.enabled,
            "health_path": b.health.path,
            "slots_path": b.slots_path,
            "metrics_path": b.metrics_path,
            // ADR-019/ADR-023: presence flag only — values are never rendered.
            "authorization_configured": b.endpoints.iter().any(|e| e.authorization.is_some()),
            // ADR-028: managed-process summary. Command is rendered (a path
            // is not a secret); args/env/cwd never are (env values may be
            // API keys, args may embed them).
            "process": b.process.as_ref().map(|p| json!({
                "command": p.command,
                "autostart": p.autostart,
                "on_stop": format!("{:?}", p.on_stop).to_lowercase(),
                "stop_timeout_secs": p.stop_timeout.as_secs(),
                "drain_timeout_secs": p.drain_timeout.as_secs(),
                "restart_on_crash": p.restart_on_crash,
            })),
        })).collect::<Vec<_>>(),
        "profiles": c.profiles.iter().map(|p| json!({
            "id": p.id,
            "display_name": p.display_name,
            "strategy": format!("{:?}", p.strategy).to_lowercase(),
            "targets": p.targets,
            "max_rank": p.max_rank,
            "wait_for_better_model_ms": p.wait_for_better_model_ms,
            "queue_priority": p.queue_priority,
        })).collect::<Vec<_>>(),
        "aliases": c.aliases,
        // ADR-028: fullscreen watchdog config (no secrets here).
        "fullscreen": json!({
            "enabled": c.fullscreen.enabled,
            "poll_interval_ms": c.fullscreen.poll_interval.as_millis(),
            "stable_secs": c.fullscreen.stable.as_secs(),
            "exclude_processes": c.fullscreen.exclude_processes,
        }),
        // admin.token intentionally omitted: no secrets in dumps (ADR-011).
    });
    (StatusCode::OK, Json(body))
}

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
    use crate::testutil::spawn_mock;
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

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

    fn config_with(
        backends: Vec<BackendConfig>,
        profiles: Vec<ProfileConfig>,
        token: Option<&str>,
    ) -> GatewayConfig {
        GatewayConfig {
            server: ServerConfig {
                bind: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
                request_body_limit_bytes: 32 * 1024 * 1024,
                shutdown_grace: Duration::from_secs(1),
            },
            admin: AdminConfig {
                token: token.map(String::from),
            },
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

    async fn spawn_gateway(cfg: GatewayConfig) -> String {
        let config = Arc::new(cfg);
        let ids: Vec<String> = config.backends.iter().map(|b| b.id.clone()).collect();
        let states = NodeStates::new(&ids);
        // Tests drive health directly (no monitor probing).
        for id in &ids {
            states.force_health(id, NodeHealth::Healthy).await;
        }
        let token = CancellationToken::new();
        let (handle, _join) = scheduler::spawn(
            config.clone(),
            states.clone(),
            None,
            token.clone(),
            Duration::from_millis(10),
        );
        let state = AppState::new(config, handle, states, token);
        let app = router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    /// Like [`spawn_gateway`], but with an ADR-028 process manager attached
    /// (the manager is built but nothing is autostarted).
    async fn spawn_gateway_managed(cfg: GatewayConfig) -> String {
        let config = Arc::new(cfg);
        let ids: Vec<String> = config.backends.iter().map(|b| b.id.clone()).collect();
        let states = NodeStates::new(&ids);
        for id in &ids {
            states.force_health(id, NodeHealth::Healthy).await;
        }
        let token = CancellationToken::new();
        let (handle, _join) = scheduler::spawn(
            config.clone(),
            states.clone(),
            None,
            token.clone(),
            Duration::from_millis(10),
        );
        let pm = crate::process::ProcessManager::new(
            &config,
            states.clone(),
            handle.clone(),
            token.clone(),
        );
        let state = AppState::new(config, handle, states, token).with_process(pm);
        let app = router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    /// ADR-028: a process block renders as a sanitized summary in
    /// /admin/config (command yes; args/env values never) and as an empty
    /// `process` array in /admin/status when no manager is attached.
    #[tokio::test]
    async fn admin_config_renders_process_summary_without_secrets() {
        let mut b = backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1);
        b.process = Some(crate::config::ProcessConfig {
            command: "/opt/llama-server".into(),
            args: vec!["--api-key".into(), "TOP-SECRET".into()],
            env: [("HF_TOKEN".to_string(), "hf-topsecret".to_string())].into(),
            cwd: None,
            autostart: false,
            stop_timeout: Duration::from_secs(10),
            drain_timeout: Duration::from_secs(60),
            on_stop: crate::config::StopPolicy::Drain,
            restart_on_crash: true,
        });
        let base = spawn_gateway(config_with(
            vec![b],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            None,
        ))
        .await;
        let client = reqwest::Client::new();

        let resp = client
            .get(format!("{base}/admin/config"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let raw = resp.text().await.unwrap();
        let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(v["backends"][0]["process"]["command"], "/opt/llama-server");
        assert_eq!(v["backends"][0]["process"]["on_stop"], "drain");
        assert_eq!(v["backends"][0]["process"]["autostart"], false);
        assert_eq!(v["fullscreen"]["enabled"], false);
        // Secrets never render: not the arg value, not the env value.
        assert!(!raw.contains("TOP-SECRET"), "arg secret leaked into dump");
        assert!(!raw.contains("hf-topsecret"), "env secret leaked into dump");

        // No manager attached => empty process array (not null, not missing).
        let resp = client
            .get(format!("{base}/admin/status"))
            .send()
            .await
            .unwrap();
        let v: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(v["process"], serde_json::json!([]));
    }

    /// ADR-028: with a manager attached, /admin/status reports every
    /// managed backend's lifecycle state (stopped here: nothing autostart).
    #[tokio::test]
    async fn admin_status_reports_managed_process_state() {
        let mut b = backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1);
        b.process = Some(crate::config::ProcessConfig {
            command: "sleep".into(),
            args: vec!["30".into()],
            env: [].into(),
            cwd: None,
            autostart: false,
            stop_timeout: Duration::from_secs(10),
            drain_timeout: Duration::from_secs(60),
            on_stop: crate::config::StopPolicy::Redirect,
            restart_on_crash: false,
        });
        let base = spawn_gateway_managed(config_with(
            vec![b],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            None,
        ))
        .await;
        let client = reqwest::Client::new();
        let resp = client
            .get(format!("{base}/admin/status"))
            .send()
            .await
            .unwrap();
        let v: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(v["process"][0]["backend"], "b1");
        assert_eq!(v["process"][0]["state"]["state"], "stopped");
        assert_eq!(v["process"][0]["on_stop"], "redirect");
        assert_eq!(v["process"][0]["pid"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn admin_requires_bearer_when_token_set() {
        let base = spawn_gateway(config_with(
            vec![backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1)],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            Some("secret-token"),
        ))
        .await;
        let client = reqwest::Client::new();

        // No header -> 401.
        let resp = client
            .get(format!("{base}/admin/status"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Wrong token -> 401.
        let resp = client
            .get(format!("{base}/admin/status"))
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Correct token -> 200 (case-insensitive scheme too).
        let resp = client
            .get(format!("{base}/admin/status"))
            .bearer_auth("secret-token")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v: serde_json::Value = resp.json().await.unwrap();
        assert!(v["gateway"]["version"].is_string());

        // Metrics are protected as well.
        let resp = client.get(format!("{base}/metrics")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let resp = client
            .get(format!("{base}/metrics"))
            .bearer_auth("secret-token")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // /slots is protected the same way (ADR-020).
        let resp = client.get(format!("{base}/slots")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let resp = client
            .get(format!("{base}/slots"))
            .bearer_auth("secret-token")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn admin_loopback_without_token_is_allowed() {
        // No token + loopback bind => accessible (private-env default).
        let base = spawn_gateway(config_with(
            vec![backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1)],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            None,
        ))
        .await;
        let resp = reqwest::Client::new()
            .get(format!("{base}/admin/status"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn admin_config_dump_never_renders_token() {
        let base = spawn_gateway(config_with(
            vec![backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1)],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            Some("super-secret-value"),
        ))
        .await;
        let client = reqwest::Client::new();
        let v: serde_json::Value = client
            .get(format!("{base}/admin/config"))
            .bearer_auth("super-secret-value")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let rendered = v.to_string();
        assert!(!rendered.contains("super-secret-value"));
        assert!(!rendered.contains("admin"));
        // Sanity: the dump still contains the allowlisted fields.
        assert_eq!(v["backends"][0]["id"], "b1");
        assert_eq!(v["profiles"][0]["id"], "p1");
    }

    /// ADR-019: a backend's authorization value is never rendered by
    /// `/admin/config`; only a boolean presence flag is exposed.
    #[tokio::test]
    async fn admin_config_dump_never_renders_backend_authorization() {
        let mut b = backend_cfg("b1", "http://127.0.0.1:9".into(), 1, 1);
        b.endpoints[0].authorization = Some("backend-secret-value".into());
        let base = spawn_gateway(config_with(
            vec![b],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            None,
        ))
        .await;
        let client = reqwest::Client::new();
        let v: serde_json::Value = client
            .get(format!("{base}/admin/config"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let rendered = v.to_string();
        assert!(!rendered.contains("backend-secret-value"));
        assert_eq!(v["backends"][0]["authorization_configured"], true);
    }

    #[tokio::test]
    async fn admin_status_matches_scheduler_under_load() {
        // Slow upstream holds a slot; a second request from another session
        // must show up as queued. Snapshot counts must match.
        async fn slow() -> axum::response::Response {
            tokio::time::sleep(Duration::from_millis(800)).await;
            axum::response::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    r#"{"id":"x","object":"chat.completion","choices":[],"usage":{}}"#,
                ))
                .unwrap()
        }
        let up = spawn_mock(
            axum::Router::new().route("/v1/chat/completions", axum::routing::post(slow)),
        )
        .await;
        let base = spawn_gateway(config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            None,
        ))
        .await;
        let client = reqwest::Client::new();
        let body = serde_json::json!({
            "model": "p1",
            "messages": [{"role": "user", "content": "x"}]
        });

        // First request: occupies the only slot (session sA).
        let t1 = tokio::spawn({
            let client = client.clone();
            let base = base.clone();
            let body = body.clone();
            async move {
                client
                    .post(format!("{base}/v1/chat/completions"))
                    .json(&body)
                    .header("x-session-id", "sA")
                    .send()
                    .await
                    .unwrap();
            }
        });
        // Second request (session sB): backend busy -> queued.
        let t2 = tokio::spawn({
            let client = client.clone();
            let base = base.clone();
            let body = body.clone();
            async move {
                client
                    .post(format!("{base}/v1/chat/completions"))
                    .json(&body)
                    .header("x-session-id", "sB")
                    .send()
                    .await
                    .unwrap();
            }
        });

        // Wait until the snapshot shows 1 active + 1 queued.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let v = loop {
            let v: serde_json::Value = client
                .get(format!("{base}/admin/status"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if v["active"].as_u64() == Some(1) && v["queued"].as_u64() == Some(1) {
                break v;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("snapshot never showed 1 active + 1 queued: {v}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        // Queue view must reference the queued request with a redacted
        // session label (no raw session ids — invariant).
        let queue = v["queue"].as_array().unwrap();
        assert_eq!(queue.len(), 1);
        // The in-flight request must be visible in the active list too
        // (dashboard "Active" view); same redaction contract.
        let active = v["active_requests"].as_array().unwrap();
        assert_eq!(active.len(), 1, "the running request must be listed");
        assert_eq!(active[0]["backend"].as_str(), Some("b1"));
        assert_eq!(active[0]["profile"].as_str(), Some("p1"));
        let label = active[0]["session_label"].as_str().unwrap();
        assert_ne!(label, "sA", "raw session ids must not leak");
        let _ = (t1, t2);
    }

    #[tokio::test]
    async fn slots_endpoint_reports_llama_cpp_shape() {
        // max_parallel=2 -> two slots, all idle with no reservations.
        let base = spawn_gateway(config_with(
            vec![backend_cfg("b1", "http://127.0.0.1:9".into(), 2, 1)],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            None,
        ))
        .await;
        let v: serde_json::Value = reqwest::Client::new()
            .get(format!("{base}/slots"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let slots = v.as_array().expect("llama.cpp /slots is a JSON array");
        assert_eq!(slots.len(), 2);
        assert_eq!(slots[0]["id"], 0);
        assert_eq!(slots[1]["id"], 1);
        assert!(
            slots
                .iter()
                .all(|s| s["is_processing"] == serde_json::json!(false))
        );
        assert!(slots.iter().all(|s| s["id_task"] == serde_json::json!(-1)));
    }

    #[tokio::test]
    async fn slots_endpoint_shows_reservations_as_busy() {
        // Slow upstream holds the only slot: /slots must report it busy.
        async fn slow() -> axum::response::Response {
            tokio::time::sleep(Duration::from_millis(800)).await;
            axum::response::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    r#"{"id":"x","object":"chat.completion","choices":[],"usage":{}}"#,
                ))
                .unwrap()
        }
        let up = spawn_mock(
            axum::Router::new().route("/v1/chat/completions", axum::routing::post(slow)),
        )
        .await;
        let base = spawn_gateway(config_with(
            vec![backend_cfg("b1", format!("http://{up}"), 1, 1)],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            None,
        ))
        .await;
        let client = reqwest::Client::new();
        let body = serde_json::json!({
            "model": "p1",
            "messages": [{"role": "user", "content": "x"}]
        });
        let _t = tokio::spawn({
            let client = client.clone();
            let base = base.clone();
            let body = body.clone();
            async move {
                client
                    .post(format!("{base}/v1/chat/completions"))
                    .json(&body)
                    .header("x-session-id", "sA")
                    .send()
                    .await
                    .unwrap();
            }
        });
        // Poll until the reservation shows up as a busy slot.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let slots = loop {
            let v: serde_json::Value = client
                .get(format!("{base}/slots"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let busy = v
                .as_array()
                .map(|a| a.iter().any(|s| s["is_processing"] == true))
                .unwrap_or(false);
            if busy {
                break v;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("/slots never showed a busy slot: {v}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let slots = slots.as_array().unwrap();
        assert_eq!(slots.len(), 1);
        assert_eq!(slots[0]["is_processing"], true);
    }

    #[tokio::test]
    async fn metrics_prometheus_format() {
        let base = spawn_gateway(config_with(
            vec![backend_cfg("b1", "http://127.0.0.1:9".into(), 2, 1)],
            vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
            None,
        ))
        .await;
        let body = reqwest::Client::new()
            .get(format!("{base}/metrics"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(body.contains("# TYPE llm_gateway_requests_active gauge"));
        assert!(body.contains("llm_gateway_requests_active"));
        assert!(body.contains("llm_gateway_queue_depth"));
        assert!(body.contains(r#"llm_gateway_backend_active{backend="b1"}"#));
        assert!(body.contains(r#"llm_gateway_backend_capacity{backend="b1"} 2"#));
        assert!(body.contains(r#"llm_gateway_backend_health{backend="b1"}"#));
    }
}
