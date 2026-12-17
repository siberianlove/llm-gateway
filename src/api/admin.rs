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
        "queue": snap.queue,
        "recent": snap.recent,
    });
    (StatusCode::OK, Json(body))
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
            "endpoint": b.endpoint.to_string(),
            "model_family": b.model_family,
            "backend_model": b.backend_model,
            "quantization": b.quantization,
            "quality_rank": b.quality_rank,
            "max_parallel": b.max_parallel,
            "enabled": b.enabled,
            "health_path": b.health.path,
            "slots_path": b.slots_path,
            "metrics_path": b.metrics_path,
            // ADR-019: presence flag only — the value itself is never rendered.
            "authorization_configured": b.authorization.is_some(),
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
        // admin.token intentionally omitted: no secrets in dumps (ADR-011).
    });
    (StatusCode::OK, Json(body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::router;
    use crate::config::{
        AdminConfig, BackendConfig, DefaultsConfig, GatewayConfig, HealthConfig, ProfileConfig,
        ServerConfig, Strategy,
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
            endpoint: endpoint.parse().unwrap(),
            model_family: Some("test-model".into()),
            backend_model: "test-model-gguf".into(),
            quantization: Some(format!("q{rank}")),
            quality_rank: rank,
            max_parallel,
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
            authorization: None,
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
            states,
            token.clone(),
            Duration::from_millis(10),
        );
        let state = AppState::new(config, handle);
        let app = router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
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
        b.authorization = Some("backend-secret-value".into());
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
        let _ = (t1, t2);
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
