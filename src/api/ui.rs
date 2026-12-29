//! Embedded dashboard UI (Phase 8).
//!
//! The single-page dashboard is compiled into the binary via `include_str!`
//! (no external runtime dependency, per the skill). `/ui` (and `/`) serve the
//! static shell; the shell contains no secrets. All data comes from the
//! bearer-protected `/admin/*` endpoints (ADR-011/017), so an unauthenticated
//! visitor of the shell sees an empty page plus a token prompt — no state is
//! exposed without a token.
//!
//! The UI polls `/admin/status` every 2 seconds (the skill explicitly allows
//! polling as the first iteration; SSE can follow).

use axum::http::{StatusCode, header};
use axum::response::IntoResponse;

/// Dashboard HTML, embedded at compile time.
const DASHBOARD_HTML: &str = include_str!("ui/index.html");

/// `GET /ui` and `GET /` — serve the dashboard shell.
pub async fn dashboard() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        DASHBOARD_HTML,
    )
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
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn minimal_config(token: Option<&str>) -> GatewayConfig {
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
            backends: vec![BackendConfig {
                id: "b1".into(),
                endpoints: vec![EndpointConfig {
                    url: "http://127.0.0.1:9".parse().unwrap(),
                    authorization: None,
                }],
                model_family: Some("test-model".into()),
                backend_model: "test-model-gguf".into(),
                quantization: Some("q4".into()),
                quality_rank: 1,
                max_parallel: MaxParallel::Fixed(1),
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
            }],
            profiles: vec![ProfileConfig {
                id: "p1".into(),
                display_name: "p1".into(),
                strategy: Strategy::Quality,
                targets: vec!["b1".into()],
                max_rank: None,
                wait_for_better_model_ms: 0,
                queue_priority: 0,
            }],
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

    async fn spawn(token: Option<&str>) -> String {
        let config = Arc::new(minimal_config(token));
        let states = NodeStates::new(&["b1".to_string()]);
        states.force_health("b1", NodeHealth::Healthy).await;
        let (handle, _join) = scheduler::spawn(
            config.clone(),
            states.clone(),
            None,
            CancellationToken::new(),
            Duration::from_millis(10),
        );
        let app = router(crate::api::AppState::new(
            config,
            handle,
            states,
            CancellationToken::new(),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn dashboard_served_at_ui_and_root() {
        let base = spawn(None).await;
        let client = reqwest::Client::new();
        for path in ["/ui", "/"] {
            let resp = client.get(format!("{base}{path}")).send().await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "path {path}");
            let ctype = resp.headers().get(header::CONTENT_TYPE).unwrap();
            assert!(ctype.to_str().unwrap().starts_with("text/html"));
            let body = resp.text().await.unwrap();
            assert!(body.contains("Rust LLM Gateway"));
            assert!(body.contains("/admin/status"));
            // Active-requests view (in-flight visibility) must be present.
            assert!(body.contains("view-active"));
            assert!(body.contains("active_requests"));
            // Activity metrics + human-readable uptime must be present.
            assert!(body.contains("fmtUptime"));
            assert!(body.contains("finished_ago_ms"));
            assert!(body.contains("prefill_tps"));
            // Backend slot occupancy (ADR-020) must be rendered: the
            // two-color Overview bar and the Active / Free / Cap columns.
            assert!(body.contains("slots_busy"));
            assert!(body.contains("slots_busy_external"));
            assert!(body.contains("<th>Active</th>"));
            assert!(body.contains("<th>Free</th>"));
            assert!(body.contains("<th>Cap</th>"));
            // ADR-025: `auto` capacity backends are marked in the dashboard.
            assert!(body.contains("max_parallel_auto"));
        }
    }

    #[tokio::test]
    async fn dashboard_shell_is_public_even_with_token() {
        // The shell itself must load without a token (it contains no state);
        // the data endpoints stay protected (covered by admin tests).
        let base = spawn(Some("s3cret")).await;
        let resp = reqwest::Client::new()
            .get(format!("{base}/ui"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        // Data endpoint remains locked.
        let resp = reqwest::Client::new()
            .get(format!("{base}/admin/status"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }
}
