//! Self-update admin endpoints (ADR-026): the only mutation endpoints in
//! the admin subtree (architecture invariant 9 carve-out, documented in
//! ADR-026). All of them sit behind `admin::require_admin` like the rest of
//! `/admin/*`.
//!
//! - `POST /admin/update/check`    - trigger one version check now.
//! - `POST /admin/update/download` - stream + verify + extract the latest
//!   release asset into the staging directory (background task; poll
//!   `/admin/status` for progress).
//! - `POST /admin/update/install`  - hand off to the apply child and drain.
//!
//! The state machine lives in `crate::update::UpdateManager`; these
//! handlers only translate between HTTP and the manager's Result API.

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde_json::Value;
use std::sync::Arc;

use crate::api::AppState;

/// `POST /admin/update/check` - force a version check (the periodic check
/// runs every `updates.check_interval_secs`; this is the manual trigger).
/// 502 when the check itself failed (network, rate limit, disabled).
pub async fn check(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    match state.update.check().await {
        Ok(()) => (
            StatusCode::OK,
            Json(serde_json::json!({ "ok": true, "state": state.update.state().await })),
        ),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": e })),
        ),
    }
}

/// `POST /admin/update/download` - begin download + SHA256 verification +
/// extraction of the latest release asset. Runs in the background; poll
/// `/admin/status` for progress. 409 when no update is currently available.
pub async fn download(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    if let Err(e) = state.update.begin_download().await {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "ok": false, "error": e })),
        );
    }
    state.update.clone().spawn_download();
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({ "ok": true })),
    )
}

/// `POST /admin/update/install` - spawn the staged binary with
/// `--update-apply`, then cancel the gateway shutdown token so the gateway
/// drains and exits; the child sees EOF on its stdin pipe, swaps the
/// executable and restarts it (ADR-026). 409 when nothing verified is
/// staged.
pub async fn install(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    if let Err(e) = state.update.install().await {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "ok": false, "error": e })),
        );
    }
    // The apply child waits for our stdin to hit EOF, which happens exactly
    // when this gateway exits - so drain now.
    state.shutdown.cancel();
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "ok": true,
            "message": "update applying; the gateway will drain and restart",
        })),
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
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    /// Config with updates disabled: the endpoints must refuse, never reach
    /// the network. Mirrors the ui.rs/admin.rs fixtures.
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
    async fn update_state_is_exposed_and_actions_are_guarded() {
        let base = spawn(Some("update-token")).await;
        let client = reqwest::Client::new();

        // /admin/status carries the update block; disabled => phase disabled.
        let status: Value = client
            .get(format!("{base}/admin/status"))
            .bearer_auth("update-token")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status["update"]["phase"], "disabled");
        assert_eq!(status["update"]["enabled"], false);
        assert_eq!(
            status["update"]["current_version"],
            env!("CARGO_PKG_VERSION")
        );

        // No bearer -> 401 (the update routes live in the admin subtree).
        let resp = client
            .post(format!("{base}/admin/update/check"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);

        // Authenticated but disabled -> 502 with the reason.
        let resp = client
            .post(format!("{base}/admin/update/check"))
            .bearer_auth("update-token")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 502);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["ok"], false);
        assert!(body["error"].as_str().unwrap().contains("disabled"));

        // Download/install without a staged update -> 409.
        for path in ["/admin/update/download", "/admin/update/install"] {
            let resp = client
                .post(format!("{base}{path}"))
                .bearer_auth("update-token")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 409, "{path}");
            let body: Value = resp.json().await.unwrap();
            assert_eq!(body["ok"], false);
        }
    }
}
