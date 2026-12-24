//! llm-gateway — OpenAI-compatible gateway in front of multiple llama.cpp nodes.
//!
//! Phase 6: full wiring — config validation, node monitor, scheduler actor,
//! OpenAI API (`/v1/models`, `/v1/chat/completions`), graceful shutdown with
//! bounded drain. Unimplemented routes keep the 501 placeholder (never
//! advertised).

// This crate is a binary, and a handful of pub helpers/diagnostics are exercised
// only by the test suite or retained as part of the documented domain model
// (e.g. `error::is_retryable`, `affinity::remove_session`,
// `SchedulerHandle::shutdown`, `Queue` accessors, the `RequestState` lifecycle
// variants, `PolicyReason` diagnostics). The production path does not call every
// one of them, so the bin target would otherwise report dead-code warnings; a
// crate-level allow keeps `cargo clippy -D warnings` green without deleting
// legitimate, exercised code.
#![allow(dead_code)]

mod api;
mod backend;
mod config;
mod error;
mod monitor;
mod scheduler;
#[cfg(test)]
mod testutil;
mod types;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json};
use axum::routing::get;
use clap::Parser;
use tokio_util::sync::CancellationToken;

use config::{GatewayConfig, RawConfig};

#[derive(Parser, Debug)]
#[command(
    name = "llm-gateway",
    version,
    about = "OpenAI-compatible gateway for multiple llama.cpp nodes"
)]
struct Cli {
    /// Path to the YAML configuration file.
    #[arg(short, long, default_value = "gateway.yaml")]
    config: PathBuf,

    /// Validate the configuration and exit without starting the server.
    #[arg(long)]
    check_config: bool,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,llm_gateway=debug".into()),
        )
        .init();

    let cli = Cli::parse();

    let raw = match RawConfig::load(&cli.config) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    };

    let cfg = match raw.validate() {
        Ok(c) => c,
        Err(errors) => {
            eprintln!("configuration errors in {}:", cli.config.display());
            for e in &errors {
                eprintln!("  - {e}");
            }
            std::process::exit(1);
        }
    };

    tracing::info!(
        backends = cfg.backends.len(),
        profiles = cfg.profiles.len(),
        bind = %cfg.server.bind,
        "configuration loaded"
    );

    if cli.check_config {
        println!(
            "config OK: {} backend(s), {} profile(s), bind {}",
            cfg.backends.len(),
            cfg.profiles.len(),
            cfg.server.bind
        );
        return;
    }

    if let Err(e) = run(cfg).await {
        tracing::error!("fatal: {e}");
        std::process::exit(1);
    }
}

async fn run(cfg: GatewayConfig) -> Result<(), String> {
    let config = Arc::new(cfg);
    let bind = config.server.bind;
    let grace = config.server.shutdown_grace;

    // Node monitor (health probes) + scheduler actor share one cancellation
    // token; the token also drives the graceful drain.
    let shutdown = CancellationToken::new();
    let ids: Vec<String> = config.backends.iter().map(|b| b.id.clone()).collect();
    let states = monitor::NodeStates::new(&ids);
    let targets = config
        .backends
        .iter()
        .map(|b| monitor::MonitorTarget {
            backend: b.clone(),
            probe_interval: b.health.probe_interval,
        })
        .collect();
    let http = reqwest::Client::new();
    let monitor_join =
        monitor::spawn_monitor(targets, states.clone(), http.clone(), shutdown.clone());
    let (scheduler_handle, scheduler_join) = scheduler::spawn(
        config.clone(),
        states.clone(),
        Some(http),
        shutdown.clone(),
        Duration::from_millis(100),
    );

    let app_state = api::AppState::new(config.clone(), scheduler_handle, states);
    let app = Router::new()
        .route("/healthz", get(healthz))
        .merge(api::router(app_state))
        .fallback(not_implemented);

    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .map_err(|e| format!("cannot bind {bind}: {e}"))?;
    tracing::info!("listening on {bind}");

    let sched_join = Some(scheduler_join);
    let monitor_join = Some(monitor_join);
    let shutdown2 = shutdown.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let ctrl_c = async {
                tokio::signal::ctrl_c().await.ok();
            };
            #[cfg(unix)]
            let terminate = async {
                match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                    Ok(mut sig) => {
                        sig.recv().await;
                    }
                    Err(_) => std::future::pending().await,
                }
            };
            #[cfg(not(unix))]
            let terminate = std::future::pending::<()>();

            tokio::select! {
                _ = ctrl_c => {},
                _ = terminate => {},
            }
            tracing::info!("shutdown signal received; draining");
            // Stop accepting new work: the scheduler cancels its queued
            // backlog and refuses new submissions; the monitor stops probing.
            shutdown2.cancel();
            // Bounded drain: wait up to the configured grace for the actor
            // to finish; in-flight upstream calls are cancelled via their
            // request guards once axum closes the connections.
            if let Some(j) = sched_join {
                let _ = tokio::time::timeout(grace, j).await;
            }
            if let Some(j) = monitor_join {
                let _ = tokio::time::timeout(Duration::from_secs(1), j).await;
            }
            tracing::info!("drain complete");
        })
        .await
        .map_err(|e| format!("server error: {e}"))?;

    tracing::info!("server stopped");
    Ok(())
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

/// Placeholder for endpoints not implemented yet (Phase 7+). We never
/// advertise unimplemented API surfaces.
async fn not_implemented() -> impl IntoResponse {
    let err = error::GatewayError::Internal {
        message: "endpoint not implemented yet".into(),
    };
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(err.to_api_error().envelope()),
    )
}
