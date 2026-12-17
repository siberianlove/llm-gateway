//! llm-gateway — OpenAI-compatible gateway in front of multiple llama.cpp nodes.
//!
//! Phase 2 skeleton: CLI (--config / --check-config / --version), validated
//! YAML config, minimal server with /healthz and graceful shutdown.
//! OpenAI API endpoints arrive in Phase 6.

// Phased build: config/error/scheduler items are consumed by later phases
// (backend, scheduler, API, admin). Remove this in Phase 10 final verification.
#![allow(dead_code)]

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

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json};
use axum::routing::get;
use clap::Parser;
use tokio::sync::watch;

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

struct ServerState {
    config: GatewayConfig,
    shutdown_tx: watch::Sender<bool>,
}

async fn run(cfg: GatewayConfig) -> Result<(), String> {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let state = Arc::new(ServerState {
        config: cfg,
        shutdown_tx,
    });

    let bind = state.config.server.bind;
    let grace = state.config.server.shutdown_grace.as_secs();
    let app = Router::new()
        .route("/healthz", get(healthz))
        .fallback(not_implemented)
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .map_err(|e| format!("cannot bind {bind}: {e}"))?;
    tracing::info!("listening on {bind}");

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
                _ = shutdown_rx.changed() => {},
            }
            tracing::info!("shutdown signal received; draining (grace {grace}s)");
        })
        .await
        .map_err(|e| format!("server error: {e}"))?;

    tracing::info!("server stopped");
    Ok(())
}

async fn healthz(State(_state): State<Arc<ServerState>>) -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

/// Placeholder for endpoints not implemented yet (Phase 6+). We never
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
