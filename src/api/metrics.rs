//! Gateway metrics in Prometheus text format (Phase 7).
//!
//! Read-only gauges built from the scheduler snapshot: global active/queued
//! counts and per-backend reservations/capacity/health. No prompt bodies,
//! tokens, or raw session identifiers are exposed (leak invariants).

use std::sync::Arc;

use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;

use crate::api::AppState;
use crate::monitor::NodeHealth;

fn health_code(h: NodeHealth) -> u8 {
    match h {
        NodeHealth::Unknown => 0,
        NodeHealth::Healthy => 1,
        NodeHealth::Unavailable => 2,
        NodeHealth::Disabled => 3,
    }
}

/// `GET /metrics` — Prometheus exposition format (text/plain; version=0.0.4).
pub async fn prometheus(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = state.scheduler.snapshot().await;
    let mut out = String::new();

    out.push_str("# HELP llm_gateway_requests_active Requests currently assigned to backends.\n");
    out.push_str("# TYPE llm_gateway_requests_active gauge\n");
    out.push_str(&format!("llm_gateway_requests_active {}\n", snap.active));

    out.push_str("# HELP llm_gateway_queue_depth Requests waiting in the global queue.\n");
    out.push_str("# TYPE llm_gateway_queue_depth gauge\n");
    out.push_str(&format!("llm_gateway_queue_depth {}\n", snap.queued));

    out.push_str("# HELP llm_gateway_uptime_seconds Gateway uptime.\n");
    out.push_str("# TYPE llm_gateway_uptime_seconds gauge\n");
    out.push_str(&format!(
        "llm_gateway_uptime_seconds {}\n",
        state.started_at.elapsed().as_secs_f64()
    ));

    out.push_str(
        "# HELP llm_gateway_backend_active Per-backend in-flight reservations.\n\
         # TYPE llm_gateway_backend_active gauge\n",
    );
    out.push_str(
        "# HELP llm_gateway_backend_capacity Per-backend max_parallel.\n\
         # TYPE llm_gateway_backend_capacity gauge\n",
    );
    out.push_str(
        "# HELP llm_gateway_backend_quality_rank User-configured quality rank (lower = better).\n\
         # TYPE llm_gateway_backend_quality_rank gauge\n",
    );
    out.push_str(
        "# HELP llm_gateway_backend_health 0=unknown 1=healthy 2=unavailable 3=disabled.\n\
         # TYPE llm_gateway_backend_health gauge\n",
    );
    for b in &snap.backends {
        out.push_str(&format!(
            "llm_gateway_backend_active{{backend=\"{}\"}} {}\n",
            b.backend_id, b.active
        ));
        out.push_str(&format!(
            "llm_gateway_backend_capacity{{backend=\"{}\"}} {}\n",
            b.backend_id, b.max_parallel
        ));
        out.push_str(&format!(
            "llm_gateway_backend_quality_rank{{backend=\"{}\"}} {}\n",
            b.backend_id, b.quality_rank
        ));
        out.push_str(&format!(
            "llm_gateway_backend_health{{backend=\"{}\"}} {}\n",
            b.backend_id,
            health_code(b.health)
        ));
    }

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
}
