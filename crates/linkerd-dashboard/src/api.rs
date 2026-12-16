//! Dashboard API handlers
//!
//! 从 `DashboardState` 读全局状态，返回 JSON。

use axum::{
    Router,
    response::{IntoResponse, Json, Response},
    routing::get,
};
use linkerd_core::DashboardState;
use serde::Serialize;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub dashboard: DashboardState,
}

// ---- Response types ----

#[derive(Debug, Serialize)]
pub struct StatusResponse {
    pub version: &'static str,
    pub clients_connected: u32,
    pub proxies_total: u32,
    pub total_bytes_in: u64,
    pub total_bytes_out: u64,
    pub handshake_errors: u64,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
}

// ---- Handlers ----

pub async fn status(axum::extract::State(state): axum::extract::State<Arc<AppState>>) -> Response {
    let d = &state.dashboard;
    let proxies = d.snapshot_proxies().await;
    Json(StatusResponse {
        version: env!("CARGO_PKG_VERSION"),
        clients_connected: d.active_connections.load(std::sync::atomic::Ordering::Relaxed),
        proxies_total: proxies.len() as u32,
        total_bytes_in: d.total_bytes_in.load(std::sync::atomic::Ordering::Relaxed),
        total_bytes_out: d.total_bytes_out.load(std::sync::atomic::Ordering::Relaxed),
        handshake_errors: d.handshake_errors.load(std::sync::atomic::Ordering::Relaxed),
    })
    .into_response()
}

pub async fn clients(axum::extract::State(state): axum::extract::State<Arc<AppState>>) -> Response {
    let clients = state.dashboard.snapshot_clients().await;
    Json(clients).into_response()
}

pub async fn proxies(axum::extract::State(state): axum::extract::State<Arc<AppState>>) -> Response {
    let proxies = state.dashboard.snapshot_proxies().await;
    Json(proxies).into_response()
}

pub async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

// ---- Router builder ----

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/status", get(status))
        .route("/api/clients", get(clients))
        .route("/api/proxies", get(proxies))
        .route("/api/health", get(health))
        .with_state(state)
}
