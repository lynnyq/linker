//! Dashboard API handlers + HTTP Basic Auth 中间件
//!
//! 从 `DashboardState` 读全局状态，返回 JSON。

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, Request, StatusCode, header},
    middleware,
    response::{Html, IntoResponse, Json, Response},
    routing::get,
};
use linkerd_core::DashboardState;
use serde::Serialize;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub dashboard: DashboardState,
    pub user: Option<String>,
    pub password: Option<String>,
}

// ---- Basic Auth middleware ----

async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    req: Request<axum::body::Body>,
    next: middleware::Next,
) -> Response {
    // 没有配置 user/password → 跳过
    let (Some(ref expected_user), Some(ref expected_pass)) =
        (state.user.as_ref(), state.password.as_ref())
    else {
        return next.run(req).await;
    };

    let auth_header = match headers.get(header::AUTHORIZATION) {
        Some(v) => v,
        None => return unauthorized(),
    };

    let auth_str = match auth_header.to_str() {
        Ok(s) => s,
        Err(_) => return unauthorized(),
    };

    let decoded = match auth_str.strip_prefix("Basic ") {
        Some(b64) => {
            use base64::Engine;
            match base64::engine::general_purpose::STANDARD.decode(b64.as_bytes()) {
                Ok(d) => d,
                Err(_) => return unauthorized(),
            }
        }
        _ => return unauthorized(),
    };

    let creds = match String::from_utf8(decoded) {
        Ok(s) => s,
        Err(_) => return unauthorized(),
    };

    let mut parts = creds.splitn(2, ':');
    let u = parts.next().unwrap_or("");
    let p = parts.next().unwrap_or("");

    if u == *expected_user && p == *expected_pass { next.run(req).await } else { unauthorized() }
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, r#"Basic realm="Linker Dashboard""#)],
        "Unauthorized",
    )
        .into_response()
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

pub async fn status(State(state): State<Arc<AppState>>) -> Response {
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

pub async fn clients(State(state): State<Arc<AppState>>) -> Response {
    let clients = state.dashboard.snapshot_clients().await;
    Json(clients).into_response()
}

pub async fn proxies(State(state): State<Arc<AppState>>) -> Response {
    let proxies = state.dashboard.snapshot_proxies().await;
    Json(proxies).into_response()
}

pub async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

// ---- Frontend (嵌入式 HTML) ----

const INDEX_HTML: &str = include_str!("../frontend/index.html");

pub async fn serve_index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

// ---- Router builder ----

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(serve_index))
        .route("/api/status", get(status))
        .route("/api/clients", get(clients))
        .route("/api/proxies", get(proxies))
        .route("/api/health", get(health))
        .route_layer(middleware::from_fn_with_state(state.clone(), auth_middleware))
        .with_state(state)
}
