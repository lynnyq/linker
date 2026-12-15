//! linkerd-dashboard — Dashboard Web UI
//!
//! 提供服务端状态查询 API 和可选的 Web 前端。
//! 作为 linkerd-server 的可选 feature 集成。

use axum::{Router, routing::get};
use tracing::info;

pub mod api;

pub fn router() -> Router {
    Router::new().route("/api/status", get(api::status)).route("/api/health", get(api::health))
}

/// 启动 Dashboard HTTP 服务
pub async fn serve(addr: &str, port: u16) -> anyhow::Result<()> {
    let bind = format!("{addr}:{port}");
    let listener = tokio::net::TcpListener::bind(&bind).await?;
    info!(bind = %bind, "dashboard listening");
    axum::serve(listener, router()).await?;
    Ok(())
}
