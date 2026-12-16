//! linkerd-dashboard — Dashboard Web API
//!
//! 提供服务端状态查询 API，作为 linkerd-server 的可选 feature 集成。
//!
//! # API 端点
//! - GET /api/status — 全局状态
//! - GET /api/clients — 在线客户端列表
//! - GET /api/proxies — 所有代理及统计
//! - GET /api/health — 健康检查
//!
//! # 认证
//! 可选 HTTP Basic Auth，配置 user + password 后启用。

pub mod api;

use api::{AppState, build_router};
use linkerd_core::DashboardState;
use std::sync::Arc;

use tracing::info;

/// 启动 Dashboard HTTP 服务
pub async fn serve(
    addr: &str,
    port: u16,
    state: DashboardState,
    user: Option<String>,
    password: Option<String>,
) -> anyhow::Result<()> {
    let bind = format!("{addr}:{port}");
    let listener = tokio::net::TcpListener::bind(&bind).await?;
    info!(
        bind = %bind,
        auth = user.is_some(),
        "dashboard listening"
    );

    let app_state = Arc::new(AppState { dashboard: state, user, password });
    let app = build_router(app_state);

    axum::serve(listener, app).await?;
    Ok(())
}
