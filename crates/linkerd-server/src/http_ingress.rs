//! HTTP ingress：所有 HTTP proxy 共享一个端口，按 Host 头路由

use tracing::{error, info, warn};

use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_proxy_http::HttpRouteTableV2;

use crate::registry::Shared;

/// 确保 ingress listener 正在运行（挂了会重启）
pub fn ensure_started(
    shared: &Shared,
    routes: HttpRouteTableV2,
    dashboard: Option<DashboardState>,
    bind_addr: &str,
    port: u16,
) -> LinkerResult<()> {
    let mut state = shared.lock().expect("shared state poisoned");
    if state.http_ingress.as_ref().is_some_and(|h| !h.is_finished()) {
        return Ok(());
    }
    state.http_ingress = None;

    let addr = format!("{bind_addr}:{port}");
    // 先探活：端口被占用时让注册失败回执给客户端，而不是只打日志假成功
    std::net::TcpListener::bind(&addr)
        .map_err(|e| LinkerError::Proxy(format!("HTTP ingress bind {addr} failed: {e}")))?;

    info!("starting HTTP ingress on {addr}");
    let handle = tokio::spawn(async move {
        match linkerd_proxy_http::start_http_ingress(&addr, routes, dashboard).await {
            Ok(()) => warn!("HTTP ingress loop exited unexpectedly"),
            Err(e) => error!("HTTP ingress error: {e} — ingress is down"),
        }
    });
    state.http_ingress = Some(handle);
    Ok(())
}
