//! linkerd-proxy-http — HTTP/HTTPS 代理实现
//!
//! Server 端: 所有 HTTP proxy 共享一个 ingress port (默认 8080)，
//! 根据 Host header 路由到对应 client 的本地服务。
//!
//! 工作方式 (本质是 TCP relay + Host 路由):
//!   外部 HTTP 请求 → server ingress (纯 TCP, peek Host header)
//!     → 查 HttpRouteTableV2 → 找到持有该 proxy 的 client
//!     → 开 yamux outbound → relay yamux ↔ 外部 HTTP stream
//!
//! HTTP 协议由 client 端的本地 http server 处理，linkerd 只做字节转发。

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio::sync::mpsc;
use tracing::{info, warn};

use linkerd_core::{DashboardState, LinkerResult};
use linkerd_proxy_tcp::relay_with_stats;
use linkerd_yamux::YamuxStream;

// ============================================================================
// 路由表
// ============================================================================

pub type OpenSender =
    mpsc::Sender<tokio::sync::oneshot::Sender<Result<YamuxStream, yamux::ConnectionError>>>;

#[derive(Clone)]
pub struct RouteEntry {
    pub session_id: u32,
    pub client_id: String,
    pub proxy_name: String,
    /// 流量统计键（`session:proxy`）
    pub stats_key: String,
    pub open_tx: OpenSender,
}

/// 路由表: Host (小写) → RouteEntry
#[derive(Default, Clone)]
pub struct HttpRouteTableV2 {
    inner: Arc<RwLock<HashMap<String, RouteEntry>>>,
}

impl HttpRouteTableV2 {
    pub fn new() -> Self {
        Self::default()
    }

    /// 注册 host 路由。
    ///
    /// 同一个 host 只允许一个 client 占用：被别的 client 占着时返回 `Err`，
    /// 而不是静默覆盖（否则后者会悄悄劫持前者的域名流量）。
    pub async fn add(&self, host: &str, entry: RouteEntry) -> Result<(), String> {
        let session_id = entry.session_id;
        let proxy_name = entry.proxy_name.clone();
        let mut w = self.inner.write().await;
        let key = host.to_ascii_lowercase();
        if let Some(existing) = w.get(&key)
            && existing.session_id != session_id
            && existing.client_id != entry.client_id
        {
            return Err(format!(
                "host '{host}' already registered by another client (session {}, proxy '{}')",
                existing.session_id, existing.proxy_name
            ));
        }
        w.insert(key, entry);
        info!(host, session_id, proxy_name, "http route registered");
        Ok(())
    }

    pub async fn remove(&self, host: &str) {
        let mut w = self.inner.write().await;
        if w.remove(&host.to_ascii_lowercase()).is_some() {
            info!(host, "http route removed");
        }
    }

    /// 移除某个 session 注册的所有 host 路由
    pub async fn remove_by_session(&self, session_id: u32) -> usize {
        let mut w = self.inner.write().await;
        let before = w.len();
        w.retain(|_, e| e.session_id != session_id);
        let removed = before - w.len();
        if removed > 0 {
            info!(session_id, removed, "http route removed by session");
        }
        removed
    }

    /// 只移除本会话的某个 proxy 对应的 host 路由（同名 proxy 不会被误删）
    pub async fn remove_by(&self, session_id: u32, proxy_name: &str) -> usize {
        let mut w = self.inner.write().await;
        let before = w.len();
        w.retain(|_, e| !(e.session_id == session_id && e.proxy_name == proxy_name));
        let removed = before - w.len();
        if removed > 0 {
            info!(session_id, proxy_name, removed, "http route removed by (session, proxy)");
        }
        removed
    }

    pub async fn lookup(&self, host: &str) -> Option<RouteEntry> {
        let r = self.inner.read().await;
        let h = host.to_ascii_lowercase();
        r.get(&h).cloned().or_else(|| h.split_once(':').and_then(|(h, _)| r.get(h).cloned()))
    }

    pub async fn len(&self) -> usize {
        self.inner.read().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.inner.read().await.is_empty()
    }
}

// ============================================================================
// HTTP ingress listener (纯 TCP relay + Host 路由)
// ============================================================================

/// 启动 HTTP ingress listener
pub async fn start_http_ingress(
    bind_addr: &str,
    routes: HttpRouteTableV2,
    dashboard: Option<DashboardState>,
) -> LinkerResult<()> {
    let listener = TcpListener::bind(bind_addr).await?;
    let addr = listener.local_addr()?;
    info!("HTTP ingress listening on {addr} (limit=4096)");

    let conn_limit = Arc::new(tokio::sync::Semaphore::new(4096));

    loop {
        let (ext_stream, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                warn!("ingress accept error: {e}");
                // 持续性错误（如 fd 耗尽）时避免忙等打满 CPU
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        // 禁用 Nagle：HTTP ingress relay 场景
        let _ = ext_stream.set_nodelay(true);

        let permit = match conn_limit.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                warn!(peer = %peer, "HTTP ingress connection limit reached, dropping");
                continue;
            }
        };

        let routes = routes.clone();
        let dashboard = dashboard.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) = handle_http_connection(ext_stream, peer, routes, dashboard).await {
                warn!("http ingress handler error: {e}");
            }
        });
    }
}

async fn handle_http_connection(
    mut ext_stream: tokio::net::TcpStream,
    peer: SocketAddr,
    routes: HttpRouteTableV2,
    dashboard: Option<DashboardState>,
) -> LinkerResult<()> {
    // 循环 peek 读 Host header，兼容请求头分片或超过 8KB 的情况
    let mut peek_buf = vec![0u8; 32768];
    let host = match tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let n = ext_stream.peek(&mut peek_buf).await?;
            if n == 0 {
                return Ok::<Option<String>, std::io::Error>(None);
            }
            if peek_buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
                return Ok(extract_host_header(&peek_buf[..n]));
            }
            if n >= peek_buf.len() {
                // 头部超过 32KB 仍未结束，按无 Host 处理
                return Ok(None);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    {
        Ok(Ok(Some(host))) => host,
        Ok(Ok(None)) => peer.ip().to_string(),
        Ok(Err(e)) => return Err(e.into()),
        Err(_) => {
            let _ = ext_stream
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            return Ok(());
        }
    };

    let entry = match routes.lookup(&host).await {
        Some(e) => e,
        None => {
            warn!(peer = %peer, host, "no route for host, sending 404");
            let _ = ext_stream
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            return Ok(());
        }
    };

    // 开 yamux outbound 给对应 session
    let yamux_stream = tokio::time::timeout(Duration::from_secs(10), async {
        let (req_tx, req_rx) = tokio::sync::oneshot::channel();
        entry
            .open_tx
            .send(req_tx)
            .await
            .map_err(|_| linkerd_core::LinkerError::Yamux("yamux driver gone".into()))?;
        req_rx
            .await
            .map_err(|_| linkerd_core::LinkerError::Yamux("driver dropped".into()))?
            .map_err(|e: yamux::ConnectionError| linkerd_core::LinkerError::Yamux(e.to_string()))
    })
    .await
    .map_err(|_| linkerd_core::LinkerError::Yamux("open stream timeout".into()))??;

    info!(peer = %peer, host, proxy = %entry.proxy_name, "http ingress routing");

    // 先告诉 client 这条流要转到哪个 proxy，之后才是裸 HTTP 字节
    let mut framed = linkerd_protocol::framed::FramedStream::new(yamux_stream);
    framed
        .send(&linkerd_protocol::Message {
            session_id: entry.session_id,
            payload: Some(linkerd_protocol::message::Payload::TcpReq(
                linkerd_protocol::TcpProxyRequest {
                    connection_id: 0,
                    target_proxy_name: entry.proxy_name.clone(),
                    source_addr: peer.to_string(),
                },
            )),
        })
        .await?;

    // yamux = 客户端侧，ext_stream = 外部 HTTP 用户 → 外部→隧道计为入站
    let _ = relay_with_stats(framed.into_inner(), ext_stream, dashboard, &entry.stats_key, false)
        .await?;
    Ok(())
}

fn extract_host_header(http_bytes: &[u8]) -> Option<String> {
    let s = std::str::from_utf8(http_bytes).ok()?;
    for line in s.split("\r\n") {
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("host:") {
            return Some(rest.trim().to_string());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(session_id: u32, client_id: &str, proxy_name: &str) -> RouteEntry {
        let (open_tx, _) = mpsc::channel(1);
        RouteEntry {
            session_id,
            client_id: client_id.into(),
            proxy_name: proxy_name.into(),
            stats_key: format!("{session_id}:{proxy_name}"),
            open_tx,
        }
    }

    #[tokio::test]
    async fn http_domain_conflict_between_clients() {
        let table = HttpRouteTableV2::new();
        table.add("example.com", entry(1, "client-a", "web")).await.unwrap();
        let err = table.add("example.com", entry(2, "client-b", "web")).await.unwrap_err();
        assert!(err.contains("already registered"));
    }

    #[tokio::test]
    async fn same_client_can_take_over_domain() {
        let table = HttpRouteTableV2::new();
        table.add("example.com", entry(1, "client-a", "web")).await.unwrap();
        table.add("example.com", entry(2, "client-a", "web")).await.unwrap();
    }
}
