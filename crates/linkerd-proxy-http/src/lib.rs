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

use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio::sync::mpsc;
use tracing::{info, warn};

use linkerd_core::LinkerResult;
use linkerd_proxy_tcp::relay;
use linkerd_yamux::YamuxStream;

// ============================================================================
// 路由表
// ============================================================================

pub type OpenSender =
    mpsc::Sender<tokio::sync::oneshot::Sender<Result<YamuxStream, yamux::ConnectionError>>>;

#[derive(Clone)]
pub struct RouteEntry {
    pub session_id: u32,
    pub proxy_name: String,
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

    pub async fn add(&self, host: &str, entry: RouteEntry) {
        let session_id = entry.session_id;
        let proxy_name = entry.proxy_name.clone();
        let mut w = self.inner.write().await;
        w.insert(host.to_ascii_lowercase(), entry);
        info!(host, session_id, proxy_name, "http route registered");
    }

    pub async fn remove(&self, host: &str) {
        let mut w = self.inner.write().await;
        if w.remove(&host.to_ascii_lowercase()).is_some() {
            info!(host, "http route removed");
        }
    }

    pub async fn lookup(&self, host: &str) -> Option<RouteEntry> {
        let r = self.inner.read().await;
        let h = host.to_ascii_lowercase();
        r.get(&h).cloned().or_else(|| h.split_once(':').and_then(|(h, _)| r.get(h).cloned()))
    }

    pub async fn len(&self) -> usize {
        self.inner.read().await.len()
    }
}

// ============================================================================
// HTTP ingress listener (纯 TCP relay + Host 路由)
// ============================================================================

/// 启动 HTTP ingress listener
pub async fn start_http_ingress(bind_addr: &str, routes: HttpRouteTableV2) -> LinkerResult<()> {
    let listener = TcpListener::bind(bind_addr).await?;
    let addr = listener.local_addr()?;
    info!("HTTP ingress listening on {addr}");

    loop {
        let (ext_stream, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                warn!("ingress accept error: {e}");
                continue;
            }
        };

        let routes = routes.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_http_connection(ext_stream, peer, routes).await {
                warn!("http ingress handler error: {e}");
            }
        });
    }
}

async fn handle_http_connection(
    mut ext_stream: tokio::net::TcpStream,
    peer: SocketAddr,
    routes: HttpRouteTableV2,
) -> LinkerResult<()> {
    // peek 读 Host header
    let mut peek_buf = vec![0u8; 8192];
    let n = tokio::time::timeout(Duration::from_secs(10), ext_stream.peek(&mut peek_buf))
        .await
        .map_err(|_| linkerd_core::LinkerError::Connection("ingress peek timeout".into()))??;

    let host = extract_host_header(&peek_buf[..n]).unwrap_or_else(|| peer.ip().to_string());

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
    let (req_tx, req_rx) = tokio::sync::oneshot::channel();
    entry
        .open_tx
        .send(req_tx)
        .await
        .map_err(|_| linkerd_core::LinkerError::Yamux("yamux driver gone".into()))?;
    let yamux_stream = req_rx
        .await
        .map_err(|_| linkerd_core::LinkerError::Yamux("driver dropped".into()))?
        .map_err(|e: yamux::ConnectionError| linkerd_core::LinkerError::Yamux(e.to_string()))
        .unwrap();

    info!(peer = %peer, host, proxy = %entry.proxy_name, "http ingress routing");

    let _ = relay(yamux_stream, ext_stream).await?;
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
