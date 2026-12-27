//! linkerd-server — accept loop + client session + proxy registry + listener tasks
//!
//! 支持的代理模式:
//!   - TCP: 每个 proxy 独立端口，外部用户直接连
//!   - HTTP: 共享 ingress 端口 + Host header 路由
//!   - UDP: 独立 UDP socket + 会话表
//!   - STCP: secret_key 匹配，不暴露端口，owner/visitor 双端
//!   - XTCP: 先 UDP 打洞（P2P），失败回退 STCP relay
//!   - SOCKS: client 本地监听，server 负责出站（受出站策略约束）

pub mod http_ingress;
pub mod proxy;
pub mod registry;
pub mod session;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Notify;
use tracing::{info, warn};

use linkerd_config::server::ServerConfig;
use linkerd_config::transport::TransportMode;
use linkerd_core::net::EgressPolicy;
use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_proxy_http::HttpRouteTableV2;
use linkerd_transport_udp::{UdpListener, UdpTransportConfig};
use linkerd_yamux::YamuxServerConnection;

pub use registry::Shared;
pub use session::{SessionOptions, handle_session};

/// 当前在途 session 数：优雅退出时据此等待，避免固定 30s 空等
static ACTIVE_SESSIONS: AtomicUsize = AtomicUsize::new(0);

/// session task 结束时自动递减计数（含提前 return / panic 路径）
struct SessionCountGuard;

impl Drop for SessionCountGuard {
    fn drop(&mut self) {
        ACTIVE_SESSIONS.fetch_sub(1, Ordering::Relaxed);
    }
}

pub struct Server {
    config: ServerConfig,
    http_routes: HttpRouteTableV2,
    dashboard: DashboardState,
    shared: Shared,
    shutdown: Arc<Notify>,
}

impl Server {
    pub fn new(config: ServerConfig) -> Self {
        Server {
            config,
            http_routes: HttpRouteTableV2::new(),
            dashboard: DashboardState::new(),
            shared: registry::new_shared(),
            shutdown: Arc::new(Notify::new()),
        }
    }

    pub fn dashboard_state(&self) -> DashboardState {
        self.dashboard.clone()
    }

    pub fn shutdown_signal(&self) -> Arc<Notify> {
        self.shutdown.clone()
    }

    pub async fn run(&self) -> LinkerResult<()> {
        let bind_addr = &self.config.common.bind_addr;
        let addr = format!("{bind_addr}:{}", self.config.common.bind_port);
        let listener = TcpListener::bind(&addr).await?;
        info!("linkerd-server listening on {addr}");

        let tls_acceptor = if self.config.common.tls_only {
            let cert = self
                .config
                .common
                .cert_file
                .as_deref()
                .ok_or_else(|| LinkerError::Config("tls_only requires cert_file".into()))?;
            let key = self
                .config
                .common
                .key_file
                .as_deref()
                .ok_or_else(|| LinkerError::Config("tls_only requires key_file".into()))?;
            let acceptor = linkerd_core::tls::build_acceptor(
                cert,
                key,
                self.config.common.ca_file.as_deref(),
                self.config.common.mtls_enable,
            )?;
            info!(
                mtls = self.config.common.mtls_enable,
                "TLS acceptor built (mtls_enable={})", self.config.common.mtls_enable
            );
            Some(acceptor)
        } else {
            if self.config.common.mtls_enable {
                warn!("mtls_enable = true 但 tls_only = false：mTLS 不会生效，请同时开启 tls_only");
            }
            None
        };

        let mut opts = SessionOptions::from_config(
            &self.config,
            self.shared.clone(),
            self.http_routes.clone(),
            self.dashboard.clone(),
        )?;
        opts.capabilities = self.capabilities();

        // UDP 传输开关（UDP/TCP 端口空间独立）
        let mut udp_listener = if self.config.common.transport == TransportMode::Udp {
            let udp_port = self.config.common.bind_udp_port.unwrap_or(self.config.common.bind_port);
            let udp_addr = format!("{bind_addr}:{udp_port}")
                .parse()
                .map_err(|e| LinkerError::Config(format!("invalid udp bind addr: {e}")))?;
            let udp_cfg = UdpTransportConfig::from(&self.config.transport.udp);
            let listener = UdpListener::bind(udp_addr, udp_cfg)?;
            info!(bind = %listener.local_addr(), "udp transport listener ready");
            Some(listener)
        } else {
            None
        };

        loop {
            tokio::select! {
                _ = self.shutdown.notified() => {
                    info!("shutdown signal received, stopping accept loop");
                    break;
                }
                udp_accepted = async {
                    match udp_listener.as_mut() {
                        Some(listener) => listener.accept().await,
                        None => std::future::pending().await,
                    }
                } => {
                    let (stream, peer) = match udp_accepted {
                        Ok(v) => v,
                        Err(e) => {
                            warn!("udp accept error: {e}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    info!("new udp session from {peer}");
                    let mut udp_opts = opts.clone();
                    udp_opts.transport = TransportMode::Udp;
                    spawn_session(udp_session_yamux(stream, tls_acceptor.clone(), peer).await, udp_opts);
                }
                accept_res = listener.accept() => {
                    let (stream, peer) = match accept_res {
                        Ok(v) => v,
                        Err(e) => {
                            warn!("accept error: {e}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    info!("new connection from {peer}");
                    let _ = stream.set_nodelay(true);
                    proxy::tcp::enable_keepalive(&stream);

                    let yamux = match tls_acceptor.clone() {
                        Some(acceptor) => match tokio::time::timeout(
                            Duration::from_secs(15),
                            acceptor.accept(stream),
                        )
                        .await
                        {
                            Ok(Ok(tls_stream)) => Some(YamuxServerConnection::new(tls_stream)),
                            Ok(Err(e)) => {
                                warn!("TLS handshake failed from {peer}: {e}");
                                None
                            }
                            Err(_) => {
                                warn!("TLS handshake timed out from {peer}");
                                None
                            }
                        },
                        None => Some(YamuxServerConnection::new(stream)),
                    };
                    if let Some(yamux) = yamux {
                        spawn_session(Some(yamux), opts.clone());
                    }
                }
            }
        }

        info!("waiting for existing sessions to close (30s timeout)...");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while ACTIVE_SESSIONS.load(Ordering::Relaxed) > 0 && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let remaining = ACTIVE_SESSIONS.load(Ordering::Relaxed);
        if remaining > 0 {
            warn!("graceful shutdown timed out, {} session(s) still active", remaining);
        }
        info!("graceful shutdown complete");
        Ok(())
    }

    /// 服务端实际支持的能力（proxy 类型 + transport）
    fn capabilities(&self) -> Vec<String> {
        let mut caps: Vec<String> =
            ["tcp", "udp", "http", "stcp", "xtcp", "socks"].iter().map(|s| s.to_string()).collect();
        caps.push("transport:tcp".into());
        if self.config.common.transport == TransportMode::Udp {
            caps.push("transport:udp".into());
        }
        // 出站策略默认拒绝私网时，明确告知 client 这是受限能力
        if let Ok(policy) = EgressPolicy::new(
            self.config.common.socks_deny_private,
            &self.config.common.socks_allowed_cidrs,
        ) {
            if policy.deny_private {
                caps.push("socks:restricted".into());
            }
        }
        caps
    }
}

fn spawn_session(yamux: Option<YamuxServerConnection>, opts: SessionOptions) {
    let Some(yamux) = yamux else { return };
    ACTIVE_SESSIONS.fetch_add(1, Ordering::Relaxed);
    tokio::spawn(async move {
        let _guard = SessionCountGuard;
        if let Err(e) = handle_session(yamux, opts).await {
            warn!("session error: {e}");
        }
    });
}

/// UDP 会话 → 可选 TLS → yamux（TLS 组合方式与 TCP 路径一致）
async fn udp_session_yamux(
    stream: linkerd_transport_udp::UdpStream,
    tls_acceptor: Option<Arc<linkerd_core::tls::TlsAcceptor>>,
    peer: std::net::SocketAddr,
) -> Option<YamuxServerConnection> {
    match tls_acceptor {
        Some(acceptor) => {
            match tokio::time::timeout(Duration::from_secs(15), acceptor.accept(stream)).await {
                Ok(Ok(tls_stream)) => Some(YamuxServerConnection::new(tls_stream)),
                Ok(Err(e)) => {
                    warn!("TLS handshake failed from {peer} (udp): {e}");
                    None
                }
                Err(_) => {
                    warn!("TLS handshake timed out from {peer} (udp)");
                    None
                }
            }
        }
        None => Some(YamuxServerConnection::new(stream)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_config::server::{Common, DashboardConfig, MetricsConfig, ServerConfig};
    use linkerd_config::transport::TransportSection;

    fn server_with_transport(transport: TransportMode, bind_udp_port: Option<u16>) -> Server {
        Server::new(ServerConfig {
            common: Common {
                bind_addr: "127.0.0.1".into(),
                bind_port: 7000,
                bind_udp_port,
                transport,
                ..Default::default()
            },
            transport: TransportSection::default(),
            dashboard: DashboardConfig::default(),
            metrics: MetricsConfig { enabled: false, addr: "127.0.0.1".into(), port: 7003 },
        })
    }

    #[test]
    fn udp_capability_requires_an_active_udp_listener() {
        let tcp = server_with_transport(TransportMode::Tcp, Some(7001));
        assert!(!tcp.capabilities().contains(&"transport:udp".to_string()));

        let udp = server_with_transport(TransportMode::Udp, None);
        assert!(udp.capabilities().contains(&"transport:udp".to_string()));
    }
}
