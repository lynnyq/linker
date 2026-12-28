//! 隧道底层建链：TCP / UDP 可靠流（+ UDP 失败回退 TCP）

use std::time::Duration;

use tokio::net::TcpStream;
use tokio::time::timeout;
use tracing::{info, warn};

use linkerd_config::client::ClientConfig;
use linkerd_config::transport::TransportMode;
use linkerd_core::{LinkerError, LinkerResult};
use linkerd_transport_udp::UdpTransportConfig;
use linkerd_yamux::YamuxClientConnection;

/// 建链 + TLS 握手的超时
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// UDP 端口自动发现整体超时
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);

/// 实际使用的传输方式
pub struct Connected {
    pub yamux: YamuxClientConnection,
    pub mode: TransportMode,
    /// 是否由 UDP 回退到 TCP
    pub fell_back: bool,
}

/// 按配置建链；UDP 失败且允许回退时自动改走 TCP
pub async fn connect(config: &ClientConfig) -> LinkerResult<Connected> {
    match config.common.transport {
        TransportMode::Tcp => {
            let yamux = connect_tcp(config).await?;
            Ok(Connected { yamux, mode: TransportMode::Tcp, fell_back: false })
        }
        TransportMode::Udp => match connect_udp(config).await {
            Ok(yamux) => {
                info!("using udp transport");
                Ok(Connected { yamux, mode: TransportMode::Udp, fell_back: false })
            }
            Err(e) if config.transport.udp.fallback_to_tcp => {
                warn!(error = %e, "udp transport failed, falling back to tcp");
                metrics::counter!("linkerd_transport_fallback_total").increment(1);
                let yamux = connect_tcp(config).await?;
                Ok(Connected { yamux, mode: TransportMode::Tcp, fell_back: true })
            }
            Err(e) => Err(e),
        },
    }
}

pub async fn connect_tcp(config: &ClientConfig) -> LinkerResult<YamuxClientConnection> {
    let addr = format!("{}:{}", config.common.server_addr, config.common.server_port);
    info!(transport = "tcp", "connecting to {addr}");

    let tcp = timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr))
        .await
        .map_err(|_| LinkerError::Connection("connect timeout".into()))??;
    let _ = tcp.set_nodelay(true);

    if config.common.tls_enable {
        let connector = linkerd_core::tls::build_connector(
            config.common.ca_file.as_deref(),
            config.common.insecure,
            config.common.cert_file.as_deref(),
            config.common.key_file.as_deref(),
        )?;
        let tls_stream = timeout(
            HANDSHAKE_TIMEOUT,
            linkerd_core::tls::connect_stream(&connector, &config.common.server_addr, tcp),
        )
        .await
        .map_err(|_| LinkerError::Connection("TLS handshake timeout".into()))??;
        info!("TLS handshake ok");
        Ok(YamuxClientConnection::new(tls_stream))
    } else {
        Ok(YamuxClientConnection::new(tcp))
    }
}

/// UDP 端口自动发现的结果
///
/// 端口与「是否支持 UDP」是两件事：旧服务端在 `transport = "udp"` 时只广播裸
/// `transport:udp`（没有端口），要退回 `udp_port` / `server_port`，不能当成"不支持 UDP"。
#[derive(Debug, Clone, Default)]
pub struct UdpDiscovery {
    pub capabilities: Vec<String>,
}

impl UdpDiscovery {
    /// 服务端广播的 UDP 端口（`transport:udp:<port>`）
    pub fn port(&self) -> Option<u16> {
        crate::parse_udp_endpoint(&self.capabilities)
    }

    /// 服务端是否声明支持 UDP（带端口形式或裸值都算）
    pub fn udp_supported(&self) -> bool {
        self.port().is_some() || self.capabilities.iter().any(|c| c == "transport:udp")
    }

    /// 能力清单里是否出现任何 `transport:*`（用于区分"旧服务端"与"新服务端明确不支持"）
    pub fn declares_transport_caps(&self) -> bool {
        self.capabilities.iter().any(|c| c.starts_with("transport:"))
    }

    /// 新服务端明确声明了承载层能力、但不含 UDP
    pub fn udp_explicitly_absent(&self) -> bool {
        self.declares_transport_caps() && !self.udp_supported()
    }
}

/// 通过一次 TCP 探测获取服务端 UDP 能力与端口
///
/// 纯 UDP 客户端必须先知道服务端 UDP 端口，因此用 TCP 建一条临时会话：
/// 建链 → 握手 → 取能力清单 → 显式 `close`（刷出 GoAway，服务端立刻回收这条 0 代理会话，
/// 否则要等 `session_idle_timeout_secs` 才清理）。
pub async fn discover_udp_endpoint(config: &ClientConfig) -> LinkerResult<UdpDiscovery> {
    timeout(DISCOVERY_TIMEOUT, async {
        let mut yamux = connect_tcp(config).await?;
        let hs = crate::session::handshake(&mut yamux, config).await?;
        let discovery = UdpDiscovery { capabilities: hs.capabilities.clone() };
        yamux.close().await;
        Ok::<UdpDiscovery, LinkerError>(discovery)
    })
    .await
    .map_err(|_| LinkerError::Connection("udp endpoint discovery timeout".into()))?
}

pub async fn connect_udp(config: &ClientConfig) -> LinkerResult<YamuxClientConnection> {
    let addr = format!("{}:{}", config.common.server_addr, config.common.effective_udp_port());
    let peer: std::net::SocketAddr = addr
        .parse()
        .map_err(|e| LinkerError::Config(format!("invalid server addr '{addr}': {e}")))?;
    let udp_cfg = UdpTransportConfig::from(&config.transport.udp);
    info!(transport = "udp", peer = %peer, "connecting via udp");

    let stream = linkerd_transport_udp::connect(peer, udp_cfg).await?;

    if config.common.tls_enable {
        let connector = linkerd_core::tls::build_connector(
            config.common.ca_file.as_deref(),
            config.common.insecure,
            config.common.cert_file.as_deref(),
            config.common.key_file.as_deref(),
        )?;
        let tls_stream = timeout(
            HANDSHAKE_TIMEOUT,
            linkerd_core::tls::connect_stream_with(&connector, &config.common.server_addr, stream),
        )
        .await
        .map_err(|_| LinkerError::Connection("TLS handshake timeout".into()))??;
        info!("TLS handshake ok (udp)");
        Ok(YamuxClientConnection::new(tls_stream))
    } else {
        Ok(YamuxClientConnection::new(stream))
    }
}

#[cfg(test)]
mod tests {
    use super::UdpDiscovery;

    fn discovery(caps: &[&str]) -> UdpDiscovery {
        UdpDiscovery { capabilities: caps.iter().map(|c| c.to_string()).collect() }
    }

    #[test]
    fn new_server_advertises_port() {
        let d = discovery(&["transport:tcp", "transport:udp", "transport:udp:7001"]);
        assert_eq!(d.port(), Some(7001));
        assert!(d.udp_supported());
        assert!(!d.udp_explicitly_absent());
    }

    #[test]
    fn legacy_udp_server_is_supported_without_port() {
        // 旧服务端在 transport = "udp" 时只广播裸值，不能判成"不支持 UDP"
        let d = discovery(&["transport:tcp", "transport:udp"]);
        assert_eq!(d.port(), None);
        assert!(d.udp_supported(), "裸 transport:udp 代表支持 UDP");
        assert!(!d.udp_explicitly_absent(), "旧服务端应退回 server_port 而不是判失败");
    }

    #[test]
    fn udp_disabled_on_new_server_is_explicitly_absent() {
        let d = discovery(&["transport:tcp", "tcp", "udp"]);
        assert_eq!(d.port(), None);
        assert!(!d.udp_supported());
        assert!(d.udp_explicitly_absent(), "声明了承载层但不含 udp → 明确不支持");
    }

    #[test]
    fn ancient_server_without_transport_caps_is_not_blocked() {
        // 完全没有 transport:* 的极旧服务端：不拦截，按旧行为连 server_port
        let d = discovery(&["tcp", "udp", "http"]);
        assert!(!d.udp_supported());
        assert!(!d.udp_explicitly_absent());
        assert!(!d.declares_transport_caps());
    }
}
