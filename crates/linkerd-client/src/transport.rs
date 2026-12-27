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
