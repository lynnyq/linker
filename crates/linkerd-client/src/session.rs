//! 会话层：握手 + 心跳 + inbound 数据流分发

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use linkerd_config::client::ClientConfig;
use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{HandshakeRequest, HandshakeResponse, Heartbeat, Message};
use linkerd_yamux::{YamuxClientConnection, YamuxStream};

use crate::ProxyRegistry;
use crate::proxy;

pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// 心跳间隔
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// 心跳超时：超过这个时间没收到 ack 就判定隧道不可用
pub const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(90);

/// 握手结果
pub struct Handshake {
    pub session_id: u32,
    pub capabilities: Vec<String>,
    pub control: FramedStream<YamuxStream>,
}

pub async fn handshake(
    yamux: &mut YamuxClientConnection,
    config: &ClientConfig,
) -> LinkerResult<Handshake> {
    handshake_with_timeout(yamux, config, HANDSHAKE_TIMEOUT).await
}

pub async fn handshake_with_timeout(
    yamux: &mut YamuxClientConnection,
    config: &ClientConfig,
    wait: Duration,
) -> LinkerResult<Handshake> {
    timeout(wait, async {
        let control_stream = yamux.open_stream().await?;
        let mut framed = FramedStream::new(control_stream);

        let hs_req = HandshakeRequest {
            version: env!("CARGO_PKG_VERSION").into(),
            token: config.common.token.clone().unwrap_or_default(),
            client_id: config.common.client_id.clone().unwrap_or_default(),
            capabilities: vec![
                "tcp".into(),
                "http".into(),
                "udp".into(),
                "stcp".into(),
                "xtcp".into(),
                "socks".into(),
            ],
        };
        framed.send(&hs_req).await?;

        let resp: HandshakeResponse = framed.recv().await?;
        if !resp.error.is_empty() {
            return Err(LinkerError::Auth(resp.error));
        }
        info!(
            session_id = resp.session_id,
            caps = ?resp.server_capabilities,
            "handshake ok"
        );
        Ok(Handshake {
            session_id: resp.session_id,
            capabilities: resp.server_capabilities,
            control: framed,
        })
    })
    .await
    .map_err(|_| {
        LinkerError::Connection(format!("handshake timeout after {}ms", wait.as_millis()))
    })?
}

/// 主循环参数
pub struct MainLoopArgs {
    pub yamux: YamuxClientConnection,
    pub control: FramedStream<YamuxStream>,
    pub session_id: u32,
    pub registry: Arc<ProxyRegistry>,
    pub stats: Option<DashboardState>,
    pub cancel: Option<CancellationToken>,
    /// P2P 数据面使用的 UDP 传输参数
    pub udp_cfg: linkerd_transport_udp::UdpTransportConfig,
}

/// 主循环：心跳（严格只认 HeartbeatAck）+ accept server 开的数据流
pub async fn run_main_loop(mut args: MainLoopArgs) -> LinkerResult<()> {
    let mut ticker = tokio::time::interval(HEARTBEAT_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // 第一次 tick 立即触发，跳过一次
    ticker.tick().await;
    let mut pending_since: Option<Instant> = None;

    loop {
        tokio::select! {
            _ = wait_cancelled(args.cancel.as_ref()) => {
                info!("main loop cancelled, closing session");
                return Ok(());
            }

            _ = ticker.tick() => {
                if let Some(since) = pending_since {
                    if since.elapsed() > HEARTBEAT_TIMEOUT {
                        warn!("heartbeat ack timeout, closing session");
                        return Err(LinkerError::Connection("heartbeat ack timeout".into()));
                    }
                }
                let hb = Message {
                    session_id: args.session_id,
                    payload: Some(Payload::Heartbeat(Heartbeat {
                        timestamp: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0),
                    })),
                };
                match timeout(HEARTBEAT_TIMEOUT, args.control.send(&hb)).await {
                    Ok(Ok(())) => pending_since = Some(Instant::now()),
                    Ok(Err(e)) => {
                        warn!("heartbeat send failed: {e}");
                        return Err(e);
                    }
                    Err(_) => {
                        warn!("heartbeat send timeout");
                        return Err(LinkerError::Connection("heartbeat send timeout".into()));
                    }
                }
            }

            msg = args.control.recv::<Message>() => {
                match msg {
                    Ok(Message { payload: Some(Payload::HeartbeatAck(_)), .. }) => {
                        pending_since = None;
                    }
                    Ok(other) => {
                        // 只把 HeartbeatAck 当心跳响应，其它消息不能冒充 ack
                        debug!(kind = ?other.payload, "unexpected control message in main loop");
                    }
                    Err(e) => {
                        warn!("control stream closed: {e}");
                        return Err(e);
                    }
                }
            }

            stream = args.yamux.accept_stream() => {
                match stream {
                    Ok(stream) => {
                        let registry = Arc::clone(&args.registry);
                        let stats = args.stats.clone();
                        let udp_cfg = args.udp_cfg.clone();
                        tokio::spawn(async move {
                            if let Err(e) =
                                proxy::handle_inbound(stream, registry, stats, udp_cfg).await
                            {
                                debug!(error = %e, "inbound proxy handler error");
                            }
                        });
                    }
                    Err(e) => {
                        warn!("yamux accept_stream closed: {e}");
                        return Err(e);
                    }
                }
            }
        }
    }
}

async fn wait_cancelled(cancel: Option<&CancellationToken>) {
    match cancel {
        Some(token) => token.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}
