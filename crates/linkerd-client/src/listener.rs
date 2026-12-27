//! 本地监听器：SOCKS / STCP visitor / XTCP visitor
//!
//! listener 在进程内只 bind 一次，重连只刷新 `SharedOpenSender` 槽位。

use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use linkerd_config::client::{ClientConfig, ProxyItem, ProxyRole};
use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{Message, StcpProxyRequest, XtcpBindRequest, XtcpP2pResponse};
use linkerd_proxy_socks::{SessionHandle, SharedOpenSender, SocksConfig};
use linkerd_proxy_tcp::relay_with_stats;
use linkerd_transport_udp::UdpTransportConfig;

/// 访问方等应答的超时
const VISITOR_ACK_TIMEOUT: Duration = Duration::from_secs(15);
/// visitor 单次连接的 P2P 协商总超时
const VISITOR_P2P_TIMEOUT: Duration = Duration::from_secs(45);

/// 启动 SOCKS listener（每个 socks proxy 一个）
pub fn start_socks_listeners(
    config: &ClientConfig,
    slots: Arc<std::collections::HashMap<String, SharedOpenSender>>,
    stats: Option<DashboardState>,
    cancel: Option<CancellationToken>,
) {
    for proxy in &config.proxies {
        if proxy.proxy_type != "socks" {
            continue;
        }
        let Some(slot) = slots.get(&proxy.name).cloned() else { continue };
        let bind_addr = format!("{}:{}", proxy.local_ip, proxy.local_port);
        let socks_cfg = SocksConfig {
            bind_addr: bind_addr.clone(),
            username: proxy.username.clone(),
            password: proxy.secret_key.clone(),
        };
        let proxy_name = proxy.name.clone();
        let stats = stats.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            let listener =
                linkerd_proxy_socks::start_socks_proxy(socks_cfg, slot, proxy_name.clone(), stats);
            match cancel {
                Some(token) => {
                    tokio::select! {
                        res = listener => {
                            if let Err(e) = res {
                                warn!(proxy = %proxy_name, error = %e, "SOCKS listener exited");
                            }
                        }
                        _ = token.cancelled() => {
                            info!(proxy = %proxy_name, "SOCKS listener stopped");
                        }
                    }
                }
                None => {
                    if let Err(e) = listener.await {
                        warn!(proxy = %proxy_name, error = %e, "SOCKS listener exited");
                    }
                }
            }
        });
        info!(proxy = %proxy.name, bind = %bind_addr, "SOCKS5 listener starting");
    }
}

/// STCP visitor：本地监听 → yamux 流 → server → owner
pub fn start_stcp_visitor(
    proxy: ProxyItem,
    slot: SharedOpenSender,
    stats: Option<DashboardState>,
    cancel: Option<CancellationToken>,
) {
    if proxy.role != ProxyRole::Visitor {
        return;
    }
    let bind_addr = format!("{}:{}", proxy.local_ip, proxy.local_port);
    let name = proxy.name.clone();
    let secret = proxy.secret_key.clone().unwrap_or_default();
    tokio::spawn(async move {
        let listener = match TcpListener::bind(&bind_addr).await {
            Ok(l) => l,
            Err(e) => {
                warn!(proxy = %name, bind = %bind_addr, error = %e, "STCP visitor bind failed");
                return;
            }
        };
        info!(proxy = %name, bind = %bind_addr, "STCP visitor listening");

        loop {
            let accepted = match &cancel {
                Some(token) => tokio::select! {
                    _ = token.cancelled() => break,
                    v = listener.accept() => v,
                },
                None => listener.accept().await,
            };
            let (client, peer) = match accepted {
                Ok(v) => v,
                Err(e) => {
                    warn!(proxy = %name, error = %e, "STCP visitor accept error");
                    continue;
                }
            };
            let slot = slot.clone();
            let stats = stats.clone();
            let name = name.clone();
            let secret = secret.clone();
            let cancelled = cancel.clone();
            tokio::spawn(async move {
                if cancelled.as_ref().is_some_and(|c| c.is_cancelled()) {
                    return;
                }
                if let Err(e) = serve_stcp(client, &name, &secret, slot, stats).await {
                    warn!(proxy = %name, peer = %peer, error = %e, "STCP visitor connection failed");
                }
            });
        }
    });
}

async fn serve_stcp(
    client: TcpStream,
    proxy_name: &str,
    secret: &str,
    slot: SharedOpenSender,
    stats: Option<DashboardState>,
) -> LinkerResult<()> {
    let handle = slot.lock().expect("session slot poisoned").clone();
    let Some(SessionHandle { open_tx, stats_key }) = handle else {
        return Err(LinkerError::Connection("no active tunnel session".into()));
    };

    let (tx, rx) = tokio::sync::oneshot::channel();
    open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver gone".into()))?;
    let stream = timeout(VISITOR_ACK_TIMEOUT, rx)
        .await
        .map_err(|_| LinkerError::Yamux("open stream timeout".into()))?
        .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
        .map_err(|e| LinkerError::Yamux(e.to_string()))?;

    let mut framed = FramedStream::new(stream);
    framed
        .send(&Message {
            session_id: 0,
            payload: Some(Payload::StcpReq(StcpProxyRequest {
                connection_id: rand_id(),
                target_proxy_name: proxy_name.to_string(),
                secret_key: secret.to_string(),
            })),
        })
        .await?;

    match timeout(VISITOR_ACK_TIMEOUT, framed.recv::<Message>()).await {
        Ok(Ok(Message { payload: Some(Payload::StcpResp(r)), .. })) if r.success => {}
        Ok(Ok(Message { payload: Some(Payload::StcpResp(r)), .. })) => {
            return Err(LinkerError::Proxy(format!("stcp rejected: {}", r.error)));
        }
        Ok(Ok(_)) => return Err(LinkerError::Protocol("unexpected stcp response".into())),
        Ok(Err(e)) => return Err(e),
        Err(_) => return Err(LinkerError::Connection("stcp ack timeout".into())),
    }

    let _ = relay_with_stats(client, framed.into_inner(), stats, &stats_key, true).await?;
    Ok(())
}

/// XTCP visitor：本地监听 → 先试 P2P，失败回退 server relay
pub fn start_xtcp_visitor(
    proxy: ProxyItem,
    slot: SharedOpenSender,
    stats: Option<DashboardState>,
    cancel: Option<CancellationToken>,
    udp_cfg: UdpTransportConfig,
) {
    if proxy.role != ProxyRole::Visitor {
        return;
    }
    let bind_addr = format!("{}:{}", proxy.local_ip, proxy.local_port);
    let name = proxy.name.clone();
    let secret = proxy.secret_key.clone().unwrap_or_default();
    tokio::spawn(async move {
        let listener = match TcpListener::bind(&bind_addr).await {
            Ok(l) => l,
            Err(e) => {
                warn!(proxy = %name, bind = %bind_addr, error = %e, "XTCP visitor bind failed");
                return;
            }
        };
        info!(proxy = %name, bind = %bind_addr, "XTCP visitor listening");

        loop {
            let accepted = match &cancel {
                Some(token) => tokio::select! {
                    _ = token.cancelled() => break,
                    v = listener.accept() => v,
                },
                None => listener.accept().await,
            };
            let (client, peer) = match accepted {
                Ok(v) => v,
                Err(e) => {
                    warn!(proxy = %name, error = %e, "XTCP visitor accept error");
                    continue;
                }
            };
            let slot = slot.clone();
            let stats = stats.clone();
            let name = name.clone();
            let secret = secret.clone();
            let udp_cfg = udp_cfg.clone();
            let cancelled = cancel.clone();
            tokio::spawn(async move {
                if cancelled.as_ref().is_some_and(|c| c.is_cancelled()) {
                    return;
                }
                if let Err(e) = serve_xtcp(client, &name, &secret, slot, stats, udp_cfg).await {
                    warn!(proxy = %name, peer = %peer, error = %e, "XTCP visitor connection failed");
                }
            });
        }
    });
}

async fn serve_xtcp(
    client: TcpStream,
    proxy_name: &str,
    secret: &str,
    slot: SharedOpenSender,
    stats: Option<DashboardState>,
    udp_cfg: UdpTransportConfig,
) -> LinkerResult<()> {
    let handle = slot.lock().expect("session slot poisoned").clone();
    let Some(SessionHandle { open_tx, stats_key }) = handle else {
        return Err(LinkerError::Connection("no active tunnel session".into()));
    };

    let (tx, rx) = tokio::sync::oneshot::channel();
    open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver gone".into()))?;
    let stream = timeout(VISITOR_ACK_TIMEOUT, rx)
        .await
        .map_err(|_| LinkerError::Yamux("open stream timeout".into()))?
        .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
        .map_err(|e| LinkerError::Yamux(e.to_string()))?;

    let mut framed = FramedStream::new(stream);
    framed
        .send(&Message {
            session_id: 0,
            payload: Some(Payload::XtcpBindReq(XtcpBindRequest {
                target_proxy_name: proxy_name.to_string(),
                secret_key: secret.to_string(),
                connection_id: rand_id(),
            })),
        })
        .await?;

    let deadline = std::time::Instant::now() + VISITOR_P2P_TIMEOUT;
    let mut socket: Option<Arc<UdpSocket>> = None;

    while std::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let msg = match timeout(remaining, framed.recv::<Message>()).await {
            Ok(Ok(m)) => m,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(LinkerError::Connection("xtcp visitor timeout".into())),
        };

        match msg.payload {
            Some(Payload::XtcpBindResp(r)) if !r.success => {
                return Err(LinkerError::Proxy(format!("xtcp bind rejected: {}", r.error)));
            }
            Some(Payload::XtcpBindResp(_)) => continue,
            Some(Payload::XtcpP2pReq(req)) => {
                // 第一阶段：bind + STUN
                if req.target_addr.is_empty() {
                    let sock = match socket.clone() {
                        Some(s) => s,
                        None => {
                            let s = Arc::new(UdpSocket::bind("0.0.0.0:0").await?);
                            socket = Some(s.clone());
                            s
                        }
                    };
                    let local = sock.local_addr()?.to_string();
                    let (nat, ext) = match linkerd_proxy_xtcp::stun_on(&sock).await {
                        Ok((n, e)) => (n.as_str().to_string(), e),
                        Err(_) => ("unknown".to_string(), String::new()),
                    };
                    info!(local = %local, nat = %nat, ext = %ext, "xtcp visitor: socket ready");
                    framed
                        .send(&Message {
                            session_id: 0,
                            payload: Some(Payload::XtcpP2pResp(XtcpP2pResponse {
                                success: true,
                                local_addr: local,
                                external_addr: ext,
                                p2p_ready: false,
                            })),
                        })
                        .await?;
                    continue;
                }

                // 第二阶段：打洞 + 建可靠 UDP 流
                let Some(sock) = socket.clone() else {
                    return Err(LinkerError::Protocol("xtcp: punch before stun".into()));
                };
                let Ok(peer) = req.target_addr.parse::<std::net::SocketAddr>() else {
                    warn!(addr = %req.target_addr, "xtcp visitor: invalid punch target");
                    continue;
                };

                let payload = linkerd_proxy_xtcp::punch_payload(&req.token);
                for _ in 0..5 {
                    let _ = sock.send_to(&payload, peer).await;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }

                match timeout(
                    VISITOR_ACK_TIMEOUT,
                    linkerd_transport_udp::connect_on(sock, peer, udp_cfg.clone()),
                )
                .await
                {
                    Ok(Ok(udp_stream)) => {
                        info!(peer = %peer, "xtcp visitor: P2P data path established");
                        let _ = framed
                            .send(&Message {
                                session_id: 0,
                                payload: Some(Payload::XtcpP2pResp(XtcpP2pResponse {
                                    success: true,
                                    local_addr: String::new(),
                                    external_addr: String::new(),
                                    p2p_ready: true,
                                })),
                            })
                            .await;
                        let _ =
                            relay_with_stats(client, udp_stream, stats, &stats_key, true).await?;
                        return Ok(());
                    }
                    Ok(Err(e)) => {
                        warn!(peer = %peer, error = %e, "xtcp visitor: p2p failed, waiting relay");
                        let _ = framed
                            .send(&Message {
                                session_id: 0,
                                payload: Some(Payload::XtcpP2pResp(XtcpP2pResponse {
                                    success: false,
                                    local_addr: String::new(),
                                    external_addr: String::new(),
                                    p2p_ready: false,
                                })),
                            })
                            .await;
                    }
                    Err(_) => {
                        warn!(peer = %peer, "xtcp visitor: p2p handshake timeout, waiting relay");
                    }
                }
            }
            // server 明确告知回退：继续等后面的 StcpResp
            Some(Payload::XtcpP2pResult(r)) => {
                info!(success = r.success, reason = %r.reason, "xtcp visitor: p2p result");
            }
            Some(Payload::StcpResp(r)) if r.success => {
                info!(proxy = %proxy_name, "xtcp visitor: fallback relay established");
                let _ =
                    relay_with_stats(client, framed.into_inner(), stats, &stats_key, true).await?;
                return Ok(());
            }
            Some(Payload::StcpResp(r)) => {
                return Err(LinkerError::Proxy(format!("xtcp relay rejected: {}", r.error)));
            }
            other => {
                warn!(kind = ?other, "xtcp visitor: unexpected message");
            }
        }
    }

    Err(LinkerError::Connection("xtcp visitor negotiation timeout".into()))
}

fn rand_id() -> u64 {
    use rand::Rng;
    let mut rng = rand::rng();
    rng.random_range(1..u64::MAX)
}
