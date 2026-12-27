//! 处理 server 打开的数据流：TCP / UDP / STCP(owner) / XTCP(owner P2P)

use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpStream, UdpSocket};
use tokio::time::timeout;
use tracing::{debug, info, warn};

use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{Message, StcpProxyResponse, XtcpP2pResponse};
use linkerd_proxy_tcp::relay_with_stats;
use linkerd_proxy_udp::{DatagramReader, write_datagram};
use linkerd_transport_udp::UdpTransportConfig;
use linkerd_yamux::YamuxStream;

use crate::ProxyRegistry;

/// 连本地后端的超时
const LOCAL_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// P2P 协商各阶段超时
const P2P_STAGE_TIMEOUT: Duration = Duration::from_secs(15);
const P2P_DATA_TIMEOUT: Duration = Duration::from_secs(20);

pub async fn handle_inbound(
    stream: YamuxStream,
    registry: Arc<ProxyRegistry>,
    stats: Option<DashboardState>,
    udp_cfg: UdpTransportConfig,
) -> LinkerResult<()> {
    let mut framed = FramedStream::new(stream);
    let msg: Message = framed.recv().await?;

    match msg.payload {
        Some(Payload::XtcpP2pReq(req)) => {
            handle_xtcp_p2p(framed, req, registry, stats, udp_cfg).await
        }
        Some(Payload::StcpReq(req)) => {
            handle_stcp_owner(framed, &req.target_proxy_name, registry, stats).await
        }
        Some(Payload::TcpReq(req)) => {
            handle_tcp(framed, &req.target_proxy_name, registry, stats).await
        }
        Some(Payload::UdpReq(req)) => {
            handle_udp(framed.into_inner(), &req.target_proxy_name, registry, stats).await
        }
        other => {
            debug!(kind = ?other, "inbound stream has unknown payload");
            Ok(())
        }
    }
}

/// 解析本地后端地址（同时拿到统计键）
fn lookup(registry: &ProxyRegistry, proxy_name: &str) -> Option<(String, String)> {
    registry.get(proxy_name).map(|e| (e.local_addr.clone(), e.stats_key.clone()))
}

async fn handle_tcp(
    framed: FramedStream<YamuxStream>,
    proxy_name: &str,
    registry: Arc<ProxyRegistry>,
    stats: Option<DashboardState>,
) -> LinkerResult<()> {
    let Some((local_addr, stats_key)) = lookup(&registry, proxy_name) else {
        warn!(proxy = %proxy_name, "proxy not in registry, skipping");
        return Ok(());
    };
    let local = match connect_local(&local_addr).await {
        Some(s) => s,
        None => return Ok(()),
    };
    // a = 隧道流，b = 本地后端：隧道→后端 计为入站
    let _ = relay_with_stats(framed.into_inner(), local, stats, &stats_key, true).await?;
    Ok(())
}

/// STCP owner：回执成功/失败后转裸字节
async fn handle_stcp_owner(
    mut framed: FramedStream<YamuxStream>,
    proxy_name: &str,
    registry: Arc<ProxyRegistry>,
    stats: Option<DashboardState>,
) -> LinkerResult<()> {
    let Some((local_addr, stats_key)) = lookup(&registry, proxy_name) else {
        let _ = framed
            .send(&Message {
                session_id: 0,
                payload: Some(Payload::StcpResp(StcpProxyResponse {
                    connection_id: 0,
                    success: false,
                    error: format!("proxy '{proxy_name}' not configured on this client"),
                })),
            })
            .await;
        return Ok(());
    };

    let Some(local) = connect_local(&local_addr).await else {
        let _ = framed
            .send(&Message {
                session_id: 0,
                payload: Some(Payload::StcpResp(StcpProxyResponse {
                    connection_id: 0,
                    success: false,
                    error: format!("connect {local_addr} failed"),
                })),
            })
            .await;
        return Ok(());
    };

    framed
        .send(&Message {
            session_id: 0,
            payload: Some(Payload::StcpResp(StcpProxyResponse {
                connection_id: 0,
                success: true,
                error: String::new(),
            })),
        })
        .await?;

    info!(proxy = %proxy_name, local = %local_addr, "stcp owner relaying to local backend");
    let _ = relay_with_stats(framed.into_inner(), local, stats, &stats_key, true).await?;
    Ok(())
}

async fn connect_local(local_addr: &str) -> Option<TcpStream> {
    match timeout(LOCAL_CONNECT_TIMEOUT, TcpStream::connect(local_addr)).await {
        Ok(Ok(s)) => {
            let _ = s.set_nodelay(true);
            Some(s)
        }
        Ok(Err(e)) => {
            warn!(local = %local_addr, error = %e, "connect local failed");
            None
        }
        Err(_) => {
            warn!(local = %local_addr, "connect local timeout");
            None
        }
    }
}

/// UDP proxy：隧道上的 length-prefixed datagram ↔ 本地 UDP 后端
async fn handle_udp(
    mut yamux_stream: YamuxStream,
    proxy_name: &str,
    registry: Arc<ProxyRegistry>,
    stats: Option<DashboardState>,
) -> LinkerResult<()> {
    let Some((local_addr, stats_key)) = lookup(&registry, proxy_name) else {
        warn!(proxy = %proxy_name, "udp proxy not in registry, skipping");
        return Ok(());
    };
    let local_addr: std::net::SocketAddr = local_addr
        .parse()
        .map_err(|e| LinkerError::Config(format!("invalid local_addr for udp: {e}")))?;
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    socket.connect(local_addr).await?;

    let mut buf = vec![0u8; 65535];
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    let mut pending_in = 0u64;
    let mut pending_out = 0u64;
    let mut reader = DatagramReader::new();

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                flush(stats.as_ref(), &stats_key, &mut pending_in, &mut pending_out).await;
            }
            read = reader.read_datagram(&mut yamux_stream) => {
                match read {
                    Ok(payload) => {
                        pending_in += payload.len() as u64;
                        if socket.send(&payload).await.is_err() {
                            warn!("udp client: send to backend failed");
                        }
                    }
                    Err(e) => {
                        debug!(error = %e, "udp client: tunnel read closed");
                        break;
                    }
                }
            }
            recv = socket.recv(&mut buf) => {
                match recv {
                    Ok(n) => {
                        pending_out += n as u64;
                        if write_datagram(&mut yamux_stream, &buf[..n]).await.is_err() {
                            warn!("udp client: tunnel write failed");
                            break;
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "udp client: recv from backend failed");
                        break;
                    }
                }
            }
        }
    }

    flush(stats.as_ref(), &stats_key, &mut pending_in, &mut pending_out).await;
    Ok(())
}

async fn flush(
    stats: Option<&DashboardState>,
    stats_key: &str,
    pending_in: &mut u64,
    pending_out: &mut u64,
) {
    if *pending_in == 0 && *pending_out == 0 {
        return;
    }
    if let Some(d) = stats {
        d.add_relay_bytes(stats_key, *pending_in, *pending_out).await;
    }
    *pending_in = 0;
    *pending_out = 0;
}

/// XTCP owner：同一 socket 上 STUN + 打洞 + 接受可靠 UDP 流
async fn handle_xtcp_p2p(
    mut framed: FramedStream<YamuxStream>,
    req: linkerd_protocol::XtcpP2pRequest,
    registry: Arc<ProxyRegistry>,
    stats: Option<DashboardState>,
    udp_cfg: UdpTransportConfig,
) -> LinkerResult<()> {
    if req.role != "owner" {
        debug!(role = %req.role, "xtcp: ignoring non-owner p2p request on inbound stream");
        return Ok(());
    }
    let Some((local_addr, stats_key)) = lookup(&registry, &req.proxy_name) else {
        warn!(proxy = %req.proxy_name, "xtcp owner: proxy not in registry");
        return Ok(());
    };

    let bind = format!("0.0.0.0:{}", if req.bind_port > 0 { req.bind_port } else { 0 });
    let socket = Arc::new(UdpSocket::bind(&bind).await?);
    let local = socket.local_addr()?.to_string();

    let (nat, ext) = match linkerd_proxy_xtcp::stun_on(&socket).await {
        Ok((nat, ext)) => (nat.as_str().to_string(), ext),
        Err(e) => {
            warn!(error = %e, "xtcp owner: stun failed");
            ("unknown".to_string(), String::new())
        }
    };
    info!(local = %local, nat = %nat, ext = %ext, "xtcp owner: socket ready");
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

    // 第二阶段的 target_addr
    let second = match timeout(P2P_STAGE_TIMEOUT, framed.recv::<Message>()).await {
        Ok(Ok(Message { payload: Some(Payload::XtcpP2pReq(r)), .. })) => r,
        _ => {
            debug!("xtcp owner: no punch target received, aborting p2p");
            return Ok(());
        }
    };
    let Ok(peer) = second.target_addr.parse::<std::net::SocketAddr>() else {
        warn!(addr = %second.target_addr, "xtcp owner: invalid punch target");
        return Ok(());
    };

    // 打洞：同一个 socket 双向发，等对端的 SYN
    let payload = linkerd_proxy_xtcp::punch_payload(&second.token);
    for _ in 0..5 {
        let _ = socket.send_to(&payload, peer).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let udp = match timeout(
        P2P_DATA_TIMEOUT,
        linkerd_transport_udp::accept_from(socket.clone(), peer, udp_cfg),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            warn!(peer = %peer, error = %e, "xtcp owner: p2p handshake failed");
            return Ok(());
        }
        Err(_) => {
            warn!(peer = %peer, "xtcp owner: p2p handshake timeout");
            return Ok(());
        }
    };
    info!(peer = %peer, "xtcp owner: P2P data path established");

    let Some(local_stream) = connect_local(&local_addr).await else {
        return Ok(());
    };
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

    let _ = relay_with_stats(udp, local_stream, stats, &stats_key, true).await?;
    Ok(())
}
