//! UDP proxy：服务端独立 UDP socket + 按来源地址的会话表

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::Message;
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_proxy_udp::{DatagramReader, write_datagram};

use crate::registry::{OpenSender, Shared, UdpProxyEntry};
use crate::session::open_yamux_stream;

/// 单个 UDP 会话待转发队列上限（建流期间到达的 datagram 先缓存，超限丢弃）
const UDP_SESSION_QUEUE: usize = 1024;

pub struct UdpProxyArgs {
    pub session_id: u32,
    pub client_id: String,
    pub proxy_name: String,
    pub remote_port: u16,
    pub open_tx: OpenSender,
    pub dashboard: Option<DashboardState>,
    pub stats_key: String,
    pub shared: Shared,
    /// 并发会话上限
    pub session_limit: usize,
    /// 会话空闲回收时间
    pub session_idle: Duration,
    pub bind_addr: String,
}

pub async fn setup(args: UdpProxyArgs) -> LinkerResult<u16> {
    let UdpProxyArgs {
        session_id,
        client_id,
        proxy_name,
        remote_port,
        open_tx,
        dashboard,
        stats_key,
        shared,
        session_limit,
        session_idle,
        bind_addr,
    } = args;

    let socket =
        bind_socket(&bind_addr, remote_port, session_id, &client_id, &proxy_name, &shared).await?;
    let actual_port = socket.local_addr()?.port();
    let socket = Arc::new(socket);

    // 记录实际端口归属（请求 0 时是系统分配的临时端口，同样要登记）
    shared.lock().expect("shared state poisoned").set_udp_port_owner(
        actual_port,
        session_id,
        &proxy_name,
        &client_id,
    );

    shared.lock().expect("shared state poisoned").udp.insert(
        format!("{session_id}:{proxy_name}"),
        UdpProxyEntry { open_tx: open_tx.clone(), socket: Some(socket.clone()) },
    );

    let name_for_task = proxy_name.clone();
    let handle = tokio::spawn(async move {
        listen_loop(
            session_id,
            proxy_name,
            open_tx,
            socket,
            actual_port,
            dashboard,
            stats_key,
            session_limit,
            session_idle,
        )
        .await;
    });

    let old = shared.lock().expect("shared state poisoned").register_task(
        session_id,
        name_for_task,
        handle,
    );
    if let Some(old) = old {
        warn!(session_id, "replaced existing UDP listener for same proxy");
        old.abort();
    }

    Ok(actual_port)
}

async fn bind_socket(
    bind_addr: &str,
    port_needed: u16,
    session_id: u32,
    client_id: &str,
    proxy_name: &str,
    shared: &Shared,
) -> LinkerResult<UdpSocket> {
    if port_needed == 0 {
        return Ok(UdpSocket::bind((bind_addr, 0)).await?);
    }
    match UdpSocket::bind((bind_addr, port_needed)).await {
        Ok(s) => Ok(s),
        Err(first) => {
            let taken = shared.lock().expect("shared state poisoned").take_over_udp_port(
                port_needed,
                session_id,
                client_id,
            );
            let Some(old_proxy) = taken else {
                return Err(LinkerError::Proxy(format!(
                    "udp port {port_needed} is in use by another client (proxy '{proxy_name}'): {first}"
                )));
            };
            warn!(port = port_needed, old_proxy = %old_proxy, "udp port held by stale session, retrying");
            tokio::time::sleep(Duration::from_millis(50)).await;
            UdpSocket::bind((bind_addr, port_needed))
                .await
                .map_err(|e| LinkerError::Proxy(format!("udp port {port_needed} bind failed: {e}")))
        }
    }
}

type UdpSession = (mpsc::Sender<Vec<u8>>, tokio::task::JoinHandle<()>, Instant);

#[allow(clippy::too_many_arguments)]
async fn listen_loop(
    session_id: u32,
    proxy_name: String,
    open_tx: OpenSender,
    socket: Arc<UdpSocket>,
    actual_port: u16,
    dashboard: Option<DashboardState>,
    stats_key: String,
    session_limit: usize,
    session_idle: Duration,
) {
    info!(port = actual_port, proxy = %proxy_name, limit = session_limit, "UDP listener started");

    let mut sessions: HashMap<String, UdpSession> = HashMap::new();
    let mut gc = tokio::time::interval(Duration::from_secs(10));
    gc.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut buf = vec![0u8; 65535];

    loop {
        tokio::select! {
            _ = gc.tick() => {
                let before = sessions.len();
                sessions.retain(|src, (_, handle, last_seen)| {
                    let alive = last_seen.elapsed() < session_idle && !handle.is_finished();
                    if !alive {
                        debug!(src = %src, proxy = %proxy_name, "UDP session recycled");
                    }
                    alive
                });
                if sessions.len() < before {
                    info!(proxy = %proxy_name, idle_removed = before - sessions.len(), "UDP session GC done");
                }
            }
            recv = socket.recv_from(&mut buf) => {
                let (n, src) = match recv {
                    Ok(v) => v,
                    Err(e) => {
                        warn!(proxy = %proxy_name, error = %e, "UDP recv error");
                        continue;
                    }
                };
                let src_str = src.to_string();
                debug!(src = %src_str, nbytes = n, proxy = %proxy_name, "UDP packet received");

                if !sessions.contains_key(&src_str) {
                    // 会话表上限：超过就丢弃新来源，防止伪造源地址放大攻击
                    if sessions.len() >= session_limit {
                        debug!(proxy = %proxy_name, limit = session_limit, "UDP session limit reached, dropping");
                        continue;
                    }
                    let (tx, handle) = create_session(
                        session_id,
                        proxy_name.clone(),
                        open_tx.clone(),
                        src,
                        socket.clone(),
                        dashboard.clone(),
                        stats_key.clone(),
                    );
                    sessions.insert(src_str.clone(), (tx, handle, Instant::now()));
                }

                if let Some((tx, _, last_seen)) = sessions.get_mut(&src_str) {
                    *last_seen = Instant::now();
                    if tx.try_send(buf[..n].to_vec()).is_err() {
                        debug!(src = %src_str, proxy = %proxy_name, "udp session queue full, dropping datagram");
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn create_session(
    session_id: u32,
    proxy_name: String,
    open_tx: OpenSender,
    src_addr: SocketAddr,
    socket: Arc<UdpSocket>,
    dashboard: Option<DashboardState>,
    stats_key: String,
) -> (mpsc::Sender<Vec<u8>>, tokio::task::JoinHandle<()>) {
    let (inbound_tx, inbound_rx) = mpsc::channel::<Vec<u8>>(UDP_SESSION_QUEUE);
    let handle = tokio::spawn(async move {
        let yamux_stream = match open_yamux_stream(&open_tx).await {
            Ok(s) => s,
            Err(e) => {
                warn!(src = %src_addr, error = %e, "UDP session create failed");
                return;
            }
        };

        let mut framed = FramedStream::new(yamux_stream);
        let msg = Message {
            session_id,
            payload: Some(Payload::UdpReq(linkerd_protocol::UdpProxyRequest {
                connection_id: crate::session::next_connection_id(),
                target_proxy_name: proxy_name,
                source_addr: src_addr.to_string(),
            })),
        };
        if let Err(e) = framed.send(&msg).await {
            warn!(src = %src_addr, error = %e, "UDP session request send failed");
            return;
        }

        info!(src = %src_addr, "UDP session created");
        relay_session(framed.into_inner(), inbound_rx, socket, src_addr, dashboard, stats_key)
            .await;
        info!(src = %src_addr, "UDP session relay finished");
    });

    (inbound_tx, handle)
}

/// 单个 UDP 会话的双向 relay（封帧格式见 linkerd-proxy-udp）
async fn relay_session(
    mut yamux_stream: linkerd_yamux::YamuxStream,
    mut inbound_rx: mpsc::Receiver<Vec<u8>>,
    socket: Arc<UdpSocket>,
    src_addr: SocketAddr,
    dashboard: Option<DashboardState>,
    stats_key: String,
) {
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut pending_in: u64 = 0;
    let mut pending_out: u64 = 0;
    let mut reader = DatagramReader::new();

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                if let Some(d) = &dashboard {
                    if pending_in > 0 || pending_out > 0 {
                        d.add_relay_bytes(&stats_key, pending_in, pending_out).await;
                        pending_in = 0;
                        pending_out = 0;
                    }
                }
            }
            maybe_packet = inbound_rx.recv() => {
                match maybe_packet {
                    Some(packet) => {
                        if write_datagram(&mut yamux_stream, &packet).await.is_err() {
                            warn!("UDP session: yamux write failed, closing");
                            break;
                        }
                        pending_in += packet.len() as u64;
                    }
                    None => break,
                }
            }
            read_res = reader.read_datagram(&mut yamux_stream) => {
                match read_res {
                    Ok(payload) => {
                        if socket.send_to(&payload, src_addr).await.is_err() {
                            warn!("UDP session: send_to failed");
                        } else {
                            pending_out += payload.len() as u64;
                        }
                    }
                    Err(e) => {
                        if e.kind() == std::io::ErrorKind::UnexpectedEof {
                            debug!("UDP session: yamux stream closed");
                        } else {
                            warn!("UDP session: yamux read error: {e}");
                        }
                        break;
                    }
                }
            }
        }
    }

    if let Some(d) = &dashboard {
        if pending_in > 0 || pending_out > 0 {
            d.add_relay_bytes(&stats_key, pending_in, pending_out).await;
        }
    }
}
