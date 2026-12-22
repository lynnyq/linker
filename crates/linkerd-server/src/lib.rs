//! linkerd-server — accept loop + client session + proxy registry + listener tasks
//!
//! 支持 5 种代理模式:
//!   - TCP: 每个 proxy 独立端口，外部用户直接连
//!   - HTTP: 共享 8080 + Host header 路由
//!   - UDP: 独立 UDP socket + 会话表
//!   - STCP: secret_key 匹配，不暴露端口，双 client relay
//!   - XTCP: NAT 检测 + bind request，简化版中继模式

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::{Notify, RwLock, mpsc};
use tracing::{error, info, warn};

use linkerd_config::server::ServerConfig;
use linkerd_config::transport::TransportMode;
use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    HandshakeRequest, HandshakeResponse, HeartbeatAck, Message, NewProxyRequest, NewProxyResponse,
    StcpProxyRequest,
};
use linkerd_proxy_http::{HttpRouteTableV2, RouteEntry};
use linkerd_transport_udp::{UdpListener, UdpStream, UdpTransportConfig};
use linkerd_yamux::YamuxServerConnection;

use linkerd_proxy_tcp::relay_with_stats;

static SESSION_COUNTER: AtomicU32 = AtomicU32::new(1);

// ---- 全局 XTCP NAT registry (LazyLock) ----
static XTCP_NAT_REGISTRY: std::sync::LazyLock<RwLock<HashMap<String, (String, String)>>> =
    std::sync::LazyLock::new(|| RwLock::new(HashMap::new()));

/// 全局 proxy listener task 注册表
/// 结构: session_id → { proxy_name → JoinHandle }
/// session 断开 / CloseProxyReq / 重复注册 时 abort 对应 task 以释放监听端口
type ProxyTaskMap = HashMap<String, tokio::task::JoinHandle<()>>;
static PROXY_TASK_REGISTRY: std::sync::LazyLock<std::sync::Mutex<HashMap<u32, ProxyTaskMap>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

/// 注册 proxy listener task，自动 abort 同名旧 task 防止覆盖泄漏
fn register_proxy_task(session_id: u32, proxy_name: String, handle: tokio::task::JoinHandle<()>) {
    let mut reg = PROXY_TASK_REGISTRY.lock().expect("registry poisoned");
    let old = reg.entry(session_id).or_default().insert(proxy_name, handle);
    if let Some(old_handle) = old {
        old_handle.abort();
    }
}

fn unregister_session_proxy_tasks(session_id: u32) -> Vec<(String, tokio::task::JoinHandle<()>)> {
    clear_session_port_owners(session_id);
    let mut reg = PROXY_TASK_REGISTRY.lock().expect("registry poisoned");
    reg.remove(&session_id).map(|m| m.into_iter().collect()).unwrap_or_default()
}

fn unregister_single_proxy_task(
    session_id: u32,
    proxy_name: &str,
) -> Option<tokio::task::JoinHandle<()>> {
    let mut reg = PROXY_TASK_REGISTRY.lock().expect("registry poisoned");
    reg.get_mut(&session_id).and_then(|m| m.remove(proxy_name))
}

/// 端口占用表：port → (session_id, proxy_name)
///
/// 用于 client 重连时接管旧会话遗留但尚未回收的监听端口。
static PROXY_PORT_OWNER: std::sync::LazyLock<std::sync::Mutex<HashMap<u16, (u32, String)>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

fn set_port_owner(port: u16, session_id: u32, proxy_name: &str) {
    let mut owners = PROXY_PORT_OWNER.lock().expect("port owner poisoned");
    owners.insert(port, (session_id, proxy_name.to_string()));
}

fn clear_session_port_owners(session_id: u32) {
    let mut owners = PROXY_PORT_OWNER.lock().expect("port owner poisoned");
    owners.retain(|_, (sid, _)| *sid != session_id);
}

/// 端口被其它会话占用时，终止那个会话的 listener；返回是否执行了接管
fn take_over_port(port: u16, session_id: u32) -> bool {
    let owner = PROXY_PORT_OWNER.lock().expect("port owner poisoned").get(&port).cloned();
    let Some((owner_session, owner_name)) = owner else { return false };
    if owner_session == session_id {
        return false;
    }
    let Some(handle) = unregister_single_proxy_task(owner_session, &owner_name) else {
        return false;
    };
    handle.abort();
    warn!(
        port,
        old_session = owner_session,
        proxy = %owner_name,
        "port held by stale session, aborted its listener and retrying bind"
    );
    true
}

/// HTTP ingress 默认监听端口 (所有 HTTP proxy 共享)
const DEFAULT_HTTP_INGRESS_PORT: u16 = 8080;

/// UDP 默认会话超时 (秒)
#[allow(dead_code)]
const DEFAULT_UDP_SESSION_TIMEOUT: u64 = 60;

// ---- 全局类型 ----

type OpenSender = mpsc::Sender<
    tokio::sync::oneshot::Sender<Result<linkerd_yamux::YamuxStream, yamux::ConnectionError>>,
>;

/// XTCP NAT 检测结果注册表
/// key = "proxy_name:secret" → (nat_type, external_addr)
pub type XtcpNatRegistry = Arc<RwLock<HashMap<String, (String, String)>>>;

/// STCP/XTCP owner 注册条目
#[derive(Clone)]
pub struct StcpOwnerEntry {
    pub owner_session_id: u32,
    pub open_tx: OpenSender,
}

/// 全局 STCP registry: key = "proxy_name:secret_key" → owner entry
pub type StcpRegistry = Arc<RwLock<HashMap<String, StcpOwnerEntry>>>;

/// 全局 UDP proxy registry
#[derive(Clone)]
pub struct UdpProxyEntry {
    pub open_tx: OpenSender,
    pub socket: Option<Arc<UdpSocket>>,
}

/// 全局 UDP proxy registry: key = "session_id:proxy_name" → entry
pub type UdpProxyRegistry = Arc<RwLock<HashMap<String, UdpProxyEntry>>>;

// ---- Server ----

pub struct Server {
    config: ServerConfig,
    http_routes: HttpRouteTableV2,
    stcp_registry: StcpRegistry,
    udp_registry: UdpProxyRegistry,
    dashboard: DashboardState,
    shutdown: Arc<Notify>,
}

impl Server {
    pub fn new(config: ServerConfig) -> Self {
        Server {
            config,
            http_routes: HttpRouteTableV2::new(),
            stcp_registry: Arc::new(RwLock::new(HashMap::new())),
            udp_registry: Arc::new(RwLock::new(HashMap::new())),
            dashboard: DashboardState::new(),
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
        let addr = format!("{}:{}", self.config.common.bind_addr, self.config.common.bind_port);
        let listener = TcpListener::bind(&addr).await?;
        info!("linkerd-server listening on {addr}");

        // 提前 build TLS acceptor（如果启用）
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
            info!("TLS acceptor built (mtls={})", self.config.common.mtls_enable);
            Some(acceptor)
        } else {
            None
        };

        let token = self.config.common.token.clone();
        let http_routes = self.http_routes.clone();
        let stcp_registry = self.stcp_registry.clone();
        let udp_registry = self.udp_registry.clone();
        let dashboard = self.dashboard.clone();
        let shutdown = self.shutdown.clone();

        // UDP 传输开关：与 TCP 主端口同号（UDP/TCP 端口空间独立）
        let mut udp_listener = if self.config.common.transport == TransportMode::Udp {
            let udp_port = self.config.common.bind_udp_port.unwrap_or(self.config.common.bind_port);
            let udp_addr = format!("{}:{}", self.config.common.bind_addr, udp_port)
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
                _ = shutdown.notified() => {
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
                            continue;
                        }
                    };
                    info!("new udp session from {peer}");

                    let token = token.clone();
                    let http_routes = http_routes.clone();
                    let stcp_registry = stcp_registry.clone();
                    let udp_registry = udp_registry.clone();
                    let dashboard = dashboard.clone();
                    let tls_acceptor = tls_acceptor.clone();

                    tokio::spawn(async move {
                        let yamux = wrap_udp_session(stream, tls_acceptor, peer).await;
                        let Some(yamux) = yamux else { return };
                        if let Err(e) = handle_session(
                            yamux,
                            token.as_deref(),
                            Some(http_routes),
                            Some(stcp_registry),
                            Some(udp_registry),
                            Some(dashboard),
                        )
                        .await
                        {
                            warn!("udp session error from {peer}: {e}");
                        }
                    });
                }
                accept_res = listener.accept() => {
                    let (stream, peer) = match accept_res {
                        Ok(v) => v,
                        Err(e) => {
                            warn!("accept error: {e}");
                            continue;
                        }
                    };
                    info!("new connection from {peer}");
                    // 禁用 Nagle：relay 双向流场景下减少小包延迟
                    // TCP 缓冲区交给内核自动调优（sysctl tcp_rmem/tcp_wmem）
                    let _ = stream.set_nodelay(true);

                    let token = token.clone();
                    let http_routes = http_routes.clone();
                    let stcp_registry = stcp_registry.clone();
                    let udp_registry = udp_registry.clone();
                    let dashboard = dashboard.clone();
                    let tls_acceptor = tls_acceptor.clone();

                    tokio::spawn(async move {
                        let yamux = if let Some(acceptor) = tls_acceptor {
                            match acceptor.accept(stream).await {
                                Ok(tls_stream) => YamuxServerConnection::new(tls_stream),
                                Err(e) => {
                                    warn!("TLS handshake failed from {peer}: {e}");
                                    return;
                                }
                            }
                        } else {
                            YamuxServerConnection::new(stream)
                        };

                        if let Err(e) = handle_session(
                            yamux,
                            token.as_deref(),
                            Some(http_routes),
                            Some(stcp_registry),
                            Some(udp_registry),
                            Some(dashboard),
                        )
                        .await
                        {
                            warn!("session error from {peer}: {e}");
                        }
                    });
                }
            }
        }

        // Graceful shutdown: 等在途 session 自然退出，最多 30s
        info!("waiting for existing sessions to close (30s timeout)...");
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        info!("graceful shutdown complete");
        Ok(())
    }
}

// ---- 每个 client 一个 session ----

/// UDP 会话 → 可选 TLS → yamux（TLS 组合方式与 TCP 路径完全一致）
async fn wrap_udp_session(
    stream: UdpStream,
    tls_acceptor: Option<Arc<linkerd_core::tls::TlsAcceptor>>,
    peer: std::net::SocketAddr,
) -> Option<YamuxServerConnection> {
    match tls_acceptor {
        Some(acceptor) => match acceptor.accept(stream).await {
            Ok(tls_stream) => Some(YamuxServerConnection::new(tls_stream)),
            Err(e) => {
                warn!("TLS handshake failed from {peer} (udp): {e}");
                None
            }
        },
        None => Some(YamuxServerConnection::new(stream)),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn handle_session(
    mut yamux: YamuxServerConnection,
    token: Option<&str>,
    http_routes: Option<HttpRouteTableV2>,
    stcp_registry: Option<StcpRegistry>,
    udp_registry: Option<UdpProxyRegistry>,
    dashboard: Option<DashboardState>,
) -> LinkerResult<()> {
    // 控制流 = client 开的第一个 inbound stream
    let control_stream = yamux.accept_stream().await?;
    let mut framed = FramedStream::new(control_stream);

    // ---- 握手 ----
    let hs_req: HandshakeRequest = framed.recv().await?;
    info!(client_id = %hs_req.client_id, version = %hs_req.version, "handshake received");

    let resp = match (token, hs_req.token.as_str()) {
        (Some(expected), provided) if expected != provided => {
            if let Some(d) = &dashboard {
                d.inc_handshake_error();
            }
            metrics::counter!(linkerd_core::metrics::names::HANDSHAKE_ERRORS_TOTAL).increment(1);
            HandshakeResponse {
                session_id: 0,
                server_capabilities: vec![],
                error: "invalid token".into(),
            }
        }
        _ => {
            let sid = SESSION_COUNTER.fetch_add(1, Ordering::Relaxed);
            HandshakeResponse {
                session_id: sid,
                server_capabilities: vec![
                    "tcp".into(),
                    "udp".into(),
                    "http".into(),
                    "stcp".into(),
                    "xtcp".into(),
                ],
                error: String::new(),
            }
        }
    };
    let ok = resp.error.is_empty();
    framed.send(&resp).await?;
    if !ok {
        warn!("handshake rejected: {}", resp.error);
        return Ok(());
    }
    let session_id = resp.session_id;
    let client_id = hs_req.client_id.clone();
    info!(session_id, "handshake ok");

    // Dashboard: 登记 client
    if let Some(d) = &dashboard {
        d.register_client(session_id, &client_id).await;
        metrics::gauge!(linkerd_core::metrics::names::SERVER_CLIENTS_CONNECTED)
            .set(d.active_connections.load(Ordering::Relaxed) as f64);
    }

    // ---- 主循环 ----
    let open_tx = yamux.open_tx();

    loop {
        tokio::select! {
            // control stream 消息（Client 发来的信令）
            msg_res = framed.recv::<Message>() => {
                let msg = match msg_res {
                    Ok(m) => m,
                    Err(e) => {
                        warn!("control stream closed: {e}");
                        break;
                    }
                };

                let msg = match msg.payload {
                    Some(p) => Message { session_id: msg.session_id, payload: Some(p) },
                    None => continue,
                };

                match msg.payload.unwrap() {
            Payload::Heartbeat(_) => {
                let ack = Message {
                    session_id: msg.session_id,
                    payload: Some(Payload::HeartbeatAck(HeartbeatAck {
                        timestamp: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs())
                            .unwrap_or(0),
                    })),
                };
                if let Err(e) = framed.send(&ack).await {
                    warn!("heartbeat ack send failed: {e}");
                    break;
                }
            }
            Payload::NewProxyReq(req) => {
                match handle_register_proxy(
                    session_id,
                    open_tx.clone(),
                    http_routes.clone(),
                    stcp_registry.clone(),
                    udp_registry.clone(),
                    &req,
                    dashboard.clone(),
                )
                .await
                {
                    Ok((success, port, domain, error)) => {
                        // Dashboard: 登记 proxy
                        if success {
                            if let Some(d) = &dashboard {
                                d.register_proxy(
                                    &req.proxy_name,
                                    &req.proxy_type,
                                    session_id,
                                    port,
                                )
                                .await;
                            }
                        }
                        let resp = Message {
                            session_id,
                            payload: Some(Payload::NewProxyResp(NewProxyResponse {
                                success,
                                remote_port: port as u32,
                                custom_domain: domain,
                                error,
                            })),
                        };
                        framed.send(&resp).await?;
                    }
                    Err(e) => {
                        let resp = Message {
                            session_id,
                            payload: Some(Payload::NewProxyResp(NewProxyResponse {
                                success: false,
                                remote_port: 0,
                                custom_domain: String::new(),
                                error: e.to_string(),
                            })),
                        };
                        framed.send(&resp).await?;
                    }
                }
            }
            Payload::StcpReq(req) => {
                // Visitor client 发起 STCP 访问
                if let Some(reg) = stcp_registry.clone() {
                    if let Err(e) = handle_stcp_visitor(open_tx.clone(), reg, session_id, &req, dashboard.clone())
                        .await
                    {
                        warn!("stcp visitor error: {e}");
                    }
                }
            }
            Payload::XtcpBindReq(req) => {
                let key = format!("{}:{}", req.target_proxy_name, req.secret_key);
                let proxy_name = req.target_proxy_name.clone();
                let secret_key = req.secret_key.clone();

                // 立即回 visitor — 先给 relay 地址，不阻塞连接
                let bind_addr = format!("0.0.0.0:{DEFAULT_HTTP_INGRESS_PORT}");
                let resp = Message {
                    session_id,
                    payload: Some(Payload::XtcpBindResp(linkerd_protocol::XtcpBindResponse {
                        success: true,
                        bind_addr: bind_addr.clone(),
                        error: String::new(),
                    })),
                };
                let _ = framed.send(&resp).await;

                // 取 owner 注册 + NAT 结果
                let owner_entry = match stcp_registry.as_ref() {
                    Some(reg) => reg.read().await.get(&key).cloned(),
                    None => None,
                };
                let nat_info = XTCP_NAT_REGISTRY.read().await.get(&key).cloned();
                let owner_ext_addr =
                    nat_info.as_ref().map(|(_, ext)| ext.clone()).unwrap_or_default();

                // 判断 P2P 是否可能
                let p2p_possible = if let Some((nat_type, _)) = nat_info.as_ref() {
                    use linkerd_proxy_xtcp::{NatType, can_p2p};
                    let owner_nat = match nat_type.as_str() {
                        "open" => NatType::Open,
                        "full_cone" => NatType::FullCone,
                        "restricted_cone" => NatType::RestrictedCone,
                        "port_restricted" => NatType::PortRestricted,
                        "symmetric" => NatType::Symmetric,
                        "blocked" => NatType::Blocked,
                        _ => NatType::Unknown,
                    };
                    can_p2p(owner_nat, NatType::Unknown)
                } else {
                    false
                };

                info!(
                    proxy = %proxy_name,
                    has_owner = owner_entry.is_some(),
                    owner_ext = %owner_ext_addr,
                    p2p_possible,
                    "xtcp bind accepted"
                );

                if p2p_possible {
                    // spawn P2P 协商（不阻塞当前 session）
                    let visitor_open_tx = open_tx.clone();
                    let owner_open_tx = owner_entry.as_ref().map(|e| e.open_tx.clone());
                    let proxy_name_sp = proxy_name.clone();

                    tokio::spawn(async move {
                        match run_xtcp_p2p_negotiation(
                            visitor_open_tx,
                            owner_open_tx,
                            owner_ext_addr,
                        )
                        .await
                        {
                            Ok(true) => {
                                info!(proxy = %proxy_name_sp,
                                    "XTCP P2P hole punching SUCCESS — direct UDP path");
                            }
                            _ => {
                                info!(proxy = %proxy_name_sp,
                                    "XTCP P2P failed, falling back to relay");
                            }
                        }
                    });
                }

                // 无论 P2P 成不成，都启动 relay 作为 fallback
                if let Some(reg) = stcp_registry.clone() {
                    if let Err(e) = handle_stcp_visitor(
                        open_tx.clone(),
                        reg,
                        session_id,
                        &StcpProxyRequest {
                            connection_id: 0,
                            target_proxy_name: proxy_name,
                            secret_key,
                        },
                        dashboard.clone(),
                    )
                    .await
                    {
                        warn!("xtcp relay fallback failed: {e}");
                    }
                }
            }
            Payload::XtcpNatResp(resp) => {
                // Owner client 主动做 NAT 检测后上报结果
                // 或者 server 通知 owner 做，owner 上报回来
                let key = format!("{}:{}", resp.proxy_name, resp.secret_key);
                XTCP_NAT_REGISTRY
                    .write()
                    .await
                    .insert(key, (resp.nat_type.clone(), resp.external_addr.clone()));
                info!(
                    nat_type = %resp.nat_type,
                    ext_addr = %resp.external_addr,
                    "xtcp NAT detection stored for proxy={}",
                    resp.proxy_name
                );
            }
            Payload::CloseProxyReq(req) => {
                let proxy_name = req.proxy_name.clone();

                // 1. abort 对应的 TCP/UDP listener task → 释放端口
                let aborted = unregister_single_proxy_task(session_id, &proxy_name)
                    .map(|h| {
                        h.abort();
                        1
                    })
                    .unwrap_or(0);

                // 2. 清 HTTP route（如果该 proxy 是 HTTP 类型）
                let _http_cleaned = if let Some(routes) = http_routes.clone() {
                    Some(routes.remove_by_proxy(&proxy_name).await)
                } else {
                    None
                };

                // 3. STCP registry + XTCP NAT registry: key 前缀 proxy_name: 匹配
                if let Some(reg) = stcp_registry.clone() {
                    let prefix = format!("{proxy_name}:");
                    reg.write().await.retain(|k, _| !k.starts_with(&prefix));
                    XTCP_NAT_REGISTRY.write().await.retain(|k, _| !k.starts_with(&prefix));
                }

                let resp = Message {
                    session_id,
                    payload: Some(Payload::CloseProxyResp(linkerd_protocol::CloseProxyResponse {
                        success: true,
                        error: String::new(),
                    })),
                };
                framed.send(&resp).await?;
                info!(name = %proxy_name, aborted, "proxy closed");
            }
            other => {
                info!(kind = ?other, "received message (not yet handled)");
            }
                } // end match msg.payload.unwrap()
            } // end msg_res = framed.recv() branch

            // Client 主动开的 inbound stream (SOCKS 出站代理等)
            inbound_res = yamux.accept_stream() => {
                match inbound_res {
                    Ok(stream) => {
                        let dashboard = dashboard.clone();
                        tokio::spawn(async move {
                            if let Err(e) = handle_client_inbound_stream(stream, dashboard).await {
                                warn!("client inbound stream handler error: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        warn!("yamux accept_stream closed: {e}");
                        break;
                    }
                }
            }
        } // end select!
    } // end loop

    // session 结束 → 清理 proxy listener task（abort 以释放端口）
    let tasks = unregister_session_proxy_tasks(session_id);
    if !tasks.is_empty() {
        let n = tasks.len();
        for (name, h) in tasks {
            h.abort();
            info!(session_id, proxy = %name, "aborted listener");
        }
        info!(session_id, "aborted {n} proxy listener task(s)");
    }

    // 清理 HTTP route（Host 域名映射）
    if let Some(routes) = http_routes.clone() {
        let removed = routes.remove_by_session(session_id).await;
        if removed > 0 {
            info!(session_id, removed, "http routes cleaned up");
        }
    }

    // 清理 STCP registry
    let nat_keys_to_clear: Vec<String> = if let Some(reg) = stcp_registry.clone() {
        let mut r = reg.write().await;
        let keys: Vec<String> = r
            .iter()
            .filter(|(_, e)| e.owner_session_id == session_id)
            .map(|(k, _)| k.clone())
            .collect();
        r.retain(|_, e| e.owner_session_id != session_id);
        keys
    } else {
        Vec::new()
    };

    // 清理 XTCP NAT registry（owner session 没了，NAT 结果过期）
    if !nat_keys_to_clear.is_empty() {
        let mut nat = XTCP_NAT_REGISTRY.write().await;
        let before = nat.len();
        for k in &nat_keys_to_clear {
            nat.remove(k);
        }
        let removed = before - nat.len();
        if removed > 0 {
            info!(session_id, removed, "xtcp NAT registry cleaned up");
        }
    }
    // 清理 UDP registry（drop 剩余的 UdpSocket Arc，彻底释放 socket）
    if let Some(reg) = udp_registry.clone() {
        reg.write().await.retain(|k, _| !k.starts_with(&format!("{}:", session_id)));
    }

    // Dashboard: 注销 client
    if let Some(d) = &dashboard {
        d.unregister_client(session_id).await;
        metrics::gauge!(linkerd_core::metrics::names::SERVER_CLIENTS_CONNECTED)
            .set(d.active_connections.load(Ordering::Relaxed) as f64);
    }

    yamux.close().await;
    info!(session_id, client_id = %client_id, "session ended");
    Ok(())
}

// ============================================================
// Proxy 注册（统一入口：按 proxy_type 分发）
// ============================================================

#[allow(clippy::too_many_arguments)]
async fn handle_register_proxy(
    session_id: u32,
    open_tx: OpenSender,
    http_routes: Option<HttpRouteTableV2>,
    stcp_registry: Option<StcpRegistry>,
    udp_registry: Option<UdpProxyRegistry>,
    req: &NewProxyRequest,
    dashboard: Option<DashboardState>,
) -> LinkerResult<(bool, u16, String, String)> {
    let ptype = req.proxy_type.to_lowercase();

    match ptype.as_str() {
        "http" => {
            let domain = register_http_proxy(
                session_id,
                open_tx.clone(),
                http_routes,
                req,
                dashboard.clone(),
            )
            .await?;
            info!(name = %req.proxy_name, domain = %domain, "http proxy registered");
            Ok((true, DEFAULT_HTTP_INGRESS_PORT, domain, String::new()))
        }
        "stcp" | "xtcp" => {
            // STCP/XTCP: 不走 setup_proxy（不 bind TCP 端口），只是加到 registry
            let secret_key =
                req.config.get("secret_key").cloned().ok_or_else(|| {
                    LinkerError::Proxy("STCP/XTCP proxy requires secret_key".into())
                })?;

            let reg = stcp_registry
                .ok_or_else(|| LinkerError::Proxy("STCP registry not available".into()))?;
            reg.write().await.insert(
                format!("{}:{}", req.proxy_name, secret_key),
                StcpOwnerEntry { owner_session_id: session_id, open_tx: open_tx.clone() },
            );
            info!(name = %req.proxy_name, "stcp/xtcp proxy registered (no port exposed)");
            Ok((true, 0, String::new(), String::new()))
        }
        "socks" => {
            // SOCKS 由 client 本地监听，server 不暴露端口：
            // 若走 setup_proxy，会在 server 上白开一个 TCP 端口，
            // 流量回到 client 的 SOCKS 监听器上又被当成后端，握手必然失败。
            info!(name = %req.proxy_name, "socks proxy registered (no port exposed)");
            Ok((true, 0, String::new(), String::new()))
        }
        "udp" => {
            let port =
                setup_udp_proxy(session_id, open_tx.clone(), udp_registry, req, dashboard).await?;
            Ok((true, port, String::new(), String::new()))
        }
        "tcp" => {
            let port = setup_proxy(session_id, open_tx.clone(), req, dashboard).await?;
            Ok((true, port, String::new(), String::new()))
        }
        _ => {
            let port = setup_proxy(session_id, open_tx.clone(), req, dashboard).await?;
            Ok((true, port, String::new(), String::new()))
        }
    }
}

// ============================================================
// HTTP proxy (共享 ingress + Host 路由)
// ============================================================

/// HTTP ingress 后台 task 的 JoinHandle
/// 不用 OnceLock — ingress 崩了可以重启
static HTTP_INGRESS_HANDLE: std::sync::LazyLock<
    std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(None));

async fn ensure_http_ingress_started(routes: HttpRouteTableV2, dashboard: Option<DashboardState>) {
    let mut guard = HTTP_INGRESS_HANDLE.lock().expect("ingress handle poisoned");

    // 检查现有 ingress 是否还活着（JoinHandle::is_finished()）
    let need_start = guard.as_ref().map(|h| h.is_finished()).unwrap_or(true);

    if !need_start {
        return;
    }

    // 清理已退出的旧 handle
    *guard = None;

    let addr = format!("0.0.0.0:{DEFAULT_HTTP_INGRESS_PORT}");
    info!("🚀 starting HTTP ingress on {addr}");
    let handle = tokio::spawn(async move {
        match linkerd_proxy_http::start_http_ingress(&addr, routes, dashboard).await {
            Ok(_) => {
                // ingress loop 正常退出（不会发生）
                warn!("HTTP ingress loop exited unexpectedly");
            }
            Err(e) => {
                error!("HTTP ingress error: {e} — ingress is down");
                // 注意: handle 结束后下次 ensure 会检测到 is_finished() 并重启
            }
        }
    });

    *guard = Some(handle);
}

async fn register_http_proxy(
    session_id: u32,
    open_tx: OpenSender,
    http_routes: Option<HttpRouteTableV2>,
    req: &NewProxyRequest,
    dashboard: Option<DashboardState>,
) -> LinkerResult<String> {
    let routes =
        http_routes.ok_or_else(|| LinkerError::Proxy("HTTP route table not available".into()))?;

    let custom_domains = req
        .config
        .get("custom_domains")
        .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
        .ok_or_else(|| {
            LinkerError::Proxy(format!(
                "HTTP proxy '{}': config['custom_domains'] must be JSON array",
                req.proxy_name
            ))
        })?;

    if custom_domains.is_empty() {
        return Err(LinkerError::Proxy(format!(
            "HTTP proxy '{}': at least one custom_domain required",
            req.proxy_name
        )));
    }

    for domain in &custom_domains {
        routes
            .add(
                domain,
                RouteEntry {
                    session_id,
                    proxy_name: req.proxy_name.clone(),
                    open_tx: open_tx.clone(),
                },
            )
            .await;
    }

    ensure_http_ingress_started(routes.clone(), dashboard).await;
    Ok(custom_domains[0].clone())
}

// ============================================================
// TCP/STCP/XTCP proxy: bind listener + spawn task
// ============================================================

async fn setup_proxy(
    session_id: u32,
    open_tx: OpenSender,
    req: &NewProxyRequest,
    dashboard: Option<DashboardState>,
) -> LinkerResult<u16> {
    let port_needed: u16 = req.config.get("remote_port").and_then(|s| s.parse().ok()).unwrap_or(0);

    let listener = if port_needed == 0 {
        TcpListener::bind("0.0.0.0:0").await?
    } else {
        match TcpListener::bind(("0.0.0.0", port_needed)).await {
            Ok(l) => l,
            // client 重连时旧会话可能还没回收，接管该端口后重试一次
            Err(_) if take_over_port(port_needed, session_id) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                match TcpListener::bind(("0.0.0.0", port_needed)).await {
                    Ok(l) => l,
                    Err(e) => {
                        return Err(LinkerError::Proxy(format!(
                            "port {} bind failed: {e}",
                            port_needed
                        )));
                    }
                }
            }
            Err(e) => {
                return Err(LinkerError::Proxy(format!("port {} bind failed: {e}", port_needed)));
            }
        }
    };
    let actual_port = listener.local_addr()?.port();
    if port_needed != 0 {
        set_port_owner(actual_port, session_id, &req.proxy_name);
    }

    let proxy_name = req.proxy_name.clone();
    let proxy_name_for_registry = proxy_name.clone();
    let handle = tokio::spawn(async move {
        proxy_listener_loop(listener, open_tx, session_id, proxy_name, dashboard).await;
    });

    register_proxy_task(session_id, proxy_name_for_registry, handle);

    Ok(actual_port)
}

async fn proxy_listener_loop(
    listener: TcpListener,
    open_tx: OpenSender,
    session_id: u32,
    proxy_name: String,
    dashboard: Option<DashboardState>,
) {
    // 每个 TCP proxy listener 最多同时处理 1024 个外部连接
    let conn_limit = Arc::new(tokio::sync::Semaphore::new(1024));
    info!(port = listener.local_addr().unwrap().port(), "TCP listener started (limit=1024)");
    loop {
        let (ext_stream, _peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                warn!("listener accept error: {e}");
                continue;
            }
        };
        // 禁用 Nagle：relay 双向流场景
        let _ = ext_stream.set_nodelay(true);

        // 限流：获取 permit，满了就 drop 连接
        let permit = match conn_limit.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                warn!(proxy = %proxy_name, "connection limit reached (1024), dropping");
                continue;
            }
        };

        let open_tx = open_tx.clone();
        let proxy_name = proxy_name.clone();
        let dashboard = dashboard.clone();
        tokio::spawn(async move {
            let _permit = permit; // 连接期间持有 permit，结束自动 drop 释放
            if let Err(e) =
                handle_external_connect(open_tx, session_id, &proxy_name, ext_stream, dashboard)
                    .await
            {
                warn!("external connect handler error: {e}");
            }
        });
    }
}

async fn handle_external_connect(
    open_tx: OpenSender,
    session_id: u32,
    proxy_name: &str,
    ext_stream: tokio::net::TcpStream,
    dashboard: Option<DashboardState>,
) -> LinkerResult<()> {
    let (req_tx, req_rx) = tokio::sync::oneshot::channel();
    open_tx.send(req_tx).await.map_err(|_| LinkerError::Yamux("driver gone".into()))?;
    let yamux_stream = req_rx
        .await
        .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
        .map_err(|e| LinkerError::Yamux(e.to_string()))?;

    let mut framed = FramedStream::new(yamux_stream);
    let conn_id = rand_con_id();
    let msg = Message {
        session_id,
        payload: Some(Payload::TcpReq(linkerd_protocol::TcpProxyRequest {
            connection_id: conn_id,
            target_proxy_name: proxy_name.to_string(),
            source_addr: ext_stream.peer_addr().map(|a| a.to_string()).unwrap_or_default(),
        })),
    };
    framed.send(&msg).await?;

    let ys = framed.into_inner();
    // ys = 客户端侧（隧道），ext_stream = 外部用户 → 外部→隧道计为入站
    let (ab, ba) = relay_with_stats(ys, ext_stream, dashboard, proxy_name, false).await?;
    info!(bytes_in = ba, bytes_out = ab, proxy = %proxy_name, "relay closed");
    Ok(())
}

// ============================================================
// XTCP P2P Hole Punching Negotiation
//
// Server 作为中间人，在两条 yamux outbound stream 上协调 owner + visitor 做 UDP 打洞：
//   1. 给两边各开一条 yamux stream
//   2. 两边各 bind UDP socket + STUN 检测 + 尝试打洞对方的地址
//   3. Server 收集两边的 external_addr 交换给对方
//   4. 两边都 p2p_ready 即打洞成功
// ============================================================

async fn open_yamux_stream(open_tx: &OpenSender) -> LinkerResult<linkerd_yamux::YamuxStream> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver gone".into()))?;
    rx.await
        .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
        .map_err(|e| LinkerError::Yamux(e.to_string()))
}

/// 完整 XTCP P2P 协商。返回 `Ok(true)` 表示 owner + visitor 都打洞成功。
/// 失败时 owner/visitor 的 UDP socket 由 client 端自己清理。
///
/// 所有 early return 路径都会 drop 已创建的 yamux negotiation streams,
/// client 侧的 `framed.recv()` 会立即收到 EOF 退出循环, 不会傻等自己的 deadline.
async fn run_xtcp_p2p_negotiation(
    visitor_open_tx: OpenSender,
    owner_open_tx: Option<OpenSender>,
    owner_ext_addr: String,
) -> LinkerResult<bool> {
    use tokio::time::Duration;

    let owner_open_tx = match owner_open_tx {
        Some(tx) => tx,
        None => return Ok(false),
    };

    // 每步 3s timeout — 必须小于 client 侧 5s deadline, 这样 server 先超时 drop stream → client 立即 EOF
    let timeout = Duration::from_secs(3);

    // --- Step 1: 开两条 yamux outbound stream ---
    let owner_stream = match tokio::time::timeout(timeout, open_yamux_stream(&owner_open_tx)).await
    {
        Ok(Ok(s)) => s,
        _ => return Ok(false),
    };
    let visitor_stream =
        match tokio::time::timeout(timeout, open_yamux_stream(&visitor_open_tx)).await {
            Ok(Ok(s)) => s,
            _ => return Ok(false),
        };

    // --- Step 2: 发初始 P2pRequest ---
    let mut owner_framed = FramedStream::new(owner_stream);
    let mut visitor_framed = FramedStream::new(visitor_stream);

    // Owner 这边暂时不知道 visitor 的 external_addr，先让它做 NAT 检测 + bind
    let owner_init = Message {
        session_id: 0,
        payload: Some(Payload::XtcpP2pReq(linkerd_protocol::XtcpP2pRequest {
            role: "owner".into(),
            target_addr: String::new(),
            bind_port: 0,
        })),
    };
    // Visitor 知道 owner 的 external_addr → 直接打洞
    let visitor_init = Message {
        session_id: 0,
        payload: Some(Payload::XtcpP2pReq(linkerd_protocol::XtcpP2pRequest {
            role: "visitor".into(),
            target_addr: owner_ext_addr,
            bind_port: 0,
        })),
    };
    let _ = owner_framed.send(&owner_init).await;
    let _ = visitor_framed.send(&visitor_init).await;

    // --- Step 3: 等 visitor 的 P2pResponse → 拿到 visitor 的 external_addr ---
    let visitor_resp = match tokio::time::timeout(timeout, visitor_framed.recv::<Message>()).await {
        Ok(Ok(Message { payload: Some(Payload::XtcpP2pResp(r)), .. })) => r,
        _ => return Ok(false),
    };

    // --- Step 4: 把 visitor 的 external_addr 告诉 owner，让它也打洞 ---
    let owner_second = Message {
        session_id: 0,
        payload: Some(Payload::XtcpP2pReq(linkerd_protocol::XtcpP2pRequest {
            role: "owner".into(),
            target_addr: visitor_resp.external_addr.clone(),
            bind_port: 0,
        })),
    };
    let _ = owner_framed.send(&owner_second).await;

    // --- Step 5: 等 owner 的 P2pResponse ---
    let owner_resp = match tokio::time::timeout(timeout, owner_framed.recv::<Message>()).await {
        Ok(Ok(Message { payload: Some(Payload::XtcpP2pResp(r)), .. })) => r,
        _ => return Ok(false),
    };

    let both_ready = visitor_resp.p2p_ready && owner_resp.p2p_ready;
    info!(
        visitor_p2p_ready = visitor_resp.p2p_ready,
        owner_p2p_ready = owner_resp.p2p_ready,
        visitor_ext = %visitor_resp.external_addr,
        owner_ext = %owner_resp.external_addr,
        "xtcp P2P negotiation result"
    );

    Ok(both_ready)
}

// ============================================================
// STCP Visitor: visitor yamux → match secret → owner yamux → relay
// ============================================================

async fn handle_stcp_visitor(
    visitor_open_tx: OpenSender,
    stcp_registry: StcpRegistry,
    visitor_session_id: u32,
    req: &StcpProxyRequest,
    dashboard: Option<DashboardState>,
) -> LinkerResult<()> {
    let entry = stcp_registry
        .read()
        .await
        .get(&format!("{}:{}", req.target_proxy_name, req.secret_key))
        .cloned()
        .ok_or_else(|| {
            warn!(proxy = %req.target_proxy_name, "stcp visitor: no matching owner");
            LinkerError::Proxy(format!("no owner registered for proxy {}", req.target_proxy_name))
        })?;

    let proxy_name = req.target_proxy_name.clone();

    info!(
        visitor_session_id,
        owner_session_id = entry.owner_session_id,
        proxy = %proxy_name,
        "stcp matched — opening streams"
    );

    // 1. visitor yamux outbound stream
    let visitor_stream = open_yamux_stream(&visitor_open_tx).await?;

    // 2. owner yamux outbound stream（用已有的 entry.open_tx）
    let owner_stream = open_yamux_stream(&entry.open_tx).await.map_err(|e| {
        warn!("stcp: owner stream open failed (visitor stream will also close): {e}");
        e
    })?;

    // 关键：open outbound 后立即写数据，触发 TCP READABLE 让对方 poll_next_inbound 前进
    use tokio::io::AsyncWriteExt;
    let mut visitor_stream = visitor_stream;
    let mut owner_stream = owner_stream;
    let _ = visitor_stream.write_all(b"STCP_INIT").await;
    let _ = owner_stream.write_all(b"STCP_INIT").await;

    // 3. 在 owner stream 上发 StcpReq 告诉 owner 有请求
    let mut framed = FramedStream::new(owner_stream);
    let msg = Message {
        session_id: entry.owner_session_id,
        payload: Some(Payload::StcpReq(StcpProxyRequest {
            connection_id: req.connection_id.max(1),
            target_proxy_name: proxy_name.clone(),
            secret_key: String::new(), // owner 不需要 secret_key
        })),
    };
    framed.send(&msg).await.map_err(|e| {
        warn!("stcp: owner stcp_req send failed, both streams closing: {e}");
        e
    })?;

    // 4. relay visitor ↔ owner
    let ys = framed.into_inner();
    tokio::spawn(async move {
        // visitor = 外部访问方 → visitor→owner 计为入站
        match relay_with_stats(visitor_stream, ys, dashboard, &proxy_name, true).await {
            Ok((ab, ba)) => {
                info!(bytes_in = ab, bytes_out = ba, "stcp relay closed");
            }
            Err(e) => warn!("stcp relay error: {e}"),
        }
    });

    Ok(())
}

// ============================================================
// UDP proxy: bind UdpSocket + per-session bidirectional relay
//
// 架构:
//   主 UDP listener loop:
//     socket.recv_from → 根据 src_addr 查/建 session → 塞进 per-session channel
//     GC idle sessions (60s 无流量)
//
//   每个活跃 session 有一个独立 task:
//     channel.recv() → length-prefix + packet → yamux stream.write
//     yamux stream.read_length_prefixed() → socket.send_to(src_addr)
// ============================================================

async fn setup_udp_proxy(
    session_id: u32,
    open_tx: OpenSender,
    udp_registry: Option<UdpProxyRegistry>,
    req: &NewProxyRequest,
    dashboard: Option<DashboardState>,
) -> LinkerResult<u16> {
    let port_needed: u16 = req.config.get("remote_port").and_then(|s| s.parse().ok()).unwrap_or(0);

    let bind_addr =
        if port_needed == 0 { "0.0.0.0:0".to_string() } else { format!("0.0.0.0:{port_needed}") };

    let socket = UdpSocket::bind(&bind_addr).await?;
    let actual_port = socket.local_addr()?.port();
    let proxy_name = req.proxy_name.clone();
    let socket = Arc::new(socket);

    // 注册到全局 UDP proxy registry
    if let Some(reg) = udp_registry {
        let key = format!("{}:{}", session_id, proxy_name);
        reg.write()
            .await
            .insert(key, UdpProxyEntry { open_tx: open_tx.clone(), socket: Some(socket.clone()) });
    }

    // 启动 UDP listener task
    let open_tx = open_tx.clone();
    let proxy_name = req.proxy_name.clone();
    let proxy_name_for_registry = proxy_name.clone();
    let socket_clone = socket.clone();
    let handle = tokio::spawn(async move {
        run_udp_proxy_listener(
            session_id,
            open_tx,
            proxy_name,
            socket_clone,
            actual_port,
            dashboard,
        )
        .await;
    });

    register_proxy_task(session_id, proxy_name_for_registry, handle);

    Ok(actual_port)
}

type UdpSession = (mpsc::UnboundedSender<Vec<u8>>, tokio::task::JoinHandle<()>, std::time::Instant);

async fn run_udp_proxy_listener(
    session_id: u32,
    open_tx: OpenSender,
    proxy_name: String,
    socket: Arc<UdpSocket>,
    actual_port: u16,
    dashboard: Option<DashboardState>,
) {
    info!(port = actual_port, "UDP listener started for {}", proxy_name);

    // session_map: src_addr_str → (inbound_tx, task_handle, last_seen)
    let mut session_map: HashMap<String, UdpSession> = HashMap::new();

    let udp_idle_timeout = std::time::Duration::from_secs(60);
    let gc_interval = std::time::Duration::from_secs(30);
    let mut buf = vec![0u8; 65535];

    loop {
        tokio::select! {
            _ = tokio::time::sleep(gc_interval) => {
                // GC idle sessions
                let before = session_map.len();
                session_map.retain(|src, (_, handle, last_seen)| {
                    let alive = last_seen.elapsed() < udp_idle_timeout && !handle.is_finished();
                    if !alive {
                        info!(src = %src, proxy = %proxy_name, "UDP session cleaning up");
                    }
                    alive
                });
                if session_map.len() < before {
                    info!(proxy = %proxy_name, idle_removed = before - session_map.len(), "UDP session GC done");
                }
            }
            recv_res = socket.recv_from(&mut buf) => {
                let (n, src) = match recv_res {
                    Ok(v) => v,
                    Err(e) => {
                        warn!("UDP recv error: {e}");
                        continue;
                    }
                };
                let src_str = src.to_string();
                info!(src = %src_str, proxy = %proxy_name, "UDP packet {} bytes", n);

                // 查 / 新建会话
                if !session_map.contains_key(&src_str) {
                    match create_udp_session(
                        session_id,
                        proxy_name.clone(),
                        open_tx.clone(),
                        src,
                        socket.clone(),
                        dashboard.clone(),
                    )
                    .await
                    {
                        Ok((tx, handle)) => {
                            session_map
                                .insert(src_str.clone(), (tx, handle, std::time::Instant::now()));
                        }
                        Err(e) => {
                            warn!(src = %src_str, "UDP session create failed: {e}");
                            continue;
                        }
                    }
                }

                // 转发数据到 per-session task
                if let Some((tx, _, last_seen)) = session_map.get_mut(&src_str) {
                    *last_seen = std::time::Instant::now();
                    if tx.send(buf[..n].to_vec()).is_err() {
                        // session task 已退出，清理掉
                        session_map.remove(&src_str);
                    }
                }
            }
        }
    }
}

/// 新建 UDP session: 开 yamux outbound stream + 发 UdpReq + spawn 双向 relay task
async fn create_udp_session(
    session_id: u32,
    proxy_name: String,
    open_tx: OpenSender,
    src_addr: std::net::SocketAddr,
    socket: Arc<UdpSocket>,
    dashboard: Option<DashboardState>,
) -> LinkerResult<(mpsc::UnboundedSender<Vec<u8>>, tokio::task::JoinHandle<()>)> {
    // 开 yamux stream
    let (req_tx, req_rx) = tokio::sync::oneshot::channel();
    if open_tx.send(req_tx).await.is_err() {
        return Err(LinkerError::Yamux("driver gone".into()));
    }
    let yamux_stream = req_rx
        .await
        .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
        .map_err(|e| LinkerError::Yamux(e.to_string()))?;

    // 发 UdpReq 给 client
    let mut framed = FramedStream::new(yamux_stream);
    let conn_id = rand_con_id();
    let msg = Message {
        session_id,
        payload: Some(Payload::UdpReq(linkerd_protocol::UdpProxyRequest {
            connection_id: conn_id,
            target_proxy_name: proxy_name.clone(),
            source_addr: src_addr.to_string(),
        })),
    };
    framed.send(&msg).await?;
    let ys = framed.into_inner();

    // 建立 channel + spawn 双向 relay task
    let (inbound_tx, inbound_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let src_str = src_addr.to_string();
    let stats_proxy_name = proxy_name.clone();
    let handle = tokio::spawn(async move {
        run_udp_session_relay(ys, inbound_rx, socket, src_addr, dashboard, stats_proxy_name).await;
    });

    info!(src = %src_str, "UDP session created");
    Ok((inbound_tx, handle))
}

/// 单个 UDP session 的双向 relay:
///   inbound_rx.recv() → yamux.write(length-prefixed raw datagram)
///   yamux.read(length-prefixed) → socket.send_to(src_addr)
///
/// 协议: 每个 datagram = 4 字节 big-endian len + payload
async fn run_udp_session_relay(
    mut yamux_stream: linkerd_yamux::YamuxStream,
    mut inbound_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    socket: Arc<UdpSocket>,
    src_addr: std::net::SocketAddr,
    dashboard: Option<DashboardState>,
    proxy_name: String,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut ticker = tokio::time::interval(std::time::Duration::from_secs(1));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // 未上报的字节：入站 = 外部 → 隧道，出站 = 隧道 → 外部
    let mut pending_in: u64 = 0;
    let mut pending_out: u64 = 0;

    loop {
        tokio::select! {
            // 每秒把增量流量刷进 Dashboard，长连接也能实时看到
            _ = ticker.tick() => {
                if let Some(d) = &dashboard {
                    if pending_in > 0 || pending_out > 0 {
                        d.add_relay_bytes(&proxy_name, pending_in, pending_out).await;
                        pending_in = 0;
                        pending_out = 0;
                    }
                }
            }
            // 方向 A: 外部 UDP datagram → yamux
            maybe_packet = inbound_rx.recv() => {
                match maybe_packet {
                    Some(packet) => {
                        let len = (packet.len() as u32).to_be_bytes();
                        if yamux_stream.write_all(&len).await.is_err()
                            || yamux_stream.write_all(&packet).await.is_err()
                            || yamux_stream.flush().await.is_err()
                        {
                            warn!("UDP session: yamux write failed, closing");
                            break;
                        }
                        pending_in += packet.len() as u64;
                    }
                    None => break, // channel closed
                }
            }
            // 方向 B: yamux → 外部 UDP send_to
            read_res = async {
                // 先读 4 字节长度前缀
                let mut len_buf = [0u8; 4];
                yamux_stream.read_exact(&mut len_buf).await?;
                let len = u32::from_be_bytes(len_buf) as usize;
                // 读 payload
                let mut payload = vec![0u8; len];
                yamux_stream.read_exact(&mut payload).await?;
                Ok::<_, std::io::Error>(payload)
            } => {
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
                            info!("UDP session: yamux stream closed");
                        } else {
                            warn!("UDP session: yamux read error: {e}");
                        }
                        break;
                    }
                }
            }
        }
    }

    // 收尾：补齐最后一次 tick 之后的字节
    if let Some(d) = &dashboard {
        if pending_in > 0 || pending_out > 0 {
            d.add_relay_bytes(&proxy_name, pending_in, pending_out).await;
        }
    }

    info!(src = %src_addr, "UDP session relay finished");
}

// ============================================================
// Client 主动开的 inbound stream 处理
//
// 这些 stream 不是 control stream，而是 Client 主动 open 的 yamux outbound
// （Server 侧变成 inbound）。典型场景：SOCKS 出站代理。
// 读到第一个消息，根据 Payload 类型分发到对应 handler。
// ============================================================

async fn handle_client_inbound_stream(
    stream: linkerd_yamux::YamuxStream,
    dashboard: Option<DashboardState>,
) -> LinkerResult<()> {
    let mut framed = linkerd_protocol::framed::FramedStream::new(stream);
    let msg: Message = framed.recv().await?;

    match msg.payload {
        Some(Payload::SocksReq(req)) => {
            // 注意：要把 framed 里的 stream 取出来传给 handle_socks_request
            // handle_socks_request 会自己重新 framed 写 SocksResponse
            linkerd_proxy_socks::handle_socks_request(framed.into_inner(), req, dashboard).await
        }
        _ => {
            warn!(kind = ?msg.payload, "inbound stream with unknown payload, closing");
            Ok(())
        }
    }
}

fn rand_con_id() -> u64 {
    // 纯 AtomicU64 递增作为 connection_id，不依赖 SystemTime（避免 NTP 回拨导致重复）
    static CTR: AtomicU64 = AtomicU64::new(0);
    CTR.fetch_add(1, Ordering::Relaxed) + 1
}

// ---- Tests ----

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_protocol::{HandshakeRequest, Heartbeat};
    use linkerd_proxy_tcp::relay;
    use linkerd_yamux::{YamuxClientConnection, YamuxServerConnection};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio::time::Duration;

    #[tokio::test]
    async fn test_handshake_and_heartbeat() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = Some("test-token".to_string());

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            handle_session(yamux, token.as_deref(), None, None, None, None).await
        });

        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut yamux_client = YamuxClientConnection::new(tcp);

        let control_stream = yamux_client.open_stream().await.unwrap();
        let mut framed = FramedStream::new(control_stream);

        framed
            .send(&HandshakeRequest {
                version: "test".into(),
                token: "test-token".into(),
                client_id: "c1".into(),
                capabilities: vec![],
            })
            .await
            .unwrap();

        let resp: HandshakeResponse = framed.recv().await.unwrap();
        assert!(resp.error.is_empty());

        framed
            .send(&Message {
                session_id: resp.session_id,
                payload: Some(Payload::Heartbeat(Heartbeat { timestamp: 1 })),
            })
            .await
            .unwrap();

        let ack: Message = framed.recv().await.unwrap();
        assert!(matches!(ack.payload, Some(Payload::HeartbeatAck(_))));

        let _ = yamux_client.close().await;
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }

    #[tokio::test]
    async fn test_tcp_relay_echo() {
        let echo_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo_listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = echo_listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    loop {
                        let n = stream.read(&mut buf).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        stream.write_all(&buf[..n]).await.unwrap();
                    }
                });
            }
        });

        let ym_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ym_addr = ym_listener.local_addr().unwrap();
        let token = Some("secret".to_string());

        let (accept_tx, mut accept_rx) = mpsc::channel(1);

        let server_task = tokio::spawn(async move {
            let (stream, _) = ym_listener.accept().await.unwrap();
            let mut yamux = YamuxServerConnection::new(stream);
            let ctrl = yamux.accept_stream().await.unwrap();
            let mut framed = FramedStream::new(ctrl);
            let hs: HandshakeRequest = framed.recv().await.unwrap();
            let sid = if token.as_deref() == Some(hs.token.as_str()) { 42 } else { 0 };
            framed
                .send(&HandshakeResponse {
                    session_id: sid,
                    server_capabilities: vec![],
                    error: String::new(),
                })
                .await
                .unwrap();
            accept_tx.send((yamux, sid)).await.unwrap();
        });

        let tcp = tokio::net::TcpStream::connect(ym_addr).await.unwrap();
        let mut yamux_client = YamuxClientConnection::new(tcp);
        let ctrl = yamux_client.open_stream().await.unwrap();
        let mut framed = FramedStream::new(ctrl);
        framed
            .send(&HandshakeRequest {
                version: "t".into(),
                token: "secret".into(),
                client_id: "c".into(),
                capabilities: vec![],
            })
            .await
            .unwrap();
        let resp: HandshakeResponse = framed.recv().await.unwrap();
        assert_eq!(resp.session_id, 42);

        let (yamux_server, _) = accept_rx.recv().await.unwrap();
        let open_tx = yamux_server.open_tx();

        // 重新开 stream 做干净测试
        let (req_tx2, req_rx2) = tokio::sync::oneshot::channel();
        open_tx.send(req_tx2).await.unwrap();
        let mut s2 = req_rx2.await.unwrap().unwrap();
        s2.write_all(b"DRAIN").await.unwrap();
        let c2 = yamux_client.accept_stream().await.unwrap();

        let ec2 = tokio::net::TcpStream::connect(echo_addr).await.unwrap();
        let _h = tokio::spawn(async move { relay(c2, ec2).await });

        use tokio::io::AsyncReadExt;
        let mut buf = [0u8; 4096];
        let _ = tokio::time::timeout(Duration::from_millis(500), s2.read(&mut buf)).await;

        s2.write_all(b"HELLO").await.unwrap();
        let mut buf2 = [0u8; 5];
        let read = tokio::time::timeout(Duration::from_secs(2), s2.read(&mut buf2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf2[..read], b"HELLO", "echo round-trip failed");

        let _ = yamux_server.close().await;
        let _ = yamux_client.close().await;
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }
}
