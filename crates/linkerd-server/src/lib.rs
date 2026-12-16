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
use std::sync::atomic::{AtomicU32, Ordering};

use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::{Notify, RwLock, mpsc};
use tracing::{error, info, warn};

use linkerd_config::server::ServerConfig;
use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    HandshakeRequest, HandshakeResponse, HeartbeatAck, Message, NewProxyRequest, NewProxyResponse,
    StcpProxyRequest,
};
use linkerd_proxy_http::{HttpRouteTableV2, RouteEntry};
use linkerd_yamux::YamuxServerConnection;

use linkerd_proxy_tcp::relay;
use linkerd_proxy_xtcp::NatType;

static SESSION_COUNTER: AtomicU32 = AtomicU32::new(1);

// ---- 全局 XTCP NAT registry (LazyLock) ----
static XTCP_NAT_REGISTRY: std::sync::LazyLock<RwLock<HashMap<String, (String, String)>>> =
    std::sync::LazyLock::new(|| RwLock::new(HashMap::new()));

/// HTTP ingress 默认监听端口 (所有 HTTP proxy 共享)
const DEFAULT_HTTP_INGRESS_PORT: u16 = 8080;

/// UDP 默认会话超时 (秒)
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

        loop {
            tokio::select! {
                _ = shutdown.notified() => {
                    info!("shutdown signal received, stopping accept loop");
                    break;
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
        let msg = tokio::select! {
            r = framed.recv::<Message>() => r,
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => continue,
        };

        let msg = match msg {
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
                    handle_stcp_visitor(open_tx.clone(), reg, session_id, &req).await;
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
                    handle_stcp_visitor(
                        open_tx.clone(),
                        reg,
                        session_id,
                        &StcpProxyRequest {
                            connection_id: 0,
                            target_proxy_name: proxy_name,
                            secret_key,
                        },
                    )
                    .await;
                }
            }
            Payload::XtcpNatResp(resp) => {
                // Owner client 主动做 NAT 检测后上报结果
                // 或者 server 通知 owner 做，owner 上报回来
                let key = resp.proxy_name.clone();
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
                let resp = Message {
                    session_id,
                    payload: Some(Payload::CloseProxyResp(linkerd_protocol::CloseProxyResponse {
                        success: true,
                        error: String::new(),
                    })),
                };
                framed.send(&resp).await?;
                info!(name = %req.proxy_name, "proxy close ack");
            }
            other => {
                info!(kind = ?other, "received message (not yet handled)");
            }
        }
    }

    // session 结束 → 清理 registry
    if let Some(reg) = stcp_registry.clone() {
        reg.write().await.retain(|_, e| e.owner_session_id != session_id);
    }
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
) -> LinkerResult<(bool, u16, String, String)> {
    let ptype = req.proxy_type.to_lowercase();

    match ptype.as_str() {
        "http" => {
            let domain = register_http_proxy(session_id, open_tx.clone(), http_routes, req).await?;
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
        "udp" => {
            let port = setup_udp_proxy(session_id, open_tx.clone(), udp_registry, req).await?;
            Ok((true, port, String::new(), String::new()))
        }
        "tcp" | _ => {
            let port = setup_proxy(session_id, open_tx.clone(), req).await?;
            Ok((true, port, String::new(), String::new()))
        }
    }
}

// ============================================================
// HTTP proxy (共享 ingress + Host 路由)
// ============================================================

static HTTP_INGRESS_STARTED: std::sync::OnceLock<tokio::sync::Mutex<bool>> =
    std::sync::OnceLock::new();

fn get_ingress_started() -> &'static tokio::sync::Mutex<bool> {
    HTTP_INGRESS_STARTED.get_or_init(|| tokio::sync::Mutex::new(false))
}

async fn ensure_http_ingress_started(routes: HttpRouteTableV2) {
    let mut started = get_ingress_started().lock().await;
    if *started {
        return;
    }
    *started = true;

    let addr = format!("0.0.0.0:{DEFAULT_HTTP_INGRESS_PORT}");
    info!("🚀 starting HTTP ingress on {addr}");
    tokio::spawn(async move {
        if let Err(e) = linkerd_proxy_http::start_http_ingress(&addr, routes).await {
            error!("HTTP ingress error: {e}");
        }
    });
}

async fn register_http_proxy(
    session_id: u32,
    open_tx: OpenSender,
    http_routes: Option<HttpRouteTableV2>,
    req: &NewProxyRequest,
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

    ensure_http_ingress_started(routes.clone()).await;
    Ok(custom_domains[0].clone())
}

// ============================================================
// TCP/STCP/XTCP proxy: bind listener + spawn task
// ============================================================

async fn setup_proxy(
    session_id: u32,
    open_tx: OpenSender,
    req: &NewProxyRequest,
) -> LinkerResult<u16> {
    let port_needed: u16 = req.config.get("remote_port").and_then(|s| s.parse().ok()).unwrap_or(0);

    let listener = if port_needed == 0 {
        TcpListener::bind("0.0.0.0:0").await?
    } else {
        match TcpListener::bind(("0.0.0.0", port_needed)).await {
            Ok(l) => l,
            Err(e) => {
                return Err(LinkerError::Proxy(format!("port {} bind failed: {e}", port_needed)));
            }
        }
    };
    let actual_port = listener.local_addr()?.port();

    let proxy_name = req.proxy_name.clone();
    tokio::spawn(async move {
        proxy_listener_loop(listener, open_tx, session_id, proxy_name).await;
    });

    Ok(actual_port)
}

async fn proxy_listener_loop(
    listener: TcpListener,
    open_tx: OpenSender,
    session_id: u32,
    proxy_name: String,
) {
    info!(port = listener.local_addr().unwrap().port(), "TCP listener started");
    loop {
        let (ext_stream, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                warn!("listener accept error: {e}");
                continue;
            }
        };

        let open_tx = open_tx.clone();
        let proxy_name = proxy_name.clone();
        tokio::spawn(async move {
            if let Err(e) =
                handle_external_connect(open_tx, session_id, &proxy_name, ext_stream).await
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
    let (ab, ba) = relay(ys, ext_stream).await?;
    info!(bytes_in = ab, bytes_out = ba, proxy = %proxy_name, "relay closed");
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

    let timeout = Duration::from_secs(5);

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
) {
    let entry = match stcp_registry
        .read()
        .await
        .get(&format!("{}:{}", req.target_proxy_name, req.secret_key))
        .cloned()
    {
        Some(e) => e,
        None => {
            warn!(
                proxy = %req.target_proxy_name,
                "stcp visitor: no matching owner for this secret_key"
            );
            return;
        }
    };

    info!(
        visitor_session_id,
        owner_session_id = entry.owner_session_id,
        proxy = %req.target_proxy_name,
        "stcp matched — opening streams"
    );

    // 1. 从 visitor yamux 开 outbound stream (relay 用)
    let (vtx, vrx) = tokio::sync::oneshot::channel();
    if visitor_open_tx.send(vtx).await.is_err() {
        warn!("stcp visitor: driver gone");
        return;
    }
    let mut visitor_stream = match vrx.await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            warn!("stcp visitor: yamux error {e}");
            return;
        }
        Err(_) => {
            warn!("stcp visitor: driver dropped");
            return;
        }
    };
    // 关键：open outbound 后立即写数据，触发 TCP READABLE 让对方 poll_next_inbound 前进
    use tokio::io::AsyncWriteExt;
    let _ = visitor_stream.write_all(b"STCP_INIT").await;

    // 2. 从 owner yamux 开 outbound stream
    let (otx, orx) = tokio::sync::oneshot::channel();
    if entry.open_tx.send(otx).await.is_err() {
        warn!("stcp: owner driver gone");
        return;
    }
    let mut owner_stream = match orx.await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            warn!("stcp owner: yamux error {e}");
            return;
        }
        Err(_) => {
            warn!("stcp: owner driver dropped");
            return;
        }
    };
    let _ = owner_stream.write_all(b"STCP_INIT").await;

    // 3. 在 owner stream 上发 StcpReq 告诉 owner 有请求
    let mut framed = FramedStream::new(owner_stream);
    let msg = Message {
        session_id: entry.owner_session_id,
        payload: Some(Payload::StcpReq(StcpProxyRequest {
            connection_id: req.connection_id.max(1),
            target_proxy_name: req.target_proxy_name.clone(),
            secret_key: String::new(), // owner 不需要 secret_key
        })),
    };
    if let Err(e) = framed.send(&msg).await {
        warn!("stcp: owner stcp_req send failed: {e}");
        return;
    }

    // 4. relay visitor ↔ owner
    let ys = framed.into_inner();
    tokio::spawn(async move {
        match relay(visitor_stream, ys).await {
            Ok((ab, ba)) => info!(bytes_in = ab, bytes_out = ba, "stcp relay closed"),
            Err(e) => warn!("stcp relay error: {e}"),
        }
    });
}

// ============================================================
// UDP proxy: bind UdpSocket + session map
// ============================================================

async fn setup_udp_proxy(
    session_id: u32,
    open_tx: OpenSender,
    udp_registry: Option<UdpProxyRegistry>,
    req: &NewProxyRequest,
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
    let socket_clone = socket.clone();
    tokio::spawn(async move {
        info!(port = actual_port, "UDP listener started for {}", proxy_name);
        let mut buf = vec![0u8; 65535];
        let socket = socket_clone;
        let mut session_map: HashMap<String, linkerd_yamux::YamuxStream> = HashMap::new();

        loop {
            let (n, src) = match socket.recv_from(&mut buf).await {
                Ok(v) => v,
                Err(e) => {
                    warn!("UDP recv error: {e}");
                    continue;
                }
            };
            let src_str = src.to_string();
            info!(src = %src_str, proxy = %proxy_name, "UDP packet {} bytes", n);

            // 查会话
            if !session_map.contains_key(&src_str) {
                // 新开 yamux outbound stream + 发 UdpReq 给 client
                let (req_tx, req_rx) = tokio::sync::oneshot::channel();
                if open_tx.send(req_tx).await.is_err() {
                    warn!("UDP: yamux driver gone");
                    break;
                }
                let mut yamux_stream = match req_rx.await {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => {
                        warn!("UDP: yamux error {e}");
                        continue;
                    }
                    Err(_) => {
                        warn!("UDP: driver dropped");
                        break;
                    }
                };
                use tokio::io::AsyncWriteExt;
                let _ = yamux_stream.write_all(b"UDP_INIT").await;

                let mut framed = FramedStream::new(yamux_stream);
                let conn_id = rand_con_id();
                let msg = Message {
                    session_id,
                    payload: Some(Payload::UdpReq(linkerd_protocol::UdpProxyRequest {
                        connection_id: conn_id,
                        target_proxy_name: proxy_name.clone(),
                        source_addr: src_str.clone(),
                    })),
                };
                if framed.send(&msg).await.is_err() {
                    warn!("UDP: udp_req send failed");
                    continue;
                }

                let ys = framed.into_inner();
                session_map.insert(src_str.clone(), ys);
            }

            // 转发数据
            if let Some(stream) = session_map.get_mut(&src_str) {
                use tokio::io::AsyncWriteExt;
                // 先写长度 (4 bytes) + payload
                let len = (n as u32).to_be_bytes();
                if stream.write_all(&len).await.is_err()
                    || stream.write_all(&buf[..n]).await.is_err()
                {
                    warn!("UDP: yamux stream write failed, removing session");
                    session_map.remove(&src_str);
                }
            }
        }
    });

    Ok(actual_port)
}

fn rand_con_id() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let t = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0) as u64;
    static C: AtomicU32 = AtomicU32::new(0);
    (C.fetch_add(1, Ordering::Relaxed) as u64) << 32 | (t & 0xFFFF_FFFF)
}

// ---- Tests ----

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_protocol::{HandshakeRequest, Heartbeat};
    use linkerd_proxy_tcp::relay;
    use linkerd_yamux::{YamuxClientConnection, YamuxServerConnection};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

        let (mut yamux_server, _) = accept_rx.recv().await.unwrap();
        let open_tx = yamux_server.open_tx();

        // 重新开 stream 做干净测试
        let (req_tx2, req_rx2) = tokio::sync::oneshot::channel();
        open_tx.send(req_tx2).await.unwrap();
        let mut s2 = req_rx2.await.unwrap().unwrap();
        s2.write_all(b"DRAIN").await.unwrap();
        let mut c2 = yamux_client.accept_stream().await.unwrap();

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
