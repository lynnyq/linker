//! 单个 client 会话：握手 → proxy 注册 → 主循环 → 清理

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use linkerd_config::server::{DEFAULT_HTTP_INGRESS_PORT, ServerConfig};
use linkerd_config::transport::TransportMode;
use linkerd_core::net::EgressPolicy;
use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    CloseProxyResponse, HandshakeRequest, HandshakeResponse, HeartbeatAck, Message,
    NewProxyRequest, NewProxyResponse,
};
use linkerd_proxy_http::{HttpRouteTableV2, RouteEntry};
use linkerd_yamux::{YamuxServerConnection, YamuxStream};

use crate::http_ingress;
use crate::proxy;
use crate::registry::{OpenSender, Shared, new_shared};

/// 握手 / 打开数据流的超时
const SESSION_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const OPEN_STREAM_TIMEOUT: Duration = Duration::from_secs(15);

/// 会话参数（由 `Server` 填充；单测可直接用 `Default`）
#[derive(Clone)]
pub struct SessionOptions {
    pub token: Option<String>,
    pub http_routes: Option<HttpRouteTableV2>,
    pub dashboard: Option<DashboardState>,
    pub shared: Shared,
    pub http_bind_addr: String,
    pub http_ingress_port: u16,
    /// 控制流空闲超时（收不到任何控制消息/心跳即回收）
    pub idle_timeout: Duration,
    /// SOCKS 出站策略
    pub socks_policy: Option<EgressPolicy>,
    pub udp_session_limit: usize,
    pub udp_session_idle: Duration,
    /// 服务端实际支持的能力（proxy 类型 + transport），握手时回给 client
    pub capabilities: Vec<String>,
    /// 本会话实际使用的传输层（由 accept 路径决定，用于识别同客户端重连）
    pub transport: TransportMode,
}

impl Default for SessionOptions {
    fn default() -> Self {
        SessionOptions {
            token: None,
            http_routes: None,
            dashboard: None,
            shared: new_shared(),
            http_bind_addr: "0.0.0.0".into(),
            http_ingress_port: DEFAULT_HTTP_INGRESS_PORT,
            idle_timeout: Duration::from_secs(90),
            socks_policy: None,
            udp_session_limit: 1024,
            udp_session_idle: Duration::from_secs(60),
            capabilities: default_capabilities(),
            transport: TransportMode::Tcp,
        }
    }
}

impl SessionOptions {
    /// 从 server 配置构建（`Server::run` 用）
    pub fn from_config(
        config: &ServerConfig,
        shared: Shared,
        http_routes: HttpRouteTableV2,
        dashboard: DashboardState,
    ) -> LinkerResult<Self> {
        let policy =
            EgressPolicy::new(config.common.socks_deny_private, &config.common.socks_allowed_cidrs)
                .map_err(LinkerError::Config)?;
        Ok(SessionOptions {
            token: config.common.token.clone(),
            http_routes: Some(http_routes),
            dashboard: Some(dashboard),
            shared,
            http_bind_addr: config.common.bind_addr.clone(),
            http_ingress_port: config.common.effective_http_ingress_port(),
            idle_timeout: config.common.effective_session_idle_timeout(),
            socks_policy: Some(policy),
            udp_session_limit: config.common.effective_udp_session_limit(),
            udp_session_idle: config.common.effective_udp_session_idle(),
            capabilities: default_capabilities(),
            // 实际传输层由 `Server::run` 按 accept 路径覆盖
            transport: TransportMode::Tcp,
        })
    }
}

/// 会话内共享的上下文（主循环与各 proxy task 共用）
#[derive(Clone)]
pub(crate) struct SessionCtx {
    pub session_id: u32,
    pub client_id: String,
    pub dashboard: Option<DashboardState>,
    pub shared: Shared,
    pub http_routes: Option<HttpRouteTableV2>,
    pub http_bind_addr: String,
    pub http_ingress_port: u16,
    pub socks_policy: Option<EgressPolicy>,
    pub udp_session_limit: usize,
    pub udp_session_idle: Duration,
    /// 本会话实际使用的传输层
    pub transport: TransportMode,
    /// 本会话的取消信号：被同一客户端的新连接顶替时由服务端主动触发
    pub cancel: CancellationToken,
    /// 本会话注册过的 socks proxy 名（用于校验 SocksReq 来源）
    pub socks_proxies: Arc<Mutex<HashSet<String>>>,
    pub open_tx: OpenSender,
}

pub async fn handle_session(
    mut yamux: YamuxServerConnection,
    opts: SessionOptions,
) -> LinkerResult<()> {
    // ---- 控制流 + 握手 ----
    let (mut control, hs_req) = tokio::time::timeout(SESSION_HANDSHAKE_TIMEOUT, async {
        let control_stream = yamux.accept_stream().await?;
        let mut framed = FramedStream::new(control_stream);
        let hs_req: HandshakeRequest = framed.recv().await?;
        Ok::<_, LinkerError>((framed, hs_req))
    })
    .await
    .map_err(|_| LinkerError::Connection("server handshake timeout".into()))??;

    info!(client_id = %hs_req.client_id, version = %hs_req.version, "handshake received");

    let auth_err = match (&opts.token, hs_req.token.as_str()) {
        (Some(expected), provided) if !ct_eq(expected, provided) => Some("invalid token"),
        _ => None,
    };
    if let Some(err) = auth_err {
        if let Some(d) = &opts.dashboard {
            d.inc_handshake_error();
        }
        metrics::counter!(linkerd_core::metrics::names::HANDSHAKE_ERRORS_TOTAL).increment(1);
        let resp = HandshakeResponse {
            session_id: 0,
            server_capabilities: vec![],
            error: err.to_string(),
        };
        control.send(&resp).await?;
        yamux.close().await;
        return Ok(());
    }

    let session_id = next_session_id();
    // 取消信号在握手响应之前登记：新会话抢先 claim 时旧会话能被立刻取消
    let cancel = CancellationToken::new();
    opts.shared.lock().expect("shared state poisoned").add_session(session_id, cancel.clone());

    let resp = HandshakeResponse {
        session_id,
        server_capabilities: opts.capabilities.clone(),
        error: String::new(),
    };
    if let Err(e) = control.send(&resp).await {
        opts.shared.lock().expect("shared state poisoned").remove_session(session_id);
        return Err(e);
    }
    info!(session_id, client_id = %hs_req.client_id, "handshake ok");

    if let Some(d) = &opts.dashboard {
        d.register_client(session_id, &hs_req.client_id).await;
        metrics::gauge!(linkerd_core::metrics::names::SERVER_CLIENTS_CONNECTED)
            .set(d.active_connections.load(std::sync::atomic::Ordering::Relaxed) as f64);
    }

    let ctx = SessionCtx {
        session_id,
        client_id: hs_req.client_id.clone(),
        dashboard: opts.dashboard.clone(),
        shared: opts.shared.clone(),
        http_routes: opts.http_routes.clone(),
        http_bind_addr: opts.http_bind_addr.clone(),
        http_ingress_port: opts.http_ingress_port,
        socks_policy: opts.socks_policy.clone(),
        udp_session_limit: opts.udp_session_limit,
        udp_session_idle: opts.udp_session_idle,
        transport: opts.transport,
        cancel,
        socks_proxies: Arc::new(Mutex::new(HashSet::new())),
        open_tx: yamux.open_tx(),
    };

    let reason = main_loop(&mut yamux, &mut control, &ctx, opts.idle_timeout).await;
    if let Some(reason) = reason {
        if reason == "idle" {
            metrics::counter!(linkerd_core::metrics::names::SESSION_IDLE_TIMEOUT_TOTAL)
                .increment(1);
        }
    }

    cleanup(&ctx).await;
    yamux.close().await;
    info!(session_id, client_id = %ctx.client_id, "session ended");
    Ok(())
}

/// 返回 `Some("idle")` 表示因空闲超时退出
async fn main_loop(
    yamux: &mut YamuxServerConnection,
    control: &mut FramedStream<YamuxStream>,
    ctx: &SessionCtx,
    idle_timeout: Duration,
) -> Option<&'static str> {
    let mut idle_deadline = tokio::time::Instant::now() + idle_timeout;

    loop {
        tokio::select! {
            _ = ctx.cancel.cancelled() => {
                // 同一客户端的新连接已接手 proxy：本会话是断线残留，立刻回收
                info!(session_id = ctx.session_id, client_id = %ctx.client_id,
                    "session superseded by a newer connection, closing");
                return Some("superseded");
            }
            _ = tokio::time::sleep_until(idle_deadline) => {
                warn!(session_id = ctx.session_id, timeout = ?idle_timeout,
                    "session idle timeout, closing (no heartbeat / control message)");
                return Some("idle");
            }
            msg_res = control.recv::<Message>() => {
                idle_deadline = tokio::time::Instant::now() + idle_timeout;
                let msg = match msg_res {
                    Ok(m) => m,
                    Err(e) => {
                        warn!(session_id = ctx.session_id, error = %e, "control stream closed");
                        return None;
                    }
                };
                if handle_control_message(control, ctx, msg).await.is_err() {
                    return None;
                }
            }
            inbound = yamux.accept_stream() => {
                match inbound {
                    Ok(stream) => {
                        let ctx = ctx.clone();
                        tokio::spawn(async move {
                            if let Err(e) = handle_client_inbound_stream(stream, ctx).await {
                                debug!(error = %e, "client inbound stream handler error");
                            }
                        });
                    }
                    Err(e) => {
                        debug!(session_id = ctx.session_id, error = %e, "yamux accept_stream closed");
                        return None;
                    }
                }
            }
        }
    }
}

async fn handle_control_message(
    control: &mut FramedStream<YamuxStream>,
    ctx: &SessionCtx,
    msg: Message,
) -> LinkerResult<()> {
    let Some(payload) = msg.payload else { return Ok(()) };
    match payload {
        Payload::Heartbeat(_) => {
            let ack = Message {
                session_id: ctx.session_id,
                payload: Some(Payload::HeartbeatAck(HeartbeatAck {
                    timestamp: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0),
                })),
            };
            control.send(&ack).await?;
        }
        Payload::NewProxyReq(req) => {
            let result = register_proxy(ctx, &req).await;
            let resp = match result {
                Ok((port, domain)) => NewProxyResponse {
                    success: true,
                    remote_port: port as u32,
                    custom_domain: domain,
                    error: String::new(),
                    request_id: req.request_id,
                    proxy_name: req.proxy_name.clone(),
                },
                Err(e) => {
                    warn!(session_id = ctx.session_id, proxy = %req.proxy_name, error = %e,
                        "proxy register failed");
                    NewProxyResponse {
                        success: false,
                        remote_port: 0,
                        custom_domain: String::new(),
                        error: e.to_string(),
                        request_id: req.request_id,
                        proxy_name: req.proxy_name.clone(),
                    }
                }
            };
            control
                .send(&Message {
                    session_id: ctx.session_id,
                    payload: Some(Payload::NewProxyResp(resp)),
                })
                .await?;
        }
        Payload::CloseProxyReq(req) => {
            close_proxy(ctx, &req.proxy_name);
            control
                .send(&Message {
                    session_id: ctx.session_id,
                    payload: Some(Payload::CloseProxyResp(CloseProxyResponse {
                        success: true,
                        error: String::new(),
                    })),
                })
                .await?;
        }
        Payload::XtcpNatResp(resp) => {
            let entry = crate::registry::NatEntry {
                nat_type: resp.nat_type.clone(),
                external_addr: resp.external_addr.clone(),
                session_id: ctx.session_id,
                proxy_name: resp.proxy_name.clone(),
            };
            ctx.shared.lock().expect("shared state poisoned").nat_set(
                &resp.proxy_name,
                &resp.secret_key,
                entry,
            );
            info!(proxy = %resp.proxy_name, nat = %resp.nat_type, ext = %resp.external_addr,
                "xtcp NAT report stored");
        }
        Payload::StcpReq(_) => {
            warn!(
                session_id = ctx.session_id,
                "StcpReq on control stream is ignored; STCP 走独立数据流"
            );
        }
        other => {
            debug!(session_id = ctx.session_id, kind = ?other, "unhandled control message");
        }
    }
    Ok(())
}

/// 注册 proxy，返回 (remote_port, custom_domain)
async fn register_proxy(ctx: &SessionCtx, req: &NewProxyRequest) -> LinkerResult<(u16, String)> {
    let ptype = req.proxy_type.to_lowercase();
    let role = req.config.get("role").map(|s| s.as_str()).unwrap_or("server");
    let stats_key =
        ctx.dashboard.as_ref().map(|_| DashboardState::proxy_key(ctx.session_id, &req.proxy_name));

    let (port, domain) = match ptype.as_str() {
        "http" => {
            let domain = register_http(ctx, req, stats_key.clone().unwrap_or_default()).await?;
            (ctx.http_ingress_port, domain)
        }
        "stcp" | "xtcp" => {
            let secret = require_secret(req)?;
            if role == "visitor" {
                // visitor 不在 server 侧注册 owner，也不暴露端口
                info!(proxy = %req.proxy_name, ptype = %ptype, "visitor proxy registered (no owner entry)");
            } else {
                proxy::stcp::register_owner(
                    &ctx.shared,
                    ctx.session_id,
                    &req.proxy_name,
                    &secret,
                    &ctx.open_tx,
                );
                info!(proxy = %req.proxy_name, ptype = %ptype, "owner proxy registered (no port exposed)");
            }
            (0, String::new())
        }
        "socks" => {
            ctx.socks_proxies.lock().await.insert(req.proxy_name.clone());
            info!(proxy = %req.proxy_name, "socks proxy registered (no port exposed)");
            (0, String::new())
        }
        "udp" => {
            let key = stats_key.unwrap_or_default();
            let port = proxy::udp::setup(proxy::udp::UdpProxyArgs {
                session_id: ctx.session_id,
                client_id: ctx.client_id.clone(),
                proxy_name: req.proxy_name.clone(),
                remote_port: parse_remote_port(req)?,
                open_tx: ctx.open_tx.clone(),
                dashboard: ctx.dashboard.clone(),
                stats_key: key,
                shared: ctx.shared.clone(),
                session_limit: ctx.udp_session_limit,
                session_idle: ctx.udp_session_idle,
                bind_addr: ctx.http_bind_addr.clone(),
            })
            .await?;
            (port, String::new())
        }
        "tcp" => {
            let key = stats_key.unwrap_or_default();
            let port = proxy::tcp::setup(proxy::tcp::TcpProxyArgs {
                session_id: ctx.session_id,
                client_id: ctx.client_id.clone(),
                proxy_name: req.proxy_name.clone(),
                remote_port: parse_remote_port(req)?,
                open_tx: ctx.open_tx.clone(),
                dashboard: ctx.dashboard.clone(),
                stats_key: key,
                shared: ctx.shared.clone(),
                bind_addr: ctx.http_bind_addr.clone(),
            })
            .await?;
            (port, String::new())
        }
        other => {
            return Err(LinkerError::Proxy(format!(
                "unknown proxy type '{other}' (supported: tcp/udp/http/stcp/xtcp/socks)"
            )));
        }
    };

    // 同一 client 的旧会话（重连残留）注册过同名同角色 proxy → 立刻回收它，
    // 避免客户端重启后「在线客户端 / proxy」统计里一直累加幽灵会话
    let superseded = ctx.shared.lock().expect("shared state poisoned").claim_proxy(
        ctx.session_id,
        &ctx.client_id,
        ctx.transport,
        &req.proxy_name,
        role,
    );
    if let Some(old_session) = superseded
        && let Some(token) =
            ctx.shared.lock().expect("shared state poisoned").session_cancel(old_session)
    {
        warn!(session_id = ctx.session_id, old_session, client_id = %ctx.client_id,
            proxy = %req.proxy_name, "reaping stale session of the same client");
        token.cancel();
    }

    if let Some(d) = &ctx.dashboard {
        d.register_proxy(ctx.session_id, &req.proxy_name, &ptype, port).await;
        metrics::gauge!(linkerd_core::metrics::names::SERVER_CLIENTS_CONNECTED)
            .set(d.active_connections.load(std::sync::atomic::Ordering::Relaxed) as f64);
    }
    Ok((port, domain))
}

fn require_secret(req: &NewProxyRequest) -> LinkerResult<String> {
    let secret = req.config.get("secret_key").cloned().unwrap_or_default();
    linkerd_proxy_stcp::validate_secret(&req.proxy_name, &secret)
        .map_err(|e| LinkerError::Proxy(e.to_string()))?;
    Ok(secret)
}

fn parse_remote_port(req: &NewProxyRequest) -> LinkerResult<u16> {
    match req.config.get("remote_port") {
        None => {
            Err(LinkerError::Proxy(format!("proxy '{}': remote_port is required", req.proxy_name)))
        }
        Some(s) => s.parse::<u16>().map_err(|e| {
            LinkerError::Proxy(format!(
                "proxy '{}': invalid remote_port '{}': {}",
                req.proxy_name, s, e
            ))
        }),
    }
}

async fn register_http(
    ctx: &SessionCtx,
    req: &NewProxyRequest,
    stats_key: String,
) -> LinkerResult<String> {
    if ctx.client_id.is_empty() {
        return Err(LinkerError::Proxy(format!(
            "HTTP proxy '{}': [common] client_id must be configured to prevent domain hijacking",
            req.proxy_name
        )));
    }
    let routes = ctx
        .http_routes
        .clone()
        .ok_or_else(|| LinkerError::Proxy("HTTP route table not available".into()))?;
    let domains = req
        .config
        .get("custom_domains")
        .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
        .ok_or_else(|| {
            LinkerError::Proxy(format!(
                "HTTP proxy '{}': config['custom_domains'] must be JSON array",
                req.proxy_name
            ))
        })?;
    if domains.is_empty() {
        return Err(LinkerError::Proxy(format!(
            "HTTP proxy '{}': at least one custom_domain required",
            req.proxy_name
        )));
    }

    for domain in &domains {
        routes
            .add(
                domain,
                RouteEntry {
                    session_id: ctx.session_id,
                    client_id: ctx.client_id.clone(),
                    proxy_name: req.proxy_name.clone(),
                    stats_key: stats_key.clone(),
                    open_tx: ctx.open_tx.clone(),
                },
            )
            .await
            .map_err(LinkerError::Proxy)?;
    }

    http_ingress::ensure_started(
        &ctx.shared,
        routes,
        ctx.dashboard.clone(),
        &ctx.http_bind_addr,
        ctx.http_ingress_port,
    )?;
    Ok(domains[0].clone())
}

fn close_proxy(ctx: &SessionCtx, proxy_name: &str) {
    // 1. abort listener（释放端口）
    if let Some(handle) =
        ctx.shared.lock().expect("shared state poisoned").take_task(ctx.session_id, proxy_name)
    {
        handle.abort();
    }
    // 2. HTTP 路由：只删本会话的这个 proxy
    if let Some(routes) = ctx.http_routes.clone() {
        let ctx = ctx.clone();
        let name = proxy_name.to_string();
        tokio::spawn(async move {
            routes.remove_by(ctx.session_id, &name).await;
        });
    }
    // 3. STCP owner + XTCP NAT + UDP 注册表 + proxy_claims
    let mut state = ctx.shared.lock().expect("shared state poisoned");
    state.stcp_remove_proxy(ctx.session_id, proxy_name);
    state.udp.remove(&format!("{}:{}", ctx.session_id, proxy_name));
    state.proxy_claims.retain(|key, sid| !(*sid == ctx.session_id && key.proxy_name == proxy_name));
    let keys: Vec<String> = state
        .xtcp_nat
        .iter()
        .filter(|(_, e)| e.session_id == ctx.session_id && e.proxy_name == proxy_name)
        .map(|(k, _)| k.clone())
        .collect();
    state.nat_remove_keys(&keys);
    drop(state);

    let socks = ctx.socks_proxies.clone();
    let name = proxy_name.to_string();
    tokio::spawn(async move {
        socks.lock().await.remove(&name);
    });
    info!(session_id = ctx.session_id, proxy = %proxy_name, "proxy closed");
}

async fn cleanup(ctx: &SessionCtx) {
    // listener task
    let tasks = ctx.shared.lock().expect("shared state poisoned").remove_session(ctx.session_id);
    for (name, handle) in tasks {
        handle.abort();
        info!(session_id = ctx.session_id, proxy = %name, "aborted listener");
    }

    if let Some(routes) = ctx.http_routes.clone() {
        let removed = routes.remove_by_session(ctx.session_id).await;
        if removed > 0 {
            info!(session_id = ctx.session_id, removed, "http routes cleaned up");
        }
    }

    let (stcp_keys, udp_removed) = {
        let mut state = ctx.shared.lock().expect("shared state poisoned");
        let stcp_keys = state.stcp_remove_session(ctx.session_id);
        state.nat_remove_keys(&stcp_keys);
        let prefix = format!("{}:", ctx.session_id);
        let before = state.udp.len();
        state.udp.retain(|k, _| !k.starts_with(&prefix));
        (stcp_keys.len(), before - state.udp.len())
    };
    if stcp_keys > 0 || udp_removed > 0 {
        info!(session_id = ctx.session_id, stcp_keys, udp_removed, "proxy registries cleaned up");
    }

    if let Some(d) = &ctx.dashboard {
        d.unregister_client(ctx.session_id).await;
        metrics::gauge!(linkerd_core::metrics::names::SERVER_CLIENTS_CONNECTED)
            .set(d.active_connections.load(std::sync::atomic::Ordering::Relaxed) as f64);
    }
}

/// 处理 client 主动打开的数据流（SOCKS / STCP / XTCP）
async fn handle_client_inbound_stream(stream: YamuxStream, ctx: SessionCtx) -> LinkerResult<()> {
    let mut framed = FramedStream::new(stream);
    let msg: Message = framed.recv().await?;

    match msg.payload {
        Some(Payload::SocksReq(req)) => {
            // 只允许本会话注册过 socks proxy 的请求
            let allowed = ctx.socks_proxies.lock().await.contains(&req.proxy_name);
            if !allowed {
                warn!(session_id = ctx.session_id, proxy = %req.proxy_name,
                    "SOCKS request from unregistered proxy, rejecting");
                return Ok(());
            }
            let stats_key = DashboardState::proxy_key(ctx.session_id, &req.proxy_name);
            linkerd_proxy_socks::handle_socks_request(
                framed.into_inner(),
                req,
                ctx.dashboard.clone(),
                &stats_key,
                ctx.socks_policy.as_ref(),
            )
            .await
        }
        Some(Payload::StcpReq(req)) => {
            let stats_key = DashboardState::proxy_key(ctx.session_id, &req.target_proxy_name);
            proxy::stcp::handle_visitor(
                framed,
                ctx.shared.clone(),
                &req,
                ctx.dashboard.clone(),
                &stats_key,
            )
            .await
        }
        Some(Payload::XtcpBindReq(req)) => {
            let stats_key = DashboardState::proxy_key(ctx.session_id, &req.target_proxy_name);
            proxy::xtcp::handle_visitor(proxy::xtcp::XtcpVisitorArgs {
                visitor: framed,
                shared: ctx.shared.clone(),
                req,
                dashboard: ctx.dashboard.clone(),
                stats_key,
            })
            .await
        }
        other => {
            warn!(session_id = ctx.session_id, kind = ?other, "inbound stream with unknown payload");
            Ok(())
        }
    }
}

// ---- helpers ----

pub(crate) async fn open_yamux_stream(open_tx: &OpenSender) -> LinkerResult<YamuxStream> {
    tokio::time::timeout(OPEN_STREAM_TIMEOUT, async {
        let (tx, rx) = tokio::sync::oneshot::channel();
        open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver gone".into()))?;
        rx.await
            .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
            .map_err(|e| LinkerError::Yamux(e.to_string()))
    })
    .await
    .map_err(|_| LinkerError::Yamux("open stream timeout".into()))?
}

pub(crate) fn next_connection_id() -> u64 {
    static CTR: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    CTR.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
}

fn next_session_id() -> u32 {
    static CTR: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1);
    CTR.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// 服务端能力：proxy 类型 + 可用 transport
fn default_capabilities() -> Vec<String> {
    ["tcp", "udp", "http", "stcp", "xtcp", "socks", "transport:tcp", "transport:udp"]
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// 常量时间字符串比较（token 校验用）
fn ct_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use linkerd_protocol::message::Payload;
    use linkerd_protocol::{HandshakeRequest, HandshakeResponse, Heartbeat, Message};
    use linkerd_yamux::YamuxClientConnection;
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    /// 起一对 yamux 连接，server 侧跑 handle_session
    async fn pair(opts: SessionOptions) -> YamuxClientConnection {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            let _ = handle_session(yamux, opts).await;
        });
        let tcp = TcpStream::connect(addr).await.unwrap();
        YamuxClientConnection::new(tcp)
    }

    async fn handshake(
        client: &mut YamuxClientConnection,
        token: &str,
    ) -> (FramedStream<YamuxStream>, HandshakeResponse) {
        let stream = client.open_stream().await.unwrap();
        let mut ctrl = FramedStream::new(stream);
        ctrl.send(&HandshakeRequest {
            version: "test".into(),
            token: token.into(),
            client_id: "test-client".into(),
            capabilities: vec![],
        })
        .await
        .unwrap();
        let resp: HandshakeResponse = ctrl.recv().await.unwrap();
        (ctrl, resp)
    }

    #[tokio::test]
    async fn invalid_token_is_rejected() {
        let opts = SessionOptions { token: Some("right".into()), ..Default::default() };
        let mut client = pair(opts).await;
        let (_ctrl, resp) = handshake(&mut client, "wrong").await;
        assert!(!resp.error.is_empty(), "invalid token must be rejected");
        assert_eq!(resp.session_id, 0);
    }

    #[tokio::test]
    async fn heartbeat_is_acked() {
        let opts = SessionOptions { token: Some("t".into()), ..Default::default() };
        let mut client = pair(opts).await;
        let (mut ctrl, resp) = handshake(&mut client, "t").await;
        assert!(resp.error.is_empty());
        assert!(!resp.server_capabilities.is_empty(), "capabilities must be advertised");

        ctrl.send(&Message {
            session_id: resp.session_id,
            payload: Some(Payload::Heartbeat(Heartbeat { timestamp: 1 })),
        })
        .await
        .unwrap();

        let ack: Message = tokio::time::timeout(Duration::from_secs(5), ctrl.recv())
            .await
            .expect("ack timeout")
            .unwrap();
        assert!(matches!(ack.payload, Some(Payload::HeartbeatAck(_))));
    }

    #[tokio::test]
    async fn idle_session_is_closed() {
        let opts = SessionOptions {
            token: Some("t".into()),
            idle_timeout: Duration::from_millis(200),
            ..Default::default()
        };
        let mut client = pair(opts).await;
        let (mut ctrl, resp) = handshake(&mut client, "t").await;
        assert!(resp.error.is_empty());

        // 不发心跳，等服务端回收：控制流读到 EOF
        let closed = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match ctrl.recv::<Message>().await {
                    Ok(_) => continue,
                    Err(_) => return true,
                }
            }
        })
        .await;
        assert_eq!(closed, Ok(true), "idle session should be closed by server");
    }
}
