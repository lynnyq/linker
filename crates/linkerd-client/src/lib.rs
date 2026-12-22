//! linkerd-client — 完整 session: 握手 + proxy 注册 + 心跳 + 多类型 proxy 处理
//!
//! 支持处理的 inbound proxy stream 类型:
//!   - TcpReq: 普通 TCP 代理
//!   - StcpReq: STCP visitor 访问
//!   - UdpReq: UDP 代理（yamux 上走 length-prefixed frame）
//!   - XtcpBindReq: XTCP 中继模式

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use linkerd_proxy_xtcp::detect_nat_type;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tracing::{error, info, warn};

use linkerd_config::ProxyItem;
use linkerd_config::client::ClientConfig;
use linkerd_config::transport::TransportMode;
use linkerd_core::{LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    HandshakeRequest, HandshakeResponse, Heartbeat, Message, NewProxyRequest, StcpProxyRequest,
    TcpProxyRequest, UdpProxyRequest, XtcpBindRequest,
};
use linkerd_proxy_socks::SharedOpenSender;
use linkerd_proxy_tcp::relay;
use linkerd_transport_udp::UdpTransportConfig;
use linkerd_yamux::{YamuxClientConnection, YamuxStream};

/// 简单的 0..=n 抖动
fn rand_jitter_0_to_n(n: u64) -> u64 {
    use rand::Rng;
    let mut rng = rand::rng();
    rng.random_range(0..=n)
}

#[allow(dead_code)]
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
#[allow(dead_code)]
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(90);
#[allow(dead_code)]
const UDP_RELAY_BUFFER_SIZE: usize = 65536;

/// proxy 注册失败时的重试次数（服务端旧会话端口回收存在窗口期）
const PROXY_REGISTER_ATTEMPTS: u32 = 4;
/// proxy 注册重试间隔
const PROXY_REGISTER_RETRY_MS: u64 = 800;

/// proxy 注册表：proxy_name → local_addr（从 config.proxies 建出来的）
#[derive(Clone, Debug)]
struct ProxyRegistry {
    proxies: HashMap<String, String>, // proxy_name -> local_ip:port
}

impl ProxyRegistry {
    fn from_config(config: &ClientConfig) -> Self {
        let mut m = HashMap::new();
        for p in &config.proxies {
            let local = format!("{}:{}", p.local_ip, p.local_port);
            m.insert(p.name.clone(), local);
        }
        ProxyRegistry { proxies: m }
    }

    fn get_local_addr(&self, name: &str) -> Option<&str> {
        self.proxies.get(name).map(|s| s.as_str())
    }
}

pub struct ClientSession {
    config: ClientConfig,
    /// SOCKS listener 共享槽位：proxy_name → 当前活跃会话的 open_tx
    ///
    /// listener 在 `run()` 中只启动一次，重连只刷新槽位，不再重复 bind。
    socks_openers: Arc<HashMap<String, SharedOpenSender>>,
}

impl ClientSession {
    pub fn new(config: ClientConfig) -> Self {
        let mut socks_openers = HashMap::new();
        for proxy in &config.proxies {
            if proxy.proxy_type == "socks" {
                socks_openers.insert(proxy.name.clone(), linkerd_proxy_socks::shared_open_sender());
            }
        }
        ClientSession { config, socks_openers: Arc::new(socks_openers) }
    }

    /// 复用父 session 的 SOCKS 槽位（按 transport 分流时子会话共享同一批 listener）
    fn with_openers(
        config: ClientConfig,
        socks_openers: Arc<HashMap<String, SharedOpenSender>>,
    ) -> Self {
        ClientSession { config, socks_openers }
    }

    /// 启动 SOCKS listener（每个 socks proxy 一个，进程内只启动一次）
    fn start_socks_listeners(&self) {
        for proxy in &self.config.proxies {
            if proxy.proxy_type != "socks" {
                continue;
            }
            let Some(opener) = self.socks_openers.get(&proxy.name).cloned() else {
                continue;
            };
            let bind_addr = format!("{}:{}", proxy.local_ip, proxy.local_port);
            let socks_cfg = linkerd_proxy_socks::SocksConfig {
                bind_addr: bind_addr.clone(),
                username: proxy.secret_key.clone(), // 复用 secret_key 作为 SOCKS 密码
                password: proxy.secret_key.clone(),
            };
            let proxy_name = proxy.name.clone();
            tokio::spawn(async move {
                if let Err(e) =
                    linkerd_proxy_socks::start_socks_proxy(socks_cfg, opener, proxy_name).await
                {
                    warn!("SOCKS proxy listener exited: {e}");
                }
            });
            info!(proxy = %proxy.name, bind = %bind_addr, "SOCKS5 proxy listener started");
        }
    }

    pub async fn run(&self) -> LinkerResult<()> {
        // SOCKS listener 必须在重连循环之外启动，否则每次重连都会重复 bind
        self.start_socks_listeners();

        // M4: 按 proxy 分流 —— 每个 transport 一条独立会话（TCP 与 UDP 可并存）
        let default_mode = self.config.common.transport;
        if self.config.proxies.iter().all(|p| p.transport.is_none()) {
            return self.run_with_backoff().await;
        }

        let mut groups: HashMap<TransportMode, Vec<ProxyItem>> = HashMap::new();
        for proxy in &self.config.proxies {
            groups.entry(proxy.transport.unwrap_or(default_mode)).or_default().push(proxy.clone());
        }
        if groups.len() <= 1 {
            // 只有一个 transport：仍需以该 transport 建会话，不能被 [common] 覆盖
            let (mode, proxies) = match groups.into_iter().next() {
                Some(v) => v,
                None => return self.run_with_backoff().await,
            };
            if mode == default_mode {
                return self.run_with_backoff().await;
            }
            let mut cfg = self.config.clone();
            cfg.common.transport = mode;
            cfg.proxies = proxies;
            let child = Self::with_openers(cfg, Arc::clone(&self.socks_openers));
            return child.run_with_backoff().await;
        }

        let (done_tx, mut done_rx) = mpsc::channel::<LinkerResult<()>>(groups.len().max(1));
        for (mode, proxies) in groups {
            let mut cfg = self.config.clone();
            cfg.common.transport = mode;
            cfg.proxies = proxies;
            info!(
                transport = mode.as_str(),
                proxies = cfg.proxies.len(),
                "starting transport session"
            );
            let done_tx = done_tx.clone();
            let socks_openers = Arc::clone(&self.socks_openers);
            tokio::spawn(async move {
                let res = ClientSession::with_openers(cfg, socks_openers).run_with_backoff().await;
                let _ = done_tx.send(res).await;
            });
        }
        drop(done_tx);
        match done_rx.recv().await {
            Some(res) => res,
            None => Ok(()),
        }
    }

    async fn run_with_backoff(&self) -> LinkerResult<()> {
        // 手动指数退避: 1s → 2s → 4s → ... → 上限 60s + 随机抖动
        let mut attempt: u32 = 0;
        const MAX_WAIT_SECS: u64 = 60;

        loop {
            let was_reconnect = attempt > 0;
            match self.connect_and_run().await {
                Ok(_) => {
                    if was_reconnect {
                        metrics::counter!(linkerd_core::metrics::names::RECONNECT_SUCCESS_TOTAL)
                            .increment(1);
                    }
                    info!("session ended cleanly, reconnecting...");
                    attempt = 0;
                }
                Err(e) => {
                    error!("session error: {e}");
                }
            }

            let base = (1u64 << attempt).min(MAX_WAIT_SECS);
            let jitter = base / 2;
            let wait_secs = base + rand_jitter_0_to_n(jitter);
            let wait = Duration::from_secs(wait_secs.max(1));
            attempt = attempt.saturating_add(1);

            metrics::counter!(linkerd_core::metrics::names::RECONNECT_ATTEMPTS_TOTAL).increment(1);
            info!(attempt, wait_secs = wait.as_secs(), "backoff: reconnecting in {wait:?}");
            sleep(wait).await;
        }
    }

    /// 按配置构建隧道底层（TCP 或 UDP 可靠流）；UDP 失败时按配置自动回退
    async fn build_transport(&self) -> LinkerResult<YamuxClientConnection> {
        match self.config.common.transport {
            TransportMode::Tcp => self.connect_tcp().await,
            TransportMode::Udp => match self.connect_udp().await {
                Ok(yamux) => {
                    info!("using udp transport");
                    Ok(yamux)
                }
                Err(e) => {
                    if self.config.transport.udp.fallback_to_tcp {
                        warn!(error = %e, "udp transport failed, falling back to tcp");
                        metrics::counter!("linkerd_transport_fallback_total").increment(1);
                        self.connect_tcp().await
                    } else {
                        Err(e)
                    }
                }
            },
        }
    }

    async fn connect_tcp(&self) -> LinkerResult<YamuxClientConnection> {
        let addr = format!("{}:{}", self.config.common.server_addr, self.config.common.server_port);
        info!(transport = "tcp", "connecting to {addr}");

        let tcp = timeout(Duration::from_secs(10), TcpStream::connect(&addr))
            .await
            .map_err(|_| LinkerError::Connection("connect timeout".into()))??;

        // 禁用 Nagle：relay 双向流场景下，Nagle 的小包延迟会严重影响吞吐
        // TCP 缓冲区大小交给内核自动调优（sysctl tcp_rmem/tcp_wmem）
        let _ = tcp.set_nodelay(true);

        if self.config.common.tls_enable {
            let connector = linkerd_core::tls::build_connector(
                self.config.common.ca_file.as_deref(),
                self.config.common.insecure,
                self.config.common.cert_file.as_deref(),
                self.config.common.key_file.as_deref(),
            )?;
            let tls_stream =
                linkerd_core::tls::connect_stream(&connector, &self.config.common.server_addr, tcp)
                    .await?;
            info!("TLS handshake ok");
            Ok(YamuxClientConnection::new(tls_stream))
        } else {
            Ok(YamuxClientConnection::new(tcp))
        }
    }

    async fn connect_udp(&self) -> LinkerResult<YamuxClientConnection> {
        let addr = format!(
            "{}:{}",
            self.config.common.server_addr,
            self.config.common.effective_udp_port()
        );
        let peer: std::net::SocketAddr = addr
            .parse()
            .map_err(|e| LinkerError::Config(format!("invalid server addr '{addr}': {e}")))?;
        let udp_cfg = UdpTransportConfig::from(&self.config.transport.udp);
        info!(transport = "udp", peer = %peer, "connecting via udp");

        let stream = linkerd_transport_udp::connect(peer, udp_cfg).await?;

        if self.config.common.tls_enable {
            let connector = linkerd_core::tls::build_connector(
                self.config.common.ca_file.as_deref(),
                self.config.common.insecure,
                self.config.common.cert_file.as_deref(),
                self.config.common.key_file.as_deref(),
            )?;
            let tls_stream = linkerd_core::tls::connect_stream_with(
                &connector,
                &self.config.common.server_addr,
                stream,
            )
            .await?;
            info!("TLS handshake ok (udp)");
            Ok(YamuxClientConnection::new(tls_stream))
        } else {
            Ok(YamuxClientConnection::new(stream))
        }
    }

    /// 把本会话的 open_tx 写入该会话所属 socks proxy 的共享槽位
    ///
    /// 返回的 guard 在会话结束时（含握手失败、主循环退出、重连）自动清空槽位，
    /// 避免 SOCKS listener 继续使用已断开的 yamux 连接。
    fn publish_socks_opener(&self, yamux: &YamuxClientConnection) -> SocksOpenerGuard {
        let open_tx = yamux.open_tx();
        let mut slots = Vec::new();
        for proxy in &self.config.proxies {
            if proxy.proxy_type != "socks" {
                continue;
            }
            let Some(slot) = self.socks_openers.get(&proxy.name) else {
                continue;
            };
            match slot.lock() {
                Ok(mut guard) => *guard = Some(open_tx.clone()),
                Err(e) => warn!(proxy = %proxy.name, "socks opener slot poisoned: {e}"),
            }
            slots.push(Arc::clone(slot));
        }
        SocksOpenerGuard { slots }
    }

    async fn connect_and_run(&self) -> LinkerResult<()> {
        let mut yamux = self.build_transport().await?;

        let (session_id, mut control) = do_handshake(&mut yamux, &self.config).await?;

        // 把本会话的 open_tx 发布给常驻的 SOCKS listener；会话结束由 guard 清空
        let _socks_opener_guard = self.publish_socks_opener(&yamux);

        let registry = ProxyRegistry::from_config(&self.config);

        // ---- 注册所有 proxy ----
        for proxy in &self.config.proxies {
            let mut config_map = std::collections::HashMap::new();
            if !proxy.custom_domains.is_empty() {
                config_map.insert(
                    "custom_domains".to_string(),
                    serde_json::to_string(&proxy.custom_domains).unwrap_or_default(),
                );
            }
            if let Some(sk) = &proxy.secret_key {
                config_map.insert("secret_key".to_string(), sk.clone());
            }
            if let Some(rp) = proxy.remote_port {
                config_map.insert("remote_port".to_string(), rp.to_string());
            }

            let reg_req = NewProxyRequest {
                proxy_name: proxy.name.clone(),
                proxy_type: proxy.proxy_type.clone(),
                config: config_map,
            };
            let msg = Message { session_id, payload: Some(Payload::NewProxyReq(reg_req)) };

            // 注册可能因服务端端口尚未释放（旧会话回收中）而失败，短时间内重试；
            // 否则本次会话会永久缺失该 proxy，表现为"隧道端口不再监听"。
            let mut resp = None;
            for attempt in 1..=PROXY_REGISTER_ATTEMPTS {
                control.send(&msg).await?;
                let resp_msg: Message = control.recv().await?;
                match resp_msg.payload {
                    Some(Payload::NewProxyResp(r)) if r.success => {
                        resp = Some(r);
                        break;
                    }
                    Some(Payload::NewProxyResp(r)) => {
                        warn!(proxy = %proxy.name, attempt, error = %r.error, "proxy register failed");
                        resp = Some(r);
                    }
                    _ => {
                        warn!("unexpected response payload, skipping proxy {}", proxy.name);
                        resp = None;
                        break;
                    }
                }
                if attempt < PROXY_REGISTER_ATTEMPTS {
                    sleep(Duration::from_millis(PROXY_REGISTER_RETRY_MS)).await;
                }
            }
            let Some(resp) = resp else { continue };
            if resp.success {
                info!(
                    proxy = %proxy.name,
                    remote_port = resp.remote_port,
                    "proxy registered"
                );
            } else {
                warn!(proxy = %proxy.name, error = %resp.error, "proxy register gave up");
                continue;
            }

            // ---- XTCP proxy: 主动做 NAT 检测并上报 ----
            if proxy.proxy_type == "xtcp" {
                let proxy_name = proxy.name.clone();
                let secret_key = proxy.secret_key.clone().unwrap_or_default();
                let yamux_open_tx = yamux.open_tx();
                tokio::spawn(async move {
                    info!(proxy = %proxy_name, "doing NAT detection (STUN)...");
                    match detect_nat_type().await {
                        Ok((nat, ext_addr)) => {
                            let nat_str = nat.as_str().to_string();
                            info!(proxy = %proxy_name, nat_type = %nat_str, ext = %ext_addr,
                                "NAT detection done");
                            // 开一个 yamux stream 给 server 上报（不和 control stream 冲突）
                            let (oneshot_tx, oneshot_rx) = tokio::sync::oneshot::channel();
                            if yamux_open_tx.send(oneshot_tx).await.is_err() {
                                return;
                            }
                            match oneshot_rx.await {
                                Ok(Ok(stream)) => {
                                    let mut framed = FramedStream::new(stream);
                                    let nat_resp = linkerd_protocol::XtcpNatTypeResponse {
                                        proxy_name,
                                        secret_key,
                                        nat_type: nat_str,
                                        external_addr: ext_addr,
                                    };
                                    let msg = Message {
                                        session_id: 0,
                                        payload: Some(Payload::XtcpNatResp(nat_resp)),
                                    };
                                    let _ = framed.send(&msg).await;
                                }
                                Ok(Err(e)) => warn!("yamux open for NAT report failed: {e}"),
                                Err(_) => {}
                            }
                        }
                        Err(e) => {
                            warn!(proxy = %proxy_name, error = %e, "NAT detection failed");
                        }
                    }
                });
            }
        }

        info!(session_id, "all proxies registered; entering main loop");

        run_main_loop(yamux, control, session_id, Arc::new(registry)).await
    }
}

/// 会话结束时清空 SOCKS 共享槽位（重连前不让 listener 持有已断开的 open_tx）
struct SocksOpenerGuard {
    slots: Vec<SharedOpenSender>,
}

impl Drop for SocksOpenerGuard {
    fn drop(&mut self) {
        for slot in &self.slots {
            if let Ok(mut guard) = slot.lock() {
                *guard = None;
            }
        }
    }
}

async fn do_handshake(
    yamux: &mut YamuxClientConnection,
    config: &ClientConfig,
) -> LinkerResult<(u32, FramedStream<YamuxStream>)> {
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
    info!(session_id = resp.session_id, "handshake ok");
    Ok((resp.session_id, framed))
}

/// 主循环：心跳 + accept inbound stream（server 开的 proxy stream）
async fn run_main_loop(
    mut yamux: YamuxClientConnection,
    mut control: FramedStream<YamuxStream>,
    session_id: u32,
    registry: Arc<ProxyRegistry>,
) -> LinkerResult<()> {
    let (heartbeat_tx, mut heartbeat_rx) = mpsc::channel::<()>(1);

    let hb_task = tokio::spawn({
        let heartbeat_tx = heartbeat_tx.clone();
        async move {
            loop {
                sleep(HEARTBEAT_INTERVAL).await;
                if heartbeat_tx.send(()).await.is_err() {
                    break;
                }
            }
        }
    });

    loop {
        tokio::select! {
            _ = heartbeat_rx.recv() => {
                let hb = Message {
                    session_id,
                    payload: Some(Payload::Heartbeat(Heartbeat {
                        timestamp: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs())
                            .unwrap_or(0),
                    })),
                };
                if let Err(e) = control.send(&hb).await {
                    warn!("heartbeat send failed: {e}");
                    break;
                }
                let _ = timeout(HEARTBEAT_TIMEOUT, async {
                    let _ack: Result<Message, _> = control.recv().await;
                }).await;
            }

            stream = yamux.accept_stream() => {
                match stream {
                    Ok(stream) => {
                        let registry = Arc::clone(&registry);
                        tokio::spawn(async move {
                            if let Err(e) = handle_inbound_proxy_stream(stream, registry).await {
                                warn!("inbound proxy handler error: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        warn!("yamux accept_stream closed: {e}");
                        break;
                    }
                }
            }
        }
    }

    hb_task.abort();
    Ok(())
}

/// 处理 server 开的 proxy stream：
///   - XtcpP2pReq → UDP hole punching 协商
///   - TcpReq / StcpReq / XtcpBindReq → connect local TCP → relay
///   - UdpReq → UDP relay (length-prefixed frames)
async fn handle_inbound_proxy_stream(
    stream: YamuxStream,
    registry: Arc<ProxyRegistry>,
) -> LinkerResult<()> {
    let mut framed = FramedStream::new(stream);
    let msg: Message = framed.recv().await?;

    // XTCP P2P 打洞协商 —— 独立 handler
    if let Some(Payload::XtcpP2pReq(req)) = msg.payload {
        return handle_xtcp_p2p_stream(framed, req).await;
    }

    let (proxy_name, is_udp) = match msg.payload {
        Some(Payload::TcpReq(TcpProxyRequest { target_proxy_name, .. })) => {
            (target_proxy_name, false)
        }
        Some(Payload::StcpReq(StcpProxyRequest { target_proxy_name, .. })) => {
            (target_proxy_name, false)
        }
        Some(Payload::UdpReq(UdpProxyRequest { target_proxy_name, .. })) => {
            (target_proxy_name, true)
        }
        Some(Payload::XtcpBindReq(XtcpBindRequest { target_proxy_name, .. })) => {
            (target_proxy_name, false)
        }
        other => {
            warn!(kind = ?other, "inbound stream has unknown payload");
            return Ok(());
        }
    };

    let local_addr = match registry.get_local_addr(&proxy_name) {
        Some(a) => a.to_string(),
        None => {
            warn!(proxy = %proxy_name, "proxy not in registry, skipping");
            return Ok(());
        }
    };

    info!(proxy = %proxy_name, local = %local_addr, is_udp, "connecting local backend");

    if is_udp {
        // UDP 路径: bind UdpSocket → length-prefixed datagram ↔ 本地 UDP backend
        match handle_udp_inbound(framed.into_inner(), local_addr).await {
            Ok(_) => {}
            Err(e) => warn!(proxy = %proxy_name, "udp relay error: {e}"),
        }
        return Ok(());
    }

    // TCP 路径
    let local = match TcpStream::connect(&local_addr).await {
        Ok(s) => s,
        Err(e) => {
            warn!("connect local {local_addr} failed: {e}");
            return Ok(());
        }
    };
    let _ = local.set_nodelay(true);

    let yamux_stream = framed.into_inner();
    let _ = relay(yamux_stream, local).await?;
    Ok(())
}

/// UDP relay client side: length-prefixed datagram protocol ↔ 本地 UDP backend
///
/// 协议(和 server 侧对称): 每个 datagram = 4 字节 big-endian len + payload
///   yamux.read(len+payload) → UdpSocket.send_to(local_backend)
///   UdpSocket.recv() → yamux.write(len+payload)
async fn handle_udp_inbound(
    mut yamux_stream: linkerd_yamux::YamuxStream,
    local_addr_str: String,
) -> LinkerResult<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let local_addr: std::net::SocketAddr = local_addr_str
        .parse()
        .map_err(|e| linkerd_core::LinkerError::Config(format!("invalid local_addr: {e}")))?;
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    socket.connect(local_addr).await?;

    let mut buf = vec![0u8; 65535];

    loop {
        tokio::select! {
            // yamux → 本地 UDP backend
            read_res = async {
                let mut len_buf = [0u8; 4];
                yamux_stream.read_exact(&mut len_buf).await?;
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut payload = vec![0u8; len];
                yamux_stream.read_exact(&mut payload).await?;
                Ok::<_, std::io::Error>(payload)
            } => {
                match read_res {
                    Ok(payload) => {
                        if socket.send(&payload).await.is_err() {
                            warn!("udp client: send to backend failed");
                        }
                    }
                    Err(e) => {
                        if e.kind() == std::io::ErrorKind::UnexpectedEof {
                            info!("udp client: yamux stream closed");
                        } else {
                            warn!("udp client: yamux read error: {e}");
                        }
                        break;
                    }
                }
            }
            // 本地 UDP backend → yamux
            recv_res = socket.recv(&mut buf) => {
                match recv_res {
                    Ok(n) => {
                        let len = (n as u32).to_be_bytes();
                        if yamux_stream.write_all(&len).await.is_err()
                            || yamux_stream.write_all(&buf[..n]).await.is_err()
                            || yamux_stream.flush().await.is_err()
                        {
                            warn!("udp client: yamux write failed");
                            break;
                        }
                    }
                    Err(e) => {
                        warn!("udp client: recv from backend failed: {e}");
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}

// ============================================================
// XTCP P2P Hole Punching Client Side
//
// 收到 server 的 XtcpP2pReq → bind UDP socket + STUN 检测 + 打洞 target_addr
// 打洞成功（收到对方 UDP 包）或超时后回 XtcpP2pResp
// 如果 server 后续又发新的 target_addr（server 交换了两边地址后）→ 继续打洞
// ============================================================

use std::net::SocketAddr;
use tokio::net::UdpSocket;
use tokio::sync::Notify;

async fn handle_xtcp_p2p_stream(
    mut framed: FramedStream<YamuxStream>,
    first_req: linkerd_protocol::XtcpP2pRequest,
) -> LinkerResult<()> {
    use linkerd_proxy_xtcp::detect_nat_type;

    info!(role = %first_req.role, "xtcp P2P stream opened");

    // --- bind UDP socket ---
    let bind_port = if first_req.bind_port > 0 { first_req.bind_port as u16 } else { 0 };
    let bind_addr: SocketAddr = format!("0.0.0.0:{bind_port}").parse().unwrap();
    let socket = match UdpSocket::bind(bind_addr).await {
        Ok(s) => Arc::new(s),
        Err(e) => {
            warn!("UDP bind failed: {e}");
            let _ = framed
                .send(&Message {
                    session_id: 0,
                    payload: Some(Payload::XtcpP2pResp(linkerd_protocol::XtcpP2pResponse {
                        success: false,
                        local_addr: String::new(),
                        external_addr: String::new(),
                        p2p_ready: false,
                    })),
                })
                .await;
            return Ok(());
        }
    };
    let local_addr = socket.local_addr()?.to_string();

    // --- STUN NAT 检测 ---
    let (nat_type, external_addr) = match detect_nat_type().await {
        Ok((n, ext)) => (n.as_str().to_string(), ext),
        Err(_) => ("unknown".to_string(), String::new()),
    };
    info!(
        role = %first_req.role,
        local = %local_addr,
        nat = %nat_type,
        ext = %external_addr,
        "UDP socket ready"
    );

    // --- 启动 UDP 监听 task：检测有没有收到对方的包（打洞成功）---
    let p2p_notify = Arc::new(Notify::new());
    let p2p_ready_clone = Arc::clone(&p2p_notify);
    let socket_clone = Arc::clone(&socket);
    tokio::spawn(async move {
        let mut buf = vec![0u8; 1500];
        while let Ok((n, from)) = socket_clone.recv_from(&mut buf).await {
            info!(nbytes = n, from = %from, "P2P listener got UDP packet");
            p2p_ready_clone.notify_waiters();
        }
    });

    // --- 第一次打洞（如果有 target_addr）---
    if !first_req.target_addr.is_empty() {
        if let Ok(addr) = first_req.target_addr.parse::<SocketAddr>() {
            for _ in 0..3 {
                let _ = socket.send_to(&[0u8; 1], addr).await;
            }
            info!(role = %first_req.role, target = %addr, "sent hole-punch packets");
        }
    }

    // --- 回 P2pResponse（第一次：p2p_ready=false，因为可能还没收到对方包）---
    let send_resp = |p2p_ready: bool, local: String, ext: String| Message {
        session_id: 0,
        payload: Some(Payload::XtcpP2pResp(linkerd_protocol::XtcpP2pResponse {
            success: true,
            local_addr: local,
            external_addr: ext,
            p2p_ready,
        })),
    };

    // 等一下看看 p2p_ready 能不能立刻 true（Open NAT 的话可能直接收到）
    let p2p_ready = timeout(Duration::from_millis(500), p2p_notify.notified()).await.is_ok();

    let _ = framed.send(&send_resp(p2p_ready, local_addr.clone(), external_addr.clone())).await;

    // --- 循环：等 server 发后续的 P2pRequest（带新的 target_addr），或者超时 ---
    // Server 会在收到 visitor 的 ext_addr 后，再给 owner 发一次带 target_addr 的 P2pRequest
    // 同时也等 UDP listener 通知 p2p_ready
    // deadline 设 5s, 但 server 每步 timeout 是 3s, 正常情况下 server 会先超时 drop stream → 我们收到 EOF 立即退出
    let deadline = Duration::from_secs(5);
    let start = std::time::Instant::now();

    while start.elapsed() < deadline {
        // 同时等 server 消息 和 UDP p2p_ready
        tokio::select! {
            _ = p2p_notify.notified() => {
                // 打洞成功！再回一次告诉 server
                info!(role = %first_req.role, "P2P HOLE PUNCHED!");
                let _ = framed
                    .send(&send_resp(true, local_addr.clone(), external_addr.clone()))
                    .await;
                break;
            }
            msg_res = framed.recv::<Message>() => {
                match msg_res {
                    Ok(Message { payload: Some(Payload::XtcpP2pReq(second_req)), .. }) => {
                        // Server 给了新的 target_addr（对方的 external_addr）
                        if !second_req.target_addr.is_empty() {
                            if let Ok(addr) = second_req.target_addr.parse::<SocketAddr>() {
                                for _ in 0..5 {
                                    let _ = socket.send_to(&[0u8; 1], addr).await;
                                }
                                info!(role = %first_req.role, target = %addr, "sent more hole-punch packets");
                            }
                        }
                        // 检查下 p2p_ready
                        let p2p_now = timeout(Duration::from_millis(500), p2p_notify.notified())
                            .await
                            .is_ok();
                        let _ = framed
                            .send(&send_resp(p2p_now, local_addr.clone(), external_addr.clone()))
                            .await;
                        if p2p_now {
                            break;
                        }
                    }
                    Ok(_) => {
                        // 其他 message 类型，忽略
                    }
                    Err(_) => break,
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(200)) => {
                // 轮询 continue
            }
        }
    }

    info!(role = %first_req.role, "xtcp P2P negotiation stream closing");
    Ok(())
}

// ---- Tests ----

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_protocol::HandshakeRequest;
    use linkerd_yamux::{YamuxClientConnection, YamuxServerConnection};

    #[tokio::test]
    async fn test_full_handshake_and_heartbeat() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = Some("t".to_string());

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            linkerd_server::handle_session(yamux, token.as_deref(), None, None, None, None).await
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut yamux_client = YamuxClientConnection::new(tcp);

        let ctrl = yamux_client.open_stream().await.unwrap();
        let mut framed = FramedStream::new(ctrl);

        framed
            .send(&HandshakeRequest {
                version: "test".into(),
                token: "t".into(),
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
}
