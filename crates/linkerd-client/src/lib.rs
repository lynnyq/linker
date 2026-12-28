//! linkerd-client — 完整 session: 握手 + proxy 注册 + 心跳 + 多类型 proxy 处理
//!
//! 支持的本地监听（进程内只 bind 一次，重连只刷新会话槽位）:
//!   - socks:  本地 SOCKS5
//!   - stcp/xtcp `role = "visitor"`: 本地端口 → 穿透到 owner 的后端

pub mod control;
pub mod listener;
pub mod proxy;
pub mod session;
pub mod transport;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use linkerd_config::client::{ClientConfig, ProxyItem, ProxyRole};
use linkerd_config::transport::TransportMode;
use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::message::Payload;
use linkerd_protocol::{Message, NewProxyRequest, NewProxyResponse};
use linkerd_proxy_socks::{SessionHandle, SharedOpenSender};
use linkerd_transport_udp::UdpTransportConfig;
use linkerd_yamux::YamuxClientConnection;

pub use control::{
    ProbeReport, ProxyProbe, SessionController, SessionEvent, SessionHooks, test_connection,
};
pub use session::MainLoopArgs;

/// 会话被主动取消时的统一错误（上层据此判断「正常停止」而非故障）
fn cancelled_error() -> LinkerError {
    LinkerError::Connection("session cancelled".into())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 简单的 0..=n 抖动
fn rand_jitter_0_to_n(n: u64) -> u64 {
    use rand::Rng;
    let mut rng = rand::rng();
    rng.random_range(0..=n)
}

const PROXY_REGISTER_TIMEOUT: Duration = Duration::from_secs(15);
/// proxy 注册失败时的重试次数（服务端旧会话端口回收存在窗口期）
const PROXY_REGISTER_ATTEMPTS: u32 = 4;
/// proxy 注册重试间隔
const PROXY_REGISTER_RETRY_MS: u64 = 800;
/// 重连退避上限（秒）
const MAX_WAIT_SECS: u64 = 30;

/// 单个 proxy 的本地信息
#[derive(Clone, Debug)]
pub struct ProxyEntry {
    /// 本地后端地址（owner）或本地监听地址（visitor）
    pub local_addr: String,
    /// 流量统计键（`session:proxy`）
    pub stats_key: String,
}

/// proxy 注册表：proxy_name → 本地信息
#[derive(Clone, Debug, Default)]
pub struct ProxyRegistry {
    entries: Arc<HashMap<String, ProxyEntry>>,
}

impl ProxyRegistry {
    pub fn get(&self, name: &str) -> Option<&ProxyEntry> {
        self.entries.get(name)
    }
}

type SlotMap = Arc<HashMap<String, SharedOpenSender>>;

pub struct ClientSession {
    config: ClientConfig,
    /// 本地监听器共享槽位：proxy_name → 当前活跃会话句柄
    slots: SlotMap,
    /// 事件/统计/取消挂载点（CLI 全为 None，零开销）
    hooks: SessionHooks,
}

impl ClientSession {
    pub fn new(config: ClientConfig) -> Self {
        Self::with_hooks(config, SessionHooks::default())
    }

    pub fn with_hooks(config: ClientConfig, hooks: SessionHooks) -> Self {
        let mut slots = HashMap::new();
        for proxy in &config.proxies {
            if needs_local_listener(proxy) {
                slots.insert(proxy.name.clone(), linkerd_proxy_socks::shared_open_sender());
            }
        }
        ClientSession { config, slots: Arc::new(slots), hooks }
    }

    fn with_slots(config: ClientConfig, slots: SlotMap, hooks: SessionHooks) -> Self {
        ClientSession { config, slots, hooks }
    }

    fn emit(&self, event: SessionEvent) {
        if let Some(tx) = &self.hooks.events {
            let _ = tx.send(event);
        }
    }

    /// 整组无法建链时，把该组代理逐个标失败（GUI / 测试连接据此归因）
    fn emit_group_failure(&self, proxies: &[ProxyItem], reason: &str) {
        for proxy in proxies {
            self.emit(SessionEvent::ProxyFailed {
                name: proxy.name.clone(),
                error: reason.to_string(),
            });
        }
    }

    fn is_cancelled(&self) -> bool {
        self.hooks.cancel.as_ref().is_some_and(CancellationToken::is_cancelled)
    }

    async fn cancellable<F: std::future::Future>(&self, fut: F) -> Option<F::Output> {
        match &self.hooks.cancel {
            Some(token) => {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => None,
                    out = fut => Some(out),
                }
            }
            None => Some(fut.await),
        }
    }

    fn stats(&self) -> Option<DashboardState> {
        self.hooks.stats.clone()
    }

    /// 启动本地 listener（socks / stcp visitor / xtcp visitor），进程内只启动一次
    fn start_local_listeners(&self) {
        listener::start_socks_listeners(
            &self.config,
            self.slots.clone(),
            self.hooks.stats.clone(),
            self.hooks.cancel.clone(),
        );
        let udp_cfg = UdpTransportConfig::from(&self.config.transport.udp);
        for proxy in &self.config.proxies {
            let Some(slot) = self.slots.get(&proxy.name).cloned() else { continue };
            match proxy.proxy_type.as_str() {
                "stcp" => listener::start_stcp_visitor(
                    proxy.clone(),
                    slot,
                    self.hooks.stats.clone(),
                    self.hooks.cancel.clone(),
                ),
                "xtcp" => listener::start_xtcp_visitor(
                    proxy.clone(),
                    slot,
                    self.hooks.stats.clone(),
                    self.hooks.cancel.clone(),
                    udp_cfg.clone(),
                ),
                _ => {}
            }
        }
    }

    pub async fn run(&self) -> LinkerResult<()> {
        if !self.hooks.skip_local_listeners {
            self.start_local_listeners();
        }

        // 内存副本：自动发现的 UDP 端口只写这里，不回写用户配置文件
        let mut base = self.config.clone();

        // ---- UDP 能力探测（存在 udp 分组时：自动发现端口 + 显式端口比对）----
        let udp_used = base
            .proxies
            .iter()
            .any(|p| p.transport.unwrap_or(base.common.transport) == TransportMode::Udp);
        let mut server_udp_missing = false;
        if udp_used {
            match self.cancellable(transport::discover_udp_endpoint(&base)).await {
                Some(Ok(discovery)) => {
                    match (base.common.udp_port, discovery.port()) {
                        // 显式配置优先，只做比对
                        (Some(explicit), Some(discovered)) => {
                            if explicit != discovered {
                                warn!(
                                    explicit_udp_port = explicit,
                                    server_udp_port = discovered,
                                    "配置的 udp_port 与服务端广播的 UDP 端口不一致，按显式配置连接"
                                );
                            }
                        }
                        (Some(explicit), None) => {
                            if discovery.udp_explicitly_absent() {
                                server_udp_missing = true;
                                warn!(
                                    udp_port = explicit,
                                    "服务端未开启 UDP（能力清单无 transport:udp），严格 UDP 代理会直接失败而不是回退 TCP"
                                );
                            } else {
                                warn!("服务端未广播 UDP 端口，沿用显式配置的 udp_port");
                            }
                        }
                        (None, Some(port)) => {
                            info!(udp_port = port, "discovered server udp port");
                            base.common.udp_port = Some(port);
                        }
                        // 旧服务端：声明支持 UDP 但没有端口信息 → 退回 server_port
                        (None, None) if discovery.udp_supported() => {
                            warn!(
                                "服务端未广播 UDP 端口（旧服务端），沿用 server_port 作为 UDP 端口"
                            );
                        }
                        (None, None) => {
                            if discovery.udp_explicitly_absent() {
                                server_udp_missing = true;
                                warn!(
                                    "服务端未开启 UDP（能力清单无 transport:udp），严格 UDP 代理会直接失败而不是回退 TCP"
                                );
                            } else {
                                // 极旧服务端：没有 transport:* 能力，不拦截，按旧行为连接
                                warn!(
                                    "服务端未声明承载层能力（旧服务端），沿用 server_port 作为 UDP 端口"
                                );
                            }
                        }
                    }
                }
                // 鉴权失败重试无意义，直接中止启动
                Some(Err(LinkerError::Auth(msg))) => return Err(LinkerError::Auth(msg)),
                Some(Err(e)) => {
                    warn!(error = %e, "udp endpoint discovery failed, using configured/fallback port");
                }
                None => return Err(cancelled_error()),
            }
        }

        // 按 proxy 分流：每个 transport 一条独立会话（TCP 与 UDP 可并存）
        let mut groups = group_by_transport(&base);
        if groups.is_empty() {
            let child = Self::with_slots(base, self.slots.clone(), self.hooks.clone());
            return child.run_with_backoff().await;
        }

        // 单组：直接跑，但 strict 语义同样生效
        if groups.len() == 1 {
            let (mode, proxies, strict) = groups.pop().expect("groups is not empty");
            if let Some(reason) = strict_udp_unavailable(mode, strict, server_udp_missing) {
                self.emit_group_failure(&proxies, &reason);
                self.emit(SessionEvent::Disconnected {
                    transport: mode,
                    reason: reason.clone(),
                    retry_in_ms: None,
                });
                return Err(LinkerError::Protocol(reason));
            }
            let cfg = group_config(&base, mode, proxies, strict);
            let child = Self::with_slots(cfg, self.slots.clone(), self.hooks.clone());
            return child.run_with_backoff().await;
        }

        let group_count = groups.len();
        let (done_tx, mut done_rx) = mpsc::channel::<LinkerResult<()>>(group_count.max(1));
        let group_cancel = self
            .hooks
            .cancel
            .as_ref()
            .map_or_else(CancellationToken::new, CancellationToken::child_token);
        let mut tasks = Vec::with_capacity(groups.len());
        for (mode, proxies, strict) in groups {
            // 能力已明确不支持 UDP 的严格组：在发起点判失败，不进入建链空转
            if let Some(reason) = strict_udp_unavailable(mode, strict, server_udp_missing) {
                self.emit_group_failure(&proxies, &reason);
                self.emit(SessionEvent::Disconnected {
                    transport: mode,
                    reason: reason.clone(),
                    retry_in_ms: None,
                });
                continue;
            }
            let cfg = group_config(&base, mode, proxies, strict);
            info!(
                transport = mode.as_str(),
                proxies = cfg.proxies.len(),
                strict,
                "starting transport session"
            );
            let done_tx = done_tx.clone();
            let hooks = SessionHooks {
                events: self.hooks.events.clone(),
                stats: self.hooks.stats.clone(),
                cancel: self.hooks.cancel.as_ref().map(|_| group_cancel.clone()),
                skip_local_listeners: self.hooks.skip_local_listeners,
            };
            let child = Self::with_slots(cfg, self.slots.clone(), hooks);
            tasks.push(tokio::spawn(async move {
                let res = child.run_with_backoff().await;
                let _ = done_tx.send(res).await;
            }));
        }
        drop(done_tx);

        // 任一 transport 分组持久失败才结束；正常取消则整体退出
        while let Some(res) = done_rx.recv().await {
            match res {
                Ok(()) => {
                    if self.is_cancelled() {
                        break;
                    }
                }
                Err(e) => {
                    if matches!(e, LinkerError::Auth(_)) {
                        group_cancel.cancel();
                        for t in &tasks {
                            t.abort();
                        }
                        return Err(e);
                    }
                    warn!(error = %e, "transport session ended with error");
                }
            }
        }
        group_cancel.cancel();
        Ok(())
    }

    /// 带指数退避的重连循环
    async fn run_with_backoff(&self) -> LinkerResult<()> {
        let transport = self.config.common.transport;
        let mut attempt: u32 = 0;
        loop {
            if self.is_cancelled() {
                self.emit(SessionEvent::Stopped);
                return Ok(());
            }

            let reason;
            match self.connect_and_run().await {
                Ok(()) => {
                    if self.is_cancelled() {
                        self.emit(SessionEvent::Stopped);
                        return Ok(());
                    }
                    if attempt > 0 {
                        metrics::counter!(linkerd_core::metrics::names::RECONNECT_SUCCESS_TOTAL)
                            .increment(1);
                    }
                    info!("session ended cleanly, reconnecting...");
                    reason = "session ended".to_string();
                    attempt = 0;
                }
                Err(e) => {
                    if self.is_cancelled() {
                        self.emit(SessionEvent::Stopped);
                        return Ok(());
                    }
                    // 鉴权失败重试没有意义，直接收尾，让 UI 提示用户改 token
                    if matches!(e, LinkerError::Auth(_)) {
                        self.emit(SessionEvent::Disconnected {
                            transport,
                            reason: e.to_string(),
                            retry_in_ms: None,
                        });
                        return Err(e);
                    }
                    error!("session error: {e}");
                    reason = e.to_string();
                }
            }

            let base = (1u64 << attempt.min(6)).min(MAX_WAIT_SECS);
            let jitter = base / 2;
            let wait_secs = base + rand_jitter_0_to_n(jitter);
            let wait = Duration::from_secs(wait_secs.max(1));
            attempt = attempt.saturating_add(1);

            self.emit(SessionEvent::Disconnected {
                transport,
                reason,
                retry_in_ms: Some(wait.as_millis() as u64),
            });
            self.emit(SessionEvent::Reconnecting {
                transport,
                attempt,
                delay_ms: wait.as_millis() as u64,
            });

            metrics::counter!(linkerd_core::metrics::names::RECONNECT_ATTEMPTS_TOTAL).increment(1);
            info!(attempt, wait_secs = wait.as_secs(), "backoff: reconnecting in {wait:?}");

            if self.cancellable(sleep(wait)).await.is_none() {
                self.emit(SessionEvent::Stopped);
                return Ok(());
            }
        }
    }

    async fn connect_and_run(&self) -> LinkerResult<()> {
        self.emit(SessionEvent::Connecting { transport: self.config.common.transport });

        let connected = match self.cancellable(transport::connect(&self.config)).await {
            Some(res) => res?,
            None => return Err(cancelled_error()),
        };
        let mut yamux = connected.yamux;
        let mode = connected.mode;
        if connected.fell_back {
            self.emit(SessionEvent::Connecting { transport: mode });
        }

        let hs = match self.cancellable(session::handshake(&mut yamux, &self.config)).await {
            Some(Ok(v)) => v,
            Some(Err(e)) => return Err(e),
            None => return Err(cancelled_error()),
        };
        let session_id = hs.session_id;
        let mut control = hs.control;

        // 校验服务端能力：transport 与 proxy 类型都必须被支持
        check_transport_capability(&hs.capabilities, mode)?;

        // 显式配置的 UDP 端口与服务端广播不一致时提示（启动阶段的探测已告警，这里兜底）
        if let (Some(explicit), Some(discovered)) =
            (self.config.common.udp_port, parse_udp_endpoint(&hs.capabilities))
            && explicit != discovered
        {
            debug!(
                explicit_udp_port = explicit,
                server_udp_port = discovered,
                "配置的 udp_port 与服务端广播的 UDP 端口不一致，按显式配置连接"
            );
        }

        let udp_port = if mode == TransportMode::Udp {
            Some(self.config.common.effective_udp_port())
        } else {
            None
        };
        self.emit(SessionEvent::Connected {
            session_id,
            transport: mode,
            requested_transport: self.config.common.transport,
            connected_at_ms: now_ms(),
            udp_port,
        });

        // 把本会话句柄发布给常驻 listener；会话结束由 guard 清空
        let _slot_guard = self.publish_slots(&yamux, session_id, &hs.capabilities);

        let registry =
            self.register_proxies(&mut control, &yamux, session_id, mode, &hs.capabilities).await?;

        info!(session_id, "all proxies registered; entering main loop");
        session::run_main_loop(MainLoopArgs {
            yamux,
            control,
            session_id,
            registry: Arc::new(registry),
            stats: self.stats(),
            cancel: self.hooks.cancel.clone(),
            udp_cfg: UdpTransportConfig::from(&self.config.transport.udp),
        })
        .await
    }

    /// 把本会话的 open_tx 写入各 listener 的槽位
    fn publish_slots(
        &self,
        yamux: &YamuxClientConnection,
        session_id: u32,
        capabilities: &[String],
    ) -> SlotGuard {
        let open_tx = yamux.open_tx();
        let mut slots = Vec::new();
        for proxy in &self.config.proxies {
            if !needs_local_listener(proxy) {
                continue;
            }
            if !capabilities.iter().any(|c| c == &proxy.proxy_type.to_lowercase()) {
                warn!(proxy = %proxy.name, ptype = %proxy.proxy_type,
                    "server does not support this proxy type, listener disabled");
                continue;
            }
            let Some(slot) = self.slots.get(&proxy.name) else { continue };
            let handle = SessionHandle {
                open_tx: open_tx.clone(),
                stats_key: DashboardState::proxy_key(session_id, &proxy.name),
            };
            match slot.lock() {
                Ok(mut guard) => *guard = Some(handle),
                Err(e) => warn!(proxy = %proxy.name, "session slot poisoned: {e}"),
            }
            slots.push(Arc::clone(slot));
        }
        SlotGuard { slots }
    }

    /// 注册全部 proxy，返回本地 registry（供 inbound 数据流使用）
    ///
    /// 任何代理最终注册失败都会返回错误，由上层重连机制重建会话并重新注册全部代理。
    async fn register_proxies(
        &self,
        control: &mut linkerd_protocol::framed::FramedStream<linkerd_yamux::YamuxStream>,
        yamux: &YamuxClientConnection,
        session_id: u32,
        mode: TransportMode,
        capabilities: &[String],
    ) -> LinkerResult<ProxyRegistry> {
        let mut entries: HashMap<String, ProxyEntry> = HashMap::new();

        for proxy in &self.config.proxies {
            let ptype = proxy.proxy_type.to_lowercase();
            let stats_key = DashboardState::proxy_key(session_id, &proxy.name);

            if !capabilities.iter().any(|c| c == &ptype) {
                warn!(proxy = %proxy.name, ptype = %ptype, "server does not support proxy type");
                self.emit(SessionEvent::ProxyFailed {
                    name: proxy.name.clone(),
                    error: format!("server does not support proxy type '{ptype}'"),
                });
                return Err(LinkerError::Proxy(format!(
                    "server does not support proxy type '{ptype}' for proxy '{}'",
                    proxy.name
                )));
            }

            let mut config_map: HashMap<String, String> = HashMap::new();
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
            if matches!(ptype.as_str(), "stcp" | "xtcp") {
                config_map.insert("role".to_string(), proxy.role.as_str().to_string());
            }

            let mut resp: Option<NewProxyResponse> = None;
            for attempt in 1..=PROXY_REGISTER_ATTEMPTS {
                let request_id = next_request_id();
                let req = Message {
                    session_id,
                    payload: Some(Payload::NewProxyReq(NewProxyRequest {
                        proxy_name: proxy.name.clone(),
                        proxy_type: proxy.proxy_type.clone(),
                        config: config_map.clone(),
                        request_id,
                    })),
                };

                let exchange = register_exchange(control, req, request_id, PROXY_REGISTER_TIMEOUT);
                match self.cancellable(exchange).await {
                    Some(Ok(r)) => {
                        if r.success {
                            resp = Some(r);
                            break;
                        }
                        warn!(proxy = %proxy.name, attempt, error = %r.error,
                            "proxy register failed");
                        resp = Some(r);
                    }
                    Some(Err(e)) => {
                        // 超时/流错误不致命：重试（服务端可能正在回收旧会话端口）
                        warn!(proxy = %proxy.name, attempt, error = %e, "proxy register error");
                    }
                    None => return Err(cancelled_error()),
                }
                if attempt < PROXY_REGISTER_ATTEMPTS
                    && self
                        .cancellable(sleep(Duration::from_millis(PROXY_REGISTER_RETRY_MS)))
                        .await
                        .is_none()
                {
                    return Err(cancelled_error());
                }
            }

            let Some(resp) = resp else {
                self.emit(SessionEvent::ProxyFailed {
                    name: proxy.name.clone(),
                    error: "registration timed out".into(),
                });
                return Err(LinkerError::Proxy(format!(
                    "proxy '{}' registration timed out after {} attempts",
                    proxy.name, PROXY_REGISTER_ATTEMPTS
                )));
            };

            if !resp.success {
                self.emit(SessionEvent::ProxyFailed {
                    name: proxy.name.clone(),
                    error: resp.error.clone(),
                });
                return Err(LinkerError::Proxy(format!(
                    "proxy '{}' registration failed: {}",
                    proxy.name, resp.error
                )));
            }

            let remote_port = u16::try_from(resp.remote_port).unwrap_or(0);
            info!(proxy = %proxy.name, remote_port, "proxy registered");
            if let Some(stats) = &self.hooks.stats {
                stats.register_proxy(session_id, &proxy.name, &ptype, remote_port).await;
            }
            entries.insert(
                proxy.name.clone(),
                ProxyEntry {
                    local_addr: format!("{}:{}", proxy.local_ip, proxy.local_port),
                    stats_key: stats_key.clone(),
                },
            );
            self.emit(SessionEvent::ProxyRegistered {
                name: proxy.name.clone(),
                proxy_type: proxy.proxy_type.clone(),
                remote_port,
                transport: mode,
            });

            // XTCP owner：主动做 NAT 探测并通过控制流上报
            if ptype == "xtcp" && proxy.role == ProxyRole::Server {
                self.spawn_nat_report(yamux, proxy.clone(), session_id);
            }
        }

        Ok(ProxyRegistry { entries: Arc::new(entries) })
    }

    fn spawn_nat_report(&self, yamux: &YamuxClientConnection, proxy: ProxyItem, session_id: u32) {
        let open_tx = yamux.open_tx();
        tokio::spawn(async move {
            info!(proxy = %proxy.name, "doing NAT detection (STUN)...");
            let Ok((nat, ext)) = linkerd_proxy_xtcp::detect_nat_type().await else {
                warn!(proxy = %proxy.name, "NAT detection failed");
                return;
            };
            info!(proxy = %proxy.name, nat = %nat.as_str(), ext = %ext, "NAT detection done");
            let (tx, rx) = tokio::sync::oneshot::channel();
            if open_tx.send(tx).await.is_err() {
                return;
            }
            let Ok(Ok(Ok(stream))) = tokio::time::timeout(Duration::from_secs(10), rx).await else {
                return;
            };
            let mut framed = linkerd_protocol::framed::FramedStream::new(stream);
            let msg = Message {
                session_id,
                payload: Some(Payload::XtcpNatResp(linkerd_protocol::XtcpNatTypeResponse {
                    proxy_name: proxy.name.clone(),
                    secret_key: proxy.secret_key.clone().unwrap_or_default(),
                    nat_type: nat.as_str().to_string(),
                    external_addr: ext,
                })),
            };
            let _ = framed.send(&msg).await;
        });
    }
}

/// 会话结束时清空 listener 槽位（避免继续用已断开的 open_tx）
struct SlotGuard {
    slots: Vec<SharedOpenSender>,
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        for slot in &self.slots {
            if let Ok(mut guard) = slot.lock() {
                *guard = None;
            }
        }
    }
}

/// 在控制流上完成一次注册，并按 request_id 过滤迟到响应
async fn register_exchange(
    control: &mut linkerd_protocol::framed::FramedStream<linkerd_yamux::YamuxStream>,
    msg: Message,
    request_id: u64,
    wait: Duration,
) -> LinkerResult<NewProxyResponse> {
    tokio::time::timeout(wait, async {
        control.send(&msg).await?;
        loop {
            let resp: Message = control.recv().await?;
            match resp.payload {
                Some(Payload::NewProxyResp(r)) if r.request_id == request_id => return Ok(r),
                Some(Payload::NewProxyResp(r)) => {
                    // 关联 id 不匹配：很可能是上一次重试的迟到响应，丢弃
                    warn!(
                        got = r.request_id,
                        want = request_id,
                        proxy = %r.proxy_name,
                        "discarding stale NewProxyResponse"
                    );
                }
                other => {
                    warn!(kind = ?other, "unexpected message on control stream during register");
                }
            }
        }
    })
    .await
    .map_err(|_| LinkerError::Connection("proxy register timeout".into()))?
}

/// 校验服务端是否支持本次实际建链使用的传输方式。
///
/// 旧版服务端不广播任何 `transport:*` 能力，此时不做拦截：连接既然已经建立，
/// 就说明该传输方式可用；只有服务端显式给出了传输能力清单时才做严格比对。
fn check_transport_capability(capabilities: &[String], mode: TransportMode) -> LinkerResult<()> {
    let declared: Vec<&str> =
        capabilities.iter().map(String::as_str).filter(|c| c.starts_with("transport:")).collect();
    if declared.is_empty() {
        return Ok(());
    }
    let needed = format!("transport:{}", mode.as_str());
    if declared.contains(&needed.as_str()) {
        Ok(())
    } else {
        Err(LinkerError::Protocol(format!(
            "server does not advertise {needed} (server caps: {capabilities:?})"
        )))
    }
}

/// 从服务端能力清单解析 UDP 端口（`transport:udp:<port>`）
///
/// 新服务端会同时广播裸值 `transport:udp`（旧客户端精确匹配用）与带端口值；
/// 这里只取第一个可解析的端口，没有任何带端口形式时返回 `None`（兼容旧服务端）。
pub(crate) fn parse_udp_endpoint(capabilities: &[String]) -> Option<u16> {
    capabilities
        .iter()
        .filter_map(|c| c.strip_prefix("transport:udp:"))
        .find_map(|port| port.parse::<u16>().ok())
}

/// 按 transport 分组：每个 transport 一条会话，并计算该组是否严格
///
/// `strict = 组内任一代理显式声明了该 transport`（`proxy.transport == Some(mode)`）。
fn group_by_transport(config: &ClientConfig) -> Vec<(TransportMode, Vec<ProxyItem>, bool)> {
    let default_mode = config.common.transport;
    let mut map: HashMap<TransportMode, (Vec<ProxyItem>, bool)> = HashMap::new();
    for proxy in &config.proxies {
        let mode = proxy.transport.unwrap_or(default_mode);
        let entry = map.entry(mode).or_insert_with(|| (Vec::new(), false));
        entry.0.push(proxy.clone());
        if proxy.transport.is_some() {
            entry.1 = true;
        }
    }
    map.into_iter().map(|(mode, (proxies, strict))| (mode, proxies, strict)).collect()
}

/// 由父配置派生子会话配置：固定 transport、只保留本组代理，严格组禁止回退 TCP
fn group_config(
    base: &ClientConfig,
    mode: TransportMode,
    proxies: Vec<ProxyItem>,
    strict: bool,
) -> ClientConfig {
    let mut cfg = base.clone();
    cfg.common.transport = mode;
    cfg.proxies = proxies;
    if strict {
        cfg.transport.udp.fallback_to_tcp = false;
    }
    cfg
}

/// 严格 UDP 组在「服务端明确不支持 UDP」时返回失败原因（含 udp 字样，便于 GUI 归因）
fn strict_udp_unavailable(
    mode: TransportMode,
    strict: bool,
    server_udp_missing: bool,
) -> Option<String> {
    if mode == TransportMode::Udp && strict && server_udp_missing {
        Some("服务端未广播 udp 能力（transport:udp），严格 UDP 代理不会回退 TCP".into())
    } else {
        None
    }
}

/// 该 proxy 是否需要在本地监听（socks / stcp visitor / xtcp visitor）
fn needs_local_listener(proxy: &ProxyItem) -> bool {
    match proxy.proxy_type.to_lowercase().as_str() {
        "socks" => true,
        "stcp" | "xtcp" => proxy.role == ProxyRole::Visitor,
        _ => false,
    }
}

fn next_request_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static CTR: AtomicU64 = AtomicU64::new(0);
    CTR.fetch_add(1, Ordering::Relaxed) + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn legacy_server_without_transport_caps_is_accepted() {
        let caps = caps(&["tcp", "udp", "http", "stcp", "xtcp"]);
        check_transport_capability(&caps, TransportMode::Tcp).expect("legacy server should work");
        check_transport_capability(&caps, TransportMode::Udp).expect("legacy server should work");
    }

    #[test]
    fn declared_transport_caps_are_enforced() {
        let caps = caps(&["tcp", "transport:tcp"]);
        check_transport_capability(&caps, TransportMode::Tcp).expect("tcp declared");
        assert!(check_transport_capability(&caps, TransportMode::Udp).is_err());
    }

    #[test]
    fn parse_udp_endpoint_variants() {
        // 裸值（旧服务端）：没有端口信息
        assert_eq!(parse_udp_endpoint(&caps(&["transport:tcp", "transport:udp"])), None);
        // 带端口（新服务端）
        assert_eq!(
            parse_udp_endpoint(&caps(&["transport:tcp", "transport:udp", "transport:udp:7001"])),
            Some(7001)
        );
        // 两者共存时优先带端口值
        assert_eq!(parse_udp_endpoint(&caps(&["transport:udp:7002", "transport:udp"])), Some(7002));
        // 完全没有 transport:* （极旧服务端）
        assert_eq!(parse_udp_endpoint(&caps(&["tcp", "udp", "http"])), None);
        // 非法端口跳过，取下一个可解析值
        assert_eq!(
            parse_udp_endpoint(&caps(&["transport:udp:abc", "transport:udp:7003"])),
            Some(7003)
        );
        // 空清单
        assert_eq!(parse_udp_endpoint(&[]), None);
    }

    fn proxy_item(name: &str, transport: Option<TransportMode>) -> ProxyItem {
        ProxyItem {
            name: name.into(),
            proxy_type: "tcp".into(),
            local_ip: "127.0.0.1".into(),
            local_port: 22,
            remote_port: None,
            custom_domains: Vec::new(),
            secret_key: None,
            username: None,
            transport,
            role: ProxyRole::Server,
        }
    }

    fn client_config(global: TransportMode, proxies: Vec<ProxyItem>) -> ClientConfig {
        ClientConfig {
            common: linkerd_config::client::Common {
                server_addr: "127.0.0.1".into(),
                server_port: 7000,
                transport: global,
                ..Default::default()
            },
            transport: linkerd_config::transport::TransportSection::default(),
            proxies,
        }
    }

    #[test]
    fn implicit_udp_group_is_not_strict() {
        let cfg =
            client_config(TransportMode::Udp, vec![proxy_item("a", None), proxy_item("b", None)]);
        let groups = group_by_transport(&cfg);
        assert_eq!(groups.len(), 1, "全隐性 udp 只有一条 udp 会话");
        let (mode, proxies, strict) = &groups[0];
        assert_eq!(*mode, TransportMode::Udp);
        assert_eq!(proxies.len(), 2);
        assert!(!strict, "没有任何代理显式声明 udp 时不严格");
        // 非严格组保留用户的回退开关（默认 true）
        let child = group_config(&cfg, *mode, proxies.clone(), *strict);
        assert!(child.transport.udp.fallback_to_tcp);
    }

    #[test]
    fn explicit_udp_makes_whole_group_strict_without_splitting() {
        let cfg = client_config(
            TransportMode::Udp,
            vec![proxy_item("socks", Some(TransportMode::Udp)), proxy_item("ssh", None)],
        );
        let groups = group_by_transport(&cfg);
        assert_eq!(groups.len(), 1, "全局 udp + 显式 udp 仍是一条 udp 会话");
        let (mode, proxies, strict) = &groups[0];
        assert_eq!(*mode, TransportMode::Udp);
        assert!(strict, "组内任一代理显式声明即整组严格");
        assert_eq!(proxies.len(), 2);

        // 早退分支（单组）也必须套用 strict：禁止回退 TCP
        let child = group_config(&cfg, *mode, proxies.clone(), *strict);
        assert!(!child.transport.udp.fallback_to_tcp, "严格组必须强制关闭回退");
        assert_eq!(child.common.transport, TransportMode::Udp);
    }

    #[test]
    fn mixed_transports_split_into_two_groups() {
        let cfg = client_config(
            TransportMode::Tcp,
            vec![proxy_item("socks", Some(TransportMode::Udp)), proxy_item("ssh", None)],
        );
        let groups = group_by_transport(&cfg);
        assert_eq!(groups.len(), 2, "tcp 与 udp 各一条会话");
        let udp = groups.iter().find(|(m, _, _)| *m == TransportMode::Udp).expect("udp group");
        let tcp = groups.iter().find(|(m, _, _)| *m == TransportMode::Tcp).expect("tcp group");
        assert!(udp.2, "显式 udp 组严格");
        assert!(!tcp.2, "跟随全局的 tcp 组不严格");
        assert_eq!(udp.1[0].name, "socks");
        assert_eq!(tcp.1[0].name, "ssh");
    }

    #[test]
    fn strict_udp_requires_server_capability() {
        assert!(strict_udp_unavailable(TransportMode::Udp, true, true).is_some());
        assert!(strict_udp_unavailable(TransportMode::Udp, false, true).is_none());
        assert!(strict_udp_unavailable(TransportMode::Udp, true, false).is_none());
        assert!(strict_udp_unavailable(TransportMode::Tcp, true, true).is_none());
        let reason = strict_udp_unavailable(TransportMode::Udp, true, true).unwrap();
        assert!(reason.contains("udp"), "失败原因必须包含 udp 便于归因: {reason}");
    }
}
