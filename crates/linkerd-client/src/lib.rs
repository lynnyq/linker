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
use tracing::{error, info, warn};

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

        // 按 proxy 分流：每个 transport 一条独立会话（TCP 与 UDP 可并存）
        let default_mode = self.config.common.transport;
        if self.config.proxies.iter().all(|p| p.transport.is_none()) {
            return self.run_with_backoff().await;
        }

        let mut groups: HashMap<TransportMode, Vec<ProxyItem>> = HashMap::new();
        for proxy in &self.config.proxies {
            groups.entry(proxy.transport.unwrap_or(default_mode)).or_default().push(proxy.clone());
        }
        if groups.len() <= 1 {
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
            let child = Self::with_slots(cfg, self.slots.clone(), self.hooks.clone());
            return child.run_with_backoff().await;
        }

        let (done_tx, mut done_rx) = mpsc::channel::<LinkerResult<()>>(groups.len().max(1));
        let group_cancel = self
            .hooks
            .cancel
            .as_ref()
            .map_or_else(CancellationToken::new, CancellationToken::child_token);
        let mut tasks = Vec::with_capacity(groups.len());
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
                reason,
                retry_in_ms: Some(wait.as_millis() as u64),
            });
            self.emit(SessionEvent::Reconnecting { attempt, delay_ms: wait.as_millis() as u64 });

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

        self.emit(SessionEvent::Connected {
            session_id,
            transport: mode,
            connected_at_ms: now_ms(),
        });

        // 把本会话句柄发布给常驻 listener；会话结束由 guard 清空
        let _slot_guard = self.publish_slots(&yamux, session_id, &hs.capabilities);

        let registry =
            self.register_proxies(&mut control, &yamux, session_id, &hs.capabilities).await?;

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
}
