//! 会话控制层 —— GUI 用的启动/停止入口与生命周期事件
//!
//! 设计要点：
//! - `SessionController` 可克隆，内部状态共享（GUI 多处持有同一个控制器）
//! - 事件通过 `broadcast` 单向下发；没有订阅者时发送失败被忽略，零副作用
//! - `stop()` 先发取消信号，最多等 3 秒，超时直接 abort，保证端口尽快释放

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use linkerd_config::client::ClientConfig;
use linkerd_config::transport::TransportMode;
use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use tokio::sync::{Mutex, broadcast};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::ClientSession;

/// 会话生命周期事件 —— GUI 状态面板的唯一数据来源
#[derive(Debug, Clone)]
pub enum SessionEvent {
    /// 开始建链（含重连后的每一次尝试）
    Connecting { transport: TransportMode },
    /// 握手完成，进入主循环
    Connected { session_id: u32, transport: TransportMode, connected_at_ms: u64 },
    /// 单个代理注册成功
    ProxyRegistered { name: String, proxy_type: String, remote_port: u16 },
    /// 单个代理注册最终失败
    ProxyFailed { name: String, error: String },
    /// 会话断开；`retry_in_ms` 为 None 表示不再重试（如鉴权失败）
    Disconnected { reason: String, retry_in_ms: Option<u64> },
    /// 正在退避重连
    Reconnecting { attempt: u32, delay_ms: u64 },
    /// 会话已停止（用户主动停止或鉴权失败后收尾）
    Stopped,
}

/// 会话挂载点：CLI 不填任何字段，因此没有额外开销
#[derive(Clone, Default)]
pub struct SessionHooks {
    /// 生命周期事件出口
    pub events: Option<broadcast::Sender<SessionEvent>>,
    /// 流量统计（复用 server 侧同一套 `DashboardState`）
    pub stats: Option<DashboardState>,
    /// 取消信号
    pub cancel: Option<CancellationToken>,
}

/// 连接控制器：GUI 侧持有，负责启动/停止会话
#[derive(Clone)]
pub struct SessionController {
    inner: Arc<Inner>,
}

struct Inner {
    events: broadcast::Sender<SessionEvent>,
    stats: DashboardState,
    cancel: Mutex<CancellationToken>,
    handle: Mutex<Option<JoinHandle<()>>>,
    running: AtomicBool,
}

impl Default for SessionController {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionController {
    pub fn new() -> Self {
        let (events, _) = broadcast::channel(256);
        SessionController {
            inner: Arc::new(Inner {
                events,
                stats: DashboardState::new(),
                cancel: Mutex::new(CancellationToken::new()),
                handle: Mutex::new(None),
                running: AtomicBool::new(false),
            }),
        }
    }

    /// 启动会话；已在运行时返回错误，不做隐式重启
    pub async fn start(&self, config: ClientConfig) -> LinkerResult<()> {
        if self.inner.running.swap(true, Ordering::SeqCst) {
            return Err(LinkerError::Config("session already running".into()));
        }

        let token = CancellationToken::new();
        *self.inner.cancel.lock().await = token.clone();

        let hooks = SessionHooks {
            events: Some(self.inner.events.clone()),
            stats: Some(self.inner.stats.clone()),
            cancel: Some(token),
        };
        let session = ClientSession::with_hooks(config, hooks);

        let inner = Arc::clone(&self.inner);
        let handle = tokio::spawn(async move {
            let result = session.run().await;
            if let Err(e) = &result {
                warn!("session ended: {e}");
            }
            inner.running.store(false, Ordering::SeqCst);
            let _ = inner.events.send(SessionEvent::Stopped);
        });
        *self.inner.handle.lock().await = Some(handle);
        Ok(())
    }

    /// 停止会话：发取消信号 → 最多等 3 秒 → 超时 abort
    pub async fn stop(&self) {
        let token = self.inner.cancel.lock().await.clone();
        token.cancel();

        let mut slot = self.inner.handle.lock().await;
        let Some(handle) = slot.take() else {
            self.inner.running.store(false, Ordering::SeqCst);
            return;
        };
        let abort = handle.abort_handle();
        if tokio::time::timeout(Duration::from_secs(3), handle).await.is_err() {
            warn!("session did not stop in 3s, aborting task");
            abort.abort();
            self.inner.running.store(false, Ordering::SeqCst);
            let _ = self.inner.events.send(SessionEvent::Stopped);
        }
    }

    /// 订阅生命周期事件（可多次调用，各自独立）
    pub fn subscribe(&self) -> broadcast::Receiver<SessionEvent> {
        self.inner.events.subscribe()
    }

    /// 流量统计读取入口
    pub fn stats(&self) -> DashboardState {
        self.inner.stats.clone()
    }

    pub fn is_running(&self) -> bool {
        self.inner.running.load(Ordering::SeqCst)
    }
}
