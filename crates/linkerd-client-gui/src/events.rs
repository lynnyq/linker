//! SessionEvent → 前端事件 + 派生 UI 状态 + 托盘同步 + 系统通知

use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::json;
use tauri::{AppHandle, Emitter, Manager};
use tokio::sync::broadcast::error::RecvError;
use tracing::warn;

use linkerd_client::SessionEvent;

use crate::state::{AppState, GuiStatus, ProxyStage, ProxyStatus, Stage};
use crate::tray;

/// 「断线」通知每次会话只弹一次，避免重连时刷屏
static DISCONNECT_NOTIFIED: AtomicBool = AtomicBool::new(false);

/// 订阅控制器事件，转成 `session://event` 与 `session://state`
pub fn spawn(app: AppHandle) {
    let controller = app.state::<AppState>().controller.clone();
    let mut rx = controller.subscribe();
    tauri::async_runtime::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(event) => handle(&app, event).await,
                Err(RecvError::Lagged(skipped)) => warn!(skipped, "session event lagged"),
                Err(RecvError::Closed) => break,
            }
        }
    });
}

async fn handle(app: &AppHandle, event: SessionEvent) {
    let state = app.state::<AppState>();
    {
        let mut status = state.status.write().await;
        apply(&mut status, &event);

        // 统计总量与分代理流量同步（DashboardState 是唯一数据源）
        let stats = state.controller.stats();
        status.total_in = stats.total_bytes_in.load(std::sync::atomic::Ordering::Relaxed);
        status.total_out = stats.total_bytes_out.load(std::sync::atomic::Ordering::Relaxed);
        for info in stats.snapshot_proxies().await {
            if let Some(row) = status.proxies.iter_mut().find(|r| r.name == info.proxy_name) {
                row.bytes_in = info.bytes_in;
                row.bytes_out = info.bytes_out;
                if row.remote_port.is_none() {
                    row.remote_port = Some(info.remote_port);
                }
            }
        }

        let _ = app.emit("session://event", event_payload(&event));
        let _ = app.emit("session://state", &*status);
    }
    maybe_notify(app, &event).await;
    tray::sync(app).await;
}

/// 连接建立 / 意外断开 / 连续重连失败时弹系统通知（用户主动停止不打扰）
async fn maybe_notify(app: &AppHandle, event: &SessionEvent) {
    use tauri_plugin_notification::NotificationExt;

    match event {
        SessionEvent::Connected { .. } => {
            DISCONNECT_NOTIFIED.store(false, Ordering::SeqCst);
        }
        SessionEvent::Stopped => {
            DISCONNECT_NOTIFIED.store(false, Ordering::SeqCst);
            return;
        }
        _ => {}
    }

    let state = app.state::<AppState>();
    if !state.settings.read().await.notifications {
        return;
    }

    let (title, body) = match event {
        SessionEvent::Connected { .. } => {
            let id = state.settings.read().await.last_profile.clone();
            let name = id
                .and_then(|id| state.profiles.list().into_iter().find(|m| m.id == id))
                .map(|m| m.name)
                .unwrap_or_else(|| "服务器".into());
            ("Linker 已连接", format!("已连接到 {name}"))
        }
        SessionEvent::Disconnected { reason, retry_in_ms: Some(_) } => {
            if DISCONNECT_NOTIFIED.swap(true, Ordering::SeqCst) {
                return;
            }
            ("Linker 连接断开", format!("{reason}，正在自动重连"))
        }
        SessionEvent::Disconnected { reason, retry_in_ms: None } => {
            ("Linker 已停止重连", reason.clone())
        }
        SessionEvent::Reconnecting { attempt: 3, .. } => {
            ("Linker 重连失败", "已连续重连 3 次仍未成功，请检查网络或服务器".into())
        }
        _ => return,
    };

    if let Err(e) = app.notification().builder().title(title).body(body).show() {
        tracing::debug!("发送系统通知失败: {e}");
    }
}

/// 事件 → 状态机的唯一落点
fn apply(status: &mut GuiStatus, event: &SessionEvent) {
    match event {
        SessionEvent::Connecting { transport } => {
            status.stage = Stage::Connecting;
            status.transport = Some(transport.as_str().to_string());
            status.retry_in_ms = None;
        }
        SessionEvent::Connected { session_id, transport, connected_at_ms } => {
            status.stage = Stage::Connected;
            status.session_id = Some(*session_id);
            status.transport = Some(transport.as_str().to_string());
            status.connected_at_ms = Some(*connected_at_ms);
            status.attempt = None;
            status.retry_in_ms = None;
            status.last_error = None;
        }
        SessionEvent::ProxyRegistered { name, proxy_type, remote_port } => {
            match status.proxies.iter_mut().find(|p| &p.name == name) {
                Some(row) => {
                    row.stage = ProxyStage::Registered;
                    row.remote_port = Some(*remote_port);
                    row.error = None;
                }
                None => status.proxies.push(ProxyStatus {
                    name: name.clone(),
                    proxy_type: proxy_type.clone(),
                    local_addr: String::new(),
                    remote_port: Some(*remote_port),
                    stage: ProxyStage::Registered,
                    error: None,
                    bytes_in: 0,
                    bytes_out: 0,
                }),
            }
        }
        SessionEvent::ProxyFailed { name, error } => {
            if let Some(row) = status.proxies.iter_mut().find(|p| &p.name == name) {
                row.stage = ProxyStage::Failed;
                row.error = Some(error.clone());
            }
        }
        SessionEvent::Disconnected { reason, retry_in_ms } => {
            status.last_error = Some(reason.clone());
            status.retry_in_ms = *retry_in_ms;
            if retry_in_ms.is_some() {
                status.stage = Stage::Reconnecting;
            } else {
                // 鉴权失败等不可重试场景：直接回 Idle
                status.stage = Stage::Idle;
                status.session_id = None;
            }
        }
        SessionEvent::Reconnecting { attempt, delay_ms } => {
            status.stage = Stage::Reconnecting;
            status.attempt = Some(*attempt);
            status.retry_in_ms = Some(*delay_ms);
        }
        SessionEvent::Stopped => {
            status.stage = Stage::Idle;
            status.session_id = None;
            status.attempt = None;
            status.retry_in_ms = None;
        }
    }
}

/// 原始事件转发给前端（SessionEvent 本身不实现 Serialize，这里手工展开）
fn event_payload(event: &SessionEvent) -> serde_json::Value {
    match event {
        SessionEvent::Connecting { transport } => {
            json!({ "kind": "connecting", "transport": transport.as_str() })
        }
        SessionEvent::Connected { session_id, transport, connected_at_ms } => json!({
            "kind": "connected",
            "sessionId": session_id,
            "transport": transport.as_str(),
            "connectedAtMs": connected_at_ms,
        }),
        SessionEvent::ProxyRegistered { name, proxy_type, remote_port } => json!({
            "kind": "proxyRegistered",
            "name": name,
            "proxyType": proxy_type,
            "remotePort": remote_port,
        }),
        SessionEvent::ProxyFailed { name, error } => json!({
            "kind": "proxyFailed",
            "name": name,
            "error": error,
        }),
        SessionEvent::Disconnected { reason, retry_in_ms } => json!({
            "kind": "disconnected",
            "reason": reason,
            "retryInMs": retry_in_ms,
        }),
        SessionEvent::Reconnecting { attempt, delay_ms } => json!({
            "kind": "reconnecting",
            "attempt": attempt,
            "delayMs": delay_ms,
        }),
        SessionEvent::Stopped => json!({ "kind": "stopped" }),
    }
}
