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
        SessionEvent::Disconnected { reason, retry_in_ms: Some(_), .. } => {
            if DISCONNECT_NOTIFIED.swap(true, Ordering::SeqCst) {
                return;
            }
            ("Linker 连接断开", format!("{reason}，正在自动重连"))
        }
        SessionEvent::Disconnected { reason, retry_in_ms: None, .. } => {
            ("Linker 已停止重连", reason.clone())
        }
        SessionEvent::Reconnecting { attempt: 3, .. } => {
            ("Linker 重连失败", "已连续重连 3 次仍未成功，请检查网络或服务器".into())
        }
        _ => return,
    };

    notify(app, title, &body);
}

/// 弹系统通知。macOS 上显式指定应用图标：系统按 bundle 归属取图标，
/// 归属缺失或缓存异常时弹窗左侧会是空白
#[cfg(target_os = "macos")]
fn notify(_app: &AppHandle, title: &str, body: &str) {
    let (title, body) = (title.to_string(), body.to_string());
    // 送达前会阻塞到系统确认，挪到阻塞线程，避免拖住会话事件循环
    drop(tauri::async_runtime::spawn_blocking(move || {
        let icon = app_icon_path();
        let mut notification = mac_notification_sys::Notification::new();
        notification.title(&title).message(&body);
        if let Some(icon) = icon.as_deref() {
            notification.app_icon(icon);
        }
        if let Err(e) = notification.send() {
            tracing::debug!("发送系统通知失败: {e}");
        }
    }));
}

#[cfg(not(target_os = "macos"))]
fn notify(app: &AppHandle, title: &str, body: &str) {
    use tauri_plugin_notification::NotificationExt;

    if let Err(e) = app.notification().builder().title(title).body(body).show() {
        tracing::debug!("发送系统通知失败: {e}");
    }
}

/// 通知图标：打包运行时取 bundle 内的 icon.icns，开发期把内嵌 PNG 落到临时目录
#[cfg(target_os = "macos")]
fn app_icon_path() -> Option<String> {
    if let Ok(exe) = std::env::current_exe()
        && let Some(bundle) = exe.parent().and_then(|p| p.parent())
    {
        let icns = bundle.join("Resources/icon.icns");
        if icns.is_file() {
            return Some(icns.to_string_lossy().into_owned());
        }
    }

    let path = std::env::temp_dir().join("com.linker.client-notification-icon.png");
    if !path.is_file() {
        std::fs::write(&path, include_bytes!("../icons/icon.png")).ok()?;
    }
    Some(path.to_string_lossy().into_owned())
}

/// 事件 → 状态机的唯一落点
fn apply(status: &mut GuiStatus, event: &SessionEvent) {
    match event {
        SessionEvent::Connecting { transport } => {
            let session = status.session_mut(transport.as_str());
            session.stage = Stage::Connecting;
            status.retry_in_ms = None;
            status.recompute_stage();
        }
        SessionEvent::Connected {
            session_id,
            transport,
            requested_transport,
            connected_at_ms,
            udp_port,
        } => {
            // 发生回退时，配置期望的承载层不会再有会话：把它清回 Idle，避免聚合一直停在 Connecting
            if requested_transport != transport {
                let abandoned = requested_transport.as_str().to_string();
                if let Some(session) = status.sessions.iter_mut().find(|s| s.transport == abandoned)
                {
                    session.stage = Stage::Idle;
                    session.session_id = None;
                    session.connected_at_ms = None;
                    session.udp_port = None;
                }
            }
            let session = status.session_mut(transport.as_str());
            session.stage = Stage::Connected;
            session.session_id = Some(*session_id);
            session.connected_at_ms = Some(*connected_at_ms);
            session.udp_port = *udp_port;
            status.attempt = None;
            status.retry_in_ms = None;
            status.last_error = None;
            status.recompute_stage();
        }
        SessionEvent::ProxyRegistered { name, proxy_type, remote_port, transport } => {
            let transport = Some(transport.as_str().to_string());
            match status.proxies.iter_mut().find(|p| &p.name == name) {
                Some(row) => {
                    row.stage = ProxyStage::Registered;
                    row.remote_port = Some(*remote_port);
                    row.error = None;
                    row.transport = transport;
                }
                None => status.proxies.push(ProxyStatus {
                    name: name.clone(),
                    proxy_type: proxy_type.clone(),
                    local_addr: String::new(),
                    remote_port: Some(*remote_port),
                    stage: ProxyStage::Registered,
                    error: None,
                    transport,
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
        SessionEvent::Disconnected { transport, reason, retry_in_ms } => {
            status.last_error = Some(reason.clone());
            status.retry_in_ms = *retry_in_ms;
            let name = transport.as_str().to_string();
            let stage = if retry_in_ms.is_some() { Stage::Reconnecting } else { Stage::Idle };
            let session = status.session_mut(&name);
            session.stage = stage;
            session.session_id = None;
            if retry_in_ms.is_none() {
                session.connected_at_ms = None;
                session.udp_port = None;
            }
            // 该 transport 下仍停在注册中的代理不会再有结果：直接标失败并给出原因
            status.fail_registering(&name, reason);
            status.recompute_stage();
        }
        SessionEvent::Reconnecting { transport, attempt, delay_ms } => {
            status.attempt = Some(*attempt);
            status.retry_in_ms = Some(*delay_ms);
            status.session_mut(transport.as_str()).stage = Stage::Reconnecting;
            status.recompute_stage();
        }
        SessionEvent::Stopped => {
            for session in &mut status.sessions {
                session.stage = Stage::Idle;
                session.session_id = None;
                session.connected_at_ms = None;
                session.udp_port = None;
            }
            status.attempt = None;
            status.retry_in_ms = None;
            status.recompute_stage();
        }
    }
}

/// 原始事件转发给前端（SessionEvent 本身不实现 Serialize，这里手工展开）
fn event_payload(event: &SessionEvent) -> serde_json::Value {
    match event {
        SessionEvent::Connecting { transport } => {
            json!({ "kind": "connecting", "transport": transport.as_str() })
        }
        SessionEvent::Connected {
            session_id,
            transport,
            requested_transport,
            connected_at_ms,
            udp_port,
        } => json!({
            "kind": "connected",
            "sessionId": session_id,
            "transport": transport.as_str(),
            "requestedTransport": requested_transport.as_str(),
            "connectedAtMs": connected_at_ms,
            "udpPort": udp_port,
        }),
        SessionEvent::ProxyRegistered { name, proxy_type, remote_port, transport } => json!({
            "kind": "proxyRegistered",
            "name": name,
            "proxyType": proxy_type,
            "remotePort": remote_port,
            "transport": transport.as_str(),
        }),
        SessionEvent::ProxyFailed { name, error } => json!({
            "kind": "proxyFailed",
            "name": name,
            "error": error,
        }),
        SessionEvent::Disconnected { transport, reason, retry_in_ms } => json!({
            "kind": "disconnected",
            "transport": transport.as_str(),
            "reason": reason,
            "retryInMs": retry_in_ms,
        }),
        SessionEvent::Reconnecting { transport, attempt, delay_ms } => json!({
            "kind": "reconnecting",
            "transport": transport.as_str(),
            "attempt": attempt,
            "delayMs": delay_ms,
        }),
        SessionEvent::Stopped => json!({ "kind": "stopped" }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_config::client::{ClientConfig, Common, ProxyItem, ProxyRole};
    use linkerd_config::transport::{TransportMode, TransportSection};

    fn proxy(name: &str, transport: Option<TransportMode>) -> ProxyItem {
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
            common: Common {
                server_addr: "127.0.0.1".into(),
                server_port: 7000,
                transport: global,
                ..Default::default()
            },
            transport: TransportSection::default(),
            proxies,
        }
    }

    fn connected(
        transport: TransportMode,
        requested: TransportMode,
        udp_port: Option<u16>,
    ) -> SessionEvent {
        SessionEvent::Connected {
            session_id: 1,
            transport,
            requested_transport: requested,
            connected_at_ms: 1,
            udp_port,
        }
    }

    #[test]
    fn fallback_clears_abandoned_transport() {
        // 全局 udp + 隐式代理：回退到 tcp 后不能一直停在 Connecting
        let cfg = client_config(TransportMode::Udp, vec![proxy("socks", None)]);
        let mut status = GuiStatus::from_config(&cfg);
        apply(&mut status, &SessionEvent::Connecting { transport: TransportMode::Udp });
        apply(&mut status, &SessionEvent::Connecting { transport: TransportMode::Tcp });
        apply(&mut status, &connected(TransportMode::Tcp, TransportMode::Udp, None));

        assert_eq!(status.stage, Stage::Connected, "回退成功后聚合应为已连接");
        let udp = status.sessions.iter().find(|s| s.transport == "udp").expect("udp session");
        assert_eq!(udp.stage, Stage::Idle, "被放弃的 udp 会话应清零");
        let tcp = status.sessions.iter().find(|s| s.transport == "tcp").expect("tcp session");
        assert_eq!(tcp.stage, Stage::Connected);
    }

    #[test]
    fn disconnected_only_affects_its_own_transport() {
        let cfg = client_config(
            TransportMode::Tcp,
            vec![proxy("socks", Some(TransportMode::Udp)), proxy("ssh", None)],
        );
        let mut status = GuiStatus::from_config(&cfg);
        apply(&mut status, &SessionEvent::Connecting { transport: TransportMode::Tcp });
        apply(&mut status, &connected(TransportMode::Tcp, TransportMode::Tcp, None));
        apply(&mut status, &SessionEvent::Connecting { transport: TransportMode::Udp });
        apply(&mut status, &connected(TransportMode::Udp, TransportMode::Udp, Some(7001)));
        assert_eq!(status.stage, Stage::Connected);

        // udp 断开：不能把 tcp 会话也标成重连
        apply(
            &mut status,
            &SessionEvent::Disconnected {
                transport: TransportMode::Udp,
                reason: "udp transport failed".into(),
                retry_in_ms: Some(1000),
            },
        );
        let tcp = status.sessions.iter().find(|s| s.transport == "tcp").expect("tcp session");
        assert_eq!(tcp.stage, Stage::Connected, "tcp 会话不应被 udp 的断开影响");
        let udp = status.sessions.iter().find(|s| s.transport == "udp").expect("udp session");
        assert_eq!(udp.stage, Stage::Reconnecting);
    }
}
