//! IPC 命令：前端 `invoke` 的唯一入口
//!
//! 托盘菜单也复用这里的 `do_*` 函数，避免两套逻辑。

use std::sync::atomic::Ordering;

use linkerd_config::client::ClientConfig;
use serde::Serialize;
use tauri::{AppHandle, Manager, State};

use crate::logging::LogLine;
use crate::settings::{Settings, SettingsPatch};
use crate::state::{AppState, GuiStatus, Stage};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Bootstrap {
    pub version: String,
    pub config_dir: String,
    pub config_path: Option<String>,
    pub settings: Settings,
    pub status: GuiStatus,
    pub logs: Vec<LogLine>,
}

/// 一次拿全首屏需要的数据
#[tauri::command]
pub async fn get_bootstrap(state: State<'_, AppState>) -> Result<Bootstrap, String> {
    let settings = state.settings.read().await.clone();
    let status = state.status.read().await.clone();
    tracing::info!(
        theme = %settings.theme,
        config = ?settings.last_config_path,
        "前端已拉取首屏数据"
    );
    Ok(Bootstrap {
        version: env!("CARGO_PKG_VERSION").to_string(),
        config_dir: state.config_dir.display().to_string(),
        config_path: settings.last_config_path.clone(),
        logs: state.logs.tail(0),
        settings,
        status,
    })
}

/// 前端首帧就绪后显示窗口，避免主题切换前闪白
#[tauri::command]
pub async fn frontend_ready(window: tauri::WebviewWindow) -> Result<(), String> {
    window.show().map_err(|e| e.to_string())?;
    window.set_focus().map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn connect(
    state: State<'_, AppState>,
    path: Option<String>,
) -> Result<GuiStatus, String> {
    do_connect(&state, path).await
}

#[tauri::command]
pub async fn disconnect(state: State<'_, AppState>) -> Result<GuiStatus, String> {
    do_disconnect(&state).await
}

#[tauri::command]
pub async fn get_status(state: State<'_, AppState>) -> Result<GuiStatus, String> {
    let mut status = state.status.read().await.clone();
    let stats = state.controller.stats();
    status.total_in = stats.total_bytes_in.load(Ordering::Relaxed);
    status.total_out = stats.total_bytes_out.load(Ordering::Relaxed);
    for info in stats.snapshot_proxies().await {
        if let Some(row) = status.proxies.iter_mut().find(|r| r.name == info.proxy_name) {
            row.bytes_in = info.bytes_in;
            row.bytes_out = info.bytes_out;
            if row.remote_port.is_none() {
                row.remote_port = Some(info.remote_port);
            }
        }
    }
    Ok(status)
}

#[tauri::command]
pub async fn get_logs(state: State<'_, AppState>, since_seq: u64) -> Result<Vec<LogLine>, String> {
    Ok(state.logs.tail(since_seq))
}

#[tauri::command]
pub async fn clear_logs(state: State<'_, AppState>) -> Result<(), String> {
    state.logs.clear();
    Ok(())
}

#[tauri::command]
pub async fn update_settings(
    state: State<'_, AppState>,
    patch: SettingsPatch,
) -> Result<Settings, String> {
    do_update_settings(&state, patch).await
}

#[tauri::command]
pub async fn reveal_config_dir(app: AppHandle) -> Result<(), String> {
    open_config_dir(&app);
    Ok(())
}

// ---- 托盘与命令共用的实现 ----

pub async fn do_connect(state: &AppState, path: Option<String>) -> Result<GuiStatus, String> {
    if state.controller.is_running() {
        return Err("会话已在运行".into());
    }

    let target = match path {
        Some(path) => path,
        None => state
            .settings
            .read()
            .await
            .last_config_path
            .clone()
            .ok_or_else(|| "尚未选择配置文件".to_string())?,
    };
    let cfg = ClientConfig::from_file(&target).map_err(|e| format!("配置文件读取失败：{e}"))?;
    tracing::info!(path = %target, proxies = cfg.proxies.len(), "加载配置并启动会话");

    {
        let mut status = state.status.write().await;
        *status = GuiStatus::from_config(&cfg);
    }
    state.controller.start(cfg).await.map_err(|e| e.to_string())?;

    {
        let mut settings = state.settings.write().await;
        settings.last_config_path = Some(target);
        let snapshot = settings.clone();
        drop(settings);
        state.persist_settings(&snapshot);
    }

    Ok(state.status.read().await.clone())
}

pub async fn do_disconnect(state: &AppState) -> Result<GuiStatus, String> {
    state.status.write().await.stage = Stage::Stopping;
    state.controller.stop().await;
    {
        let mut status = state.status.write().await;
        status.stage = Stage::Idle;
        status.session_id = None;
        status.attempt = None;
        status.retry_in_ms = None;
    }
    tracing::info!("会话已停止");
    Ok(state.status.read().await.clone())
}

pub async fn do_update_settings(
    state: &AppState,
    patch: SettingsPatch,
) -> Result<Settings, String> {
    let snapshot = {
        let mut settings = state.settings.write().await;
        settings.apply(patch);
        state.set_close_to_tray(settings.close_to_tray);
        settings.clone()
    };
    state.persist_settings(&snapshot);
    Ok(snapshot)
}

/// 在系统文件管理器中打开配置目录
pub fn open_config_dir(app: &AppHandle) {
    let state = app.state::<AppState>();
    let dir = state.config_dir.clone();
    let _ = std::fs::create_dir_all(&dir);

    let spawned = if cfg!(target_os = "macos") {
        std::process::Command::new("open").arg(&dir).spawn()
    } else if cfg!(target_os = "windows") {
        std::process::Command::new("explorer").arg(&dir).spawn()
    } else {
        std::process::Command::new("xdg-open").arg(&dir).spawn()
    };
    if let Err(e) = spawned {
        tracing::warn!("打开配置目录失败: {e}");
    }
}
