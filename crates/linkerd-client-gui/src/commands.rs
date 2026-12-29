//! IPC 命令：前端 `invoke` 的唯一入口
//!
//! 托盘菜单也复用这里的 `do_*` 函数，避免两套逻辑。

use std::sync::atomic::Ordering;
use std::time::Duration;

use linkerd_config::client::ClientConfig;
use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager, State};

use crate::logging::LogLine;
use crate::profiles::ProfileMeta;
use crate::settings::{Settings, SettingsPatch};
use crate::state::{AppState, GuiStatus, Stage};
use crate::update::UpdateInfo;

/// 单次 `test_connect` 的最长等待时间
const TEST_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Bootstrap {
    pub version: String,
    pub config_dir: String,
    pub settings: Settings,
    pub status: GuiStatus,
    pub logs: Vec<LogLine>,
    /// 配置档列表（已清理孤儿）
    pub profiles: Vec<ProfileMeta>,
    /// 当前选中的配置档 id（可能已失效，前端应与 profiles 求交）
    pub current_profile: Option<String>,
}

/// 一次拿全首屏需要的数据
#[tauri::command]
pub async fn get_bootstrap(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
) -> Result<Bootstrap, String> {
    let settings = state.settings.read().await.clone();
    let status = state.status.read().await.clone();
    let profiles = state.profiles.list();
    tracing::info!(
        theme = %settings.theme,
        profile = ?settings.last_profile,
        profiles = profiles.len(),
        "前端已拉取首屏数据"
    );
    Ok(Bootstrap {
        // 取 tauri.conf.json 里的版本，而不是 crate 版本，保证界面显示与安装包/latest.json 一致
        version: app.package_info().version.to_string(),
        config_dir: state.config_dir.display().to_string(),
        current_profile: settings.last_profile.clone(),
        settings,
        status,
        logs: state.logs.tail(0),
        profiles,
    })
}

/// 前端首帧就绪后显示窗口，避免主题切换前闪白
#[tauri::command]
pub async fn frontend_ready(window: tauri::WebviewWindow) -> Result<(), String> {
    window.show().map_err(|e| e.to_string())?;
    window.set_focus().map_err(|e| e.to_string())
}

// ---- 配置档 ----

#[tauri::command]
pub async fn list_profiles(state: State<'_, AppState>) -> Result<Vec<ProfileMeta>, String> {
    Ok(state.profiles.list())
}

/// 读取配置档内容（snake_case 字段，与 TOML 一一对应）
#[tauri::command]
pub async fn get_profile(state: State<'_, AppState>, id: String) -> Result<ClientConfig, String> {
    state.profiles.load(&id).map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn save_profile(
    app: AppHandle,
    state: State<'_, AppState>,
    id: Option<String>,
    name: String,
    config: ClientConfig,
) -> Result<ProfileMeta, String> {
    let saved = match id {
        Some(id) => state.profiles.update(&id, &name, &config),
        None => state.profiles.create(&name, &config),
    }
    .map_err(|e| e.to_string())?;

    let mut became_current = false;
    {
        let mut settings = state.settings.write().await;
        if settings.last_profile.as_deref().is_none_or(|cur| cur == saved.id) {
            settings.last_profile = Some(saved.id.clone());
            became_current = true;
        }
    }
    if became_current {
        let snapshot = state.settings.read().await.clone();
        state.persist_settings(&snapshot);
    }
    tracing::info!(id = %saved.id, name = %saved.name, "配置档已保存");
    crate::tray::sync_profiles(&app).await;
    Ok(saved)
}

#[tauri::command]
pub async fn delete_profile(
    app: AppHandle,
    state: State<'_, AppState>,
    id: String,
) -> Result<Vec<ProfileMeta>, String> {
    if state.controller.is_running() {
        return Err("请先断开当前会话".into());
    }
    state.profiles.delete(&id).map_err(|e| e.to_string())?;

    {
        let mut settings = state.settings.write().await;
        if settings.last_profile.as_deref() == Some(id.as_str()) {
            settings.last_profile = None;
        }
    }
    let snapshot = state.settings.read().await.clone();
    state.persist_settings(&snapshot);
    crate::tray::sync_profiles(&app).await;
    Ok(state.profiles.list())
}

#[tauri::command]
pub async fn select_profile(
    app: AppHandle,
    state: State<'_, AppState>,
    id: String,
) -> Result<Settings, String> {
    do_select_profile(&app, &state, id).await
}

/// 导入任意路径的 `client.toml`：校验后复制为新的配置档
#[tauri::command]
pub async fn import_profile(
    app: AppHandle,
    state: State<'_, AppState>,
    path: String,
) -> Result<ProfileMeta, String> {
    let meta = state.profiles.import(std::path::Path::new(&path)).map_err(|e| e.to_string())?;
    tracing::info!(name = %meta.name, "已导入配置档");
    crate::tray::sync_profiles(&app).await;
    Ok(meta)
}

#[tauri::command]
pub async fn export_profile(
    state: State<'_, AppState>,
    id: String,
    path: String,
) -> Result<(), String> {
    state.profiles.export(&id, std::path::Path::new(&path)).map_err(|e| e.to_string())?;
    tracing::info!(id = %id, path = %path, "已导出配置档");
    Ok(())
}

/// 只校验不落盘：返回给表单做字段级回显
#[tauri::command]
pub async fn validate_profile(config: ClientConfig) -> Result<(), String> {
    config.validate().map_err(|e| e.to_string())
}

/// 把用户选中的证书复制进配置目录，返回落库后的绝对路径
#[tauri::command]
pub async fn import_cert_file(
    state: State<'_, AppState>,
    source: String,
) -> Result<String, String> {
    let dest = crate::certs::store(&state.config_dir, std::path::Path::new(&source))?;
    tracing::info!(from = %source, to = %dest.display(), "证书已复制进配置目录");
    Ok(dest.display().to_string())
}

// ---- 校验与探测 ----

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeResult {
    pub name: String,
    pub addr: String,
    pub ok: bool,
    pub message: String,
}

/// 探测每个代理的本地后端：普通代理测连通，`socks` 测端口可用（它自己才是 listener）
#[tauri::command]
pub async fn probe_local_backends(config: ClientConfig) -> Result<Vec<ProbeResult>, String> {
    let mut tasks = Vec::with_capacity(config.proxies.len());
    for proxy in &config.proxies {
        let addr = format!("{}:{}", proxy.local_ip, proxy.local_port);
        let name = proxy.name.clone();
        let is_listener = proxy.proxy_type == "socks";
        tasks.push(tokio::spawn(async move {
            let (ok, message) = if is_listener {
                match tokio::time::timeout(
                    Duration::from_millis(800),
                    tokio::net::TcpListener::bind(&addr),
                )
                .await
                {
                    Ok(Ok(_)) => (true, "端口可用".to_string()),
                    Ok(Err(e)) => (false, format!("端口被占用：{e}")),
                    Err(_) => (false, "端口探测超时".to_string()),
                }
            } else {
                match tokio::time::timeout(
                    Duration::from_millis(800),
                    tokio::net::TcpStream::connect(&addr),
                )
                .await
                {
                    Ok(Ok(_)) => (true, "本地后端可达".to_string()),
                    Ok(Err(e)) => (false, format!("连接失败：{e}")),
                    Err(_) => (false, "连接超时".to_string()),
                }
            };
            ProbeResult { name, addr, ok, message }
        }));
    }

    let mut out = Vec::with_capacity(tasks.len());
    for task in tasks {
        out.push(task.await.map_err(|e| e.to_string())?);
    }
    Ok(out)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TestProxyResult {
    pub name: String,
    pub remote_port: Option<u16>,
    /// 承载层（tcp / udp）
    pub transport: String,
    pub ok: bool,
    pub error: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TestReport {
    pub ok: bool,
    pub elapsed_ms: u64,
    pub session_id: Option<u32>,
    pub proxies: Vec<TestProxyResult>,
    pub error: Option<String>,
}

/// 用独立会话做一次「建链 → 握手 → 注册」，收集远端端口后立即断开
#[tauri::command]
pub async fn test_connect(
    state: State<'_, AppState>,
    config: ClientConfig,
) -> Result<TestReport, String> {
    if state.controller.is_running() {
        return Err("请先断开当前会话再测试".into());
    }
    config.validate().map_err(|e| e.to_string())?;

    let report = linkerd_client::test_connection(config, TEST_CONNECT_TIMEOUT).await;
    let ok = report.ok();
    tracing::info!(
        ok,
        elapsed_ms = report.elapsed_ms,
        proxies = report.proxies.len(),
        "测试连接完成"
    );
    Ok(TestReport {
        ok,
        elapsed_ms: report.elapsed_ms,
        session_id: report.session_id,
        error: report.error,
        proxies: report
            .proxies
            .into_iter()
            .map(|p| TestProxyResult {
                name: p.name,
                ok: p.error.is_none(),
                remote_port: p.remote_port,
                transport: p.transport.as_str().to_string(),
                error: p.error,
            })
            .collect(),
    })
}

// ---- 会话 ----

#[tauri::command]
pub async fn connect(
    state: State<'_, AppState>,
    profile_id: Option<String>,
) -> Result<GuiStatus, String> {
    do_connect(&state, profile_id).await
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
    app: AppHandle,
    state: State<'_, AppState>,
    patch: SettingsPatch,
) -> Result<Settings, String> {
    do_update_settings(&app, &state, patch).await
}

#[tauri::command]
pub async fn reveal_config_dir(app: AppHandle) -> Result<(), String> {
    open_config_dir(&app);
    Ok(())
}

// ---- 自动更新 ----

/// 手动检查更新（设置页按钮）
#[tauri::command]
pub async fn check_update(app: AppHandle) -> Result<UpdateInfo, String> {
    crate::update::check(&app).await
}

/// 下载并安装；成功后进程会重启，前端无需收尾
#[tauri::command]
pub async fn install_update(app: AppHandle) -> Result<(), String> {
    crate::update::install(&app).await
}

// ---- 托盘与命令共用的实现 ----

pub async fn do_connect(state: &AppState, profile_id: Option<String>) -> Result<GuiStatus, String> {
    if state.controller.is_running() {
        return Err("会话已在运行".into());
    }

    let id = match profile_id {
        Some(id) => id,
        None => state
            .settings
            .read()
            .await
            .last_profile
            .clone()
            .ok_or_else(|| "尚未选择配置档".to_string())?,
    };
    let cfg = state.profiles.load(&id).map_err(|e| format!("配置档读取失败：{e}"))?;
    tracing::info!(profile = %id, proxies = cfg.proxies.len(), "加载配置档并启动会话");

    {
        let mut status = state.status.write().await;
        *status = GuiStatus::from_config(&cfg);
    }
    state.controller.start(cfg).await.map_err(|e| e.to_string())?;

    {
        let mut settings = state.settings.write().await;
        settings.last_profile = Some(id.clone());
        let snapshot = settings.clone();
        drop(settings);
        state.persist_settings(&snapshot);
    }
    state.profiles.mark_used(&id);

    Ok(state.status.read().await.clone())
}

pub async fn do_disconnect(state: &AppState) -> Result<GuiStatus, String> {
    state.status.write().await.stage = Stage::Stopping;
    state.controller.stop().await;
    {
        let mut status = state.status.write().await;
        for session in &mut status.sessions {
            session.stage = Stage::Idle;
            session.session_id = None;
            session.connected_at_ms = None;
            session.udp_port = None;
        }
        status.stage = Stage::Idle;
        status.attempt = None;
        status.retry_in_ms = None;
    }
    tracing::info!("会话已停止");
    Ok(state.status.read().await.clone())
}

/// 切换当前配置档：前端下拉框与托盘子菜单共用同一条路径
pub async fn do_select_profile(
    app: &AppHandle,
    state: &AppState,
    id: String,
) -> Result<Settings, String> {
    if state.profiles.path_of(&id).map(|p| !p.is_file()).unwrap_or(true) {
        return Err(format!("配置档不存在: {id}"));
    }
    let snapshot = {
        let mut settings = state.settings.write().await;
        settings.last_profile = Some(id.clone());
        settings.clone()
    };
    state.persist_settings(&snapshot);
    tracing::info!(profile = %id, "已切换配置档");
    crate::tray::sync_profiles(app).await;
    let _ = app.emit("profiles://current", id);
    Ok(snapshot)
}

pub async fn do_update_settings(
    app: &AppHandle,
    state: &AppState,
    mut patch: SettingsPatch,
) -> Result<Settings, String> {
    if let Some(enabled) = patch.autostart {
        let actual = apply_autostart(app, enabled).map_err(|e| format!("设置开机自启失败：{e}"))?;
        patch.autostart = Some(actual);
    }
    let snapshot = {
        let mut settings = state.settings.write().await;
        settings.apply(patch);
        state.set_close_to_tray(settings.close_to_tray);
        settings.clone()
    };
    state.persist_settings(&snapshot);
    Ok(snapshot)
}

/// 开启/关闭开机自启，返回插件报告的实际状态
pub fn apply_autostart(app: &AppHandle, enabled: bool) -> Result<bool, String> {
    use tauri_plugin_autostart::ManagerExt;

    let manager = app.autolaunch();
    let result = if enabled { manager.enable() } else { manager.disable() };
    result.map_err(|e| e.to_string())?;
    Ok(manager.is_enabled().unwrap_or(enabled))
}

/// 启动时以插件实际状态为准，修正 settings.json 里的快照
pub fn sync_autostart(app: &AppHandle, settings: &mut Settings) {
    use tauri_plugin_autostart::ManagerExt;

    if let Ok(actual) = app.autolaunch().is_enabled() {
        // 已开启时重写一次启动项：老版本注册时没带 `--autostart`，
        // 不刷新的话这次登录拉起不会自动连接
        if actual && let Err(e) = app.autolaunch().enable() {
            tracing::warn!("刷新开机自启项失败: {e}");
        }
        if settings.autostart != actual {
            tracing::info!(autostart = actual, "开机自启状态以系统为准");
            settings.autostart = actual;
        }
    }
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
