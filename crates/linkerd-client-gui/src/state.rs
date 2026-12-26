//! 应用共享状态：会话控制器、设置、派生 UI 状态、日志缓冲与托盘句柄

use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use linkerd_client::SessionController;
use linkerd_config::client::ClientConfig;
use serde::Serialize;
use tauri::Wry;
use tauri::menu::{CheckMenuItem, MenuItem, Submenu};
use tokio::sync::RwLock;

use crate::logging::LogBuffer;
use crate::profiles::ProfileStore;
use crate::settings::{Settings, WindowBounds};

/// 连接阶段（前端只渲染，不推断）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Stage {
    Idle,
    Connecting,
    Connected,
    Reconnecting,
    Stopping,
}

/// 单个代理的注册状态
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyStage {
    Registering,
    Registered,
    Failed,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyStatus {
    pub name: String,
    #[serde(rename = "type")]
    pub proxy_type: String,
    pub local_addr: String,
    pub remote_port: Option<u16>,
    pub stage: ProxyStage,
    pub error: Option<String>,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GuiStatus {
    pub stage: Stage,
    pub session_id: Option<u32>,
    pub transport: Option<String>,
    pub connected_at_ms: Option<u64>,
    pub attempt: Option<u32>,
    pub retry_in_ms: Option<u64>,
    pub last_error: Option<String>,
    pub proxies: Vec<ProxyStatus>,
    pub total_in: u64,
    pub total_out: u64,
}

impl Default for GuiStatus {
    fn default() -> Self {
        GuiStatus {
            stage: Stage::Idle,
            session_id: None,
            transport: None,
            connected_at_ms: None,
            attempt: None,
            retry_in_ms: None,
            last_error: None,
            proxies: Vec::new(),
            total_in: 0,
            total_out: 0,
        }
    }
}

impl GuiStatus {
    /// 连接开始时按配置播种代理列表，后续注册结果由事件覆盖
    pub fn from_config(cfg: &ClientConfig) -> Self {
        GuiStatus {
            stage: Stage::Connecting,
            transport: Some(cfg.common.transport.as_str().to_string()),
            last_error: None,
            proxies: cfg
                .proxies
                .iter()
                .map(|p| ProxyStatus {
                    name: p.name.clone(),
                    proxy_type: p.proxy_type.clone(),
                    local_addr: format!("{}:{}", p.local_ip, p.local_port),
                    remote_port: p.remote_port,
                    stage: ProxyStage::Registering,
                    error: None,
                    bytes_in: 0,
                    bytes_out: 0,
                })
                .collect(),
            ..GuiStatus::default()
        }
    }
}

/// 托盘菜单句柄：状态变化时就地改文案与勾选
pub struct TrayHandles {
    pub status: MenuItem<Wry>,
    pub toggle: MenuItem<Wry>,
    /// 「切换配置」子菜单：配置档增删/改名时整体重建
    pub profiles: Submenu<Wry>,
    pub profile_items: Vec<CheckMenuItem<Wry>>,
    /// 与 `profile_items` 一一对应的配置档 id（占位项为 `none`）
    pub profile_ids: Vec<String>,
    pub close_to_tray: CheckMenuItem<Wry>,
    pub autostart: CheckMenuItem<Wry>,
}

pub struct AppState {
    pub controller: SessionController,
    pub settings: RwLock<Settings>,
    pub status: RwLock<GuiStatus>,
    pub logs: LogBuffer,
    pub profiles: ProfileStore,
    pub config_dir: PathBuf,
    pub settings_path: PathBuf,
    /// 关闭窗口行为的同步快照（窗口事件回调里不能 await）
    close_to_tray: AtomicBool,
    /// 窗口几何的同步快照（Resized/Moved 回调里不能 await）
    window_bounds: Mutex<Option<WindowBounds>>,
    pub tray: Mutex<Option<TrayHandles>>,
}

impl AppState {
    pub fn init(app: &tauri::AppHandle) -> Result<Self, Box<dyn std::error::Error>> {
        use tauri::Manager;

        // 用 Tauri 解析出的平台标准目录（macOS: ~/Library/Application Support/com.linker.client）
        let config_dir = app.path().app_config_dir()?;
        let log_dir = app.path().app_log_dir()?;
        std::fs::create_dir_all(&config_dir)?;
        std::fs::create_dir_all(&log_dir)?;

        let settings_path = config_dir.join("settings.json");
        let settings = Settings::load(&settings_path);
        let close_to_tray = AtomicBool::new(settings.close_to_tray);
        let window_bounds = Mutex::new(settings.window);
        let logs = LogBuffer::new(log_dir.join("app.log"));

        Ok(AppState {
            controller: SessionController::new(),
            settings: RwLock::new(settings),
            status: RwLock::new(GuiStatus::default()),
            logs,
            profiles: ProfileStore::new(&config_dir),
            config_dir,
            settings_path,
            close_to_tray,
            window_bounds,
            tray: Mutex::new(None),
        })
    }

    pub fn close_to_tray(&self) -> bool {
        self.close_to_tray.load(Ordering::Relaxed)
    }

    pub fn set_close_to_tray(&self, value: bool) {
        self.close_to_tray.store(value, Ordering::Relaxed);
    }

    /// 启动时用于恢复窗口几何
    pub fn initial_window(&self) -> Option<WindowBounds> {
        *self.window_bounds.lock().expect("window bounds mutex")
    }

    /// 窗口事件回调里只更新内存，退出/关闭时再落盘
    pub fn remember_window(&self, bounds: WindowBounds) {
        *self.window_bounds.lock().expect("window bounds mutex") = Some(bounds);
    }

    /// 把窗口几何合并进 settings 并落盘（同步上下文安全）
    pub fn persist_window(&self) {
        let Some(bounds) = self.initial_window() else { return };
        let Ok(mut settings) = self.settings.try_write() else { return };
        if settings.window == Some(bounds) {
            return;
        }
        settings.window = Some(bounds);
        let snapshot = settings.clone();
        drop(settings);
        self.persist_settings(&snapshot);
    }

    /// 同步上下文里改设置（setup / 窗口事件回调），锁被占用时返回 None
    pub fn with_settings_mut<R>(&self, f: impl FnOnce(&mut Settings) -> R) -> Option<R> {
        let mut guard = self.settings.try_write().ok()?;
        Some(f(&mut guard))
    }

    /// 把当前设置落盘（同步上下文用）
    pub fn persist_settings_now(&self) {
        let Ok(guard) = self.settings.try_read() else { return };
        let snapshot = guard.clone();
        drop(guard);
        self.persist_settings(&snapshot);
    }

    /// 把当前设置落盘（失败只记日志，不打断界面）
    pub fn persist_settings(&self, settings: &Settings) {
        if let Err(e) = settings.save(&self.settings_path) {
            tracing::warn!("保存设置失败: {e}");
        }
    }
}
