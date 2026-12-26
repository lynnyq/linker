//! 应用共享状态：会话控制器、设置、派生 UI 状态、日志缓冲与托盘句柄

use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use linkerd_client::SessionController;
use linkerd_config::client::ClientConfig;
use serde::Serialize;
use tauri::Wry;
use tauri::menu::{CheckMenuItem, MenuItem};
use tokio::sync::RwLock;

use crate::logging::LogBuffer;
use crate::profiles::ProfileStore;
use crate::settings::Settings;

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
    pub close_to_tray: CheckMenuItem<Wry>,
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
            tray: Mutex::new(None),
        })
    }

    pub fn close_to_tray(&self) -> bool {
        self.close_to_tray.load(Ordering::Relaxed)
    }

    pub fn set_close_to_tray(&self, value: bool) {
        self.close_to_tray.store(value, Ordering::Relaxed);
    }

    /// 把当前设置落盘（失败只记日志，不打断界面）
    pub fn persist_settings(&self, settings: &Settings) {
        if let Err(e) = settings.save(&self.settings_path) {
            tracing::warn!("保存设置失败: {e}");
        }
    }
}
