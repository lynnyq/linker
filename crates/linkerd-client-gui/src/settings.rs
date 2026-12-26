//! settings.json 读写
//!
//! 只存 GUI 立即用到的字段（主题、关闭行为、通知、开机自启、窗口几何、上次配置档 id）；
//! 配置档索引由 profiles.rs 独立维护。

use std::path::Path;

use serde::{Deserialize, Serialize};

/// 主窗口几何（物理像素，跨重启恢复用）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowBounds {
    pub width: u32,
    pub height: u32,
    pub x: i32,
    pub y: i32,
}

/// 应用设置：默认「跟随系统主题 + 关闭窗口收进托盘 + 弹通知」
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Settings {
    /// system | dark | light
    pub theme: String,
    pub close_to_tray: bool,
    pub notifications: bool,
    pub autostart: bool,
    /// 上次使用的配置档 id（`profiles.json` 里的条目）
    pub last_profile: Option<String>,
    /// 上次退出时的窗口尺寸与位置
    pub window: Option<WindowBounds>,
    /// 上次静默检查更新的时间（unix 秒），用于「每天最多一次」
    pub last_update_check: Option<u64>,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            theme: "system".into(),
            close_to_tray: true,
            notifications: true,
            autostart: false,
            last_profile: None,
            window: None,
            last_update_check: None,
        }
    }
}

/// 前端只提交要改的字段，其余保持不动
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SettingsPatch {
    pub theme: Option<String>,
    pub close_to_tray: Option<bool>,
    pub notifications: Option<bool>,
    pub autostart: Option<bool>,
    pub last_profile: Option<String>,
}

impl Settings {
    /// 读取；文件缺失或损坏都回退默认值（损坏时备份为 .bak，便于排查）
    pub fn load(path: &Path) -> Self {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(_) => return Settings::default(),
        };
        match serde_json::from_str::<Settings>(&text) {
            Ok(settings) => settings,
            Err(e) => {
                tracing::warn!("settings.json 解析失败，已回退默认值: {e}");
                let _ = std::fs::rename(path, path.with_extension("json.bak"));
                Settings::default()
            }
        }
    }

    /// 原子写入：临时文件 + rename
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        let text = serde_json::to_vec_pretty(self)?;
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, text)?;
        std::fs::rename(&tmp, path)
    }

    pub fn apply(&mut self, patch: SettingsPatch) {
        if let Some(theme) = patch.theme {
            self.theme = theme;
        }
        if let Some(close_to_tray) = patch.close_to_tray {
            self.close_to_tray = close_to_tray;
        }
        if let Some(notifications) = patch.notifications {
            self.notifications = notifications;
        }
        if let Some(autostart) = patch.autostart {
            self.autostart = autostart;
        }
        if let Some(id) = patch.last_profile {
            self.last_profile = Some(id);
        }
    }
}
