//! settings.json 读写
//!
//! M1 只有 GUI 立即用到的字段（主题、关闭行为、上次配置路径）；
//! profile 索引在 M2 由 profiles.rs 接管。

use std::path::Path;

use serde::{Deserialize, Serialize};

/// 应用设置：默认「跟随系统主题 + 关闭窗口收进托盘」
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Settings {
    /// system | dark | light
    pub theme: String,
    pub close_to_tray: bool,
    pub notifications: bool,
    /// 上次成功连接的配置文件路径（M1 的「当前配置」）
    pub last_config_path: Option<String>,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            theme: "system".into(),
            close_to_tray: true,
            notifications: true,
            last_config_path: None,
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
    pub last_config_path: Option<String>,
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
        if let Some(path) = patch.last_config_path {
            self.last_config_path = Some(path);
        }
    }
}
