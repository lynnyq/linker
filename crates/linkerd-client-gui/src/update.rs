//! 自动更新：检查 → 下载安装 → 重启
//!
//! 端点与公钥来自 `tauri.conf.json` 的 `plugins.updater`；私钥只在 CI secrets 里，
//! 本地构建不参与签名。启动后静默检查每天最多一次（记录在 settings.lastUpdateCheck）。

use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager};
use tauri_plugin_updater::UpdaterExt;

use crate::state::AppState;

/// 静默检查的最小间隔：一天
const CHECK_INTERVAL_SECS: u64 = 24 * 60 * 60;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateInfo {
    pub current: String,
    pub available: bool,
    pub version: Option<String>,
    pub notes: Option<String>,
    pub date: Option<String>,
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// 查询远端是否有新版本（不下载）
pub async fn check(app: &AppHandle) -> Result<UpdateInfo, String> {
    let current = app.package_info().version.to_string();
    let update = app
        .updater()
        .map_err(|e| format!("更新器未配置：{e}"))?
        .check()
        .await
        .map_err(|e| format!("检查更新失败：{e}"))?;

    Ok(match update {
        Some(update) => UpdateInfo {
            current,
            available: true,
            version: Some(update.version.clone()),
            notes: update.body.clone(),
            date: update.date.map(|d| d.to_string()),
        },
        None => UpdateInfo { current, available: false, version: None, notes: None, date: None },
    })
}

/// 下载并安装新版本，成功后重启进程
pub async fn install(app: &AppHandle) -> Result<(), String> {
    let updater = app.updater().map_err(|e| format!("更新器未配置：{e}"))?;
    let Some(update) = updater.check().await.map_err(|e| format!("检查更新失败：{e}"))?
    else {
        return Err("当前已是最新版本".into());
    };

    tracing::info!(version = %update.version, "开始下载更新");
    let handle = app.clone();
    let mut downloaded: u64 = 0;
    update
        .download_and_install(
            move |chunk, total| {
                downloaded += chunk as u64;
                let _ = handle.emit(
                    "update://progress",
                    serde_json::json!({ "downloaded": downloaded, "total": total }),
                );
            },
            || {},
        )
        .await
        .map_err(|e| format!("安装更新失败：{e}"))?;

    tracing::info!("更新已安装，准备重启");
    app.restart()
}

/// 启动后静默检查：每天最多一次，发现有新版本时通知前端
pub fn spawn_startup_check(app: AppHandle) {
    tauri::async_runtime::spawn(async move {
        let state = app.state::<AppState>();
        let now = now_secs();
        let last = state.settings.read().await.last_update_check.unwrap_or(0);
        if now.saturating_sub(last) < CHECK_INTERVAL_SECS {
            return;
        }

        {
            let mut settings = state.settings.write().await;
            settings.last_update_check = Some(now);
        }
        state.persist_settings_now();

        match check(&app).await {
            Ok(info) if info.available => {
                tracing::info!(version = ?info.version, "发现新版本");
                let _ = app.emit("update://available", info);
            }
            Ok(_) => tracing::info!("已是最新版本"),
            // 本地开发或内网环境常见，不打扰用户
            Err(e) => tracing::debug!("静默检查更新失败: {e}"),
        }
    });
}
