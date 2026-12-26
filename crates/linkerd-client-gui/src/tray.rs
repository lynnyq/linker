//! 系统托盘：三态图标 + 菜单 + 关闭窗口拦截
//!
//! M1 菜单项：状态摘要、连接/断开、显示主窗口、关闭窗口时收进托盘（勾选）、
//! 打开配置目录、退出。切换配置（M2 profile）与开机自启（M3 插件）后续补齐。

use tauri::image::Image;
use tauri::menu::{CheckMenuItem, MenuBuilder, MenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::{AppHandle, Manager};

use crate::commands;
use crate::settings::SettingsPatch;
use crate::state::{AppState, ProxyStage, Stage, TrayHandles};

const TRAY_ID: &str = "linker";

fn icon(stage: Stage) -> Image<'static> {
    let bytes: &'static [u8] = match stage {
        Stage::Connected => include_bytes!("../icons/tray-ok.png"),
        Stage::Connecting | Stage::Reconnecting => include_bytes!("../icons/tray-warn.png"),
        Stage::Idle | Stage::Stopping => include_bytes!("../icons/tray-idle.png"),
    };
    Image::from_bytes(bytes).expect("内嵌托盘图标应可解码")
}

pub fn build(app: &AppHandle) -> tauri::Result<()> {
    let status_item = MenuItem::with_id(app, "status", "未连接", false, None::<&str>)?;
    let toggle = MenuItem::with_id(app, "toggle", "连接", true, None::<&str>)?;
    let show = MenuItem::with_id(app, "show", "显示主窗口", true, Some("CmdOrCtrl+O"))?;
    let close_to_tray = CheckMenuItem::with_id(
        app,
        "close_to_tray",
        "关闭窗口时收进托盘",
        true,
        true,
        None::<&str>,
    )?;
    let open_dir = MenuItem::with_id(app, "open_dir", "打开配置目录…", true, None::<&str>)?;
    let quit = MenuItem::with_id(app, "quit", "退出 Linker", true, Some("CmdOrCtrl+Q"))?;

    let menu = MenuBuilder::new(app)
        .item(&status_item)
        .separator()
        .item(&toggle)
        .item(&show)
        .separator()
        .item(&close_to_tray)
        .item(&open_dir)
        .separator()
        .item(&quit)
        .build()?;

    TrayIconBuilder::with_id(TRAY_ID)
        .icon(icon(Stage::Idle))
        .tooltip("Linker")
        .menu(&menu)
        .show_menu_on_left_click(true)
        .on_menu_event(|app, event| on_menu(app, event.id().as_ref()))
        .build(app)?;

    let state = app.state::<AppState>();
    *state.tray.lock().expect("tray handles mutex") =
        Some(TrayHandles { status: status_item, toggle, close_to_tray });
    Ok(())
}

/// 状态/文案随会话变化刷新（每次状态事件后调用）
pub async fn sync(app: &AppHandle) {
    let state = app.state::<AppState>();
    let (stage, summary, toggle_text) = {
        let status = state.status.read().await;
        let registered =
            status.proxies.iter().filter(|p| p.stage == ProxyStage::Registered).count();
        let summary = match status.stage {
            Stage::Idle => "未连接".to_string(),
            Stage::Connecting => "连接中…".to_string(),
            Stage::Connected => format!("已连接 · {registered} 个代理"),
            Stage::Reconnecting => format!("重连中（第 {} 次）", status.attempt.unwrap_or(1)),
            Stage::Stopping => "正在断开…".to_string(),
        };
        let toggle =
            if matches!(status.stage, Stage::Idle | Stage::Stopping) { "连接" } else { "断开" };
        (status.stage, summary, toggle.to_string())
    };

    if let Some(tray) = app.tray_by_id(TRAY_ID) {
        let _ = tray.set_icon(Some(icon(stage)));
    }

    let close_to_tray = state.close_to_tray();
    if let Some(handles) = state.tray.lock().expect("tray handles mutex").as_ref() {
        let _ = handles.status.set_text(&summary);
        let _ = handles.toggle.set_text(&toggle_text);
        let _ = handles.close_to_tray.set_checked(close_to_tray);
    }
}

pub fn show_main_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

fn on_menu(app: &AppHandle, id: &str) {
    match id {
        "toggle" => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                let state = app.state::<AppState>();
                let result = if state.controller.is_running() {
                    commands::do_disconnect(&state).await.map(|_| ())
                } else {
                    commands::do_connect(&state, None).await.map(|_| ())
                };
                if let Err(e) = result {
                    tracing::warn!("托盘操作失败: {e}");
                }
            });
        }
        "show" => show_main_window(app),
        "close_to_tray" => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                let state = app.state::<AppState>();
                let next = !state.close_to_tray();
                let patch = SettingsPatch { close_to_tray: Some(next), ..Default::default() };
                if let Err(e) = commands::do_update_settings(&state, patch).await {
                    tracing::warn!("切换关闭行为失败: {e}");
                }
                sync(&app).await;
            });
        }
        "open_dir" => commands::open_config_dir(app),
        "quit" => app.exit(0),
        _ => {}
    }
}
