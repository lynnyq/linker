//! 系统托盘：三态图标 + 菜单 + 关闭窗口拦截
//!
//! 菜单项：状态摘要、连接/断开、显示主窗口、切换配置子菜单、关闭窗口时收进托盘（勾选）、
//! 开机自启（勾选）、打开配置目录、退出。子菜单随配置档增删与切换动态重建。

use tauri::image::Image;
use tauri::menu::{CheckMenuItem, MenuBuilder, MenuItem, SubmenuBuilder};
use tauri::tray::TrayIconBuilder;
use tauri::{AppHandle, Emitter, Manager, Wry};

use crate::commands;
use crate::settings::SettingsPatch;
use crate::state::{AppState, ProxyStage, Stage, TrayHandles};

const TRAY_ID: &str = "linker";

/// 托盘里「切换配置」子菜单项的 id 前缀
const PROFILE_PREFIX: &str = "profile:";
/// 没有配置档时的占位项 id（不可点，仅用于让子菜单不空）
const NO_PROFILE_ID: &str = "profile:none";

/// macOS 菜单栏图标按 22pt 显示，44px 的 2 倍图才能在高分屏上保持清晰且不被放大；
/// Windows/Linux 的托盘图标以 32px 为常见系统尺寸，避免被大幅缩放后发虚。
#[cfg(target_os = "macos")]
mod assets {
    pub const OK: &[u8] = include_bytes!("../icons/tray-ok.png");
    pub const WARN: &[u8] = include_bytes!("../icons/tray-warn.png");
    pub const IDLE: &[u8] = include_bytes!("../icons/tray-idle.png");
}

#[cfg(not(target_os = "macos"))]
mod assets {
    pub const OK: &[u8] = include_bytes!("../icons/tray-ok-32.png");
    pub const WARN: &[u8] = include_bytes!("../icons/tray-warn-32.png");
    pub const IDLE: &[u8] = include_bytes!("../icons/tray-idle-32.png");
}

fn icon(stage: Stage) -> Image<'static> {
    let bytes: &'static [u8] = match stage {
        Stage::Connected => assets::OK,
        Stage::Connecting | Stage::Reconnecting => assets::WARN,
        Stage::Idle | Stage::Stopping => assets::IDLE,
    };
    Image::from_bytes(bytes).expect("内嵌托盘图标应可解码")
}

pub fn build(app: &AppHandle) -> tauri::Result<()> {
    let status_item = MenuItem::with_id(app, "status", "未连接", false, None::<&str>)?;
    let toggle = MenuItem::with_id(app, "toggle", "连接", true, None::<&str>)?;
    let show = MenuItem::with_id(app, "show", "显示主窗口", true, Some("CmdOrCtrl+O"))?;

    let state = app.state::<AppState>();
    let metas = state.profiles.list();
    let current = state.settings.try_read().ok().and_then(|s| s.last_profile.clone());
    let mut profile_items = Vec::with_capacity(metas.len().max(1));
    let mut profile_ids = Vec::with_capacity(metas.len().max(1));
    if metas.is_empty() {
        let item =
            CheckMenuItem::with_id(app, NO_PROFILE_ID, "还没有配置档", false, false, None::<&str>)?;
        profile_items.push(item);
        profile_ids.push("none".to_string());
    } else {
        for meta in &metas {
            let checked = current.as_deref() == Some(meta.id.as_str());
            let item = CheckMenuItem::with_id(
                app,
                format!("{PROFILE_PREFIX}{}", meta.id),
                &meta.name,
                true,
                checked,
                None::<&str>,
            )?;
            profile_items.push(item);
            profile_ids.push(meta.id.clone());
        }
    }
    let items: Vec<&dyn tauri::menu::IsMenuItem<Wry>> =
        profile_items.iter().map(|i| i as &dyn tauri::menu::IsMenuItem<Wry>).collect();
    let profiles = SubmenuBuilder::new(app, "切换配置").items(&items).build()?;

    let close_to_tray = CheckMenuItem::with_id(
        app,
        "close_to_tray",
        "关闭窗口时收进托盘",
        true,
        state.close_to_tray(),
        None::<&str>,
    )?;

    let autostart_on = state.settings.try_read().map(|s| s.autostart).unwrap_or(false);
    let autostart =
        CheckMenuItem::with_id(app, "autostart", "开机自启", true, autostart_on, None::<&str>)?;
    let open_dir = MenuItem::with_id(app, "open_dir", "打开配置目录…", true, None::<&str>)?;
    let quit = MenuItem::with_id(app, "quit", "退出 Linker", true, Some("CmdOrCtrl+Q"))?;

    let menu = MenuBuilder::new(app)
        .item(&status_item)
        .separator()
        .item(&toggle)
        .item(&show)
        .item(&profiles)
        .separator()
        .item(&close_to_tray)
        .item(&autostart)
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

    *state.tray.lock().expect("tray handles mutex") = Some(TrayHandles {
        status: status_item,
        toggle,
        profiles,
        profile_items,
        profile_ids,
        close_to_tray,
        autostart,
    });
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
    let autostart_on = state.settings.try_read().map(|s| s.autostart).unwrap_or(false);
    if let Some(handles) = state.tray.lock().expect("tray handles mutex").as_ref() {
        let _ = handles.status.set_text(&summary);
        let _ = handles.toggle.set_text(&toggle_text);
        let _ = handles.close_to_tray.set_checked(close_to_tray);
        let _ = handles.autostart.set_checked(autostart_on);
    }
    sync_profiles(app).await;
}

/// 重建「切换配置」子菜单内容并同步勾选（配置档增删/改名/切换后调用）
pub async fn sync_profiles(app: &AppHandle) {
    let state = app.state::<AppState>();
    let metas = state.profiles.list();
    let current = state.settings.read().await.last_profile.clone();

    let mut guard = state.tray.lock().expect("tray handles mutex");
    let Some(handles) = guard.as_mut() else { return };

    let ids: Vec<String> = if metas.is_empty() {
        vec!["none".to_string()]
    } else {
        metas.iter().map(|m| m.id.clone()).collect()
    };

    let needs_rebuild =
        ids != handles.profile_ids || profile_names_changed(&handles.profile_items, &metas, &ids);

    if needs_rebuild {
        for item in handles.profile_items.drain(..) {
            let _ = handles.profiles.remove(&item);
        }
        for (index, id) in ids.iter().enumerate() {
            let item = if id == "none" {
                match CheckMenuItem::with_id(
                    app,
                    NO_PROFILE_ID,
                    "还没有配置档",
                    false,
                    false,
                    None::<&str>,
                ) {
                    Ok(item) => item,
                    Err(e) => {
                        tracing::warn!("重建托盘配置子菜单失败: {e}");
                        continue;
                    }
                }
            } else {
                let name = &metas[index].name;
                let checked = current.as_deref() == Some(id.as_str());
                match CheckMenuItem::with_id(
                    app,
                    format!("{PROFILE_PREFIX}{id}"),
                    name,
                    true,
                    checked,
                    None::<&str>,
                ) {
                    Ok(item) => item,
                    Err(e) => {
                        tracing::warn!("重建托盘配置子菜单失败: {e}");
                        continue;
                    }
                }
            };
            let _ = handles.profiles.append(&item);
            handles.profile_items.push(item);
        }
        handles.profile_ids = ids;
    }

    for (item, id) in handles.profile_items.iter().zip(handles.profile_ids.iter()) {
        // 占位项 id 为 "none"，真实 id 不会等于它，因此这里只会取消勾选
        let _ = item.set_checked(current.as_deref() == Some(id.as_str()));
    }
}

/// 配置名改了但 id 没变时也要重写菜单文案
fn profile_names_changed(
    items: &[CheckMenuItem<Wry>],
    metas: &[crate::profiles::ProfileMeta],
    ids: &[String],
) -> bool {
    if ids.len() != items.len() || ids.first().map(String::as_str) == Some("none") {
        return false;
    }
    items
        .iter()
        .zip(metas.iter())
        .any(|(item, meta)| item.text().map(|text| text != meta.name).unwrap_or(true))
}

pub fn show_main_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

fn on_menu(app: &AppHandle, id: &str) {
    // 「切换配置」子菜单项：切换当前配置档并通知前端
    if let Some(profile_id) = id.strip_prefix(PROFILE_PREFIX) {
        if profile_id == "none" {
            return;
        }
        let app = app.clone();
        let profile_id = profile_id.to_string();
        tauri::async_runtime::spawn(async move {
            let state = app.state::<AppState>();
            if let Err(e) = commands::do_select_profile(&app, &state, profile_id).await {
                tracing::warn!("托盘切换配置失败: {e}");
                let _ = app.emit("app://toast", e);
            }
        });
        return;
    }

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
                if let Err(e) = commands::do_update_settings(&app, &state, patch).await {
                    tracing::warn!("切换关闭行为失败: {e}");
                }
                sync(&app).await;
            });
        }
        "autostart" => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                let state = app.state::<AppState>();
                let next = !state.settings.read().await.autostart;
                let patch = SettingsPatch { autostart: Some(next), ..Default::default() };
                if let Err(e) = commands::do_update_settings(&app, &state, patch).await {
                    tracing::warn!("切换开机自启失败: {e}");
                }
                sync(&app).await;
            });
        }
        "open_dir" => commands::open_config_dir(app),
        "quit" => {
            let app = app.clone();
            // 退出前先停掉会话：UDP 传输要靠 FIN 让服务端立刻回收，否则对端
            // 只能等空闲超时，在线客户端计数会残留一段时间
            tauri::async_runtime::spawn(async move {
                let state = app.state::<AppState>();
                if state.controller.is_running() {
                    let _ = commands::do_disconnect(&state).await;
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                }
                app.exit(0);
            });
        }
        _ => {}
    }
}
