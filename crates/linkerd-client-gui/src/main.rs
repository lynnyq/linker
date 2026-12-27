//! linkerd-client-gui — Linker 桌面客户端（GUI + 托盘）入口
//!
//! 装配顺序：单实例/自启/通知插件 → 共享状态 → 日志订阅者 → 托盘 → 事件桥
//! → 流量采样 → 窗口显示策略。窗口以 `visible: false` 创建，前端首帧就绪后再显示。

mod certs;
mod commands;
mod events;
mod logging;
mod profiles;
mod settings;
mod state;
mod traffic;
mod tray;
mod update;

use std::time::Duration;

use tauri::{Manager, RunEvent, WindowEvent};

use crate::settings::WindowBounds;

/// 退出流程是否已经启动（避免 ExitRequested 被反复拦截）
static QUITTING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn main() {
    tauri::Builder::default()
        // 单实例必须最先注册：第二个实例启动时唤出已有窗口
        .plugin(tauri_plugin_single_instance::init(|app, _argv, _cwd| {
            tray::show_main_window(app);
        }))
        .plugin(tauri_plugin_autostart::init(
            tauri_plugin_autostart::MacosLauncher::LaunchAgent,
            None,
        ))
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_updater::Builder::new().build())
        .invoke_handler(tauri::generate_handler![
            commands::get_bootstrap,
            commands::frontend_ready,
            commands::list_profiles,
            commands::get_profile,
            commands::save_profile,
            commands::delete_profile,
            commands::select_profile,
            commands::import_profile,
            commands::export_profile,
            commands::validate_profile,
            commands::probe_local_backends,
            commands::test_connect,
            commands::connect,
            commands::disconnect,
            commands::get_status,
            commands::get_logs,
            commands::clear_logs,
            commands::update_settings,
            commands::reveal_config_dir,
            commands::import_cert_file,
            commands::check_update,
            commands::install_update,
        ])
        .setup(|app| {
            let handle = app.handle().clone();

            let state = state::AppState::init(&handle)?;
            logging::init(state.logs.clone())?;
            state.logs.attach(handle.clone());

            // 开机自启以系统实际状态为准，修正 settings.json 里的快照
            state.with_settings_mut(|s| commands::sync_autostart(&handle, s));
            state.persist_settings_now();

            // 恢复上次窗口几何
            if let Some(bounds) = state.initial_window()
                && let Some(window) = app.get_webview_window("main")
            {
                let _ = window.set_size(tauri::PhysicalSize::new(bounds.width, bounds.height));
                let _ = window.set_position(tauri::PhysicalPosition::new(bounds.x, bounds.y));
            }

            app.manage(state);
            tray::build(&handle)?;
            events::spawn(handle.clone());
            traffic::spawn(handle.clone());
            update::spawn_startup_check(handle.clone());

            // 兜底：前端脚本异常时也要让窗口出现，避免"启动了但看不到"
            let fallback = handle.clone();
            tauri::async_runtime::spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                if let Some(window) = fallback.get_webview_window("main") {
                    if !window.is_visible().unwrap_or(false) {
                        let _ = window.show();
                    }
                }
            });

            tracing::info!("Linker GUI 启动完成");
            Ok(())
        })
        .on_window_event(|window, event| {
            let app = window.app_handle();
            let state = app.state::<state::AppState>();
            match event {
                WindowEvent::CloseRequested { api, .. } => {
                    if state.close_to_tray() {
                        api.prevent_close();
                        let _ = window.hide();
                        tracing::info!("窗口已收进托盘");
                    }
                    state.persist_window();
                }
                WindowEvent::Resized(_) | WindowEvent::Moved(_) => {
                    if let (Ok(size), Ok(pos)) = (window.outer_size(), window.outer_position())
                        && size.width >= 400
                        && size.height >= 300
                    {
                        state.remember_window(WindowBounds {
                            width: size.width,
                            height: size.height,
                            x: pos.x,
                            y: pos.y,
                        });
                    }
                }
                _ => {}
            }
        })
        .build(tauri::generate_context!())
        .expect("failed to build Linker")
        .run(|app, event| match event {
            // Cmd+Q / 菜单退出等路径也要先停会话：UDP 传输要靠 FIN 才能让
            // 服务端立刻下线，否则在线客户端计数会残留
            RunEvent::ExitRequested { api, .. } => {
                let state = app.state::<state::AppState>();
                if state.controller.is_running()
                    && !QUITTING.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    api.prevent_exit();
                    let app = app.clone();
                    tauri::async_runtime::spawn(async move {
                        let state = app.state::<state::AppState>();
                        let _ = commands::do_disconnect(&state).await;
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        app.exit(0);
                    });
                }
            }
            RunEvent::Exit => {
                app.state::<state::AppState>().persist_window();
                tracing::info!("Linker 已退出");
            }
            _ => {}
        });
}
