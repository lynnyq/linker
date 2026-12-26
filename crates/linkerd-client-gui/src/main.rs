//! linkerd-client-gui — Linker 桌面客户端（GUI + 托盘）入口
//!
//! 装配顺序：共享状态 → 日志订阅者 → 托盘 → 事件桥 → 窗口显示策略。
//! 窗口以 `visible: false` 创建，前端首帧就绪后调 `frontend_ready` 再显示。

mod commands;
mod events;
mod logging;
mod profiles;
mod settings;
mod state;
mod tray;

use std::time::Duration;

use tauri::Manager;

fn main() {
    tauri::Builder::default()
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
        ])
        .setup(|app| {
            let handle = app.handle().clone();

            let state = state::AppState::init(&handle)?;
            logging::init(state.logs.clone())?;
            state.logs.attach(handle.clone());
            app.manage(state);

            tray::build(&handle)?;
            events::spawn(handle.clone());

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
            if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                let app = window.app_handle();
                let state = app.state::<state::AppState>();
                if state.close_to_tray() {
                    api.prevent_close();
                    let _ = window.hide();
                    tracing::info!("窗口已收进托盘");
                }
            }
        })
        .run(tauri::generate_context!())
        .expect("failed to run Linker");
}
