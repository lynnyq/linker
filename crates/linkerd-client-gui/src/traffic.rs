//! 流量采样：每秒把 `DashboardState` 的增量推给前端
//!
//! 只推送速率与累计值，前端保留 120 个点画趋势图；会话结束推一次全 0，避免曲线残留。

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager};

use crate::state::AppState;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyRate {
    pub name: String,
    pub in_rate: u64,
    pub out_rate: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrafficSample {
    pub ts_ms: u64,
    pub in_rate: u64,
    pub out_rate: u64,
    pub total_in: u64,
    pub total_out: u64,
    pub proxies: Vec<ProxyRate>,
}

/// 启动 1s 采样循环
pub fn spawn(app: AppHandle) {
    tauri::async_runtime::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut last_total: Option<(u64, u64)> = None;
        let mut last_proxies: HashMap<String, (u64, u64)> = HashMap::new();
        let mut was_running = false;

        loop {
            ticker.tick().await;
            let state = app.state::<AppState>();
            let running = state.controller.is_running();

            if !running {
                // 会话结束：推一次 0，让曲线归零并清掉分代理基线
                if was_running {
                    let zero = TrafficSample {
                        ts_ms: now_ms(),
                        in_rate: 0,
                        out_rate: 0,
                        total_in: 0,
                        total_out: 0,
                        proxies: Vec::new(),
                    };
                    let _ = app.emit("traffic://sample", zero);
                }
                was_running = false;
                last_total = None;
                last_proxies.clear();
                continue;
            }
            was_running = true;

            let stats = state.controller.stats();
            let total_in = stats.total_bytes_in.load(Ordering::Relaxed);
            let total_out = stats.total_bytes_out.load(Ordering::Relaxed);
            let (in_rate, out_rate) = match last_total {
                Some((pi, po)) => (total_in.saturating_sub(pi), total_out.saturating_sub(po)),
                None => (0, 0),
            };
            last_total = Some((total_in, total_out));

            let mut proxies = Vec::new();
            for info in stats.snapshot_proxies().await {
                let prev = last_proxies
                    .get(&info.proxy_name)
                    .copied()
                    .unwrap_or((info.bytes_in, info.bytes_out));
                proxies.push(ProxyRate {
                    name: info.proxy_name.clone(),
                    in_rate: info.bytes_in.saturating_sub(prev.0),
                    out_rate: info.bytes_out.saturating_sub(prev.1),
                });
                last_proxies.insert(info.proxy_name, (info.bytes_in, info.bytes_out));
            }
            proxies.sort_by(|a, b| a.name.cmp(&b.name));

            let _ = app.emit(
                "traffic://sample",
                TrafficSample { ts_ms: now_ms(), in_rate, out_rate, total_in, total_out, proxies },
            );
        }
    });
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
