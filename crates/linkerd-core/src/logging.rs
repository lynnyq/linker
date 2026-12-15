use tracing_subscriber::{EnvFilter, fmt, prelude::*};

/// 初始化日志系统
///
/// 从 `RUST_LOG` 环境变量读取日志级别，默认 `info`。
/// 格式可通过 `RUST_LOG_FORMAT=json` 切换为 JSON 格式。
pub fn init_logging() {
    let format = std::env::var("RUST_LOG_FORMAT").unwrap_or_default();
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,linker=debug"));

    if format == "json" {
        tracing_subscriber::registry().with(filter).with(fmt::layer().json()).init();
    } else {
        tracing_subscriber::registry().with(filter).with(fmt::layer().with_target(false)).init();
    }
}
