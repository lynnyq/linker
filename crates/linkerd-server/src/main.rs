//! linkerd-server — 服务端主程序
//!
//! frps 替代品，监听端口接受 client 连接，管理代理注册和转发。
//!
//! Dashboard + Metrics 可选（通过 feature 控制）。

use clap::Parser;
use tracing::info;

/// linkerd-server CLI
#[derive(Debug, Parser)]
#[command(
    name = "linkerd-server",
    version,
    about = "Linker server (frps replacement)",
    long_about = None
)]
struct Cli {
    /// 配置文件路径
    #[arg(short, long, default_value = "server.toml")]
    config: String,

    /// 打印示例 server.toml 并退出
    #[arg(long)]
    gen_config: bool,

    /// 只加载+验证配置，不启动服务
    #[arg(long)]
    dry_run: bool,
}

fn example_config() -> &'static str {
    r#"# ============================================================
# Linker Server 示例配置 (server.toml)
# ============================================================

[common]
# 监听地址 (0.0.0.0 表示所有网卡)
bind_addr = "0.0.0.0"
# 控制端口 (client 连这个)
bind_port = 7000
# 鉴权 token，client 必须提供相同 token 才能握手
token = "your-secret-token-here"
# 开启 TLS 则强制 client 用 TLS 连接
# tls_only = false
# cert_file = "cert.pem"
# key_file = "key.pem"

[dashboard]
# Web Dashboard (默认开启，enabled = false 可关闭)
enabled = true
addr = "0.0.0.0"
port = 7002
# user/password 可选 Basic Auth
# user = "admin"
# password = "admin123"

[metrics]
# Prometheus metrics (默认开启)
enabled = true
addr = "0.0.0.0"
port = 7003
"#
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    linkerd_core::init_logging();

    let cli = Cli::parse();

    if cli.gen_config {
        println!("{}", example_config());
        return Ok(());
    }

    info!(config = %cli.config, "loading configuration");
    let cfg = linkerd_config::load_server(&cli.config)?;
    info!(
        bind = %format!("{}:{}", cfg.common.bind_addr, cfg.common.bind_port),
        dashboard = %format!("{}:{}", cfg.dashboard.addr, cfg.dashboard.port),
        metrics = cfg.metrics.enabled,
        "configuration loaded"
    );

    if cli.dry_run {
        info!("✅ config validated successfully (dry-run mode)");
        return Ok(());
    }

    // ---- Metrics ----
    if cfg.metrics.enabled {
        linkerd_core::init_metrics(&cfg.metrics.addr, cfg.metrics.port)?;
        info!(port = cfg.metrics.port, "metrics exporter started");
    }

    // ---- Dashboard ----
    let server = linkerd_server::Server::new(cfg.clone());
    let dashboard_state = server.dashboard_state();

    if cfg.dashboard.enabled {
        let cfg = cfg.clone();
        let state = dashboard_state.clone();
        info!(
            bind = %format!("{}:{}", cfg.dashboard.addr, cfg.dashboard.port),
            auth = cfg.dashboard.user.is_some(),
            "dashboard starting"
        );
        tokio::spawn(async move {
            if let Err(e) = linkerd_dashboard::serve(
                &cfg.dashboard.addr,
                cfg.dashboard.port,
                state,
                cfg.dashboard.user,
                cfg.dashboard.password,
            )
            .await
            {
                tracing::error!("dashboard error: {e}");
            }
        });
    } else {
        info!("dashboard disabled by config");
    }

    // ---- Server main loop ----
    let shutdown_signal = server.shutdown_signal();
    tokio::select! {
        res = server.run() => {
            if let Err(e) = res {
                tracing::error!("server error: {e}");
            }
        }
        _ = tokio::signal::ctrl_c() => {
            info!("shutting down (Ctrl+C)...");
            shutdown_signal.notify_waiters();
        }
    }

    // 如果 Ctrl+C 触发了但 run() 还没返回（在 30s sleep），等它自然返回
    info!("bye");
    Ok(())
}
