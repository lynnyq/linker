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
# UDP 隧道入口：不写默认 7001；写 0 = 关闭 UDP（服务端只监听 TCP）
# XTCP 打洞不使用 server 的固定 UDP 端口
# bind_udp_port = 7001
# 已弃用：历史单值开关，现在请用 bind_udp_port 表达是否监听 UDP
# transport = "udp"
# 鉴权 token，client 必须提供相同 token 才能握手
# 不配 token = 任何客户端都能接入，仅限可信网络
token = "your-secret-token-here"
# 开启 TLS 则强制 client 用 TLS 连接（仅填证书路径不生效，必须 tls_only = true）
# tls_only = false
# cert_file = "server.pem"
# key_file = "server.key"
# mTLS：必须同时开 tls_only 并提供 ca_file
# mtls_enable = false
# ca_file = "ca.pem"
# HTTP 代理共享的 ingress 端口
# http_ingress_port = 8080
# 会话空闲超时（秒）
# session_idle_timeout_secs = 90
# SOCKS 出站默认拒绝回环/私网；需要放行时用白名单
# socks_deny_private = true
# socks_allowed_cidrs = []
# 单个 UDP proxy 的并发会话上限与空闲回收时间
# udp_session_limit = 1024
# udp_session_idle_secs = 60

[dashboard]
# Web Dashboard (默认开启，enabled = false 可关闭)
enabled = true
addr = "0.0.0.0"
port = 7002
# user/password 可选 Basic Auth（绑定 0.0.0.0 且不配置会打印安全告警）
# user = "admin"
# password = "admin123"

[metrics]
# Prometheus metrics (默认开启)
enabled = true
addr = "0.0.0.0"
port = 7003

# ---- UDP 隧道参数（UDP 监听开启时生效，即 bind_udp_port 非 0）----
# [transport.udp]
# mtu = 1200
# window = 4194304
# keepalive_ms = 15000
# handshake_timeout_ms = 5000
#
# [transport.udp.fec]
# enabled = false
# data_shards = 8
# parity_shards = 2
# adaptive = true
#
# [transport.udp.pacing]
# enabled = false
# max_rate_mbps = 100
# gain = 1.25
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
    let udp_desc = if cfg.common.udp_enabled() {
        format!("{}:{}", cfg.common.bind_addr, cfg.common.effective_udp_port())
    } else {
        "off".to_string()
    };
    info!(
        bind = %format!("tcp={}:{} udp={udp_desc}", cfg.common.bind_addr, cfg.common.bind_port),
        dashboard = %format!("{}:{}", cfg.dashboard.addr, cfg.dashboard.port),
        metrics = cfg.metrics.enabled,
        "configuration loaded"
    );
    if cfg.common.transport.is_some() {
        tracing::warn!("common.transport 已弃用，请改用 bind_udp_port（0 关闭 UDP）");
    }

    if cli.dry_run {
        info!("✅ config validated successfully (dry-run mode)");
        return Ok(());
    }

    // ---- 安全相关启动告警 ----
    if cfg.common.token.is_none() {
        tracing::warn!(
            "common.token 未配置：任何能连上端口的客户端都会被接受，请仅在可信网络中使用"
        );
    }
    if cfg.dashboard.enabled && cfg.dashboard.user.is_none() && cfg.dashboard.addr == "0.0.0.0" {
        tracing::warn!(
            dashboard = %format!("{}:{}", cfg.dashboard.addr, cfg.dashboard.port),
            "Dashboard 监听在 0.0.0.0 且未配置 user/password，任何可达用户都能读取代理状态"
        );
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
            auth = cfg.dashboard.user.is_some() && cfg.dashboard.password.is_some(),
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
    let run = server.run();
    tokio::pin!(run);
    tokio::select! {
        res = &mut run => {
            if let Err(e) = res {
                tracing::error!("server error: {e}");
            }
        }
        _ = tokio::signal::ctrl_c() => {
            info!("shutdown signal received, draining sessions...");
            shutdown_signal.notify_waiters();
            if let Err(e) = run.await {
                tracing::error!("server drain error: {e}");
            }
        }
    }

    info!("bye");
    Ok(())
}
