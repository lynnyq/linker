//! linkerd-server — 服务端主程序
//!
//! frps 替代品，监听端口接受 client 连接，管理代理注册和转发。

use clap::Parser;
use tracing::info;

#[derive(Debug, Parser)]
#[command(name = "linkerd-server", version, about = "Linker server (frps replacement)")]
struct Cli {
    /// 配置文件路径
    #[arg(short, long, default_value = "server.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    linkerd_core::init_logging();

    let cli = Cli::parse();
    info!(config = %cli.config, "starting linker server");

    let cfg = linkerd_config::load_server(&cli.config)?;

    if cfg.metrics.enabled {
        linkerd_core::init_metrics(&cfg.metrics.addr, cfg.metrics.port)?;
    }

    info!(
        addr = %cfg.common.bind_addr,
        port = cfg.common.bind_port,
        "server ready"
    );

    // TODO: 真正启动 listener + accept loop + ClientSession 管理
    // 见 docs/superpowers/specs/2026-12-15-linker-design.md §6.1

    // 等待 Ctrl+C
    let _ = tokio::signal::ctrl_c().await;
    info!("shutting down");

    Ok(())
}
