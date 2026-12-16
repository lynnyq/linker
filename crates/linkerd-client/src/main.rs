//! linkerd-client — 客户端主程序
//!
//! frpc 替代品，连接 server、注册代理、处理转发请求。

use clap::Parser;
use tracing::info;

#[derive(Debug, Parser)]
#[command(name = "linkerd-client", version, about = "Linker client (frpc replacement)")]
struct Cli {
    /// 配置文件路径
    #[arg(short, long, default_value = "client.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    linkerd_core::init_logging();

    let cli = Cli::parse();
    info!(config = %cli.config, "starting linker client");

    let cfg = linkerd_config::load_client(&cli.config)?;

    info!(
        server = %cfg.common.server_addr,
        port = cfg.common.server_port,
        proxies = cfg.proxies.len(),
        "client ready"
    );

    let session = linkerd_client::ClientSession::new(cfg);
    tokio::select! {
        res = session.run() => {
            if let Err(e) = res {
                tracing::error!("session ended: {e}");
            }
        }
        _ = tokio::signal::ctrl_c() => {
            info!("shutting down");
        }
    }

    Ok(())
}
