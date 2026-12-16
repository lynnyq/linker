//! linkerd-client — 客户端主程序
//!
//! frpc 替代品，连接 server、注册代理、处理转发请求。

use clap::Parser;
use tracing::info;

/// linkerd-client CLI
#[derive(Debug, Parser)]
#[command(
    name = "linkerd-client",
    version,
    about = "Linker client (frpc replacement) — 连接 server 注册代理并处理转发",
    long_about = None
)]
struct Cli {
    /// 配置文件路径
    #[arg(short, long, default_value = "client.toml")]
    config: String,

    /// 打印示例 client.toml 并退出
    #[arg(long)]
    gen_config: bool,

    /// 只加载+验证配置，不启动连接
    #[arg(long)]
    dry_run: bool,
}

fn example_config() -> &'static str {
    r#"# ============================================================
# Linker Client 示例配置 (client.toml)
# ============================================================

[common]
# server 地址 (可通过 ${LINKER_SERVER} 环境变量)
server_addr = "127.0.0.1"
server_port = 7000
# 鉴权 token (必须和 server 一致)
token = "your-secret-token-here"
# client_id (可选，用于 server 端识别)
client_id = "my-macbook"
# TLS 开关 (server 开了 tls_only 时需要)
tls_enable = false

# ---- 代理列表 ----
# 格式: [[proxies]] 多个
[[proxies]]
name = "web"
type = "tcp"
# 本地 backend (linkerd 把 server proxy port 上的流量转到这里)
local_ip = "127.0.0.1"
local_port = 8080
# 可选: 希望 server 上用哪个端口 (不填则自动分配)
# remote_port = 6080

[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6022

[[proxies]]
name = "api-vhost"
type = "http"
local_ip = "127.0.0.1"
local_port = 3000
# HTTP 专用: 自定义域名 (server 按 Host 路由)
custom_domains = ["api.yourdomain.com", "api.local"]

[[proxies]]
name = "secret-stcp"
type = "stcp"
# STCP 用 secret_key 做匹配 (server 开端口，另一个 client 用同样 secret_key 连入)
secret_key = "my-secret-key-abc123"
local_ip = "127.0.0.1"
local_port = 5432
"#
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    linkerd_core::init_logging();

    let cli = Cli::parse();

    // ---- 生成示例配置 ----
    if cli.gen_config {
        println!("{}", example_config());
        return Ok(());
    }

    info!(config = %cli.config, "loading configuration");
    let cfg = linkerd_config::load_client(&cli.config)?;
    info!(
        server = %format!("{}:{}", cfg.common.server_addr, cfg.common.server_port),
        token_len = cfg.common.token.as_deref().map(str::len).unwrap_or(0),
        proxies = cfg.proxies.len(),
        "configuration loaded"
    );

    // ---- dry-run: 验证通过就退出 ----
    if cli.dry_run {
        info!("✅ config validated successfully (dry-run mode)");
        for p in &cfg.proxies {
            info!(
                "  proxy: {} (type={}, local={}:{})",
                p.name, p.proxy_type, p.local_ip, p.local_port
            );
        }
        return Ok(());
    }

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
