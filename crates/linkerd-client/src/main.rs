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
# ca_file = "ca.pem"           # 自签 CA / mTLS 时配置
# insecure = false             # 仅开发：true 跳过全部证书校验并忽略 ca_file
# cert_file = "client.pem"     # mTLS 客户端证书，需与 key_file 成对
# key_file = "client.key"
# 隧道传输方式：tcp（默认）/ udp；server 必须同时启用 UDP transport
# transport = "udp"
# server 的 bind_udp_port 与 bind_port 不同号时，这里必须填相同端口
# udp_port = 7001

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

# ---- UDP 代理（remote_port 省略时由 server 自动分配）----
# [[proxies]]
# name = "dns"
# type = "udp"
# local_ip = "127.0.0.1"
# local_port = 53
# remote_port = 15353

[[proxies]]
name = "api-vhost"
type = "http"
local_ip = "127.0.0.1"
local_port = 3000
# HTTP 专用: 自定义域名 (server 按 Host 路由，共享 [common] http_ingress_port，默认 8080)
custom_domains = ["api.yourdomain.com", "api.local"]

# ---- STCP: 不暴露端口的私密隧道 ----
# owner 侧（持有后端服务）
[[proxies]]
name = "secret-stcp"
type = "stcp"
role = "server"            # 默认值，可省略
secret_key = "my-secret-key-abc123"
local_ip = "127.0.0.1"     # owner: 后端地址
local_port = 5432

# visitor 侧（另一台机器上访问 owner 的后端）
# [[proxies]]
# name = "secret-stcp"
# type = "stcp"
# role = "visitor"
# secret_key = "my-secret-key-abc123"
# local_ip = "127.0.0.1"   # visitor: 本地监听地址
# local_port = 15432

# ---- XTCP: 先尝试 UDP 打洞（P2P），失败自动回退 STCP relay ----
# [[proxies]]
# name = "nas-xtcp"
# type = "xtcp"
# role = "server"
# secret_key = "another-secret-456"
# local_ip = "127.0.0.1"
# local_port = 5000

# XTCP visitor 侧（另一台机器）：name/secret_key 必须与 owner 一致
# [[proxies]]
# name = "nas-xtcp"
# type = "xtcp"
# role = "visitor"
# secret_key = "another-secret-456"
# local_ip = "127.0.0.1"
# local_port = 15000

# ---- SOCKS5: client 本地监听，server 负责出站 ----
# 默认拒绝回环/私网/链路本地目标，需要放行时在 server 配 socks_allowed_cidrs
# [[proxies]]
# name = "socks5"
# type = "socks"
# local_ip = "127.0.0.1"
# local_port = 1080
# username = "optional-user"     # 可选；密码复用 secret_key
# secret_key = "socks-password"

# 单个 proxy 独立走 UDP（会与默认 TCP 会话并存）
# [[proxies]]
# name = "rdp-over-udp"
# type = "tcp"
# local_ip = "127.0.0.1"
# local_port = 3389
# remote_port = 13389
# transport = "udp"

# ---- UDP 隧道参数（common 或 proxy 使用 UDP 时生效）----
# [transport.udp]
# mtu = 1200
# window = 4194304
# keepalive_ms = 15000
# handshake_timeout_ms = 5000
# fallback_to_tcp = true       # UDP 建链失败时回退 TCP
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
        _ = shutdown_signal() => {
            info!("shutting down");
        }
    }

    // UDP 传输层要靠 FIN 才能让对端立刻回收会话；进程直接退会让对端只能等
    // 空闲超时（默认 60s），表现为「客户端已退出但在线客户端计数还挂在那」。
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;

    Ok(())
}

/// 等待 Ctrl-C 或 SIGTERM（容器/系统服务默认发 SIGTERM）
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
