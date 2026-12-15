//! linkerd-proxy-tcp — TCP 代理实现
//!
//! 最简单的代理类型，在 server 端监听端口转发到 client 端本地服务。
//!
//! 数据流:
//! 外部用户 ──▶ Server:public_port ──▶ yamux stream ──▶ Client ──▶ local_port

use linkerd_core::LinkerResult;

pub struct TcpProxyConfig {
    pub name: String,
    pub local_ip: String,
    pub local_port: u16,
    pub remote_port: Option<u16>,
}

impl TcpProxyConfig {
    pub fn validate(&self) -> LinkerResult<()> {
        if self.local_port == 0 {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': local_port must not be 0",
                self.name
            )));
        }
        Ok(())
    }
}

/// 双向数据转发（占位实现）
///
/// 正式实现: 用 `tokio::io::copy_bidirectional` 做双向 copy，
/// 加上 bytes in/out metrics。
pub async fn relay(
    mut _a: tokio::net::TcpStream,
    mut _b: tokio::net::TcpStream,
) -> LinkerResult<u64> {
    // TODO: tokio::io::copy_bidirectional(&mut a, &mut b).await
    Ok(0)
}
