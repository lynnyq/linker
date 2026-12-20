//! linkerd-proxy-tcp — TCP 代理实现
//!
//! 数据流:
//! 外部用户 ──▶ Server:public_port ──▶ yamux stream ──▶ Client ──▶ local_port

use linkerd_core::LinkerResult;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tracing::warn;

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

/// 双向数据转发：a ↔ b，返回 (a→b bytes, b→a bytes)
///
/// 实现: tokio::join! 并发跑双向 copy，等两者都结束后兜底 shutdown 两端。
/// 实际 TCP/yamux 关闭时是双向 EOF，join! 能很快收敛。
/// 如果半开状态出现，TCP keepalive 会 eventually 让阻塞的 copy 报错退出。
///
/// 自动打点 Prometheus metrics:
///   - linkerd_relay_bytes_total{a_to_b, b_to_a}
pub async fn relay<A, B>(mut a: A, mut b: B) -> LinkerResult<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut a_read, mut a_write) = tokio::io::split(&mut a);
    let (mut b_read, mut b_write) = tokio::io::split(&mut b);

    let (ab, ba) = tokio::join!(
        tokio::io::copy(&mut a_read, &mut b_write),
        tokio::io::copy(&mut b_read, &mut a_write),
    );

    let ab = ab?;
    let ba = ba?;

    // 兜底 shutdown 两端写端（正常情况下对端已 EOF）
    if let Err(e) = a_write.shutdown().await {
        warn!("relay a_write shutdown error: {e}");
    }
    if let Err(e) = b_write.shutdown().await {
        warn!("relay b_write shutdown error: {e}");
    }

    // Prometheus metrics 打点
    metrics::counter!(linkerd_core::metrics::names::REPLAY_BYTES_TOTAL).increment(ab + ba);

    Ok((ab, ba))
}
