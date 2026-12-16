//! linkerd-proxy-tcp — TCP 代理实现
//!
//! 数据流:
//! 外部用户 ──▶ Server:public_port ──▶ yamux stream ──▶ Client ──▶ local_port

use linkerd_core::LinkerResult;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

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

    // Prometheus metrics 打点
    metrics::counter!(linkerd_core::metrics::names::REPLAY_BYTES_TOTAL).increment(ab + ba);

    let _ = a_write.shutdown().await;
    let _ = b_write.shutdown().await;

    Ok((ab, ba))
}
