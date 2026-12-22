//! linkerd-proxy-tcp — TCP 代理实现
//!
//! 数据流:
//! 外部用户 ──▶ Server:public_port ──▶ yamux stream ──▶ Client ──▶ local_port

use linkerd_core::LinkerResult;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tracing::warn;

/// relay 双向转发的 buffer 大小
/// 高延迟链路上 tokio 默认 8KB buffer 会导致 syscall 频繁 + RTT 级延迟
/// 64KB 对应单次 syscall 能吞吐 ~64KB 数据，配合 4MB TCP 窗口和 256KB yamux frame
const RELAY_BUFFER_SIZE: usize = 64 * 1024; // 64KB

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
/// 使用 64KB 大 buffer 替代 tokio 默认 8KB：
///  - 高 BDP 链路上每次 syscall 处理更多数据，降低 RTT 级延迟的影响
///  - 配合 4MB TCP 窗口 + 256KB yamux frame 形成完整的大管道
///
/// 并发跑双向 copy，等两者都结束后兜底 shutdown 两端。
/// 如果半开状态出现，TCP keepalive 会 eventually 让阻塞的 copy 报错退出。
///
/// 自动打点 Prometheus metrics:
///   - linkerd_relay_bytes_total
pub async fn relay<A, B>(mut a: A, mut b: B) -> LinkerResult<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut a_read, mut a_write) = tokio::io::split(&mut a);
    let (mut b_read, mut b_write) = tokio::io::split(&mut b);

    // 用 64KB 大 buffer 替代 tokio 默认 8KB
    let ab = copy_with_buffer(&mut a_read, &mut b_write, RELAY_BUFFER_SIZE);
    let ba = copy_with_buffer(&mut b_read, &mut a_write, RELAY_BUFFER_SIZE);

    let (ab_res, ba_res) = tokio::join!(ab, ba);
    let ab = ab_res?;
    let ba = ba_res?;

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

/// 带自定义 buffer 大小的 copy：reader → writer
/// 替代 tokio::io::copy 默认 8KB buffer
async fn copy_with_buffer<R, W>(reader: &mut R, writer: &mut W, buf_size: usize) -> std::io::Result<u64>
where
    R: AsyncRead + Unpin + ?Sized,
    W: AsyncWrite + Unpin + ?Sized,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut buf = vec![0u8; buf_size];
    let mut total: u64 = 0;
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        writer.write_all(&buf[..n]).await?;
        total += n as u64;
    }
    Ok(total)
}
