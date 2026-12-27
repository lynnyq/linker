//! linkerd-proxy-tcp — TCP 代理实现
//!
//! 数据流:
//! 外部用户 ──▶ Server:public_port ──▶ yamux stream ──▶ Client ──▶ local_port

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use linkerd_core::{DashboardState, LinkerResult};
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
pub async fn relay<A, B>(a: A, b: B) -> LinkerResult<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    relay_with_stats(a, b, None, "", false).await
}

/// 带 Dashboard 实时统计的双向转发
///
/// 与 [`relay`] 的区别：
///   - 传输过程中每 1 秒把增量字节写入 `DashboardState`，长连接也能实时看到流量
///   - `inbound_is_a` 决定方向语义：
///     * `true`  → a 是外部连接（如 STCP visitor），a→b 计为入站
///     * `false` → b 是外部连接（如 TCP/HTTP/SOCKS），b→a 计为入站
///
/// 入站/出站统一按“Server 视角”定义：
///   - 入站 = 外部 → 隧道
///   - 出站 = 隧道 → 外部
pub async fn relay_with_stats<A, B>(
    mut a: A,
    mut b: B,
    dashboard: Option<DashboardState>,
    proxy_name: &str,
    inbound_is_a: bool,
) -> LinkerResult<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut a_read, mut a_write) = tokio::io::split(&mut a);
    let (mut b_read, mut b_write) = tokio::io::split(&mut b);

    // 双向字节计数器：copy task 每读一次就累加，供 Dashboard 周期读取
    let ab_counter = Arc::new(AtomicU64::new(0));
    let ba_counter = Arc::new(AtomicU64::new(0));

    let ab = copy_with_buffer(&mut a_read, &mut b_write, RELAY_BUFFER_SIZE, Some(&ab_counter));
    let ba = copy_with_buffer(&mut b_read, &mut a_write, RELAY_BUFFER_SIZE, Some(&ba_counter));

    let mut last_ab = 0u64;
    let mut last_ba = 0u64;

    // 用独立作用域包住 copies，保证 copy future 在这里 drop，
    // 释放 a_write / b_write 的可变借用后才能做 shutdown。
    let relay_res: std::io::Result<(u64, u64)> = {
        let copies = async {
            tokio::pin!(ab, ba);
            tokio::select! {
                ab_res = &mut ab => {
                    let ab_bytes = ab_res?;
                    // 正常 EOF 只关闭一个方向，继续转发反方向的剩余数据。
                    let ba_bytes = ba.await?;
                    Ok((ab_bytes, ba_bytes))
                }
                ba_res = &mut ba => {
                    let ba_bytes = ba_res?;
                    let ab_bytes = ab.await?;
                    Ok((ab_bytes, ba_bytes))
                }
            }
        };
        tokio::pin!(copies);
        match &dashboard {
            Some(d) => {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        res = &mut copies => break res,
                        _ = ticker.tick() => {
                            report_relay_delta(
                                d, proxy_name, &ab_counter, &ba_counter,
                                &mut last_ab, &mut last_ba, inbound_is_a,
                            ).await;
                        }
                    }
                }
            }
            None => copies.await,
        }
    };

    // 收尾：把最后一次 tick 之后产生的字节补齐，避免漏统计
    if let Some(d) = &dashboard {
        report_relay_delta(
            d,
            proxy_name,
            &ab_counter,
            &ba_counter,
            &mut last_ab,
            &mut last_ba,
            inbound_is_a,
        )
        .await;
    }

    let (ab, ba) = relay_res?;

    // 兜底 shutdown 两端写端（正常情况下对端已 EOF）
    if let Err(e) = a_write.shutdown().await {
        warn!("relay a_write shutdown error: {e}");
    }
    if let Err(e) = b_write.shutdown().await {
        warn!("relay b_write shutdown error: {e}");
    }

    // Prometheus metrics 打点
    metrics::counter!(linkerd_core::metrics::names::RELAY_BYTES_TOTAL).increment(ab + ba);

    Ok((ab, ba))
}

/// 把上次上报之后新增的字节写入 Dashboard（入站/出站按 `inbound_is_a` 换算）
#[allow(clippy::too_many_arguments)]
async fn report_relay_delta(
    dashboard: &DashboardState,
    proxy_name: &str,
    ab_counter: &AtomicU64,
    ba_counter: &AtomicU64,
    last_ab: &mut u64,
    last_ba: &mut u64,
    inbound_is_a: bool,
) {
    let cur_ab = ab_counter.load(Ordering::Relaxed);
    let cur_ba = ba_counter.load(Ordering::Relaxed);
    let delta_ab = cur_ab.saturating_sub(*last_ab);
    let delta_ba = cur_ba.saturating_sub(*last_ba);
    *last_ab = cur_ab;
    *last_ba = cur_ba;

    if delta_ab == 0 && delta_ba == 0 {
        return;
    }
    let (bytes_in, bytes_out) =
        if inbound_is_a { (delta_ab, delta_ba) } else { (delta_ba, delta_ab) };
    dashboard.add_relay_bytes(proxy_name, bytes_in, bytes_out).await;
}

/// 带自定义 buffer 大小的 copy：reader → writer
/// 替代 tokio::io::copy 默认 8KB buffer
///
/// `counter` 非空时每转发一块就累加，供上层实时上报流量统计。
async fn copy_with_buffer<R, W>(
    reader: &mut R,
    writer: &mut W,
    buf_size: usize,
    counter: Option<&AtomicU64>,
) -> std::io::Result<u64>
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
        if let Some(c) = counter {
            c.fetch_add(n as u64, Ordering::Relaxed);
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::ReadBuf;

    struct ReadError;

    impl AsyncRead for ReadError {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset")))
        }
    }

    impl AsyncWrite for ReadError {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn test_relay_returns_immediately_when_one_direction_fails() {
        let (idle_stream, _peer) = tokio::io::duplex(64);
        let result =
            tokio::time::timeout(Duration::from_millis(250), relay(ReadError, idle_stream))
                .await
                .expect("a failed direction must not wait for the idle direction");
        assert!(result.is_err());
    }
}
