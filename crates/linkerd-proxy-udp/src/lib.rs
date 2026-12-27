//! linkerd-proxy-udp — UDP 代理公共部分
//!
//! 无连接协议，server 端需要维护每个来源地址的会话表。
//! 隧道内每个 datagram 用 4 字节大端长度前缀封帧，这里提供对称的读写原语，
//! server 与 client 两侧共用同一套实现。

use std::time::Duration;

use linkerd_core::LinkerResult;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// 单个 datagram 的最大长度（UDP 载荷上限）
pub const MAX_DATAGRAM: usize = 65535;

/// UDP 默认会话超时（秒）
pub const DEFAULT_UDP_SESSION_TIMEOUT: u64 = 60;

/// 单个 UDP proxy 的默认并发会话上限（防伪造源地址放大）
pub const DEFAULT_MAX_SESSIONS: usize = 1024;

#[derive(Debug, Clone)]
pub struct UdpProxyConfig {
    pub name: String,
    pub local_ip: String,
    pub local_port: u16,
    pub remote_port: Option<u16>,
    /// 会话空闲回收时间
    pub session_timeout: Duration,
    /// 并发会话上限
    pub max_sessions: usize,
}

impl UdpProxyConfig {
    pub fn validate(&self) -> LinkerResult<()> {
        if self.local_port == 0 {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': local_port must not be 0",
                self.name
            )));
        }
        if self.session_timeout.is_zero() {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': session_timeout must be > 0",
                self.name
            )));
        }
        if self.max_sessions == 0 {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': max_sessions must be > 0",
                self.name
            )));
        }
        Ok(())
    }
}

/// 往隧道流里写一个 datagram：4 字节长度前缀 + payload
pub async fn write_datagram<S>(stream: &mut S, payload: &[u8]) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if payload.len() > MAX_DATAGRAM {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("udp datagram too large: {} > {MAX_DATAGRAM}", payload.len()),
        ));
    }
    let len = (payload.len() as u32).to_be_bytes();
    stream.write_all(&len).await?;
    stream.write_all(payload).await?;
    stream.flush().await
}

/// 取消安全的 datagram 读取状态。
///
/// 读取进度保存在结构体中，因此在 `select!` 里被取消后，再次调用会从断点继续，
/// 不会把已读的半个长度头或半段载荷误认为下一帧的开头。
#[derive(Debug, Default)]
pub struct DatagramReader {
    buf: Vec<u8>,
    expected_len: Option<usize>,
}

impl DatagramReader {
    pub fn new() -> Self {
        Self::default()
    }

    /// 从隧道流读一个 datagram（长度前缀超过 [`MAX_DATAGRAM`] 视为协议错误）
    pub async fn read_datagram<S>(&mut self, stream: &mut S) -> std::io::Result<Vec<u8>>
    where
        S: AsyncRead + Unpin,
    {
        let len = match self.expected_len {
            Some(len) => len,
            None => {
                self.read_until(stream, 4).await?;
                let len = u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]])
                    as usize;
                if len > MAX_DATAGRAM {
                    self.reset();
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("udp datagram too large: {len} > {MAX_DATAGRAM}"),
                    ));
                }
                self.buf.clear();
                self.expected_len = Some(len);
                len
            }
        };

        self.read_until(stream, len).await?;
        let payload = std::mem::take(&mut self.buf);
        self.expected_len = None;
        Ok(payload)
    }

    fn reset(&mut self) {
        self.buf.clear();
        self.expected_len = None;
    }

    /// 精确读取，不预读下一个 datagram；唯一 await 是取消安全的单次 `read`。
    async fn read_until<S>(&mut self, stream: &mut S, target: usize) -> std::io::Result<()>
    where
        S: AsyncRead + Unpin,
    {
        let mut chunk = [0u8; 4096];
        while self.buf.len() < target {
            let missing = (target - self.buf.len()).min(chunk.len());
            let n = stream.read(&mut chunk[..missing]).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "udp tunnel stream closed",
                ));
            }
            self.buf.extend_from_slice(&chunk[..n]);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        let cfg = UdpProxyConfig {
            name: "dns".into(),
            local_ip: "127.0.0.1".into(),
            local_port: 53,
            remote_port: None,
            session_timeout: Duration::from_secs(DEFAULT_UDP_SESSION_TIMEOUT),
            max_sessions: DEFAULT_MAX_SESSIONS,
        };
        cfg.validate().expect("default udp proxy config should be valid");
    }

    #[test]
    fn zero_port_is_rejected() {
        let cfg = UdpProxyConfig {
            name: "dns".into(),
            local_ip: "127.0.0.1".into(),
            local_port: 0,
            remote_port: None,
            session_timeout: Duration::from_secs(DEFAULT_UDP_SESSION_TIMEOUT),
            max_sessions: DEFAULT_MAX_SESSIONS,
        };
        assert!(cfg.validate().is_err());
    }

    #[tokio::test]
    async fn datagram_round_trip() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        let mut reader = DatagramReader::new();
        write_datagram(&mut a, b"hello").await.unwrap();
        assert_eq!(reader.read_datagram(&mut b).await.unwrap(), b"hello");
    }

    #[tokio::test]
    async fn cancelled_read_resumes_without_losing_frame_boundaries() {
        let (mut writer, mut stream) = tokio::io::duplex(64);
        let mut reader = DatagramReader::new();

        writer.write_all(&3u32.to_be_bytes()).await.unwrap();
        writer.write_all(b"a").await.unwrap();
        let cancelled =
            tokio::time::timeout(Duration::from_millis(30), reader.read_datagram(&mut stream))
                .await;
        assert!(cancelled.is_err(), "半包读取应被取消");

        writer.write_all(b"bc").await.unwrap();
        write_datagram(&mut writer, b"next").await.unwrap();
        assert_eq!(reader.read_datagram(&mut stream).await.unwrap(), b"abc");
        assert_eq!(reader.read_datagram(&mut stream).await.unwrap(), b"next");
    }

    #[tokio::test]
    async fn zero_length_datagram_round_trip() {
        let (mut a, mut b) = tokio::io::duplex(64);
        let mut reader = DatagramReader::new();
        write_datagram(&mut a, b"").await.unwrap();
        assert_eq!(reader.read_datagram(&mut b).await.unwrap(), b"");
    }

    #[tokio::test]
    async fn oversized_datagram_is_rejected() {
        let (mut a, mut b) = tokio::io::duplex(64);
        let mut reader = DatagramReader::new();
        a.write_all(&(MAX_DATAGRAM as u32 + 1).to_be_bytes()).await.unwrap();
        let err = reader.read_datagram(&mut b).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

        let payload = vec![0u8; MAX_DATAGRAM + 1];
        let err = write_datagram(&mut a, &payload).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }
}
