//! FramedStream — 对任意 tokio stream 做 magic-framed prost 消息收发。
//!
//! 信封格式固定为 `[magic 4B][len 4B][payload len B]`，因此按长度精确读取，
//! 绝不预读：控制消息之后紧跟着的业务字节必须留在底层 stream 里。
//! （早期实现一次 read 4096 字节做缓冲，`into_inner()` 会把这些业务字节丢掉，
//!   表现为 SOCKS/TCP 代理握手后偶发 Broken pipe、TLS 握手失败。）

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{MAX_MESSAGE_SIZE, PROTOCOL_MAGIC, encode};
use linkerd_core::LinkerResult;

/// 帧头长度：4B magic + 4B payload 长度
const HEADER_LEN: usize = 8;

pub struct FramedStream<S> {
    inner: S,
    /// 读取进度（跨 await 保留），保证 `recv` 可被 `select!` 安全取消
    buf: Vec<u8>,
    /// 已解析出的 payload 长度；`None` 表示还没读完头部
    payload_len: Option<usize>,
}

impl<S> FramedStream<S> {
    pub fn new(inner: S) -> Self {
        FramedStream { inner, buf: Vec::new(), payload_len: None }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// 拿走底层 stream
    ///
    /// 只有在完整读完一条消息后才安全：此时不会有预读字节被丢弃。
    pub fn into_inner(self) -> S {
        debug_assert!(
            self.buf.is_empty() && self.payload_len.is_none(),
            "into_inner 前必须完整读完一条消息"
        );
        self.inner
    }
}

impl<S: AsyncWrite + Unpin> FramedStream<S> {
    /// 把任意 prost Message 编码后写入 stream
    pub async fn send<T: prost::Message>(&mut self, msg: &T) -> LinkerResult<()> {
        let bytes = encode(msg)?;
        self.inner.write_all(&bytes).await?;
        self.inner.flush().await?;
        Ok(())
    }
}

impl<S: AsyncRead + Unpin> FramedStream<S> {
    /// 读到一个完整的 prost Message
    ///
    /// **取消安全**：读取进度保存在 `self` 中，`select!` 里被丢弃后再次调用可从断点继续，
    /// 不会丢字节也不会串包。
    pub async fn recv<T: prost::Message + Default>(&mut self) -> LinkerResult<T> {
        let len = match self.payload_len {
            Some(len) => len,
            None => {
                self.read_until(HEADER_LEN).await?;
                if &self.buf[..4] != PROTOCOL_MAGIC {
                    self.reset();
                    return Err(linkerd_core::LinkerError::Protocol(
                        "invalid protocol magic".into(),
                    ));
                }
                let len = u32::from_be_bytes([self.buf[4], self.buf[5], self.buf[6], self.buf[7]])
                    as usize;
                if len > MAX_MESSAGE_SIZE {
                    self.reset();
                    return Err(linkerd_core::LinkerError::Protocol(format!(
                        "message too large: {len} > {MAX_MESSAGE_SIZE} (possible OOM attack)"
                    )));
                }
                if len == 0 {
                    self.reset();
                    return Err(linkerd_core::LinkerError::Protocol("empty message".into()));
                }
                self.buf.clear();
                self.payload_len = Some(len);
                len
            }
        };

        self.read_until(len).await?;
        let msg = T::decode(&self.buf[..])?;
        self.reset();
        Ok(msg)
    }

    fn reset(&mut self) {
        self.buf.clear();
        self.payload_len = None;
    }

    /// 精确读取 `target` 字节，绝不预读（控制消息之后的裸业务字节必须留在底层 stream 里）。
    async fn read_until(&mut self, target: usize) -> LinkerResult<()> {
        let mut chunk = [0u8; 4096];
        while self.buf.len() < target {
            let missing = (target - self.buf.len()).min(chunk.len());
            let n = self
                .inner
                .read(&mut chunk[..missing])
                .await
                .map_err(linkerd_core::LinkerError::Io)?;
            if n == 0 {
                return Err(linkerd_core::LinkerError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "stream closed",
                )));
            }
            self.buf.extend_from_slice(&chunk[..n]);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use tokio::io::AsyncWriteExt;

    const HEADER: usize = 8;

    fn frame(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(PROTOCOL_MAGIC);
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    #[tokio::test]
    async fn recv_is_cancel_safe() {
        let (a, b) = tokio::io::duplex(1024);
        let mut reader = FramedStream::new(a);
        let mut writer = b;

        let msg = crate::Message { session_id: 7, payload: None };
        let bytes = frame(&msg.encode_to_vec());
        // 先写半条消息，让 recv 阻塞在中途
        writer.write_all(&bytes[..HEADER + 1]).await.unwrap();

        let cancelled = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            reader.recv::<crate::Message>(),
        )
        .await;
        assert!(cancelled.is_err(), "应当被取消");

        // 补齐剩余字节后必须能正确解出整条消息（不得丢字节/串包）
        writer.write_all(&bytes[HEADER + 1..]).await.unwrap();
        let got: crate::Message = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            reader.recv::<crate::Message>(),
        )
        .await
        .expect("recv 不应超时")
        .expect("recv 失败");
        assert_eq!(got.session_id, 7);
    }

    #[tokio::test]
    async fn recv_keeps_following_raw_bytes_in_stream() {
        let (a, b) = tokio::io::duplex(1024);
        let mut reader = FramedStream::new(a);
        let mut writer = b;

        let msg = crate::Message { session_id: 1, payload: None };
        let mut bytes = frame(&msg.encode_to_vec());
        bytes.extend_from_slice(b"RAWPAYLOAD");
        writer.write_all(&bytes).await.unwrap();

        let got: crate::Message = reader.recv().await.unwrap();
        assert_eq!(got.session_id, 1);

        drop(writer);
        let mut raw = reader.into_inner();
        let mut rest = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut raw, &mut rest).await.unwrap();
        assert_eq!(rest, b"RAWPAYLOAD");
    }
}
