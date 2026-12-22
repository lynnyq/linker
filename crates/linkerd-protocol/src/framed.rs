//! FramedStream — 对任意 tokio stream 做 magic-framed prost 消息收发。
//!
//! 信封格式固定为 `[magic 4B][len 4B][payload len B]`，因此按长度精确读取，
//! 绝不预读：控制消息之后紧跟着的业务字节必须留在底层 stream 里。
//! （早期实现一次 read 4096 字节做缓冲，`into_inner()` 会把这些业务字节丢掉，
//!   表现为 SOCKS/TCP 代理握手后偶发 Broken pipe、TLS 握手失败。）

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{encode, PROTOCOL_MAGIC, MAX_MESSAGE_SIZE};
use linkerd_core::LinkerResult;

pub struct FramedStream<S> {
    inner: S,
}

impl<S> FramedStream<S> {
    pub fn new(inner: S) -> Self {
        FramedStream { inner }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// 拿走底层 stream
    pub fn into_inner(self) -> S {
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
    /// 阻塞读到一个完整的 prost Message
    pub async fn recv<T: prost::Message + Default>(&mut self) -> LinkerResult<T> {
        let mut header = [0u8; 8];
        self.inner.read_exact(&mut header).await?;
        if &header[..4] != PROTOCOL_MAGIC {
            return Err(linkerd_core::LinkerError::Protocol("invalid protocol magic".into()));
        }
        let len = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
        if len > MAX_MESSAGE_SIZE {
            return Err(linkerd_core::LinkerError::Protocol(format!(
                "message too large: {len} > {MAX_MESSAGE_SIZE} (possible OOM attack)"
            )));
        }
        if len == 0 {
            return Err(linkerd_core::LinkerError::Protocol("empty message".into()));
        }
        let mut payload = vec![0u8; len];
        self.inner.read_exact(&mut payload).await.map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                linkerd_core::LinkerError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "stream closed",
                ))
            } else {
                linkerd_core::LinkerError::Io(e)
            }
        })?;
        Ok(T::decode(&payload[..])?)
    }
}
