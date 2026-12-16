//! FramedStream — 对任意 tokio stream 做 magic-framed prost 消息收发。
//!
//! 底层用 `read_buf` 累积字节，凑够一个完整信封后再 decode，
//! 避免每次 recv 只拿到半包导致的信息丢失。

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{decode, encode};
use linkerd_core::LinkerResult;

pub struct FramedStream<S> {
    inner: S,
    buf: Vec<u8>,
}

impl<S> FramedStream<S> {
    pub fn new(inner: S) -> Self {
        FramedStream { inner, buf: Vec::with_capacity(1024) }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// 拿走底层 stream（丢弃累积的缓冲数据）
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
        loop {
            // 先尝试 decode 已有 buffer
            match decode::<T>(&self.buf)? {
                Some((msg, remaining)) => {
                    let consumed = self.buf.len() - remaining.len();
                    self.buf.drain(..consumed);
                    return Ok(msg);
                }
                None => {
                    // 数据不够，继续读
                    let mut tmp = [0u8; 4096];
                    let n = self.inner.read(&mut tmp).await?;
                    if n == 0 {
                        return Err(linkerd_core::LinkerError::Io(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "stream closed",
                        )));
                    }
                    self.buf.extend_from_slice(&tmp[..n]);
                }
            }
        }
    }
}
