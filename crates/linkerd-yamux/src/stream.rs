use linkerd_core::LinkerResult;
use std::pin::Pin;
use tokio::io::{AsyncRead, AsyncWrite};

/// 统一的 yamux stream 抽象
pub type BoxStream = Pin<Box<dyn AsyncReadWrite + Send>>;

/// 同时支持读写的 stream trait
pub trait AsyncReadWrite: AsyncRead + AsyncWrite + Unpin + Send {}

/// 实际的 yamux stream 包装
pub struct YamuxStream {
    // TODO: 接入真正的 yamux stream
}

impl YamuxStream {
    pub fn new() -> Self {
        YamuxStream {}
    }
}

impl Default for YamuxStream {
    fn default() -> Self {
        Self::new()
    }
}

// TODO: 实现 AsyncRead + AsyncWrite for YamuxStream
