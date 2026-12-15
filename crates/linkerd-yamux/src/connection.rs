use linkerd_core::LinkerResult;
use std::sync::Arc;
use tokio::net::TcpStream;

use crate::stream::BoxStream;

/// yamux 连接抽象接口
#[async_trait::async_trait]
pub trait Connection: Send + Sync {
    /// 主动打开一个新 stream
    async fn open_stream(&self) -> LinkerResult<BoxStream>;

    /// 接受对方打开的新 stream
    async fn accept_stream(&self) -> LinkerResult<BoxStream>;

    /// 连接是否还活着
    fn is_alive(&self) -> bool;

    /// 关闭连接
    async fn close(&self) -> LinkerResult<()>;
}

/// yamux 服务端连接（对 accept 端）
pub struct YamuxServerConnection {
    // TODO: 包装真正的 yamux::Connection
}

/// yamux 客户端连接（对 open 端）
pub struct YamuxClientConnection {
    // TODO: 包装真正的 yamux::Connection
}

impl YamuxServerConnection {
    pub fn new() -> Self {
        YamuxServerConnection {}
    }
}

impl YamuxClientConnection {
    pub fn new() -> Self {
        YamuxClientConnection {}
    }
}

/// 对 TcpStream 升级为 yamux 连接的入口
pub async fn server_from_stream(_stream: TcpStream) -> LinkerResult<YamuxServerConnection> {
    // TODO: yamux::Connection::new(stream, Mode::Server)
    Ok(YamuxServerConnection::new())
}

pub async fn client_from_stream(_stream: TcpStream) -> LinkerResult<YamuxClientConnection> {
    // TODO: yamux::Connection::new(stream, Mode::Client)
    Ok(YamuxClientConnection::new())
}
