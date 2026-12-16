//! linkerd-yamux — 多路复用封装
//!
//! yamux 0.13 的 Connection 不是 Future，**必须被持续 poll 才能驱动底层 IO**。
//! 本 crate 的核心设计：每个 Connection spawn 一个后台 IO driver task，
//! 通过 `tokio::select!` 同时 poll `poll_next_inbound` + 响应 open 请求，
//! 确保 Connection 底层 TCP 被持续驱动。
//!
//! Server / Client 结构对称：
//!   - `accept_stream()` — 等对方开的 inbound stream（通过 driver task 内部 poll_next_inbound 驱动 IO）
//!   - `open_stream()`   — 自己开 outbound stream（通过 driver task 内部 poll_new_outbound 驱动 IO）

use std::pin::Pin;
use std::task::{Context, Poll};

use futures::io::{AsyncRead, AsyncWrite};
use tokio::io::{AsyncRead as TokioAsyncRead, AsyncWrite as TokioAsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use yamux::{Config, Connection, Mode, Stream};

use linkerd_core::{LinkerError, LinkerResult};

// ================================================================
// TokioIo: 把 Tokio stream 包成 futures::AsyncRead/AsyncWrite 喂给 yamux
// ================================================================

pub struct TokioIo<T> {
    inner: T,
}

impl<T> TokioIo<T> {
    pub fn new(inner: T) -> Self {
        TokioIo { inner }
    }
}

impl<T: TokioAsyncRead + Unpin> AsyncRead for TokioIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        let mut rb = ReadBuf::new(buf);
        match Pin::new(&mut self.inner).poll_read(cx, &mut rb) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(rb.filled().len())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<T: TokioAsyncWrite + Unpin> AsyncWrite for TokioIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

// ================================================================
// YamuxStream: 把 yamux::Stream 包成 Tokio AsyncRead/AsyncWrite
// ================================================================

pub struct YamuxStream {
    inner: Stream,
}

impl YamuxStream {
    fn new(inner: Stream) -> Self {
        YamuxStream { inner }
    }

    /// 把 driver 产出的裸 yamux::Stream 包装成 Tokio-compatible YamuxStream。
    /// 外部 crate 通过 open_tx 请求 outbound stream 时会拿到裸 Stream，
    /// 用这个函数包一层即可塞进 FramedStream 或 relay。
    pub fn from_raw(inner: Stream) -> Self {
        YamuxStream { inner }
    }
}

impl TokioAsyncRead for YamuxStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let mut tmp = vec![0u8; buf.remaining()];
        match Pin::new(&mut self.inner).poll_read(cx, &mut tmp) {
            Poll::Ready(Ok(n)) => {
                buf.put_slice(&tmp[..n]);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl TokioAsyncWrite for YamuxStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_close(cx)
    }
}

// ================================================================
// Helpers
// ================================================================

fn default_config() -> Config {
    let mut cfg = Config::default();
    cfg.set_max_num_streams(256);
    cfg
}

fn yamux_err(e: yamux::ConnectionError) -> LinkerError {
    LinkerError::Yamux(e.to_string())
}

type OpenResponse = Result<YamuxStream, yamux::ConnectionError>;

/// 通用 driver 构造：返回 (inbound_tx, open_tx, task)
/// inbound_rx 交给外部接对方开的 stream；open_rx 交给 driver 响应开新 stream 请求
fn spawn_driver(
    yamux_conn: Connection<TokioIo<TcpStream>>,
) -> (
    mpsc::Receiver<LinkerResult<YamuxStream>>,
    mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>>,
    tokio::task::JoinHandle<()>,
) {
    let (inbound_tx, inbound_rx) = mpsc::channel(64);
    let (open_tx, mut open_rx) = mpsc::channel::<tokio::sync::oneshot::Sender<OpenResponse>>(64);

    let task = tokio::spawn(async move {
        use futures::future::poll_fn;
        let mut conn = yamux_conn;
        loop {
            tokio::select! {
                // 1) 开 outbound stream 请求
                Some(tx) = open_rx.recv() => {
                    let res = poll_fn(|cx| conn.poll_new_outbound(cx))
                        .await
                        .map(YamuxStream::new);
                    let _ = tx.send(res);
                }
                // 2) 持续 poll_next_inbound —— 同时驱动底层 TCP IO
                result = poll_fn(|cx| conn.poll_next_inbound(cx)) => {
                    match result {
                        Some(Ok(stream)) => {
                            if inbound_tx.send(Ok(YamuxStream::new(stream))).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                        Some(Err(e)) => {
                            let _ = inbound_tx.send(Err(yamux_err(e))).await;
                            break;
                        }
                    }
                }
            }
        }
    });

    (inbound_rx, open_tx, task)
}

// ================================================================
// Server — 对称 Client：既能 accept 也能 open
// ================================================================

pub struct YamuxServerConnection {
    inbound_rx: mpsc::Receiver<LinkerResult<YamuxStream>>,
    open_tx: mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>>,
    task: tokio::task::JoinHandle<()>,
}

impl YamuxServerConnection {
    pub fn new(stream: TcpStream) -> Self {
        let yamux_conn = Connection::new(TokioIo::new(stream), default_config(), Mode::Server);
        let (inbound_rx, open_tx, task) = spawn_driver(yamux_conn);
        YamuxServerConnection { inbound_rx, open_tx, task }
    }

    /// clone open sender — 外部 task (如 listener) 可以用它开 yamux outbound stream
    pub fn open_tx(&self) -> mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>> {
        self.open_tx.clone()
    }

    /// 等对方开的 inbound yamux stream
    pub async fn accept_stream(&mut self) -> LinkerResult<YamuxStream> {
        self.inbound_rx
            .recv()
            .await
            .ok_or_else(|| LinkerError::Yamux("connection closed".into()))?
    }

    /// 自己开 outbound yamux stream（yamux server 模式下也能用）
    pub async fn open_stream(&mut self) -> LinkerResult<YamuxStream> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver task gone".into()))?;
        let stream = rx
            .await
            .map_err(|_| LinkerError::Yamux("driver task dropped".into()))?
            .map_err(yamux_err)?;
        Ok(stream)
    }

    pub async fn close(self) {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), self.task).await;
    }
}

// ================================================================
// Client — 对称 Server
// ================================================================

pub struct YamuxClientConnection {
    inbound_rx: mpsc::Receiver<LinkerResult<YamuxStream>>,
    open_tx: mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>>,
    task: tokio::task::JoinHandle<()>,
}

impl YamuxClientConnection {
    pub fn new(stream: TcpStream) -> Self {
        let yamux_conn = Connection::new(TokioIo::new(stream), default_config(), Mode::Client);
        let (inbound_rx, open_tx, task) = spawn_driver(yamux_conn);
        YamuxClientConnection { inbound_rx, open_tx, task }
    }

    /// 等对方（server）开的 inbound yamux stream —— TCP proxy 场景会用到
    pub async fn accept_stream(&mut self) -> LinkerResult<YamuxStream> {
        self.inbound_rx
            .recv()
            .await
            .ok_or_else(|| LinkerError::Yamux("connection closed".into()))?
    }

    /// 自己开 outbound yamux stream
    pub async fn open_stream(&mut self) -> LinkerResult<YamuxStream> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver task gone".into()))?;
        let stream = rx
            .await
            .map_err(|_| LinkerError::Yamux("driver task dropped".into()))?
            .map_err(yamux_err)?;
        Ok(stream)
    }

    pub async fn close(self) {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), self.task).await;
    }
}

// ---- Entry points ----

pub fn server_from_stream(stream: TcpStream) -> YamuxServerConnection {
    YamuxServerConnection::new(stream)
}

pub fn client_from_stream(stream: TcpStream) -> YamuxClientConnection {
    YamuxClientConnection::new(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// 最小验证：yamux **client open** ↔ server accept + 数据穿过
    /// 注意：open_stream 后必须立即写数据到 stream，yamux 的 SYN frame 本身可能不触发
    /// TCP READABLE 事件，stream 上的数据写入才能推动 yamux Connection 前进
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_client_open_server_accept() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut server = YamuxServerConnection::new(stream);
            server.accept_stream().await.unwrap()
        });

        let client_tcp = TcpStream::connect(addr).await.unwrap();
        let mut client = YamuxClientConnection::new(client_tcp);

        let mut c = client.open_stream().await.unwrap();
        // 关键：open 后立即写数据触发 TCP READABLE，让 server 侧 yamux poll_next_inbound 前进
        c.write_all(b"HELLO").await.unwrap();

        let mut s = server_task.await.unwrap();
        let mut buf = [0u8; 5];
        let n =
            tokio::time::timeout(Duration::from_secs(2), s.read(&mut buf)).await.unwrap().unwrap();
        assert_eq!(&buf[..n], b"HELLO");
    }
}
