//! linkerd-yamux — 多路复用封装
//!
//! yamux 0.13 的 Connection 不是 Future，**必须被持续 poll 才能驱动底层 IO**。
//! 本 crate 的核心设计：每个 Connection spawn 一个后台 IO driver task，
//! 不断 poll Connection（poll_next_inbound / poll_new_outbound 都会驱动 IO），
//! 主逻辑通过 channel 拿到 Stream，读写自然被后台 task 驱动。

use std::pin::Pin;
use std::sync::Arc;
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

// ================================================================
// Server: 后台 IO driver + channel 交付 inbound streams
// ================================================================

pub struct YamuxServerConnection {
    stream_rx: mpsc::Receiver<LinkerResult<YamuxStream>>,
    task: tokio::task::JoinHandle<()>,
}

impl YamuxServerConnection {
    pub fn new(stream: TcpStream) -> Self {
        let yamux_conn = Connection::new(TokioIo::new(stream), default_config(), Mode::Server);
        let (stream_tx, stream_rx) = mpsc::channel(64);

        let task = tokio::spawn(async move {
            // 后台持续 poll poll_next_inbound —— 这同时驱动了底层 IO
            let mut conn = yamux_conn;
            loop {
                use futures::future::poll_fn;
                // poll_next_inbound: Poll<Option<Result<Stream, ConnectionError>>>
                match poll_fn(|cx| conn.poll_next_inbound(cx)).await {
                    Some(Ok(stream)) => {
                        if stream_tx.send(Ok(YamuxStream::new(stream))).await.is_err() {
                            break; // receiver dropped
                        }
                    }
                    None => {
                        // Connection closed (EOF)
                        break;
                    }
                    Some(Err(e)) => {
                        let _ = stream_tx.send(Err(yamux_err(e))).await;
                        break;
                    }
                }
            }
        });

        YamuxServerConnection { stream_rx, task }
    }

    /// 等一个新的 inbound yamux stream（client 开的）
    pub async fn accept_stream(&mut self) -> LinkerResult<YamuxStream> {
        self.stream_rx.recv().await.ok_or_else(|| LinkerError::Yamux("connection closed".into()))?
    }

    pub async fn close(self) {
        // stream_rx drop -> channel closed -> driver task exits
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), self.task).await;
    }
}

// ================================================================
// Client: 后台 IO driver —— 同时 poll Connection + 响应 open 请求
// ================================================================

type OpenResponse = Result<Stream, yamux::ConnectionError>;

pub struct YamuxClientConnection {
    open_tx: mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>>,
    task: tokio::task::JoinHandle<()>,
}

impl YamuxClientConnection {
    pub fn new(stream: TcpStream) -> Self {
        let yamux_conn = Connection::new(TokioIo::new(stream), default_config(), Mode::Client);
        let (open_tx, mut open_rx) =
            mpsc::channel::<tokio::sync::oneshot::Sender<OpenResponse>>(64);

        let task = tokio::spawn(async move {
            let mut conn = yamux_conn;

            loop {
                use futures::future::poll_fn;

                tokio::select! {
                    // open 请求
                    Some(tx) = open_rx.recv() => {
                        let res = poll_fn(|cx| conn.poll_new_outbound(cx)).await;
                        let _ = tx.send(res);
                    }
                    // 持续 poll_next_inbound —— 关键：这同时驱动了底层 IO！
                    // client 端虽然不常用 inbound stream，但必须 poll Connection
                    // 才能让 yamux 的 frame 收发走到底层 TCP
                    result = poll_fn(|cx| conn.poll_next_inbound(cx)) => {
                        // result: Option<Result<Stream, ConnectionError>>
                        match result {
                            Some(Ok(_stream)) => {
                                // server 端发来的 inbound stream，暂存或忽略
                                // （M2 TCP proxy 会用到）
                            }
                            None => break, // connection closed (EOF)
                            Some(Err(_)) => break,
                        }
                    }
                }
            }
        });

        YamuxClientConnection { open_tx, task }
    }

    /// 开一个新的 outbound stream（给 server 用）
    pub async fn open_stream(&mut self) -> LinkerResult<YamuxStream> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver task gone".into()))?;
        let stream = rx
            .await
            .map_err(|_| LinkerError::Yamux("driver task dropped".into()))?
            .map_err(yamux_err)?;
        Ok(YamuxStream::new(stream))
    }

    pub async fn close(self) {
        // open_tx drop -> channel closed -> driver task exits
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
