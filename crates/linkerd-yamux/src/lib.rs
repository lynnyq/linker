//! linkerd-yamux — 多路复用封装（支持 TLS + 纯 TCP）
//!
//! yamux 0.13 Connection 不是 Future，必须持续 poll 才能驱动底层 IO。
//! 本 crate 每个 Connection spawn 一个后台 IO driver task。
//!
//! 支持任意 `AsyncRead + AsyncWrite + Unpin + Send + 'static` 的底层 stream:
//!   - 纯 TCP: TcpStream
//!   - TLS client: tokio_rustls::client::TlsStream<TcpStream>
//!   - TLS server: tokio_rustls::server::TlsStream<TcpStream>
//!
//! 使用 `YamuxServerConnection::new(stream)` / `YamuxClientConnection::new(stream)` 即可。

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::io::{AsyncRead, AsyncWrite};
use tokio::io::{AsyncRead as TokioAsyncRead, AsyncWrite as TokioAsyncWrite, ReadBuf};
use tokio::sync::mpsc;
use yamux::{Config, Connection, Mode, Stream};

use linkerd_core::{LinkerError, LinkerResult};

// ================================================================
// TokioIo: Tokio stream → futures AsyncRead/AsyncWrite (yamux 需要)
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
// YamuxStream: yamux::Stream → Tokio AsyncRead/AsyncWrite
// ================================================================

pub struct YamuxStream {
    inner: Stream,
}

impl YamuxStream {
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
        // 直接把 ReadBuf 的剩余空间交给 yamux 填充。
        // 旧实现每次 read 都 vec![0u8; remaining] 再 memcpy 一遍，
        // 大吞吐下等于每 64KB 多一次 malloc + 一次零初始化 + 一次 memcpy。
        let unfilled = buf.initialize_unfilled();
        match Pin::new(&mut self.inner).poll_read(cx, unfilled) {
            Poll::Ready(Ok(n)) => {
                buf.advance(n);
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
    // 放大并发 stream 上限: 默认 256 → 4096
    // 单 client 可能同时有 TCP/HTTP/STCP/UDP 多条代理，每条代理又有多路外部连接
    // yamux 每个 stream 控制块开销极小（约几十字节），4096 完全可控
    cfg.set_max_num_streams(4096);
    // 放大帧尺寸: 默认 16KB → 256KB，减少帧头开销 (每帧 12 字节头)
    // 跨境/高延迟链路上大帧对吞吐影响显著
    cfg.set_split_send_size(256 * 1024);
    // 去掉连接级接收窗口上限 → yamux 自动根据 BDP 调优每个 stream 的窗口
    // 默认 1 GiB 对高 BDP 路径可能不够，None = 不限制 (但每个 stream 仍有 2x BDP 软上限防 DoS)
    cfg.set_max_connection_receive_window(None);
    cfg
}

fn yamux_err(e: yamux::ConnectionError) -> LinkerError {
    LinkerError::Yamux(e.to_string())
}

type OpenResponse = Result<YamuxStream, yamux::ConnectionError>;
type DriverHandles = (
    mpsc::Receiver<LinkerResult<YamuxStream>>,
    mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>>,
    mpsc::Sender<()>,
    tokio::task::JoinHandle<()>,
);

fn spawn_driver<S>(yamux_conn: Connection<TokioIo<S>>) -> DriverHandles
where
    S: TokioAsyncRead + TokioAsyncWrite + Unpin + Send + 'static,
{
    let (inbound_tx, inbound_rx) = mpsc::channel(64);
    let (open_tx, mut open_rx) = mpsc::channel::<tokio::sync::oneshot::Sender<OpenResponse>>(64);
    let (close_tx, mut close_rx) = mpsc::channel(1);

    let task = tokio::spawn(async move {
        use futures::future::poll_fn;
        let mut conn = yamux_conn;
        loop {
            tokio::select! {
                Some(()) = close_rx.recv() => {
                    // poll_close 会持续写出关闭前排队的帧，而不是直接丢弃 socket。
                    let _ = poll_fn(|cx| conn.poll_close(cx)).await;
                    break;
                }
                Some(tx) = open_rx.recv() => {
                    let res = poll_fn(|cx| conn.poll_new_outbound(cx))
                        .await
                        .map(YamuxStream::from_raw);
                    let _ = tx.send(res);
                }
                result = poll_fn(|cx| conn.poll_next_inbound(cx)) => {
                    match result {
                        Some(Ok(stream)) => {
                            if inbound_tx.send(Ok(YamuxStream::from_raw(stream))).await.is_err() {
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

    (inbound_rx, open_tx, close_tx, task)
}

// ================================================================
// Server / Client — 泛型化：支持任意 TLS 或非 TLS stream
// ================================================================

pub struct YamuxServerConnection {
    inbound_rx: mpsc::Receiver<LinkerResult<YamuxStream>>,
    open_tx: mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>>,
    close_tx: mpsc::Sender<()>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl YamuxServerConnection {
    pub fn new<S>(stream: S) -> Self
    where
        S: TokioAsyncRead + TokioAsyncWrite + Unpin + Send + 'static,
    {
        let yamux_conn = Connection::new(TokioIo::new(stream), default_config(), Mode::Server);
        let (inbound_rx, open_tx, close_tx, task) = spawn_driver(yamux_conn);
        YamuxServerConnection { inbound_rx, open_tx, close_tx, task: Some(task) }
    }

    pub fn open_tx(&self) -> mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>> {
        self.open_tx.clone()
    }

    pub async fn accept_stream(&mut self) -> LinkerResult<YamuxStream> {
        self.inbound_rx
            .recv()
            .await
            .ok_or_else(|| LinkerError::Yamux("connection closed".into()))?
    }

    pub async fn open_stream(&mut self) -> LinkerResult<YamuxStream> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver gone".into()))?;
        let stream = rx
            .await
            .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
            .map_err(yamux_err)?;
        Ok(stream)
    }

    pub async fn close(mut self) {
        let _ = self.close_tx.send(()).await;
        if let Some(mut task) = self.task.take() {
            if tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
    }
}

impl Drop for YamuxServerConnection {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

pub struct YamuxClientConnection {
    inbound_rx: mpsc::Receiver<LinkerResult<YamuxStream>>,
    open_tx: mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>>,
    close_tx: mpsc::Sender<()>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl YamuxClientConnection {
    pub fn new<S>(stream: S) -> Self
    where
        S: TokioAsyncRead + TokioAsyncWrite + Unpin + Send + 'static,
    {
        let yamux_conn = Connection::new(TokioIo::new(stream), default_config(), Mode::Client);
        let (inbound_rx, open_tx, close_tx, task) = spawn_driver(yamux_conn);
        YamuxClientConnection { inbound_rx, open_tx, close_tx, task: Some(task) }
    }

    pub fn open_tx(&self) -> mpsc::Sender<tokio::sync::oneshot::Sender<OpenResponse>> {
        self.open_tx.clone()
    }

    pub async fn accept_stream(&mut self) -> LinkerResult<YamuxStream> {
        self.inbound_rx
            .recv()
            .await
            .ok_or_else(|| LinkerError::Yamux("connection closed".into()))?
    }

    pub async fn open_stream(&mut self) -> LinkerResult<YamuxStream> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.open_tx.send(tx).await.map_err(|_| LinkerError::Yamux("driver gone".into()))?;
        let stream = rx
            .await
            .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
            .map_err(yamux_err)?;
        Ok(stream)
    }

    pub async fn close(mut self) {
        let _ = self.close_tx.send(()).await;
        if let Some(mut task) = self.task.take() {
            if tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
    }
}

impl Drop for YamuxClientConnection {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

// ---- Helper entry points ----

pub fn server_from_stream<S>(stream: S) -> YamuxServerConnection
where
    S: TokioAsyncRead + TokioAsyncWrite + Unpin + Send + 'static,
{
    YamuxServerConnection::new(stream)
}

pub fn client_from_stream<S>(stream: S) -> YamuxClientConnection
where
    S: TokioAsyncRead + TokioAsyncWrite + Unpin + Send + 'static,
{
    YamuxClientConnection::new(stream)
}

// ---- Test helpers ----
#[allow(dead_code)]
fn _assert_traits<
    S: TokioAsyncRead + TokioAsyncWrite + Unpin + Send + 'static,
    Fut: Future<Output = ()> + Send,
>() {
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_client_open_server_accept() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut server = YamuxServerConnection::new(stream);
            server.accept_stream().await.unwrap()
        });

        let client_tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut client = YamuxClientConnection::new(client_tcp);

        let mut c = client.open_stream().await.unwrap();
        c.write_all(b"HELLO").await.unwrap();

        let mut s = server_task.await.unwrap();
        let mut buf = [0u8; 5];
        let n =
            tokio::time::timeout(Duration::from_secs(2), s.read(&mut buf)).await.unwrap().unwrap();
        assert_eq!(&buf[..n], b"HELLO");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_drop_server_closes_underlying_stream() {
        let (server_io, mut peer) = tokio::io::duplex(1024);
        let server = YamuxServerConnection::new(server_io);
        drop(server);

        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(1), peer.read(&mut buf))
            .await
            .expect("dropping server should close the driver")
            .unwrap();
        assert_eq!(n, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_client_close_shuts_down_underlying_stream() {
        // close() 走 poll_close 驱动，既不能一直挂住，也必须真正关掉底层流
        let (client_io, mut peer) = tokio::io::duplex(4096);
        let client = YamuxClientConnection::new(client_io);
        tokio::time::timeout(Duration::from_secs(3), client.close())
            .await
            .expect("close should finish instead of hanging");

        // 底层流应先收到 GoAway 帧（说明走了 graceful close），再到达 EOF
        let mut received = Vec::new();
        let read = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::io::AsyncReadExt::read_to_end(&mut peer, &mut received),
        )
        .await
        .expect("underlying stream should reach EOF after close")
        .unwrap();
        assert!(read > 0, "close 必须刷出 GoAway 后再关闭，而不是直接丢弃连接");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_drop_client_closes_underlying_stream() {
        let (client_io, mut peer) = tokio::io::duplex(1024);
        let client = YamuxClientConnection::new(client_io);
        drop(client);

        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(1), peer.read(&mut buf))
            .await
            .expect("dropping client should close the driver")
            .unwrap();
        assert_eq!(n, 0);
    }
}

#[cfg(test)]
mod drop_reopen_tests {
    use std::time::Duration;

    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// XTCP 回退 relay 的真实模式：
    /// server 在 s1 上完成一次往返 → drop s1（客户端仍持有 s1）→ 再开 s2 并完成往返。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reopen_after_drop_while_peer_holds() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let client_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut client = YamuxClientConnection::new(stream);
            let mut keep = Vec::new();
            for round in 0..2 {
                let mut s = match client.accept_stream().await {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("[client] accept round {round} failed: {e}");
                        return;
                    }
                };
                let mut buf = [0u8; 5];
                if let Err(e) = s.read_exact(&mut buf).await {
                    eprintln!("[client] read round {round} failed: {e}");
                    return;
                }
                eprintln!("[client] round {round} read {:?}", buf);
                let _ = s.write_all(&buf).await;
                let _ = s.flush().await;
                // 保持流存活（模拟 owner 侧还在等后续消息）
                keep.push(s);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            eprintln!("[client] keep alive = {}", keep.len());
        });

        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let server = YamuxServerConnection::new(tcp);
        for round in 0..2u8 {
            let (tx, rx) = tokio::sync::oneshot::channel();
            server.open_tx().send(tx).await.unwrap();
            let mut s = rx.await.unwrap().unwrap();
            let payload = [b'A' + round; 5];
            s.write_all(&payload).await.unwrap();
            s.flush().await.unwrap();
            let mut buf = [0u8; 5];
            tokio::time::timeout(Duration::from_secs(3), s.read_exact(&mut buf))
                .await
                .unwrap_or_else(|_| panic!("round {round} read timed out"))
                .unwrap_or_else(|e| panic!("round {round} read failed: {e}"));
            assert_eq!(buf, payload);
            drop(s);
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        client_task.abort();
    }
}
