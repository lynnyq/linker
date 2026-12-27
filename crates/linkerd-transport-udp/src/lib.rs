//! linkerd-transport-udp —— 在 UDP 之上提供一条可靠、有序的字节流。
//!
//! 目标：在保留现有 TCP 隧道的前提下，为 client↔server 这段跨境链路提供可切换的
//! UDP 传输（高丢包链路下 TCP 会被 cwnd/RTO 压死）。
//!
//! 分层：
//! ```text
//! yamux / TLS / framed 握手     ← 完全复用，零改动（本 crate 只产出 AsyncRead+AsyncWrite）
//!         │
//!   UdpStream（本 crate）
//!     ├─ packet.rs   36 字节头编解码
//!     ├─ reliable.rs 选择性重传 + 接收窗口流控 + RTT/RTO 估计
//!     ├─ fec.rs      分组 XOR 冗余（GF(2^8) 纠删码，可恢复多丢包）
//!     ├─ pacing.rs   基于交付速率的发送节奏（不把丢包当拥塞信号）
//!     └─ stream.rs   会话状态机 + AsyncRead/AsyncWrite 适配
//!         │
//!      UDP socket
//! ```
//!
//! 用法：
//! ```no_run
//! # async fn demo() -> linkerd_core::LinkerResult<()> {
//! let cfg = linkerd_transport_udp::UdpTransportConfig::default();
//! let peer: std::net::SocketAddr = "1.2.3.4:7000".parse().unwrap();
//! let stream = linkerd_transport_udp::connect(peer, cfg).await?;
//! // stream: AsyncRead + AsyncWrite + Unpin + Send + 'static，可直接交给 yamux
//! let _ = stream;
//! # Ok(()) }
//! ```

pub mod fec;
pub mod pacing;
pub mod packet;
pub mod reliable;
pub mod stream;

pub use fec::FecReceiver;
pub use stream::UdpStream;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

pub use linkerd_core::{LinkerError, LinkerResult};
use packet::{HEADER_LEN, Header, PacketType};

/// 单个 UDP 会话的接收/发送队列长度
const INBOUND_QUEUE: usize = 256;
/// 解复用表里单个会话的收包队列
const SESSION_QUEUE: usize = 256;
/// 解复用表容量上限（防御性）
const MAX_SESSIONS: usize = 1024;

static CONN_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

/// UDP 传输层运行参数（由 `[transport.udp]` 配置转换而来）
#[derive(Debug, Clone)]
pub struct UdpTransportConfig {
    /// 单包 MTU，默认 1200（规避 PPPoE/VPN 的 PMTU 黑洞）
    pub mtu: u16,
    /// 接收窗口字节数，默认 4 MiB
    pub window: u32,
    /// 保活间隔，默认 15s
    pub keepalive_ms: u64,
    /// 空闲回收时间，默认 keepalive×4（不小于 30s）
    pub idle_timeout_ms: u64,
    /// 握手超时，默认 5s
    pub handshake_timeout_ms: u64,
    /// FEC 配置
    pub fec: FecSettings,
    /// pacing 配置
    pub pacing: PacingSettings,
}

#[derive(Debug, Clone, Copy)]
pub struct FecSettings {
    pub enabled: bool,
    pub data_shards: usize,
    pub parity_shards: usize,
    pub adaptive: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct PacingSettings {
    pub enabled: bool,
    pub max_rate_mbps: u32,
    pub gain: f64,
}

impl Default for UdpTransportConfig {
    fn default() -> Self {
        UdpTransportConfig {
            mtu: 1200,
            window: 4 * 1024 * 1024,
            keepalive_ms: 15_000,
            idle_timeout_ms: 60_000,
            handshake_timeout_ms: 5_000,
            fec: FecSettings { enabled: false, data_shards: 8, parity_shards: 2, adaptive: true },
            pacing: PacingSettings { enabled: false, max_rate_mbps: 100, gain: 1.25 },
        }
    }
}

impl UdpTransportConfig {
    /// 单个 DATA 包能承载的字节数
    pub fn payload_max(&self) -> usize {
        (self.mtu as usize).saturating_sub(HEADER_LEN).max(64)
    }

    pub fn validate(&self) -> LinkerResult<()> {
        if !(576..=1500).contains(&self.mtu) {
            return Err(LinkerError::Config(format!(
                "transport.udp.mtu out of range: {}",
                self.mtu
            )));
        }
        if (self.window as usize) < 64 * 1024 {
            return Err(LinkerError::Config(format!(
                "transport.udp.window too small: {} (min 65536)",
                self.window
            )));
        }
        if self.fec.data_shards == 0 || self.fec.parity_shards >= self.fec.data_shards {
            return Err(LinkerError::Config(format!(
                "transport.udp.fec requires parity_shards < data_shards (got {}/{})",
                self.fec.parity_shards, self.fec.data_shards
            )));
        }
        if self.pacing.gain <= 0.0 {
            return Err(LinkerError::Config("transport.udp.pacing.gain must be > 0".into()));
        }
        if self.pacing.max_rate_mbps == 0 {
            return Err(LinkerError::Config(
                "transport.udp.pacing.max_rate_mbps must be > 0".into(),
            ));
        }
        Ok(())
    }
}

impl From<&linkerd_config::UdpOptions> for UdpTransportConfig {
    fn from(o: &linkerd_config::UdpOptions) -> Self {
        let keepalive_ms = o.keepalive_ms;
        UdpTransportConfig {
            mtu: o.mtu,
            window: o.window,
            keepalive_ms,
            idle_timeout_ms: (keepalive_ms * 4).max(30_000),
            handshake_timeout_ms: o.handshake_timeout_ms,
            fec: FecSettings {
                enabled: o.fec.enabled,
                data_shards: o.fec.data_shards as usize,
                parity_shards: o.fec.parity_shards as usize,
                adaptive: o.fec.adaptive,
            },
            pacing: PacingSettings {
                enabled: o.pacing.enabled,
                max_rate_mbps: o.pacing.max_rate_mbps,
                gain: o.pacing.gain,
            },
        }
    }
}

/// 客户端：建立一条可靠流（SYN 握手 + 超时）
pub async fn connect(peer: SocketAddr, cfg: UdpTransportConfig) -> LinkerResult<UdpStream> {
    cfg.validate()?;
    let socket = Arc::new(UdpSocket::bind(("0.0.0.0", 0)).await?);
    connect_on(socket, peer, cfg).await
}

/// 在**已有 socket** 上建立可靠流（XTCP 打洞后的 UDP socket 直接复用）
pub async fn connect_on(
    socket: Arc<UdpSocket>,
    peer: SocketAddr,
    cfg: UdpTransportConfig,
) -> LinkerResult<UdpStream> {
    cfg.validate()?;
    let conn_id = next_conn_id();

    let (in_tx, in_rx) = mpsc::channel::<Bytes>(INBOUND_QUEUE);
    let reader_socket = socket.clone();
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; 2048];
        loop {
            match reader_socket.recv_from(&mut buf).await {
                Ok((n, from)) if from == peer => {
                    if in_tx.send(Bytes::copy_from_slice(&buf[..n])).await.is_err() {
                        break;
                    }
                }
                Ok(_) => {}
                Err(e) => {
                    debug!(error = %e, "udp client recv error");
                    break;
                }
            }
        }
    });

    let (established_tx, established_rx) = oneshot::channel();
    let (stream, driver) = stream::spawn_session(stream::SessionArgs {
        socket: socket.clone(),
        peer,
        conn_id,
        cfg: cfg.clone(),
        is_server: false,
        inbound: in_rx,
        established_tx: Some(established_tx),
        reader_task: Some(reader),
    });

    let timeout = Duration::from_millis(cfg.handshake_timeout_ms);
    match tokio::time::timeout(timeout, established_rx).await {
        Ok(Ok(Ok(()))) => {
            metrics::counter!("linkerd_transport_udp_sessions_total", "role" => "client")
                .increment(1);
            info!(peer = %peer, conn_id, "udp session established (injected socket)");
            drop(driver);
            Ok(stream)
        }
        Ok(Ok(Err(e))) => Err(e),
        Ok(Err(_)) => Err(LinkerError::Connection("udp session closed during handshake".into())),
        Err(_) => Err(LinkerError::Connection(format!(
            "udp handshake timeout after {}ms",
            cfg.handshake_timeout_ms
        ))),
    }
}

/// 在**已有 socket** 上接受来自 `peer` 的可靠流（XTCP owner 侧）
///
/// 会先等到对端的 SYN 包确定 conn_id，再把该包交给会话状态机。
pub async fn accept_from(
    socket: Arc<UdpSocket>,
    peer: SocketAddr,
    cfg: UdpTransportConfig,
) -> LinkerResult<UdpStream> {
    cfg.validate()?;
    let mut buf = vec![0u8; 2048];
    let wait = Duration::from_millis(cfg.handshake_timeout_ms);

    let (conn_id, first) = tokio::time::timeout(wait, async {
        loop {
            let (n, from) = socket.recv_from(&mut buf).await?;
            if from != peer || n < HEADER_LEN {
                continue;
            }
            let Ok((hdr, _)) = Header::decode(&buf[..n]) else { continue };
            if hdr.packet_type != PacketType::Syn || hdr.conn_id == 0 {
                continue;
            }
            return Ok::<_, std::io::Error>((hdr.conn_id, Bytes::copy_from_slice(&buf[..n])));
        }
    })
    .await
    .map_err(|_| LinkerError::Connection("udp accept: SYN timeout".into()))??;

    let (in_tx, in_rx) = mpsc::channel::<Bytes>(SESSION_QUEUE);
    let reader_socket = socket.clone();
    let reader_tx = in_tx.clone();
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; 2048];
        loop {
            match reader_socket.recv_from(&mut buf).await {
                Ok((n, from)) if from == peer => {
                    if reader_tx.send(Bytes::copy_from_slice(&buf[..n])).await.is_err() {
                        break;
                    }
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
    });
    let _ = in_tx.try_send(first);

    let (established_tx, established_rx) = oneshot::channel();
    let (stream, driver) = stream::spawn_session(stream::SessionArgs {
        socket,
        peer,
        conn_id,
        cfg: cfg.clone(),
        is_server: true,
        inbound: in_rx,
        established_tx: Some(established_tx),
        reader_task: Some(reader),
    });

    match tokio::time::timeout(wait, established_rx).await {
        Ok(Ok(Ok(()))) => {
            metrics::counter!("linkerd_transport_udp_sessions_total", "role" => "server")
                .increment(1);
            info!(peer = %peer, conn_id, "udp session accepted (injected socket)");
            drop(driver);
            Ok(stream)
        }
        Ok(Ok(Err(e))) => Err(e),
        Ok(Err(_)) => Err(LinkerError::Connection("udp session closed during handshake".into())),
        Err(_) => Err(LinkerError::Connection("udp accept handshake timeout".into())),
    }
}

/// 服务端：单 socket 多会话（按 conn_id 解复用）
pub struct UdpListener {
    local: SocketAddr,
    cfg: UdpTransportConfig,
    sessions: Arc<Mutex<HashMap<u64, mpsc::Sender<Bytes>>>>,
    accept_rx: mpsc::Receiver<(UdpStream, SocketAddr)>,
    task: JoinHandle<()>,
}

impl UdpListener {
    /// 绑定 UDP 端口（需要在 tokio runtime 上下文中调用）
    pub fn bind(addr: SocketAddr, cfg: UdpTransportConfig) -> LinkerResult<Self> {
        cfg.validate()?;
        let std_sock = std::net::UdpSocket::bind(addr)?;
        std_sock.set_nonblocking(true)?;
        let socket = Arc::new(UdpSocket::from_std(std_sock)?);
        let local = socket.local_addr()?;

        let sessions: Arc<Mutex<HashMap<u64, mpsc::Sender<Bytes>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let (accept_tx, accept_rx) = mpsc::channel(64);

        let task =
            tokio::spawn(dispatch_loop(socket, local, cfg.clone(), sessions.clone(), accept_tx));

        info!(bind = %local, "udp listener started");
        Ok(UdpListener { local, cfg, sessions, accept_rx, task })
    }

    /// 用外部已有的 socket 起 listener（例如打洞后的 socket）
    pub fn with_socket(socket: Arc<UdpSocket>, cfg: UdpTransportConfig) -> LinkerResult<Self> {
        cfg.validate()?;
        let local = socket.local_addr()?;
        let sessions: Arc<Mutex<HashMap<u64, mpsc::Sender<Bytes>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let (accept_tx, accept_rx) = mpsc::channel(64);
        let task =
            tokio::spawn(dispatch_loop(socket, local, cfg.clone(), sessions.clone(), accept_tx));
        info!(bind = %local, "udp listener started (injected socket)");
        Ok(UdpListener { local, cfg, sessions, accept_rx, task })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    pub fn config(&self) -> &UdpTransportConfig {
        &self.cfg
    }

    /// 等待一个已完成握手的会话
    pub async fn accept(&mut self) -> LinkerResult<(UdpStream, SocketAddr)> {
        self.accept_rx
            .recv()
            .await
            .ok_or_else(|| LinkerError::Connection("udp listener closed".into()))
    }

    /// 当前活跃会话数
    pub async fn session_count(&self) -> usize {
        self.sessions.lock().await.len()
    }
}

impl Drop for UdpListener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn dispatch_loop(
    socket: Arc<UdpSocket>,
    local: SocketAddr,
    cfg: UdpTransportConfig,
    sessions: Arc<Mutex<HashMap<u64, mpsc::Sender<Bytes>>>>,
    accept_tx: mpsc::Sender<(UdpStream, SocketAddr)>,
) {
    let mut buf = vec![0u8; 2048];
    loop {
        let (n, peer) = match socket.recv_from(&mut buf).await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "udp listener recv error");
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            }
        };
        if n < HEADER_LEN {
            continue;
        }
        let pkt = Bytes::copy_from_slice(&buf[..n]);
        let Ok((hdr, _)) = Header::decode(&pkt) else { continue };
        if hdr.conn_id == 0 {
            continue;
        }

        let existing = { sessions.lock().await.get(&hdr.conn_id).cloned() };
        if let Some(tx) = existing {
            let _ = tx.try_send(pkt);
            continue;
        }
        // 只对 SYN 新建会话，避免被伪造包打爆
        if hdr.packet_type != PacketType::Syn {
            continue;
        }
        if sessions.lock().await.len() >= MAX_SESSIONS {
            warn!("udp listener session table full, dropping SYN");
            continue;
        }

        let (in_tx, in_rx) = mpsc::channel::<Bytes>(SESSION_QUEUE);
        let (established_tx, established_rx) = oneshot::channel();
        let (stream, driver) = stream::spawn_session(stream::SessionArgs {
            socket: socket.clone(),
            peer,
            conn_id: hdr.conn_id,
            cfg: cfg.clone(),
            is_server: true,
            inbound: in_rx,
            established_tx: Some(established_tx),
            reader_task: None,
        });
        sessions.lock().await.insert(hdr.conn_id, in_tx.clone());
        if in_tx.try_send(pkt).is_err() {
            debug!(conn_id = hdr.conn_id, "udp session inbox full at accept");
        }

        let sessions_for_task = sessions.clone();
        let conn_id = hdr.conn_id;
        let accept_tx = accept_tx.clone();
        tokio::spawn(async move {
            match established_rx.await {
                Ok(Ok(())) => {
                    metrics::counter!("linkerd_transport_udp_sessions_total", "role" => "server")
                        .increment(1);
                    info!(peer = %peer, conn_id, bind = %local, "udp session accepted");
                    if accept_tx.send((stream, peer)).await.is_err() {
                        debug!("udp accept channel closed");
                    }
                }
                _ => {
                    debug!(peer = %peer, conn_id, "udp handshake failed");
                }
            }
            let _ = driver.await;
            sessions_for_task.lock().await.remove(&conn_id);
            debug!(conn_id, "udp session released");
        });
    }
}

fn next_conn_id() -> u64 {
    let mut id = rand::random::<u64>() ^ CONN_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    if id == 0 {
        id = 1;
    }
    id
}

/// 会话内相对时间（毫秒），用于包头 timestamp 字段
pub(crate) fn elapsed_ms(start: Instant, now: Instant) -> u32 {
    now.saturating_duration_since(start).as_millis() as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_stream_drop_cleans_up_client_reader() {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let peer = socket.local_addr().unwrap();
        let (_in_tx, in_rx) = mpsc::channel(1);
        let reader = tokio::spawn(std::future::pending::<()>());
        let reader_handle = reader.abort_handle();
        let (stream, driver) = stream::spawn_session(stream::SessionArgs {
            socket,
            peer,
            conn_id: 1,
            cfg: UdpTransportConfig { handshake_timeout_ms: 500, ..UdpTransportConfig::default() },
            is_server: false,
            inbound: in_rx,
            established_tx: None,
            reader_task: Some(reader),
        });

        drop(stream);
        tokio::time::timeout(Duration::from_secs(2), async {
            while !reader_handle.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reader task should be cleaned up when its session ends");
        let _ = driver.await;
    }

    #[test]
    fn test_default_config_valid() {
        UdpTransportConfig::default().validate().expect("default config should be valid");
    }

    #[test]
    fn test_payload_max() {
        assert_eq!(UdpTransportConfig::default().payload_max(), 1200 - HEADER_LEN);
    }

    #[test]
    fn test_invalid_mtu() {
        let cfg = UdpTransportConfig { mtu: 100, ..Default::default() };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn test_invalid_fec() {
        let mut cfg = UdpTransportConfig::default();
        cfg.fec.parity_shards = 8;
        cfg.fec.data_shards = 4;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn test_invalid_window() {
        let cfg = UdpTransportConfig { window: 1024, ..Default::default() };
        assert!(cfg.validate().is_err());
    }
}

#[cfg(test)]
mod injected_socket_tests {
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UdpSocket;

    use super::*;

    /// XTCP 的核心假设：同一个 UDP socket 既能打洞又能承载可靠流。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn connect_on_and_accept_from_share_socket() {
        let a = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let b = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let addr_a = a.local_addr().unwrap();
        let addr_b = b.local_addr().unwrap();

        let cfg = UdpTransportConfig::default();
        let accept = tokio::spawn({
            let cfg = cfg.clone();
            async move { accept_from(b, addr_a, cfg).await }
        });

        // 模拟打洞包（会被 accept_from 忽略，只有 SYN 才建流）
        let _ = a.send_to(b"LNKPtoken", addr_b).await;

        let mut client = connect_on(a, addr_b, cfg).await.expect("connect_on failed");
        let mut server = accept.await.unwrap().expect("accept_from failed");

        client.write_all(b"HELLO").await.unwrap();
        client.flush().await.unwrap();
        let mut buf = [0u8; 5];
        tokio::time::timeout(Duration::from_secs(5), server.read_exact(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf, b"HELLO");

        server.write_all(b"WORLD").await.unwrap();
        server.flush().await.unwrap();
        let mut buf2 = [0u8; 5];
        tokio::time::timeout(Duration::from_secs(5), client.read_exact(&mut buf2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf2, b"WORLD");
    }
}
