//! linkerd-proxy-socks — SOCKS5 代理实现（Client 侧监听）
//!
//! 工作流：
//!   本地应用 (curl/浏览器)
//!     → TCP connect Client SOCKS listener (默认 127.0.0.1:1080)
//!     → Client 解析 SOCKS5 握手 + CONNECT 请求 → 拿到目标 addr:port
//!     → Client 开 yamux outbound stream + 发 SocksRequest
//!     → Server 收到 SocksRequest → TCP connect 目标 addr:port
//!     → Server 回 SocksResponse(success=true)
//!     → Client 给本地应用回 SOCKS5 reply
//!     → 双方 relay yamux stream ↔ 目标 TCP 连接
//!
//! SOCKS5 协议在 Client 侧完整处理（版本协商/认证/CONNECT），
//! Server 不感知 SOCKS 协议本身，只处理解析好的目标地址。
//!
//! 安全性：
//!   - 默认绑定 127.0.0.1:1080，只允许本机应用访问
//!   - 可以配置 SOCKS 用户名/密码认证（可选）

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{Message, SocksRequest, SocksResponse};
use linkerd_proxy_tcp::relay_with_stats;
use linkerd_yamux::YamuxStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

/// Client 开 yamux stream 的请求通道（和 linkerd-yamux 保持一致的类型别名）
pub type OpenSender =
    mpsc::Sender<tokio::sync::oneshot::Sender<Result<YamuxStream, yamux::ConnectionError>>>;

/// 当前活跃会话的句柄：开流通道 + 本会话的统计键
///
/// 本地 listener 在进程内只启动一次；重连时由新会话刷新这个槽位，
/// 避免旧会话断开后 listener 继续用已失效的 open_tx。
#[derive(Clone)]
pub struct SessionHandle {
    pub open_tx: OpenSender,
    pub stats_key: String,
}

pub type SharedOpenSender = Arc<Mutex<Option<SessionHandle>>>;

/// 新建一个空的共享槽位
pub fn shared_open_sender() -> SharedOpenSender {
    Arc::new(Mutex::new(None))
}

/// SOCKS 握手（协商 + 认证 + 请求解析）整体超时
const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

static CONN_COUNTER: AtomicU64 = AtomicU64::new(0);

// ============================================================================
// SOCKS5 协议常量
// ============================================================================

const SOCKS_VERSION: u8 = 0x05;

// 认证方法
const AUTH_NO_AUTH: u8 = 0x00;
const AUTH_USER_PASS: u8 = 0x02;
const AUTH_NONE_ACCEPTABLE: u8 = 0xFF;

// SOCKS 命令
const CMD_CONNECT: u8 = 0x01;

// SOCKS 地址类型
const ADDR_IPV4: u8 = 0x01;
const ADDR_DOMAIN: u8 = 0x03;
const ADDR_IPV6: u8 = 0x04;

/// SOCKS reply 状态
#[allow(dead_code)]
const REPLY_SUCCESS: u8 = 0x00;
#[allow(dead_code)]
const REPLY_GENERAL_FAILURE: u8 = 0x01;
#[allow(dead_code)]
const REPLY_CONN_NOT_ALLOWED: u8 = 0x02;
#[allow(dead_code)]
const REPLY_NETWORK_UNREACHABLE: u8 = 0x03;
#[allow(dead_code)]
const REPLY_HOST_UNREACHABLE: u8 = 0x04;
#[allow(dead_code)]
const REPLY_CONN_REFUSED: u8 = 0x05;
#[allow(dead_code)]
const REPLY_TTL_EXPIRED: u8 = 0x06;
#[allow(dead_code)]
const REPLY_CMD_NOT_SUPPORTED: u8 = 0x07;
#[allow(dead_code)]
const REPLY_ADDR_TYPE_NOT_SUPPORTED: u8 = 0x08;

// ============================================================================
// SOCKS5 Listener 主循环
// ============================================================================

/// SOCKS5 代理配置
#[derive(Clone, Debug)]
pub struct SocksConfig {
    pub bind_addr: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl Default for SocksConfig {
    fn default() -> Self {
        SocksConfig { bind_addr: "127.0.0.1:1080".to_string(), username: None, password: None }
    }
}

/// 启动 SOCKS5 代理 listener（进程生命周期内只调用一次）
///
/// `opener` 指向当前活跃会话的 open_tx；会话重连时由上层刷新，listener 不重启。
pub async fn start_socks_proxy(
    config: SocksConfig,
    opener: SharedOpenSender,
    proxy_name: String,
    stats: Option<DashboardState>,
) -> LinkerResult<()> {
    let listener = TcpListener::bind(&config.bind_addr).await?;
    let addr = listener.local_addr()?;
    info!("SOCKS5 proxy listening on {addr} (proxy={proxy_name})");

    // 连接上限 2048
    let conn_limit = Arc::new(tokio::sync::Semaphore::new(2048));

    loop {
        let (client_stream, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                warn!("SOCKS accept error: {e}");
                continue;
            }
        };
        // SOCKS listener accept: 本地应用 ↔ yamux
        // TCP 缓冲区交给内核自动调优（tcp_rmem/tcp_wmem），不要硬钉 SO_SNDBUF/SO_RCVBUF
        let _ = client_stream.set_nodelay(true);

        let permit = match conn_limit.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                warn!(peer = %peer, "SOCKS connection limit reached, dropping");
                continue;
            }
        };

        let opener = opener.clone();
        let config = config.clone();
        let proxy_name = proxy_name.clone();
        let stats = stats.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) =
                handle_socks_client(client_stream, opener, config, proxy_name, stats).await
            {
                warn!("SOCKS client handler error: {e}");
            }
        });
    }
}

// ============================================================================
// SOCKS5 握手 + CONNECT 处理
// ============================================================================

async fn handle_socks_client(
    mut client: tokio::net::TcpStream,
    opener: SharedOpenSender,
    config: SocksConfig,
    proxy_name: String,
    stats: Option<DashboardState>,
) -> LinkerResult<()> {
    // ---- Phase 1+2: SOCKS5 握手（协商 + 认证 + CONNECT 请求），整体超时 ----
    enum Handshake {
        Connect(String, u16),
        CmdNotSupported,
        AddrTypeNotSupported,
        Eof,
    }

    let handshake = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let (need_auth, method) = negotiate_auth(&mut client, &config).await?;
        if need_auth && method == AUTH_USER_PASS {
            do_username_password_auth(&mut client, &config).await?;
        }
        match parse_connect_request(&mut client).await {
            Ok((addr, port)) => Ok(Handshake::Connect(addr, port)),
            Err(ParseError::CmdNotSupported) => Ok(Handshake::CmdNotSupported),
            Err(ParseError::AddrTypeNotSupported) => Ok(Handshake::AddrTypeNotSupported),
            Err(ParseError::Eof) => Ok(Handshake::Eof),
            Err(ParseError::Io(e)) => Err(LinkerError::from(e)),
        }
    })
    .await
    .map_err(|_| LinkerError::Connection("SOCKS handshake timeout".into()))?;

    let (target_addr, target_port) = match handshake {
        Ok(Handshake::Connect(addr, port)) => (addr, port),
        Ok(Handshake::CmdNotSupported) => {
            send_reply(&mut client, REPLY_CMD_NOT_SUPPORTED).await;
            return Ok(());
        }
        Ok(Handshake::AddrTypeNotSupported) => {
            send_reply(&mut client, REPLY_ADDR_TYPE_NOT_SUPPORTED).await;
            return Ok(());
        }
        Ok(Handshake::Eof) => return Ok(()),
        Err(e) => {
            send_reply(&mut client, REPLY_GENERAL_FAILURE).await;
            return Err(e);
        }
    };

    info!(target = format!("{}:{}", target_addr, target_port), "SOCKS CONNECT");

    // ---- Phase 3: 开 yamux outbound + 发 SocksRequest ----
    let connection_id = CONN_COUNTER.fetch_add(1, Ordering::Relaxed) + 1;
    let request = SocksRequest {
        connection_id,
        target_addr: target_addr.clone(),
        target_port: target_port as u32,
        proxy_name,
    };

    // 取当前活跃会话的 open_tx（重连时上层刷新此槽位）
    let handle = {
        let guard = opener.lock().expect("socks opener poisoned");
        guard.clone()
    };
    let Some(SessionHandle { open_tx, stats_key }) = handle else {
        warn!(target = %target_addr, "no active tunnel session, rejecting SOCKS CONNECT");
        send_reply(&mut client, REPLY_GENERAL_FAILURE).await;
        return Ok(());
    };
    let open_tx = open_tx;

    let open_result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let (oneshot_tx, oneshot_rx) = tokio::sync::oneshot::channel();
        open_tx
            .send(oneshot_tx)
            .await
            .map_err(|_| LinkerError::Yamux("yamux driver gone".into()))?;
        oneshot_rx
            .await
            .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
            .map_err(|e| LinkerError::Yamux(e.to_string()))
    })
    .await;

    let yamux_stream: YamuxStream = match open_result {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            send_reply(&mut client, REPLY_GENERAL_FAILURE).await;
            return Err(e);
        }
        Err(_) => {
            send_reply(&mut client, REPLY_GENERAL_FAILURE).await;
            return Err(LinkerError::Yamux("open stream timeout".into()));
        }
    };

    // 发 SocksRequest 给 server
    let mut framed = FramedStream::new(yamux_stream);
    let msg = Message {
        session_id: 0, // SOCKS 请求不关联特定 session 逻辑，但 server 会用当前 session 处理
        payload: Some(Payload::SocksReq(request)),
    };
    framed.send(&msg).await?;

    // 收 SocksResponse
    let resp_msg: Message = match framed.recv().await {
        Ok(m) => m,
        Err(_) => {
            send_reply(&mut client, REPLY_GENERAL_FAILURE).await;
            return Ok(());
        }
    };
    let socks_resp = match resp_msg.payload {
        Some(Payload::SocksResp(r)) => r,
        _ => {
            send_reply(&mut client, REPLY_GENERAL_FAILURE).await;
            return Ok(());
        }
    };

    if !socks_resp.success {
        warn!(target = %target_addr, error = %socks_resp.error, "SOCKS connect failed");
        send_reply(&mut client, REPLY_CONN_REFUSED).await;
        return Ok(());
    }

    // ---- Phase 4: 回 SOCKS5 reply + relay ----
    // 回一个成功 reply（BIND addr 用 0.0.0.0:0，SOCKS5 标准允许）
    let reply = build_reply(REPLY_SUCCESS, "0.0.0.0", 0);
    if client.write_all(&reply).await.is_err() || client.flush().await.is_err() {
        return Ok(());
    }

    // 注意: Client 开的是 yamux outbound stream
    // Client 方向不需要额外写数据来触发 SYN 帧
    let ys = framed.into_inner();

    // relay yamux stream ↔ 本地应用 TCP stream
    match relay_with_stats(ys, client, stats, &stats_key, true).await {
        Ok((ab, ba)) => {
            info!(
                bytes_in = ab,
                bytes_out = ba,
                target = format!("{}:{}", target_addr, target_port),
                "SOCKS relay closed"
            );
        }
        Err(e) if is_peer_disconnect(&e) => {
            debug!(
                error = %e,
                connection_id,
                target = format!("{}:{}", target_addr, target_port),
                "SOCKS relay closed by peer"
            );
        }
        Err(e) => {
            warn!(
                error = %e,
                connection_id,
                target = format!("{}:{}", target_addr, target_port),
                "SOCKS relay error"
            );
        }
    }

    Ok(())
}

// ============================================================================
// SOCKS5 协议辅助函数
// ============================================================================

enum ParseError {
    Eof,
    Io(std::io::Error),
    CmdNotSupported,
    AddrTypeNotSupported,
}

/// SOCKS5 Phase 1: 认证协商
async fn negotiate_auth(
    client: &mut tokio::net::TcpStream,
    config: &SocksConfig,
) -> LinkerResult<(bool, u8)> {
    // 读: version, nmethods, methods[]
    let mut header = [0u8; 2];
    if client.read_exact(&mut header).await.is_err() {
        return Err(linkerd_core::LinkerError::Connection("SOCKS handshake read failed".into()));
    }
    if header[0] != SOCKS_VERSION {
        return Err(linkerd_core::LinkerError::Protocol(format!(
            "unsupported SOCKS version: {}",
            header[0]
        )));
    }
    let nmethods = header[1] as usize;
    if nmethods == 0 || nmethods > 255 {
        return Err(linkerd_core::LinkerError::Protocol("invalid method count".into()));
    }

    let mut methods = vec![0u8; nmethods];
    if client.read_exact(&mut methods).await.is_err() {
        return Err(linkerd_core::LinkerError::Connection("SOCKS methods read failed".into()));
    }

    // 选择认证方法：配置了 password 就必须走用户名/密码认证
    let need_auth = config.password.is_some();
    let chosen_method = if need_auth {
        if methods.contains(&AUTH_USER_PASS) { AUTH_USER_PASS } else { AUTH_NONE_ACCEPTABLE }
    } else {
        if methods.contains(&AUTH_NO_AUTH) { AUTH_NO_AUTH } else { AUTH_NONE_ACCEPTABLE }
    };

    if chosen_method == AUTH_NONE_ACCEPTABLE {
        let _ = client.write_all(&[SOCKS_VERSION, AUTH_NONE_ACCEPTABLE]).await;
        return Err(linkerd_core::LinkerError::Auth("no acceptable auth method".into()));
    }

    client
        .write_all(&[SOCKS_VERSION, chosen_method])
        .await
        .map_err(linkerd_core::LinkerError::from)?;

    Ok((need_auth, chosen_method))
}

/// SOCKS5 用户名/密码认证 (RFC 1929)
async fn do_username_password_auth(
    client: &mut tokio::net::TcpStream,
    config: &SocksConfig,
) -> LinkerResult<()> {
    let mut buf = [0u8; 2];
    if client.read_exact(&mut buf).await.is_err() {
        return Err(linkerd_core::LinkerError::Auth("auth handshake read failed".into()));
    }
    // buf[0] = version (0x01), buf[1] = ulen
    let ulen = buf[1] as usize;
    let mut user = vec![0u8; ulen];
    if client.read_exact(&mut user).await.is_err() {
        return Err(linkerd_core::LinkerError::Auth("username read failed".into()));
    }

    let mut plen_buf = [0u8; 1];
    if client.read_exact(&mut plen_buf).await.is_err() {
        return Err(linkerd_core::LinkerError::Auth("password len read failed".into()));
    }
    let plen = plen_buf[0] as usize;
    let mut pass = vec![0u8; plen];
    if client.read_exact(&mut pass).await.is_err() {
        return Err(linkerd_core::LinkerError::Auth("password read failed".into()));
    }

    let user_str = String::from_utf8_lossy(&user).to_string();
    let pass_str = String::from_utf8_lossy(&pass).to_string();

    // 语义：secret_key 只作为密码；用户名可选（配置了才校验用户名）
    let user_ok = config.username.as_deref().map(|u| u == user_str).unwrap_or(true);
    let pass_ok = config.password.as_deref() == Some(&pass_str);
    let auth_ok = user_ok && pass_ok;

    let reply: [u8; 2] = [0x01, if auth_ok { 0x00 } else { 0x01 }];
    client.write_all(&reply).await?;

    if auth_ok { Ok(()) } else { Err(linkerd_core::LinkerError::Auth("socks auth failed".into())) }
}

/// SOCKS5 Phase 2: 解析 CONNECT 请求
async fn parse_connect_request(
    client: &mut tokio::net::TcpStream,
) -> Result<(String, u16), ParseError> {
    let mut header = [0u8; 4];
    if let Err(e) = client.read_exact(&mut header).await {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            return Err(ParseError::Eof);
        }
        return Err(ParseError::Io(e));
    }
    // header: [ver, cmd, rsv, atyp]
    let cmd = header[1];
    let atyp = header[3];

    if cmd != CMD_CONNECT {
        return Err(ParseError::CmdNotSupported);
    }

    let (addr, port) = match atyp {
        ADDR_IPV4 => {
            let mut ip = [0u8; 4];
            if let Err(e) = client.read_exact(&mut ip).await {
                return Err(ParseError::Io(e));
            }
            let mut port_buf = [0u8; 2];
            if let Err(e) = client.read_exact(&mut port_buf).await {
                return Err(ParseError::Io(e));
            }
            let port = u16::from_be_bytes(port_buf);
            (format!("{}.{}.{}.{}", ip[0], ip[1], ip[2], ip[3]), port)
        }
        ADDR_DOMAIN => {
            let mut len_buf = [0u8; 1];
            if let Err(e) = client.read_exact(&mut len_buf).await {
                return Err(ParseError::Io(e));
            }
            let dlen = len_buf[0] as usize;
            let mut domain = vec![0u8; dlen];
            if let Err(e) = client.read_exact(&mut domain).await {
                return Err(ParseError::Io(e));
            }
            let mut port_buf = [0u8; 2];
            if let Err(e) = client.read_exact(&mut port_buf).await {
                return Err(ParseError::Io(e));
            }
            let port = u16::from_be_bytes(port_buf);
            let domain_str = String::from_utf8_lossy(&domain).to_string();
            (domain_str, port)
        }
        ADDR_IPV6 => {
            let mut ip = [0u8; 16];
            if let Err(e) = client.read_exact(&mut ip).await {
                return Err(ParseError::Io(e));
            }
            let mut port_buf = [0u8; 2];
            if let Err(e) = client.read_exact(&mut port_buf).await {
                return Err(ParseError::Io(e));
            }
            let port = u16::from_be_bytes(port_buf);
            // IPv6 格式化
            let mut addr_parts = Vec::new();
            for chunk in ip.chunks_exact(2) {
                addr_parts.push(format!("{:02x}{:02x}", chunk[0], chunk[1]));
            }
            (addr_parts.join(":"), port)
        }
        _ => return Err(ParseError::AddrTypeNotSupported),
    };

    Ok((addr, port))
}

/// 构建 SOCKS5 reply 包
fn build_reply(reply_code: u8, bind_addr: &str, bind_port: u16) -> Vec<u8> {
    let mut buf = vec![
        SOCKS_VERSION,
        reply_code,
        0x00, // reserved
    ];
    // 尝试解析为 IPv4
    if let Ok(ipv4) = bind_addr.parse::<std::net::Ipv4Addr>() {
        buf.push(ADDR_IPV4);
        buf.extend_from_slice(&ipv4.octets());
    } else if let Ok(ipv6) = bind_addr.parse::<std::net::Ipv6Addr>() {
        buf.push(ADDR_IPV6);
        buf.extend_from_slice(&ipv6.octets());
    } else {
        // 当作域名（虽然 SOCKS reply 里很少用）
        buf.push(ADDR_DOMAIN);
        let bytes = bind_addr.as_bytes();
        buf.push(bytes.len() as u8);
        buf.extend_from_slice(bytes);
    }
    buf.extend_from_slice(&bind_port.to_be_bytes());
    buf
}

async fn send_reply(client: &mut tokio::net::TcpStream, reply_code: u8) {
    let reply = build_reply(reply_code, "0.0.0.0", 0);
    let _ = client.write_all(&reply).await;
    let _ = client.flush().await;
}

fn is_peer_disconnect(error: &LinkerError) -> bool {
    matches!(
        error,
        LinkerError::Io(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::UnexpectedEof
            )
    )
}

// ============================================================================
// Server 侧处理 SocksRequest（供 linkerd-server 调用）
// ============================================================================

/// Server 收到 Client 的 SocksRequest 后执行：connect 目标地址 + relay
///
/// `policy` 非空时按出站策略校验目标（默认拒绝私网/回环），`stats_key` 用于流量归因。
pub async fn handle_socks_request(
    yamux_stream: YamuxStream,
    req: SocksRequest,
    dashboard: Option<DashboardState>,
    stats_key: &str,
    policy: Option<&linkerd_core::EgressPolicy>,
) -> LinkerResult<()> {
    let target = format!("{}:{}", req.target_addr, req.target_port);
    info!(target = %target, connection_id = req.connection_id, proxy = %req.proxy_name,
        "SOCKS request: connecting target");

    // ---- 出站策略 ----
    let connect_target = match resolve_target(&req, policy).await {
        Ok(t) => t,
        Err(reason) => {
            metrics::counter!(linkerd_core::metrics::names::SOCKS_EGRESS_DENIED_TOTAL).increment(1);
            warn!(target = %target, reason = %reason, "SOCKS egress denied");
            let mut framed = FramedStream::new(yamux_stream);
            let _ = framed
                .send(&Message {
                    session_id: 0,
                    payload: Some(Payload::SocksResp(SocksResponse {
                        connection_id: req.connection_id,
                        success: false,
                        error: reason,
                    })),
                })
                .await;
            return Ok(());
        }
    };

    // Server connect 目标
    let target_stream = match tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tokio::net::TcpStream::connect(&connect_target),
    )
    .await
    {
        Ok(Ok(s)) => {
            let _ = s.set_nodelay(true);
            s
        }
        Ok(Err(e)) => {
            warn!(target = %connect_target, error = %e, "SOCKS: connect target failed");
            let mut framed = FramedStream::new(yamux_stream);
            let _ = framed
                .send(&Message {
                    session_id: 0,
                    payload: Some(Payload::SocksResp(SocksResponse {
                        connection_id: req.connection_id,
                        success: false,
                        error: e.to_string(),
                    })),
                })
                .await;
            return Ok(());
        }
        Err(_) => {
            warn!(target = %connect_target, "SOCKS: connect target timeout");
            let mut framed = FramedStream::new(yamux_stream);
            let _ = framed
                .send(&Message {
                    session_id: 0,
                    payload: Some(Payload::SocksResp(SocksResponse {
                        connection_id: req.connection_id,
                        success: false,
                        error: "connect timeout".into(),
                    })),
                })
                .await;
            return Ok(());
        }
    };

    let _ = target_stream.set_nodelay(true);

    // 成功：回 SocksResponse
    let mut framed = FramedStream::new(yamux_stream);
    let _ = framed
        .send(&Message {
            session_id: 0,
            payload: Some(Payload::SocksResp(SocksResponse {
                connection_id: req.connection_id,
                success: true,
                error: String::new(),
            })),
        })
        .await;

    // 注意: 这里不需要像 Client 侧那样写 SOCKS_INIT
    // 因为这个 stream 是 Client 主动开的 outbound，Server 是 inbound
    // yamux SYN 帧已经由 Client open_stream() 自动触发了
    // 那个"必须立即写数据"的坑只影响 Server 方向的 outbound stream
    let ys = framed.into_inner();

    // relay: yamux (client side) ↔ target TCP
    // yamux = 隧道，target = 外部网络 → target→yamux 计为入站
    match relay_with_stats(ys, target_stream, dashboard, stats_key, false).await {
        Ok((ab, ba)) => {
            info!(bytes_in = ba, bytes_out = ab, target = %connect_target,
                "SOCKS server relay closed");
        }
        Err(e) if is_peer_disconnect(&e) => {
            debug!(
                error = %e,
                target = %connect_target,
                connection_id = req.connection_id,
                "SOCKS server relay closed by peer"
            );
        }
        Err(e) => {
            warn!(
                error = %e,
                target = %connect_target,
                connection_id = req.connection_id,
                "SOCKS server relay error"
            );
        }
    }

    Ok(())
}

/// 解析并校验 SOCKS 出站目标，返回实际 connect 的 `host:port`
///
/// - 没有策略：直接使用原目标（服务端解析域名）
/// - 有策略：IP 直接校验；域名先解析，再逐个校验，全部被拒则失败
async fn resolve_target(
    req: &SocksRequest,
    policy: Option<&linkerd_core::EgressPolicy>,
) -> Result<String, String> {
    let port = req.target_port as u16;
    let Some(policy) = policy else {
        return Ok(format!("{}:{}", req.target_addr, port));
    };

    if let Ok(ip) = req.target_addr.parse::<std::net::IpAddr>() {
        return if policy.allows(ip) {
            Ok(format!("{ip}:{port}"))
        } else {
            Err(format!("target {ip} is blocked by SOCKS egress policy"))
        };
    }

    let addrs = tokio::net::lookup_host((req.target_addr.as_str(), port))
        .await
        .map_err(|e| format!("dns resolution failed for {}: {e}", req.target_addr))?;
    let allowed: Vec<std::net::SocketAddr> = addrs.filter(|a| policy.allows(a.ip())).collect();
    allowed.first().map(|a| a.to_string()).ok_or_else(|| {
        format!("target domain {} resolves only to blocked addresses", req.target_addr)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn classifies_common_peer_disconnects() {
        for kind in [
            std::io::ErrorKind::BrokenPipe,
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::ConnectionAborted,
            std::io::ErrorKind::UnexpectedEof,
        ] {
            assert!(is_peer_disconnect(&LinkerError::Io(kind.into())));
        }
    }

    #[test]
    fn keeps_other_errors_actionable() {
        assert!(!is_peer_disconnect(&LinkerError::Io(std::io::ErrorKind::TimedOut.into())));
        assert!(!is_peer_disconnect(&LinkerError::Yamux("connection lost".into())));
    }

    #[tokio::test]
    async fn socks_handshake_times_out() {
        tokio::time::pause();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let opener = shared_open_sender();
        let config = SocksConfig { bind_addr: addr.to_string(), username: None, password: None };

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_socks_client(stream, opener, config, "test".into(), None).await
        });

        let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
        // 客户端连接后不发送任何数据，服务端应在 HANDSHAKE_TIMEOUT 后关闭

        tokio::time::advance(HANDSHAKE_TIMEOUT + Duration::from_secs(1)).await;

        let result = server.await.unwrap();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("timeout"));
    }
}
