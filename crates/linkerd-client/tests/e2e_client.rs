//! 客户端 ↔ 服务端全链路 e2e：真实 ClientSession + 真实 server session
//!
//! 覆盖：握手 → 注册 → 心跳 → TCP relay → SOCKS 出站 → 停止后端口释放

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio_util::sync::CancellationToken;

use linkerd_client::ClientSession;
use linkerd_client::control::{SessionEvent, SessionHooks};
use linkerd_config::client::{ClientConfig, Common, ProxyItem, ProxyRole};
use linkerd_config::server::{
    Common as ServerCommon, DashboardConfig, MetricsConfig, ServerConfig,
};
use linkerd_config::transport::{TransportMode, TransportSection};
use linkerd_core::DashboardState;
use linkerd_core::net::EgressPolicy;
use linkerd_yamux::YamuxServerConnection;

const TOKEN: &str = "e2e-client-token";

/// 起服务端 accept loop，返回监听端口
async fn spawn_server() -> u16 {
    spawn_server_with_ingress(0).await
}

/// 同上，但指定 HTTP ingress 端口（0 = 不主动使用）
async fn spawn_server_with_ingress(http_ingress_port: u16) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let shared = linkerd_server::registry::new_shared();
    let routes = linkerd_proxy_http::HttpRouteTableV2::new();
    let dashboard = DashboardState::new();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { return };
            let opts = linkerd_server::SessionOptions {
                token: Some(TOKEN.into()),
                http_routes: Some(routes.clone()),
                dashboard: Some(dashboard.clone()),
                shared: shared.clone(),
                // 测试里允许访问 127.0.0.1 后端
                socks_policy: Some(EgressPolicy::new(false, &[]).unwrap()),
                http_ingress_port,
                ..Default::default()
            };
            let yamux = YamuxServerConnection::new(stream);
            tokio::spawn(async move {
                let _ = linkerd_server::handle_session(yamux, opts).await;
            });
        }
    });
    port
}

/// 起完整 Server（含 UDP transport accept loop），返回 TCP 控制端口与 UDP 隧道端口。
async fn spawn_udp_transport_server() -> (u16, u16) {
    let tcp_port = free_port().await;
    let udp_port = free_udp_port().await;
    let config = ServerConfig {
        common: ServerCommon {
            bind_addr: "127.0.0.1".into(),
            bind_port: tcp_port,
            bind_udp_port: Some(udp_port),
            token: Some(TOKEN.into()),
            transport: None,
            http_ingress_port: None,
            socks_deny_private: false,
            ..Default::default()
        },
        transport: TransportSection::default(),
        dashboard: DashboardConfig { enabled: false, ..Default::default() },
        metrics: MetricsConfig { enabled: false, addr: "127.0.0.1".into(), port: tcp_port },
    };
    config.validate().expect("UDP transport server config should be valid");
    let server = linkerd_server::Server::new(config);
    tokio::spawn(async move {
        let _ = server.run().await;
    });
    (tcp_port, udp_port)
}

/// 回声后端
async fn spawn_echo_backend() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else { return };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 1024];
                loop {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            if stream.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                            let _ = stream.flush().await;
                        }
                    }
                }
            });
        }
    });
    port
}

fn base_config(server_port: u16, proxies: Vec<ProxyItem>) -> ClientConfig {
    ClientConfig {
        common: Common {
            server_addr: "127.0.0.1".into(),
            server_port,
            token: Some(TOKEN.into()),
            client_id: Some("e2e-client".into()),
            ..Default::default()
        },
        transport: TransportSection::default(),
        proxies,
    }
}

fn tcp_proxy(name: &str, local_port: u16) -> ProxyItem {
    ProxyItem {
        name: name.into(),
        proxy_type: "tcp".into(),
        local_ip: "127.0.0.1".into(),
        local_port,
        remote_port: Some(0),
        custom_domains: Vec::new(),
        secret_key: None,
        username: None,
        transport: None,
        role: ProxyRole::Server,
    }
}

/// 等某个 proxy 注册成功，返回服务端分配端口
async fn wait_registered(
    rx: &mut tokio::sync::broadcast::Receiver<SessionEvent>,
    name: &str,
) -> u16 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("等待注册事件超时")
            .expect("事件通道关闭");
        match ev {
            SessionEvent::ProxyRegistered { name: n, remote_port, .. } if n == name => {
                // socks 没有服务端端口（remote_port == 0），TCP 必须分配端口
                return remote_port;
            }
            SessionEvent::ProxyFailed { name: n, error } if n == name => {
                panic!("proxy '{n}' 注册失败: {error}")
            }
            _ => {}
        }
    }
}

async fn wait_proxy_failed(
    rx: &mut tokio::sync::broadcast::Receiver<SessionEvent>,
    name: &str,
) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("等待代理失败事件超时")
            .expect("事件通道关闭");
        if let SessionEvent::ProxyFailed { name: n, error } = ev {
            if n == name {
                return error;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_proxy_end_to_end() {
    let server_port = spawn_server().await;
    let backend_port = spawn_echo_backend().await;

    let (ev_tx, mut ev_rx) = tokio::sync::broadcast::channel(64);
    let cancel = CancellationToken::new();
    let hooks = SessionHooks {
        events: Some(ev_tx),
        stats: Some(DashboardState::new()),
        cancel: Some(cancel.clone()),
        skip_local_listeners: false,
    };
    let cfg = base_config(server_port, vec![tcp_proxy("ssh", backend_port)]);
    assert!(cfg.validate().is_ok(), "config should validate");
    let session = ClientSession::with_hooks(cfg, hooks);
    tokio::spawn(async move {
        let _ = session.run().await;
    });

    let remote_port = wait_registered(&mut ev_rx, "ssh").await;
    assert!(remote_port > 0, "服务端必须为 tcp proxy 分配端口");

    let mut stream = TcpStream::connect(("127.0.0.1", remote_port)).await.unwrap();
    stream.write_all(b"HELLO-TCP").await.unwrap();
    stream.flush().await.unwrap();
    let mut buf = [0u8; 9];
    tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut buf))
        .await
        .expect("read timeout")
        .expect("read failed");
    assert_eq!(&buf, b"HELLO-TCP");

    cancel.cancel();
}

/// SOCKS：客户端本地监听，服务端执行出站
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn socks_proxy_end_to_end() {
    let server_port = spawn_server().await;
    let backend_port = spawn_echo_backend().await;
    let socks_port = free_port().await;

    let proxy = ProxyItem {
        name: "socks5".into(),
        proxy_type: "socks".into(),
        local_ip: "127.0.0.1".into(),
        local_port: socks_port,
        remote_port: None,
        custom_domains: Vec::new(),
        secret_key: None,
        username: None,
        transport: None,
        role: ProxyRole::Server,
    };
    let cfg = base_config(server_port, vec![proxy]);
    assert!(cfg.validate().is_ok());

    let (ev_tx, mut ev_rx) = tokio::sync::broadcast::channel(64);
    let cancel = CancellationToken::new();
    let stats = DashboardState::new();
    let hooks = SessionHooks {
        events: Some(ev_tx),
        stats: Some(stats.clone()),
        cancel: Some(cancel.clone()),
        skip_local_listeners: false,
    };
    let session = ClientSession::with_hooks(cfg, hooks);
    tokio::spawn(async move {
        let _ = session.run().await;
    });
    let _ = wait_registered(&mut ev_rx, "socks5").await;

    let mut socks = socks_connect(socks_port, backend_port).await;
    socks.write_all(b"SOCKS-DATA").await.unwrap();
    socks.flush().await.unwrap();
    let mut buf = [0u8; 10];
    tokio::time::timeout(Duration::from_secs(10), socks.read_exact(&mut buf))
        .await
        .expect("data timeout")
        .expect("data read failed");
    assert_eq!(&buf, b"SOCKS-DATA");

    // SOCKS 流量必须计入 Dashboard 的分代理统计（长连接由 1s ticker 周期上报）
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let proxies = stats.snapshot_proxies().await;
    let socks_stat =
        proxies.iter().find(|p| p.proxy_name == "socks5").expect("socks5 应登记在 Dashboard 中");
    assert!(
        socks_stat.bytes_in + socks_stat.bytes_out >= 10,
        "SOCKS 流量未统计: in={} out={}",
        socks_stat.bytes_in,
        socks_stat.bytes_out
    );

    // UDP ASSOCIATE 必须明确返回 command not supported，不能误走 CONNECT 或 UDP proxy 数据面
    let mut associate = socks_handshake(socks_port).await;
    associate.write_all(&[0x05, 0x03, 0x00, 0x01, 0, 0, 0, 0, 0, 0]).await.unwrap();
    let mut reply = [0u8; 10];
    associate.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply[0], 0x05);
    assert_eq!(reply[1], 0x07, "UDP ASSOCIATE 应返回 command not supported");

    cancel.cancel();
}

async fn socks_handshake(socks_port: u16) -> TcpStream {
    let mut socks = None;
    for _ in 0..50 {
        match TcpStream::connect(("127.0.0.1", socks_port)).await {
            Ok(s) => {
                socks = Some(s);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    let mut socks = socks.expect("SOCKS listener 未启动");
    socks.write_all(&[0x05, 0x01, 0x00]).await.unwrap();
    let mut sel = [0u8; 2];
    socks.read_exact(&mut sel).await.unwrap();
    assert_eq!(sel, [0x05, 0x00]);
    socks
}

async fn socks_connect(socks_port: u16, backend_port: u16) -> TcpStream {
    let mut socks = socks_handshake(socks_port).await;
    let mut req = vec![0x05, 0x01, 0x00, 0x01];
    req.extend_from_slice(&[127, 0, 0, 1]);
    req.extend_from_slice(&backend_port.to_be_bytes());
    socks.write_all(&req).await.unwrap();
    socks.flush().await.unwrap();

    let mut reply = [0u8; 10];
    tokio::time::timeout(Duration::from_secs(10), socks.read_exact(&mut reply))
        .await
        .expect("SOCKS reply timeout")
        .expect("SOCKS reply failed");
    assert_eq!(reply[1], 0x00, "SOCKS CONNECT 应成功，实际 reply={reply:?}");
    socks
}

async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

async fn free_udp_port() -> u16 {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let port = socket.local_addr().unwrap().port();
    drop(socket);
    port
}

/// STCP：owner 与 visitor 两个真实 ClientSession 打通，visitor 本地监听到 owner 后端
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stcp_visitor_end_to_end() {
    let server_port = spawn_server().await;
    let backend_port = spawn_echo_backend().await;
    let visitor_port = free_port().await;

    // ---- owner ----
    let mut owner_proxy = tcp_proxy("secret-db", backend_port);
    owner_proxy.proxy_type = "stcp".into();
    owner_proxy.secret_key = Some("stcp-secret".into());
    owner_proxy.role = ProxyRole::Server;
    let mut owner_cfg = base_config(server_port, vec![owner_proxy]);
    owner_cfg.common.client_id = Some("stcp-owner".into());
    assert!(owner_cfg.validate().is_ok());

    let (owner_ev_tx, mut owner_ev_rx) = tokio::sync::broadcast::channel(64);
    let owner_cancel = CancellationToken::new();
    let owner_session = ClientSession::with_hooks(
        owner_cfg,
        SessionHooks {
            events: Some(owner_ev_tx),
            stats: Some(DashboardState::new()),
            cancel: Some(owner_cancel.clone()),
            skip_local_listeners: false,
        },
    );
    tokio::spawn(async move {
        let _ = owner_session.run().await;
    });
    let _ = wait_registered(&mut owner_ev_rx, "secret-db").await;

    // ---- visitor ----
    let mut visitor_proxy = tcp_proxy("secret-db", visitor_port);
    visitor_proxy.proxy_type = "stcp".into();
    visitor_proxy.secret_key = Some("stcp-secret".into());
    visitor_proxy.role = ProxyRole::Visitor;
    let mut visitor_cfg = base_config(server_port, vec![visitor_proxy]);
    visitor_cfg.common.client_id = Some("stcp-visitor".into());
    assert!(visitor_cfg.validate().is_ok());

    let (visitor_ev_tx, mut visitor_ev_rx) = tokio::sync::broadcast::channel(64);
    let visitor_cancel = CancellationToken::new();
    let visitor_session = ClientSession::with_hooks(
        visitor_cfg,
        SessionHooks {
            events: Some(visitor_ev_tx),
            stats: Some(DashboardState::new()),
            cancel: Some(visitor_cancel.clone()),
            skip_local_listeners: false,
        },
    );
    tokio::spawn(async move {
        let _ = visitor_session.run().await;
    });
    let _ = wait_registered(&mut visitor_ev_rx, "secret-db").await;

    // 等 visitor 本地监听就绪
    let mut conn = None;
    for _ in 0..60 {
        match TcpStream::connect(("127.0.0.1", visitor_port)).await {
            Ok(c) => {
                conn = Some(c);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    let mut conn = conn.expect("STCP visitor listener 未启动");

    conn.write_all(b"STCP-E2E").await.unwrap();
    conn.flush().await.unwrap();
    let mut buf = [0u8; 8];
    tokio::time::timeout(Duration::from_secs(10), conn.read_exact(&mut buf))
        .await
        .expect("stcp read timeout")
        .expect("stcp read failed");
    assert_eq!(&buf, b"STCP-E2E");

    owner_cancel.cancel();
    visitor_cancel.cancel();
}

/// UDP：客户端把 server 上绑定的 UDP 端口转发到本地 UDP 后端
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_proxy_end_to_end() {
    let server_port = spawn_server().await;
    let backend_port = spawn_udp_echo_backend().await;
    let remote_port = free_port().await;

    let mut proxy = tcp_proxy("udp-echo", backend_port);
    proxy.proxy_type = "udp".into();
    proxy.remote_port = Some(remote_port);
    let cfg = base_config(server_port, vec![proxy]);
    assert!(cfg.validate().is_ok(), "config should validate");

    let (ev_tx, mut ev_rx) = tokio::sync::broadcast::channel(64);
    let cancel = CancellationToken::new();
    let session = ClientSession::with_hooks(
        cfg,
        SessionHooks {
            events: Some(ev_tx),
            stats: Some(DashboardState::new()),
            cancel: Some(cancel.clone()),
            skip_local_listeners: false,
        },
    );
    tokio::spawn(async move {
        let _ = session.run().await;
    });
    let bound = wait_registered(&mut ev_rx, "udp-echo").await;
    assert_eq!(bound, remote_port, "UDP 代理应使用请求的 remote_port");

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.send_to(b"PING-UDP", ("127.0.0.1", remote_port)).await.unwrap();
    let mut buf = [0u8; 64];
    let (n, _) = tokio::time::timeout(Duration::from_secs(10), client.recv_from(&mut buf))
        .await
        .expect("UDP 回包超时")
        .unwrap();
    assert_eq!(&buf[..n], b"PING-UDP");

    cancel.cancel();
}

/// HTTP：ingress 按 Host 头路由到对应 client 的后端（纯字节转发）
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_proxy_end_to_end() {
    let ingress_port = free_port().await;
    let server_port = spawn_server_with_ingress(ingress_port).await;
    let backend_port = spawn_echo_backend().await;

    let mut proxy = tcp_proxy("web", backend_port);
    proxy.proxy_type = "http".into();
    proxy.custom_domains = vec!["web.test".into()];
    let cfg = base_config(server_port, vec![proxy]);
    assert!(cfg.validate().is_ok(), "config should validate");

    let (ev_tx, mut ev_rx) = tokio::sync::broadcast::channel(64);
    let cancel = CancellationToken::new();
    let session = ClientSession::with_hooks(
        cfg,
        SessionHooks {
            events: Some(ev_tx),
            stats: Some(DashboardState::new()),
            cancel: Some(cancel.clone()),
            skip_local_listeners: false,
        },
    );
    tokio::spawn(async move {
        let _ = session.run().await;
    });
    let _ = wait_registered(&mut ev_rx, "web").await;

    // ingress 由首个 http proxy 注册后异步启动
    let mut conn = None;
    for _ in 0..50 {
        match TcpStream::connect(("127.0.0.1", ingress_port)).await {
            Ok(c) => {
                conn = Some(c);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    let mut conn = conn.expect("HTTP ingress 未启动");

    let req = b"GET /hello HTTP/1.1\r\nHost: web.test\r\n\r\n".to_vec();
    conn.write_all(&req).await.unwrap();
    conn.flush().await.unwrap();

    let mut buf = vec![0u8; req.len()];
    tokio::time::timeout(Duration::from_secs(10), conn.read_exact(&mut buf))
        .await
        .expect("HTTP 转发超时")
        .expect("HTTP 转发失败");
    assert_eq!(buf, req, "后端应收到原始请求字节");

    cancel.cancel();
}

/// UDP 回声后端
async fn spawn_udp_echo_backend() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let port = sock.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            match sock.recv_from(&mut buf).await {
                Ok((n, peer)) => {
                    let _ = sock.send_to(&buf[..n], peer).await;
                }
                Err(_) => return,
            }
        }
    });
    port
}

/// UDP proxy 与 SOCKS CONNECT 可共用同一条可靠 UDP transport；端口冲突只拒绝新 proxy。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_proxy_and_socks_coexist_over_udp_transport() {
    let (server_port, transport_udp_port) = spawn_udp_transport_server().await;
    let tcp_backend_port = spawn_echo_backend().await;
    let udp_backend_port = spawn_udp_echo_backend().await;
    let socks_port = free_port().await;
    let udp_remote_port = free_udp_port().await;

    let mut udp = tcp_proxy("udp-over-udp", udp_backend_port);
    udp.proxy_type = "udp".into();
    udp.remote_port = Some(udp_remote_port);
    let socks = ProxyItem {
        name: "socks-over-udp".into(),
        proxy_type: "socks".into(),
        local_ip: "127.0.0.1".into(),
        local_port: socks_port,
        remote_port: None,
        custom_domains: Vec::new(),
        secret_key: None,
        username: None,
        transport: None,
        role: ProxyRole::Server,
    };

    let mut cfg = base_config(server_port, vec![udp, socks]);
    cfg.common.transport = TransportMode::Udp;
    cfg.common.udp_port = Some(transport_udp_port);
    // 禁止回退，避免测试表面通过但实际走 TCP。
    cfg.transport.udp.fallback_to_tcp = false;
    cfg.validate().expect("UDP transport client config should be valid");

    let (ev_tx, mut ev_rx) = tokio::sync::broadcast::channel(64);
    let cancel = CancellationToken::new();
    let session = ClientSession::with_hooks(
        cfg,
        SessionHooks {
            events: Some(ev_tx),
            stats: Some(DashboardState::new()),
            cancel: Some(cancel.clone()),
            skip_local_listeners: false,
        },
    );
    tokio::spawn(async move {
        let _ = session.run().await;
    });
    assert_eq!(wait_registered(&mut ev_rx, "udp-over-udp").await, udp_remote_port);
    let _ = wait_registered(&mut ev_rx, "socks-over-udp").await;

    // 连续多个不同长度的 datagram，检查边界、顺序及并发 select 下的一致性。
    let udp_client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for i in 0..32usize {
        let payload = format!("udp-{i}-{}", "x".repeat(i));
        udp_client.send_to(payload.as_bytes(), ("127.0.0.1", udp_remote_port)).await.unwrap();
    }
    for i in 0..32usize {
        let expected = format!("udp-{i}-{}", "x".repeat(i));
        let mut buf = [0u8; 128];
        let (n, _) = tokio::time::timeout(Duration::from_secs(10), udp_client.recv_from(&mut buf))
            .await
            .expect("UDP proxy response timeout")
            .unwrap();
        assert_eq!(&buf[..n], expected.as_bytes());
    }

    let mut socks = socks_connect(socks_port, tcp_backend_port).await;
    socks.write_all(b"SOCKS-OVER-UDP").await.unwrap();
    let mut reply = [0u8; 14];
    tokio::time::timeout(Duration::from_secs(10), socks.read_exact(&mut reply))
        .await
        .expect("SOCKS over UDP transport timeout")
        .unwrap();
    assert_eq!(&reply, b"SOCKS-OVER-UDP");

    // UDP proxy 不能占用 transport 自身端口；失败不能影响已建立的隧道和代理。
    let mut conflict = tcp_proxy("udp-port-conflict", udp_backend_port);
    conflict.proxy_type = "udp".into();
    conflict.remote_port = Some(transport_udp_port);
    let mut conflict_cfg = base_config(server_port, vec![conflict]);
    conflict_cfg.common.client_id = Some("udp-conflict-client".into());
    conflict_cfg.common.transport = TransportMode::Udp;
    conflict_cfg.common.udp_port = Some(transport_udp_port);
    conflict_cfg.transport.udp.fallback_to_tcp = false;
    let (conflict_ev_tx, mut conflict_ev_rx) = tokio::sync::broadcast::channel(32);
    let conflict_cancel = CancellationToken::new();
    let conflict_session = ClientSession::with_hooks(
        conflict_cfg,
        SessionHooks {
            events: Some(conflict_ev_tx),
            stats: Some(DashboardState::new()),
            cancel: Some(conflict_cancel.clone()),
            skip_local_listeners: false,
        },
    );
    tokio::spawn(async move {
        let _ = conflict_session.run().await;
    });
    let error = wait_proxy_failed(&mut conflict_ev_rx, "udp-port-conflict").await;
    assert!(
        error.contains("in use") || error.contains("bind failed"),
        "应报告 UDP 端口占用，实际为: {error}"
    );
    conflict_cancel.cancel();

    udp_client.send_to(b"still-alive", ("127.0.0.1", udp_remote_port)).await.unwrap();
    let mut buf = [0u8; 16];
    let (n, _) = tokio::time::timeout(Duration::from_secs(10), udp_client.recv_from(&mut buf))
        .await
        .expect("existing UDP proxy was disrupted by port conflict")
        .unwrap();
    assert_eq!(&buf[..n], b"still-alive");

    cancel.cancel();
}

// ============================================================================
// 双传输：UDP 端口自动发现 / 严格模式
// ============================================================================

fn socks_proxy(name: &str, local_port: u16, transport: Option<TransportMode>) -> ProxyItem {
    ProxyItem {
        name: name.into(),
        proxy_type: "socks".into(),
        local_ip: "127.0.0.1".into(),
        local_port,
        remote_port: None,
        custom_domains: Vec::new(),
        secret_key: None,
        username: None,
        transport,
        role: ProxyRole::Server,
    }
}

/// 起真实 `Server`（默认双监听），返回 (tcp 端口, udp 端口, DashboardState)
async fn spawn_dual_server() -> (u16, u16, DashboardState) {
    let tcp_port = free_port().await;
    let udp_port = free_udp_port().await;
    let config = ServerConfig {
        common: ServerCommon {
            bind_addr: "127.0.0.1".into(),
            bind_port: tcp_port,
            bind_udp_port: Some(udp_port),
            token: Some(TOKEN.into()),
            socks_deny_private: false,
            ..Default::default()
        },
        transport: TransportSection::default(),
        dashboard: DashboardConfig { enabled: false, ..Default::default() },
        metrics: MetricsConfig { enabled: false, addr: "127.0.0.1".into(), port: tcp_port },
    };
    let server = linkerd_server::Server::new(config);
    let dashboard = server.dashboard_state();
    tokio::spawn(async move {
        let _ = server.run().await;
    });
    wait_tcp_ready(tcp_port).await;
    // UDP 监听在 TCP 之后绑定
    tokio::time::sleep(Duration::from_millis(100)).await;
    (tcp_port, udp_port, dashboard)
}

/// 起仅 TCP 的真实 `Server`（`bind_udp_port = 0`）
async fn spawn_tcp_only_server() -> (u16, DashboardState) {
    let tcp_port = free_port().await;
    let config = ServerConfig {
        common: ServerCommon {
            bind_addr: "127.0.0.1".into(),
            bind_port: tcp_port,
            bind_udp_port: Some(0),
            token: Some(TOKEN.into()),
            socks_deny_private: false,
            ..Default::default()
        },
        transport: TransportSection::default(),
        dashboard: DashboardConfig { enabled: false, ..Default::default() },
        metrics: MetricsConfig { enabled: false, addr: "127.0.0.1".into(), port: tcp_port },
    };
    let server = linkerd_server::Server::new(config);
    let dashboard = server.dashboard_state();
    tokio::spawn(async move {
        let _ = server.run().await;
    });
    wait_tcp_ready(tcp_port).await;
    (tcp_port, dashboard)
}

async fn wait_tcp_ready(port: u16) {
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server 未在预期时间内监听 {port}");
}

/// 仅 socks（显式 udp、不填 udp_port）：自动发现服务端 UDP 端口并打通 SOCKS CONNECT
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn socks_over_udp_auto_discovers_server_port() {
    let (server_port, udp_port, dashboard) = spawn_dual_server().await;
    let backend_port = spawn_echo_backend().await;
    let socks_port = free_port().await;

    let mut cfg = base_config(
        server_port,
        vec![socks_proxy("socks-auto", socks_port, Some(TransportMode::Udp))],
    );
    cfg.common.client_id = Some("socks-auto-client".into());
    cfg.common.udp_port = None; // 留空 → 自动发现
    assert!(cfg.validate().is_ok(), "config should validate");

    let (ev_tx, mut ev_rx) = tokio::sync::broadcast::channel(64);
    let cancel = CancellationToken::new();
    let session = ClientSession::with_hooks(
        cfg,
        SessionHooks {
            events: Some(ev_tx),
            stats: Some(DashboardState::new()),
            cancel: Some(cancel.clone()),
            skip_local_listeners: false,
        },
    );
    tokio::spawn(async move {
        let _ = session.run().await;
    });

    // 收齐 Connected（带自动发现的 UDP 端口）与注册成功
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut connected_udp = None;
    let mut registered = false;
    while !registered {
        let ev = tokio::time::timeout_at(deadline, ev_rx.recv())
            .await
            .expect("等待事件超时")
            .expect("事件通道关闭");
        match ev {
            SessionEvent::Connected { transport, udp_port: seen, .. } => {
                assert_eq!(transport, TransportMode::Udp, "仅 udp 分组应走 udp 会话");
                connected_udp = seen;
            }
            SessionEvent::ProxyRegistered { name, .. } if name == "socks-auto" => {
                registered = true;
            }
            SessionEvent::ProxyFailed { name, error } => {
                panic!("proxy '{name}' 注册失败: {error}")
            }
            _ => {}
        }
    }
    assert_eq!(connected_udp, Some(udp_port), "Connected 必须携带自动发现的 UDP 端口");

    // 经 SOCKS5 CONNECT 打通后端
    let mut socks = socks_connect(socks_port, backend_port).await;
    socks.write_all(b"SOCKS-AUTO-UDP").await.unwrap();
    socks.flush().await.unwrap();
    let mut reply = [0u8; 14];
    tokio::time::timeout(Duration::from_secs(10), socks.read_exact(&mut reply))
        .await
        .expect("SOCKS over auto-discovered udp timeout")
        .unwrap();
    assert_eq!(&reply, b"SOCKS-AUTO-UDP");

    // 探测会话必须立即回收：服务端只剩真实会话这一条
    let mut settled = false;
    for _ in 0..50 {
        if dashboard.snapshot_clients().await.len() == 1 {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        settled,
        "探测会话未被立即回收，服务端在线会话={:?}",
        dashboard.snapshot_clients().await
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(dashboard.snapshot_clients().await.len(), 1, "不应残留 0 代理探测会话");

    cancel.cancel();
}

/// 严格 UDP + 服务端无 UDP：首轮即失败，不回退 TCP，也不留下 TCP 会话
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_udp_fails_fast_without_tcp_session() {
    let (server_port, dashboard) = spawn_tcp_only_server().await;
    let socks_port = free_port().await;

    let mut cfg = base_config(
        server_port,
        vec![socks_proxy("socks-strict", socks_port, Some(TransportMode::Udp))],
    );
    cfg.common.client_id = Some("socks-strict-client".into());
    cfg.common.udp_port = None;
    assert!(cfg.validate().is_ok(), "config should validate");

    let (ev_tx, mut ev_rx) = tokio::sync::broadcast::channel(64);
    let cancel = CancellationToken::new();
    let session = ClientSession::with_hooks(
        cfg,
        SessionHooks {
            events: Some(ev_tx),
            stats: Some(DashboardState::new()),
            cancel: Some(cancel.clone()),
            skip_local_listeners: false,
        },
    );
    let started = std::time::Instant::now();
    let run = tokio::spawn(async move { session.run().await });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut failure: Option<String> = None;
    let mut disconnected: Option<String> = None;
    while disconnected.is_none() {
        let ev = tokio::time::timeout_at(deadline, ev_rx.recv())
            .await
            .expect("等待严格 UDP 失败事件超时")
            .expect("事件通道关闭");
        match ev {
            SessionEvent::ProxyFailed { name, error } if name == "socks-strict" => {
                failure = Some(error);
            }
            SessionEvent::Disconnected { transport, reason, retry_in_ms: None } => {
                assert_eq!(transport, TransportMode::Udp, "严格 UDP 失败应归因到 udp 会话");
                disconnected = Some(reason);
            }
            SessionEvent::Reconnecting { .. } => {
                panic!("严格 UDP 失败不应进入重连空转");
            }
            _ => {}
        }
    }
    let failure = failure.expect("严格 UDP 组必须逐个代理报失败");
    assert!(failure.to_lowercase().contains("udp"), "失败原因应包含 udp: {failure}");
    let reason = disconnected.unwrap();
    assert!(reason.to_lowercase().contains("udp"), "断开原因应包含 udp: {reason}");
    assert!(started.elapsed() < Duration::from_secs(5), "严格 UDP 应首轮失败");

    // run() 结束，且只留下探测会话的历史痕迹（最终归零）
    let _ = tokio::time::timeout(Duration::from_secs(5), run).await;
    let mut empty = false;
    for _ in 0..50 {
        if dashboard.snapshot_clients().await.is_empty() {
            empty = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(empty, "严格 UDP 失败后不应残留 TCP 会话: {:?}", dashboard.snapshot_clients().await);

    cancel.cancel();
}

/// 「测试连接」：严格 UDP 不可用时应首轮返回 UDP 原因，不耗满超时
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_connection_reports_strict_udp_failure_quickly() {
    let (server_port, _dashboard) = spawn_tcp_only_server().await;
    let socks_port = free_port().await;

    let mut cfg = base_config(
        server_port,
        vec![socks_proxy("socks-probe", socks_port, Some(TransportMode::Udp))],
    );
    cfg.common.udp_port = None;

    let report = linkerd_client::test_connection(cfg, Duration::from_secs(10)).await;
    assert!(!report.ok(), "严格 UDP 不可用时应报告失败");
    let error = report.error.unwrap_or_default();
    assert!(error.to_lowercase().contains("udp"), "报告应给出 UDP 原因: {error}");
    assert!(report.elapsed_ms < 5000, "严格 UDP 应首轮失败，实际耗时 {}ms", report.elapsed_ms);
    let probe =
        report.proxies.iter().find(|p| p.name == "socks-probe").expect("应有 socks-probe 结果");
    assert_eq!(probe.transport, TransportMode::Udp, "报告应标注承载层");
    assert!(probe.error.is_some());
}

/// 显式配置 udp_port + 服务端关闭 UDP：严格组仍应首轮失败，而不是等 UDP 握手超时
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_udp_with_explicit_port_fails_fast_when_server_has_no_udp() {
    let (server_port, _dashboard) = spawn_tcp_only_server().await;
    let socks_port = free_port().await;

    let mut cfg = base_config(
        server_port,
        vec![socks_proxy("socks-explicit", socks_port, Some(TransportMode::Udp))],
    );
    cfg.common.client_id = Some("socks-explicit-client".into());
    cfg.common.udp_port = Some(free_udp_port().await);

    let started = std::time::Instant::now();
    let report = linkerd_client::test_connection(cfg, Duration::from_secs(10)).await;
    assert!(!report.ok(), "服务端关闭 UDP 时严格组应失败");
    let error = report.error.unwrap_or_default();
    assert!(error.to_lowercase().contains("udp"), "报告应给出 UDP 原因: {error}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "显式端口也应能识别服务端未开启 UDP，实际耗时 {:?}",
        started.elapsed()
    );
}
