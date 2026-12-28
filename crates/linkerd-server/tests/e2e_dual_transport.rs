//! 双传输监听 e2e —— 服务端同时监听 TCP 与 UDP，两类客户端并发在线。
//!
//! 覆盖设计文档 9.1「服务端」三条：
//!   1. 默认配置（未写 transport，显式给 UDP 端口）下 TCP/UDP 客户端并发注册，代理均可回环；
//!   2. `bind_udp_port = 0` 时能力清单无 `transport:udp*`，UDP 客户端失败而 TCP 不受影响；
//!   3. UDP 监听开启时 TCP 会话仍标注为 `tcp`（靠"同名代理 + 同 client_id 不被顶替"验证）。

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use linkerd_config::server::{Common, DashboardConfig, MetricsConfig, ServerConfig};
use linkerd_config::transport::TransportSection;
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{HandshakeRequest, HandshakeResponse, Heartbeat, Message, NewProxyRequest};
use linkerd_proxy_tcp::relay;
use linkerd_server::Server;
use linkerd_transport_udp::UdpTransportConfig;
use linkerd_yamux::{YamuxClientConnection, YamuxStream};

const TOKEN: &str = "secret-dual-transport";

// ============================================================================
// 脚手架
// ============================================================================

async fn start_echo_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                loop {
                    let n = match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    if stream.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    addr
}

fn free_tcp_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn free_udp_port() -> u16 {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap().port()
}

fn server_config(tcp_port: u16, udp_port: Option<u16>) -> ServerConfig {
    ServerConfig {
        common: Common {
            bind_addr: "127.0.0.1".into(),
            bind_port: tcp_port,
            bind_udp_port: udp_port,
            token: Some(TOKEN.into()),
            ..Default::default()
        },
        transport: TransportSection::default(),
        dashboard: DashboardConfig {
            enabled: false,
            addr: "127.0.0.1".into(),
            port: free_tcp_port(),
            user: None,
            password: None,
        },
        metrics: MetricsConfig { enabled: false, addr: "127.0.0.1".into(), port: free_tcp_port() },
    }
}

/// 启动真实 `Server::run()`，并等到 TCP 监听就绪
async fn start_server(cfg: ServerConfig, tcp_port: u16) -> (Arc<Server>, JoinHandle<()>) {
    let server = Arc::new(Server::new(cfg));
    let handle = tokio::spawn({
        let server = server.clone();
        async move {
            if let Err(e) = server.run().await {
                eprintln!("[DUAL] server run error: {e}");
            }
        }
    });
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", tcp_port)).await.is_ok() {
            // UDP 监听在 TCP 之后绑定，留一点时间窗口
            tokio::time::sleep(Duration::from_millis(100)).await;
            return (server, handle);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server 未在预期时间内监听 {tcp_port}");
}

// ============================================================================
// 客户端侧：握手 + 注册 + inbound 回环
// ============================================================================

struct ClientSession {
    remote_port: u16,
    caps: Vec<String>,
    handle: JoinHandle<()>,
}

async fn handle_inbound(stream: YamuxStream, local: SocketAddr, proxy_name: String) {
    let mut framed = FramedStream::new(stream);
    let msg: Message = match framed.recv().await {
        Ok(m) => m,
        Err(_) => return,
    };
    let req = match msg.payload {
        Some(Payload::TcpReq(r)) => r,
        _ => return,
    };
    if req.target_proxy_name != proxy_name {
        return;
    }
    let local_stream = match tokio::net::TcpStream::connect(local).await {
        Ok(s) => s,
        Err(_) => return,
    };
    let _ = relay(framed.into_inner(), local_stream).await;
}

/// 在已建立的 yamux 连接上完成握手 + 注册一个 tcp proxy，然后跑一个回环 loop
async fn attach_client(
    yamux: YamuxClientConnection,
    client_id: &str,
    proxy_name: &str,
    echo: SocketAddr,
) -> ClientSession {
    let mut yamux = yamux;
    let ctrl_stream = yamux.open_stream().await.expect("open control stream");
    let mut ctrl = FramedStream::new(ctrl_stream);

    ctrl.send(&HandshakeRequest {
        version: "e2e-dual".into(),
        token: TOKEN.into(),
        client_id: client_id.into(),
        capabilities: vec!["tcp".into()],
    })
    .await
    .expect("send handshake");
    let hs: HandshakeResponse = ctrl.recv().await.expect("recv handshake response");
    assert!(hs.error.is_empty(), "handshake failed: {}", hs.error);
    let session_id = hs.session_id;
    let caps = hs.server_capabilities.clone();

    ctrl.send(&Message {
        session_id,
        payload: Some(Payload::NewProxyReq(NewProxyRequest {
            proxy_name: proxy_name.into(),
            proxy_type: "tcp".into(),
            config: [("remote_port".to_string(), "0".to_string())].into_iter().collect(),
            request_id: 1,
        })),
    })
    .await
    .expect("send register");
    let reg: Message = ctrl.recv().await.expect("recv register response");
    let remote_port = match reg.payload {
        Some(Payload::NewProxyResp(r)) if r.success => r.remote_port as u16,
        other => panic!("proxy register failed: {other:?}"),
    };

    let proxy_name = proxy_name.to_string();
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(30)) => {
                    let msg = Message {
                        session_id,
                        payload: Some(Payload::Heartbeat(Heartbeat { timestamp: 0 })),
                    };
                    if ctrl.send(&msg).await.is_err() {
                        break;
                    }
                }
                msg = ctrl.recv::<Message>() => {
                    if msg.is_err() {
                        break;
                    }
                }
                stream = yamux.accept_stream() => {
                    match stream {
                        Ok(s) => {
                            let echo = echo;
                            let name = proxy_name.clone();
                            tokio::spawn(async move { handle_inbound(s, echo, name).await });
                        }
                        Err(_) => break,
                    }
                }
            }
        }
    });

    ClientSession { remote_port, caps, handle }
}

/// 从外部连接代理端口，验证数据回环
async fn assert_echo(port: u16) {
    let mut conn = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::TcpStream::connect(("127.0.0.1", port)),
    )
    .await
    .expect("connect timeout")
    .expect("connect proxy port");
    tokio::time::sleep(Duration::from_millis(200)).await;
    conn.write_all(b"PING-DUAL").await.unwrap();
    let mut buf = [0u8; 9];
    let n = tokio::time::timeout(Duration::from_secs(5), conn.read(&mut buf))
        .await
        .expect("read timeout")
        .expect("read echo");
    assert_eq!(&buf[..n], b"PING-DUAL");
}

// ============================================================================
// 用例
// ============================================================================

/// 默认配置（未写 transport）下，TCP 与 UDP 客户端并发在线，各自代理可回环
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_and_udp_clients_coexist() {
    let echo = start_echo_server().await;
    let tcp_port = free_tcp_port();
    let udp_port = free_udp_port();
    let (_server, _handle) = start_server(server_config(tcp_port, Some(udp_port)), tcp_port).await;

    // ---- TCP 客户端 ----
    let tcp_raw =
        tokio::net::TcpStream::connect(("127.0.0.1", tcp_port)).await.expect("tcp connect");
    let tcp_client =
        attach_client(YamuxClientConnection::new(tcp_raw), "c1", "shared-proxy", echo).await;
    assert!(tcp_client.caps.contains(&"transport:tcp".to_string()), "caps: {:?}", tcp_client.caps);
    assert!(tcp_client.caps.contains(&"transport:udp".to_string()), "caps: {:?}", tcp_client.caps);
    assert!(
        tcp_client.caps.contains(&format!("transport:udp:{udp_port}")),
        "服务端必须广播实际 UDP 端口，caps: {:?}",
        tcp_client.caps
    );

    // ---- UDP 客户端（同 client_id + 同名代理，靠 transport 区分会话）----
    let udp_stream = linkerd_transport_udp::connect(
        SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, udp_port)),
        UdpTransportConfig::default(),
    )
    .await
    .expect("udp connect");
    let udp_client =
        attach_client(YamuxClientConnection::new(udp_stream), "c1", "shared-proxy", echo).await;

    // 若 TCP 会话被错标成 udp，上面的注册会顶替掉它，此处回环必然失败
    assert_ne!(tcp_client.remote_port, udp_client.remote_port, "两条会话应各自分配端口");
    assert_echo(tcp_client.remote_port).await;
    assert_echo(udp_client.remote_port).await;

    tcp_client.handle.abort();
    udp_client.handle.abort();
}

/// `bind_udp_port = 0`：只监听 TCP，能力清单不广播 UDP，UDP 客户端失败但 TCP 正常
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_disabled_keeps_tcp_only() {
    let echo = start_echo_server().await;
    let tcp_port = free_tcp_port();
    let (_server, _handle) = start_server(server_config(tcp_port, Some(0)), tcp_port).await;

    let tcp_raw =
        tokio::net::TcpStream::connect(("127.0.0.1", tcp_port)).await.expect("tcp connect");
    let client = attach_client(YamuxClientConnection::new(tcp_raw), "c2", "tcp-only", echo).await;
    assert!(
        client.caps.iter().all(|c| !c.starts_with("transport:udp")),
        "关闭 UDP 后不得广播任何 UDP 能力，caps: {:?}",
        client.caps
    );
    assert_echo(client.remote_port).await;

    // UDP 端口未监听：握手超时应尽快失败
    let udp_cfg = UdpTransportConfig { handshake_timeout_ms: 500, ..Default::default() };
    let udp_err = linkerd_transport_udp::connect(
        SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, tcp_port)),
        udp_cfg,
    )
    .await;
    assert!(udp_err.is_err(), "UDP 端口未监听时连接必须失败");

    // TCP 侧不受影响
    assert_echo(client.remote_port).await;
    client.handle.abort();
}
