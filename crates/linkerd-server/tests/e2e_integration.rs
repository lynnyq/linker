//! e2e_integration_test — 完整端到端集成测试
//!
//! 全链路: 外部 TCP → server proxy listener → yamux outbound → client inbound → echo → 返回

use std::collections::HashMap;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::Duration;

use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{HandshakeRequest, HandshakeResponse, Heartbeat, Message, NewProxyRequest};
use linkerd_proxy_tcp::relay;
use linkerd_yamux::{YamuxClientConnection, YamuxStream};

// ============================================================================
// Echo server
// ============================================================================

async fn start_echo_server() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                loop {
                    let n = stream.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    stream.write_all(&buf[..n]).await.unwrap();
                }
            });
        }
    });
    addr
}

// ============================================================================
// Client proxy registry
// ============================================================================

#[derive(Clone)]
struct ProxyRegistry {
    proxies: HashMap<String, String>,
}

impl ProxyRegistry {
    fn single(name: &str, addr: std::net::SocketAddr) -> Self {
        let mut m = HashMap::new();
        m.insert(name.into(), addr.to_string());
        ProxyRegistry { proxies: m }
    }
    fn get(&self, name: &str) -> Option<&str> {
        self.proxies.get(name).map(|s| s.as_str())
    }
}

async fn handle_inbound_proxy(
    stream: YamuxStream,
    registry: Arc<ProxyRegistry>,
) -> linkerd_core::LinkerResult<()> {
    let mut framed = FramedStream::new(stream);
    let msg: Message = framed.recv().await?;
    let req = match msg.payload {
        Some(Payload::TcpReq(r)) => r,
        _ => return Ok(()),
    };
    let local = match registry.get(&req.target_proxy_name) {
        Some(a) => a.to_string(),
        None => return Ok(()),
    };
    let local_stream = tokio::net::TcpStream::connect(&local).await?;
    let yamux_stream = framed.into_inner();
    relay(yamux_stream, local_stream).await?;
    Ok(())
}

// ============================================================================
// 完整 E2E 测试
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_e2e_tcp_proxy_full_pipeline() {
    let token = "secret-e2e";
    let proxy_name = "test-tcp";

    // ---- 1. 启动 echo server ----
    let echo_addr = start_echo_server().await;
    println!("[E2E] ① echo server on {echo_addr}");

    // ---- 2. 启动 linkerd-server ----
    let server_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server_listener.local_addr().unwrap();
    let (server_ready_tx, mut server_ready_rx) = mpsc::channel::<()>(1);
    let server_handle = tokio::spawn({
        let token = token.to_string();
        async move {
            let (stream, _) = server_listener.accept().await.unwrap();
            let yamux = linkerd_yamux::YamuxServerConnection::new(stream);
            server_ready_tx.send(()).await.unwrap();
            let _ = linkerd_server::handle_session(
                yamux,
                linkerd_server::SessionOptions { token: Some(token.clone()), ..Default::default() },
            )
            .await;
        }
    });
    println!("[E2E] ② linkerd-server on {server_addr}");

    // ---- 3. Client: connect + 握手 + 注册 proxy ----
    let client_tcp = tokio::net::TcpStream::connect(server_addr).await.unwrap();
    let mut yamux_client = YamuxClientConnection::new(client_tcp);
    server_ready_rx.recv().await.unwrap();

    let ctrl_stream = yamux_client.open_stream().await.unwrap();
    let mut ctrl = FramedStream::new(ctrl_stream);

    // 握手
    ctrl.send(&HandshakeRequest {
        version: "e2e".into(),
        token: token.into(),
        client_id: "c1".into(),
        capabilities: vec!["tcp".into()],
    })
    .await
    .unwrap();
    let hs_resp: HandshakeResponse = ctrl.recv().await.unwrap();
    assert!(hs_resp.error.is_empty());
    let session_id = hs_resp.session_id;
    println!("[E2E] ③ handshake session_id={session_id}");

    // 注册 proxy (在同一个 control stream 上)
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
    .unwrap();
    let reg_resp: Message = ctrl.recv().await.unwrap();
    let remote_port = match reg_resp.payload {
        Some(Payload::NewProxyResp(r)) if r.success => r.remote_port as u16,
        other => panic!("proxy register failed: {:?}", other),
    };
    println!("[E2E] ④ proxy registered, remote_port={remote_port}");

    // 等 proxy listener 起来
    tokio::time::sleep(Duration::from_millis(100)).await;

    // ---- 4. 启动 client main loop (accept inbound + select control) ----
    let registry = Arc::new(ProxyRegistry::single(proxy_name, echo_addr));
    let (inbound_done_tx, mut inbound_done_rx) = mpsc::channel::<()>(1);

    let client_loop = tokio::spawn({
        let mut yamux = yamux_client;
        let mut ctrl = ctrl;
        let reg = Arc::clone(&registry);
        async move {
            loop {
                tokio::select! {
                    // 心跳 (30s，E2E 不会触发)
                    _ = tokio::time::sleep(Duration::from_secs(30)) => {
                        let _ = ctrl.send(&Message {
                            session_id,
                            payload: Some(Payload::Heartbeat(Heartbeat { timestamp: 0 })),
                        }).await;
                    }
                    // server 主动推消息 (E2E 不会有)
                    _msg = ctrl.recv::<Message>() => {}
                    // 接受 server 开的 inbound proxy stream
                    stream = yamux.accept_stream() => {
                        match stream {
                            Ok(s) => {
                                let reg = Arc::clone(&reg);
                                let tx = inbound_done_tx.clone();
                                tokio::spawn(async move {
                                    let _ = handle_inbound_proxy(s, reg).await;
                                    let _ = tx.send(()).await;
                                });
                            }
                            Err(e) => {
                                println!("[E2E] yamux closed: {e}");
                                break;
                            }
                        }
                    }
                }
            }
        }
    });

    // ---- 5. 外部连接到 server proxy port ----
    let mut ext_conn = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::TcpStream::connect(("127.0.0.1", remote_port)),
    )
    .await
    .unwrap()
    .expect("connect timeout");
    println!("[E2E] ⑤ external connected to proxy port {remote_port}");

    // 等 relay 起来
    tokio::time::sleep(Duration::from_millis(200)).await;

    // ---- 6. 数据 round-trip ----
    let msg = b"HELLO-LINKER-E2E";
    ext_conn.write_all(msg).await.unwrap();

    let mut buf = vec![0u8; msg.len()];
    let read = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::io::AsyncReadExt::read(&mut ext_conn, &mut buf),
    )
    .await
    .unwrap()
    .expect("read timeout");

    let got = &buf[..read];
    println!(
        "[E2E] ⑥ echo round-trip: {} → {}",
        String::from_utf8_lossy(msg),
        String::from_utf8_lossy(got)
    );

    assert_eq!(got, msg, "E2E FAIL! expected {:?}, got {:?}", msg, got);

    // 等 inbound handler 完成 relay
    let _ = tokio::time::timeout(Duration::from_secs(2), inbound_done_rx.recv()).await;

    println!("[E2E] ✅ ALL PASSED!");

    client_loop.abort();
    server_handle.abort();
}

/// 同一套链路，但 client↔server 隧道走 UDP 可靠传输（transport = "udp"）
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_e2e_tcp_proxy_over_udp_transport() {
    let token = "secret-e2e-udp";
    let proxy_name = "test-tcp-udp";

    let echo_addr = start_echo_server().await;
    println!("[E2E][UDP] ① echo server on {echo_addr}");

    // ---- 1. linkerd-server 的 UDP 监听 ----
    let udp_cfg = linkerd_transport_udp::UdpTransportConfig::default();
    let mut udp_listener =
        linkerd_transport_udp::UdpListener::bind("127.0.0.1:0".parse().unwrap(), udp_cfg.clone())
            .expect("bind udp");
    let server_addr = udp_listener.local_addr();

    let server_handle = tokio::spawn({
        let token = token.to_string();
        async move {
            let (stream, peer) = udp_listener.accept().await.expect("udp accept");
            println!("[E2E][UDP] ② server accepted udp session from {peer}");
            let yamux = linkerd_yamux::YamuxServerConnection::new(stream);
            let _ = linkerd_server::handle_session(
                yamux,
                linkerd_server::SessionOptions { token: Some(token.clone()), ..Default::default() },
            )
            .await;
        }
    });

    // ---- 2. Client: UDP connect + 握手 + 注册 proxy ----
    let udp_stream =
        linkerd_transport_udp::connect(server_addr, udp_cfg).await.expect("udp connect");
    let mut yamux_client = YamuxClientConnection::new(udp_stream);

    let ctrl_stream = yamux_client.open_stream().await.unwrap();
    let mut ctrl = FramedStream::new(ctrl_stream);

    ctrl.send(&HandshakeRequest {
        version: "e2e-udp".into(),
        token: token.into(),
        client_id: "c1".into(),
        capabilities: vec!["tcp".into()],
    })
    .await
    .unwrap();
    let hs_resp: HandshakeResponse = ctrl.recv().await.unwrap();
    assert!(hs_resp.error.is_empty(), "handshake failed: {}", hs_resp.error);
    let session_id = hs_resp.session_id;
    println!("[E2E][UDP] ③ handshake session_id={session_id}");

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
    .unwrap();
    let reg_resp: Message = ctrl.recv().await.unwrap();
    let remote_port = match reg_resp.payload {
        Some(Payload::NewProxyResp(r)) if r.success => r.remote_port as u16,
        other => panic!("proxy register failed: {:?}", other),
    };
    println!("[E2E][UDP] ④ proxy registered, remote_port={remote_port}");
    tokio::time::sleep(Duration::from_millis(100)).await;

    // ---- 3. client main loop ----
    let registry = Arc::new(ProxyRegistry::single(proxy_name, echo_addr));
    let (inbound_done_tx, mut inbound_done_rx) = mpsc::channel::<()>(1);
    let client_loop = tokio::spawn({
        let mut yamux = yamux_client;
        let reg = Arc::clone(&registry);
        async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                    stream = yamux.accept_stream() => {
                        match stream {
                            Ok(s) => {
                                let reg = Arc::clone(&reg);
                                let tx = inbound_done_tx.clone();
                                tokio::spawn(async move {
                                    let _ = handle_inbound_proxy(s, reg).await;
                                    let _ = tx.send(()).await;
                                });
                            }
                            Err(e) => {
                                println!("[E2E][UDP] yamux closed: {e}");
                                break;
                            }
                        }
                    }
                }
            }
        }
    });

    // ---- 4. 外部连接 + 数据回环 ----
    let mut ext_conn = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::TcpStream::connect(("127.0.0.1", remote_port)),
    )
    .await
    .unwrap()
    .expect("connect timeout");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let msg = b"HELLO-LINKER-UDP-E2E";
    ext_conn.write_all(msg).await.unwrap();
    let mut buf = vec![0u8; msg.len()];
    let read = tokio::time::timeout(Duration::from_secs(5), ext_conn.read(&mut buf))
        .await
        .expect("read timeout")
        .expect("read");
    assert_eq!(&buf[..read], msg, "UDP 隧道数据不一致");

    println!("[E2E][UDP] ⑤ echo round-trip ok over udp transport");
    let _ = tokio::time::timeout(Duration::from_secs(2), inbound_done_rx.recv()).await;

    client_loop.abort();
    server_handle.abort();
}
