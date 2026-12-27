//! E2E SOCKS proxy 测试
//!
//! 完整链路:
//!   Client yamux outbound stream → SocksRequest → Server connect echo → relay

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::Duration;

use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{HandshakeRequest, HandshakeResponse, Message, SocksRequest};
use linkerd_yamux::{YamuxClientConnection, YamuxServerConnection};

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
                    stream.flush().await.unwrap();
                }
            });
        }
    });
    addr
}

// ============================================================================
// 完整 E2E
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_e2e_socks_proxy() {
    let token = "secret-socks-e2e";

    let echo_addr = start_echo_server().await;

    let server_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server_listener.local_addr().unwrap();
    let (server_ready_tx, mut server_ready_rx) = mpsc::channel::<()>(1);
    let dashboard = linkerd_core::DashboardState::new();
    let server_dashboard = dashboard.clone();
    let server_handle = tokio::spawn({
        let token = token.to_string();
        async move {
            let (stream, _) = server_listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            server_ready_tx.send(()).await.unwrap();
            let _ = linkerd_server::handle_session(
                yamux,
                linkerd_server::SessionOptions {
                    token: Some(token.clone()),
                    dashboard: Some(server_dashboard),
                    ..Default::default()
                },
            )
            .await;
        }
    });

    let client_tcp = tokio::net::TcpStream::connect(server_addr).await.unwrap();
    let mut yamux_client = YamuxClientConnection::new(client_tcp);
    server_ready_rx.recv().await.unwrap();

    let ctrl_stream = yamux_client.open_stream().await.unwrap();
    let mut ctrl = FramedStream::new(ctrl_stream);

    ctrl.send(&HandshakeRequest {
        version: "socks-e2e".into(),
        token: token.into(),
        client_id: "c1".into(),
        capabilities: vec!["socks".into()],
    })
    .await
    .unwrap();
    let hs_resp: HandshakeResponse = ctrl.recv().await.unwrap();
    assert!(hs_resp.error.is_empty());
    let session_id = hs_resp.session_id;

    let target_host = "127.0.0.1";
    let target_port = echo_addr.port();

    // 先注册 socks proxy：server 只允许本会话注册过 socks proxy 的出站请求
    ctrl.send(&Message {
        session_id,
        payload: Some(Payload::NewProxyReq(linkerd_protocol::NewProxyRequest {
            proxy_name: "test-socks".into(),
            proxy_type: "socks".into(),
            config: Default::default(),
            request_id: 1,
        })),
    })
    .await
    .unwrap();
    let reg: Message = ctrl.recv().await.unwrap();
    match reg.payload {
        Some(Payload::NewProxyResp(r)) => assert!(r.success, "socks register failed: {}", r.error),
        other => panic!("expected NewProxyResp, got {:?}", other),
    }

    let mut socks_stream = yamux_client.open_stream().await.unwrap();
    let mut framed = FramedStream::new(socks_stream);

    framed
        .send(&Message {
            session_id,
            payload: Some(Payload::SocksReq(SocksRequest {
                connection_id: 1,
                target_addr: target_host.into(),
                target_port: target_port as u32,
                proxy_name: "test-socks".into(),
            })),
        })
        .await
        .unwrap();

    let resp_msg: Message = tokio::time::timeout(Duration::from_secs(5), framed.recv::<Message>())
        .await
        .unwrap()
        .unwrap();

    let socks_resp = match resp_msg.payload {
        Some(Payload::SocksResp(r)) => r,
        other => panic!("expected SocksResp, got {:?}", other),
    };
    assert!(socks_resp.success, "SOCKS connect failed: {}", socks_resp.error);

    socks_stream = framed.into_inner();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // ---- Round 1 ----
    let msg = b"HELLO-SOCKS-E2E";
    socks_stream.write_all(msg).await.unwrap();
    socks_stream.flush().await.unwrap();

    let mut buf = vec![0u8; msg.len()];
    tokio::time::timeout(Duration::from_secs(3), socks_stream.read_exact(&mut buf))
        .await
        .unwrap_or_else(|e| panic!("read exact timeout: {e}"))
        .unwrap();

    assert_eq!(buf, msg, "SOCKS E2E FAIL! expected {:?}, got {:?}", msg, buf);

    println!("[SOCKS E2E] ✅ round-trip 1 OK: {}", String::from_utf8_lossy(msg));

    // ---- Round 2 ----
    let msg2 = b"ANOTHER-ROUND-OK";
    socks_stream.write_all(msg2).await.unwrap();
    socks_stream.flush().await.unwrap();

    let mut buf2 = vec![0u8; msg2.len()];
    tokio::time::timeout(Duration::from_secs(3), socks_stream.read_exact(&mut buf2))
        .await
        .unwrap_or_else(|e| panic!("read2 timeout: {e}"))
        .unwrap();

    assert_eq!(buf2, msg2, "SOCKS E2E round 2 FAIL!");

    println!("[SOCKS E2E] ✅ ✅ ALL TESTS PASSED");

    // 服务端也必须把 SOCKS 流量记进 Dashboard 的分代理统计
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let proxies = dashboard.snapshot_proxies().await;
    let stat = proxies
        .iter()
        .find(|p| p.proxy_name == "test-socks")
        .expect("服务端 Dashboard 应登记 socks proxy");
    assert!(
        stat.bytes_in + stat.bytes_out > 0,
        "服务端 SOCKS 流量未统计: in={} out={}",
        stat.bytes_in,
        stat.bytes_out
    );

    drop(socks_stream);
    drop(yamux_client);
    server_handle.abort();
}
