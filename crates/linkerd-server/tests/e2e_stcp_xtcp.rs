//! E2E: STCP 数据面、XTCP 回退 relay、注册规则（未知类型 / 跨客户端抢端口）

use std::collections::HashMap;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;

use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    HandshakeRequest, HandshakeResponse, Heartbeat, Message, NewProxyRequest, NewProxyResponse,
    StcpProxyRequest, XtcpBindRequest, XtcpP2pResponse,
};
use linkerd_proxy_tcp::relay_with_stats;
use linkerd_yamux::{YamuxClientConnection, YamuxServerConnection};

const TOKEN: &str = "e2e-token";

// ============================================================================
// 测试脚手架
// ============================================================================

/// 起一个真实 accept loop 的 server，每个连接跑一份 handle_session
///
/// 关键：所有会话必须共享同一个 `shared` / `http_routes` / `dashboard`，
/// 这正是 `Server::run` 的做法；否则跨会话的 STCP owner 表与端口归属表互不可见。
async fn spawn_server() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shared = linkerd_server::registry::new_shared();
    let routes = linkerd_proxy_http::HttpRouteTableV2::new();
    let dashboard = linkerd_core::DashboardState::new();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { return };
            let yamux = YamuxServerConnection::new(stream);
            let opts = linkerd_server::SessionOptions {
                token: Some(TOKEN.to_string()),
                http_routes: Some(routes.clone()),
                dashboard: Some(dashboard.clone()),
                shared: shared.clone(),
                ..Default::default()
            };
            tokio::spawn(async move {
                let _ = linkerd_server::handle_session(yamux, opts).await;
            });
        }
    });
    addr
}

struct TestClient {
    yamux: YamuxClientConnection,
    ctrl: FramedStream<linkerd_yamux::YamuxStream>,
    session_id: u32,
}

async fn connect(addr: std::net::SocketAddr, client_id: &str) -> TestClient {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let mut yamux = YamuxClientConnection::new(tcp);
    let ctrl_stream = yamux.open_stream().await.unwrap();
    let mut ctrl = FramedStream::new(ctrl_stream);
    ctrl.send(&HandshakeRequest {
        version: "e2e".into(),
        token: TOKEN.into(),
        client_id: client_id.into(),
        capabilities: vec!["stcp".into(), "xtcp".into(), "tcp".into()],
    })
    .await
    .unwrap();
    let resp: HandshakeResponse = ctrl.recv().await.unwrap();
    assert!(resp.error.is_empty(), "handshake failed: {}", resp.error);
    TestClient { yamux, ctrl, session_id: resp.session_id }
}

async fn register(
    client: &mut TestClient,
    name: &str,
    ptype: &str,
    config: HashMap<String, String>,
    request_id: u64,
) -> NewProxyResponse {
    client
        .ctrl
        .send(&Message {
            session_id: client.session_id,
            payload: Some(Payload::NewProxyReq(NewProxyRequest {
                proxy_name: name.into(),
                proxy_type: ptype.into(),
                config,
                request_id,
            })),
        })
        .await
        .unwrap();
    let msg: Message = timeout(Duration::from_secs(5), client.ctrl.recv()).await.unwrap().unwrap();
    match msg.payload {
        Some(Payload::NewProxyResp(r)) => r,
        other => panic!("expected NewProxyResp, got {other:?}"),
    }
}

/// owner 侧：收到 StcpReq 后回执成功，并把后续字节原样回显
async fn serve_owner_echo(mut stream: linkerd_yamux::YamuxStream) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut framed = FramedStream::new(stream);
        let msg: Message = framed.recv().await.unwrap();
        assert!(matches!(msg.payload, Some(Payload::StcpReq(_))), "expected StcpReq");
        framed
            .send(&Message {
                session_id: 0,
                payload: Some(Payload::StcpResp(linkerd_protocol::StcpProxyResponse {
                    connection_id: 0,
                    success: true,
                    error: String::new(),
                })),
            })
            .await
            .unwrap();
        stream = framed.into_inner();
        let mut buf = vec![0u8; 1024];
        loop {
            let n = match stream.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            if stream.write_all(&buf[..n]).await.is_err() {
                break;
            }
            let _ = stream.flush().await;
        }
    })
}

// ============================================================================
// STCP
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stcp_visitor_penetrates_to_owner() {
    let addr = spawn_server().await;
    let mut visitor = connect(addr, "visitor-1").await;
    let mut owner = connect(addr, "owner-1").await;

    let mut cfg = HashMap::new();
    cfg.insert("secret_key".to_string(), "s3cret".to_string());
    cfg.insert("role".to_string(), "server".to_string());
    assert!(register(&mut owner, "db", "stcp", cfg.clone(), 1).await.success);

    // visitor 注册（role=visitor，server 只记一笔，不建 owner 表）
    let mut vcfg = cfg.clone();
    vcfg.insert("role".to_string(), "visitor".to_string());
    assert!(register(&mut visitor, "db", "stcp", vcfg, 2).await.success);

    // visitor 发起数据流
    let vs = visitor.yamux.open_stream().await.unwrap();
    let mut vframed = FramedStream::new(vs);
    vframed
        .send(&Message {
            session_id: visitor.session_id,
            payload: Some(Payload::StcpReq(StcpProxyRequest {
                connection_id: 7,
                target_proxy_name: "db".into(),
                secret_key: "s3cret".into(),
            })),
        })
        .await
        .unwrap();

    // owner 侧接收 server 的 StcpReq
    let os = timeout(Duration::from_secs(5), owner.yamux.accept_stream()).await.unwrap().unwrap();
    let _echo = serve_owner_echo(os).await;

    // visitor 收到成功回执后走裸字节
    let resp: Message = timeout(Duration::from_secs(5), vframed.recv()).await.unwrap().unwrap();
    match resp.payload {
        Some(Payload::StcpResp(r)) => assert!(r.success, "stcp failed: {}", r.error),
        other => panic!("expected StcpResp, got {other:?}"),
    }

    let mut vs = vframed.into_inner();
    vs.write_all(b"STCP-PING").await.unwrap();
    vs.flush().await.unwrap();
    let mut buf = [0u8; 9];
    timeout(Duration::from_secs(5), vs.read_exact(&mut buf)).await.unwrap().unwrap();
    assert_eq!(&buf, b"STCP-PING");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stcp_wrong_secret_is_rejected() {
    let addr = spawn_server().await;
    let mut visitor = connect(addr, "visitor-2").await;
    let mut owner = connect(addr, "owner-2").await;

    let mut cfg = HashMap::new();
    cfg.insert("secret_key".to_string(), "right-secret".to_string());
    assert!(register(&mut owner, "db2", "stcp", cfg, 1).await.success);

    let vs = visitor.yamux.open_stream().await.unwrap();
    let mut vframed = FramedStream::new(vs);
    vframed
        .send(&Message {
            session_id: visitor.session_id,
            payload: Some(Payload::StcpReq(StcpProxyRequest {
                connection_id: 1,
                target_proxy_name: "db2".into(),
                secret_key: "wrong-secret".into(),
            })),
        })
        .await
        .unwrap();

    let resp: Message = timeout(Duration::from_secs(5), vframed.recv()).await.unwrap().unwrap();
    match resp.payload {
        Some(Payload::StcpResp(r)) => assert!(!r.success, "wrong secret must be rejected"),
        other => panic!("expected StcpResp, got {other:?}"),
    }
    drop(owner);
}

// ============================================================================
// XTCP：STUN 不可用 → 回退 relay
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn xtcp_falls_back_to_relay_when_stun_unavailable() {
    let addr = spawn_server().await;
    let mut visitor = connect(addr, "xtcp-visitor").await;
    let mut owner = connect(addr, "xtcp-owner").await;

    let mut cfg = HashMap::new();
    cfg.insert("secret_key".to_string(), "xtcp-secret".to_string());
    assert!(register(&mut owner, "nas", "xtcp", cfg, 1).await.success);
    let mut vcfg = HashMap::new();
    vcfg.insert("secret_key".to_string(), "xtcp-secret".to_string());
    vcfg.insert("role".to_string(), "visitor".to_string());
    assert!(register(&mut visitor, "nas", "xtcp", vcfg, 2).await.success);

    // visitor 发起 bind
    let vs = visitor.yamux.open_stream().await.unwrap();
    let mut vframed = FramedStream::new(vs);
    vframed
        .send(&Message {
            session_id: visitor.session_id,
            payload: Some(Payload::XtcpBindReq(XtcpBindRequest {
                target_proxy_name: "nas".into(),
                secret_key: "xtcp-secret".into(),
                connection_id: 11,
            })),
        })
        .await
        .unwrap();

    // visitor 先收到 BindResp(success)
    let bind_resp: Message =
        timeout(Duration::from_secs(5), vframed.recv()).await.unwrap().unwrap();
    match bind_resp.payload {
        Some(Payload::XtcpBindResp(r)) => assert!(r.success, "bind rejected: {}", r.error),
        other => panic!("expected XtcpBindResp, got {other:?}"),
    }

    // owner 收到 P2P 协商请求（第一阶段）
    let os = timeout(Duration::from_secs(5), owner.yamux.accept_stream()).await.unwrap().unwrap();
    let mut oframed = FramedStream::new(os);
    let req: Message = timeout(Duration::from_secs(5), oframed.recv()).await.unwrap().unwrap();
    assert!(matches!(req.payload, Some(Payload::XtcpP2pReq(_))));
    // 模拟 STUN 失败：external_addr 为空
    oframed
        .send(&Message {
            session_id: 0,
            payload: Some(Payload::XtcpP2pResp(XtcpP2pResponse {
                success: true,
                local_addr: "127.0.0.1:1234".into(),
                external_addr: String::new(),
                p2p_ready: false,
            })),
        })
        .await
        .unwrap();

    // visitor 收到 P2P 请求并同样报告 STUN 失败
    let vreq: Message = timeout(Duration::from_secs(5), vframed.recv()).await.unwrap().unwrap();
    assert!(matches!(vreq.payload, Some(Payload::XtcpP2pReq(_))));
    vframed
        .send(&Message {
            session_id: 0,
            payload: Some(Payload::XtcpP2pResp(XtcpP2pResponse {
                success: true,
                local_addr: "127.0.0.1:1235".into(),
                external_addr: String::new(),
                p2p_ready: false,
            })),
        })
        .await
        .unwrap();

    // 回退：owner 侧旧 p2p 流被关掉后，server 会新开一条流发 StcpReq；
    // 这里必须并发服务 owner，否则 server 等不到 ack，visitor 也拿不到 StcpResp。
    let (owner_tx, owner_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        // 注意：owner.yamux 被 move 进来后必须活到测试结束，
        // 否则连接随 task 返回被 drop，server 侧会立刻看到 EOF。
        for _ in 0..3 {
            let Ok(stream) = timeout(Duration::from_secs(5), owner.yamux.accept_stream()).await
            else {
                break;
            };
            let stream = match stream {
                Ok(s) => s,
                Err(_) => break,
            };
            let mut f = FramedStream::new(stream);
            let Ok(Ok(msg)) = timeout(Duration::from_secs(5), f.recv::<Message>()).await else {
                continue;
            };
            if matches!(msg.payload, Some(Payload::StcpReq(_))) {
                f.send(&Message {
                    session_id: 0,
                    payload: Some(Payload::StcpResp(linkerd_protocol::StcpProxyResponse {
                        connection_id: 0,
                        success: true,
                        error: String::new(),
                    })),
                })
                .await
                .unwrap();
                let _ = owner_tx.send(f.into_inner());
                break;
            }
        }
        tokio::time::sleep(Duration::from_secs(20)).await;
    });

    // visitor 先拿到 P2pResult(false)，随后是 relay 的 StcpResp(success)
    let mut relay_ok = false;
    for _ in 0..3 {
        let msg: Message = match timeout(Duration::from_secs(5), vframed.recv()).await {
            Ok(m) => m.unwrap(),
            Err(_) => break,
        };
        match msg.payload {
            Some(Payload::XtcpP2pResult(r)) => assert!(!r.success, "STUN 失败不该报告 p2p 成功"),
            Some(Payload::StcpResp(r)) => {
                assert!(r.success, "relay 建立失败: {}", r.error);
                relay_ok = true;
                break;
            }
            other => panic!("unexpected message: {other:?}"),
        }
    }
    assert!(relay_ok, "XTCP 必须回退到 relay");

    let mut owner_stream = timeout(Duration::from_secs(10), owner_rx)
        .await
        .expect("owner 未收到 relay 的 StcpReq")
        .unwrap();

    // 数据面校验：visitor → owner
    let mut vs = vframed.into_inner();
    vs.write_all(b"XTCP-RELAY").await.unwrap();
    vs.flush().await.unwrap();
    let mut buf = [0u8; 10];
    timeout(Duration::from_secs(5), owner_stream.read_exact(&mut buf)).await.unwrap().unwrap();
    assert_eq!(&buf, b"XTCP-RELAY");

    // owner → visitor 也通
    owner_stream.write_all(b"PONG").await.unwrap();
    owner_stream.flush().await.unwrap();
    let mut pong = [0u8; 4];
    timeout(Duration::from_secs(5), vs.read_exact(&mut pong)).await.unwrap().unwrap();
    assert_eq!(&pong, b"PONG");

    let _ = relay_with_stats::<linkerd_yamux::YamuxStream, linkerd_yamux::YamuxStream>;
}

// ============================================================================
// 注册规则
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_proxy_type_is_rejected() {
    let addr = spawn_server().await;
    let mut c = connect(addr, "c-bogus").await;
    let resp = register(&mut c, "weird", "carrier-pigeon", HashMap::new(), 1).await;
    assert!(!resp.success, "unknown type must fail");
    assert!(resp.error.contains("unknown proxy type"), "unexpected error: {}", resp.error);
    assert_eq!(resp.request_id, 1);
    assert_eq!(resp.proxy_name, "weird");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn port_cannot_be_stolen_by_another_client() {
    let addr = spawn_server().await;
    let mut a = connect(addr, "client-a").await;
    let mut b = connect(addr, "client-b").await;
    let mut a2 = connect(addr, "client-a").await;

    let first = register(
        &mut a,
        "web",
        "tcp",
        [("remote_port".to_string(), "0".to_string())].into_iter().collect(),
        1,
    )
    .await;
    assert!(first.success, "initial register failed: {}", first.error);
    let port = first.remote_port;
    assert!(port > 0);

    let mut cfg = HashMap::new();
    cfg.insert("remote_port".to_string(), port.to_string());

    // 其它客户端抢占 → 失败
    let stolen = register(&mut b, "web", "tcp", cfg.clone(), 2).await;
    assert!(!stolen.success, "another client must not take over the port");
    assert!(stolen.error.contains("in use"), "unexpected error: {}", stolen.error);

    // 同一 client_id 的重连 → 允许接管
    let retake = register(&mut a2, "web", "tcp", cfg, 3).await;
    assert!(retake.success, "same client reconnect should take over: {}", retake.error);
    assert_eq!(retake.remote_port, port);
}

/// 同一 client_id 重连：旧会话（断线残留）必须被立即回收，不能一直挂在统计里
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_client_reconnect_reaps_stale_session() {
    let addr = spawn_server().await;
    let mut old = connect(addr, "reconnect-client").await;
    assert!(
        register(
            &mut old,
            "web",
            "tcp",
            [("remote_port".to_string(), "0".to_string())].into_iter().collect(),
            1
        )
        .await
        .success
    );

    let mut new = connect(addr, "reconnect-client").await;
    assert!(
        register(
            &mut new,
            "web",
            "tcp",
            [("remote_port".to_string(), "0".to_string())].into_iter().collect(),
            2
        )
        .await
        .success
    );

    // 旧会话被判定为重连残留：服务端主动关闭它的控制流
    let closed = timeout(Duration::from_secs(5), async {
        loop {
            match old.ctrl.recv::<Message>().await {
                Ok(_) => continue,
                Err(_) => return true,
            }
        }
    })
    .await;
    assert_eq!(closed, Ok(true), "旧会话必须被新连接顶替并回收");

    // 新会话不受影响
    new.ctrl
        .send(&Message {
            session_id: new.session_id,
            payload: Some(Payload::Heartbeat(Heartbeat { timestamp: 1 })),
        })
        .await
        .unwrap();
    let ack: Message = timeout(Duration::from_secs(5), new.ctrl.recv()).await.unwrap().unwrap();
    assert!(matches!(ack.payload, Some(Payload::HeartbeatAck(_))), "新会话必须仍然可用");
}

/// 不同 client_id 注册同名 proxy 不能互相顶替（跨客户端不能误杀）
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn different_clients_do_not_reap_each_other() {
    let addr = spawn_server().await;
    let mut a = connect(addr, "client-x").await;
    let mut b = connect(addr, "client-y").await;
    assert!(
        register(
            &mut a,
            "web",
            "tcp",
            [("remote_port".to_string(), "0".to_string())].into_iter().collect(),
            1
        )
        .await
        .success
    );
    assert!(
        register(
            &mut b,
            "web",
            "tcp",
            [("remote_port".to_string(), "0".to_string())].into_iter().collect(),
            2
        )
        .await
        .success
    );

    a.ctrl
        .send(&Message {
            session_id: a.session_id,
            payload: Some(Payload::Heartbeat(Heartbeat { timestamp: 1 })),
        })
        .await
        .unwrap();
    let ack: Message = timeout(Duration::from_secs(5), a.ctrl.recv()).await.unwrap().unwrap();
    assert!(matches!(ack.payload, Some(Payload::HeartbeatAck(_))), "其它客户端的会话不能被误杀");
}

// 让 mpsc 导入不报 unused（部分测试分支使用）
#[allow(dead_code)]
fn _unused(_: mpsc::Receiver<()>) {}
