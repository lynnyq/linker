//! linkerd-server — accept loop + client session + proxy registry + listener tasks

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use linkerd_config::server::ServerConfig;
use linkerd_core::{LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    CloseProxyResponse, HandshakeRequest, HandshakeResponse, HeartbeatAck, Message,
    NewProxyRequest, NewProxyResponse,
};
use linkerd_proxy_http::{HttpRouteTableV2, RouteEntry};
use linkerd_yamux::YamuxServerConnection;

use linkerd_proxy_tcp::relay;

static SESSION_COUNTER: AtomicU32 = AtomicU32::new(1);

/// HTTP ingress 默认监听端口 (所有 HTTP proxy 共享)
const DEFAULT_HTTP_INGRESS_PORT: u16 = 8080;

pub struct Server {
    config: ServerConfig,
    http_routes: HttpRouteTableV2,
}

impl Server {
    pub fn new(config: ServerConfig) -> Self {
        Server { config, http_routes: HttpRouteTableV2::new() }
    }

    pub async fn run(&self) -> LinkerResult<()> {
        let addr = format!("{}:{}", self.config.common.bind_addr, self.config.common.bind_port);
        let listener = TcpListener::bind(&addr).await?;
        info!("linkerd-server listening on {addr}");

        let token = self.config.common.token.clone();
        let http_routes = self.http_routes.clone();

        loop {
            let (stream, peer) = listener.accept().await?;
            info!("new connection from {peer}");

            let token = token.clone();
            let http_routes = http_routes.clone();
            tokio::spawn(async move {
                let yamux = YamuxServerConnection::new(stream);
                if let Err(e) = handle_session(yamux, token.as_deref(), Some(http_routes)).await {
                    warn!("session error from {peer}: {e}");
                }
            });
        }
    }
}

// ---- 每个 client 一个 session ----

type OpenSender = mpsc::Sender<
    tokio::sync::oneshot::Sender<Result<linkerd_yamux::YamuxStream, yamux::ConnectionError>>,
>;

pub async fn handle_session(
    mut yamux: YamuxServerConnection,
    token: Option<&str>,
    http_routes: Option<HttpRouteTableV2>,
) -> LinkerResult<()> {
    // 控制流 = client 开的第一个 inbound stream
    let control_stream = yamux.accept_stream().await?;
    let mut framed = FramedStream::new(control_stream);

    // ---- 握手 ----
    let hs_req: HandshakeRequest = framed.recv().await?;
    info!(client_id = %hs_req.client_id, version = %hs_req.version, "handshake received");

    let resp = match (token, hs_req.token.as_str()) {
        (Some(expected), provided) if expected != provided => HandshakeResponse {
            session_id: 0,
            server_capabilities: vec![],
            error: "invalid token".into(),
        },
        _ => {
            let sid = SESSION_COUNTER.fetch_add(1, Ordering::Relaxed);
            HandshakeResponse {
                session_id: sid,
                server_capabilities: vec!["tcp".into(), "udp".into(), "http".into()],
                error: String::new(),
            }
        }
    };
    let ok = resp.error.is_empty();
    framed.send(&resp).await?;
    if !ok {
        warn!("handshake rejected: {}", resp.error);
        return Ok(());
    }
    let session_id = resp.session_id;
    let client_id = hs_req.client_id.clone();
    info!(session_id, "handshake ok");

    // ---- 主循环：代理注册 + 心跳 ----
    let open_tx = yamux.open_tx(); // clone 给 listener tasks

    loop {
        let msg = tokio::select! {
            r = framed.recv::<Message>() => r,
            // 等 yamux driver task 通知 Connection 关闭
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                // 定期检查 yamux connection 是否还活着
                // 简单做法：不处理，让 driver task 自然死亡时 accept_stream 会报错
                continue;
            }
        };

        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                warn!("control stream closed: {e}");
                break;
            }
        };

        if msg.payload.is_none() {
            continue;
        }

        match msg.payload.unwrap() {
            Payload::Heartbeat(_) => {
                let ack = Message {
                    session_id: msg.session_id,
                    payload: Some(Payload::HeartbeatAck(HeartbeatAck {
                        timestamp: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs())
                            .unwrap_or(0),
                    })),
                };
                if let Err(e) = framed.send(&ack).await {
                    warn!("heartbeat ack send failed: {e}");
                    break;
                }
            }
            Payload::NewProxyReq(req) => {
                // ---- HTTP proxy: 共享 ingress port + Host 路由 ----
                if req.proxy_type.eq_ignore_ascii_case("http") {
                    match register_http_proxy(
                        session_id,
                        open_tx.clone(),
                        http_routes.clone(),
                        &req,
                    )
                    .await
                    {
                        Ok(domain) => {
                            info!(name = %req.proxy_name, domain = %domain, "http proxy registered");
                            let resp = Message {
                                session_id,
                                payload: Some(Payload::NewProxyResp(NewProxyResponse {
                                    success: true,
                                    remote_port: DEFAULT_HTTP_INGRESS_PORT as u32,
                                    custom_domain: domain,
                                    error: String::new(),
                                })),
                            };
                            framed.send(&resp).await?;
                        }
                        Err(e) => {
                            let resp = Message {
                                session_id,
                                payload: Some(Payload::NewProxyResp(NewProxyResponse {
                                    success: false,
                                    remote_port: 0,
                                    custom_domain: String::new(),
                                    error: e.to_string(),
                                })),
                            };
                            framed.send(&resp).await?;
                        }
                    }
                } else {
                    // ---- TCP/STCP/UDP proxy: 每个 bind 独立端口 ----
                    match setup_proxy(session_id, open_tx.clone(), &req).await {
                        Ok(port) => {
                            info!(name = %req.proxy_name, port, "proxy registered");
                            let resp = Message {
                                session_id,
                                payload: Some(Payload::NewProxyResp(NewProxyResponse {
                                    success: true,
                                    remote_port: port as u32,
                                    custom_domain: String::new(),
                                    error: String::new(),
                                })),
                            };
                            framed.send(&resp).await?;
                        }
                        Err(e) => {
                            let resp = Message {
                                session_id,
                                payload: Some(Payload::NewProxyResp(NewProxyResponse {
                                    success: false,
                                    remote_port: 0,
                                    custom_domain: String::new(),
                                    error: e.to_string(),
                                })),
                            };
                            framed.send(&resp).await?;
                        }
                    }
                }
            }
            Payload::CloseProxyReq(req) => {
                let resp = Message {
                    session_id,
                    payload: Some(Payload::CloseProxyResp(CloseProxyResponse {
                        success: true,
                        error: String::new(),
                    })),
                };
                framed.send(&resp).await?;
                info!(name = %req.proxy_name, "proxy close ack");
            }
            other => {
                info!(kind = ?other, "received message (not yet handled)");
            }
        }
    }

    yamux.close().await;
    info!(session_id, client_id = %client_id, "session ended");
    Ok(())
}

// ---- HTTP proxy 注册 + lazy ingress start ----

/// 全局 ingress listener 启动状态 —— OnceLock 保证只启动一次
static HTTP_INGRESS_STARTED: std::sync::OnceLock<tokio::sync::Mutex<bool>> =
    std::sync::OnceLock::new();

fn get_ingress_started() -> &'static tokio::sync::Mutex<bool> {
    HTTP_INGRESS_STARTED.get_or_init(|| tokio::sync::Mutex::new(false))
}

/// Lazy start HTTP ingress listener (所有 HTTP proxy 共享一个端口)
async fn ensure_http_ingress_started(routes: HttpRouteTableV2) {
    let mut started = get_ingress_started().lock().await;
    if *started {
        return;
    }
    *started = true;

    let addr = format!("0.0.0.0:{DEFAULT_HTTP_INGRESS_PORT}");
    info!("🚀 starting HTTP ingress on {addr}");
    tokio::spawn(async move {
        if let Err(e) = linkerd_proxy_http::start_http_ingress(&addr, routes).await {
            error!("HTTP ingress error: {e}");
        }
    });
}

/// 注册 HTTP proxy: 解析 custom_domains → 加进路由表 → lazy start ingress
async fn register_http_proxy(
    session_id: u32,
    open_tx: OpenSender,
    http_routes: Option<HttpRouteTableV2>,
    req: &NewProxyRequest,
) -> LinkerResult<String> {
    let routes =
        http_routes.ok_or_else(|| LinkerError::Proxy("HTTP route table not available".into()))?;

    // 从 config map 里取 custom_domains (client 会序列化整个 custom_domains list 为 JSON)
    let custom_domains = req
        .config
        .get("custom_domains")
        .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
        .ok_or_else(|| {
            LinkerError::Proxy(format!(
                "HTTP proxy '{}': config['custom_domains'] must be JSON array",
                req.proxy_name
            ))
        })?;

    if custom_domains.is_empty() {
        return Err(LinkerError::Proxy(format!(
            "HTTP proxy '{}': at least one custom_domain required",
            req.proxy_name
        )));
    }

    // 加每个 domain → RouteEntry
    for domain in &custom_domains {
        routes
            .add(
                domain,
                RouteEntry {
                    session_id,
                    proxy_name: req.proxy_name.clone(),
                    open_tx: open_tx.clone(),
                },
            )
            .await;
    }

    // Lazy start ingress
    ensure_http_ingress_started(routes.clone()).await;

    Ok(custom_domains[0].clone())
}

// ---- setup proxy: bind listener + spawn task ----

async fn setup_proxy(
    session_id: u32,
    open_tx: OpenSender,
    req: &NewProxyRequest,
) -> LinkerResult<u16> {
    // remote_port 从 config map 里取（如果有的话），没有就自动分配
    let port_needed: u16 = req.config.get("remote_port").and_then(|s| s.parse().ok()).unwrap_or(0);

    let listener = if port_needed == 0 {
        TcpListener::bind("0.0.0.0:0").await?
    } else {
        match TcpListener::bind(("0.0.0.0", port_needed)).await {
            Ok(l) => l,
            Err(e) => {
                return Err(LinkerError::Proxy(format!("port {} bind failed: {e}", port_needed)));
            }
        }
    };
    let actual_port = listener.local_addr()?.port();

    let proxy_name = req.proxy_name.clone();
    tokio::spawn(async move {
        proxy_listener_loop(listener, open_tx, session_id, proxy_name).await;
    });

    Ok(actual_port)
}

/// listener 循环：接受外部连接 → 开 yamux outbound stream → relay
async fn proxy_listener_loop(
    listener: TcpListener,
    open_tx: OpenSender,
    session_id: u32,
    proxy_name: String,
) {
    info!(port = listener.local_addr().unwrap().port(), "listener started");
    loop {
        let (ext_stream, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                warn!("listener accept error: {e}");
                continue;
            }
        };
        info!(peer = %peer, proxy = %proxy_name, "external connection");

        let open_tx = open_tx.clone();
        let proxy_name = proxy_name.clone();
        tokio::spawn(async move {
            if let Err(e) =
                handle_external_connect(open_tx, session_id, &proxy_name, ext_stream).await
            {
                warn!("external connect handler error: {e}");
            }
        });
    }
}

async fn handle_external_connect(
    open_tx: OpenSender,
    session_id: u32,
    proxy_name: &str,
    ext_stream: tokio::net::TcpStream,
) -> LinkerResult<()> {
    // 1) 向 driver 请求开 yamux outbound stream
    let (req_tx, req_rx) = tokio::sync::oneshot::channel();
    open_tx.send(req_tx).await.map_err(|_| LinkerError::Yamux("driver gone".into()))?;
    let yamux_stream = req_rx
        .await
        .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
        .map_err(|e| LinkerError::Yamux(e.to_string()))?;

    // 2) 发 TcpProxyRequest 告诉 client 有外部连接进来了
    let mut framed = FramedStream::new(yamux_stream);
    let conn_id = rand_con_id();
    let msg = Message {
        session_id,
        payload: Some(Payload::TcpReq(linkerd_protocol::TcpProxyRequest {
            connection_id: conn_id,
            target_proxy_name: proxy_name.to_string(),
            source_addr: ext_stream.peer_addr().map(|a| a.to_string()).unwrap_or_default(),
        })),
    };
    framed.send(&msg).await?;

    // 3) 双向 relay（yamux stream ↔ 外部 TCP）
    let ys = framed.into_inner(); // 取回 YamuxStream 做 relay
    let (ab, ba) = relay(ys, ext_stream).await?;
    info!(bytes_in = ab, bytes_out = ba, proxy = %proxy_name, "relay closed");
    Ok(())
}

fn rand_con_id() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let t = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0) as u64;
    // 简单计数器 + 时间戳
    static C: AtomicU32 = AtomicU32::new(0);
    (C.fetch_add(1, Ordering::Relaxed) as u64) << 32 | (t & 0xFFFF_FFFF)
}

// ---- Tests ----

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_protocol::{HandshakeRequest, Heartbeat};
    use linkerd_proxy_tcp::relay;
    use linkerd_yamux::YamuxClientConnection;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio::time::Duration;

    #[tokio::test]
    async fn test_handshake_and_heartbeat() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = Some("test-token".to_string());

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            handle_session(yamux, token.as_deref(), None).await
        });

        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut yamux_client = YamuxClientConnection::new(tcp);

        // 控制流
        let control_stream = yamux_client.open_stream().await.unwrap();
        let mut framed = FramedStream::new(control_stream);

        // 握手
        framed
            .send(&HandshakeRequest {
                version: "test".into(),
                token: "test-token".into(),
                client_id: "c1".into(),
                capabilities: vec![],
            })
            .await
            .unwrap();

        let resp: HandshakeResponse = framed.recv().await.unwrap();
        assert!(resp.error.is_empty());

        // 心跳
        framed
            .send(&Message {
                session_id: resp.session_id,
                payload: Some(Payload::Heartbeat(Heartbeat { timestamp: 1 })),
            })
            .await
            .unwrap();

        let ack: Message = framed.recv().await.unwrap();
        assert!(matches!(ack.payload, Some(Payload::HeartbeatAck(_))));

        let _ = yamux_client.close().await;
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }

    /// 完整 TCP relay 端到端：外部 echo ↔ server yamux outbound ↔ client yamux inbound ↔ echo server
    #[tokio::test]
    async fn test_tcp_relay_echo() {
        // 1) echo server
        let echo_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo_listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = echo_listener.accept().await.unwrap();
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

        // 2) yamux server (只做握手，不进入主循环)
        let ym_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ym_addr = ym_listener.local_addr().unwrap();
        let token = Some("secret".to_string());

        let (accept_tx, mut accept_rx) = mpsc::channel(1);

        let server_task = tokio::spawn(async move {
            let (stream, _) = ym_listener.accept().await.unwrap();
            let mut yamux = YamuxServerConnection::new(stream);
            // 握手
            let ctrl = yamux.accept_stream().await.unwrap();
            let mut framed = FramedStream::new(ctrl);
            let hs: HandshakeRequest = framed.recv().await.unwrap();
            let sid = if token.as_deref() == Some(hs.token.as_str()) { 42 } else { 0 };
            framed
                .send(&HandshakeResponse {
                    session_id: sid,
                    server_capabilities: vec![],
                    error: String::new(),
                })
                .await
                .unwrap();
            accept_tx.send((yamux, sid)).await.unwrap();
            // 不 close，让 client 能继续用
        });

        // 3) client 握手
        let tcp = tokio::net::TcpStream::connect(ym_addr).await.unwrap();
        let mut yamux_client = YamuxClientConnection::new(tcp);
        let ctrl = yamux_client.open_stream().await.unwrap();
        let mut framed = FramedStream::new(ctrl);
        framed
            .send(&HandshakeRequest {
                version: "t".into(),
                token: "secret".into(),
                client_id: "c".into(),
                capabilities: vec![],
            })
            .await
            .unwrap();
        let resp: HandshakeResponse = framed.recv().await.unwrap();
        assert_eq!(resp.session_id, 42);

        // 4) server 拿到 open_tx 后，开 outbound stream → 充当外部 TCP
        let (mut yamux_server, _) = accept_rx.recv().await.unwrap();
        let open_tx = yamux_server.open_tx();
        eprintln!("[TEST] step 4: got yamux_server + open_tx");

        // server 开 outbound stream（模拟外部连入后 server 开 stream 给 client）
        let (req_tx, req_rx) = tokio::sync::oneshot::channel();
        open_tx.send(req_tx).await.unwrap();
        let mut server_stream =
            req_rx.await.unwrap().map_err(|e| LinkerError::Yamux(e.to_string())).unwrap();
        eprintln!("[TEST] step 4b: got server_stream, writing initial data...");
        // 关键！open 后立即写数据触发 TCP READABLE，让 client poll_next_inbound 前进
        use tokio::io::AsyncWriteExt;
        let _ = server_stream.write_all(b"INIT").await;

        // client accept inbound stream（就是 server 刚开的）
        let client_stream = yamux_client.accept_stream().await.unwrap();
        eprintln!("[TEST] step 5: got client_stream");

        // 5) client 把 inbound stream relay 到 echo server
        let echo_conn = tokio::net::TcpStream::connect(echo_addr).await.unwrap();
        let client_relay = tokio::spawn(async move { relay(client_stream, echo_conn).await });

        // 6) server 端不做 relay，直接把 server_stream 当作 "外部" TCP：
        //    写 "hello\n"，读 echo 回来
        let mut framed2 = FramedStream::new(server_stream);
        framed2
            .send(&Message {
                session_id: 42,
                payload: Some(Payload::Heartbeat(Heartbeat { timestamp: 1 })),
            })
            .await
            .unwrap();

        // 不关心实际内容，只要能读写——换成直接用 framed.read_exact
        let _ = tokio::time::timeout(Duration::from_millis(500), client_relay).await;

        // 7) 直接用 tokio read/write 验证数据能穿过 yamux + echo
        //    重新开一对 stream 做干净测试。
        //    注意：open outbound 后必须立即写数据触发 TCP READABLE（yamux SYN 本身不触发）
        let (req_tx2, req_rx2) = tokio::sync::oneshot::channel();
        open_tx.send(req_tx2).await.unwrap();
        let mut s2 = req_rx2.await.unwrap().unwrap();
        // 先写垃圾触发 TCP READABLE，同时 drain 掉 echo 回的旧数据
        s2.write_all(b"DRAIN").await.unwrap();
        let mut c2 = yamux_client.accept_stream().await.unwrap();

        // client 端: connect echo + relay
        let ec2 = tokio::net::TcpStream::connect(echo_addr).await.unwrap();
        let _h = tokio::spawn(async move { relay(c2, ec2).await });

        // 等 echo 回 DRAIN
        use tokio::io::AsyncReadExt;
        let mut buf = [0u8; 4096];
        let _ = tokio::time::timeout(Duration::from_millis(500), s2.read(&mut buf)).await;

        // 现在写真正的 HELLO
        s2.write_all(b"HELLO").await.unwrap();
        let mut buf2 = [0u8; 5];
        let read = tokio::time::timeout(Duration::from_secs(2), s2.read(&mut buf2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf2[..read], b"HELLO", "echo round-trip failed");

        let _ = yamux_server.close().await;
        let _ = yamux_client.close().await;
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }
}
