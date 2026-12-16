//! linkerd-server — accept loop + client session + proxy registry + listener tasks

use std::sync::atomic::{AtomicU32, Ordering};

use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tracing::{info, warn};

use linkerd_config::server::ServerConfig;
use linkerd_core::{LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    CloseProxyResponse, HandshakeRequest, HandshakeResponse, HeartbeatAck, Message,
    NewProxyRequest, NewProxyResponse,
};
use linkerd_yamux::YamuxServerConnection;

use linkerd_proxy_tcp::relay;

static SESSION_COUNTER: AtomicU32 = AtomicU32::new(1);

pub struct Server {
    config: ServerConfig,
}

impl Server {
    pub fn new(config: ServerConfig) -> Self {
        Server { config }
    }

    pub async fn run(&self) -> LinkerResult<()> {
        let addr = format!("{}:{}", self.config.common.bind_addr, self.config.common.bind_port);
        let listener = TcpListener::bind(&addr).await?;
        info!("linkerd-server listening on {addr}");

        let token = self.config.common.token.clone();

        loop {
            let (stream, peer) = listener.accept().await?;
            info!("new connection from {peer}");

            let token = token.clone();
            tokio::spawn(async move {
                let yamux = YamuxServerConnection::new(stream);
                if let Err(e) = handle_session(yamux, token.as_deref()).await {
                    warn!("session error from {peer}: {e}");
                }
            });
        }
    }
}

// ---- 每个 client 一个 session ----

type OpenSender =
    mpsc::Sender<tokio::sync::oneshot::Sender<Result<yamux::Stream, yamux::ConnectionError>>>;

pub async fn handle_session(
    mut yamux: YamuxServerConnection,
    token: Option<&str>,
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
    let raw = req_rx
        .await
        .map_err(|_| LinkerError::Yamux("driver dropped".into()))?
        .map_err(|e| LinkerError::Yamux(e.to_string()))?;
    let yamux_stream = linkerd_yamux::YamuxStream::from_raw(raw);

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
    use linkerd_yamux::YamuxClientConnection;

    #[tokio::test]
    async fn test_handshake_and_heartbeat() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = Some("test-token".to_string());

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            handle_session(yamux, token.as_deref()).await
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
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), server_task).await;
    }
}
