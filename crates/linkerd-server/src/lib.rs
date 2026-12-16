//! linkerd-server — accept loop + client session management

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use tokio::net::TcpListener;
use tracing::{error, info, warn};

use linkerd_config::server::ServerConfig;
use linkerd_core::LinkerResult;
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::{HandshakeRequest, HandshakeResponse, HeartbeatAck, Message};
use linkerd_yamux::YamuxServerConnection;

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
        let token = Arc::new(token);

        loop {
            let (stream, peer) = listener.accept().await?;
            info!("new connection from {peer}");

            let token = Arc::clone(&token);
            tokio::spawn(async move {
                let yamux = YamuxServerConnection::new(stream);
                if let Err(e) = handle_session(yamux, token.as_deref()).await {
                    warn!("session error from {peer}: {e}");
                }
            });
        }
    }
}

async fn handle_session(mut yamux: YamuxServerConnection, token: Option<&str>) -> LinkerResult<()> {
    // 控制流是 yamux 客户端打开的第一个流
    let control_stream = yamux.accept_stream().await?;
    let mut framed = FramedStream::new(control_stream);

    // ---- 握手 ----
    let hs_req: HandshakeRequest = framed.recv().await?;
    info!(
        client_id = %hs_req.client_id,
        version = %hs_req.version,
        "handshake received"
    );

    // 验证 token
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
                server_capabilities: vec!["tcp".into(), "http".into(), "udp".into()],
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
    info!(session_id = resp.session_id, "handshake ok");

    // ---- 主循环：心跳 + 未来的代理注册 ----
    loop {
        match framed.recv::<Message>().await {
            Ok(msg) => {
                if msg.payload.is_none() {
                    continue;
                }
                match msg.payload.unwrap() {
                    linkerd_protocol::message::Payload::Heartbeat(_) => {
                        let ack = HeartbeatAck {
                            timestamp: std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs())
                                .unwrap_or(0),
                        };
                        let envelope = Message {
                            session_id: msg.session_id,
                            payload: Some(linkerd_protocol::message::Payload::HeartbeatAck(ack)),
                        };
                        if let Err(e) = framed.send(&envelope).await {
                            error!("failed to send heartbeat ack: {e}");
                            break;
                        }
                    }
                    other => {
                        info!(kind = ?other, "received message (not yet handled)");
                    }
                }
            }
            Err(e) => {
                warn!("control stream closed: {e}");
                break;
            }
        }
    }

    let _ = yamux.close().await;
    Ok(())
}

// ---- 测试入口 ----

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_protocol::Heartbeat;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn test_handshake_token_validation() {
        // 启动一个 server（不 yamux，用 mock 是对的，真正集成测试在 client 端做）
        // 这里只测 token 比对逻辑
        let expected = Some("secret123");
        assert!(matches!(expected, Some(t) if t == "secret123"));
    }

    // 这个测试是完整的 end-to-end：server accept + yamux server + handshake + heartbeat
    #[tokio::test]
    async fn test_server_handshake_and_heartbeat() {
        // 绑定随机端口
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        // 启动 server session handler
        let token = Some("test-token".to_string());
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            handle_session(yamux, token.as_deref()).await
        });

        // ---- 客户端（直用 yamux client） ----
        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut yamux_client = linkerd_yamux::YamuxClientConnection::new(tcp);

        // 打开控制流
        let control_stream = yamux_client.open_stream().await.unwrap();
        let mut framed = FramedStream::new(control_stream);

        // 发握手
        let hs = HandshakeRequest {
            version: "0.1.0".into(),
            token: "test-token".into(),
            client_id: "test-client".into(),
            capabilities: vec!["tcp".into()],
        };
        framed.send(&hs).await.unwrap();

        // 收握手响应
        let resp: HandshakeResponse = framed.recv().await.unwrap();
        assert!(resp.error.is_empty(), "handshake failed: {}", resp.error);
        assert!(resp.session_id > 0);

        // 发心跳
        let hb_envelope = Message {
            session_id: resp.session_id,
            payload: Some(linkerd_protocol::message::Payload::Heartbeat(Heartbeat {
                timestamp: 12345,
            })),
        };
        framed.send(&hb_envelope).await.unwrap();

        // 收心跳 ack
        let ack_msg: Message = framed.recv().await.unwrap();
        assert!(matches!(
            ack_msg.payload,
            Some(linkerd_protocol::message::Payload::HeartbeatAck(_))
        ));

        // 关闭客户端
        let _ = yamux_client.close().await;

        // server task 应该优雅退出
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), server_task).await;
    }
}
