//! linkerd-client — 完整 session: 握手 + proxy 注册 + 心跳 + TCP proxy 处理

use std::time::Duration;

use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tracing::{error, info, warn};

use linkerd_config::client::ClientConfig;
use linkerd_core::{LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::{
    HandshakeRequest, HandshakeResponse, NewProxyRequest, NewProxyResponse, TcpProxyRequest,
};
use linkerd_proxy_tcp::relay;
use linkerd_yamux::YamuxClientConnection;

#[allow(dead_code)] // M2 真正的心跳循环要用
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
#[allow(dead_code)]
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(90);

pub struct ClientSession {
    config: ClientConfig,
}

impl ClientSession {
    pub fn new(config: ClientConfig) -> Self {
        ClientSession { config }
    }

    pub async fn run(&self) -> LinkerResult<()> {
        loop {
            match self.connect_and_run().await {
                Ok(_) => {
                    info!("connection closed, reconnecting in 3s");
                }
                Err(e) => {
                    error!("session error: {e}, reconnecting in 3s");
                }
            }
            sleep(Duration::from_secs(3)).await;
        }
    }

    async fn connect_and_run(&self) -> LinkerResult<()> {
        let addr = format!("{}:{}", self.config.common.server_addr, self.config.common.server_port);
        info!("connecting to {addr}");

        let tcp = timeout(Duration::from_secs(10), TcpStream::connect(&addr))
            .await
            .map_err(|_| LinkerError::Connection("connect timeout".into()))??;

        let mut yamux = YamuxClientConnection::new(tcp);
        let session_id = do_handshake(&mut yamux, &self.config).await?;

        // ---- 注册所有 proxy ----
        for proxy in &self.config.proxies {
            let reg_req = NewProxyRequest {
                proxy_name: proxy.name.clone(),
                proxy_type: proxy.proxy_type.clone(),
                config: Default::default(),
            };
            let control_stream = yamux.open_stream().await?;
            let mut framed = FramedStream::new(control_stream);
            framed.send(&reg_req).await?;
            let resp: NewProxyResponse = framed.recv().await?;
            if resp.success {
                info!(
                    proxy = %proxy.name,
                    remote_port = resp.remote_port,
                    "proxy registered"
                );
            } else {
                warn!(proxy = %proxy.name, error = %resp.error, "proxy register failed");
            }
        }

        info!(session_id, "all proxies registered; entering main loop");

        // ---- 主循环：心跳 + accept inbound stream + relay ----
        run_main_loop(yamux, session_id).await
    }
}

async fn do_handshake(
    yamux: &mut YamuxClientConnection,
    config: &ClientConfig,
) -> LinkerResult<u32> {
    let control_stream = yamux.open_stream().await?;
    let mut framed = FramedStream::new(control_stream);

    let hs_req = HandshakeRequest {
        version: env!("CARGO_PKG_VERSION").into(),
        token: config.common.token.clone().unwrap_or_default(),
        client_id: config.common.client_id.clone().unwrap_or_default(),
        capabilities: vec!["tcp".into(), "http".into(), "udp".into()],
    };
    framed.send(&hs_req).await?;

    let resp: HandshakeResponse = framed.recv().await?;
    if !resp.error.is_empty() {
        return Err(LinkerError::Auth(resp.error));
    }
    info!(session_id = resp.session_id, "handshake ok");
    Ok(resp.session_id)
}

async fn run_main_loop(mut yamux: YamuxClientConnection, _session_id: u32) -> LinkerResult<()> {
    loop {
        tokio::select! {
            // 接受 server 开的 inbound stream（有外部连接进来了）
            stream = yamux.accept_stream() => {
                match stream {
                    Ok(stream) => {
                        // 在新 task 里处理，让主循环继续 accept
                        tokio::spawn(async move {
                            if let Err(e) = handle_inbound_proxy_stream(stream).await {
                                warn!("inbound proxy handler error: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        warn!("yamux accept_stream closed: {e}");
                        return Err(LinkerError::Connection("yamux closed".into()));
                    }
                }
            }
            // 定时心跳 —— 目前简化：只发不等回（完整心跳循环待 M2.5 实现）
            _ = sleep(HEARTBEAT_INTERVAL) => {
                // TODO: 发 Heartbeat 到 control stream，不回 90s 重连
                // 暂时留空，简化主循环逻辑
            }
        }
    }
}

/// 处理 server 开的 proxy stream：读 TcpProxyRequest → connect local → relay
async fn handle_inbound_proxy_stream(stream: linkerd_yamux::YamuxStream) -> LinkerResult<()> {
    let mut framed = FramedStream::new(stream);
    let req: TcpProxyRequest = framed.recv().await?;
    info!(proxy = %req.target_proxy_name, "inbound proxy request");

    // TODO: 从 proxy registry 找到 local_ip:port 去 connect
    // 暂时硬编码 127.0.0.1 —— M2 完整实现时会注入 registry
    let local_addr = "127.0.0.1:8080";
    let local = match TcpStream::connect(local_addr).await {
        Ok(s) => s,
        Err(e) => {
            warn!("connect local {local_addr} failed: {e}");
            return Ok(());
        }
    };

    let yamux_stream = framed.into_inner();
    let _ = relay(yamux_stream, local).await?;
    Ok(())
}

// ---- Tests ----

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_config::client::Common;
    use linkerd_protocol::message::Payload;
    use linkerd_protocol::{HandshakeRequest, Heartbeat, Message};
    use linkerd_yamux::{YamuxClientConnection, YamuxServerConnection};

    #[tokio::test]
    async fn test_full_handshake_and_heartbeat() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = Some("t".to_string());

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            linkerd_server::handle_session(yamux, token.as_deref()).await
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut yamux_client = YamuxClientConnection::new(tcp);

        // 控制流: 握手 + 心跳用同一个 stream
        let ctrl = yamux_client.open_stream().await.unwrap();
        let mut framed = FramedStream::new(ctrl);

        framed
            .send(&HandshakeRequest {
                version: "test".into(),
                token: "t".into(),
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
}
