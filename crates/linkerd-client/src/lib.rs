//! linkerd-client — 连接 server + 握手 + 心跳

use std::time::Duration;

use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tracing::{error, info, warn};

use linkerd_config::client::ClientConfig;
use linkerd_core::{LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::{HandshakeRequest, HandshakeResponse};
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
            match self.connect_and_handshake().await {
                Ok(session_id) => {
                    info!(session_id, "connected");
                    // 心跳循环
                    let res = self.heartbeat_loop(session_id).await;
                    warn!("connection lost, reconnecting in 3s: {res:?}");
                }
                Err(e) => {
                    error!("connect/handshake failed: {e}, retrying in 3s");
                }
            }
            sleep(Duration::from_secs(3)).await;
        }
    }

    async fn connect_and_handshake(&self) -> LinkerResult<u32> {
        let addr = format!("{}:{}", self.config.common.server_addr, self.config.common.server_port);
        info!("connecting to {addr}");
        let tcp = timeout(Duration::from_secs(10), TcpStream::connect(&addr))
            .await
            .map_err(|_| LinkerError::Connection("connect timeout".into()))??;

        let mut yamux = YamuxClientConnection::new(tcp);
        let control_stream = yamux.open_stream().await?;
        let mut framed = FramedStream::new(control_stream);

        let hs_req = HandshakeRequest {
            version: env!("CARGO_PKG_VERSION").into(),
            token: self.config.common.token.clone().unwrap_or_default(),
            client_id: self.config.common.client_id.clone().unwrap_or_default(),
            capabilities: vec!["tcp".into(), "http".into(), "udp".into()],
        };
        framed.send(&hs_req).await?;

        let resp: HandshakeResponse = framed.recv().await?;
        if !resp.error.is_empty() {
            return Err(LinkerError::Auth(resp.error));
        }
        info!(session_id = resp.session_id, "handshake ok");

        // 把 yamux 和 framed 存起来供 heartbeat_loop 用
        // 先存个简化版：session_id 返回，yamux 句柄在 heartbeat_loop 里新建
        // 实际上应该一起返回，这里暂时重构一下
        std::mem::forget(framed);
        std::mem::forget(yamux);

        Ok(resp.session_id)
    }

    /// 心跳循环 — 临时版（每次 connect_and_handshake 返回后会重新建连接）
    async fn heartbeat_loop(&self, _session_id: u32) -> LinkerResult<()> {
        // TODO: 真正的心跳循环需要持有 YamuxClientConnection + FramedStream
        // 当前 connect_and_handshake 已经 forget 了它们。
        // M2 重构时把 connect_and_handshake 返回 (YamuxClientConnection, FramedStream, session_id)
        // 现在这里只是一个 sleep 模拟
        sleep(HEARTBEAT_TIMEOUT).await;
        Ok(())
    }
}

// ---- 单元测试 ----
// 完整的 client-server 集成测试放在 linkerd-server crate（server 不应该依赖 client）
