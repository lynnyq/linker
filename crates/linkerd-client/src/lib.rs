//! linkerd-client — 完整 session: 握手 + proxy 注册 + 心跳 + TCP proxy 处理

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tracing::{error, info, warn};

use linkerd_config::client::ClientConfig;
use linkerd_core::{LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    HandshakeRequest, HandshakeResponse, Heartbeat, Message, NewProxyRequest, TcpProxyRequest,
};
use linkerd_proxy_tcp::relay;
use linkerd_yamux::{YamuxClientConnection, YamuxStream};

/// 简单的 0..=n 抖动（用 thread_rng）
fn rand_jitter_0_to_n(n: u64) -> u64 {
    use rand::Rng;
    let mut rng = rand::rng();
    rng.random_range(0..=n)
}

#[allow(dead_code)]
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
#[allow(dead_code)]
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(90);

/// proxy 注册表：proxy_name → local_addr（从 config.proxies 建出来的）
#[derive(Clone, Debug)]
struct ProxyRegistry {
    proxies: HashMap<String, String>, // proxy_name -> local_ip:port
}

impl ProxyRegistry {
    fn from_config(config: &ClientConfig) -> Self {
        let mut m = HashMap::new();
        for p in &config.proxies {
            let local = format!("{}:{}", p.local_ip, p.local_port);
            m.insert(p.name.clone(), local);
        }
        ProxyRegistry { proxies: m }
    }

    fn get_local_addr(&self, name: &str) -> Option<&str> {
        self.proxies.get(name).map(|s| s.as_str())
    }
}

pub struct ClientSession {
    config: ClientConfig,
}

impl ClientSession {
    pub fn new(config: ClientConfig) -> Self {
        ClientSession { config }
    }

    pub async fn run(&self) -> LinkerResult<()> {
        // 手动指数退避: 1s → 2s → 4s → ... → 上限 60s + 随机抖动
        let mut attempt: u32 = 0;
        const MAX_WAIT_SECS: u64 = 60;

        loop {
            match self.connect_and_run().await {
                Ok(_) => {
                    info!("session ended cleanly, reconnecting...");
                    attempt = 0; // 成功或 clean close → 重置
                }
                Err(e) => {
                    error!("session error: {e}");
                }
            }

            let base = (1u64 << attempt).min(MAX_WAIT_SECS);
            // 加 0~50% 抖动
            let jitter = base / 2;
            let wait_secs = base + (rand_jitter_0_to_n(jitter));
            let wait = Duration::from_secs(wait_secs.max(1));
            attempt = attempt.saturating_add(1);

            info!(attempt, wait_secs = wait.as_secs(), "backoff: reconnecting in {wait:?}");
            sleep(wait).await;
        }
    }

    async fn connect_and_run(&self) -> LinkerResult<()> {
        let addr = format!("{}:{}", self.config.common.server_addr, self.config.common.server_port);
        info!("connecting to {addr}");

        let tcp = timeout(Duration::from_secs(10), TcpStream::connect(&addr))
            .await
            .map_err(|_| LinkerError::Connection("connect timeout".into()))??;

        let mut yamux = YamuxClientConnection::new(tcp);

        // 握手：返回 control stream（后续 proxy 注册 + 心跳都在上面走）
        let (session_id, mut control) = do_handshake(&mut yamux, &self.config).await?;

        let registry = ProxyRegistry::from_config(&self.config);

        // ---- 注册所有 proxy（在 control stream 上发 Message） ----
        for proxy in &self.config.proxies {
            // 构建 config map —— HTTP proxy 需要 custom_domains
            let mut config_map = std::collections::HashMap::new();
            if !proxy.custom_domains.is_empty() {
                config_map.insert(
                    "custom_domains".to_string(),
                    serde_json::to_string(&proxy.custom_domains).unwrap_or_default(),
                );
            }
            // STCP proxy 需要 secret_key
            if let Some(sk) = &proxy.secret_key {
                config_map.insert("secret_key".to_string(), sk.clone());
            }
            // 如果 client 配置里指定了 remote_port
            if let Some(rp) = proxy.remote_port {
                config_map.insert("remote_port".to_string(), rp.to_string());
            }

            let reg_req = NewProxyRequest {
                proxy_name: proxy.name.clone(),
                proxy_type: proxy.proxy_type.clone(),
                config: config_map,
            };
            let msg = Message { session_id, payload: Some(Payload::NewProxyReq(reg_req)) };
            control.send(&msg).await?;

            let resp_msg: Message = control.recv().await?;
            let resp = match resp_msg.payload {
                Some(Payload::NewProxyResp(r)) => r,
                _ => {
                    warn!("unexpected response payload, skipping proxy {}", proxy.name);
                    continue;
                }
            };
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
        run_main_loop(yamux, control, session_id, Arc::new(registry)).await
    }
}

async fn do_handshake(
    yamux: &mut YamuxClientConnection,
    config: &ClientConfig,
) -> LinkerResult<(u32, FramedStream<YamuxStream>)> {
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
    Ok((resp.session_id, framed))
}

/// 主循环：心跳 + accept inbound stream（server 开的 proxy stream）
///
/// 设计：用两个独立 task：
///   - heartbeat task: 定时在 control stream 上发 Message{Heartbeat}
///   - accept task:    等 yamux.accept_stream() → 处理 inbound proxy stream
///
/// 这里为了简单，心跳 sender 和 control stream 在同一个 task 里通过 mpsc 转发。
async fn run_main_loop(
    mut yamux: YamuxClientConnection,
    mut control: FramedStream<YamuxStream>,
    session_id: u32,
    registry: Arc<ProxyRegistry>,
) -> LinkerResult<()> {
    // channel: heartbeat / close 信号 → 主循环处理
    let (heartbeat_tx, mut heartbeat_rx) = mpsc::channel::<()>(1);

    // 心跳 task
    let hb_task = tokio::spawn({
        let heartbeat_tx = heartbeat_tx.clone();
        async move {
            loop {
                sleep(HEARTBEAT_INTERVAL).await;
                if heartbeat_tx.send(()).await.is_err() {
                    break; // receiver 挂了，退出
                }
            }
        }
    });

    loop {
        tokio::select! {
            // 心跳 tick：在 control stream 上发 Message{Heartbeat}
            _ = heartbeat_rx.recv() => {
                let hb = Message {
                    session_id,
                    payload: Some(Payload::Heartbeat(Heartbeat {
                        timestamp: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs())
                            .unwrap_or(0),
                    })),
                };
                if let Err(e) = control.send(&hb).await {
                    warn!("heartbeat send failed: {e}");
                    break;
                }
                // 等 ack（短暂超时，避免阻塞）
                let _ = timeout(HEARTBEAT_TIMEOUT, async {
                    let _ack: Result<Message, _> = control.recv().await;
                }).await;
            }

            // 接受 server 开的 inbound proxy stream
            stream = yamux.accept_stream() => {
                match stream {
                    Ok(stream) => {
                        let registry = Arc::clone(&registry);
                        tokio::spawn(async move {
                            if let Err(e) = handle_inbound_proxy_stream(stream, registry).await {
                                warn!("inbound proxy handler error: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        warn!("yamux accept_stream closed: {e}");
                        break;
                    }
                }
            }
        }
    }

    hb_task.abort();
    Ok(())
}

/// 处理 server 开的 proxy stream：
/// 1. 读 Message{payload: TcpReq}（FramedStream）
/// 2. 根据 req.target_proxy_name 从 registry 找 local_addr
/// 3. connect local → relay
async fn handle_inbound_proxy_stream(
    stream: YamuxStream,
    registry: Arc<ProxyRegistry>,
) -> LinkerResult<()> {
    let mut framed = FramedStream::new(stream);
    let msg: Message = framed.recv().await?;

    let req: TcpProxyRequest = match msg.payload {
        Some(Payload::TcpReq(r)) => r,
        other => {
            warn!(kind = ?other, "inbound stream has non-TcpReq payload");
            return Ok(());
        }
    };

    let local_addr = match registry.get_local_addr(&req.target_proxy_name) {
        Some(a) => a.to_string(),
        None => {
            warn!(proxy = %req.target_proxy_name, "proxy not in registry, skipping");
            return Ok(());
        }
    };

    info!(proxy = %req.target_proxy_name, local = %local_addr, "connecting local backend");

    let local = match TcpStream::connect(&local_addr).await {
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
    use linkerd_protocol::{HandshakeRequest, Heartbeat};
    use linkerd_yamux::{YamuxClientConnection, YamuxServerConnection};

    #[tokio::test]
    async fn test_full_handshake_and_heartbeat() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = Some("t".to_string());

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let yamux = YamuxServerConnection::new(stream);
            linkerd_server::handle_session(yamux, token.as_deref(), None).await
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

        // 心跳 —— 用 Message envelope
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
