//! TCP proxy：服务端独立端口 → yamux 流 → client 本地后端

use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tracing::{info, warn};

use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::Message;
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_proxy_tcp::relay_with_stats;

use crate::registry::{OpenSender, Shared};
use crate::session::open_yamux_stream;

/// 每个 TCP proxy listener 的最大并发外部连接数
const MAX_CONNECTIONS: usize = 1024;

pub struct TcpProxyArgs {
    pub session_id: u32,
    pub client_id: String,
    pub proxy_name: String,
    pub remote_port: u16,
    pub open_tx: OpenSender,
    pub dashboard: Option<DashboardState>,
    pub stats_key: String,
    pub shared: Shared,
    pub bind_addr: String,
}

/// 绑定端口并启动 listener，返回实际监听端口
pub async fn setup(args: TcpProxyArgs) -> LinkerResult<u16> {
    let TcpProxyArgs {
        session_id,
        client_id,
        proxy_name,
        remote_port,
        open_tx,
        dashboard,
        stats_key,
        shared,
        bind_addr,
    } = args;

    let listener =
        bind_listener(&bind_addr, remote_port, session_id, &client_id, &proxy_name, &shared)
            .await?;
    let actual_port = listener.local_addr()?.port();

    // 记录实际端口归属（remote_port 请求 0 时是系统分配的临时端口，同样要登记）
    shared.lock().expect("shared state poisoned").set_port_owner(
        actual_port,
        session_id,
        &proxy_name,
        &client_id,
    );

    let name_for_task = proxy_name.clone();
    let name_for_log = proxy_name.clone();
    let handle = tokio::spawn(async move {
        listen_loop(listener, session_id, proxy_name, open_tx, dashboard, stats_key).await;
    });

    let old = shared.lock().expect("shared state poisoned").register_task(
        session_id,
        name_for_task,
        handle,
    );
    if let Some(old) = old {
        warn!(session_id, proxy = %name_for_log, "replaced existing listener for same proxy");
        old.abort();
    }

    Ok(actual_port)
}

/// 绑定端口；被"同一 client_id 的旧会话"占用时接管重试，否则明确报错
async fn bind_listener(
    bind_addr: &str,
    port_needed: u16,
    session_id: u32,
    client_id: &str,
    proxy_name: &str,
    shared: &Shared,
) -> LinkerResult<TcpListener> {
    if port_needed == 0 {
        return Ok(TcpListener::bind((bind_addr, 0)).await?);
    }
    match TcpListener::bind((bind_addr, port_needed)).await {
        Ok(l) => Ok(l),
        Err(first) => {
            let taken = shared.lock().expect("shared state poisoned").take_over_port(
                port_needed,
                session_id,
                client_id,
            );
            let Some(old_proxy) = taken else {
                return Err(LinkerError::Proxy(format!(
                    "port {port_needed} is in use by another client (proxy '{proxy_name}'): {first}"
                )));
            };
            warn!(
                port = port_needed,
                old_proxy = %old_proxy,
                new_proxy = %proxy_name,
                "port held by stale session of same client, retrying bind"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
            TcpListener::bind((bind_addr, port_needed))
                .await
                .map_err(|e| LinkerError::Proxy(format!("port {port_needed} bind failed: {e}")))
        }
    }
}

async fn listen_loop(
    listener: TcpListener,
    session_id: u32,
    proxy_name: String,
    open_tx: OpenSender,
    dashboard: Option<DashboardState>,
    stats_key: String,
) {
    let limit = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let local = listener.local_addr().map(|a| a.port()).unwrap_or(0);
    info!(port = local, proxy = %proxy_name, "TCP listener started");

    loop {
        let (ext_stream, _peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                warn!(proxy = %proxy_name, error = %e, "listener accept error");
                continue;
            }
        };
        let _ = ext_stream.set_nodelay(true);
        enable_keepalive(&ext_stream);

        let permit = match limit.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                warn!(proxy = %proxy_name, "connection limit reached, dropping");
                continue;
            }
        };

        let open_tx = open_tx.clone();
        let proxy_name = proxy_name.clone();
        let dashboard = dashboard.clone();
        let stats_key = stats_key.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) =
                handle_connect(open_tx, session_id, &proxy_name, ext_stream, dashboard, &stats_key)
                    .await
            {
                warn!(proxy = %proxy_name, error = %e, "external connect handler error");
            }
        });
    }
}

async fn handle_connect(
    open_tx: OpenSender,
    session_id: u32,
    proxy_name: &str,
    ext_stream: tokio::net::TcpStream,
    dashboard: Option<DashboardState>,
    stats_key: &str,
) -> LinkerResult<()> {
    let yamux_stream = open_yamux_stream(&open_tx).await?;

    let mut framed = FramedStream::new(yamux_stream);
    let msg = Message {
        session_id,
        payload: Some(Payload::TcpReq(linkerd_protocol::TcpProxyRequest {
            connection_id: crate::session::next_connection_id(),
            target_proxy_name: proxy_name.to_string(),
            source_addr: ext_stream.peer_addr().map(|a| a.to_string()).unwrap_or_default(),
        })),
    };
    framed.send(&msg).await?;

    let ys = framed.into_inner();
    let (ab, ba) = relay_with_stats(ys, ext_stream, dashboard, stats_key, false).await?;
    info!(bytes_in = ba, bytes_out = ab, proxy = %proxy_name, "relay closed");
    Ok(())
}

/// 给已建立的 TCP 连接开 SO_KEEPALIVE（半开连接由内核探测回收）
pub fn enable_keepalive(stream: &tokio::net::TcpStream) {
    let sock = socket2::SockRef::from(stream);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(20));
    if let Err(e) = sock.set_tcp_keepalive(&keepalive) {
        tracing::debug!(error = %e, "set SO_KEEPALIVE failed");
    }
}
