//! STCP：secret_key 匹配的"无暴露端口"隧道
//!
//! 数据面：visitor 本地连接 → visitor yamux 流（StcpReq）→ server
//!        server 校验 secret 后开 owner 流（StcpReq）→ owner 连本地后端
//!        server relay visitor 流 ↔ owner 流

use std::time::Duration;

use tracing::{info, warn};

use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{Message, StcpProxyRequest, StcpProxyResponse};
use linkerd_proxy_tcp::relay_with_stats;
use linkerd_yamux::YamuxStream;

use crate::registry::{OpenSender, Shared, StcpOwnerEntry};
use crate::session::open_yamux_stream;

/// 等 owner 回执的超时（owner 需要连本地后端）
const OWNER_ACK_TIMEOUT: Duration = Duration::from_secs(10);

pub const STCP_OK: &str = "";

/// 注册 STCP/XTCP owner（不暴露端口）
pub fn register_owner(
    shared: &Shared,
    session_id: u32,
    proxy_name: &str,
    secret: &str,
    open_tx: &OpenSender,
) {
    shared.lock().expect("shared state poisoned").stcp_register(
        proxy_name,
        secret,
        StcpOwnerEntry {
            owner_session_id: session_id,
            proxy_name: proxy_name.to_string(),
            open_tx: open_tx.clone(),
        },
    );
}

/// 开 owner 数据流并发 `StcpReq`，等 owner 回执。成功返回尚未 relay 的 owner 流。
pub async fn open_owner_and_ack(
    owner_open_tx: &OpenSender,
    owner_session_id: u32,
    proxy_name: &str,
    connection_id: u64,
) -> LinkerResult<FramedStream<YamuxStream>> {
    let owner_stream = open_yamux_stream(owner_open_tx).await?;
    let mut owner_framed = FramedStream::new(owner_stream);
    owner_framed
        .send(&Message {
            session_id: owner_session_id,
            payload: Some(Payload::StcpReq(StcpProxyRequest {
                connection_id,
                target_proxy_name: proxy_name.to_string(),
                secret_key: String::new(),
            })),
        })
        .await?;

    let ack = tokio::time::timeout(OWNER_ACK_TIMEOUT, owner_framed.recv::<Message>()).await;
    match ack {
        Ok(Ok(Message { payload: Some(Payload::StcpResp(r)), .. })) if r.success => {
            Ok(owner_framed)
        }
        Ok(Ok(Message { payload: Some(Payload::StcpResp(r)), .. })) => {
            Err(LinkerError::Proxy(format!("owner refused connection: {}", r.error)))
        }
        Ok(Ok(other)) => {
            Err(LinkerError::Protocol(format!("unexpected owner ack: {:?}", other.payload)))
        }
        Ok(Err(e)) => Err(LinkerError::Connection(format!("owner stream closed: {e}"))),
        Err(_) => Err(LinkerError::Connection("owner did not acknowledge in time".into())),
    }
}

/// 处理 visitor 的数据流（首条 `StcpReq` 已被读出）
pub async fn handle_visitor(
    visitor: FramedStream<YamuxStream>,
    shared: Shared,
    req: &StcpProxyRequest,
    dashboard: Option<DashboardState>,
    stats_key: &str,
) -> LinkerResult<()> {
    let mut visitor = visitor;
    let entry = shared
        .lock()
        .expect("shared state poisoned")
        .stcp_get(&req.target_proxy_name, &req.secret_key);

    let Some(entry) = entry else {
        warn!(proxy = %req.target_proxy_name, "stcp visitor: no matching owner");
        let _ = visitor
            .send(&Message {
                session_id: 0,
                payload: Some(Payload::StcpResp(StcpProxyResponse {
                    connection_id: req.connection_id,
                    success: false,
                    error: "no matching stcp owner (name/secret mismatch)".into(),
                })),
            })
            .await;
        return Err(LinkerError::Proxy(format!(
            "no owner registered for proxy {}",
            req.target_proxy_name
        )));
    };

    relay_via_stcp(
        visitor,
        &entry.open_tx,
        entry.owner_session_id,
        &req.target_proxy_name,
        req.connection_id,
        dashboard,
        stats_key,
    )
    .await
}

/// 在一条已经建立的 visitor 流上跑 STCP relay（同时用于 XTCP 的回退路径）。
pub async fn relay_via_stcp(
    mut visitor: FramedStream<YamuxStream>,
    owner_open_tx: &OpenSender,
    owner_session_id: u32,
    proxy_name: &str,
    connection_id: u64,
    dashboard: Option<DashboardState>,
    stats_key: &str,
) -> LinkerResult<()> {
    info!(proxy = %proxy_name, connection_id, "stcp relay: opening owner stream");
    let owner_framed = match open_owner_and_ack(
        owner_open_tx,
        owner_session_id,
        proxy_name,
        connection_id,
    )
    .await
    {
        Ok(f) => f,
        Err(e) => {
            warn!(proxy = %proxy_name, error = %e, "stcp relay: owner refused");
            let _ = visitor
                .send(&Message {
                    session_id: 0,
                    payload: Some(Payload::StcpResp(StcpProxyResponse {
                        connection_id,
                        success: false,
                        error: e.to_string(),
                    })),
                })
                .await;
            return Ok(());
        }
    };

    visitor
        .send(&Message {
            session_id: 0,
            payload: Some(Payload::StcpResp(StcpProxyResponse {
                connection_id,
                success: true,
                error: String::new(),
            })),
        })
        .await?;

    let (visitor_stream, owner_stream) = (visitor.into_inner(), owner_framed.into_inner());
    let proxy_name = proxy_name.to_string();
    let stats_key = stats_key.to_string();
    tokio::spawn(async move {
        match relay_with_stats(visitor_stream, owner_stream, dashboard, &stats_key, true).await {
            Ok((ab, ba)) => {
                info!(bytes_in = ab, bytes_out = ba, proxy = %proxy_name, "stcp relay closed")
            }
            Err(e) => warn!(proxy = %proxy_name, error = %e, "stcp relay error"),
        }
    });
    Ok(())
}
