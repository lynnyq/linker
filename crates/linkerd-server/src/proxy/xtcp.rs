//! XTCP：先尝试 UDP 打洞（P2P），失败才回退 STCP relay
//!
//! server 只做协调：交换两端同一 socket 上 STUN 得到的公网地址，
//! 打洞成功后两端直接跑可靠 UDP 流，server 不承载数据面。

use std::time::Duration;

use tracing::{info, warn};

use linkerd_core::{DashboardState, LinkerError, LinkerResult};
use linkerd_protocol::framed::FramedStream;
use linkerd_protocol::message::Payload;
use linkerd_protocol::{
    Message, XtcpBindRequest, XtcpBindResponse, XtcpP2pRequest, XtcpP2pResponse, XtcpP2pResult,
};
use linkerd_yamux::YamuxStream;

use crate::proxy::stcp;
use crate::registry::Shared;
use crate::session::open_yamux_stream;

/// 等一端在同一 socket 上做 STUN 的超时
const STUN_TIMEOUT: Duration = Duration::from_secs(8);
/// 等 P2P 握手结果的超时（打洞 + 可靠 UDP 流三次握手）
const P2P_TIMEOUT: Duration = Duration::from_secs(20);

pub struct XtcpVisitorArgs {
    pub visitor: FramedStream<YamuxStream>,
    pub shared: Shared,
    pub req: XtcpBindRequest,
    pub dashboard: Option<DashboardState>,
    pub stats_key: String,
}

pub async fn handle_visitor(args: XtcpVisitorArgs) -> LinkerResult<()> {
    let XtcpVisitorArgs { visitor, shared, req, dashboard, stats_key } = args;
    let proxy_name = req.target_proxy_name.clone();
    let connection_id = req.connection_id;

    let entry =
        shared.lock().expect("shared state poisoned").stcp_get(&proxy_name, &req.secret_key);

    let Some(entry) = entry else {
        warn!(proxy = %proxy_name, "xtcp visitor: no matching owner");
        let mut visitor = visitor;
        let _ = visitor
            .send(&Message {
                session_id: 0,
                payload: Some(Payload::XtcpBindResp(XtcpBindResponse {
                    success: false,
                    bind_addr: String::new(),
                    error: "no matching xtcp owner (name/secret mismatch)".into(),
                    p2p_available: false,
                })),
            })
            .await;
        return Ok(());
    };

    let token = rand_token();
    let mut visitor = visitor;
    let _ = visitor
        .send(&Message {
            session_id: 0,
            payload: Some(Payload::XtcpBindResp(XtcpBindResponse {
                success: true,
                bind_addr: String::new(),
                error: String::new(),
                p2p_available: true,
            })),
        })
        .await;

    // ---- 1. 拉起 owner 的 P2P 协商流 ----
    let owner_stream = match open_yamux_stream(&entry.open_tx).await {
        Ok(s) => s,
        Err(e) => {
            warn!(proxy = %proxy_name, error = %e, "xtcp: open owner stream failed, relaying");
            return stcp::relay_via_stcp(
                visitor,
                &entry.open_tx,
                entry.owner_session_id,
                &proxy_name,
                connection_id,
                dashboard,
                &stats_key,
            )
            .await;
        }
    };
    let mut owner = FramedStream::new(owner_stream);

    let p2p = negotiate(&mut visitor, &mut owner, &proxy_name, connection_id, &token).await;

    match p2p {
        Ok(true) => {
            info!(proxy = %proxy_name, connection_id, "xtcp: P2P established, dropping relay streams");
            metrics::counter!(linkerd_core::metrics::names::XTCP_P2P_SUCCESS_TOTAL).increment(1);
            // 两端已经直接在 UDP 上跑数据，server 侧流可以关掉
            drop(owner);
            drop(visitor);
            Ok(())
        }
        Ok(false) | Err(_) => {
            metrics::counter!(linkerd_core::metrics::names::XTCP_P2P_FAILURE_TOTAL).increment(1);
            info!(proxy = %proxy_name, connection_id, "xtcp: P2P unavailable, falling back to relay");
            // 先告知 owner 走 relay，再关掉 p2p 流（client 侧收到 EOF 会退出协商）
            let _ = owner
                .send(&Message {
                    session_id: 0,
                    payload: Some(Payload::XtcpP2pResult(XtcpP2pResult {
                        success: false,
                        reason: "p2p failed".into(),
                    })),
                })
                .await;
            drop(owner);
            let _ = visitor
                .send(&Message {
                    session_id: 0,
                    payload: Some(Payload::XtcpP2pResult(XtcpP2pResult {
                        success: false,
                        reason: "p2p failed".into(),
                    })),
                })
                .await;
            stcp::relay_via_stcp(
                visitor,
                &entry.open_tx,
                entry.owner_session_id,
                &proxy_name,
                connection_id,
                dashboard,
                &stats_key,
            )
            .await
        }
    }
}

/// 两阶段协商：先各自 STUN 上报公网地址，再交换地址打洞。
/// 返回 `true` 表示 visitor 侧已建立 P2P 数据面。
async fn negotiate(
    visitor: &mut FramedStream<YamuxStream>,
    owner: &mut FramedStream<YamuxStream>,
    proxy_name: &str,
    connection_id: u64,
    token: &str,
) -> LinkerResult<bool> {
    // ---- phase 1: STUN ----
    let owner_req = p2p_req("owner", "", proxy_name, connection_id, token);
    let visitor_req = p2p_req("visitor", "", proxy_name, connection_id, token);
    owner.send(&owner_req).await?;
    visitor.send(&visitor_req).await?;

    let owner_resp = wait_resp(owner, STUN_TIMEOUT).await?;
    let visitor_resp = wait_resp(visitor, STUN_TIMEOUT).await?;
    if owner_resp.external_addr.is_empty() || visitor_resp.external_addr.is_empty() {
        warn!(
            owner_ext = %owner_resp.external_addr,
            visitor_ext = %visitor_resp.external_addr,
            "xtcp: STUN failed on at least one side, cannot punch"
        );
        return Ok(false);
    }
    info!(
        owner_ext = %owner_resp.external_addr,
        visitor_ext = %visitor_resp.external_addr,
        "xtcp: exchanging external addresses"
    );

    // ---- phase 2: 交换地址后打洞 ----
    owner
        .send(&p2p_req("owner", &visitor_resp.external_addr, proxy_name, connection_id, token))
        .await?;
    visitor
        .send(&p2p_req("visitor", &owner_resp.external_addr, proxy_name, connection_id, token))
        .await?;

    // visitor 是可靠 UDP 流的发起方，它的结果就是最终结果
    let visitor_final = wait_resp(visitor, P2P_TIMEOUT).await?;
    Ok(visitor_final.p2p_ready)
}

fn p2p_req(
    role: &str,
    target_addr: &str,
    proxy_name: &str,
    connection_id: u64,
    token: &str,
) -> Message {
    Message {
        session_id: 0,
        payload: Some(Payload::XtcpP2pReq(XtcpP2pRequest {
            role: role.to_string(),
            target_addr: target_addr.to_string(),
            bind_port: 0,
            proxy_name: proxy_name.to_string(),
            connection_id,
            token: token.to_string(),
        })),
    }
}

async fn wait_resp(
    framed: &mut FramedStream<YamuxStream>,
    wait: Duration,
) -> LinkerResult<XtcpP2pResponse> {
    match tokio::time::timeout(wait, framed.recv::<Message>()).await {
        Ok(Ok(Message { payload: Some(Payload::XtcpP2pResp(r)), .. })) => Ok(r),
        Ok(Ok(other)) => Err(LinkerError::Protocol(format!(
            "xtcp: unexpected message during negotiation: {:?}",
            other.payload
        ))),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(LinkerError::Connection("xtcp: p2p negotiation timeout".into())),
    }
}

fn rand_token() -> String {
    use rand::Rng;
    let mut rng = rand::rng();
    let bytes: [u8; 8] = rng.random();
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
