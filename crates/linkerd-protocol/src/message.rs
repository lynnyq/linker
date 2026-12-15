//! 协议消息定义（临时定义，后续替换为 prost 编译产物）
//!
//! 正式实现时应将 proto/linker.proto 通过 prost-build 编译，
//! 这里先手写最小结构体让编译通过。

use linkerd_core::LinkerResult;
use prost::Message as ProstMessage;

/// 协议消息顶层封装
#[derive(Debug, Clone)]
pub struct Message {
    pub session_id: u32,
    pub payload: Payload,
}

#[derive(Debug, Clone)]
pub enum Payload {
    HandshakeRequest(HandshakeRequest),
    HandshakeResponse(HandshakeResponse),
    NewProxyRequest(NewProxyRequest),
    NewProxyResponse(NewProxyResponse),
    Heartbeat(Heartbeat),
    HeartbeatAck(HeartbeatAck),
    TcpProxyRequest(TcpProxyRequest),
    Unknown(String),
}

#[derive(Debug, Clone, Default)]
pub struct HandshakeRequest {
    pub version: String,
    pub token: String,
    pub client_id: String,
}

#[derive(Debug, Clone, Default)]
pub struct HandshakeResponse {
    pub session_id: u32,
    pub success: bool,
    pub error: String,
}

#[derive(Debug, Clone, Default)]
pub struct NewProxyRequest {
    pub proxy_name: String,
    pub proxy_type: String,
    pub config: std::collections::HashMap<String, String>,
}

#[derive(Debug, Clone, Default)]
pub struct NewProxyResponse {
    pub success: bool,
    pub remote_port: u32,
    pub custom_domain: String,
    pub error: String,
}

#[derive(Debug, Clone, Default)]
pub struct Heartbeat {
    pub timestamp: u64,
}

#[derive(Debug, Clone, Default)]
pub struct HeartbeatAck {
    pub timestamp: u64,
}

#[derive(Debug, Clone, Default)]
pub struct TcpProxyRequest {
    pub connection_id: u64,
    pub target_proxy_name: String,
    pub source_addr: String,
}

impl Message {
    pub fn encode(&self) -> LinkerResult<Vec<u8>> {
        // TODO: 替换为真正的 prost 编码
        Ok(Vec::new())
    }

    pub fn decode(_bytes: &[u8]) -> LinkerResult<Self> {
        // TODO: 替换为真正的 prost 解码
        Err(linkerd_core::LinkerError::Protocol("prost codec not yet implemented".to_string()))
    }
}
