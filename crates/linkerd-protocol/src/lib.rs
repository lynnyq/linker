//! linkerd-protocol — Protobuf 协议编解码
//!
//! 消息定义在 `proto/linker.proto`，通过 prost-build 在编译时生成。
//! 这里提供 encode / decode 辅助函数和信封封装。

pub mod linker {
    include!(concat!(env!("OUT_DIR"), "/linker.protocol.v1.rs"));
}

pub mod framed;

pub use framed::FramedStream;
pub use linker::*;

use linkerd_core::LinkerResult;

// Protocol header magic (4 bytes) + payload length (4 bytes)
pub const PROTOCOL_MAGIC: &[u8; 4] = b"LNKR";

/// 单条协议消息最大允许长度（防止恶意 peer 发大 frame OOM server）
/// 16MB 足够装下最大的 HTTP header + proxy metadata，UDP relay 也够
pub const MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;

/// 把任意 prost Message 编码为 [magic][u32 length][payload]
pub fn encode<T: prost::Message>(msg: &T) -> LinkerResult<Vec<u8>> {
    let bytes = msg.encode_to_vec();
    let mut buf = Vec::with_capacity(8 + bytes.len());
    buf.extend_from_slice(PROTOCOL_MAGIC);
    buf.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    buf.extend_from_slice(&bytes);
    Ok(buf)
}

/// 从字节流中解码一个完整的 prost Message
///
/// 返回 (解码后的 message, 剩余未消费的字节)
pub fn decode<T: prost::Message + Default>(buf: &[u8]) -> LinkerResult<Option<(T, &[u8])>> {
    if buf.len() < 8 {
        return Ok(None);
    }
    if &buf[..4] != PROTOCOL_MAGIC {
        return Err(linkerd_core::LinkerError::Protocol("invalid protocol magic".into()));
    }
    let len = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    if len > MAX_MESSAGE_SIZE {
        return Err(linkerd_core::LinkerError::Protocol(format!(
            "message too large: {len} > {MAX_MESSAGE_SIZE} (possible OOM attack)"
        )));
    }
    if buf.len() < 8 + len {
        return Ok(None); // 数据不完整
    }
    let msg = T::decode(&buf[8..8 + len])?;
    Ok(Some((msg, &buf[8 + len..])))
}

/// 一个简单的消息枚举，统一信封
#[derive(Debug, Clone)]
pub enum AnyMessage {
    HandshakeRequest(HandshakeRequest),
    HandshakeResponse(HandshakeResponse),
    NewProxyRequest(NewProxyRequest),
    NewProxyResponse(NewProxyResponse),
    CloseProxyRequest(CloseProxyRequest),
    CloseProxyResponse(CloseProxyResponse),
    Heartbeat(Heartbeat),
    HeartbeatAck(HeartbeatAck),
    TcpProxyRequest(TcpProxyRequest),
    TcpProxyResponse(TcpProxyResponse),
}
