//! 包头编解码 —— 固定 32 字节头，小端序。
//!
//! ```text
//!  0                   1                   2                   3
//! +-------------------+-------------------+-------------------+-------------------+
//! | ver(4) | type(4)  |     flags(8)      |           header_len(u16)          |
//! +-------------------+-------------------+-------------------+-------------------+
//! |                              conn_id (u64)                                 |
//! +---------------------------------------------------------------------------+
//! |                                seq (u32)                                   |
//! +---------------------------------------------------------------------------+
//! |                                ack (u32)                                   |
//! +---------------------------------------------------------------------------+
//! |                              ack_bits (u32)                                |
//! +---------------------------------------------------------------------------+
//! |                        timestamp_ms (u32)                                  |
//! +---------------------------------------------------------------------------+
//! |                     window (u32，接收方剩余缓冲字节)                        |
//! +---------------------------------------------------------------------------+
//! |                              payload ...                                   |
//! +---------------------------------------------------------------------------+
//! ```

use linkerd_core::{LinkerError, LinkerResult};

/// 固定头长度（4 + 8 + 4 + 4 + 4 + 4 + 4）
pub const HEADER_LEN: usize = 32;
/// 协议版本
pub const VERSION: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PacketType {
    /// client 建连
    Syn = 1,
    /// server 确认
    SynAck = 2,
    /// 可靠流数据
    Data = 3,
    /// 纯确认
    Ack = 4,
    /// 保活 / RTT 采样
    Ping = 5,
    /// PING 回应
    Pong = 6,
    /// 关闭
    Fin = 7,
    /// 冗余包
    Fec = 8,
}

impl PacketType {
    pub fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            1 => PacketType::Syn,
            2 => PacketType::SynAck,
            3 => PacketType::Data,
            4 => PacketType::Ack,
            5 => PacketType::Ping,
            6 => PacketType::Pong,
            7 => PacketType::Fin,
            8 => PacketType::Fec,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub packet_type: PacketType,
    pub flags: u8,
    /// conn_id 同时充当握手 nonce（随机 64 位），避免额外字段
    pub conn_id: u64,
    /// DATA: 段序号；FEC: 忽略；其他: 0
    pub seq: u32,
    /// 下一个期望的 seq（累计确认点）
    pub ack: u32,
    /// bit i 置位表示 seq = ack + 1 + i 已收到
    pub ack_bits: u32,
    /// 发送时刻（会话内相对毫秒），用于 RTT 观测
    pub timestamp_ms: u32,
    /// 接收方剩余缓冲字节
    pub window: u32,
}

impl Header {
    pub fn new(packet_type: PacketType, conn_id: u64) -> Self {
        Header {
            packet_type,
            flags: 0,
            conn_id,
            seq: 0,
            ack: 0,
            ack_bits: 0,
            timestamp_ms: 0,
            window: 0,
        }
    }

    /// 编码成完整 datagram（头 + payload）
    pub fn encode(&self, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
        out.push((VERSION << 4) | (self.packet_type as u8 & 0x0f));
        out.push(self.flags);
        out.extend_from_slice(&(HEADER_LEN as u16).to_le_bytes());
        out.extend_from_slice(&self.conn_id.to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        out.extend_from_slice(&self.ack.to_le_bytes());
        out.extend_from_slice(&self.ack_bits.to_le_bytes());
        out.extend_from_slice(&self.timestamp_ms.to_le_bytes());
        out.extend_from_slice(&self.window.to_le_bytes());
        out.extend_from_slice(payload);
        out
    }

    /// 解码：返回 (头, payload)。非法包返回错误，调用方应丢弃该包。
    pub fn decode(buf: &[u8]) -> LinkerResult<(Header, &[u8])> {
        if buf.len() < HEADER_LEN {
            return Err(LinkerError::Protocol(format!("udp packet too short: {}", buf.len())));
        }
        let version = buf[0] >> 4;
        if version != VERSION {
            return Err(LinkerError::Protocol(format!("udp packet bad version: {version}")));
        }
        let type_raw = buf[0] & 0x0f;
        let packet_type = PacketType::from_u8(type_raw)
            .ok_or_else(|| LinkerError::Protocol(format!("udp packet bad type: {type_raw}")))?;
        let flags = buf[1];
        let header_len = u16::from_le_bytes([buf[2], buf[3]]) as usize;
        if header_len < HEADER_LEN || header_len > buf.len() {
            return Err(LinkerError::Protocol(format!("udp packet bad header_len: {header_len}")));
        }

        let header = Header {
            packet_type,
            flags,
            conn_id: u64::from_le_bytes(buf[4..12].try_into().map_err(|_| bad_len())?),
            seq: u32::from_le_bytes(buf[12..16].try_into().map_err(|_| bad_len())?),
            ack: u32::from_le_bytes(buf[16..20].try_into().map_err(|_| bad_len())?),
            ack_bits: u32::from_le_bytes(buf[20..24].try_into().map_err(|_| bad_len())?),
            timestamp_ms: u32::from_le_bytes(buf[24..28].try_into().map_err(|_| bad_len())?),
            window: u32::from_le_bytes(buf[28..32].try_into().map_err(|_| bad_len())?),
        };
        Ok((header, &buf[header_len..]))
    }
}

fn bad_len() -> LinkerError {
    LinkerError::Protocol("udp packet truncated".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_roundtrip() {
        let mut h = Header::new(PacketType::Data, 0x1122_3344_5566_7788);
        h.seq = 42;
        h.ack = 7;
        h.ack_bits = 0x8000_0001;
        h.timestamp_ms = 1234;
        h.window = 4 * 1024 * 1024;
        let pkt = h.encode(b"hello");
        assert_eq!(pkt.len(), HEADER_LEN + 5);
        let (got, payload) = Header::decode(&pkt).expect("decode");
        assert_eq!(got, h);
        assert_eq!(payload, b"hello");
    }

    #[test]
    fn test_short_buffer() {
        let pkt = Header::new(PacketType::Ack, 1).encode(&[]);
        assert!(Header::decode(&pkt[..HEADER_LEN - 1]).is_err());
    }

    #[test]
    fn test_bad_version() {
        let mut pkt = Header::new(PacketType::Ack, 1).encode(&[]);
        pkt[0] = (99 << 4) | PacketType::Ack as u8;
        assert!(Header::decode(&pkt).is_err());
    }

    #[test]
    fn test_bad_type() {
        let mut pkt = Header::new(PacketType::Ack, 1).encode(&[]);
        pkt[0] = (VERSION << 4) | 0x0f;
        assert!(Header::decode(&pkt).is_err());
    }

    #[test]
    fn test_bad_header_len() {
        let mut pkt = Header::new(PacketType::Ack, 1).encode(&[]);
        pkt[2..4].copy_from_slice(&1u16.to_le_bytes());
        assert!(Header::decode(&pkt).is_err());

        let mut pkt = Header::new(PacketType::Ack, 1).encode(&[]);
        pkt[2..4].copy_from_slice(&999u16.to_le_bytes());
        assert!(Header::decode(&pkt).is_err());
    }

    #[test]
    fn test_extended_header_is_skipped() {
        let mut pkt = Header::new(PacketType::Ping, 1).encode(b"xy");
        pkt[2..4].copy_from_slice(&(HEADER_LEN as u16 + 2).to_le_bytes());
        pkt.insert(HEADER_LEN, 0);
        pkt.insert(HEADER_LEN, 0);
        let (_, payload) = Header::decode(&pkt).expect("decode");
        assert_eq!(payload, b"xy");
    }
}
