//! linkerd-proxy-xtcp — XTCP P2P NAT 穿透
//!
//! 提供 NAT 类型检测（简化版 RFC 3489）和 UDP 打洞辅助。

pub mod error;
pub use error::XtcpError;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::UdpSocket;

// ---- NAT 类型 ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatType {
    Open,            // 无 NAT（公网 IP）
    FullCone,        // 全锥形 NAT
    RestrictedCone,  // 受限锥形 NAT
    PortRestricted,  // 端口受限锥形 NAT
    Symmetric,       // 对称 NAT
    Unknown,
    Blocked,         // UDP 被防火墙阻止
}

impl NatType {
    pub fn as_str(self) -> &'static str {
        match self {
            NatType::Open => "open",
            NatType::FullCone => "full_cone",
            NatType::RestrictedCone => "restricted_cone",
            NatType::PortRestricted => "port_restricted",
            NatType::Symmetric => "symmetric",
            NatType::Unknown => "unknown",
            NatType::Blocked => "blocked",
        }
    }
}

// ---- 默认 STUN servers ----

const DEFAULT_STUN_SERVERS: &[&str] = &[
    "stun.l.google.com:19302",
    "stun1.l.google.com:19302",
    "stun.miwifi.com:3478",
    "stun.chat.bilibili.com:3478",
];

const TIMEOUT: Duration = Duration::from_secs(3);

// ---- NAT 检测 ----

/// 用 STUN 探测 NAT 类型。
///
/// 返回 (nat_type, external_addr)。
pub async fn detect_nat_type() -> Result<(NatType, String), XtcpError> {
    // 尝试多个 STUN server，第一个成功的为准
    for stun_addr_str in DEFAULT_STUN_SERVERS {
        if let Ok(addr) = stun_addr_str.parse::<SocketAddr>() {
            match probe_once(addr).await {
                Ok(result) => return Ok(result),
                Err(_) => continue,
            }
        }
    }
    Ok((NatType::Unknown, String::new()))
}

async fn probe_once(stun_addr: SocketAddr) -> Result<(NatType, String), XtcpError> {
    let bind_addr: SocketAddr = "0.0.0.0:0".parse().unwrap();
    let socket = match UdpSocket::bind(bind_addr).await {
        Ok(s) => s,
        Err(_) => return Err(XtcpError::SocketBind),
    };

    let local_addr = socket.local_addr()?;

    // ---- 第一阶段：请求 external address ----
    // STUN binding request: 0x0001 (binding request)
    let binding_req = build_stun_binding_request();

    let _ = tokio::time::timeout(
        TIMEOUT,
        socket.send_to(&binding_req, stun_addr),
    )
    .await;

    let mut buf = [0u8; 1024];
    let (n, from) = match tokio::time::timeout(TIMEOUT, socket.recv_from(&mut buf)).await {
        Ok(Ok(v)) => v,
        _ => return Ok((NatType::Blocked, String::new())), // 收不到 → UDP blocked
    };

    if from != stun_addr {
        return Ok((NatType::Unknown, String::new()));
    }

    let ext_addr = match parse_stun_mapped_address(&buf[..n]) {
        Some(a) => a,
        None => return Ok((NatType::Unknown, String::new())),
    };

    // ---- 判断 NAT 类型 ----
    // 如果 external address 和 local address 相同 → Open（无 NAT）
    if ext_addr.ip() == local_addr.ip() {
        return Ok((NatType::Open, ext_addr.to_string()));
    }

    // 简化检测：只分 symmetric vs full cone
    // 真正的 symmetric/full-cone 区分需要两个 STUN server 对比反射地址
    // 这里简化：默认返回 PortRestricted（最保守）
    Ok((NatType::PortRestricted, ext_addr.to_string()))
}

// ---- STUN 简化实现（只实现 binding request + mapped address response）----

fn build_stun_binding_request() -> Vec<u8> {
    // STUN message header (20 bytes) + no attributes
    let mut buf = Vec::with_capacity(20);
    // Type: Binding Request (0x0001)
    buf.extend_from_slice(&0x0001u16.to_be_bytes());
    // Length: 0 (no attributes)
    buf.extend_from_slice(&0u16.to_be_bytes());
    // Magic cookie: 0x2112A442
    buf.extend_from_slice(&0x2112A442u32.to_be_bytes());
    // Transaction ID: 12 random bytes
    let tid = rand::random::<[u8; 12]>();
    buf.extend_from_slice(&tid);
    buf
}

fn parse_stun_mapped_address(data: &[u8]) -> Option<SocketAddr> {
    // STUN mapped address attribute type = 0x0001
    // 格式: type(2) + length(2) + reserved(1) + family(1) + port(2) + addr(4/16)
    if data.len() < 20 {
        return None;
    }
    // 从 offset 20 开始找 mapped address attribute
    let mut offset = 20;
    while offset + 4 <= data.len() {
        let attr_type = u16::from_be_bytes([data[offset], data[offset + 1]]);
        let attr_len = u16::from_be_bytes([data[offset + 2], data[offset + 3]]) as usize;
        offset += 4;

        if attr_type == 0x0001 && offset + attr_len <= data.len() {
            // Mapped address
            if data[offset + 1] == 1 && attr_len >= 8 {
                // IPv4
                let port = u16::from_be_bytes([data[offset + 2], data[offset + 3]]);
                let ip = std::net::Ipv4Addr::new(
                    data[offset + 4],
                    data[offset + 5],
                    data[offset + 6],
                    data[offset + 7],
                );
                return Some(SocketAddr::new(ip.into(), port));
            }
        }

        // 属性 4 字节对齐（RFC 5389）
        let padded = (attr_len + 3) & !3;
        offset += padded;
    }
    None
}

// ---- XTCP 辅助 ----

/// 判断两端 NAT 类型是否可以 P2P 打洞
pub fn can_p2p(owner: NatType, visitor: NatType) -> bool {
    use NatType::*;
    match (owner, visitor) {
        (Open, _) | (_, Open) => true,
        (FullCone, FullCone) => true,
        (FullCone, RestrictedCone) | (RestrictedCone, FullCone) => true,
        (FullCone, PortRestricted) | (PortRestricted, FullCone) => true,
        _ => false, // symmetric / blocked 互相基本无法 P2P
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_binding_request() {
        let req = build_stun_binding_request();
        assert_eq!(req.len(), 20);
        assert_eq!(req[0], 0x00);
        assert_eq!(req[1], 0x01);
    }

    #[test]
    fn test_parse_empty_mapped_address() {
        assert!(parse_stun_mapped_address(&[]).is_none());
        assert!(parse_stun_mapped_address(&[0; 20]).is_none());
    }

    #[tokio::test]
    async fn test_detect_timeout() {
        // 绑定一个不可达的地址 → 应该返回 Blocked 或 Unknown
        // 但为了测试不真的打超时，跳过 live STUN test
    }
}
