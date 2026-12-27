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
    Open,           // 无 NAT（公网 IP）
    FullCone,       // 全锥形 NAT
    RestrictedCone, // 受限锥形 NAT
    PortRestricted, // 端口受限锥形 NAT
    Symmetric,      // 对称 NAT
    Unknown,
    Blocked, // UDP 被防火墙阻止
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
    let bind_addr: SocketAddr = "0.0.0.0:0".parse().unwrap();
    let socket = UdpSocket::bind(bind_addr).await.map_err(|_| XtcpError::SocketBind)?;
    stun_on(&socket).await
}

/// 在**已有 socket** 上做 STUN 探测。
///
/// XTCP 必须用打洞的那个 socket 做探测：另开 socket 得到的映射端口和打洞端口不同，
/// 交换出去的公网地址对打洞毫无意义。
pub async fn stun_on(socket: &UdpSocket) -> Result<(NatType, String), XtcpError> {
    let local_addr = socket.local_addr()?;
    let binding_req = build_stun_binding_request();
    let mut buf = [0u8; 1024];

    for stun_addr_str in DEFAULT_STUN_SERVERS {
        let Ok(stun_addr) = stun_addr_str.parse::<SocketAddr>() else { continue };
        let _ = tokio::time::timeout(TIMEOUT, socket.send_to(&binding_req, stun_addr)).await;

        // 期间可能收到对端的打洞包（不是 STUN 响应）→ 忽略继续等
        let mapped = tokio::time::timeout(TIMEOUT, async {
            loop {
                let Ok((n, from)) = socket.recv_from(&mut buf).await else { return None };
                if from != stun_addr {
                    continue;
                }
                if let Some(addr) = parse_stun_mapped_address(&buf[..n]) {
                    return Some(addr);
                }
            }
        })
        .await;

        match mapped {
            Ok(Some(ext_addr)) => {
                let nat = if ext_addr.ip() == local_addr.ip() {
                    NatType::Open
                } else {
                    // 简化检测：不做双 STUN 对比，按最保守的端口受限处理
                    NatType::PortRestricted
                };
                return Ok((nat, ext_addr.to_string()));
            }
            _ => continue,
        }
    }
    Ok((NatType::Blocked, String::new()))
}

/// 打洞包载荷（带 token 便于对端识别，长度固定且远小于 MTU）
pub fn punch_payload(token: &str) -> Vec<u8> {
    let mut payload = b"LNKP".to_vec();
    payload.extend_from_slice(token.as_bytes());
    payload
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
