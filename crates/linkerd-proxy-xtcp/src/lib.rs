//! linkerd-proxy-xtcp — XTCP 点对点 NAT 穿透实现
//!
//! 最复杂的代理类型:
//! 1. 用 STUN 检测双方 NAT 类型
//! 2. 尝试 UDP hole punching
//! 3. 打洞失败时回退到中继模式 (走 server 转发)

use linkerd_core::LinkerResult;

pub struct XtcpProxyConfig {
    pub name: String,
    pub local_ip: String,
    pub local_port: u16,
    pub secret_key: String,
}

impl XtcpProxyConfig {
    pub fn validate(&self) -> LinkerResult<()> {
        if self.local_port == 0 {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': local_port must not be 0",
                self.name
            )));
        }
        if self.secret_key.is_empty() {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': secret_key is required",
                self.name
            )));
        }
        Ok(())
    }
}

/// NAT 类型 (简化版，与 STUN 规范对齐)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatType {
    /// 完全锥形 NAT
    FullCone,
    /// 受限锥形 NAT
    RestrictedCone,
    /// 端口受限锥形 NAT
    PortRestrictedCone,
    /// 对称 NAT
    Symmetric,
    /// 未知
    Unknown,
}

/// 判断两个 NAT 是否可打洞
pub fn can_hole_punch(a: NatType, b: NatType) -> bool {
    use NatType::*;
    match (a, b) {
        (FullCone, _) | (_, FullCone) => true,
        (RestrictedCone, RestrictedCone) => true,
        (PortRestrictedCone, PortRestrictedCone) => true,
        _ => false,
    }
}
