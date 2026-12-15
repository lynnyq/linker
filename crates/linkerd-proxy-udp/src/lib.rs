//! linkerd-proxy-udp — UDP 代理实现
//!
//! 无连接协议，server 端需要维护每个客户端地址的会话表。
//! 会话超时默认 60s。

use linkerd_core::LinkerResult;

pub struct UdpProxyConfig {
    pub name: String,
    pub local_ip: String,
    pub local_port: u16,
    pub remote_port: Option<u16>,
}

impl UdpProxyConfig {
    pub fn validate(&self) -> LinkerResult<()> {
        if self.local_port == 0 {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': local_port must not be 0",
                self.name
            )));
        }
        Ok(())
    }
}

/// UDP 默认会话超时 (秒)
pub const DEFAULT_UDP_SESSION_TIMEOUT: u64 = 60;
