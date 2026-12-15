//! linkerd-proxy-stcp — STCP (Secret TCP) 代理实现
//!
//! 与普通 TCP 的区别: Server 不暴露端口，只有知道 secret_key 的 visitor 才能访问。
//! 类似 frp 的 stcp 模式。

use linkerd_core::LinkerResult;

pub struct StcpProxyConfig {
    pub name: String,
    pub local_ip: String,
    pub local_port: u16,
    pub secret_key: String,
}

impl StcpProxyConfig {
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
