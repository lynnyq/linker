//! linkerd-proxy-stcp — STCP (Secret TCP) 代理
//!
//! 定义配置类型和校验逻辑。核心 registry + relay 在 server/client crate 里实现。

use linkerd_core::LinkerResult;

#[derive(Debug, Clone)]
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
