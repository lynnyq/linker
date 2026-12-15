//! linkerd-proxy-http — HTTP/HTTPS 代理实现
//!
//! Server 端监听 80/443，根据 Host header 路由到不同的 client 本地服务。
//! 支持自定义域名、URL 前缀剥离。

use linkerd_core::LinkerResult;

pub struct HttpProxyConfig {
    pub name: String,
    pub local_ip: String,
    pub local_port: u16,
    pub custom_domains: Vec<String>,
    pub sub_path: Option<String>,
    pub host_header_rewrite: Option<String>,
}

impl HttpProxyConfig {
    pub fn validate(&self) -> LinkerResult<()> {
        if self.local_port == 0 {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': local_port must not be 0",
                self.name
            )));
        }
        if self.custom_domains.is_empty() {
            return Err(linkerd_core::LinkerError::Config(format!(
                "proxy '{}': at least one custom_domain required",
                self.name
            )));
        }
        Ok(())
    }
}
