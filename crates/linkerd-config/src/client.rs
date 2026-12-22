use linkerd_core::{LinkerError, LinkerResult};
use serde::Deserialize;

use crate::transport::{TransportMode, TransportSection};

/// 客户端配置
#[derive(Debug, Clone, Deserialize)]
pub struct ClientConfig {
    #[serde(default)]
    pub common: Common,

    /// 根级 `[transport]` 表（`[transport.udp]` 子表）
    #[serde(default)]
    pub transport: TransportSection,

    #[serde(default)]
    pub proxies: Vec<ProxyItem>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct Common {
    pub server_addr: String,
    #[serde(default = "default_server_port")]
    pub server_port: u16,
    pub token: Option<String>,
    #[serde(default)]
    pub tls_enable: bool,
    pub client_id: Option<String>,
    /// CA 证书文件（验证 server 证书）
    pub ca_file: Option<String>,
    /// 跳过证书验证（开发用）
    #[serde(default)]
    pub insecure: bool,
    /// client 证书文件（mTLS）
    pub cert_file: Option<String>,
    pub key_file: Option<String>,
    /// 隧道传输方式：tcp（默认）/ udp
    #[serde(default)]
    pub transport: TransportMode,
    /// UDP 传输时连接服务端的 UDP 端口（默认与 `server_port` 相同）
    ///
    /// 服务端若配置了 `bind_udp_port` 且与 `bind_port` 不同号，这里必须填同一个值。
    pub udp_port: Option<u16>,
}

impl Common {
    /// UDP 传输实际使用的端口
    pub fn effective_udp_port(&self) -> u16 {
        self.udp_port.unwrap_or(self.server_port)
    }
}

fn default_server_port() -> u16 {
    7000
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProxyItem {
    pub name: String,
    #[serde(rename = "type")]
    pub proxy_type: String,
    #[serde(default = "default_local_ip")]
    pub local_ip: String,
    pub local_port: u16,
    pub remote_port: Option<u16>,
    #[serde(default)]
    pub custom_domains: Vec<String>,
    pub secret_key: Option<String>,
    /// 该 proxy 单独指定传输方式（可选，覆盖 `[common] transport`）
    pub transport: Option<TransportMode>,
}

fn default_local_ip() -> String {
    "127.0.0.1".into()
}

impl ClientConfig {
    pub fn from_file(path: &str) -> LinkerResult<Self> {
        let content =
            std::fs::read_to_string(path).map_err(|e| LinkerError::Config(e.to_string()))?;
        let content = crate::interpolate::interpolate(&content);
        let cfg: ClientConfig =
            toml::from_str(&content).map_err(|e| LinkerError::Config(e.to_string()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> LinkerResult<()> {
        if self.common.server_addr.is_empty() {
            return Err(LinkerError::Config("server_addr is required".into()));
        }
        if self.common.server_port == 0 {
            return Err(LinkerError::Config("server_port must not be 0".into()));
        }
        if self.common.transport == TransportMode::Udp {
            self.transport.udp.validate()?;
        }
        for proxy in &self.proxies {
            if proxy.name.is_empty() {
                return Err(LinkerError::Config("proxy name must not be empty".into()));
            }
            if proxy.proxy_type.is_empty() {
                return Err(LinkerError::Config(format!("proxy '{}' missing type", proxy.name)));
            }
            if proxy.transport == Some(TransportMode::Udp) {
                self.transport.udp.validate()?;
            }
        }
        Ok(())
    }
}
