use linkerd_core::{LinkerError, LinkerResult};
use serde::Deserialize;

use crate::transport::{TransportMode, TransportSection};

/// 服务端配置
#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub common: Common,

    /// 根级 `[transport]` 表（`[transport.udp]` 子表）
    #[serde(default)]
    pub transport: TransportSection,

    #[serde(default)]
    pub dashboard: DashboardConfig,

    #[serde(default)]
    pub metrics: MetricsConfig,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct Common {
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,
    #[serde(default = "default_bind_port")]
    pub bind_port: u16,
    pub bind_udp_port: Option<u16>,
    pub token: Option<String>,
    #[serde(default)]
    pub tls_only: bool,
    pub cert_file: Option<String>,
    pub key_file: Option<String>,
    /// CA 证书文件（验证 client 证书）
    pub ca_file: Option<String>,
    /// 是否开启 mTLS 双向证书验证
    #[serde(default)]
    pub mtls_enable: bool,
    /// 隧道传输方式：tcp（默认）/ udp
    /// 选 udp 时服务端同时监听 TCP（作为 client 回退通道）
    #[serde(default)]
    pub transport: TransportMode,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DashboardConfig {
    #[serde(default = "default_dashboard_enabled")]
    pub enabled: bool,
    #[serde(default = "default_dashboard_addr")]
    pub addr: String,
    #[serde(default = "default_dashboard_port")]
    pub port: u16,
    pub user: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MetricsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_metrics_addr")]
    pub addr: String,
    #[serde(default = "default_metrics_port")]
    pub port: u16,
}

fn default_bind_addr() -> String {
    "0.0.0.0".into()
}
fn default_bind_port() -> u16 {
    7000
}
fn default_dashboard_enabled() -> bool {
    true
}
fn default_dashboard_addr() -> String {
    "0.0.0.0".into()
}
fn default_dashboard_port() -> u16 {
    7002
}
fn default_metrics_addr() -> String {
    "0.0.0.0".into()
}
fn default_metrics_port() -> u16 {
    7003
}

impl Default for DashboardConfig {
    fn default() -> Self {
        DashboardConfig {
            enabled: default_dashboard_enabled(),
            addr: default_dashboard_addr(),
            port: default_dashboard_port(),
            user: None,
            password: None,
        }
    }
}

impl Default for MetricsConfig {
    fn default() -> Self {
        MetricsConfig { enabled: true, addr: default_metrics_addr(), port: default_metrics_port() }
    }
}

impl ServerConfig {
    pub fn from_file(path: &str) -> LinkerResult<Self> {
        let content =
            std::fs::read_to_string(path).map_err(|e| LinkerError::Config(e.to_string()))?;
        let content = crate::interpolate::interpolate(&content);
        let cfg: ServerConfig =
            toml::from_str(&content).map_err(|e| LinkerError::Config(e.to_string()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> LinkerResult<()> {
        if self.common.bind_port == 0 {
            return Err(LinkerError::Config("bind_port must not be 0".into()));
        }
        if self.common.transport == TransportMode::Udp {
            self.transport.udp.validate()?;
        }
        Ok(())
    }
}
