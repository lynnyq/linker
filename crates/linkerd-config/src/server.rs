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
    /// HTTP 代理共享的 ingress 端口（默认 8080）
    #[serde(default)]
    pub http_ingress_port: Option<u16>,
    /// SOCKS 出站默认拒绝 loopback / 私网 / 链路本地 / 组播目标
    #[serde(default = "default_true")]
    pub socks_deny_private: bool,
    /// SOCKS 出站白名单（CIDR），命中即放行（仍然受 deny_private 之外的规则约束）
    #[serde(default)]
    pub socks_allowed_cidrs: Vec<String>,
    /// 会话空闲超时（秒），默认 3 × 心跳间隔 = 90s
    #[serde(default)]
    pub session_idle_timeout_secs: Option<u64>,
    /// 单个 UDP proxy 的最大并发会话数（默认 1024）
    #[serde(default)]
    pub udp_session_limit: Option<usize>,
    /// 单个 UDP 会话的空闲回收时间（秒，默认 60）
    #[serde(default)]
    pub udp_session_idle_secs: Option<u64>,
}

/// 默认会话空闲超时：客户端 30s 一次心跳，允许 3 次丢失
pub const DEFAULT_SESSION_IDLE_TIMEOUT_SECS: u64 = 90;
/// 默认 UDP proxy 会话上限
pub const DEFAULT_UDP_SESSION_LIMIT: usize = 1024;
/// 默认 UDP 会话空闲回收时间
pub const DEFAULT_UDP_SESSION_IDLE_SECS: u64 = 60;
/// 默认 HTTP ingress 端口
pub const DEFAULT_HTTP_INGRESS_PORT: u16 = 8080;

impl Common {
    pub fn effective_http_ingress_port(&self) -> u16 {
        self.http_ingress_port.unwrap_or(DEFAULT_HTTP_INGRESS_PORT)
    }

    pub fn effective_session_idle_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.session_idle_timeout_secs.unwrap_or(DEFAULT_SESSION_IDLE_TIMEOUT_SECS),
        )
    }

    pub fn effective_udp_session_limit(&self) -> usize {
        self.udp_session_limit.unwrap_or(DEFAULT_UDP_SESSION_LIMIT)
    }

    pub fn effective_udp_session_idle(&self) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.udp_session_idle_secs.unwrap_or(DEFAULT_UDP_SESSION_IDLE_SECS),
        )
    }
}

fn default_true() -> bool {
    true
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
        if self.common.bind_udp_port == Some(0) {
            return Err(LinkerError::Config("bind_udp_port must not be 0".into()));
        }
        if self.common.http_ingress_port == Some(0) {
            return Err(LinkerError::Config("http_ingress_port must not be 0".into()));
        }

        // ---- TLS / mTLS 组合 ----
        match (&self.common.cert_file, &self.common.key_file) {
            (Some(_), None) | (None, Some(_)) => {
                return Err(LinkerError::Config(
                    "cert_file and key_file must be configured together".into(),
                ));
            }
            _ => {}
        }
        if self.common.tls_only && self.common.cert_file.is_none() {
            return Err(LinkerError::Config(
                "tls_only = true requires cert_file and key_file".into(),
            ));
        }
        if self.common.mtls_enable {
            if !self.common.tls_only {
                return Err(LinkerError::Config(
                    "mtls_enable = true requires tls_only = true".into(),
                ));
            }
            if self.common.ca_file.is_none() {
                return Err(LinkerError::Config("mtls_enable = true requires ca_file".into()));
            }
        }

        // 白名单 CIDR 语法校验
        for cidr in &self.common.socks_allowed_cidrs {
            linkerd_core::net::parse_cidr(cidr).map_err(|e| {
                LinkerError::Config(format!("invalid socks_allowed_cidrs '{cidr}': {e}"))
            })?;
        }

        // ---- Dashboard 凭据成对校验 ----
        match (&self.dashboard.user, &self.dashboard.password) {
            (Some(u), Some(p)) => {
                if u.is_empty() || p.is_empty() {
                    return Err(LinkerError::Config(
                        "dashboard.user and dashboard.password must not be empty".into(),
                    ));
                }
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(LinkerError::Config(
                    "dashboard.user and dashboard.password must be configured together".into(),
                ));
            }
            _ => {}
        }

        // ---- 端口冲突 ----
        let dashboard_bind_conflict = self.dashboard.addr == self.common.bind_addr
            || self.dashboard.addr == "0.0.0.0"
            || self.common.bind_addr == "0.0.0.0";
        if self.dashboard.enabled {
            if self.dashboard.port == 0 {
                return Err(LinkerError::Config("dashboard.port must not be 0".into()));
            }
            if self.dashboard.port == self.common.bind_port && dashboard_bind_conflict {
                return Err(LinkerError::Config(
                    "dashboard.port conflicts with common.bind_port".into(),
                ));
            }
        }
        if self.metrics.enabled {
            if self.metrics.port == 0 {
                return Err(LinkerError::Config("metrics.port must not be 0".into()));
            }
            let metrics_bind_conflict = self.metrics.addr == self.common.bind_addr
                || self.metrics.addr == "0.0.0.0"
                || self.common.bind_addr == "0.0.0.0";
            if self.metrics.port == self.common.bind_port && metrics_bind_conflict {
                return Err(LinkerError::Config(
                    "metrics.port conflicts with common.bind_port".into(),
                ));
            }
            let dashboard_metrics_conflict = self.dashboard.addr == self.metrics.addr
                || self.dashboard.addr == "0.0.0.0"
                || self.metrics.addr == "0.0.0.0";
            if self.dashboard.enabled
                && self.metrics.port == self.dashboard.port
                && dashboard_metrics_conflict
            {
                return Err(LinkerError::Config(
                    "metrics.port conflicts with dashboard.port".into(),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_config() -> ServerConfig {
        ServerConfig {
            common: Common { bind_port: 7000, ..Common::default() },
            transport: TransportSection::default(),
            dashboard: DashboardConfig::default(),
            metrics: MetricsConfig::default(),
        }
    }

    #[test]
    fn dashboard_credentials_must_be_paired() {
        let mut cfg = base_config();
        cfg.dashboard.user = Some("admin".into());
        assert!(cfg.validate().is_err(), "only user must fail");

        let mut cfg = base_config();
        cfg.dashboard.password = Some("secret".into());
        assert!(cfg.validate().is_err(), "only password must fail");

        let mut cfg = base_config();
        cfg.dashboard.user = Some(String::new());
        cfg.dashboard.password = Some("secret".into());
        assert!(cfg.validate().is_err(), "empty user must fail");

        let mut cfg = base_config();
        cfg.dashboard.user = Some("admin".into());
        cfg.dashboard.password = Some(String::new());
        assert!(cfg.validate().is_err(), "empty password must fail");

        let mut cfg = base_config();
        cfg.dashboard.user = Some("admin".into());
        cfg.dashboard.password = Some("secret".into());
        if let Err(e) = cfg.validate() {
            panic!("paired credentials must pass, got: {e}");
        }
    }

    #[test]
    fn wildcard_addr_counts_as_port_conflict() {
        let mut cfg = base_config();
        cfg.common.bind_addr = "127.0.0.1".into();
        cfg.common.bind_port = 7000;
        cfg.dashboard.addr = "0.0.0.0".into();
        cfg.dashboard.port = 7000;
        assert!(cfg.validate().is_err(), "0.0.0.0 dashboard conflicts with 127.0.0.1 bind");
    }
}
