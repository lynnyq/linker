use linkerd_core::{LinkerError, LinkerResult};
use serde::{Deserialize, Serialize};

use crate::transport::{TransportMode, TransportSection};

/// 客户端配置
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct ClientConfig {
    #[serde(default)]
    pub common: Common,

    /// 根级 `[transport]` 表（`[transport.udp]` 子表）
    #[serde(default, skip_serializing_if = "TransportSection::is_default")]
    pub transport: TransportSection,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proxies: Vec<ProxyItem>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, Default)]
pub struct Common {
    pub server_addr: String,
    #[serde(default = "default_server_port")]
    pub server_port: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default)]
    pub tls_enable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    /// CA 证书文件（验证 server 证书）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<String>,
    /// 跳过证书验证（开发用）
    #[serde(default)]
    pub insecure: bool,
    /// client 证书文件（mTLS）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert_file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_file: Option<String>,
    /// 隧道传输方式：tcp（默认）/ udp
    #[serde(default)]
    pub transport: TransportMode,
    /// UDP 传输时连接服务端的 UDP 端口（默认与 `server_port` 相同）
    ///
    /// 服务端若配置了 `bind_udp_port` 且与 `bind_port` 不同号，这里必须填同一个值。
    #[serde(skip_serializing_if = "Option::is_none")]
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

/// STCP / XTCP 的角色
///
/// - `Server`（默认）：本端持有后端服务，把 `local_ip:local_port` 作为后端地址注册给服务端
/// - `Visitor`：本端是访问方，在 `local_ip:local_port` 起本地监听，把连接穿透到 owner 的后端
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyRole {
    #[default]
    Server,
    Visitor,
}

impl ProxyRole {
    pub fn as_str(self) -> &'static str {
        match self {
            ProxyRole::Server => "server",
            ProxyRole::Visitor => "visitor",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct ProxyItem {
    pub name: String,
    #[serde(rename = "type")]
    pub proxy_type: String,
    #[serde(default = "default_local_ip")]
    pub local_ip: String,
    pub local_port: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub custom_domains: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret_key: Option<String>,
    /// SOCKS 认证用户名（可选；密码复用 `secret_key`）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// 该 proxy 单独指定传输方式（可选，覆盖 `[common] transport`）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<TransportMode>,
    /// STCP / XTCP 的角色（其它类型忽略）
    #[serde(default, skip_serializing_if = "is_server_role")]
    pub role: ProxyRole,
}

fn is_server_role(role: &ProxyRole) -> bool {
    *role == ProxyRole::Server
}

fn default_local_ip() -> String {
    "127.0.0.1".into()
}

/// 支持的 proxy 类型（与 server 端注册分发一致）
pub const PROXY_TYPES: [&str; 6] = ["tcp", "udp", "http", "stcp", "xtcp", "socks"];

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

        // ---- TLS 组合 ----
        match (&self.common.cert_file, &self.common.key_file) {
            (Some(_), None) | (None, Some(_)) => {
                return Err(LinkerError::Config(
                    "cert_file and key_file must be configured together".into(),
                ));
            }
            (Some(_), Some(_)) if !self.common.tls_enable => {
                return Err(LinkerError::Config(
                    "cert_file/key_file (mTLS) requires tls_enable = true".into(),
                ));
            }
            _ => {}
        }
        // insecure = true 时 ca_file 会被忽略（跳过一切证书校验），这是有意为之的覆盖面选择

        let mut seen = std::collections::HashSet::new();
        for proxy in &self.proxies {
            if proxy.name.is_empty() {
                return Err(LinkerError::Config("proxy name must not be empty".into()));
            }
            if !seen.insert(proxy.name.as_str()) {
                return Err(LinkerError::Config(format!("duplicate proxy name '{}'", proxy.name)));
            }
            let ptype = proxy.proxy_type.to_lowercase();
            if !PROXY_TYPES.contains(&ptype.as_str()) {
                return Err(LinkerError::Config(format!(
                    "proxy '{}': unknown type '{}' (expected one of {:?})",
                    proxy.name, proxy.proxy_type, PROXY_TYPES
                )));
            }
            if proxy.local_port == 0 {
                return Err(LinkerError::Config(format!(
                    "proxy '{}': local_port must not be 0",
                    proxy.name
                )));
            }
            if matches!(ptype.as_str(), "tcp" | "udp" | "http" | "socks")
                && proxy.local_ip.is_empty()
            {
                return Err(LinkerError::Config(format!(
                    "proxy '{}': local_ip must not be empty",
                    proxy.name
                )));
            }
            if ptype == "udp" {
                proxy.local_ip.parse::<std::net::IpAddr>().map_err(|e| {
                    LinkerError::Config(format!(
                        "proxy '{}': invalid local_ip '{}': {}",
                        proxy.name, proxy.local_ip, e
                    ))
                })?;
            }
            // remote_port = 0 显式表示让服务端分配随机端口；缺失时由服务端校验并报错
            if proxy.transport == Some(TransportMode::Udp) {
                self.transport.udp.validate()?;
            }
            match ptype.as_str() {
                "http" => {
                    if self.common.client_id.as_deref().unwrap_or("").is_empty() {
                        return Err(LinkerError::Config(format!(
                            "proxy '{}': http proxy requires [common] client_id to be configured",
                            proxy.name
                        )));
                    }
                    if proxy.custom_domains.is_empty() {
                        return Err(LinkerError::Config(format!(
                            "proxy '{}': http proxy requires custom_domains",
                            proxy.name
                        )));
                    }
                }
                "stcp" | "xtcp" => {
                    if proxy.secret_key.as_deref().unwrap_or("").is_empty() {
                        return Err(LinkerError::Config(format!(
                            "proxy '{}': {} proxy requires secret_key",
                            proxy.name, ptype
                        )));
                    }
                }
                "socks" => {
                    if proxy.username.is_some() && proxy.secret_key.is_none() {
                        return Err(LinkerError::Config(format!(
                            "proxy '{}': socks username requires secret_key as password",
                            proxy.name
                        )));
                    }
                }
                _ => {
                    if proxy.role == ProxyRole::Visitor {
                        return Err(LinkerError::Config(format!(
                            "proxy '{}': role = \"visitor\" only applies to stcp/xtcp",
                            proxy.name
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// 序列化为 TOML 文本（GUI 保存配置档时用）
    pub fn to_toml(&self) -> LinkerResult<String> {
        toml::to_string_pretty(self).map_err(|e| LinkerError::Config(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 覆盖 [common] 全部可选字段、四种代理与 [transport.udp] 全套参数
    const SAMPLE: &str = r#"
[common]
server_addr = "linker.example.com"
server_port = 7001
token = "dev-token"
tls_enable = true
client_id = "my-machine-01"
ca_file = "/etc/linker/ca.pem"
insecure = true
cert_file = "/etc/linker/client.pem"
key_file = "/etc/linker/client.key"
transport = "udp"
udp_port = 7002

[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6000

[[proxies]]
name = "web"
type = "http"
local_ip = "0.0.0.0"
local_port = 8080
custom_domains = ["www.example.com", "example.com"]

[[proxies]]
name = "secret-db"
type = "stcp"
local_ip = "127.0.0.1"
local_port = 5432
secret_key = "s3cret"

[[proxies]]
name = "rdp"
type = "tcp"
local_port = 3389
transport = "udp"

[transport.udp]
mtu = 1400
window = 1048576
keepalive_ms = 10000
handshake_timeout_ms = 3000
fallback_to_tcp = false

[transport.udp.fec]
enabled = true
data_shards = 10
parity_shards = 3
adaptive = false

[transport.udp.pacing]
enabled = true
max_rate_mbps = 20
gain = 1.5
"#;

    fn scratch_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("linkerd-config-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create scratch dir");
        dir
    }

    #[test]
    fn round_trip_preserves_all_fields() {
        let dir = scratch_dir("round-trip");
        let src = dir.join("client.toml");
        std::fs::write(&src, SAMPLE).expect("write sample");

        let first = ClientConfig::from_file(src.to_str().unwrap()).expect("parse sample");
        let text = first.to_toml().expect("serialize");

        let dst = dir.join("round-trip.toml");
        std::fs::write(&dst, &text).expect("write serialized");
        let second = ClientConfig::from_file(dst.to_str().unwrap()).expect("reparse serialized");

        assert_eq!(first, second, "round-trip 后字段必须完全一致：\n{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn serialize_skips_none_and_default_sections() {
        let cfg = ClientConfig {
            common: Common { server_addr: "127.0.0.1".into(), ..Common::default() },
            transport: TransportSection::default(),
            proxies: vec![ProxyItem {
                name: "ssh".into(),
                proxy_type: "tcp".into(),
                local_ip: "127.0.0.1".into(),
                local_port: 22,
                remote_port: Some(6000),
                custom_domains: Vec::new(),
                secret_key: None,
                username: None,
                transport: None,
                role: ProxyRole::Server,
            }],
        };
        let text = cfg.to_toml().expect("serialize minimal");

        assert!(!text.contains("token"), "空 token 不应写出:\n{text}");
        assert!(!text.contains("custom_domains"), "空域名列表不应写出:\n{text}");
        assert!(!text.contains("secret_key"), "空 secret_key 不应写出:\n{text}");
        assert!(!text.contains("[transport"), "默认 transport 不应写出:\n{text}");

        let reparsed: ClientConfig = toml::from_str(&text).expect("reparse minimal");
        assert_eq!(reparsed.proxies[0].remote_port, Some(6000));
        assert!(reparsed.transport.is_default());
    }

    #[test]
    fn http_proxy_requires_client_id() {
        let mut cfg = ClientConfig {
            common: Common {
                server_addr: "127.0.0.1".into(),
                server_port: 7000,
                ..Common::default()
            },
            transport: TransportSection::default(),
            proxies: vec![ProxyItem {
                name: "web".into(),
                proxy_type: "http".into(),
                local_ip: "127.0.0.1".into(),
                local_port: 8080,
                remote_port: None,
                custom_domains: vec!["example.com".into()],
                secret_key: None,
                username: None,
                transport: None,
                role: ProxyRole::Server,
            }],
        };
        assert!(cfg.validate().is_err(), "http proxy without client_id must fail");

        cfg.common.client_id = Some("client-1".into());
        assert!(cfg.validate().is_ok(), "http proxy with client_id must pass");
    }

    #[test]
    fn udp_proxy_requires_valid_local_ip() {
        let cfg = ClientConfig {
            common: Common {
                server_addr: "127.0.0.1".into(),
                server_port: 7000,
                ..Common::default()
            },
            transport: TransportSection::default(),
            proxies: vec![ProxyItem {
                name: "dns".into(),
                proxy_type: "udp".into(),
                local_ip: "not-an-ip".into(),
                local_port: 53,
                remote_port: Some(5353),
                custom_domains: Vec::new(),
                secret_key: None,
                username: None,
                transport: None,
                role: ProxyRole::Server,
            }],
        };
        assert!(cfg.validate().is_err(), "udp proxy with invalid local_ip must fail");
    }
}
