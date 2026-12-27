//! linkerd-proxy-stcp — STCP (Secret TCP) 共享定义
//!
//! STCP 没有监听端口：visitor 通过 secret_key 匹配 owner，数据面走 yamux 数据流。
//! 这里放两端都要用的校验与命名规则，实际协商逻辑在 server/client 的 proxy 模块里。

use linkerd_core::{LinkerError, LinkerResult};

/// STCP / XTCP 的 registry key：`"{proxy_name}:{secret_key}"`
pub fn stcp_key(proxy_name: &str, secret_key: &str) -> String {
    format!("{proxy_name}:{secret_key}")
}

/// 校验 secret_key 是否可用于注册（空 secret 等于没有访问控制）
pub fn validate_secret(proxy_name: &str, secret_key: &str) -> LinkerResult<()> {
    if secret_key.is_empty() {
        return Err(LinkerError::Config(format!(
            "proxy '{proxy_name}': secret_key is required for stcp/xtcp"
        )));
    }
    Ok(())
}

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
            return Err(LinkerError::Config(format!(
                "proxy '{}': local_port must not be 0",
                self.name
            )));
        }
        validate_secret(&self.name, &self.secret_key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_secret_is_rejected() {
        assert!(validate_secret("db", "").is_err());
    }

    #[test]
    fn short_secret_is_allowed_but_empty_is_not() {
        assert!(validate_secret("db", "short").is_ok());
    }

    #[test]
    fn valid_config_passes() {
        let cfg = StcpProxyConfig {
            name: "db".into(),
            local_ip: "127.0.0.1".into(),
            local_port: 5432,
            secret_key: "s3cret-pass".into(),
        };
        cfg.validate().unwrap();
    }

    #[test]
    fn key_is_name_and_secret() {
        assert_eq!(stcp_key("db", "abc"), "db:abc");
    }
}
