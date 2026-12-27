//! linkerd-core — 公共核心类型
//!
//! 本 crate 包含所有 Linker 组件共享的基础类型：
//! - [`LinkerError`] / [`LinkerResult`] 错误类型
//! - 日志初始化 [`init_logging`]
//! - Metrics 初始化 [`init_metrics`]
//! - Dashboard 全局状态 [`DashboardState`]

pub mod config;
pub mod error;
pub mod logging;
pub mod metrics;
pub mod net;
pub mod state;
pub mod tls;

pub use error::{LinkerError, LinkerResult};
pub use logging::init_logging;
pub use metrics::init_metrics;
pub use net::{Cidr, EgressPolicy};
pub use state::{ClientInfo, DashboardState, ProxyInfo};

/// 代理类型标识
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProxyType {
    Tcp,
    Udp,
    Http,
    Https,
    Stcp,
    Xtcp,
}

impl ProxyType {
    pub fn as_str(&self) -> &'static str {
        match self {
            ProxyType::Tcp => "tcp",
            ProxyType::Udp => "udp",
            ProxyType::Http => "http",
            ProxyType::Https => "https",
            ProxyType::Stcp => "stcp",
            ProxyType::Xtcp => "xtcp",
        }
    }
}

impl std::str::FromStr for ProxyType {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "tcp" => ProxyType::Tcp,
            "udp" => ProxyType::Udp,
            "http" => ProxyType::Http,
            "https" => ProxyType::Https,
            "stcp" => ProxyType::Stcp,
            "xtcp" => ProxyType::Xtcp,
            _ => return Err(()),
        })
    }
}
