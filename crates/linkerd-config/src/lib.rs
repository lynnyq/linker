//! linkerd-config — 配置解析
//!
//! 从 TOML 文件加载配置，支持 `${ENV_VAR}` 环境变量插值，
//! `.env` 文件自动加载。

use linkerd_core::LinkerResult;

pub mod client;
pub mod interpolate;
pub mod server;
pub mod transport;

pub use client::{ClientConfig, ProxyItem};
pub use server::ServerConfig;
pub use transport::{FecOptions, PacingOptions, TransportMode, TransportSection, UdpOptions};

/// 加载服务端配置
pub fn load_server(path: &str) -> LinkerResult<ServerConfig> {
    dotenvy::dotenv().ok();
    ServerConfig::from_file(path)
}

/// 加载客户端配置
pub fn load_client(path: &str) -> LinkerResult<ClientConfig> {
    dotenvy::dotenv().ok();
    ClientConfig::from_file(path)
}
