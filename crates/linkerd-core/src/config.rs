/// 代理公共配置
#[derive(Debug, Clone, Default)]
pub struct ProxyConfig {
    pub name: String,
    pub proxy_type: String,
    pub local_ip: String,
    pub local_port: u16,
    pub remote_port: Option<u16>,
}
