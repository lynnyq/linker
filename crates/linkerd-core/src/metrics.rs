use metrics_exporter_prometheus::PrometheusBuilder;

/// 初始化 Prometheus metrics exporter
pub fn init_metrics(addr: &str, port: u16) -> anyhow::Result<()> {
    let bind = format!("{addr}:{port}");
    let addr: std::net::SocketAddr = bind.parse()?;
    PrometheusBuilder::new().with_http_listener(addr).install()?;
    Ok(())
}

/// 定义的 metrics 名称常量
pub mod names {
    pub const PROXY_BYTES_TOTAL: &str = "linkerd_proxy_bytes_total";
    pub const PROXY_CONNECTIONS_ACTIVE: &str = "linkerd_proxy_connections_active";
    pub const SERVER_CLIENTS_CONNECTED: &str = "linkerd_server_clients_connected";
    pub const HANDSHAKE_ERRORS_TOTAL: &str = "linkerd_handshake_errors_total";
    pub const RECONNECT_ATTEMPTS_TOTAL: &str = "linkerd_reconnect_attempts_total";
    pub const RECONNECT_SUCCESS_TOTAL: &str = "linkerd_reconnect_success_total";
    pub const REPLAY_BYTES_TOTAL: &str = "linkerd_relay_bytes_total";
}
