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
    pub const SERVER_CLIENTS_CONNECTED: &str = "linkerd_server_clients_connected";
    pub const HANDSHAKE_ERRORS_TOTAL: &str = "linkerd_handshake_errors_total";
    pub const RECONNECT_ATTEMPTS_TOTAL: &str = "linkerd_reconnect_attempts_total";
    pub const RECONNECT_SUCCESS_TOTAL: &str = "linkerd_reconnect_success_total";
    pub const RELAY_BYTES_TOTAL: &str = "linkerd_relay_bytes_total";
    /// XTCP 打洞成功 / 失败次数
    pub const XTCP_P2P_SUCCESS_TOTAL: &str = "linkerd_xtcp_p2p_success_total";
    pub const XTCP_P2P_FAILURE_TOTAL: &str = "linkerd_xtcp_p2p_failure_total";
    /// SOCKS 出站被策略拒绝的次数
    pub const SOCKS_EGRESS_DENIED_TOTAL: &str = "linkerd_socks_egress_denied_total";
    /// 会话因空闲超时被回收的次数
    pub const SESSION_IDLE_TIMEOUT_TOTAL: &str = "linkerd_session_idle_timeout_total";
}
