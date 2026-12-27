//! 全局 Dashboard State — 所有 session 共享

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::SystemTime;

use tokio::sync::RwLock;

#[derive(Debug, Clone, serde::Serialize)]
pub struct ClientInfo {
    pub session_id: u32,
    pub client_id: String,
    pub connected_at: u64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ProxyInfo {
    pub proxy_name: String,
    pub proxy_type: String,
    pub owner_session_id: u32,
    pub remote_port: u16,
    pub registered_at: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

/// 全局 Dashboard State — server/dashboard 共享
///
/// `proxies` 的 key 是 `"{session_id}:{proxy_name}"`：不同会话可以注册同名 proxy，
/// 统计不会互相覆盖/串流量。
#[derive(Clone, Default)]
pub struct DashboardState {
    pub clients: Arc<RwLock<HashMap<u32, ClientInfo>>>,
    pub proxies: Arc<RwLock<HashMap<String, ProxyInfo>>>,
    pub total_bytes_in: Arc<AtomicU64>,
    pub total_bytes_out: Arc<AtomicU64>,
    pub handshake_errors: Arc<AtomicU64>,
    pub active_connections: Arc<AtomicU32>,
}

impl DashboardState {
    pub fn new() -> Self {
        Self::default()
    }

    /// 代理统计键：会话内唯一
    pub fn proxy_key(session_id: u32, proxy_name: &str) -> String {
        format!("{session_id}:{proxy_name}")
    }

    pub async fn register_client(&self, session_id: u32, client_id: &str) {
        let info = ClientInfo {
            session_id,
            client_id: client_id.to_string(),
            connected_at: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
        };
        // 同一 session 重复登记不能重复计数（否则注销时只减一次，计数会越积越多）
        if self.clients.write().await.insert(session_id, info).is_none() {
            self.active_connections.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub async fn unregister_client(&self, session_id: u32) {
        // 只有确实移除过才递减，避免重复注销把 gauge 减成天文数字
        let removed = self.clients.write().await.remove(&session_id).is_some();
        if removed {
            self.active_connections.fetch_sub(1, Ordering::Relaxed);
        }
        self.proxies.write().await.retain(|_, p| p.owner_session_id != session_id);
    }

    /// 登记 proxy，返回统计键（后续 add_relay_bytes 用它定位）
    ///
    /// 同名同会话重注册时保留已有流量计数，仅更新元信息。
    pub async fn register_proxy(
        &self,
        session_id: u32,
        name: &str,
        ptype: &str,
        port: u16,
    ) -> String {
        let key = Self::proxy_key(session_id, name);
        let mut proxies = self.proxies.write().await;
        let (bytes_in, bytes_out) =
            proxies.get(&key).map(|p| (p.bytes_in, p.bytes_out)).unwrap_or((0, 0));
        let info = ProxyInfo {
            proxy_name: name.to_string(),
            proxy_type: ptype.to_string(),
            owner_session_id: session_id,
            remote_port: port,
            registered_at: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            bytes_in,
            bytes_out,
        };
        proxies.insert(key.clone(), info);
        key
    }

    /// 按统计键累加流量（键由 [`Self::register_proxy`] / [`Self::proxy_key`] 生成）
    pub async fn add_relay_bytes(&self, proxy_key: &str, bytes_in: u64, bytes_out: u64) {
        self.total_bytes_in.fetch_add(bytes_in, Ordering::Relaxed);
        self.total_bytes_out.fetch_add(bytes_out, Ordering::Relaxed);
        if let Some(p) = self.proxies.write().await.get_mut(proxy_key) {
            p.bytes_in += bytes_in;
            p.bytes_out += bytes_out;
        }
    }

    pub fn inc_handshake_error(&self) {
        self.handshake_errors.fetch_add(1, Ordering::Relaxed);
    }

    // ---- Dashboard API 需要的快照读取 ----

    pub async fn snapshot_clients(&self) -> Vec<ClientInfo> {
        self.clients.read().await.values().cloned().collect()
    }

    pub async fn snapshot_proxies(&self) -> Vec<ProxyInfo> {
        self.proxies.read().await.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unregister_client_twice_does_not_underflow() {
        let d = DashboardState::new();
        d.register_client(1, "c1").await;
        d.unregister_client(1).await;
        d.unregister_client(1).await;
        assert_eq!(d.active_connections.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn register_client_twice_counts_once() {
        let d = DashboardState::new();
        d.register_client(1, "c1").await;
        d.register_client(1, "c1").await;
        assert_eq!(d.active_connections.load(Ordering::Relaxed), 1);
        d.unregister_client(1).await;
        assert_eq!(d.active_connections.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn same_proxy_name_in_two_sessions_is_isolated() {
        let d = DashboardState::new();
        let k1 = d.register_proxy(1, "web", "tcp", 6001).await;
        let k2 = d.register_proxy(2, "web", "tcp", 6002).await;
        assert_ne!(k1, k2);
        d.add_relay_bytes(&k1, 10, 0).await;
        let proxies = d.snapshot_proxies().await;
        let p1 = proxies.iter().find(|p| p.owner_session_id == 1).unwrap();
        let p2 = proxies.iter().find(|p| p.owner_session_id == 2).unwrap();
        assert_eq!(p1.bytes_in, 10);
        assert_eq!(p2.bytes_in, 0);
    }
}
