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

    pub async fn register_client(&self, session_id: u32, client_id: &str) {
        let info = ClientInfo {
            session_id,
            client_id: client_id.to_string(),
            connected_at: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
        };
        self.clients.write().await.insert(session_id, info);
        self.active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub async fn unregister_client(&self, session_id: u32) {
        self.clients.write().await.remove(&session_id);
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
        self.proxies.write().await.retain(|_, p| p.owner_session_id != session_id);
    }

    pub async fn register_proxy(&self, name: &str, ptype: &str, session_id: u32, port: u16) {
        let info = ProxyInfo {
            proxy_name: name.to_string(),
            proxy_type: ptype.to_string(),
            owner_session_id: session_id,
            remote_port: port,
            registered_at: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            bytes_in: 0,
            bytes_out: 0,
        };
        self.proxies.write().await.insert(name.to_string(), info);
    }

    pub async fn add_relay_bytes(&self, proxy_name: &str, bytes_in: u64, bytes_out: u64) {
        self.total_bytes_in.fetch_add(bytes_in, Ordering::Relaxed);
        self.total_bytes_out.fetch_add(bytes_out, Ordering::Relaxed);
        if let Some(mut p) = self.proxies.write().await.get_mut(proxy_name) {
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
