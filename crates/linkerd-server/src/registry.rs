//! 会话共享的注册表 —— 端口归属、listener task、STCP owner、XTCP NAT、UDP 会话
//!
//! 全部挂在一个 `SharedState` 上（由 `Server` 持有），不再使用进程级 `static`：
//! 同进程可以跑多个 `Server` 实例，也便于单测直接构造。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use linkerd_yamux::YamuxStream;

/// 打开一条 yamux 数据流的请求通道
pub type OpenSender =
    mpsc::Sender<tokio::sync::oneshot::Sender<Result<YamuxStream, yamux::ConnectionError>>>;

/// 端口归属：谁在监听、属于哪个 client
#[derive(Debug, Clone)]
pub struct PortOwner {
    pub session_id: u32,
    pub proxy_name: String,
    /// 用于判断"同一客户端的重连"而不是"另一个客户端抢占"
    pub client_id: String,
}

/// STCP / XTCP owner 注册条目
#[derive(Clone)]
pub struct StcpOwnerEntry {
    pub owner_session_id: u32,
    pub proxy_name: String,
    pub open_tx: OpenSender,
}

/// XTCP NAT 探测结果
#[derive(Debug, Clone)]
pub struct NatEntry {
    pub nat_type: String,
    pub external_addr: String,
    pub session_id: u32,
    pub proxy_name: String,
}

/// UDP proxy 注册条目
#[derive(Clone)]
pub struct UdpProxyEntry {
    pub open_tx: OpenSender,
    pub socket: Option<Arc<tokio::net::UdpSocket>>,
}

/// 会话共享状态
#[derive(Default)]
pub struct SharedState {
    /// port → 归属
    pub port_owners: HashMap<u16, PortOwner>,
    /// UDP port → 归属（UDP/TCP 端口空间独立，必须分开记）
    pub udp_port_owners: HashMap<u16, PortOwner>,
    /// (session_id, proxy_name) → listener task
    pub tasks: HashMap<(u32, String), JoinHandle<()>>,
    /// "proxy:secret" → owner 条目
    pub stcp: HashMap<String, StcpOwnerEntry>,
    /// "proxy:secret" → NAT 探测结果
    pub xtcp_nat: HashMap<String, NatEntry>,
    /// "session:proxy" → UDP 注册条目
    pub udp: HashMap<String, UdpProxyEntry>,
    /// HTTP ingress 后台 task
    pub http_ingress: Option<JoinHandle<()>>,
}

/// 共享状态的并发包装
pub type Shared = Arc<Mutex<SharedState>>;

pub fn new_shared() -> Shared {
    Arc::new(Mutex::new(SharedState::default()))
}

impl SharedState {
    // ---- listener task ----

    /// 注册 listener，同名旧 task 会被 abort（返回其句柄供调用方记录）
    pub fn register_task(
        &mut self,
        session_id: u32,
        proxy_name: String,
        handle: JoinHandle<()>,
    ) -> Option<JoinHandle<()>> {
        self.tasks.insert((session_id, proxy_name), handle)
    }

    pub fn take_task(&mut self, session_id: u32, proxy_name: &str) -> Option<JoinHandle<()>> {
        self.tasks.remove(&(session_id, proxy_name.to_string()))
    }

    /// 移除某会话的全部 listener，并清理其端口归属
    pub fn remove_session(&mut self, session_id: u32) -> Vec<(String, JoinHandle<()>)> {
        self.port_owners.retain(|_, o| o.session_id != session_id);
        self.udp_port_owners.retain(|_, o| o.session_id != session_id);
        let keys: Vec<(u32, String)> =
            self.tasks.keys().filter(|(sid, _)| *sid == session_id).cloned().collect();
        keys.into_iter().filter_map(|k| self.tasks.remove(&k).map(|h| (k.1, h))).collect()
    }

    // ---- 端口归属 ----

    pub fn set_port_owner(
        &mut self,
        port: u16,
        session_id: u32,
        proxy_name: &str,
        client_id: &str,
    ) {
        self.port_owners.insert(
            port,
            PortOwner {
                session_id,
                proxy_name: proxy_name.to_string(),
                client_id: client_id.to_string(),
            },
        );
    }

    /// 端口被"同一 client_id 的旧会话"占用时接管（abort 旧 listener）。
    /// 其它情况一律返回 false：不允许跨客户端抢占端口。
    pub fn take_over_port(
        &mut self,
        port: u16,
        session_id: u32,
        client_id: &str,
    ) -> Option<String> {
        let owner = self.port_owners.get(&port).cloned()?;
        if owner.session_id == session_id || owner.client_id != client_id {
            return None;
        }
        let handle = self.take_task(owner.session_id, &owner.proxy_name)?;
        handle.abort();
        self.port_owners.remove(&port);
        Some(owner.proxy_name)
    }

    // ---- UDP 端口归属（与 TCP 端口空间独立）----

    pub fn set_udp_port_owner(
        &mut self,
        port: u16,
        session_id: u32,
        proxy_name: &str,
        client_id: &str,
    ) {
        self.udp_port_owners.insert(
            port,
            PortOwner {
                session_id,
                proxy_name: proxy_name.to_string(),
                client_id: client_id.to_string(),
            },
        );
    }

    pub fn take_over_udp_port(
        &mut self,
        port: u16,
        session_id: u32,
        client_id: &str,
    ) -> Option<String> {
        let owner = self.udp_port_owners.get(&port).cloned()?;
        if owner.session_id == session_id || owner.client_id != client_id {
            return None;
        }
        let handle = self.take_task(owner.session_id, &owner.proxy_name)?;
        handle.abort();
        self.udp_port_owners.remove(&port);
        Some(owner.proxy_name)
    }

    // ---- STCP ----

    pub fn stcp_key(proxy_name: &str, secret: &str) -> String {
        format!("{proxy_name}:{secret}")
    }

    pub fn stcp_register(&mut self, proxy_name: &str, secret: &str, entry: StcpOwnerEntry) {
        self.stcp.insert(Self::stcp_key(proxy_name, secret), entry);
    }

    pub fn stcp_get(&self, proxy_name: &str, secret: &str) -> Option<StcpOwnerEntry> {
        self.stcp.get(&Self::stcp_key(proxy_name, secret)).cloned()
    }

    pub fn stcp_remove_proxy(&mut self, session_id: u32, proxy_name: &str) -> usize {
        let before = self.stcp.len();
        self.stcp.retain(|_, e| !(e.owner_session_id == session_id && e.proxy_name == proxy_name));
        before - self.stcp.len()
    }

    pub fn stcp_remove_session(&mut self, session_id: u32) -> Vec<String> {
        let keys: Vec<String> = self
            .stcp
            .iter()
            .filter(|(_, e)| e.owner_session_id == session_id)
            .map(|(k, _)| k.clone())
            .collect();
        self.stcp.retain(|_, e| e.owner_session_id != session_id);
        keys
    }

    // ---- XTCP NAT ----

    pub fn nat_set(&mut self, proxy_name: &str, secret: &str, entry: NatEntry) {
        self.xtcp_nat.insert(Self::stcp_key(proxy_name, secret), entry);
    }

    pub fn nat_get(&self, proxy_name: &str, secret: &str) -> Option<NatEntry> {
        self.xtcp_nat.get(&Self::stcp_key(proxy_name, secret)).cloned()
    }

    pub fn nat_remove_keys(&mut self, keys: &[String]) {
        for k in keys {
            self.xtcp_nat.remove(k);
        }
    }
}
