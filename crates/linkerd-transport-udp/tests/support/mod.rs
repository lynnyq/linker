//! 本地丢包模拟器：UDP 中继（可配置丢包 / 乱序 / 延迟）。
//!
//! 所有吞吐对比测试都跑同一份基准代码，只切换 SimConfig，保证数据可复现。

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::task::JoinHandle;

#[derive(Clone, Copy, Debug)]
pub struct SimConfig {
    pub drop_rate: f64,
    pub reorder_rate: f64,
    pub latency: Duration,
    pub jitter: Duration,
}

impl SimConfig {
    pub fn lossless() -> Self {
        SimConfig {
            drop_rate: 0.0,
            reorder_rate: 0.0,
            latency: Duration::ZERO,
            jitter: Duration::ZERO,
        }
    }

    /// 用户真实链路的近似：12% 随机丢包、2% 乱序、170ms 单向延迟
    pub fn lossy() -> Self {
        SimConfig {
            drop_rate: 0.12,
            reorder_rate: 0.02,
            latency: Duration::from_millis(170),
            jitter: Duration::from_millis(5),
        }
    }
}

pub struct LossyRelay {
    pub addr: SocketAddr,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for LossyRelay {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// 启动一个客户端侧入口 → 目标地址的 UDP 中继
pub async fn spawn_relay(target: SocketAddr, sim: SimConfig) -> LossyRelay {
    let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind front"));
    let addr = front.local_addr().expect("front addr");
    let back = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind back"));
    back.connect(target).await.expect("connect back");
    let client_addr: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));

    let mut tasks = Vec::new();

    // 客户端 → 服务端
    tasks.push(tokio::spawn({
        let front = front.clone();
        let back = back.clone();
        let client_addr = client_addr.clone();
        async move {
            let mut buf = vec![0u8; 2048];
            loop {
                let Ok((n, from)) = front.recv_from(&mut buf).await else { break };
                if let Ok(mut slot) = client_addr.lock() {
                    *slot = Some(from);
                }
                if dropped(&sim) {
                    continue;
                }
                let data = buf[..n].to_vec();
                let back = back.clone();
                forward(back, data, delay_for(&sim)).await;
            }
        }
    }));

    // 服务端 → 客户端
    tasks.push(tokio::spawn({
        let front = front.clone();
        let back = back.clone();
        let client_addr = client_addr.clone();
        async move {
            let mut buf = vec![0u8; 2048];
            loop {
                let Ok(n) = back.recv(&mut buf).await else { break };
                let peer = client_addr.lock().ok().and_then(|g| *g);
                let Some(peer) = peer else { continue };
                if dropped(&sim) {
                    continue;
                }
                let data = buf[..n].to_vec();
                let front = front.clone();
                forward_to(front, data, peer, delay_for(&sim)).await;
            }
        }
    }));

    LossyRelay { addr, tasks }
}

async fn forward(socket: Arc<UdpSocket>, data: Vec<u8>, delay: Duration) {
    if delay.is_zero() {
        let _ = socket.send(&data).await;
    } else {
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = socket.send(&data).await;
        });
    }
}

async fn forward_to(socket: Arc<UdpSocket>, data: Vec<u8>, peer: SocketAddr, delay: Duration) {
    if delay.is_zero() {
        let _ = socket.send_to(&data, peer).await;
    } else {
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = socket.send_to(&data, peer).await;
        });
    }
}

fn dropped(sim: &SimConfig) -> bool {
    use rand::Rng;
    if sim.drop_rate <= 0.0 {
        return false;
    }
    rand::rng().random_bool(sim.drop_rate)
}

fn delay_for(sim: &SimConfig) -> Duration {
    use rand::Rng;
    if sim.latency.is_zero() && sim.jitter.is_zero() && sim.reorder_rate <= 0.0 {
        return Duration::ZERO;
    }
    let mut rng = rand::rng();
    let jitter = if sim.jitter.is_zero() {
        Duration::ZERO
    } else {
        Duration::from_micros(rng.random_range(0..=sim.jitter.as_micros() as u64))
    };
    let mut delay = sim.latency + jitter;
    if sim.reorder_rate > 0.0 && rng.random_bool(sim.reorder_rate) {
        delay += Duration::from_millis(40);
    }
    delay
}
