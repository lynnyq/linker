//! 发送节奏（pacing）—— 不把随机丢包当拥塞信号。
//!
//! 速率来自 ACK 交付量估计的 `delivery_rate × gain`，硬上限 `max_rate_mbps`，
//! 关闭时完全退化（不产生任何等待）。

use std::time::{Duration, Instant};

/// 速率估计的下限，避免 RTT 样本不足时无法发送
const MIN_RATE_BPS: f64 = 32.0 * 1024.0;

pub struct Pacer {
    enabled: bool,
    gain: f64,
    max_rate: f64,
    rate: f64,
    next_send: Instant,
}

impl Pacer {
    pub fn new(enabled: bool, gain: f64, max_rate_mbps: u32, now: Instant) -> Self {
        let max_rate = (max_rate_mbps as f64 * 1_000_000.0 / 8.0).max(MIN_RATE_BPS);
        Pacer { enabled, gain: gain.max(0.1), max_rate, rate: max_rate, next_send: now }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn rate_bps(&self) -> f64 {
        self.rate
    }

    /// 用最新交付速率估计更新发送速率
    pub fn update(&mut self, delivery_rate: f64) {
        if !self.enabled || delivery_rate <= 0.0 {
            return;
        }
        self.rate = (delivery_rate * self.gain).clamp(MIN_RATE_BPS, self.max_rate);
    }

    /// 还需要等多久才能发下一个包
    pub fn ready_at(&self, now: Instant) -> Instant {
        if !self.enabled {
            return now;
        }
        self.next_send.max(now)
    }

    /// 记录刚发出的包，推进发送时钟
    pub fn note_sent(&mut self, bytes: usize, now: Instant) {
        if !self.enabled {
            return;
        }
        let base = self.next_send.max(now);
        let cost = Duration::from_secs_f64(bytes as f64 / self.rate);
        self.next_send = base + cost;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_disabled_never_waits() {
        let now = Instant::now();
        let p = Pacer::new(false, 1.25, 100, now);
        assert_eq!(p.ready_at(now), now);
    }

    #[test]
    fn test_pacing_spreads_packets() {
        let now = Instant::now();
        let mut p = Pacer::new(true, 1.0, 8, now); // 8 Mbps = 1 MB/s
        p.update(1_000_000.0);
        p.note_sent(1000, now);
        let next = p.ready_at(now);
        assert!(next > now, "1KB @ 1MB/s 需要等待约 1ms");
        assert!(next - now <= Duration::from_millis(20));
    }

    #[test]
    fn test_rate_capped_by_max() {
        let now = Instant::now();
        let mut p = Pacer::new(true, 1.25, 10, now);
        p.update(1_000_000_000.0);
        // 10 Mbps = 1.25 MB/s
        assert!(p.rate_bps() <= 10_000_000.0 / 8.0 + 1.0);
    }

    #[test]
    fn test_rate_uses_gain() {
        let now = Instant::now();
        let mut p = Pacer::new(true, 2.0, 1000, now);
        p.update(500_000.0);
        assert!((p.rate_bps() - 1_000_000.0).abs() < 1.0);
    }
}
