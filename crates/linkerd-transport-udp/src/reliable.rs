//! 可靠传输状态机（KCP 风格选择性重传 + 接收窗口流控）。
//!
//! 只包含纯逻辑，不碰 IO，方便单测。

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use bytes::Bytes;

/// RTO 下限
pub const MIN_RTO: Duration = Duration::from_millis(100);
/// RTO 上限
pub const MAX_RTO: Duration = Duration::from_secs(3);
/// 快速重传触发的重复 ACK 数
pub const DUP_ACK_THRESHOLD: u32 = 3;
/// 单轮最多重传多少段（避免一次性打爆链路）
pub const MAX_RETRANSMIT_BURST: usize = 64;

/// 把线上的 u32 seq 扩展到 u64 空间，消除回绕比较问题。
///
/// `reference` 是当前已确认位置（u64），扩展结果落在 reference ± 2^31 内。
pub fn extend_seq(wire: u32, reference: u64) -> u64 {
    const HALF: u64 = 1u64 << 31;
    let base = reference & !0xFFFF_FFFFu64;
    let mut cand = base | wire as u64;
    if cand.saturating_add(HALF) < reference {
        cand = cand.saturating_add(1u64 << 32);
    } else if cand > reference.saturating_add(HALF) {
        cand = cand.saturating_sub(1u64 << 32);
    }
    cand
}

#[derive(Debug)]
struct InFlight {
    payload: Bytes,
    last_sent: Instant,
    transmissions: u32,
}

/// 发送侧：在途段管理 + RTT/RTO 估计 + 快速重传判定 + 交付速率估计
pub struct SendState {
    snd_una: u64,
    snd_nxt: u64,
    inflight: BTreeMap<u64, InFlight>,
    inflight_bytes: u32,
    peer_window: u32,
    srtt: Option<Duration>,
    rttvar: Duration,
    rto: Duration,
    dup_acks: u32,
    retransmit_total: u64,
    sent_total: u64,
    delivered_total: u64,
    rate_samples: VecDeque<(Instant, u64)>,
}

impl SendState {
    pub fn new(initial_window: u32) -> Self {
        SendState {
            snd_una: 0,
            snd_nxt: 0,
            inflight: BTreeMap::new(),
            inflight_bytes: 0,
            peer_window: initial_window,
            srtt: None,
            rttvar: Duration::from_millis(0),
            rto: Duration::from_millis(500),
            dup_acks: 0,
            retransmit_total: 0,
            sent_total: 0,
            delivered_total: 0,
            rate_samples: VecDeque::new(),
        }
    }

    pub fn rto(&self) -> Duration {
        self.rto
    }

    pub fn rtt(&self) -> Option<Duration> {
        self.srtt
    }

    pub fn snd_una(&self) -> u64 {
        self.snd_una
    }

    pub fn next_seq(&self) -> u64 {
        self.snd_nxt
    }

    pub fn has_inflight(&self) -> bool {
        !self.inflight.is_empty()
    }

    pub fn inflight_bytes(&self) -> u32 {
        self.inflight_bytes
    }

    /// 还能往在途窗口里塞多少字节
    pub fn available_window(&self) -> u32 {
        if self.peer_window == u32::MAX {
            return u32::MAX;
        }
        self.peer_window.saturating_sub(self.inflight_bytes)
    }

    pub fn update_peer_window(&mut self, window: u32) {
        self.peer_window = window;
    }

    /// 分配新段（调用方需先确认窗口足够）
    pub fn push(&mut self, payload: Bytes, now: Instant) -> u64 {
        let seq = self.snd_nxt;
        self.snd_nxt += 1;
        self.sent_total += 1;
        self.inflight_bytes += payload.len() as u32;
        self.inflight.insert(seq, InFlight { payload, last_sent: now, transmissions: 1 });
        seq
    }

    pub fn payload(&self, seq: u64) -> Option<Bytes> {
        self.inflight.get(&seq).map(|s| s.payload.clone())
    }

    pub fn note_sent(&mut self, seq: u64, now: Instant) {
        if let Some(seg) = self.inflight.get_mut(&seq) {
            seg.last_sent = now;
            seg.transmissions = seg.transmissions.saturating_add(1);
            self.retransmit_total += 1;
        }
    }

    /// 处理 ACK。返回需要立即快速重传的 seq 列表。
    pub fn on_ack(&mut self, ack: u32, ack_bits: u32, now: Instant) -> Vec<u64> {
        let mut fast = Vec::new();
        let ack_ext = extend_seq(ack, self.snd_una);
        let mut acked_bytes = 0u32;
        let mut advanced = false;

        if ack_ext > self.snd_una {
            let mut rtt_sample = None;
            while let Some(entry) = self.inflight.first_entry() {
                if *entry.key() >= ack_ext {
                    break;
                }
                let (seq, seg) = entry.remove_entry();
                acked_bytes = acked_bytes.saturating_add(seg.payload.len() as u32);
                // Karn: 只采样未重传过的段，且以最老的段为样本
                if seq == self.snd_una && seg.transmissions == 1 {
                    rtt_sample = Some(now.saturating_duration_since(seg.last_sent));
                }
            }
            if let Some(sample) = rtt_sample {
                self.update_rtt(sample);
            }
            self.snd_una = ack_ext;
            advanced = true;
            self.dup_acks = 0;
        }

        // ack_bits: bit i => seq = ack + 1 + i
        let mut highest_acked: Option<u64> = None;
        for i in 0..32u32 {
            if ack_bits & (1 << i) == 0 {
                continue;
            }
            let seq = ack_ext + 1 + i as u64;
            if seq >= self.snd_nxt {
                break;
            }
            if let Some(seg) = self.inflight.remove(&seq) {
                acked_bytes = acked_bytes.saturating_add(seg.payload.len() as u32);
                highest_acked = Some(seq);
            }
        }

        // RACK 式补偿：比「已确认段的发送时刻」更早就发出、却仍未确认的段视为丢失。
        // 12% 随机丢包下这是主要的恢复手段（不必等 RTO，也不必凑满 3 个重复 ACK）。
        if let (Some(highest), Some(srtt)) = (highest_acked, self.srtt) {
            let cutoff = now.checked_sub(srtt).unwrap_or(now);
            let mut rack = Vec::new();
            for (seq, seg) in self.inflight.iter() {
                if *seq >= highest {
                    break;
                }
                if seg.last_sent <= cutoff {
                    rack.push(*seq);
                    if rack.len() >= MAX_RETRANSMIT_BURST {
                        break;
                    }
                }
            }
            fast.extend(rack);
        }

        if acked_bytes > 0 {
            self.inflight_bytes = self.inflight_bytes.saturating_sub(acked_bytes);
            self.delivered_total += acked_bytes as u64;
            self.push_rate_sample(now);
        }

        if !advanced {
            self.dup_acks = self.dup_acks.saturating_add(1);
            if self.dup_acks == DUP_ACK_THRESHOLD {
                if let Some((&seq, _)) = self.inflight.first_key_value() {
                    fast.push(seq);
                }
            }
        }

        fast
    }

    /// 到期需要重传的段（按发送时间+RTO 指数退避判定）
    pub fn expired(&self, now: Instant) -> Vec<u64> {
        let mut out = Vec::new();
        for (seq, seg) in &self.inflight {
            let backoff = 1u32 << seg.transmissions.min(6).saturating_sub(1);
            let deadline = seg.last_sent + self.rto * backoff;
            if now >= deadline {
                out.push(*seq);
                if out.len() >= MAX_RETRANSMIT_BURST {
                    break;
                }
            }
        }
        out
    }

    /// 最早的 RTO 到期时刻，用于定时器唤醒（与 `expired` 使用同一退避）
    pub fn earliest_deadline(&self) -> Option<Instant> {
        self.inflight
            .values()
            .map(|s| {
                let backoff = 1u32 << s.transmissions.min(6).saturating_sub(1);
                s.last_sent + self.rto * backoff
            })
            .min()
    }

    /// 最近 1 秒窗口内的交付速率（字节/秒）
    pub fn delivery_rate(&self) -> f64 {
        let Some((first_t, first_b)) = self.rate_samples.front() else {
            return 0.0;
        };
        let Some((last_t, last_b)) = self.rate_samples.back() else {
            return 0.0;
        };
        let dt = last_t.saturating_duration_since(*first_t).as_secs_f64();
        if dt < 0.05 || last_b <= first_b {
            return 0.0;
        }
        (*last_b - *first_b) as f64 / dt
    }

    pub fn retransmit_total(&self) -> u64 {
        self.retransmit_total
    }

    pub fn sent_total(&self) -> u64 {
        self.sent_total
    }

    fn push_rate_sample(&mut self, now: Instant) {
        self.rate_samples.push_back((now, self.delivered_total));
        while let Some((t, _)) = self.rate_samples.front() {
            if now.saturating_duration_since(*t) > Duration::from_secs(1) {
                self.rate_samples.pop_front();
            } else {
                break;
            }
        }
    }

    fn update_rtt(&mut self, sample: Duration) {
        match self.srtt {
            None => {
                self.srtt = Some(sample);
                self.rttvar = sample / 2;
            }
            Some(srtt) => {
                let diff = if srtt > sample { srtt - sample } else { sample - srtt };
                self.rttvar = (self.rttvar * 3 + diff) / 4;
                self.srtt = Some((srtt * 7 + sample) / 8);
            }
        }
        let srtt = self.srtt.unwrap_or(sample);
        let rto = srtt + self.rttvar * 4;
        self.rto = rto.clamp(MIN_RTO, MAX_RTO);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvOutcome {
    /// 连续数据已交付（顺带交付了缓冲里的后续段）
    Delivered,
    /// 乱序，已缓存
    Buffered,
    /// 重复包
    Duplicate,
    /// 超出接收窗口
    OutOfWindow,
}

/// 接收侧：乱序缓冲 + 去重 + 选择性 ACK 位图 + 通告窗口
pub struct RecvState {
    rcv_nxt: u64,
    window_segments: u64,
    out_of_order: BTreeMap<u64, Bytes>,
    buffered_bytes: usize,
    duplicates: u64,
}

impl RecvState {
    pub fn new(window_bytes: u32, payload_max: usize) -> Self {
        let window_segments = (window_bytes as usize / payload_max.max(1)).max(1) as u64;
        RecvState {
            rcv_nxt: 0,
            window_segments,
            out_of_order: BTreeMap::new(),
            buffered_bytes: 0,
            duplicates: 0,
        }
    }

    pub fn rcv_nxt(&self) -> u64 {
        self.rcv_nxt
    }

    /// 把线上 seq 扩展到当前接收位置附近（供 FEC 组索引使用）
    pub fn extend(&self, wire_seq: u32) -> u64 {
        extend_seq(wire_seq, self.rcv_nxt)
    }

    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    pub fn duplicates(&self) -> u64 {
        self.duplicates
    }

    pub fn insert(&mut self, wire_seq: u32, payload: Bytes) -> (RecvOutcome, Vec<Bytes>) {
        let ext = extend_seq(wire_seq, self.rcv_nxt);
        self.insert_ext(ext, payload)
    }

    pub fn insert_ext(&mut self, ext: u64, payload: Bytes) -> (RecvOutcome, Vec<Bytes>) {
        let mut out = Vec::new();
        if ext < self.rcv_nxt {
            self.duplicates += 1;
            return (RecvOutcome::Duplicate, out);
        }
        if ext >= self.rcv_nxt.saturating_add(self.window_segments) {
            return (RecvOutcome::OutOfWindow, out);
        }
        if ext == self.rcv_nxt {
            self.rcv_nxt += 1;
            out.push(payload);
            self.drain_contiguous(&mut out);
            return (RecvOutcome::Delivered, out);
        }
        if self.out_of_order.contains_key(&ext) {
            self.duplicates += 1;
            return (RecvOutcome::Duplicate, out);
        }
        self.buffered_bytes += payload.len();
        self.out_of_order.insert(ext, payload);
        (RecvOutcome::Buffered, out)
    }

    fn drain_contiguous(&mut self, out: &mut Vec<Bytes>) {
        while let Some(chunk) = self.out_of_order.remove(&self.rcv_nxt) {
            self.buffered_bytes = self.buffered_bytes.saturating_sub(chunk.len());
            self.rcv_nxt += 1;
            out.push(chunk);
        }
    }

    /// 返回 (ack, ack_bits)
    pub fn ack(&self) -> (u32, u32) {
        let ack = self.rcv_nxt as u32;
        let mut bits = 0u32;
        for i in 0..32u64 {
            if self.out_of_order.contains_key(&(self.rcv_nxt + 1 + i)) {
                bits |= 1u32 << i;
            }
        }
        (ack, bits)
    }

    /// 通告窗口：总窗口 - 已缓存未交付
    pub fn advertised_window(&self, window_bytes: u32) -> u32 {
        window_bytes.saturating_sub(self.buffered_bytes as u32)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t0() -> Instant {
        Instant::now()
    }

    #[test]
    fn test_extend_seq_wraparound() {
        // 参考点接近回绕处
        let reference = 0xFFFF_FFFFu64 - 2;
        assert_eq!(extend_seq(0xFFFF_FFFE, reference), 0xFFFF_FFFE);
        // 回绕后的 seq 0 应扩展成 2^32
        assert_eq!(extend_seq(0, reference), 1u64 << 32);
        assert_eq!(extend_seq(2, reference), (1u64 << 32) + 2);
        // 参考点已经过了回绕
        let reference = (1u64 << 32) + 5;
        assert_eq!(extend_seq(3, reference), (1u64 << 32) + 3);
        assert_eq!(extend_seq(0xFFFF_FFFF, reference), 0xFFFF_FFFF);
    }

    #[test]
    fn test_receiver_in_order_and_duplicate() {
        let mut r = RecvState::new(1024 * 1024, 100);
        let (o, chunks) = r.insert(0, Bytes::from_static(b"a"));
        assert_eq!(o, RecvOutcome::Delivered);
        assert_eq!(chunks.len(), 1);
        assert_eq!(r.rcv_nxt(), 1);

        let (o, _) = r.insert(0, Bytes::from_static(b"a"));
        assert_eq!(o, RecvOutcome::Duplicate);

        let (o, chunks) = r.insert(1, Bytes::from_static(b"b"));
        assert_eq!(o, RecvOutcome::Delivered);
        assert_eq!(chunks.len(), 1);
    }

    #[test]
    fn test_receiver_out_of_order_delivery() {
        let mut r = RecvState::new(1024 * 1024, 10);
        assert_eq!(r.insert(0, Bytes::from_static(b"a")).0, RecvOutcome::Delivered);
        let (o, chunks) = r.insert(2, Bytes::from_static(b"c"));
        assert_eq!(o, RecvOutcome::Buffered);
        assert!(chunks.is_empty());
        assert_eq!(r.rcv_nxt(), 1);
        assert_eq!(r.buffered_bytes(), 1);

        // ack 位图应该标记 seq 2（ack=1, bit0 => seq 2）
        let (ack, bits) = r.ack();
        assert_eq!(ack, 1);
        assert_eq!(bits & 0b1, 0b1);

        let (o, chunks) = r.insert(1, Bytes::from_static(b"b"));
        assert_eq!(o, RecvOutcome::Delivered);
        assert_eq!(chunks.len(), 2, "补齐空洞后应连带交付缓存段");
        assert_eq!(r.rcv_nxt(), 3);
        assert_eq!(r.buffered_bytes(), 0);
    }

    #[test]
    fn test_receiver_window_limit() {
        let mut r = RecvState::new(50, 10); // 5 段窗口
        let (o, _) = r.insert(100, Bytes::from_static(b"x"));
        assert_eq!(o, RecvOutcome::OutOfWindow);
    }

    #[test]
    fn test_sender_ack_advances_and_releases_window() {
        let now = t0();
        let mut s = SendState::new(1000);
        let seq0 = s.push(Bytes::from_static(&[0u8; 100]), now);
        let seq1 = s.push(Bytes::from_static(&[0u8; 100]), now);
        assert_eq!((seq0, seq1), (0, 1));
        assert_eq!(s.inflight_bytes(), 200);
        assert_eq!(s.available_window(), 800);

        let fast = s.on_ack(2, 0, now + Duration::from_millis(50));
        assert!(fast.is_empty());
        assert_eq!(s.snd_una(), 2);
        assert_eq!(s.inflight_bytes(), 0);
        assert!(!s.has_inflight());
    }

    #[test]
    fn test_sender_selective_ack_bits() {
        let now = t0();
        let mut s = SendState::new(10_000);
        for _ in 0..4 {
            s.push(Bytes::from_static(&[0u8; 10]), now);
        }
        // ack=1 表示收到 seq 0，bit1 => seq 2 已收到
        s.on_ack(1, 0b10, now);
        assert_eq!(s.snd_una(), 1);
        // seq 1 和 seq 3 仍在途
        assert_eq!(s.inflight_bytes(), 20);
    }

    #[test]
    fn test_sender_fast_retransmit_after_dup_acks() {
        let now = t0();
        let mut s = SendState::new(10_000);
        for _ in 0..3 {
            s.push(Bytes::from_static(&[0u8; 10]), now);
        }
        s.on_ack(1, 0, now);
        let f1 = s.on_ack(1, 0, now);
        let f2 = s.on_ack(1, 0, now);
        let f3 = s.on_ack(1, 0, now);
        assert!(f1.is_empty() && f2.is_empty());
        assert_eq!(f3, vec![1], "第 3 个重复 ACK 应触发快速重传");
    }

    #[test]
    fn test_sender_rto_clamped() {
        let now = t0();
        let mut s = SendState::new(10_000);
        s.push(Bytes::from_static(&[0u8; 10]), now);
        s.on_ack(1, 0, now + Duration::from_secs(30));
        assert!(s.rto() >= MIN_RTO && s.rto() <= MAX_RTO);
        assert_eq!(s.rto(), MAX_RTO);

        let mut s = SendState::new(10_000);
        s.push(Bytes::from_static(&[0u8; 10]), now);
        s.on_ack(1, 0, now);
        assert_eq!(s.rto(), MIN_RTO);
    }

    #[test]
    fn test_sender_expired_retransmit() {
        let now = t0();
        let mut s = SendState::new(10_000);
        s.push(Bytes::from_static(&[0u8; 10]), now);
        assert!(s.expired(now).is_empty());
        let due = s.expired(now + Duration::from_secs(1));
        assert_eq!(due, vec![0]);
    }

    #[test]
    fn test_delivery_rate_positive() {
        let now = t0();
        let mut s = SendState::new(1_000_000);
        for _ in 0..10 {
            s.push(Bytes::from_static(&[0u8; 1000]), now);
        }
        s.on_ack(5, 0, now + Duration::from_millis(100));
        s.on_ack(10, 0, now + Duration::from_millis(200));
        assert!(s.delivery_rate() > 0.0);
    }
}
