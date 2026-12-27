//! 会话状态机 + `UdpStream`（AsyncRead / AsyncWrite 适配）。
//!
//! 每个会话一个 task：收包、ACK、重传、FEC、pacing 都在这里，读写两端通过 channel
//! 与会话通信，因此上层（yamux / TLS）无感知。

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::debug;

use crate::UdpTransportConfig;
use crate::fec::{self, FecCodec, FecReceiver};
use crate::pacing::Pacer;
use crate::packet::{Header, PacketType};
use crate::reliable::{RecvOutcome, RecvState, SendState};

/// 交付队列（接收侧 → AsyncRead）
const DELIVER_QUEUE: usize = 256;
/// 写入队列（AsyncWrite → 发送侧）
const WRITE_QUEUE: usize = 32;
/// SYN 重试间隔
const SYN_INTERVAL: Duration = Duration::from_millis(500);
/// ACK 延迟（给搭车 ACK 留机会）
const ACK_DELAY: Duration = Duration::from_millis(10);
/// 发完 FIN 后的逗留时间
const FIN_LINGER: Duration = Duration::from_millis(300);
/// FIN 重传间隔（丢包链路上单次 FIN 可能丢失，对端会等空闲超时才回收）
const FIN_RETRANSMIT: Duration = Duration::from_millis(150);
/// FIN 最多发送次数（含首包）
const FIN_MAX_SENDS: u32 = 6;
/// 指标上报间隔
const METRICS_INTERVAL: Duration = Duration::from_secs(5);

/// `UdpStream` —— 实现 `tokio::io::AsyncRead + AsyncWrite`
pub struct UdpStream {
    read_rx: mpsc::Receiver<Bytes>,
    read_pending: Option<Bytes>,
    write_tx: Option<mpsc::Sender<Bytes>>,
    write_wake: Arc<Mutex<Option<Waker>>>,
}

impl AsyncRead for UdpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.read_pending.is_some() {
            self.flush_pending(buf);
            return Poll::Ready(Ok(()));
        }
        match self.read_rx.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => {
                self.read_pending = Some(chunk);
                self.flush_pending(buf);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(None) => Poll::Ready(Ok(())),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl UdpStream {
    fn flush_pending(&mut self, buf: &mut ReadBuf<'_>) {
        let Some(mut pending) = self.read_pending.take() else { return };
        let n = pending.len().min(buf.remaining());
        buf.put_slice(&pending[..n]);
        if n < pending.len() {
            self.read_pending = Some(pending.split_off(n));
        }
    }
}

impl AsyncWrite for UdpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let Some(tx) = self.write_tx.as_ref() else {
            return Poll::Ready(Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe)));
        };
        match tx.try_send(Bytes::copy_from_slice(buf)) {
            Ok(()) => Poll::Ready(Ok(buf.len())),
            Err(mpsc::error::TrySendError::Full(_)) => {
                if let Ok(mut slot) = self.write_wake.lock() {
                    *slot = Some(cx.waker().clone());
                }
                // 存 waker 期间通道可能已被排空，立即唤醒避免丢失一次唤醒
                if tx.capacity() > 0 {
                    cx.waker().wake_by_ref();
                }
                Poll::Pending
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Poll::Ready(Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe)))
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        // 数据已进入会话队列，flush 不做同步等待（与 tunnel 语义一致）
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        // 关闭写端：会话会在发完队列与 FIN 后自行退出
        self.write_tx = None;
        Poll::Ready(Ok(()))
    }
}

pub(crate) struct SessionArgs {
    pub socket: Arc<UdpSocket>,
    pub peer: SocketAddr,
    pub conn_id: u64,
    pub cfg: UdpTransportConfig,
    pub is_server: bool,
    pub inbound: mpsc::Receiver<Bytes>,
    pub established_tx: Option<oneshot::Sender<crate::LinkerResult<()>>>,
    pub reader_task: Option<JoinHandle<()>>,
}

/// 启动会话 task，返回上层流与驱动句柄
pub(crate) fn spawn_session(args: SessionArgs) -> (UdpStream, JoinHandle<crate::LinkerResult<()>>) {
    let SessionArgs { socket, peer, conn_id, cfg, is_server, inbound, established_tx, reader_task } =
        args;
    let (deliver_tx, read_rx) = mpsc::channel::<Bytes>(DELIVER_QUEUE);
    let (write_tx, write_rx) = mpsc::channel::<Bytes>(WRITE_QUEUE);
    let write_wake = Arc::new(Mutex::new(None));

    let payload_max = cfg.payload_max();
    let now = Instant::now();
    let idle_timeout_ms = cfg.idle_timeout_ms;
    let keepalive_ms = cfg.keepalive_ms;
    let handshake_timeout_ms = cfg.handshake_timeout_ms.max(500);
    let window = cfg.window;

    let session = Session {
        socket,
        peer,
        conn_id,
        payload_max,
        fec_tx: build_fec_sender(&cfg, payload_max),
        fec_rx: build_fec_receiver(&cfg, payload_max),
        pacer: Pacer::new(cfg.pacing.enabled, cfg.pacing.gain, cfg.pacing.max_rate_mbps, now),
        cfg,
        is_server,
        start: now,
        now,
        last_syn: now - SYN_INTERVAL,
        last_ping: now,
        last_recv: now,
        handshake_deadline: now + Duration::from_millis(handshake_timeout_ms),
        established: false,
        established_tx,
        inbound,
        reader_task,
        deliver_tx,
        deliver_capacity: DELIVER_QUEUE,
        deliver_pending: VecDeque::new(),
        write_rx,
        write_wake: write_wake.clone(),
        write_done: false,
        send: SendState::new(window),
        recv: RecvState::new(window, payload_max),
        send_queue: VecDeque::new(),
        ack_pending: false,
        last_ack_sent: now,
        last_advertised_window: window,
        fin_sent_at: None,
        last_fin_at: now,
        fin_sends: 0,
        peer_fin: false,
        closed: false,
        tx_bytes: 0,
        rx_bytes: 0,
        last_metrics: now,
        last_metrics_tx: 0,
        last_metrics_rx: 0,
        last_metrics_retx: 0,
        last_metrics_fec: 0,
        idle_timeout_ms,
        keepalive_ms,
    };

    let handle = tokio::spawn(session.run());
    let stream = UdpStream { read_rx, read_pending: None, write_tx: Some(write_tx), write_wake };
    (stream, handle)
}

fn build_fec_sender(cfg: &UdpTransportConfig, shard_len: usize) -> Option<FecSender> {
    if !cfg.fec.enabled {
        return None;
    }
    Some(FecSender {
        codec: FecCodec::new(cfg.fec.data_shards, cfg.fec.parity_shards),
        parity_cap: cfg.fec.parity_shards.clamp(1, 8),
        adaptive: cfg.fec.adaptive,
        group: Vec::new(),
        shard_len,
    })
}

fn build_fec_receiver(cfg: &UdpTransportConfig, shard_len: usize) -> Option<FecReceiver> {
    if !cfg.fec.enabled {
        return None;
    }
    Some(FecReceiver::new(cfg.fec.data_shards, cfg.fec.parity_shards, shard_len))
}

struct FecSender {
    codec: FecCodec,
    parity_cap: usize,
    adaptive: bool,
    group: Vec<Bytes>,
    shard_len: usize,
}

impl FecSender {
    /// 记录一个刚发出的数据段；凑满一组时返回待发送的冗余包 payload
    fn on_data_sent(&mut self, seq: u64, payload: &Bytes, loss_ratio: f64) -> Vec<Vec<u8>> {
        if payload.len() != self.shard_len {
            // 流尾部不足一段：该组没有冗余，后续由 ARQ 兜底
            self.group.clear();
            return Vec::new();
        }
        self.group.push(payload.clone());
        if self.group.len() < self.codec.data_shards() {
            return Vec::new();
        }
        let parity = if self.adaptive {
            ((loss_ratio * self.codec.data_shards() as f64 * 1.5).ceil() as usize)
                .clamp(1, self.parity_cap)
        } else {
            self.parity_cap
        };
        let group_id = seq / self.codec.data_shards() as u64;
        let mut out = Vec::with_capacity(parity);
        for p in 0..parity {
            let data = self.codec.encode(p, &self.group);
            out.push(fec::encode_parity_payload(group_id, p, self.shard_len, &data));
        }
        self.group.clear();
        out
    }
}

struct Session {
    socket: Arc<UdpSocket>,
    peer: SocketAddr,
    conn_id: u64,
    cfg: UdpTransportConfig,
    payload_max: usize,
    is_server: bool,
    start: Instant,
    now: Instant,
    /// 会话空闲回收时间（毫秒）
    idle_timeout_ms: u64,
    /// 保活间隔（毫秒）
    keepalive_ms: u64,

    inbound: mpsc::Receiver<Bytes>,
    reader_task: Option<JoinHandle<()>>,
    deliver_tx: mpsc::Sender<Bytes>,
    deliver_capacity: usize,
    deliver_pending: VecDeque<Bytes>,
    write_rx: mpsc::Receiver<Bytes>,
    write_wake: Arc<Mutex<Option<Waker>>>,
    write_done: bool,

    send: SendState,
    recv: RecvState,
    send_queue: VecDeque<Bytes>,
    fec_tx: Option<FecSender>,
    fec_rx: Option<FecReceiver>,
    pacer: Pacer,

    established: bool,
    established_tx: Option<oneshot::Sender<crate::LinkerResult<()>>>,
    handshake_deadline: Instant,
    last_syn: Instant,
    last_ping: Instant,
    last_recv: Instant,
    ack_pending: bool,
    last_ack_sent: Instant,
    last_advertised_window: u32,
    fin_sent_at: Option<Instant>,
    /// 最近一次发送 FIN 的时刻（用于重传）
    last_fin_at: Instant,
    /// 已发送 FIN 的次数
    fin_sends: u32,
    peer_fin: bool,
    closed: bool,

    tx_bytes: u64,
    rx_bytes: u64,
    last_metrics: Instant,
    last_metrics_tx: u64,
    last_metrics_rx: u64,
    last_metrics_retx: u64,
    last_metrics_fec: u64,
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some(reader) = self.reader_task.take() {
            reader.abort();
        }
    }
}

impl Session {
    async fn run(mut self) -> crate::LinkerResult<()> {
        self.pump(self.now).await?;
        let mut inbound_open = true;
        loop {
            let deadline = self.next_deadline();
            let deliver_tx = self.deliver_tx.clone();
            tokio::select! {
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {}
                pkt = self.inbound.recv(), if inbound_open => {
                    match pkt {
                        Some(pkt) => {
                            self.handle_datagram(pkt).await;
                            self.wake_writer();
                        }
                        None => {
                            inbound_open = false;
                            // stream Drop 会中止 reader；已建连会话仍需继续发送 FIN。
                            if !self.established {
                                break;
                            }
                        }
                    }
                }
                chunk = self.write_rx.recv(), if !self.write_done => {
                    match chunk {
                        Some(chunk) => self.send_queue.push_back(chunk),
                        None => self.write_done = true,
                    }
                    self.wake_writer();
                }
                permit = deliver_tx.reserve(), if !self.deliver_pending.is_empty() => {
                    if let Ok(permit) = permit {
                        if let Some(chunk) = self.deliver_pending.pop_front() {
                            permit.send(chunk);
                        }
                    } else {
                        self.closed = true;
                    }
                }
            }
            self.now = Instant::now();
            self.pump(self.now).await?;
            if self.closed {
                break;
            }
        }
        debug!(conn_id = self.conn_id, "udp session closed");
        Ok(())
    }

    fn next_deadline(&self) -> Instant {
        let now = self.now;
        let mut d = now + Duration::from_secs(30);
        if !self.established {
            if !self.is_server {
                d = d.min(self.last_syn + SYN_INTERVAL);
                d = d.min(self.handshake_deadline);
            }
            return d.max(now);
        }
        if let Some(t) = self.send.earliest_deadline() {
            d = d.min(t);
        }
        if self.ack_pending {
            d = d.min(self.last_ack_sent + ACK_DELAY);
        }
        if let Some(_t) = self.fin_sent_at {
            let d2 = if self.fin_sends < FIN_MAX_SENDS {
                self.last_fin_at + FIN_RETRANSMIT
            } else {
                self.last_fin_at + FIN_LINGER
            };
            d = d.min(d2);
        }
        d = d.min(self.last_ping + Duration::from_millis(self.keepalive_ms));
        d = d.min(self.last_metrics + METRICS_INTERVAL);
        if self.pacer.enabled() {
            d = d.min(self.pacer.ready_at(now));
        }
        // 窗口受限时周期性重算，保证接收缓冲排空后能及时通告新窗口
        if self.last_advertised_window < self.cfg.window {
            d = d.min(now + Duration::from_millis(20));
        }
        d.max(now)
    }

    async fn pump(&mut self, now: Instant) -> crate::LinkerResult<()> {
        self.now = now;
        if !self.established {
            if self.is_server {
                return Ok(());
            }
            if now >= self.last_syn + SYN_INTERVAL {
                self.last_syn = now;
                let header = self.header(PacketType::Syn);
                self.send_packet(header, &[]).await;
            }
            if now >= self.handshake_deadline {
                if let Some(tx) = self.established_tx.take() {
                    let _ = tx
                        .send(Err(crate::LinkerError::Connection("udp handshake timeout".into())));
                }
                return Err(crate::LinkerError::Connection("udp handshake timeout".into()));
            }
            return Ok(());
        }

        // 1) 重传优先
        for seq in self.send.expired(now) {
            let Some(payload) = self.send.payload(seq) else { continue };
            self.send.note_sent(seq, now);
            let mut header = self.header(PacketType::Data);
            header.seq = seq as u32;
            self.send_packet(header, &payload).await;
            self.ack_pending = false;
            self.last_ack_sent = now;
        }

        // 2) 新数据（pacing + 接收窗口）
        self.send_new_data(now).await;

        // 3) ACK / 窗口通告
        //    窗口重新变大时必须主动通告，否则对端会一直停在 0 窗口（只能等心跳）
        let advertised = self.advertised_window();
        let reopened =
            advertised.saturating_sub(self.last_advertised_window) >= self.payload_max as u32;
        if (self.ack_pending && now >= self.last_ack_sent + ACK_DELAY) || reopened {
            self.send_ack(now).await;
        }

        // 4) 保活
        if now >= self.last_ping + Duration::from_millis(self.keepalive_ms) {
            self.last_ping = now;
            let header = self.header(PacketType::Ping);
            self.send_packet(header, &[]).await;
        }

        // 5) FEC 超时组
        if let Some(fec_rx) = &mut self.fec_rx {
            for (seq, data) in fec_rx.poll(now) {
                self.on_recovered(seq, data);
            }
        }

        // 6) 关闭流程
        if self.peer_fin && self.deliver_pending.is_empty() {
            self.closed = true;
            return Ok(());
        }
        if self.write_done && self.send_queue.is_empty() && !self.send.has_inflight() {
            match self.fin_sent_at {
                None => {
                    self.fin_sent_at = Some(now);
                    self.last_fin_at = now;
                    self.fin_sends = 1;
                    let header = self.header(PacketType::Fin);
                    self.send_packet(header, &[]).await;
                }
                Some(_)
                    if self.fin_sends < FIN_MAX_SENDS
                        && now >= self.last_fin_at + FIN_RETRANSMIT =>
                {
                    self.fin_sends += 1;
                    self.last_fin_at = now;
                    let header = self.header(PacketType::Fin);
                    self.send_packet(header, &[]).await;
                }
                Some(_) => {}
            }
        }
        // 所有 FIN 发完后再 linger 一段时间，避免刚发出的 FIN 还没到对端就拆会话
        if self.fin_sent_at.is_some()
            && self.fin_sends >= FIN_MAX_SENDS
            && now >= self.last_fin_at + FIN_LINGER
        {
            self.closed = true;
            return Ok(());
        }

        // 7) 空闲回收
        if now >= self.last_recv + Duration::from_millis(self.idle_timeout_ms) {
            self.closed = true;
            return Ok(());
        }

        // 8) 指标
        if now >= self.last_metrics + METRICS_INTERVAL {
            self.emit_metrics(now);
        }
        Ok(())
    }

    async fn send_new_data(&mut self, now: Instant) {
        loop {
            if self.send_queue.is_empty() || self.pacer.ready_at(now) > now {
                break;
            }
            let available = self.send.available_window() as usize;
            if available == 0 {
                break;
            }
            let Some(front) = self.send_queue.front() else { break };
            let want = front.len().min(self.payload_max);
            if (want as u32) > self.send.available_window() {
                break;
            }
            let mut chunk = self.send_queue.pop_front().expect("front checked");
            let segment = if chunk.len() > want {
                let head = chunk.split_to(want);
                self.send_queue.push_front(chunk);
                head
            } else {
                chunk
            };

            let seq = self.send.push(segment.clone(), now);
            let mut header = self.header(PacketType::Data);
            header.seq = seq as u32;
            let packet_len = crate::packet::HEADER_LEN + segment.len();
            self.send_packet(header, &segment).await;
            self.pacer.note_sent(packet_len, now);
            self.ack_pending = false;
            self.last_ack_sent = now;

            if let Some(fec_tx) = &mut self.fec_tx {
                let loss_ratio = if self.send.sent_total() == 0 {
                    0.0
                } else {
                    self.send.retransmit_total() as f64 / self.send.sent_total() as f64
                };
                let parities = fec_tx.on_data_sent(seq, &segment, loss_ratio);
                for payload in parities {
                    let header = self.header(PacketType::Fec);
                    self.send_packet(header, &payload).await;
                }
            }
        }
    }

    async fn send_ack(&mut self, now: Instant) {
        let header = self.header(PacketType::Ack);
        self.send_packet(header, &[]).await;
        self.ack_pending = false;
        self.last_ack_sent = now;
    }

    async fn send_packet(&mut self, header: Header, payload: &[u8]) {
        let pkt = header.encode(payload);
        self.tx_bytes += pkt.len() as u64;
        self.last_advertised_window = header.window;
        match self.socket.send_to(&pkt, self.peer).await {
            Ok(_) => {}
            Err(e) => {
                // 非致命：ICMP 不可达 / 网卡抖动等由重传兜底
                debug!(peer = %self.peer, error = %e, "udp send error");
            }
        }
    }

    fn header(&self, packet_type: PacketType) -> Header {
        let (ack, ack_bits) = self.recv.ack();
        let mut header = Header::new(packet_type, self.conn_id);
        header.ack = ack;
        header.ack_bits = ack_bits;
        header.timestamp_ms = crate::elapsed_ms(self.start, self.now);
        header.window = self.advertised_window();
        header
    }

    fn advertised_window(&self) -> u32 {
        let buffered: usize = self.recv.buffered_bytes()
            + self.deliver_pending.iter().map(|b| b.len()).sum::<usize>();
        let queued = self.deliver_capacity.saturating_sub(self.deliver_tx.capacity());
        let used = buffered + queued.saturating_mul(self.payload_max);
        self.cfg.window.saturating_sub(used as u32)
    }

    async fn handle_datagram(&mut self, pkt: Bytes) {
        self.rx_bytes += pkt.len() as u64;
        let (header, payload) = match Header::decode(&pkt) {
            Ok(v) => v,
            Err(e) => {
                debug!(error = %e, "drop malformed udp packet");
                return;
            }
        };
        if header.conn_id != self.conn_id {
            return;
        }
        self.last_recv = self.now;

        // 搭车 ACK（SYN/SYN_ACK 阶段不处理）
        if self.established {
            let fast = self.send.on_ack(header.ack, header.ack_bits, self.now);
            self.send.update_peer_window(header.window);
            if self.pacer.enabled() {
                self.pacer.update(self.send.delivery_rate());
            }
            for seq in fast {
                if let Some(payload) = self.send.payload(seq) {
                    self.send.note_sent(seq, self.now);
                    let mut h = self.header(PacketType::Data);
                    h.seq = seq as u32;
                    self.send_packet(h, &payload).await;
                }
            }
        }

        match header.packet_type {
            PacketType::Syn => {
                if self.is_server && !self.established {
                    self.established = true;
                    self.last_ping = self.now;
                    if let Some(tx) = self.established_tx.take() {
                        let _ = tx.send(Ok(()));
                    }
                }
                if self.is_server {
                    let h = self.header(PacketType::SynAck);
                    self.send_packet(h, &[]).await;
                }
            }
            PacketType::SynAck => {
                if !self.is_server && !self.established {
                    self.established = true;
                    self.last_ping = self.now;
                    if let Some(tx) = self.established_tx.take() {
                        let _ = tx.send(Ok(()));
                    }
                }
            }
            PacketType::Data => {
                let payload = Bytes::copy_from_slice(payload);
                let ext_seq = self.recv.extend(header.seq);
                if let Some(fec_rx) = &mut self.fec_rx {
                    fec_rx.on_data(ext_seq, &payload, self.now);
                }
                let (outcome, chunks) = self.recv.insert(header.seq, payload);
                if outcome == RecvOutcome::Delivered {
                    self.deliver(chunks);
                } else if outcome == RecvOutcome::Buffered {
                    // 乱序到达说明前面有空洞，立刻回 ACK 驱动对端快速重传
                    self.send_ack(self.now).await;
                }
                self.ack_pending = true;
            }
            PacketType::Ack => {}
            PacketType::Ping => {
                let h = self.header(PacketType::Pong);
                self.send_packet(h, &[]).await;
            }
            PacketType::Pong => {}
            PacketType::Fin => {
                self.peer_fin = true;
            }
            PacketType::Fec => {
                let Some((group_id, idx, _shard_len, data)) = fec::decode_parity_payload(payload)
                else {
                    return;
                };
                if let Some(fec_rx) = &mut self.fec_rx {
                    let recovered = fec_rx.on_parity(group_id, idx, data, self.now);
                    for (seq, data) in recovered {
                        self.on_recovered(seq, data);
                    }
                }
            }
        }
    }

    fn on_recovered(&mut self, ext_seq: u64, payload: Bytes) {
        let (outcome, chunks) = self.recv.insert_ext(ext_seq, payload);
        if outcome == RecvOutcome::Delivered {
            self.deliver(chunks);
        }
        self.ack_pending = true;
    }

    fn deliver(&mut self, chunks: Vec<Bytes>) {
        for chunk in chunks {
            // 顺序保证：一旦有块进入待发队列，新块必须排在其后。
            // 否则 deliver_tx 腾出空位后新块会插队，造成字节流乱序
            // （上层 yamux 会报 decode error / unknown version）。
            if !self.deliver_pending.is_empty() {
                self.deliver_pending.push_back(chunk);
                continue;
            }
            match self.deliver_tx.try_send(chunk) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(chunk)) => {
                    self.deliver_pending.push_back(chunk)
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.closed = true;
                    return;
                }
            }
        }
    }

    fn wake_writer(&self) {
        if let Ok(mut slot) = self.write_wake.lock() {
            if let Some(waker) = slot.take() {
                waker.wake();
            }
        }
    }

    fn emit_metrics(&mut self, now: Instant) {
        let tx = self.tx_bytes - self.last_metrics_tx;
        let rx = self.rx_bytes - self.last_metrics_rx;
        let retx = self.send.retransmit_total() - self.last_metrics_retx;
        let fec_delta = self
            .fec_rx
            .as_ref()
            .map(|f| f.recovered_total())
            .unwrap_or(0)
            .saturating_sub(self.last_metrics_fec);

        if tx > 0 {
            metrics::counter!("linkerd_transport_udp_tx_bytes_total").increment(tx);
        }
        if rx > 0 {
            metrics::counter!("linkerd_transport_udp_rx_bytes_total").increment(rx);
        }
        if retx > 0 {
            metrics::counter!("linkerd_transport_udp_retransmits_total").increment(retx);
        }
        if fec_delta > 0 {
            metrics::counter!("linkerd_transport_fec_recovered_total").increment(fec_delta);
        }
        let rtt = self.send.rtt().map(|d| d.as_secs_f64() * 1000.0).unwrap_or(0.0);
        metrics::gauge!("linkerd_transport_udp_rtt_ms").set(rtt);
        let sent = self.send.sent_total();
        let loss = if sent == 0 { 0.0 } else { self.send.retransmit_total() as f64 / sent as f64 };
        metrics::gauge!("linkerd_transport_udp_loss_ratio").set(loss);
        metrics::gauge!("linkerd_transport_udp_delivery_mbps")
            .set(self.send.delivery_rate() * 8.0 / 1_000_000.0);
        metrics::gauge!("linkerd_transport_udp_inflight_bytes")
            .set(self.send.inflight_bytes() as f64);

        self.last_metrics = now;
        self.last_metrics_tx = self.tx_bytes;
        self.last_metrics_rx = self.rx_bytes;
        self.last_metrics_retx = self.send.retransmit_total();
        if let Some(fec_rx) = &self.fec_rx {
            self.last_metrics_fec = fec_rx.recovered_total();
        }
    }
}
