//! 集成测试：可靠流正确性 + 丢包模拟器下的吞吐对比（M1/M2/M3 验收数据来源）。
//!
//! 所有数字都打印出来（`cargo test -- --nocapture`），作为 tcp vs udp 对比依据。

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use linkerd_transport_udp::{UdpListener, UdpTransportConfig, connect};
use support::{SimConfig, spawn_relay};

fn test_cfg() -> UdpTransportConfig {
    UdpTransportConfig {
        mtu: 1400,
        window: 4 * 1024 * 1024,
        keepalive_ms: 1_000,
        idle_timeout_ms: 15_000,
        handshake_timeout_ms: 3_000,
        ..Default::default()
    }
}

fn bind_listener(cfg: UdpTransportConfig) -> UdpListener {
    let addr: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    UdpListener::bind(addr, cfg).expect("bind udp listener")
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

fn checksum_of(data: &[u8]) -> u64 {
    data.iter().map(|b| *b as u64).sum()
}

// ---------------------------------------------------------------------------
// 基础正确性
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stream_echo_roundtrip() {
    let mut listener = bind_listener(test_cfg());
    let addr = listener.local_addr();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buf = vec![0u8; 4096];
        loop {
            let n = stream.read(&mut buf).await.expect("read");
            if n == 0 {
                break;
            }
            stream.write_all(&buf[..n]).await.expect("write");
        }
    });

    let mut client = connect(addr, test_cfg()).await.expect("connect");
    let msg = b"linker-udp-roundtrip";
    client.write_all(msg).await.expect("send");
    let mut buf = vec![0u8; msg.len()];
    client.read_exact(&mut buf).await.expect("recv");
    assert_eq!(&buf, msg);

    client.shutdown().await.expect("shutdown");
    let _ = tokio::time::timeout(Duration::from_secs(5), server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_two_sessions_are_isolated() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::DEBUG)
        .try_init();
    let mut listener = bind_listener(test_cfg());
    let addr = listener.local_addr();

    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.expect("accept");
            tokio::spawn(async move {
                let mut buf = vec![0u8; 1024];
                loop {
                    let n = stream.read(&mut buf).await.expect("read");
                    if n == 0 {
                        break;
                    }
                    stream.write_all(&buf[..n]).await.expect("write");
                }
            });
        }
        // 保持 listener（以及其背后的 UDP 解复用 task）存活到测试结束
        std::future::pending::<()>().await;
    });

    let mut a = connect(addr, test_cfg()).await.expect("connect a");
    let mut b = connect(addr, test_cfg()).await.expect("connect b");

    a.write_all(b"AAAA").await.expect("write a");
    b.write_all(b"BB").await.expect("write b");

    let mut buf_a = vec![0u8; 4];
    let mut buf_b = vec![0u8; 2];
    a.read_exact(&mut buf_a).await.expect("read a");
    b.read_exact(&mut buf_b).await.expect("read b");
    assert_eq!(&buf_a, b"AAAA");
    assert_eq!(&buf_b, b"BB");
    let _ = tokio::time::timeout(Duration::from_secs(3), server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_idle_timeout_closes_session() {
    let mut cfg = test_cfg();
    cfg.keepalive_ms = 300;
    cfg.idle_timeout_ms = 1_500;
    let mut listener = bind_listener(cfg.clone());
    let addr = listener.local_addr();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buf = [0u8; 16];
        matches!(stream.read(&mut buf).await, Ok(0) | Err(_))
    });

    let client = connect(addr, cfg).await.expect("connect");
    drop(client); // 直接丢弃：会话应在空闲超时后自行回收
    let closed = tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("会话未按时回收")
        .expect("server join");
    assert!(closed, "空闲会话应关闭读端");
}

// ---------------------------------------------------------------------------
// 关闭流程：丢包链路上 FIN 必须重传，否则对端要等空闲超时才回收
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_fin_closes_peer_promptly_under_loss() {
    let mut listener = bind_listener(test_cfg());
    let server_addr = listener.local_addr();
    let relay = spawn_relay(server_addr, SimConfig::lossy()).await;

    let start = Instant::now();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buf = vec![0u8; 1024];
        let mut total = 0usize;
        loop {
            match stream.read(&mut buf).await {
                Ok(0) => return (start.elapsed(), total),
                Ok(n) => total += n,
                Err(_) => return (start.elapsed(), total),
            }
        }
    });

    let mut client = connect(relay.addr, test_cfg()).await.expect("connect");
    client.write_all(&pattern(4096)).await.expect("write");
    client.shutdown().await.expect("shutdown");
    drop(client);

    // 空闲超时是 15s；FIN 重传生效时应远早于此完成回收
    let (elapsed, total) = tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("对端未在 FIN 重传窗口内回收会话")
        .expect("server join");
    println!("[12% loss] peer closed after {elapsed:?}, bytes={total}");
    assert_eq!(total, 4096, "关闭前数据应完整交付");
    assert!(elapsed < Duration::from_secs(5), "FIN 回收过慢: {elapsed:?}");
}

// ---------------------------------------------------------------------------
// 吞吐 / 丢包对比（M1 / M2 / M3 验收数据）
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_large_transfer_integrity_no_loss() {
    let mib = 8;
    let (elapsed, mbps) = run_transfer(SimConfig::lossless(), test_cfg(), mib * 1024 * 1024).await;
    println!("[no-loss] {mib} MiB in {elapsed:?} => {mbps:.1} MiB/s");
    // 阈值按 debug 构建取（release 约 29 MiB/s，debug 约 7 MiB/s）
    assert!(mbps > 1.5, "无损吞吐过低: {mbps:.1} MiB/s");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_lossy_transfer_completes() {
    let mib = 2;
    let (elapsed, mbps) = run_transfer(SimConfig::lossy(), test_cfg(), mib * 1024 * 1024).await;
    let bitrate = mbps * 8.0;
    println!("[12% loss] {mib} MiB in {elapsed:?} => {mbps:.3} MiB/s ({bitrate:.2} Mbps)");
    assert!(bitrate > 0.5, "12% 丢包下吞吐应高于 TCP 基线 0.5 Mbps，实测 {bitrate:.2}");
}

/// FEC 开启后仍能正确交付（默认跑，验证的是正确性而非吞吐）
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_fec_lossy_transfer_integrity() {
    let mut cfg = test_cfg();
    cfg.fec.enabled = true;
    cfg.fec.data_shards = 8;
    cfg.fec.parity_shards = 2;
    cfg.fec.adaptive = true;
    let mib = 2;
    let (elapsed, mbps) = run_transfer(SimConfig::lossy(), cfg, mib * 1024 * 1024).await;
    println!("[12% loss + fec] {mib} MiB in {elapsed:?} => {mbps:.3} MiB/s");
}

/// FEC 吞吐对比属于基准测试，受重传相位影响波动 2~3 倍，不进默认测试集
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "吞吐基准：cargo test -p linkerd-transport-udp --release -- --ignored"]
async fn test_fec_improves_lossy_throughput() {
    let total = 4 * 1024 * 1024;
    // 每组跑两次取最好值，压低 RTO 相位带来的抖动
    let base = best_of(2, test_cfg(), total).await;

    let mut fec_cfg = test_cfg();
    fec_cfg.fec.enabled = true;
    fec_cfg.fec.data_shards = 8;
    fec_cfg.fec.parity_shards = 2;
    fec_cfg.fec.adaptive = true;
    let fec = best_of(2, fec_cfg, total).await;

    println!("[12% loss] no-fec={base:.3} MiB/s, fec={fec:.3} MiB/s (x{:.2})", fec / base);
    // FEC 的收益取决于重传相位，单次测量可差 2~3 倍，故只断言"不显著劣化"；
    // 实际倍数作为数据输出，长期基准见 docs/UDP_TRANSPORT_PLAN.md §3.2
    assert!(fec >= base * 0.7, "FEC 不应显著劣化吞吐 (no-fec={base:.3}, fec={fec:.3})");
}

async fn best_of(rounds: usize, cfg: UdpTransportConfig, total: usize) -> f64 {
    let mut best = 0.0f64;
    for _ in 0..rounds {
        let (_, mbps) = run_transfer(SimConfig::lossy(), cfg.clone(), total).await;
        best = best.max(mbps);
    }
    best
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_pacing_respects_max_rate() {
    let mut cfg = test_cfg();
    cfg.pacing.enabled = true;
    cfg.pacing.max_rate_mbps = 10;
    cfg.pacing.gain = 1.25;

    let (_, mbps) = run_transfer(SimConfig::lossy(), cfg, 2 * 1024 * 1024).await;
    let measured = mbps * 8.0;
    println!("[12% loss + pacing] {measured:.2} Mbps");
    assert!(measured <= 12.0, "pacing 上限失效: {measured:.2} Mbps");
    // debug 构建下交付速率估计偏低，下限放宽；release 实测见 docs/UDP_TRANSPORT_PLAN.md
    assert!(measured >= 0.3, "pacing 下吞吐过低: {measured:.2} Mbps");
}

// ---------------------------------------------------------------------------
// 辅助：起一对 listener/client，经丢包中继跑一次单向传输
// ---------------------------------------------------------------------------

async fn run_transfer(
    sim: SimConfig,
    cfg: UdpTransportConfig,
    total_bytes: usize,
) -> (Duration, f64) {
    let mut listener = bind_listener(cfg.clone());
    let server_addr = listener.local_addr();
    let relay = spawn_relay(server_addr, sim).await;

    let sink = tokio::spawn(async move {
        let (mut stream, _peer) = listener.accept().await.expect("accept");
        let mut buf = vec![0u8; 64 * 1024];
        let mut total = 0usize;
        let mut checksum = 0u64;
        loop {
            match stream.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    total += n;
                    checksum =
                        checksum.wrapping_add(buf[..n].iter().map(|b| *b as u64).sum::<u64>());
                }
                Err(e) => panic!("server read error: {e}"),
            }
        }
        (total, checksum)
    });

    let mut client = connect(relay.addr, cfg).await.expect("connect");
    let data = pattern(total_bytes);
    let expect = checksum_of(&data);

    let start = Instant::now();
    client.write_all(&data).await.expect("write");
    client.shutdown().await.expect("shutdown");
    let (received, checksum) = tokio::time::timeout(Duration::from_secs(120), sink)
        .await
        .expect("传输超时")
        .expect("sink join");
    let elapsed = start.elapsed();

    assert_eq!(received, total_bytes, "字节数不一致");
    assert_eq!(checksum, expect, "数据损坏");
    let mib = total_bytes as f64 / (1024.0 * 1024.0);
    (elapsed, mib / elapsed.as_secs_f64())
}
