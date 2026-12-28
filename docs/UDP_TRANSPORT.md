# UDP 传输层设计（linkerd-transport-udp）

> 目标：在保留现有 TCP 隧道的前提下，为 client↔server 这段传输新增可切换的 UDP 模式，
> 以应对高丢包跨境链路。SOCKS 代理与内网穿透（tcp/stcp/http）共用同一条隧道，因此一处改动两者同时受益。

## 1. 背景数据（本次实测，作为设计输入）

| 项目 | 实测值 | 说明 |
| --- | --- | --- |
| 链路 UDP 下行能力 | 43 Mbps | `iperf3 -u -b 50M -R`，证明带宽充足 |
| 链路丢包率 | ~12%（10Mbps 与 50Mbps 下几乎一致） | 与速率无关 → 随机丢包，非拥塞丢包 |
| TCP 单流下行 | 0.4~0.6 Mbps | 12% 丢包使 cwnd 打回 10 个包 + RTO 退避 |
| TCP 8 并发下行 | 1.26 Mbps | 仅约 2x，多连接分摊收益有限 |
| BBR 状态 | `cwnd:10`、`minrtt:17ms` vs `rtt:166ms`、`bw:650Kbps` | minrtt 失真导致 BDP 算小，cwnd 被压死 |
| linker 自身（loopback 两跳 relay） | 3.4 GiB/s | 应用层不是瓶颈，无需优化 relay |

结论：带宽够、丢包是唯一障碍。任何"丢包即退让"的拥塞控制在 12% 丢包下都会自杀，因此需要
**可靠传输 + 前向纠错 + 不依赖丢包信号的 pacing**。

## 2. 设计原则

1. **只加不改**：代理层（tcp/http/socks/stcp/xtcp）、yamux、协议信封、TLS 全部不动。
2. **服务端默认双监听**：`7000/tcp` 与 `7001/udp` 同时开启（`bind_udp_port = 0` 可关闭 UDP），
   客户端逐代理选择承载层；旧的 `transport = "udp"` 单值开关已弃用但保留兼容。
3. **端口自动发现**：UDP 端口随握手能力下发（`transport:udp:<port>`），客户端 `udp_port` 留空即可，
   无需与服务端 `bind_udp_port` 手工对齐。
4. **复用泛型边界**：`linkerd-yamux` 已泛型化为 `S: AsyncRead + AsyncWrite + Unpin + Send + 'static`，
   新传输层只要实现该 trait，`YamuxClientConnection::new(stream)` / `YamuxServerConnection::new(stream)` 零改动。
5. **安全模型不变**：可靠流之上仍然走现有 TLS（可选）与 framed 握手 + token；UDP 层的包头不参与认证，
   但 TLS 保证载荷完整性，包头被伪造最多造成重传或丢连接，不会造成数据篡改。

## 3. 分层结构

```
代理类型 (tcp/http/socks/stcp/xtcp)        ← 不变
        │
      yamux（多路复用）                     ← 不变，泛型接入
        │
   TLS（可选，保持现状）                    ← 不变，跑在可靠流之上
        │
 linkerd-transport-udp（新增）              ← 本设计范围
   ├─ 分片/重组 + 序号 + 选择性重传 (ARQ)
   ├─ FEC 分组冗余（阶段 2）
   ├─ pacing（阶段 3）
   └─ NAT 保活 / RTT 采样
        │
     UDP socket
```

## 4. 包格式

固定 32 字节头（4+8+4+4+4+4+4），小端序：

```
 0                   1                   2                   3
 +-------------------+-------------------+-------------------+-------------------+
 | ver(4) | type(4)  |     flags(8)      |           header_len(u16)          |
 +-------------------+-------------------+-------------------+-------------------+
 |                              conn_id (u64)                                 |
 +---------------------------------------------------------------------------+
 |                                seq (u32)                                   |
 +---------------------------------------------------------------------------+
 |                                ack (u32)                                   |
 +---------------------------------------------------------------------------+
 |                              ack_bits (u32)                                |
 +---------------------------------------------------------------------------+
 |                        timestamp_ms (u32)                                  |
 +---------------------------------------------------------------------------+
 |                     window (u32，接收方剩余缓冲字节)                        |
 +---------------------------------------------------------------------------+
 |                              payload ...                                   |
 +---------------------------------------------------------------------------+
```

`type` 取值：

| 值 | 名称 | 用途 |
| --- | --- | --- |
| 1 | SYN | client 建连，携带 conn_id + 随机 nonce |
| 2 | SYN_ACK | server 确认，回带 nonce 校验 |
| 3 | DATA | 承载可靠流数据，`seq` 为字节流内的段序号 |
| 4 | ACK | 纯确认（可搭车在 DATA 上） |
| 5 | PING | 保活 / RTT 采样 |
| 6 | PONG | PING 回应 |
| 7 | FIN | 关闭 |
| 8 | FEC | 冗余包（阶段 2） |

约束：
- `payload_max = mtu - 32`，默认 `mtu = 1200`（规避 PPPoE/VPN/隧道场景的 PMTU 黑洞）。
- 每个 DATA 包对应一段连续字节流，`seq` 单调递增，用于去重、排序、选择性确认。
- `ack_bits`：以 `ack` 为基准，向前 32 个 seq 的接收位图（对应 KCP 的 `una + ack_bits` 语义）。

## 5. 连接建立与多路分离

- client 每次会话生成随机 `conn_id: u64`，向 server UDP 端口发 SYN；server 回 SYN_ACK 并创建会话。
- server 侧**单 UDP socket 多会话**：以 `(peer_addr, conn_id)` 为键解复用，每个会话一个可靠流对象。
- UDP 层完成后，上层立即执行现有流程：可选 TLS 握手 → yamux → framed 握手（token 校验）。
  认证失败即销毁会话，与今天 TCP 行为一致。
- 会话空闲超时（默认 60s 无包）回收；PING 间隔默认 15s，兼顾 NAT 映射保活与开销。

## 6. 可靠性（ARQ）

采用 KCP 风格的选择性重传，实现集中在 `reliable.rs`：

- **RTO 估计**：`srtt`/`rttvar` 平滑，`rto = srtt + 4*rttvar`，钳制在 `[100ms, 3s]`。
- **快速重传**：连续 3 个 ACK 的 `ack` 未推进 → 立即重传最老段；接收侧遇到乱序包时**立刻回 ACK**，
  让发送侧能迅速凑齐重复 ACK（不必等 ACK 延迟）。
- **RACK 式补偿**：`ack_bits` 里出现比 `snd_una` 更大的已确认段时，凡是「发送时刻早于已确认段一个
  srtt、却仍未确认」的段一律判定丢失并立刻重传。12% 随机丢包下这是主要的恢复手段，
  实测把丢包链路吞吐从 0.5 MiB/s 提到 1.3 MiB/s（约 10 Mbps）量级。
- **窗口通告**：接收窗口从 0 恢复时必须主动发 ACK（记录上次通告值），
  否则发送侧只能等心跳才能恢复传输。
- **发送队列**：按 seq 排序；超时/丢失段进入重传队列，优先于新数据。
- **接收侧**：乱序缓冲 + 连续交付；重复包直接丢弃并回 ACK。
- **流控**：仅使用接收窗口（`window` 字段 = 剩余缓冲字节），默认 4 MiB。
  **不设 cwnd**（见 7.3 的理由），但窗口必须严格遵守，避免内存失控。

## 7. 三个关键策略

### 7.1 分片与重组

- 上层写入的字节流按 `payload_max` 切片，每片一个 DATA 段，不跨段共享 seq。
- 接收侧按 seq 放入 BTreeMap，连续段直接交付给 `AsyncRead` 侧，空洞等待重传。
- 接收窗口满时向发送方通告小窗口（`window` 字段），发送方停止发送新数据但继续发重传。

### 7.2 FEC（阶段 2）

- 采用 GF(2^8) 上的系统化 Vandermonde 纠删码（第 `p` 行系数为 `α^(p·i)`，`α = 2`，多项式 `0x11d`），
  每 `data_shards` 个 DATA 段生成 `parity_shards` 个冗余包（默认 8:2，25% 开销）。
  相比纯 XOR 单冗余，Vandermonde 保证任意 ≤ `parity_shards` 个丢包都能恢复（通过 m×m 高斯消元）。
- 单组内丢失 ≤ `parity_shards` 时可无重传恢复，降低 RTT 级恢复延迟。
- 冗余比自适应：按滑动窗口内的实测丢包率调整，目标"纠错后残留丢包 < 1%"。
- 关掉 FEC 时行为与阶段 1 完全一致（配置开关）。

### 7.3 pacing（阶段 3）

- **不用丢包当拥塞信号**：12% 随机丢包下，任何 AIMD 都会把速率打到底。
- 速率估计：基于 ACK 携带的交付量计算 `delivery_rate`，取窗口最大值；发送节奏 = `delivery_rate × gain`（gain 默认 1.25）。
- 上限由配置 `max_rate_mbps` 与接收窗口共同约束。
- 代价：对同链路其他流量不够友好（Hysteria 的 brutal 模式同理），因此默认关闭，需显式开启。

## 8. Rust 接口

```rust
pub struct UdpTransportConfig {
    pub mtu: u16,              // 默认 1200
    pub window: u32,           // 默认 4 MiB
    pub keepalive_ms: u64,     // 默认 15_000
    pub fec: FecConfig,        // enabled / data_shards / parity_shards / adaptive
    pub pacing: PacingConfig,  // enabled / max_rate_mbps / gain
    pub handshake_timeout_ms: u64,
}

/// 客户端：建立一条可靠流
pub async fn connect(peer: SocketAddr, cfg: UdpTransportConfig) -> LinkerResult<UdpStream>;

/// 服务端：单 socket 多会话解复用
pub struct UdpListener { /* ... */ }
impl UdpListener {
    pub fn bind(addr: SocketAddr, cfg: UdpTransportConfig) -> LinkerResult<Self>;
    pub async fn accept(&mut self) -> LinkerResult<(UdpStream, SocketAddr)>;
}

/// 两者均实现 tokio::io::AsyncRead + AsyncWrite
```

对接现有代码（无需改动）：

```rust
let udp = linkerd_transport_udp::connect(addr, cfg).await?;
let yamux = YamuxClientConnection::new(udp);   // 现有泛型直接接受
```

## 9. 配置设计

`server.toml` / `client.toml` 共用 `[common]`：

```toml
[common]
# server: 不写 bind_udp_port 即默认监听 7001/udp；写 0 关闭 UDP
# bind_udp_port = 7001
# server: transport 已弃用，仅用于兼容旧配置
# client: 全局默认承载层
# transport = "tcp"
# client: 留空即从握手能力自动发现
# udp_port = 7001

[transport.udp]
mtu = 1200
window = 4194304
keepalive_ms = 15000
fallback_to_tcp = true     # UDP 握手失败自动回退（严格组强制关闭）

[transport.udp.fec]
enabled = false
data_shards = 8
parity_shards = 2
adaptive = true

[transport.udp.pacing]
enabled = false
max_rate_mbps = 100
gain = 1.25
```

校验规则（启动时 `--dry-run` 可验证）：
- `mtu ∈ [576, 1500]`；`window ≥ 64 KiB`；`parity_shards < data_shards`
- 服务端 UDP 未开启（`bind_udp_port = 0` 或 `transport = "tcp"`）时忽略 `[transport.udp]`
- `transport = "tcp"` 与 `bind_udp_port > 0`、`transport = "udp"` 与 `bind_udp_port = 0` 视为配置矛盾，直接报错

## 10. 改动清单

| 位置 | 改动 |
| --- | --- |
| `Cargo.toml`（workspace） | members 增加 `crates/linkerd-transport-udp` |
| `crates/linkerd-transport-udp/`（新增） | `lib.rs`（对外 API）、`packet.rs`（编解码）、`reliable.rs`（ARQ）、`fec.rs`、`pacing.rs`、`stream.rs`（AsyncRead/AsyncWrite 适配） |
| `crates/linkerd-config` | `CommonConfig` 增加 `transport` 及 `[transport.udp]` 子结构 + 校验 |
| `crates/linkerd-client/src/lib.rs` | `connect_and_run` 里把"TCP connect → 可选 TLS → yamux"抽成 `build_transport()`，按配置分支 |
| `crates/linkerd-server/src/lib.rs` | accept 循环增加 `udp_listener.accept()` 分支，复用现有 `handle_session` |
| `crates/linkerd-dashboard` / metrics | UDP 隧道指标：`linkerd_transport_udp_{tx_bytes,rx_bytes,retransmits}_total`、`linkerd_transport_udp_{rtt_ms,loss_ratio,delivery_mbps,inflight_bytes}`、`linkerd_transport_fec_recovered_total`、`linkerd_transport_fallback_total` |
| `docs/USAGE.md` | 新增 UDP 传输配置说明与选型建议 |

新增 crate 必须带 `[lints] workspace = true`（工作区约定）。

## 11. 明确不做

- 不改动 SOCKS5 监听、`proxy_listener_loop`、STCP/HTTP 路由选择逻辑
- 不改动 XTCP P2P（本身已是 UDP 打洞）
- 不替换 yamux 的多路复用（阶段 4 的双会话方案也只做"两条独立会话"，不引入新多路复用器）
- 不做加密算法变更（TLS 组合方式不变）

## 12. 风险与回退

| 风险 | 影响 | 应对 |
| --- | --- | --- |
| 用户态重传/FEC 的 CPU 开销 | 高带宽时单核打满 | 基准测试纳入验收；大包合并、批量 ACK |
| UDP 被中间网络封锁或 QoS | 会话不可用 | `fallback_to_tcp = true` 自动回退；日志与 dashboard 指标提示 |
| 包头可被伪造 | 最多造成重传/掉线 | TLS 保护载荷；阶段 4 可加头部 HMAC |
| brutal pacing 挤占同链路流量 | 影响其他业务 | 默认关闭，`max_rate_mbps` 强制上限 |
| 内存占用 = 窗口 × 会话数 | 大并发时内存放大 | 默认 4 MiB，配置可调；会话上限沿用代理层限流 |
| 换线路可能更划算 | 大量工作收益有限 | 阶段 1 先出对比数据再决定是否继续投入 |
