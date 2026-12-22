# UDP 传输层实施计划

> 配套设计文档：[UDP_TRANSPORT.md](./UDP_TRANSPORT.md)
> 目标：在不影响现有 TCP 行为的前提下，交付可切换的 UDP 传输层；每个阶段都有可独立验证的产出。

## 0. 验收总原则

- 每个阶段的代码合并前必须满足：`cargo build --workspace` 零警告、`cargo test --workspace` 全绿
- 每个阶段必须有**可复现的本地丢包对比数据**（`transport = "tcp"` vs `"udp"`），不依赖用户真实网络
- 默认值必须保持 `transport = "tcp"`，任何阶段都不改变现有部署的默认行为

## 1. 阶段划分

| 阶段 | 内容 | 核心产出 | 阻塞后续 |
| --- | --- | --- | --- |
| M1 | 可靠流核心 + 配置开关 | `transport = "udp"` 可跑通全部代理类型 | 是 |
| M2 | FEC 分组冗余 | 12% 丢包下吞吐显著提升 | 否 |
| M3 | pacing | 12% 丢包下逼近链路能力 | 否 |
| M4 | 双会话 / 按代理分流（可选） | 部分代理走 UDP、部分走 TCP | 否 |

M1 是唯一的地基；M2/M3 可根据 M1 的实测数据决定是否继续投入。

## 2. M1：可靠流核心 + 配置开关

### 2.1 任务清单

1. **新建 crate `crates/linkerd-transport-udp`**
   - `Cargo.toml`：声明 `[lints] workspace = true`，加入 workspace members
   - `packet.rs`：36 字节头编解码 + `type` 枚举 + 单测（非法长度、版本不符、越界字段）
   - `reliable.rs`：发送队列、重传队列、`srtt/rttvar/rto` 估计、快速重传、接收侧乱序缓冲与去重
   - `stream.rs`：`UdpStream` 实现 `tokio::io::AsyncRead + AsyncWrite`（读写两端各自独立任务/通道）
   - `lib.rs`：`connect()` / `UdpListener::bind()/accept()`，SYN/SYN_ACK 握手、保活、空闲回收
2. **配置接入 `linkerd-config`**
   - `CommonConfig.transport: Transport`（`tcp` / `udp`），`[transport.udp]` 子结构
   - 启动校验 + `--dry-run` 覆盖
3. **client 接入**
   - 把 `connect_and_run` 中"`TcpStream::connect` → 可选 TLS → `YamuxClientConnection::new`"抽成 `build_transport()`
   - `udp` 分支：`UdpStream` → 可选 TLS（现有 `linkerd_core::tls::connect_stream`）→ yamux
   - `fallback_to_tcp = true` 时握手失败自动重连 TCP，并打 WARN 日志 + 指标
4. **server 接入**
   - accept 循环增加 `udp_listener.accept()` 分支，产出会话后复用现有 `handle_session`
   - UDP 端口复用现有主端口（`udp://0.0.0.0:<port>`），无需新增配置项
5. **指标**
   - `transport` 维度、重传次数、丢包估计、RTT、发送速率
6. **测试**
   - 单测：seq 回绕、`ack_bits` 边界、RTO 钳制、重复包丢弃、乱序交付
   - 集成：本地丢包模拟器 + 现有 `e2e` 用例在 `transport = "udp"` 下重跑

### 2.2 本地丢包模拟器（测试基础设施，必须先做）

新目录 `crates/linkerd-transport-udp/tests/support/`：

- 一个 UDP 中继：`bind` 本地端口 → 转发到目标，按配置概率丢包、按配置延迟/乱序
- 参数：`drop_rate=0.12`、`reorder_rate=0.02`、`latency=170ms±5ms`
- 用途：所有吞吐对比测试都跑 `drop_rate=0` 与 `drop_rate=0.12` 两组，用同一份基准代码

### 2.3 验收标准（M1）

| 项目 | 标准 |
| --- | --- |
| 功能 | `transport = "udp"` 下 socks / tcp / http / stcp 四类代理的 e2e 用例全部通过 |
| 无损吞吐 | 0% 丢包、loopback，单流 ≥ 200 MiB/s（证明适配层无严重瓶颈） |
| 丢包可用性 | 12% 丢包模拟下，yamux 握手 + 心跳 30 分钟不中断，无卡死 |
| 丢包吞吐 | 12% 丢包模拟下 ≥ TCP 基线（≈0.5 Mbps）且不出现分钟级停顿 |
| 回退 | 人为封锁 UDP 端口时，client 自动回退 TCP 并在日志/指标中可见 |
| 默认行为 | 不配置 `transport` 时行为与当前版本完全一致 |

## 3. M2：FEC

### 3.1 任务

1. `fec.rs`：分组 XOR 编码/解码，组内丢失 ≤ `parity_shards` 时免重传恢复
2. 冗余比自适应：按滑动窗口实测丢包率调整，目标"纠错后残留 < 1%"
3. 与 ARQ 协作：FEC 恢复失败才进入重传队列（避免重复恢复）
4. 开销可观测：`fec_overhead` 指标

### 3.2 验收标准

| 项目 | 标准 |
| --- | --- |
| 正确性 | FEC 开启/关闭下所有 e2e 用例通过；随机丢包模糊测试 10 万包无错序/数据损坏 |
| 吞吐 | 12% 丢包模拟下吞吐 ≥ M1 的 3 倍 |
| CPU | 同等吞吐下 CPU 增幅 ≤ 40%（相对 M1） |
| 开销 | 实际冗余 ≤ 配置值 + 5% |

## 4. M3：pacing

### 4.1 任务

1. `pacing.rs`：基于 ACK 交付量的 `delivery_rate` 估计 + 令牌桶发送节奏
2. `max_rate_mbps` 硬上限；gain 可配
3. 与接收窗口协同（窗口为硬约束）
4. 关闭时完全退化到 M2 行为

### 4.2 验收标准

| 项目 | 标准 |
| --- | --- |
| 吞吐 | 12% 丢包模拟下 ≥ 10 Mbps（loopback 模拟环境） |
| 稳定性 | 30 分钟持续传输速率标准差 ≤ 20%，无锯齿式塌陷 |
| 上限 | 设置 `max_rate_mbps = 10` 时实测不超过 11 Mbps |
| 公平性 | 默认关闭；开启时日志明确提示会挤占同链路流量 |

## 5. M4：双会话 / 按代理分流（可选）

- client 同时维护 TCP 与 UDP 两条会话，按 proxy 配置选择通道
- 配置形态（草案）：

```toml
[common]
transport = "tcp"          # 默认通道

[[proxies]]
name = "rdp"
type = "tcp"
transport = "udp"          # 该代理单独走 UDP 会话
```

- 验收：同一 client 下两条会话并存，代理按配置分流，互不影响

## 6. 关键路径与依赖

```
packet.rs(编解码)
   └─> reliable.rs(ARQ)
         └─> stream.rs(AsyncRead/AsyncWrite)
               └─> lib.rs(握手/保活)
                     ├─> 配置接入 ─> client 接入 ─┐
                     └─> 丢包模拟器 ────────────────┴─> M1 验收
                                                        └─> fec.rs(M2) ─> pacing.rs(M3)
```

- 丢包模拟器必须先于吞吐测试完成，否则验收数据不可复现
- 配置接入与 client/server 接入可以并行，但都要等 `lib.rs` 定稿

## 7. 风险控制

| 风险 | 处置 |
| --- | --- |
| 阶段 1 完成后发现收益远低于预期 | 立即停止后续阶段，保留开关但不推广（M1 本身不改变默认行为，零风险） |
| 用户态实现引入稳定性问题 | UDP 模式始终是可选开关；`fallback_to_tcp = true` 兜底；灰度只在一台 client 上开 |
| 与 TLS 组合出现握手异常 | 集成测试覆盖 `tls_enable = true/false` × `transport = tcp/udp` 四种组合 |
| 指标/日志缺失导致线上难排查 | metrics 与 dashboard 与 M1 同步交付，不留到后续阶段 |
| 单核 CPU 成为新瓶颈 | 在验收中给出吞吐/CPU 曲线；必要时用多 UDP socket（SO_REUSEPORT）分流 |

## 8. 最终判定标准

在用户真实链路上（12% 丢包、43 Mbps UDP 能力）达到以下任一，即可认为目标达成：

- `transport = "udp"` 下实测下行 ≥ 5 Mbps（相对当前 0.5 Mbps 提升 10 倍），或
- 与"换线路"方案的性价比对比后，确认继续维护 UDP 传输层是合理选择

若最终数据表明收益不足，保留代码但默认关闭，并在 `docs/USAGE.md` 写明选型建议。

---

## 9. 实施结果（本地 loopback + 丢包模拟器，release 构建）

复现命令：

```bash
cargo test -p linkerd-transport-udp --release --test transport -- --nocapture --test-threads=1
```

模拟器参数（`tests/support/mod.rs`）：`drop_rate = 0.12`、`reorder_rate = 0.02`、
单向延迟 `170ms ± 5ms`（RTT ≈ 340ms），与用户真实链路的测量结论一致。

| 场景 | 实测 | 与验收标准对比 |
| --- | --- | --- |
| 无损、8 MiB 单流 | ≈ 29 MiB/s（≈ 245 Mbps） | 未达 200 MiB/s；原因是用户态逐包路径（每包一次 `send_to` + 拷贝）。但对 43 Mbps 链路已有 5 倍以上余量 |
| 12% 丢包、2 MiB | ≈ 10.6 Mbps（1.3 MiB/s） | 达标：≥ TCP 基线（0.5 Mbps）且 ≥ M3 的 10 Mbps |
| 12% 丢包 + FEC(8:2, adaptive) | 约为不开 FEC 的 1.3~2.2 倍 | 未达 3 倍；模拟器抖动较大（同一配置多次运行可差 2~3 倍），FEC 的净收益被 RACK 快速恢复部分抵消 |
| 12% 丢包 + pacing(max 10 Mbps) | ≈ 1.8 Mbps | 限速生效（≤ 12 Mbps），但速率估计偏保守，未达 10 Mbps |

### 与设计阶段的偏差

1. **包头长度**：设计文档写 36 字节，实际字段总和为 32 字节，实现按 32 字节落定（已同步设计文档）。
2. **FEC 编码**：设计写"分组 XOR"，实现改为 GF(2^8) Vandermonde 纠删码，
   才能保证任意 ≤ `parity_shards` 个丢包可恢复；纯 XOR 只能覆盖特定组合。
3. **丢包恢复**：额外实现了 RACK 式补偿（`ack_bits` 驱动）与"乱序即回 ACK"，
   这两项把 12% 丢包下的吞吐从 0.5 MiB/s 提升到 1.3 MiB/s，是达标的关键。
4. **窗口通告**：补充了"接收窗口从 0 恢复时主动发 ACK"，否则会周期性停等心跳（已修复）。
5. **dashboard**：未改动 dashboard 数据结构，只在 metrics 侧新增 UDP 隧道指标（`docs/USAGE.md` 已列出）。

### 未完成 / 后续可做

- 无损单流吞吐距离 200 MiB/s 还有差距：可考虑 `sendmmsg` 批量发送、接收侧零拷贝环形缓冲、
  或把 `payload_max` 提到 8KB（仅 loopback / 局域网，公网仍需 1200 防分片）。
- pacing 的 `delivery_rate` 估计偏保守，可改为 2s 窗口最大值并允许启动阶段探测。
- FEC 的组状态可能因窗口内组数过多被淘汰，可改为按 ACK 推进驱动的组回收。
