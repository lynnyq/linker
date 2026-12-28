# 服务端双传输监听 · 实现计划

> 日期: 2026-12-28
> 依据: [设计文档](../specs/2026-12-28-dual-transport-listen-design.md)
> 说明: 按里程碑拆解，每个任务给出「改哪些文件 + 验收方式」。M1 完成即可让服务端默认双监听；
> M2 完成后客户端可自动发现 UDP 端口并严格分组；M3 是 GUI；M4 收尾文档与端到端验收。

---

## 0. 前置约定

- 每个任务完成后必须通过：

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test -p <本次改动涉及的 crate>
```

- 服务端/客户端行为验收一律本地起服务：`cargo run -p linkerd-server -- --config /tmp/server.toml`，
  客户端用 `--dry-run` 校验配置、用 GUI 或 CLI 实连。
- 端口占用检查：`lsof -nP -iUDP:7001`、`lsof -nP -iTCP:7000`（macOS/Linux 通用）。
- 提交粒度建议按里程碑；**不擅自 commit**，每个里程碑完成后再确认。

---

## 1. 里程碑总览

| 里程碑 | 交付物 | 完成标志 |
|---|---|---|
| M1 | 配置语义 + 服务端默认双监听 + 能力广播 | 默认 `server.toml` 下 TCP 与 UDP 客户端可同时在线，`bind_udp_port = 0` 可关 |
| M2 | 客户端端口自动发现 + 严格分组 + 事件字段 | socks(udp) 不填 `udp_port` 也能连上；严格 UDP 失败不回退 |
| M3 | GUI 表单与状态改造 | 代理行能区分 tcp/udp，顶部显示 `TCP+UDP`，端口留空不被清空 |
| M4 | 文档、示例、端到端验收 | 设计文档 §9.2 七条验收标准全部通过 |

依赖关系：M1 → M2 → M3；M4 最后。M1 与 M3 之间无代码依赖，可并行。

---

## 2. M1 · 配置与服务端双监听

### T1 `linkerd-config` 配置语义

- 改 [server.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-config/src/server.rs)：
  - `Common.transport` 由 `TransportMode`（默认 `Tcp`）改为 `Option<TransportMode>`，`#[serde(default)]`。
  - 新增 `udp_enabled() -> bool`、`effective_udp_port() -> u16`，严格实现设计文档 §3.1 九行矩阵：
    - `bind_udp_port == Some(0)` → 关；
    - `transport == Some(Tcp)` → 关；
    - `transport == Some(Udp)` 且未写端口 → `bind_port`（旧行为）；
    - 其余（未写 `transport`）→ `bind_udp_port.unwrap_or(7001)`。
  - `validate()`：
    - `[transport.udp]` 校验条件从 `transport == Udp` 改为 `udp_enabled()`；
    - 矛盾检测：`transport == Some(Tcp)` 且 `bind_udp_port` 为非 0 值 → 报错；
      `transport == Some(Udp)` 且 `bind_udp_port == Some(0)` → 报错；`tcp + 0` 合法。
  - 注意：`Common` 目前 `#[derive(Default)]`，`Option` 天然默认 `None`，不需要手写 `Default`。
- 单测覆盖九行矩阵 + 两种矛盾报错；补一条「`tcp + 0` 不报错」。
- **验收**：`cargo test -p linkerd-config`；`cargo run -p linkerd-server -- --dry-run` 对旧配置不报错。

### T2 示例配置与 CLI 帮助同步

- 改 [main.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-server/src/main.rs) 的 `example_config()`：
  `bind_udp_port` 注释改为「默认 7001；0 关闭」，`transport` 标注「已弃用」。
- 改 [configs/server.toml.example](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/configs/server.toml.example) 同步。
- `main.rs` 启动日志改为打印实际监听集合（见 T3），此处先把配置加载日志的 `bind` 字段扩展为 `tcp=... udp=...|off`。
- **验收**：`cargo run -p linkerd-server -- --gen-config` 输出与实际语义一致；`--dry-run` 通过。

### T3 服务端监听生命周期与能力广播

- 改 [lib.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-server/src/lib.rs)：
  - 抽出纯函数 `resolve_udp_listener(config) -> UdpPlan`（`Off` / `Listen { port, explicit }`），
    便于单测"何时降级、何时启动失败"，不要在 `run()` 里内联判断。
  - `run()` 顺序调整为：TCP listener → UDP listener（按 `udp_enabled()`）→ 构造 `opts.capabilities`；
    UDP bind 失败时：`explicit == true` 返回 `Err`，否则 ERROR 日志 + `udp=None` 继续。
  - `capabilities()` 改为接受「实际监听状态」参数：UDP 可用时追加 `transport:udp` 与
    `transport:udp:{实际端口}`；不可用时两者都不加。
  - TCP accept 分支显式 `opts.transport = TransportMode::Tcp`（修复 UDP 模式下 TCP 会话被标 udp）。
  - 启动日志分别打印 `tcp listening on …` / `udp transport listening on …` / 降级原因。
- 单测：`resolve_udp_listener` 覆盖九行矩阵 + 两种矛盾；`capabilities` 在有/无 UDP 时的字符串集合
  （与 [lib.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-server/src/lib.rs)
  现有 `udp_capability_requires_an_active_udp_listener` 合并改写）。
- **验收**：`cargo test -p linkerd-server --lib`。

### T4 服务端 e2e

- 新增 `crates/linkerd-server/tests/e2e_dual_transport.rs`，复用 `tests/e2e_integration.rs` 的启动脚手架：
  - 默认配置（未写 `transport`/`bind_udp_port`，端口用临时端口，UDP 端口显式给一个空闲端口）
    → 一个 TCP 客户端 + 一个 UDP 客户端并发注册，各自代理回环可通。
  - `bind_udp_port = 0` → 能力清单无 `transport:udp*`；UDP 客户端失败，TCP 客户端不受影响。
  - UDP 监听开启时，TCP 会话的 `transport` 标注为 `tcp`。
- **验收**：`cargo test -p linkerd-server --test e2e_dual_transport`。

---

## 3. M2 · 客户端发现与严格模式

### T5 能力解析

- 改 [lib.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client/src/lib.rs)：
  新增 `pub(crate) fn parse_udp_endpoint(caps: &[String]) -> Option<u16>`，
  扫描 `transport:udp:<port>` 取首个可解析值；`check_transport_capability` 保持不变。
- 单测：裸值、带端口、两者共存、缺失、完全无 `transport:*`（旧服务端）。
- **验收**：`cargo test -p linkerd-client --lib`。

### T6 UDP 端口自动发现

- 改 [transport.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client/src/transport.rs)：
  新增 `pub async fn discover_udp_endpoint(config: &ClientConfig) -> LinkerResult<Option<u16>>`
  = `connect_tcp` + `session::handshake` + `parse_udp_endpoint` + **`yamux.close().await`**，
  整体 5s 超时；鉴权错误原样上抛。
- 改 [lib.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client/src/lib.rs) `run()`：
  - `ClientSession` 增加 `discovered_udp: Arc<Mutex<Option<Option<u16>>>>`（内层 `None` 表示已探测但服务端没给）；
  - 判定「存在 udp 分组 且 `udp_port` 为空 且 未探测过」→ 探测，结果写入**内存副本** `cfg.common.udp_port`；
  - 显式 `udp_port` 与发现值不一致时 `warn!`；
  - 子会话配置必须继承该端口（在克隆配置处统一设置，不要各分支各写一遍）。
- **验收**：`cargo test -p linkerd-client`；本地起默认 server，用 CLI `--dry-run` + 实连观察日志出现发现端口。

### T7 严格分组

- 改 [lib.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client/src/lib.rs) `run()`：
  - 分组键保持 `TransportMode`；新增 `strict = 组内任一 proxy.transport == Some(mode)`；
  - strict 组把配置副本的 `transport.udp.fallback_to_tcp` 置 false；
  - **早退分支（单组且等于 `common.transport`）也要走同一套 strict 处理**；
  - 严格组建链失败时 `Disconnected.reason` 必须包含 `udp`（便于 GUI 归因），不进入回退分支。
- 单测：全局 udp + 一个显式 udp → 仍是一条 udp 会话且 strict；全隐性 udp → 非 strict；单组早退分支 strict 生效。
- **验收**：`cargo test -p linkerd-client --lib`。

### T8 事件字段

- 改 [control.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client/src/control.rs)：
  `ProxyRegistered` 增加 `transport: TransportMode`；`Connected` 增加 `udp_port: Option<u16>`。
- 同步发送点：`connect_and_run` 与 `register_proxies`；`udp_port` 取本次建链实际端口（TCP 为 `None`）。
- 同步消费点：GUI [events.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client-gui/src/events.rs)
  与 [control.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client/src/control.rs) 内
  `test_connection` 的匹配臂（此处先让它能编译，GUI 语义在 M3 处理）。
- **验收**：`cargo build --workspace` + `cargo test -p linkerd-client`。

### T9 「测试连接」严格组快速失败

- 改 [control.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client/src/control.rs)：
  - `ProxyProbe` 增加 `transport: TransportMode`，`ProbeReport` 增加 `udp_port: Option<u16>`；
  - 严格组建链失败时以 `retry_in_ms: None` 上报（或在 `test_connection` 里对首轮连接级失败直接收尾），
    报告给出"UDP 不可用"原因，不耗满超时。
- 集成测试：构造"仅 UDP 且严格"的配置打到 TCP-only 服务端，断言 `ProbeReport.error` 含 `udp` 且耗时远小于超时。
- **验收**：`cargo test -p linkerd-client`。

### T10 客户端 e2e

- 扩展 `crates/linkerd-client/tests/e2e_client.rs`：
  - 仅 socks（`transport = "udp"`、不填 `udp_port`）→ 自动发现服务端端口，注册成功，经 SOCKS5 `CONNECT` 打通后端；
  - 探测会话在服务端**立即**回收：服务端侧观察不到持续 90s 的 0 代理会话（以注册表快照或日志断言）；
  - 严格 UDP + 服务端无 UDP → 首轮失败，且不产生 TCP 会话。
- **验收**：`cargo test -p linkerd-client --test e2e_client`。

---

## 4. M3 · GUI

### T11 状态模型

- 改 [state.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client-gui/src/state.rs)：
  - 新增 `SessionStatus { transport, session_id, stage, connected_at_ms, udp_port }`，
    `GuiStatus` 用 `sessions: Vec<SessionStatus>` 取代单值 `transport`/`session_id`；
    `GuiStatus.stage` 保留为派生字段（序列化给前端）。
  - `ProxyStatus` 增加 `transport: Option<String>`。
  - 实现聚合规则：`Reconnecting` > `Connecting` > `Connected` > `Idle`（取最差）；
    `proxy → transport` 映射在 `from_config` 时按 `proxy.transport ?? common.transport` 缓存。
- 改 [events.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client-gui/src/events.rs)：
  - `Connecting`/`Connected` 按 transport upsert `sessions`；
  - `ProxyRegistered` 填 `ProxyStatus.transport`；
  - `Disconnected` 时把该 transport 下仍 `Registering` 的代理标 `Failed` 并写入原因。
- **验收**：`cargo test -p linkerd-client-gui`（如有）+ `cargo clippy`；手工双会话观察状态不闪回。

### T12 表单字段

- 改 [app.js](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client-gui/ui/app.js)：
  - 删 `normalize()` 尾部 `if (out.common.transport === "tcp") out.common.udp_port = null;`
  - `f-udp-port` placeholder 改「留空=自动发现（通常 7001）」，加一行提示；
  - 全局传输下拉文案：`tcp` / `udp（优先，失败自动回退 TCP）`；
  - 「握手失败回退 TCP」说明改为"任一同 transport 代理显式选择 udp 时该组整体不回退"；
  - 代理卡片「传输」→「隧道传输」，选项 `跟随全局` / `tcp` / `udp（严格，不回退）`，加组语义提示；
  - socks 卡片加"SOCKS5 仅支持 CONNECT（TCP）"提示；
  - UDP 参数区展开条件改「全局 udp 或任一代理 udp」。
- **验收**：手工新建配置 → 保存 → 重新打开，`udp_port` 留空仍是空、填了不丢；TOML 导出与手写等价。

### T13 体验增强

- 改 [app.js](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client-gui/ui/app.js)：
  - 顶部摘要与向导摘要由代理列表推导 `tcp` / `udp` / `tcp+udp`；
  - 状态徽标 `TCP` / `UDP` / `TCP+UDP`，UDP 徽标带 `:{udp_port}`；
  - 编辑页底部「会话预览」：`2 条会话：tcp[ssh] · udp[socks]`，UDP 显示 `udp[自动]`；
  - 测试连接报告行显示 `socks · udp · 1080`；
  - 严格失败时代理行展示 UDP 归因文案。
- **验收**：手工清单（见 T14）。

### T14 GUI 手工验收

- 双会话：socks(udp) + ssh(tcp) → 代理行分别显示 udp/tcp，顶部 `TCP+UDP`，会话预览两行。
- 严格失败：服务端 `bind_udp_port = 0` → 连接后代理行标红并给出 UDP 原因，不无限转圈。
- 端口发现：服务端 7001 → 徽标显示 `UDP :7001`；`udp_port` 手填错误值 → 日志有 WARN。
- 记录结果到本计划末尾的「验收记录」小节。

---

## 5. M4 · 文档与收尾

### T15 文档与示例

- [README.md](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/README.md)：承载层章节改为"服务端默认双监听 + 客户端逐代理选择"。
- [USAGE.md](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/docs/USAGE.md)：`[common]` 字段表、端口表、防火墙（7001/udp）、
  §12 双会话与严格语义；明确"XTCP 打洞不使用该端口"。
- [UDP_TRANSPORT.md](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/docs/UDP_TRANSPORT.md)：默认 7001、双监听、自动发现。
- [client.toml.example](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/configs/client.toml.example) 与
  [client main.rs](file:///Users/yangqian/rust/src/github.com/lynnyq/linker/crates/linkerd-client/src/main.rs) 的 `gen_config` 示例块：
  改为"留空自动发现"，删掉"必须与 `bind_udp_port` 对齐"的表述。
- **验收**：文档中的配置片段逐条 `--dry-run` 通过。

### T16 全量回归

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --workspace
```

- 逐条核对设计文档 [§9.2 验收标准](../specs/2026-12-28-dual-transport-listen-design.md)，
  把结果填进下方记录表。
- **验收**：七条全部通过，无 clippy 警告。

---

## 6. 验收记录

| 设计文档 §9.2 | 结果 | 证据（日志/测试名） |
|---|---|---|
| 1 默认双监听并发在线 | 通过 | `linkerd-server/tests/e2e_dual_transport.rs::tcp_and_udp_clients_coexist`；本地启动日志同时出现 `tcp listening on 127.0.0.1:17000` 与 `udp transport listening on 127.0.0.1:7001`（未写 bind_udp_port → 默认 7001） |
| 2 socks(udp) 自动发现并打通 | 通过 | `linkerd-client/tests/e2e_client.rs::socks_over_udp_auto_discovers_server_port`（Connected 事件 `udp_port = 服务端端口`，SOCKS5 CONNECT 回环成功） |
| 3 双会话代理并存、TCP 标注正确 | 通过 | `e2e_dual_transport::tcp_and_udp_clients_coexist`：同 client_id + 同名代理在 tcp/udp 两条会话同时注册且各自回环；若 TCP 会话被错标 udp，注册会顶替并导致 TCP 回环失败 |
| 4 `bind_udp_port = 0` 严格 UDP 报错不回退 | 通过 | `e2e_client::strict_udp_fails_fast_without_tcp_session`（ProxyFailed + Disconnected 均含 udp，耗时 < 5s，无残留 TCP 会话）、`e2e_client::test_connection_reports_strict_udp_failure_quickly`（< 5s 返回）、`e2e_dual_transport::udp_disabled_keeps_tcp_only`（能力清单无 `transport:udp*`，TCP 不受影响） |
| 5 旧 `transport = "udp"` 行为不变 | 通过 | 本地启动日志 `udp transport listening on 127.0.0.1:17001`（复用 bind_port）+ 弃用 WARN；`linkerd-config::server::tests::legacy_udp_without_port_reuses_bind_port`、`resolve_udp_plan_matrix` |
| 6 GUI 字段与状态正确 | 代码完成，待人工确认 | `sessions: Vec<SessionStatus>` 聚合、代理行承载层列、`normalize()` 不再清空 `udp_port` 均已实现；需启动 GUI 按 T14 清单核对（顶部徽标、留空保存、严格失败文案） |
| 7 探测会话立即回收 | 通过 | `e2e_client::socks_over_udp_auto_discovers_server_port`：注册后服务端在线会话在 5s 内归 1，再等 300ms 仍为 1（无 0 代理探测会话残留） |

回归命令（全部通过）：

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --workspace
```

---

## 7. 风险与回退点

| 环节 | 风险 | 回退方式 |
|---|---|---|
| T3 双监听默认开启 | 7001 被占用导致启动异常 | 已设计降级；仍异常则显式 `bind_udp_port = 0` |
| T6 自动发现 | 探测在某些 NAT/防火墙下不稳定 | 保留手填 `udp_port` 作为逃生通道；必要时后续加 `probe` 标记消除瞬时会话 |
| T7 严格分组 | 与用户预期不符（以为只是单代理） | 文案已明确"组内取或"；必要时退化为"仅显式代理所属组严格"并加事件标识（设计文档 §6.3 备选） |
| T11 GUI 状态模型 | 会话聚合改动波及托盘/通知逻辑 | 回退到单值 `transport` + 只显示 `TCP+UDP` 徽标，代理行仍靠 `ProxyRegistered.transport` 区分 |
| M3 整体 | GUI 改造阻塞发布 | GUI 与 M1/M2 无代码依赖，可先发服务端+客户端，GUI 随后跟进 |

回退顺序（从轻到重）：GUI 改造 → 自动发现（退回手填端口）→ 严格分组（退回全局回退）→
服务端默认双监听（去掉默认 7001，恢复 `transport` 单值语义）。前两步不影响协议，可单独回退。
