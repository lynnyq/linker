# 服务端双传输监听（TCP 7000 + UDP 7001）设计文档

> 日期: 2026-12-28
> 状态: 设计已确认，待实现
> 范围: 服务端监听模型、能力广播、客户端逐代理选择承载层、客户端 GUI 表单

---

## 1. 背景与目标

### 1.1 现状

服务端看起来只能"TCP 或 UDP 二选一"，实际实现比这更接近半成品：

| 环节 | 现状 |
|---|---|
| TCP 监听 | 恒开在 `bind_port`（默认 7000） |
| UDP 监听 | 仅当 `common.transport == "udp"` 才开，端口取 `bind_udp_port`，未配置则复用 `bind_port` |
| 能力广播 | 恒广播 `transport:tcp`，UDP 模式下才广播 `transport:udp` |
| 会话标注 | TCP accept 路径沿用 `config.common.transport`，UDP 模式下 TCP 会话被错标为 `udp` |
| 客户端分流 | **已实现**：`[[proxies]] transport` 会为每种 transport 各建一条独立会话 |
| 客户端 GUI | **已实现**：全局 tcp/udp 下拉 + 逐代理覆盖 |
| 端口发现 | 无。客户端必须手填 `udp_port` 与服务端 `bind_udp_port` 对齐 |

结论：**"双会话"在客户端已经做完，真正的卡点是服务端用单值枚举表达监听集合**——想同时支持两种客户端，
只能把服务端设成 `transport = "udp"`，语义上像"只用 UDP"，还附带一处会话标注错误。

### 1.2 目标

- 服务端默认同时监听 `7000/tcp` 与 `7001/udp`，两者互不影响、可独立关闭。
- 客户端**逐代理**自由选择承载层：某条 socks 代理走 UDP，同时 ssh 代理仍走 TCP。
- 服务端 UDP 端口通过握手能力自动下发，客户端无需手工对齐端口。
- 显式选择 UDP 的代理**不静默回退** TCP，避免"以为在跑 UDP，其实跑在 TCP 上"。
- 旧配置文件行为零变化。

### 1.3 非目标

- 不改 SOCKS5 协议，不实现 `UDP ASSOCIATE`（现有 socks 只支持 `CONNECT`）。
- 不引入 `auto`/按链路质量自动选路（只在全局默认上保留既有 `fallback_to_tcp`）。
- 不改 XTCP 打洞逻辑；XTCP 不使用本设计的固定 UDP 端口。
- 不做服务端热重载；`bind_udp_port` 仍需重启生效。
- 不替换 yamux，不引入新的多路复用器（仍是一条会话一条 yamux 连接）。

---

## 2. 总体模型

### 2.1 一句话

**服务端只决定"开哪些门"，客户端决定"每个代理走哪扇门"。**

```
                 ┌──────────── linkerd-server ─────────────┐
 client A ──TCP──▶ :7000/tcp  yamux 会话 ─┐                │
 client B ──UDP──▶ :7001/udp  可靠UDP会话 ─┼─▶ session ──▶ registry
 client C ──TCP──┐   :7000/tcp 第二条会话 ─┘  (独立握手/心跳)
 client C ──UDP──┘   :7001/udp 第三条会话
                 └─────────────────────────────────────────┘

 capabilities = ["tcp","udp","http","stcp","xtcp","socks",
                 "transport:tcp", "transport:udp", "transport:udp:7001"]
```

同一客户端的多条会话互不干扰：`registry::Shared::claim_proxy(client_id, proxy, transport, role)`
已把 `transport` 纳入键，双会话并存是既有能力。

### 2.2 术语

- **承载层（transport）**：client ↔ server 之间的链路，`tcp` 或可靠 `udp`。
- **代理类型（proxy type）**：`tcp`/`udp`/`http`/`stcp`/`xtcp`/`socks`，与承载层正交。
- **严格 UDP**：代理显式声明 `transport = "udp"`，失败即报错，不回退。

---

## 3. 配置规格

### 3.1 服务端 `server.toml`

```toml
[common]
bind_addr = "0.0.0.0"
bind_port = 7000            # TCP 控制端口
# bind_udp_port = 7001      # UDP 隧道端口；不写默认 7001；0 = 关闭 UDP
# transport = "udp"         # 已弃用，见 3.2
```

| `transport` | `bind_udp_port` | UDP 监听 | 说明 |
|---|---|---|---|
| 未配置 | 未配置 | **开，7001** | 新装默认双监听 |
| 未配置 | `N > 0` | 开，`N` | 显式指定端口 |
| 未配置 | `0` | 关 | 只监听 TCP |
| `"udp"` | 未配置 | 开，`bind_port` | 旧行为原样保留，启动告警建议显式写端口 |
| `"udp"` | `N > 0` | 开，`N` | 同上，端口以配置为准 |
| `"udp"` | `0` | — | **配置错误**：语义矛盾 |
| `"tcp"` | 未配置 | 关 | 旧行为原样保留 |
| `"tcp"` | `N > 0` | — | **配置错误**：语义矛盾 |
| `"tcp"` | `0` | 关 | 与"未配置 + `0`"等价，不报错 |

- `transport` 字段类型改为 `Option<TransportMode>`，用于区分"没写"与"写了 tcp"。
- 读到 `Some(_)` 时启动打印一次性 WARN：`common.transport 已弃用，请改用 bind_udp_port（0 关闭 UDP）`。
- 有效端口：`bind_udp_port.filter(|p| *p != 0).unwrap_or(if legacy_udp { bind_port } else { 7001 })`。

### 3.2 客户端 `client.toml`

字段无新增、无改名：

```toml
[common]
server_addr = "linker.example.com"
server_port = 7000
token       = "***"
# transport = "tcp"    # 全局默认承载层
# udp_port = 7001      # 留空即自动发现；仅需强制指定时填写

[[proxies]]
name = "office-socks"
type = "socks"
local_ip = "127.0.0.1"
local_port = 1080
transport = "udp"      # 该代理独立一条 UDP 会话，严格模式

[[proxies]]
name = "ssh"
type = "tcp"
local_port = 22
remote_port = 6000     # 未声明 transport → 跟随全局（TCP）
```

- `transport` 缺省沿用 `common.transport`；显式写 `udp` 表示严格模式。
- 同一 transport 的代理共用一条会话；只要组内**任一**代理显式声明，该组即为严格模式（详见 6.3）。
- `udp_port` 优先级：显式配置 > 能力自动发现 > `server_port`；显式值与服务端广播不一致时打 WARN。
- 自动发现结果只写入内存副本，不回写用户配置文件。

---

## 4. 协议与能力

`.proto` 零改动。仅扩展 `HandshakeResponse.server_capabilities` 的字符串语义：

| 能力串 | 含义 |
|---|---|
| `transport:tcp` | TCP 承载可用 |
| `transport:udp` | UDP 承载可用（**必须继续发送**，旧客户端按精确匹配判断） |
| `transport:udp:<port>` | UDP 承载可用，端口为 `<port>`（新客户端优先解析此值） |

客户端解析规则：

1. 扫描所有 `transport:udp:<port>`，取第一个可解析的 `u16` 作为自动发现端口。
2. 无带端口形式时退回 `udp_port` 或 `server_port`（兼容旧服务端）。
3. 能力清单中完全没有 `transport:*` 时视为旧服务端，不做拦截（沿用
   `check_transport_capability` 现有逻辑）。
4. 校验仍按裸值 `transport:{mode}` 精确匹配，保持旧客户端/新服务端组合可用。

---

## 5. 服务端实现

### 5.1 配置层 `linkerd-config`

`crates/linkerd-config/src/server.rs`：

- `Common.transport: Option<TransportMode>`（原为非 Option，默认 `Tcp`）。
- 新增 `Common::udp_enabled() -> bool` 与 `Common::effective_udp_port() -> u16`，承载 3.1 的表格。
- `validate()`：
  - `[transport.udp]` 校验条件由 `transport == Udp` 改为 `udp_enabled()`；
  - 新增 `transport` × `bind_udp_port` 矛盾检测（`tcp` + 非 0 端口、`udp` + 端口 0）；
  - 保留现有 `bind_port != 0`、dashboard/metrics 冲突校验。
- 7001 与 dashboard/metrics 不冲突：TCP/UDP 端口空间独立，不新增规则。

### 5.2 监听生命周期 `linkerd-server`

`crates/linkerd-server/src/lib.rs`：

1. **UDP 监听条件**：`transport == Udp` → `common.udp_enabled()`。
2. **先建监听、后算能力**：`capabilities()` 依赖实际 bind 结果，顺序调整为
   UDP listener → `opts.capabilities`。UDP 未监听成功时**不得**广播任何 `transport:udp*`。
3. **绑定失败策略**：
   - 隐式默认端口（未写 `transport`、未写 `bind_udp_port`，即新装 7001）绑定失败 →
     ERROR 日志 + 降级为 TCP-only，继续启动；
   - 显式指定（写了 `transport` 或 `bind_udp_port`）绑定失败 → 启动失败。
4. **会话标注修正**：TCP accept 路径强制 `opts.transport = TransportMode::Tcp`，
   UDP accept 路径保持 `Udp`。修复"UDP 模式下 TCP 会话被标成 udp"，该错误会影响
   会话去重、Dashboard 与指标。
5. `capabilities()` 输出：`transport:tcp` 恒有；UDP 可用时追加 `transport:udp` 与
   `transport:udp:{实际端口}`。
6. UDP accept 分支与优雅退出逻辑不变（已在 `select!` 中与 TCP 并行）。
7. **启动日志**：分别打印 `tcp listening on 0.0.0.0:7000` 与
   `udp transport listening on 0.0.0.0:7001`；降级时打印
   `udp listener disabled (bind failed): <err>，本次仅提供 TCP`。
   运维排障时第一眼就能确认实际监听集合，不必猜配置生效情况。

### 5.3 不需要改的部分

- `registry::claim_proxy` 已按 transport 区分，天然支持双会话。
- 会话主循环、心跳、空闲回收、Dashboard、指标与承载层无关。
- XTCP 独立 UDP 打洞路径不受影响。

---

## 6. 客户端实现

### 6.1 能力解析

`crates/linkerd-client/src/lib.rs`：新增 `fn parse_udp_endpoint(caps: &[String]) -> Option<u16>`，
按 4 章规则解析；`check_transport_capability` 不变。

### 6.2 UDP 端口自动发现

UDP 端口只能在 TCP 握手之后获知（UDP 连接本身要先知道端口），因此纯 UDP 客户端需要一次探测：

```
run()
 └─ 若存在 udp 分组 且 common.udp_port 为空 且 缓存为空:
       discover_udp_endpoint(config):        # crates/linkerd-client/src/transport.rs
         connect_tcp()  →  handshake()  →  parse caps  →  立即关闭
       ├─ Ok(Some(port)) → 内存副本 common.udp_port = Some(port)，写入缓存
       ├─ Ok(None)       → WARN「服务端未广播 UDP 端口」，沿用 udp_port/server_port，
       │                    是否可用交由后续 transport:{mode} 能力校验判定
       └─ Err(Auth)      → 直接上抛，中止启动（不降级）
```

- 探测复用现有 `transport::connect_tcp` 与 `session::handshake`，TLS 参数与主链路一致。
- 超时 5s；结果缓存在 `ClientSession`（`Arc<Mutex<Option<u16>>>`），每次 `run()` 至多探测一次，
  重连退避不重复探测。
- 探测结束后必须显式 `yamux.close().await` 刷出 GoAway：服务端控制流据此立即 EOF 并回收会话。
  若直接 drop，服务端要等 `session_idle_timeout_secs`（默认 90s）才清掉这个 0 代理会话。
- 显式 `udp_port` 优先于自动发现；两者不一致时打印 WARN（仍按显式值连接），避免"改了服务端端口但客户端仍连旧端口"无迹可查。
- 探测会带来服务端一个 0 代理瞬时会话（Dashboard 在线客户端数会闪一下），可接受。

### 6.3 分组与严格模式

分组键保持现有的 `TransportMode` 不变（**每种 transport 最多一条会话**），只在分组结果上附带 strict 标志：

- `strict = 组内任一代理显式声明了该 transport`（`proxy.transport == Some(mode)`）；
- strict 组的配置副本强制 `transport.udp.fallback_to_tcp = false`；
- 非 strict 的 udp 组保持用户配置（默认 `true`，UDP 不通回退 TCP）；
- **不在 `(transport, strict)` 上再拆一组**：`SessionEvent` 的
  `Connecting`/`Disconnected`/`Reconnecting`/`Stopped` 只带 transport、不带会话标识，
  一旦出现两条 UDP 会话，GUI 无法归属事件、也无法做状态聚合。代价是"全局 udp + 某代理显式 udp"
  会让整组变严格——这是可接受且可解释的行为，需在 USAGE 写明；
- 事件复用现有 `SessionEvent`：严格模式失败体现为 `Disconnected { reason }`，
  reason 必须包含 `udp` 字样，便于 GUI 归因。
- **早退分支不能漏**：现有 `run()` 在"只有一个分组且模式等于 `common.transport`"时直接
  `run_with_backoff()`，这条路径同样要套用 strict（改配置副本），否则单组严格 UDP 仍会按用户配置回退。
- 探测发生在分组之前，写入的是内存副本；分组后的子配置必须继承该端口，不能各自重新探测。

### 6.4 事件与统计

- `SessionEvent::ProxyRegistered` 增加 `transport: TransportMode`，GUI 据此标注每个代理实际使用的承载层；
- `SessionEvent::Connected` 增加 `udp_port: Option<u16>`（本会话实际连接的 UDP 端口，TCP 会话为 `None`），
  供 GUI 显示 `UDP :7001` 并在排障时确认自动发现结果；
- 会话级状态按 transport 唯一键归属，无需引入额外的会话/分组标识。

### 6.5 「测试连接」语义

`crates/linkerd-client/src/control.rs::test_connection` 只在
`Disconnected { retry_in_ms: None }` 时提前收尾，其余连接级失败会重试到整体超时，
报告退化成"xx ms 内未完成握手/注册"。新模型下严格 UDP 建链失败正是连接级失败，需要：

- 严格组建链失败时以 `retry_in_ms: None` 上报（或让 `test_connection` 对首轮失败直接收尾），
  让报告给出"UDP 不可用"的具体原因而不是泛化超时；
- `ProbeReport` / `ProxyProbe` 记录 transport，报告能表达"tcp 组成功、udp 组失败"。

---

## 7. 客户端 GUI

### 7.1 必改（新模型下的错误行为）

| 位置 | 问题 | 改法 |
|---|---|---|
| `ui/app.js` `normalize()` 尾部 `if (out.common.transport === "tcp") out.common.udp_port = null` | 全局 tcp + 代理 udp 时把端口清空 | 删除该行 |
| `src/state.rs` `GuiStatus.transport` / `session_id` 为单值 | 双会话下后连的覆盖先连的，状态与会话号显示错 | 改为 `sessions: Vec<SessionStatus { transport, session_id, stage, connected_at_ms, udp_port }>`，键 = transport |
| `src/state.rs` 缺会话状态聚合规则 | 两条会话时无法回答"现在整体算什么状态" | 按下方聚合规则实现，前端只渲染 |
| `src/state.rs` `ProxyStatus` | 无承载层信息，无法核对 socks 实际走哪条 | 增加 `transport: Option<String>`，由 `ProxyRegistered` 填充 |
| `src/events.rs` `Disconnected` 只写 `last_error` | 严格 UDP 建链失败时该组代理永远停在 `registering` | `Disconnected` 时把该 transport 下仍为 `registering` 的代理标 `failed` 并写入原因 |
| `ui/app.js` 顶部摘要与向导摘要 `${transport.toUpperCase()}` | 只反映全局值 | 推导显示 `tcp` / `udp` / `tcp+udp` |
| `ui/app.js` UDP 参数区展开条件 `c.transport === "udp"` | 全局 tcp + 代理 udp 时参数折叠 | 条件改为"全局 udp 或任一代理 udp" |

聚合规则（写进 `state.rs`，前端只渲染）：

- 会话键 = transport；`Connecting`/`Connected` 按 transport 插入或更新对应条目。
- 顶层 `stage` 取"最差"：任一会话 `Reconnecting` → `Reconnecting`；否则任一 `Connecting` → `Connecting`；
  否则全部 `Connected` → `Connected`；全部结束 → `Idle`。
- `proxy → transport` 归属在启动时按配置快照缓存（`proxy.transport ?? common.transport`），
  事件到达时按该映射归档，避免运行中改配置导致错位。

### 7.2 文案与默认值

- 服务器页「UDP 端口」：placeholder 改「留空=自动发现（通常 7001）」，并提示仅在服务端未广播时填写。
- 传输页全局下拉：`tcp` / `udp（优先，失败自动回退 TCP）`，不新增枚举值。
- 传输页「握手失败回退 TCP」：说明"任一同 transport 代理显式选择 udp 时，该组整体不回退"。
- 代理页「传输」label 改「隧道传输」，选项：`跟随全局` / `tcp` / `udp（严格，不回退）`，
  并在下方提示"同 transport 的代理共用一条会话，严格性作用于整组"。
- socks 代理卡片增加灰色提示：「SOCKS5 仅支持 CONNECT（TCP），本项只影响 client ↔ server 隧道承载」。
- 无需新增字段：socks 的 `local_ip`/`local_port`/`username`/`secret_key` 已齐备，
  `REMOTE_PORT_TYPES` 已正确排除 socks，`client_id` 仅 http 需要。

### 7.3 体验增强

- **会话预览**：编辑页底部显示推导结果，如 `2 条会话：tcp[ssh] · udp[socks]`；
  UDP 端口在运行时才确定，预览里显示 `udp[自动]` 而非猜端口。
- **状态徽标**：`TCP` / `UDP` / `TCP+UDP` + 实际发现的 `UDP :7001`。
- **测试连接报告**：`linkerd-client` 的 `ProxyProbe` 增加 `transport`，报告行显示 `socks · udp · 1080`。
- **严格模式失败提示**：代理行按"UDP 不可用：服务端未广播 UDP / 端口被拦截"呈现，而非泛化网络错误。

---

## 8. 兼容矩阵与失败处理

| 服务端 \ 客户端 | 旧客户端（手填 `transport`/`udp_port`） | 新客户端 |
|---|---|---|
| 旧 `transport = "tcp"` | 现状不变 | TCP 正常；UDP 分组报"服务端不支持" |
| 旧 `transport = "udp"`（端口 7000） | 现状不变 | 兼容：无端口字段时用配置/`server_port` |
| 新服务端默认（7001） | 端口对齐即可用；未对齐且允许回退 → 静默回退 TCP | 全自动 |

失败处理约定：

1. 服务端未广播 UDP 且能力已知（探测或任一会话已拿到 caps）→ 严格 UDP 组在发起点立即失败并给出明确原因，
   不必等 UDP 握手超时；能力未知时按 UDP 握手超时失败，错误信息必须包含 `transport=udp`，同样不重试空转。
2. 客户端 UDP 握手超时（非严格）→ 按 `fallback_to_tcp` 回退，并递增
   `linkerd_transport_fallback_total`、保留 `fell_back` 标记。
3. 客户端能力探测失败但 UDP 仍被显式配置 → 使用配置端口继续，不让探测阻塞启动。
4. 服务端 UDP 端口隐式默认绑定失败 → 降级 TCP-only、不广播 UDP 能力（客户端因此不会误选）。

---

## 9. 测试与验收

### 9.1 测试清单

**服务端**

- 配置单测：3.1 表格全部 9 种组合（含两种矛盾报错）。
- 能力单测：UDP 开启含 `transport:udp` 与 `transport:udp:<port>`；关闭时两者皆无。
- e2e：默认配置下 TCP 客户端与 UDP 客户端**并发**接入同端口空间，两侧代理均注册成功且可通。
- e2e：`bind_udp_port = 0` 时 UDP 客户端失败/回退，TCP 不受影响。
- e2e：UDP 模式下 TCP 会话的 `transport` 标注为 `tcp`（回归 5.2 第 4 条）。

**客户端**

- 单测：`parse_udp_endpoint` 覆盖裸值、带端口、缺失、旧能力清单。
- 单测：全局 udp + 某代理显式 udp 仍只产生一条 udp 会话，且 strict = true；全部隐性 udp 时 strict = false。
- 单测：只有一个严格 UDP 分组时走早退分支，`fallback_to_tcp` 仍被强制为 false。
- e2e：仅含 socks（`transport = "udp"`、未填 `udp_port`）的客户端自动发现 7001，
  注册成功并通过 SOCKS5 `CONNECT` 访问后端。
- e2e：探测会话在服务端**立即**回收（`yamux.close()` 生效），不出现 90s 的 0 代理残留会话。
- 集成：严格 UDP 不可用时 `test_connection` 首轮即返回明确原因，不耗满超时。

**GUI**

- 手工核对清单：UDP 端口留空保存后不被 `normalize()` 清空；双会话时代理行分别显示 `tcp`/`udp`；
  严格 UDP 失败文案正确；会话预览与摘要文案随配置变化。

### 9.2 验收标准

1. 默认 `server.toml`（无 `transport`、无 `bind_udp_port`）启动后，TCP 客户端与 UDP 客户端可同时在线，
   各自代理可用；启动日志同时出现 7000/tcp 与 7001/udp 两行。
2. 客户端只配 `type = "socks"` + `transport = "udp"`、不写 `udp_port`，能自动连到 7001，
   经 1080 访问后端成功；服务端侧该会话 `transport` 为 `udp`。
3. 同一客户端同时配 socks(udp) 与 ssh(tcp)，服务端出现两条会话，两代理并存，
   且 TCP 会话的 `transport` 标注为 `tcp`。
4. `bind_udp_port = 0` 时，严格 UDP 客户端不静默改走 TCP：能力已知时首轮即报"服务端不支持 UDP"，
   能力未知时在 UDP 握手超时（≤5s）后报错；TCP 客户端不受影响。
5. 旧配置 `transport = "udp"`（未写端口）升级后仍监听 `bind_port/udp`，旧客户端无需改动即可连上。
6. GUI：UDP 端口留空保存后不被清空；代理列表分别显示 `tcp`/`udp`；顶部显示 `TCP+UDP`；
   严格 UDP 失败时对应代理行给出 UDP 相关原因而非泛化错误。
7. 探测结束后服务端会话立即回收，不出现长达 90s 的 0 代理残留会话。

---

## 10. 文档与示例改动

- `README.md`：承载层章节改为"服务端默认双监听、客户端逐代理选择"。
- `docs/USAGE.md`：`[common]` 字段表、端口表、防火墙章节（7001/udp）、第 12 章双会话说明。
- `docs/UDP_TRANSPORT.md`：默认端口 7001、双监听、自动发现。
- `configs/server.toml.example`、`configs/client.toml.example`：同步新字段语义。
- `crates/linkerd-server/src/main.rs` `example_config()`：同步示例与注释。
- `crates/linkerd-client/src/main.rs` 的 `gen_config` 示例块（`transport`/`udp_port` 注释）：
  改为"留空自动发现"，删掉"必须与 bind_udp_port 对齐"的表述。
- 历史文档 `docs/superpowers/specs/2026-12-15-linker-design.md:426` 写有
  `bind_udp_port = 7001 # XTCP 需要 UDP`，与事实不符。历史设计文档不回溯修改，
  但 USAGE 中必须明确"XTCP 打洞不使用该端口"。

---

## 11. 风险与取舍

| 风险 | 影响 | 处理 |
|---|---|---|
| 默认开 7001/udp | 升级后多开一个端口，可能与既有服务冲突 | 绑定失败降级 TCP-only 并 ERROR 日志；发布说明标注 |
| 能力探测多一次 TCP 握手 | 纯 UDP 客户端启动多一个 RTT；服务端出现瞬时会话 | 仅在需要时探测、结果缓存；后续可选给握手加 `probe` 标记消除噪声 |
| 同一客户端出现两条会话 | 在线客户端/会话计数变为"每条会话一个" | Dashboard 与文档说明按会话计数；不合并统计，保持实现简单 |
| 旧客户端 + 新服务端默认 7001 | 旧客户端未配 `udp_port` 会连到 7000/udp 失败并回退 TCP | 已保留 `transport = "udp"` 旧配置在 7000 的行为；发布说明提示显式写端口 |
| 严格 UDP 不可用 | 用户代理不可用而非降级可用 | 明确报错 + GUI 归因，符合"显式选择即承诺"的取舍 |
| 默认开 UDP 扩大攻击面 | 伪造源地址的 SYN 会占用 UDP 会话表（`MAX_SESSIONS` 已有上限） | 防火墙可只放行 TCP；文档标注 `bind_udp_port = 0` 可彻底关闭 |

---

## 12. 实施顺序

1. `linkerd-config`：`Option<TransportMode>`、`udp_enabled()`/`effective_udp_port()`、校验与矛盾检测。
2. `linkerd-server`：监听条件、先监听后算能力、绑定失败策略、TCP 会话标注修正。
3. `linkerd-client`：能力解析、自动发现（含 `yamux.close()` 回收）、严格分组与组内取或、
   事件字段（`ProxyRegistered.transport` / `Connected.udp_port`）、`test_connection` 严格组快速失败。
4. `linkerd-client-gui`：7.1 必改项 → 7.2 文案 → 7.3 体验增强。
5. 测试补齐 + 文档/示例同步。
