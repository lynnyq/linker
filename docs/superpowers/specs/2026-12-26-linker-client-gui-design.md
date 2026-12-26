# Linker 桌面客户端（GUI + 托盘）设计文档

> 日期: 2026-12-26
> 状态: 设计已确认，待实现
> 范围: 新增跨平台桌面客户端，覆盖 macOS / Linux / Windows

---

## 1. 目标与非目标

### 1.1 目标

给现有 `linkerd-client`（CLI）配一个同能力的图形客户端，让「配好就能用」不再依赖手写 TOML：

- **跨平台桌面应用**：macOS / Linux / Windows 三平台，系统托盘常驻
- **图形化配置**：向导创建、分段表单编辑、多服务器配置档切换、导入已有 `client.toml`
- **结构化状态**：连接状态机、每个代理的注册状态与远端端口、实时上下行速率
- **可观测**：日志页（过滤/搜索/导出）、流量趋势图
- **生命周期**：关闭到托盘、单实例、开机自启、系统通知、自动更新
- **零协议改动**：GUI 产出的 TOML 与手写 `client.toml` 完全等价，CLI 可直接复用同一文件

### 1.2 非目标（第一版不做）

- 不做服务端 GUI（server 侧继续用 `server.toml` + Web Dashboard）
- 不做 token 的系统钥匙串存储（明文写 TOML，与 CLI 行为一致，文档标注风险）
- 不做多语言（界面中文，预留 i18n 结构但不实现切换）
- 不做 macOS 代码签名与公证（需 Apple 开发者账号，见 §11.3）
- 不做 GUI 内的协议扩展或新代理类型

---

## 2. 技术选型

| 方案 | 结论 | 说明 |
|---|---|---|
| **Tauri 2 + 静态 HTML/CSS/JS** | **选用** | 复用 dashboard 的暗色设计语言与 Chart.js；官方插件覆盖托盘/自启/通知/单实例/更新；前端是纯静态文件，**不需要 Node 构建链** |
| wry + tao 手写壳 | 否 | 托盘/自启/通知/更新/IPC 全部自己接，工作量最大且无生态 |
| egui / eframe | 否 | 纯 Rust 无 WebView，但表单控件、中文排版、视觉精致度弱于网页方案 |
| 托盘 + 浏览器 Web UI | 否 | 最省力，但不是真正的桌面窗口，与「带 UI 客户端」诉求不符 |

选型带来的约束，需要接受：

- 依赖系统 WebView：Windows 走 WebView2（Win10 1803+，Win11 自带）、Linux 走 WebKitGTK 4.1、macOS 走 WKWebView
- 安装包体积约 5–10 MB（不含 WebView 运行时）
- 构建需要 `tauri-cli`（`cargo install tauri-cli`），但**不需要 Node/npm**

### 2.1 运行时版本约束

沿用工作区既有约束：Rust edition 2024、`rust-version = 1.85`；新增依赖 `tauri = "2"`、`tauri-plugin-{autostart,notification,single-instance,updater}`、`tokio-util`（`CancellationToken`）。

---

## 3. 总体架构

```
┌────────────────────────────── linkerd-client-gui（单个进程）──────────────────────────────┐
│                                                                                          │
│  Tauri 主线程                          tokio（tauri::async_runtime）                      │
│  ┌────────────────────┐               ┌──────────────────────────────────────────────┐   │
│  │ 窗口 / 托盘 / 菜单  │               │ SessionController                            │   │
│  │ 主题切换 / 通知     │  invoke       │   └─ ClientSession::run()（含重连退避）      │   │
│  └─────────┬──────────┘ ◄────────────► │        ├─ handshake / 注册代理               │   │
│            │  app.emit                │        ├─ relay_with_stats(DashboardState)   │   │
│            ▼                          │        └─ socks / xtcp 子任务                │   │
│  ┌────────────────────┐               └───────────────┬──────────────────────────────┘   │
│  │ ui/ 静态前端        │                               │ SessionEvent（broadcast）        │
│  │ 侧栏 + 概览/代理/   │ ◄──── events bridge ──────────┘                                  │
│  │ 日志/设置           │               ┌──────────────────────────────────────────────┐   │
│  └────────────────────┘               │ traffic 采样任务（1s）← DashboardState        │   │
│                                       │ logging RingBuffer（2000 行）← tracing Layer   │   │
│                                       └──────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────────────────────────────┘
                    │ yamux（TCP / UDP + 可选 TLS）             │ 配置文件读写
                    ▼                                          ▼
              linkerd-server                          ~/Library/Application Support/Linker
```

关键原则：

- **`linkerd-client` 库保持无 GUI 依赖**：GUI 专属逻辑（窗口、托盘、设置、日志 UI）全部在新 crate
- **状态只有一份来源**：连接状态机、代理注册状态、流量都来自库侧事件与 `DashboardState`，前端不自行推断
- **CLI 与 GUI 共享同一份配置格式**：库不感知 profile，profile 只是 GUI 侧的目录组织

---

## 4. 对 `linkerd-client` 的改造

改动集中在「可取消」「可观测」两点，CLI 行为与输出保持不变。

### 4.1 新增控制层（`crates/linkerd-client/src/control.rs`）

```rust
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use linkerd_config::client::ClientConfig;
use linkerd_core::DashboardState;
use linkerd_core::LinkerResult;
use linkerd_config::transport::TransportMode;

/// 会话生命周期事件（GUI 的唯一状态来源）
#[derive(Debug, Clone)]
pub enum SessionEvent {
    Connecting { transport: TransportMode },
    Connected { session_id: u32, transport: TransportMode, connected_at_ms: u64 },
    ProxyRegistered { name: String, proxy_type: String, remote_port: u16 },
    ProxyFailed { name: String, error: String },
    Disconnected { reason: String, retry_in_ms: Option<u64> },
    Reconnecting { attempt: u32, delay_ms: u64 },
    Stopped,
}

/// 会话外部挂载点；CLI 不填任何字段，零开销
#[derive(Clone, Default)]
pub struct SessionHooks {
    pub events: Option<broadcast::Sender<SessionEvent>>,
    pub stats: Option<DashboardState>,
    pub cancel: Option<CancellationToken>,
}

/// GUI 用的启动/停止入口
pub struct SessionController { /* handle: Mutex<Option<JoinHandle<()>>>, cancel, tx, dashboard, running: AtomicBool */ }

impl SessionController {
    pub fn new() -> Self;
    pub async fn start(&self, config: ClientConfig) -> LinkerResult<()>;
    pub async fn stop(&self);
    pub fn subscribe(&self) -> Option<broadcast::Receiver<SessionEvent>>;
    pub fn stats(&self) -> Option<DashboardState>;
    pub fn is_running(&self) -> bool;
}
```

行为约定：

- `start` 在已运行时返回错误（`LinkerError::Config("session already running")`），不做隐式重启
- `stop` 先 `cancel.cancel()`，再等 `JoinHandle` 最多 3 秒；超时直接 `abort()`，保证端口（SOCKS listener、代理远端端口）能尽快释放
- `SessionController` 生命周期内复用同一个 `broadcast::Sender`，GUI 只需订阅一次

### 4.2 `ClientSession` 的可取消化

- `ClientSession::with_hooks(config, hooks)` 新增构造入口；`ClientSession::new(config)` 等价于 `with_hooks(config, SessionHooks::default())`
- 所有等待点都参与取消：`connect_tcp` / `connect_udp` / `do_handshake` / 注册代理重试的 `sleep` / 退避 `sleep`
- `run_with_backoff` 的循环头部与 `sleep` 用 `tokio::select!` 包住 `cancel.cancelled()`；触发时发 `SessionEvent::Stopped` 并正常返回 `Ok(())`（不当作错误）
- 按 transport 分流的子会话共享同一个 `CancellationToken`，`stop` 时一起退出
- `start_socks_listeners` 里的常驻任务同样持有 token，`stop` 时退出并释放监听端口

### 4.3 流量统计接入

- `ClientSession` 持有 `hooks.stats: Option<DashboardState>`
- 代理注册成功后调用 `stats.register_proxy(name, proxy_type, 0, remote_port)`，保证后续 `add_relay_bytes` 有对应桶
- 所有 relay 调用点从 `relay(a, b)` 换成 `relay_with_stats(a, b, stats.clone(), proxy_name, inbound_is_a)`：
  - 客户端侧语义固定：`a` 恒为隧道流（公网侧），`b` 恒为本地后端，**入站方向是 `a → b`，故 `inbound_is_a = true`**
  - TCP / STCP visitor / XTCP 中继三处一致，均为 `true`
  - SOCKS 走 `linkerd-proxy-socks` 内部自建的中继，尚未接入 `relay_with_stats`，因此 SOCKS 流量暂不计入 `DashboardState`（后续在 socks crate 侧补齐）
- 不改 `linkerd-proxy-tcp` 的接口，服务端逻辑零影响

### 4.4 日志

- GUI **不调用** `linkerd_core::init_logging()`（内部用 `.init()`，与自定义 subscriber 冲突）
- GUI 自行组装 `tracing_subscriber`：`fmt::layer()`（终端）+ 自定义 `RingBufferLayer`（写内存环形缓冲 + 可选落盘）
- 落盘单文件上限 5 MB，超出轮转为 `app.log.1`（只保留 1 份），避免长期运行撑满磁盘

### 4.5 GUI ↔ 前端 IPC 契约

**命令（前端 `invoke`）**

| 命令 | 作用 |
|---|---|
| `get_bootstrap()` | 一次拿全：settings、profile 列表、当前 profile、连接状态、日志尾部 |
| `list_profiles` / `switch_profile(id)` | 配置档管理 |
| `create_profile(draft)` / `update_profile(id, draft)` / `delete_profile(id)` / `duplicate_profile(id)` | 增删改 |
| `import_profile(path)` / `export_profile(id, path)` | 导入导出 |
| `validate_profile(draft)` | 字段级错误回显（不落盘） |
| `probe_local_backends(proxies)` | 本地后端端口可达性探测 |
| `test_connect(draft)` | 临时会话握手 + 注册，返回各代理 `remote_port` 与耗时 |
| `connect()` / `disconnect()` / `get_status()` | 会话控制 |
| `get_logs(since_seq, filter)` / `clear_logs()` / `export_logs(path)` | 日志 |
| `get_traffic()` | 首屏回填趋势（此后靠事件推送） |
| `update_settings(patch)` / `check_update()` / `install_update()` | 设置与更新 |
| `reveal_config_dir()` | 在文件管理器中打开配置目录 |

**事件（后端 `app.emit`）**

| 事件 | 载荷 |
|---|---|
| `session://event` | 原样转发 `SessionEvent` |
| `session://state` | 后端状态机派生的 UI 状态（前端只渲染，不自行推断） |
| `traffic://sample` | `{ ts, in_rate, out_rate, total_in, total_out }`，每秒一次，前端保留 120 个点 |
| `log://line` | `{ seq, ts, level, target, message }` |

---

## 5. 状态机与事件流

连接状态由 `SessionController` 与事件推导，前端只做展示：

```
Idle ──start()──► Connecting ──Connected──► Connected ──Disconnected──► Reconnecting ──► Connecting …
  ▲                    │                        │                            │
  └──── stop() ────────┴────────────────────────┴──────── stop() ────────────┘
```

- `Idle`：未启动；`Connecting`：建链/握手/注册代理；`Connected`：主循环运行中
- `Reconnecting`：显示重连倒计时（库侧 `Reconnecting { attempt, delay_ms }`）
- `Stopping`：`stop()` 已调用但会话未完全退出（前端显示「正在断开」）
- 鉴权失败（握手被服务端拒绝）**不再重试**，直接回 `Idle` 并提示重填 token；其余错误按指数退避重连

前端状态推导规则写在一个纯函数里（`deriveUiState(events[])`），便于单测。

---

## 6. 配置与存储

### 6.1 目录布局

| 用途 | macOS | Windows | Linux |
|---|---|---|---|
| 配置根 | `~/Library/Application Support/Linker/` | `%APPDATA%\Linker\` | `~/.config/linker/` |
| profile | `<root>/profiles/<id>.toml` | 同左 | 同左 |
| 索引 | `<root>/profiles.json` | 同左 | 同左 |
| 应用设置 | `<root>/settings.json` | 同左 | 同左 |
| 日志 | `~/Library/Logs/Linker/app.log` | `%LOCALAPPDATA%\Linker\logs\app.log` | `~/.local/state/linker/logs/app.log` |

路径通过 Tauri `path()` API 取基目录后拼接，保证三平台可读、可被用户直接找到。

### 6.2 profile 文件

- 内容就是标准 `client.toml`：`[common]`、`[[proxies]]`、`[transport.udp]`
- 不需要额外元数据：显示名写在索引里，不污染 TOML（保证 CLI 可原样使用）
- 「导入」= 读取任意路径的 TOML → `ClientConfig::from_file` 校验 → 复制为 `profiles/<新 id>.toml` 并登记索引
- 「导出」= 复制到用户选择的位置，内容不变

### 6.3 索引与设置

```json
// profiles.json
{ "profiles": [ { "id": "3f6c…", "name": "家里 NAS", "last_used": 1798258000 } ] }

// settings.json
{
  "theme": "system",
  "close_to_tray": true,
  "autostart": false,
  "notifications": true,
  "last_profile": "3f6c…",
  "window": { "width": 960, "height": 640 }
}
```

- 写文件采用「临时文件 + rename」避免写坏；读取失败时回退默认值并提示
- 索引与文件不一致（文件被手动删掉）时，启动时清理孤儿条目并提示

### 6.4 表单 ↔ TOML 映射

- 表单结构体与 `ClientConfig` 一一对应，保存时直接 `toml::to_string`（需给 `linkerd-config` 的 `ClientConfig` / `Common` / `ProxyItem` 补 `Serialize`，`TransportMode` 同样补上）
- 字段联动：`http` → `custom_domains` 列表；`stcp` / `xtcp` / `socks` → `secret_key`；`proxy.transport` → 「跟随全局 / TCP / UDP」
- 保存前先跑一遍 `ClientConfig::validate()`，错误按字段定位回显

---

## 7. UI 设计

### 7.1 主窗口

- 尺寸 960×640，最小 780×520；左侧导航栏固定 180px
- 导航：**概览 / 代理 / 日志 / 设置**，底部「+ 新建配置」
- 顶部条：当前配置名（可下拉切换）、连接状态胶囊（绿=已连接 / 黄=重连中 / 灰=未连接 / 蓝=连接中）、主题切换按钮、连接/停止按钮

**概览页**：4 张 KPI 卡（状态、代理 n/n、入站速率、出站速率）+ 代理表格（名称/类型/本地→远端/状态/累计流量）+ 最近 2 分钟流量趋势（入站/出站两条线）

**代理页**：代理列表 + 新增/编辑/删除；每行显示注册状态（正常 / 注册中 / 失败 + 原因）与远端端口

**日志页**：级别过滤（trace~error）、关键字搜索、自动滚动开关、复制、导出 `.log`

**设置页**：主题（跟随系统/深色/浅色）、关闭窗口行为、开机自启、通知开关、更新检查、打开配置目录、关于（版本、协议版本）

### 7.2 主题

- 用 CSS 变量在 `:root[data-theme="dark"|"light"]` 上切换，前端所有颜色只引用变量
- 深色：背景 `#0f1220`、面板 `#1a1f36`、描边 `#2a3350`、主色 `#6c8cff`、正文 `#e0e6ed`
- 浅色：背景 `#f5f7fb`、面板 `#ffffff`、描边 `#d7dfee`、主色 `#4f6ef7`、正文 `#1c2333`；绿/琥珀/紫等语义色整体压深一档保证白底对比度
- 默认 `system`（监听 `prefers-color-scheme`），手动选择后覆盖并持久化到 `settings.json`
- 切换即时生效，不重建窗口；窗口以 `visible: false` 创建，前端按注入的 `data-theme` 完成首帧后再 `show()`，避免闪白

### 7.3 托盘

- 平台差异：macOS 菜单栏、Windows 通知区、Linux AppIndicator（与 Windows 同版式）
- 图标三态：绿=已连接、黄=重连中、灰=未连接
- 菜单项（完整版）：
  1. 状态摘要（只读：`家里 NAS · 已连接 · 3 个代理`）
  2. 连接 / 断开
  3. 显示主窗口（macOS `⌘O`）
  4. 切换配置 ▸（子菜单，列出所有 profile，当前项带勾）
  5. 开机自启（勾选项，与设置页双向同步）
  6. 打开配置目录…
  7. 退出 Linker（macOS `⌘Q`）
- 悬停提示不额外实现气泡（macOS 不支持），状态放在菜单首行

### 7.4 配置编辑（分段表单双入口）

- **新建**：三步线性 —— 服务器与认证 → 代理 → 校验
- **编辑已有**：左侧 section（服务器 / 代理 / 传输高级）自由跳转，代理用「左侧列表 + 右侧表单」就地编辑
- 字段联动见 §6.4；类型选择用分段控件，高级项默认折叠
- **校验步骤**做三件事：
  1. `ClientConfig::validate()`（等价 CLI `--dry-run`）
  2. 本地后端端口探测（TCP connect，超时 500ms，失败只警告不阻塞保存）
  3. 「测试连接」：起临时 `ClientSession` 完成握手 + 代理注册，记录返回的 `remote_port` 后立即 `stop()`；与正在运行的会话互不影响（独立 controller）

---

## 8. 平台生命周期

| 行为 | macOS | Windows | Linux |
|---|---|---|---|
| 关闭窗口 | 隐藏窗口，Dock + 菜单栏图标保留 | 收进托盘，首次弹一次「已最小化到托盘」 | 同 Windows |
| 真正退出 | 托盘「退出」或 `⌘Q` | 托盘「退出」 | 托盘「退出」 |
| 单实例 | `tauri-plugin-single-instance`，二次启动唤出已有窗口 | 同左 | 同左 |
| 开机自启 | LaunchAgent | 注册表 `Run` | `~/.config/autostart/*.desktop` |

- 设置页提供「关闭窗口即退出」开关（默认关），满足不想要托盘常驻的用户
- 通知只在状态变化时发：连接建立、断开、连续重连失败 ≥3 次；通知内容不含 token
- 自动更新：启动后静默检查一次（每天最多一次）+ 设置页手动检查；`tauri-plugin-updater` + GitHub Release 的 `latest.json`；签名私钥由维护者本地保存，CI 从 secrets 读取

---

## 9. 错误处理

| 场景 | 表现 | 下一步建议 |
|---|---|---|
| 配置语法/必填项错误 | 保存前拦截，字段级红框 + 文案 | 定位到具体字段 |
| 地址不可达 / 连接超时 | 状态回 `Reconnecting`，显示倒计时 | 检查地址端口与网络 |
| token 错误（握手被拒） | 停止重试，状态回 `Idle`，标红提示 | 重新填写 token |
| 代理注册失败（远端端口被占） | 该行标红，附服务端返回原因 | 换端口或稍后自动重试（库侧已有 4 次重试） |
| UDP 握手失败自动回退 TCP | 顶部横幅提示「已回退到 TCP」 | 无需操作；设置页可关闭回退 |
| SOCKS 监听端口被占 | 日志 error + 概览横幅 | 改 `local_port` |
| 会话 panic | hook 写日志 + 通知，窗口存活，可重新连接 | 导出日志反馈 |

- 所有错误都落日志；用户可见文案与日志 detail 分离（UI 短句 + 日志完整原因）
- 重连期间禁用会破坏状态的编辑操作（配置文件只读锁），避免「改了但没生效」的困惑

---

## 10. 测试策略

- **单元测试（Rust）**
  - `SessionController`：start → 等 `Connected` → stop → 等 `Stopped`，断言 `is_running()` 变化与端口释放
  - 取消语义：在 `Connecting` 阶段 stop，验证 `stop()` 在 3 秒内返回
  - 鉴权失败：假 server 返回失败握手，断言不进入无限重连
  - 配置 round-trip：表单结构 → TOML → `ClientConfig` → 表单，字段全等
  - profile 索引：孤儿文件清理、原子写入
- **集成测试**：本地起 `linkerd-server`，GUI 后端（无窗口）跑 start → 主动断开 server → 观察 `Reconnecting` → 恢复 → `Connected` → `stop`
- **前端**：静态页面不引入 Node 自动化；维护手测清单（深/浅主题、托盘三态与菜单项、向导校验、导入导出、日志过滤、退出行为）
- **CI 门禁**：`cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`

---

## 11. 打包与分发

### 11.1 crate 与目录

```
crates/linkerd-client-gui/
├── Cargo.toml
├── build.rs                # tauri-build
├── tauri.conf.json         # identifier: com.linker.client
├── icons/                  # 应用图标 + 托盘三态图标（png / ico / icns）
├── src/
│   ├── main.rs             # 入口、插件注册、窗口与托盘装配
│   ├── commands.rs         # #[tauri::command] 列表
│   ├── state.rs            # AppState（controller / profiles / settings / logs）
│   ├── events.rs           # SessionEvent → app.emit 桥接
│   ├── logging.rs          # tracing subscriber + RingBufferLayer
│   ├── settings.rs         # settings.json 读写
│   ├── profiles.rs         # profile 索引、导入导出
│   ├── traffic.rs          # 1s 采样 → 流量事件
│   └── tray.rs             # 托盘菜单与状态图标
└── ui/
    ├── index.html
    ├── styles.css          # 主题 CSS 变量
    ├── app.js              # 无框架，原生 DOM + 事件订阅
    └── vendor/chart.min.js # 本地 vendor，避免离线失败
```

工作区 `Cargo.toml` 的 `members` 增加该 crate；`[lints] workspace = true` 与其他 crate 保持一致。

### 11.2 CI（`.github/workflows/release.yml`）

- 触发：push `v*` tag（手动 `workflow_dispatch` 亦可）
- matrix：`macos-14`（arm64）、`macos-14` + `--target x86_64-apple-darwin`、`windows-latest`、`ubuntu-22.04`
- 步骤：`cargo install tauri-cli` → `cargo tauri build` → `tauri-apps/tauri-action` 上传产物并更新 Release
- 产物：`*.dmg`（mac，两种架构）、`*.msi` + `*.exe`（win）、`*.deb` + `*.AppImage`（linux）、`latest.json`（updater 清单）
- Linux 依赖：`libwebkit2gtk-4.1-dev`、`libayatana-appindicator3-dev`、`librsvg2-dev`、`patchelf`
- CI secrets：`TAURI_SIGNING_PRIVATE_KEY`、`TAURI_SIGNING_PRIVATE_KEY_PASSWORD`

### 11.3 macOS 签名（第一版不做）

- 第一版产出未签名包，文档写明首次打开需右键「打开」
- 后续拿到 Apple Developer 证书后补：`codesign` + `notarytool` + `stapler`，只改 workflow，不动业务代码

---

## 12. 里程碑

### M1 · 壳与心跳
- 新 crate 可编译运行；主窗口（侧栏布局）+ 托盘（三态图标 + 完整菜单）
- `SessionController` 落地；启停、状态事件、日志页、浅/深主题
- 验收：从托盘连上真实 server，概览页显示 `已连接`，日志可见握手与代理注册

### M2 · 配置与多档
- profile 目录/索引、新建向导、分段表单编辑、导入导出、切换配置
- 表单 ↔ TOML round-trip 单测
- 验收：用向导新建配置连上 server；导入现有 `client.toml` 后内容不变；`linkerd-client -c <导出的文件> --dry-run` 通过

### M3 · 体验
- 流量趋势图、代理状态明细、通知、开机自启、单实例、关闭到托盘与「关闭即退出」开关
- 验收：拔网线后状态转 `Reconnecting` 并显示倒计时；恢复后自动 `Connected`；关窗后从托盘恢复

### M4 · 分发
- GitHub Actions 三平台构建、Release 上传、自动更新（签名密钥 + `latest.json`）
- 验收：三平台安装包均可安装启动；旧版本能被新 tag 的 Release 检测并升级

---

## 13. 风险与未决

| 风险 | 影响 | 缓解 |
|---|---|---|
| Linux WebKitGTK 渲染差异（圆角/阴影/字体） | 视觉不一致 | 只用基础 CSS，不依赖 `backdrop-filter` 等特性；在 ubuntu 22.04 实测 |
| Linux 托盘依赖 `libayatana-appindicator3` | 部分发行版缺包导致无托盘 | 文档列出依赖；无托盘时降级为「仅窗口」并在启动时提示 |
| macOS 未签名包 | 首次打开摩擦 | 文档写右键打开；后续补签名 |
| WebView2 运行时缺失（旧 Win10） | 无法启动 | 安装包内嵌 bootstrapper 或启动时提示下载 |
| 改 `linkerd-client` 的 relay 调用点 | 可能影响现有隧道行为 | 只替换为 `relay_with_stats`（内部逻辑与 `relay` 相同，仅多计数）；CLI 集成测试回归 |
| 自动更新签名密钥丢失 | 已发版本无法升级 | 私钥离线备份，CI 仅存 secrets |

后续可扩展（不在本设计内）：token 存入系统钥匙串、中英双语、代理流量独立图表页、CLI 与 GUI 同时运行的互斥探测。
