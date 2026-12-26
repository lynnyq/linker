# Linker 桌面客户端 · 实现计划

> 日期: 2026-12-26
> 依据: [设计文档](../specs/2026-12-26-linker-client-gui-design.md)
> 说明: 任务按里程碑拆解，每个任务都给出「改哪些文件 + 验收方式」。同一里程碑内的任务基本按顺序执行，跨里程碑可在 M1 跑通后并行。

---

## 0. 前置约定

- 构建工具：`cargo install tauri-cli --version "^2.0"`（一次性）；前端为静态文件，**不引入 Node**
- 工作区新增成员 `crates/linkerd-client-gui`，`[lints] workspace = true`
- 所有新增 crate 沿用 `edition 2024` / `rust-version 1.85`
- 每个任务完成后必须通过：`cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`
- 手动验收统一用「本地起 `linkerd-server` + 用 GUI 连本机」的方式，避免依赖外部服务器

---

## 1. 里程碑总览

| 里程碑 | 交付物 | 完成标志 |
|---|---|---|
| M0 | 可编译运行的空壳窗口 | `cargo run -p linkerd-client-gui` 弹出窗口 |
| M1 | 壳 + 托盘 + 启停 + 状态 + 日志 + 主题 | 从托盘连上 server，概览页显示已连接，日志可看 |
| M2 | 配置档 + 向导 + 表单编辑 + 导入导出 | 用向导建配置并连上；导入现有 `client.toml` 后 `--dry-run` 通过 |
| M3 | 流量图 + 通知 + 自启 + 单实例 + 关闭到托盘 | 断网转重连、恢复自动重连、关窗后从托盘恢复 |
| M4 | 三平台 CI + 自动更新 | 三平台安装包可安装启动；旧版本可检测升级 |

---

## 2. M0 · 骨架

### T1 环境校验

- 检查：`cargo --version`（≥1.85）、`xcode-select -p`、`cargo tauri --version`
- 缺失则安装 `tauri-cli`，并把结论写进 `docs/BUILD.md`
- **验收**：`cargo tauri --version` 输出版本号

### T2 crate 骨架 + 空窗口

- 新增 `crates/linkerd-client-gui/`：

```
Cargo.toml            # tauri = "2", tauri-build, serde, tokio, linkerd-*
build.rs              # tauri_build::build()
tauri.conf.json       # productName=Linker, identifier=com.linker.client, frontendDist=../ui
capabilities/default.json   # core:default + 插件权限（Tauri 2 必须，缺了 invoke 会被拒）
icons/                # cargo tauri icon <logo.png> 生成
src/main.rs           # 建窗口（visible:false → 前端就绪后 show）
ui/index.html + app.js + styles.css   # 临时占位页
```

- 关键配置点：
  - `build.frontendDist` 指向 `../ui`，无 devServer（`cargo tauri dev` 直接读静态文件）
  - `app.windows[0]`：`width 960 / height 640 / minWidth 780 / minHeight 520 / visible false`
  - `app.security.csp`：`default-src 'self'; style-src 'self' 'unsafe-inline'`
- 工作区 `Cargo.toml` members 增加该 crate
- **验收**：`cargo run -p linkerd-client-gui` 弹窗并显示占位页，无控制台报错

---

## 3. M1 · 壳与心跳

### T3 库侧控制层

- 新增 [control.rs](file:///Users/wuxiaoli/rust/linker/crates/linkerd-client/src/control.rs)：`SessionEvent`、`SessionHooks`、`SessionController`（API 见设计文档 §4.1）
- `lib.rs` 增加 `pub mod control;`，`ClientSession::with_hooks(config, hooks)`；`new()` 委托给它
- 事件发送点：
  - `run_with_backoff`：`Connecting` / `Reconnecting` / `Disconnected`
  - `connect_and_run`：`Connected`（拿到 session_id 后）、`ProxyRegistered` / `ProxyFailed`
  - 取消触发时：`Stopped`
- 依赖：工作区新增 `tokio-util = { version = "0.7", features = ["rt"] }`
- **验收**：`cargo test -p linkerd-client` 通过；CLI 行为不变（`--dry-run` 与真实连接输出一致）

### T4 取消语义

- `ClientSession` 保存 `hooks.cancel`；`connect_tcp` / `connect_udp` / `do_handshake` / 注册重试 `sleep` / 退避 `sleep` 全部 `select!` 到 `cancel.cancelled()`
- 按 transport 分流的子会话与 SOCKS listener 共享同一 token
- `SessionController::stop()`：`cancel()` → `join` 最多 3s → 超时 `abort()`
- **验收**：单测「Connected 后 stop，SOCKS 端口 3s 内可重新 bind」；单测「Connecting 阶段 stop 立即返回」

### T5 流量统计接入

- 注册成功后 `stats.register_proxy(name, type, 0, remote_port)`
- 全部 relay 调用点替换为 `relay_with_stats(..., stats.clone(), proxy_name, inbound_is_a)`
- **验收**：跑一次真实转发，`DashboardState.total_bytes_in/out` 增长；`cargo test -p linkerd-client` 与 server 集成测试均通过

### T6 GUI 后端装配

- `main.rs`：注册 `single-instance`（M1 即可接上，成本低）、`autostart`、`notification`；updater 留到 M4
- `state.rs`：`AppState { controller, settings, profiles, log_buffer, traffic }`，用 `tauri::State` 注入
- `commands.rs`：M1 只需 `get_bootstrap` / `connect` / `disconnect` / `get_status` / `get_logs` / `clear_logs` / `update_settings`
- `events.rs`：订阅 `SessionEvent` → `app.emit("session://event")` + 派生 `session://state`
- **验收**：前端点「连接」能拿到状态流转事件；`connect` 重复调用返回已运行错误

### T7 前端主窗口

- `ui/index.html`：侧栏（概览/代理/日志/设置）+ 顶部条（配置名、状态胶囊、主题按钮、连接/停止）
- `ui/styles.css`：`[data-theme="dark"|"light"]` 两套 CSS 变量（取值见设计文档 §7.2）
- `ui/app.js`：原生 DOM + `listen()` 订阅事件 + `invoke()` 调命令；状态渲染集中在一个 `render(state)` 函数
- 主题：默认 `system`（`matchMedia('(prefers-color-scheme: dark)')`），手动切换写入 settings
- **验收**：深浅主题切换无闪烁、无残留色；连接/断开时状态胶囊与按钮联动

### T8 日志层

- `logging.rs`：自定义 `Layer` 写 `VecDeque<LogLine>`（2000 行，带递增 `seq`）+ 落盘 `app.log`（5 MB 轮转，保留 1 份）
- 不调用 `linkerd_core::init_logging()`；`fmt::layer()` 保留终端输出便于调试
- 前端日志页：级别过滤、关键字搜索、自动滚动、复制、导出
- **验收**：连接过程中的 `handshake ok` / `proxy registered` 能在日志页看到；导出文件内容完整

### T9 托盘

- `tray.rs`：`TrayIconBuilder` + 完整菜单（状态摘要、连接/断开、显示主窗口、切换配置子菜单、开机自启勾选、打开配置目录、退出）
- 三态图标：`include_bytes!` 内嵌 PNG，用 `tauri::image::Image::from_bytes` 加载，状态变化时 `set_icon`
- 关闭窗口拦截：macOS `hide()`；Windows/Linux `hide()` + 首次提示（`notification` 或窗口内 toast）
- **验收**：三平台至少 macOS 实测——点红点窗口消失但进程在、托盘图标颜色随状态变化、菜单项均可用

### T10 M1 端到端验收

- 本地起 `linkerd-server`（TCP + 一个 tcp 代理），GUI 连本机
- 检查：状态胶囊绿、代理页显示远端端口、日志有握手与注册、停止后端口释放、再次连接成功
- **验收**：上述全过；`cargo clippy --all-targets -- -D warnings` 干净

---

## 4. M2 · 配置与多档

### T11 配置序列化

- `linkerd-config`：给 `ClientConfig` / `Common` / `ProxyItem` / `TransportMode` / `TransportSection` 补 `Serialize`
- 注意 `Option` 字段用 `skip_serializing_if = "Option::is_none"`，避免写出空键
- **验收**：round-trip 单测——手写 `client.toml` → `from_file` → `to_string` → 再 `from_file`，字段全等

### T12 profile 存储

- `profiles.rs`：`profiles.json` 索引（原子写：临时文件 + rename）、`profiles/<id>.toml`、导入（校验后复制）、导出、孤儿条目清理
- `settings.rs`：`settings.json` 读写 + 默认值回退 + 损坏时备份为 `.bak`
- **验收**：单测覆盖「索引损坏回退」「文件被删后清理孤儿」「导入非法 TOML 被拒且不落盘」

### T13 校验与测试连接

- `commands.rs` 增加 `validate_profile` / `probe_local_backends` / `test_connect`
- `test_connect` 用独立 `SessionController`：建链 → 握手 → 注册 → 收集 `remote_port` → 立即 stop，全程设 10s 超时
- **验收**：故意填错 token → 返回「鉴权失败」而不是无限重连；正确配置返回各代理远端端口

### T14 前端配置 UI

- 新建向导三步（服务器与认证 → 代理 → 校验）；编辑态左侧 section 切换 + 代理列表 + 右侧表单
- 字段联动：`http` → 自定义域名列表；`stcp/xtcp` → secret_key；`socks` → 认证密码；`proxy.transport` → 跟随全局/TCP/UDP
- 高级项折叠：`client_id` / `udp_port` / `ca_file` / `cert_file` / `key_file` / UDP FEC 与 pacing 参数
- **验收**：新建 → 保存 → 连接，全程不碰文本编辑器；导出文件可被 CLI 直接使用

### T15 M2 端到端验收

- 导入仓库里的 [client.toml.example](file:///Users/wuxiaoli/rust/linker/configs/client.toml.example) → 修改地址端口 → 保存 → 用 `linkerd-client -c <导出文件> --dry-run` 验证
- **验收**：CLI `--dry-run` 输出与 GUI 表单一致

---

## 5. M3 · 体验

### T16 流量图表

- `traffic.rs`：每秒读 `DashboardState` 汇总 + 分代理增量，`emit("traffic://sample")`；前端保留 120 点
- `ui/vendor/chart.min.js` 本地化（从 dashboard 现用的 4.4.0 拷贝）
- 概览页两条线（入站/出站）+ 代理页每行迷你速率
- **验收**：大文件传输时曲线明显起伏；断开后曲线归零且不残留旧会话数据

### T17 通知

- 触发点：连接建立、断开、连续重连失败 ≥3 次；内容不含 token
- 设置页开关，默认开
- **验收**：系统通知中心能看到三条对应通知；关掉开关后不再弹

### T18 开机自启

- `tauri-plugin-autostart` 启用/禁用；托盘勾选项与设置页双向同步
- **验收**：勾选后 `launchctl list | grep -i linker`（macOS）能看到条目

### T19 单实例

- `tauri-plugin-single-instance`：第二实例启动时唤出主窗口并置前
- **验收**：重复双击图标只有一份进程

### T20 关闭行为与窗口记忆

- 「关闭窗口即退出」开关（默认关）；窗口尺寸/位置写入 `settings.json`，下次恢复
- **验收**：开关切换后行为立即变化；改窗口大小重启后恢复

---

## 6. M4 · 分发

### T21 图标与元信息

- 全套应用图标（`cargo tauri icon`）+ 托盘三态图标；版本号与工作区一致
- **验收**：`cargo tauri build` 产出的 dmg 图标正确

### T22 自动更新

- 生成签名密钥（`cargo tauri signer generate`），公钥写入 `tauri.conf.json` 的 updater 配置
- endpoint: `https://github.com/<owner>/<repo>/releases/latest/download/latest.json`
- 启动后静默检查（每天最多一次）+ 设置页手动检查/安装
- **验收**：本地模拟——旧版本启动后提示有新版本，安装后版本号变化

### T23 三平台 CI

- `.github/workflows/release.yml`：matrix `macos-14`（arm64 + x86_64 target）、`windows-latest`、`ubuntu-22.04`
- `tauri-action` 上传产物 + `latest.json`；secrets：`TAURI_SIGNING_PRIVATE_KEY` / `..._PASSWORD`
- Linux 依赖：`libwebkit2gtk-4.1-dev`、`libayatana-appindicator3-dev`、`librsvg2-dev`、`patchelf`
- **验收**：打 `v0.1.0` tag 后 Release 含 6 个产物 + `latest.json`

### T24 文档

- `docs/USAGE.md` 增加「桌面客户端」章节（安装、首次配置、托盘、主题、开机自启）
- `docs/BUILD.md` 增加 Tauri 构建说明与 Linux 依赖
- 未签名 macOS 包「右键打开」的说明
- **验收**：按文档从零跑通一次构建与安装

---

## 7. 风险与回退点

| 风险 | 触发时怎么做 |
|---|---|
| 库侧改造影响现有隧道 | T3–T5 只做「加钩子 + 换 relay 统计」，行为不变；每步跑既有集成测试，失败立即回退该步 |
| Tauri 2 权限/能力配置踩坑（capabilities） | 先跑通 T2 的最小 invoke 示例再接插件，逐个插件加权限 |
| Linux 托盘不可用 | 降级为「仅窗口」并在启动时提示，不阻塞 M1 验收 |
| 时间/范围失控 | M1 结束即是一个可日常使用的版本，M2–M4 按需取用 |
