# Linker 项目规范

> 版本: v1.0  
> 最后更新: 2026-12-15

---

## 1. 项目概述

**Linker** 是一个用 Rust 开发的内网穿透工具，对标 frp（fast reverse proxy），支持 TCP、UDP、HTTP、HTTPS、STCP、XTCP 六种代理类型。

### 1.1 核心设计目标

| 目标 | 描述 |
|---|---|
| 高性能 | Tokio 异步运行时 + yamux 多路复用，单物理连接承载多数据通道 |
| 安全可选 | 默认明文、按需 TLS（rustls），支持 token 认证和 mTLS |
| 全功能 | 覆盖 frp 主流代理类型，含 P2P 穿透（XTCP） |
| 可观测 | 内置 Web Dashboard + Prometheus metrics + structured tracing |
| 可扩展 | Workspace 多 crate 结构，新增代理 = 加 crate + 注册 |
| 跨平台 | Linux / macOS / Windows |

### 1.2 技术选型总览

| 维度 | 选择 |
|---|---|
| 语言 | Rust 2024 edition |
| 异步运行时 | Tokio (full feature) |
| 多路复用 | yamux |
| 协议编解码 | prost (Protobuf) |
| 配置 | toml + serde + dotenvy |
| 日志 | tracing + tracing-subscriber |
| Metrics | metrics + metrics-exporter-prometheus |
| HTTP 框架 | axum (Dashboard) |
| TLS | rustls + tokio-rustls |
| CLI | clap |
| 错误处理 | thiserror + anyhow |
| NAT 穿透 | stun crate |

### 1.3 对标 frp 的差异

| 特性 | frp | Linker |
|---|---|---|
| Server Plugin 体系 | ✅ | ❌ (规划中) |
| OIDC 认证 | ✅ | ❌ (规划中) |
| WebSocket 传输 | ✅ | ❌ (规划中) |
| 多 server 集群 | ✅ | ❌ (规划中) |
| Admin API (热加载) | ❌ | ❌ (规划中) |

---

## 2. 目录与模块结构

```
linker/                              # workspace 根
├── Cargo.toml                       # workspace 配置
├── README.md
├── LICENSE
├── .gitignore
├── rustfmt.toml                     # 代码风格
├── clippy.toml                      # Clippy 配置
├── crates/
│   ├── linkerd-protocol/            # Protobuf 消息定义 + 编解码
│   ├── linkerd-config/              # TOML 配置解析 + 环境变量覆盖
│   ├── linkerd-core/                # 公共：错误类型、日志初始化、metrics、stream 抽象
│   ├── linkerd-yamux/               # yamux 封装 → Connection trait
│   ├── linkerd-server/              # frps 二进制
│   ├── linkerd-client/              # frpc 二进制
│   ├── linkerd-proxy-tcp/           # TCP 代理
│   ├── linkerd-proxy-udp/           # UDP 代理
│   ├── linkerd-proxy-http/          # HTTP/HTTPS 代理 + Host 路由
│   ├── linkerd-proxy-stcp/          # STCP 秘密 TCP
│   ├── linkerd-proxy-xtcp/          # XTCP P2P 穿透
│   └── linkerd-dashboard/           # Dashboard (axum + 嵌入式前端)
├── proto/                           # .proto 文件源
│   └── linker.proto
├── configs/                         # 示例配置
│   ├── server.toml.example
│   └── client.toml.example
└── docs/
    ├── PROJECT_SPEC.md              # 本文件
    ├── AI_GUIDELINES.md             # AI 开发规范
    ├── GIT_WORKFLOW.md              # Git 工作流
    └── superpowers/specs/           # 详细设计 spec
```

### 2.1 模块依赖关系

```
linkerd-core  ←  所有 crate 都依赖
    ↑
linkerd-protocol, linkerd-config, linkerd-yamux
    ↑              （server/client 共享基础组件）
linkerd-proxy-*   ←  依赖 protocol + core
    ↑
linkerd-server / linkerd-client
    ↑
linkerd-dashboard  ←  可选 feature 集成到 server
```

### 2.2 每个 crate 的边界

| Crate | 对外 API | 禁止做的事 |
|---|---|---|
| `linkerd-core` | `LinkerError`, `init_logging()`, `init_metrics()`, `BoxStream<T>` | 不能依赖 protocol/yamux/server/client |
| `linkerd-protocol` | `Message`, `encode()`, `decode()` | 不能依赖 tokio 运行时 |
| `linkerd-config` | `ServerConfig`, `ClientConfig`, `from_file()` | 不能依赖 tokio 运行时 |
| `linkerd-yamux` | `Connection`, `YamuxStream`, `open_stream()`, `accept_stream()` | 不能知道 proxy 的存在 |
| `linkerd-proxy-*` | `ProxyHandler` trait impl, `register()` | 不能直接知道 server/client 的存在，只通过 trait 交互 |
| `linkerd-server` | `main()`, 内部 `ClientSession` | 不能包含客户端逻辑 |
| `linkerd-client` | `main()`, 内部 `ConnectionManager` | 不能包含服务端逻辑 |

---

## 3. 核心接口

### 3.1 ProxyHandler Trait

所有代理类型的统一接口，定义在 `linkerd-core` 或独立的 `linkerd-proxy-traits` crate 中：

```rust
pub trait ProxyHandler: Send + 'static {
    /// 代理类型标识: "tcp", "udp", "http", "stcp", "xtcp"
    fn proxy_type(&self) -> &str;

    /// Server 端: 有新外部连接时调用
    fn handle_server_conn(&self, external_conn: TcpStream) -> Result<()>;

    /// Client 端: 收到 server 转发的 stream 时调用
    fn handle_client_request(&self, server_stream: YamuxStream) -> Result<()>;

    /// 代理配置，用于 Dashboard 展示
    fn config(&self) -> &ProxyConfig;
}
```

### 3.2 Connection Trait (linkerd-yamux)

```rust
#[async_trait]
pub trait Connection: Send + Sync {
    async fn open_stream(&self) -> Result<BoxStream>;
    async fn accept_stream(&self) -> Result<BoxStream>;
    fn is_alive(&self) -> bool;
    async fn close(&self) -> Result<()>;
}
```

### 3.3 统一错误类型

```rust
#[derive(Debug, thiserror::Error)]
pub enum LinkerError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Yamux error: {0}")]
    Yamux(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Auth error: {0}")]
    Auth(String),

    #[error("Config error: {0}")]
    Config(String),

    #[error("Proxy error: {0}")]
    Proxy(String),

    #[error("{0}")]
    Other(String),
}

pub type LinkerResult<T> = Result<T, LinkerError>;
```

---

## 4. 代码风格与约定

### 4.1 rustfmt 配置

```toml
# rustfmt.toml
edition = "2024"
max_width = 100
tab_spaces = 4
indent_style = "space"
wrap_comments = true
comment_width = 80
newline_style = "Auto"
use_small_heuristics = "Max"
```

### 4.2 命名规范

| 类型 | 规范 | 示例 |
|---|---|---|
| Crate 名 | snake_case，`linkerd-` 前缀 | `linkerd-proxy-tcp` |
| Struct | PascalCase | `ProxyHandler`, `ClientSession` |
| Enum | PascalCase | `LinkerError`, `Message` |
| Trait | PascalCase | `Connection`, `ProxyHandler` |
| Function | snake_case | `handle_server_conn()` |
| 常量 | SCREAMING_SNAKE_CASE | `MAX_RECONNECT_DELAY` |
| 私有字段/方法 | snake_case，可加 `_` 前缀表示未使用 | `_unused_var` |

### 4.3 错误处理约定

- **库代码（pub fn）：** 返回具体 `LinkerResult<T>`
- **main 函数：** 用 `anyhow::Result<()>`，打印错误到 stderr 并以非零退出
- **task spawn：** 在 spawn 入口处 `if let Err(e) = result { tracing::error!(error = %e, "task failed"); }`
- **禁止 unwrap / expect** 在库代码中使用（除了测试和初始化阶段）

### 4.4 日志埋点约定

```rust
// 组件入口用 info!
tracing::info!(addr = %listen_addr, "server listening");

// 关键状态变更用 debug!
tracing::debug!(proxy = %proxy_name, "proxy registered");

// 异常但可恢复的情况用 warn!
tracing::warn!(error = %e, proxy = %name, "reconnect failed, retrying");

// 不可恢复的错误用 error!
tracing::error!(error = %e, "listener crashed");

// 高频数据路径用 trace!
tracing::trace!(bytes = len, "relay buffered");
```

### 4.5 异步代码约定

- 所有网络 IO 用 `tokio` 异步类型（`TcpStream`, `UdpSocket`, `Mutex`）
- **绝不要**在 async fn 内调用阻塞操作（`std::fs::read`, `std::thread::sleep`），用 `tokio::fs` 和 `tokio::time`
- 长生命周期任务用 `tokio::select!` 同时监听 shutdown signal
- 共享状态用 `Arc<Mutex<T>>` 或 `Arc<RwLock<T>>`，避免在持有锁时做 `.await`
- Stream 处理优先用 `tokio::select!` 手动管理，复杂场景用 `futures::StreamExt`

### 4.6 Cargo Feature 约定

```toml
[features]
default = []
# 可选项：
dashboard = ["linkerd-dashboard"]   # 是否内嵌 Dashboard
tls = ["dep:rustls"]                # 是否启用 TLS
metrics = ["dep:metrics-exporter-prometheus"]  # 是否启用 Prometheus exporter
full = ["dashboard", "tls", "metrics"]
```

---

## 5. 配置规范

### 5.1 环境变量覆盖语法

配置文件中 `${VAR_NAME}` 会被替换为对应环境变量值，`.env` 文件自动加载。

### 5.2 配置验证

- TOML 反序列化后必须做 **业务层验证**（端口范围、必填字段、合法域名格式等）
- 验证失败返回明确错误信息，指明哪个字段有问题

### 5.3 Secret 处理

- Token、密码等敏感字段支持环境变量，但**禁止**在日志中打印原值
- Dashboard 密码建议只通过环境变量传入

---

## 6. 协议规范

### 6.1 Protobuf 文件

- 源 `.proto` 文件在 `proto/` 目录
- 用 `prost-build` 在 `build.rs` 中编译
- 生成的 Rust 代码在编译时产出，**不提交**到 git

### 6.2 消息版本兼容性

- 新增字段：用新 field number，旧 client 忽略未知字段（proto3 默认行为）
- 修改字段：禁止修改已存在字段的类型和编号
- 废弃字段：用 `reserved` 声明

### 6.3 yamux 参数

| 参数 | 值 |
|---|---|
| 最大流数 | 256（默认） |
| 初始窗口大小 | 256KB |
| 超时 | 10s |

---

## 7. 测试规范

### 7.1 测试分层

```
tests/
├── unit/           # cargo test --lib
├── integration/    # cargo test --test integration
└── e2e/            # 独立脚本或 #[ignore] 标记
```

### 7.2 单元测试要求

- 在要测试的文件底部写 `#[cfg(test)] mod tests`
- 每个 proxy crate 至少覆盖 handler 逻辑的 happy path + error path
- yamux 和 protobuf 边界必须 assert 反序列化成功

### 7.3 集成测试要求

- 起真实的 server + client（绑定本地端口 127.0.0.1:0）
- 端到端验证：建立连接 → 注册代理 → 发起请求 → 收到响应
- 用 `#[tokio::test]` 运行

### 7.4 测试命名

```rust
#[test]
fn test_{module}_{scenario}_{expected}() {
    // test_tcp_proxy_connection_forwarded_successfully
}

#[tokio::test]
async fn async_test_{module}_{scenario}_{expected}() {}
```

### 7.5 不要测试的东西

- tokio 运行时本身
- yamux 库的正确性（那是 yamux crate 的责任）
- 第三方 crate 的内部行为

---

## 8. 性能与资源

### 8.1 目标指标

| 指标 | 目标 |
|---|---|
| 单连接转发吞吐量 | ≥ 500 MB/s（本地回环） |
| 连接建立延迟 | ≤ 10ms（已有 yamux stream 复用） |
| 内存占用 | ≤ 5MB（空闲 server，10 个 client 连接） |
| 二进制大小（release） | ≤ 15MB 每 crate |

### 8.2 资源清理

- 所有 `tokio::spawn` 的 task 必须有明确的退出条件
- UDP 会话必须有超时清理机制（默认 60s）
- Metrics label 组合数必须有限制（防止 cardinality explosion）

---

## 9. 安全检查清单

- [ ] Token 默认开启，空 token 拒绝连接
- [ ] Dashboard HTTP Basic Auth 默认开启
- [ ] 日志中绝不打印密码 / token / secret_key 原值
- [ ] TLS 模式下拒绝明文降级（如果配置了 tls_only）
- [ ] 输入验证：域名、端口、IP 地址格式校验
- [ ] yamux 最大流数限制防止资源耗尽
- [ ] Protobuf 反序列化限制消息大小（防止 OOM）

---

## 10. CI/CD 规范

（待 CI pipeline 搭建后补充）

- PR 必须通过 `cargo fmt --check`、`cargo clippy --all-targets`、`cargo test`
- Release tag 触发 cross-compile 构建（Linux x86_64 / aarch64, macOS universal, Windows x86_64）
