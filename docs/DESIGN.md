# Linker 设计文档

> 版本: v1.1  
> 最后更新: 2026-12-20  
> 状态: **核心架构已实现，可运行生产**

---

## 1. 设计目标

| 目标 | 说明 |
|---|---|
| 高性能 | Tokio 异步运行时 + yamux 多路复用，单物理连接承载多数据通道 |
| 安全可选 | 默认明文、按需 TLS / mTLS（rustls），Token 认证 |
| 全功能 | TCP / UDP / HTTP / HTTPS / STCP / XTCP / SOCKS5 七种代理类型 |
| 可观测 | Prometheus metrics + 结构化 tracing 日志 + Web Dashboard |
| 可扩展 | Workspace 多 crate 结构，新增代理 = 加 crate + 注册 |
| 跨平台 | Linux / macOS / Windows |

---

## 2. 整体架构

### 2.1 网络拓扑（两种方向）

**方向一：内网穿透（传统 frp 模式，Server 开 stream → Client 连本地）**

```
 [内网服务 A]  [内网服务 B]         [公网用户]
      │              │                 │
      ▼              ▼                 ▼
 ┌─────────────────────────┐     ┌───────────┐
 │     linker-client       │     │  公网访问   │
 │  (运行在内网机器上)       │     └─────┬─────┘
 └───────────┬─────────────┘           │
             │  yamux (TCP, 可选 TLS)    │
             ▼                         ▼
      ┌──────────────────────────────────┐
      │        linker-server            │
      │   (运行在公网 VPS 上)            │
      │                                  │
      │  ┌──────┐ ┌──────┐ ┌──────────┐  │
      │  │TCP   │ │HTTP  │ │ STCP/    │  │
      │  │Proxy │ │Proxy │ │ XTCP     │  │
      │  └──┬───┘ └──┬───┘ └────┬─────┘  │
      │     └────────┼──────────┘        │
      │              ▼                   │
      │       连接转发 / NAT 穿透         │
      └──────────────────────────────────┘
```

**方向二：出站代理（SOCKS5，Client 开 stream → Server 连公网）**

```
 [本地应用 curl/浏览器]
          │
          ▼ SOCKS5 CONNECT
 ┌─────────────────────────┐
 │     linker-client       │
 │  SOCKS5 listener (1080) │
 └───────────┬─────────────┘
             │  yamux outbound stream
             ▼
      ┌──────────────────────────────────┐
      │        linker-server            │
      │              │                  │
      │              ▼ TCP connect       │
      │        [公网目标 google.com]      │
      │                                  │
      └──────────────────────────────────┘
```

### 2.2 核心设计决策

选用 **yamux 多路复用 + Protobuf 信令**：

- **控制通道** = Client 打开的第一条 yamux stream，上面跑 Protobuf 编码的信令协议
- **数据通道** = Server 按需开新 yamux stream 给 Client 转发
- 一条物理 TCP 连接承载所有控制 + 数据通道，节省 NAT 表项

**被否决的方案：**
- QUIC 底层：强制 TLS 违反默认明文需求；企业网络兼容性差
- 连接池 + 独立数据连接：连接数多、NAT/防火墙不友好

### 2.3 传输安全

| 层级 | 策略 |
|---|---|
| 默认 | 明文 TCP（与 frp 行为对齐） |
| 可选升级 | TLS（rustls），控制通道和数据通道统一走 TLS |
| 认证方式 | Token（HandshakeRequest 携带）+ 可选 mTLS 证书验证 |

### 2.4 数据转发模型

所有代理复用同一个双向转发函数（定义在 `linkerd-proxy-tcp::relay`）：

```rust
pub async fn relay<A, B>(mut a: A, mut b: B) -> LinkerResult<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (ab, ba) = tokio::try_join!(
        tokio::io::copy(&mut a, &mut b),
        tokio::io::copy(&mut b, &mut a),
    )?;
    Ok((ab, ba))
}
```

不同代理只是 a 和 b 的来源不同：

| 代理类型 | a | b |
|---|---|---|
| TCP 代理 | 外部连接 `TcpStream` | yamux stream |
| STCP 代理 | visitor yamux stream | owner yamux stream |
| UDP 代理 | yamux stream (带 4 字节长度头) | UdpSocket |
| HTTP 代理 | 外部 HTTP 请求连接 | yamux stream (由 HTTP ingress 打开) |
| **SOCKS5 代理** | yamux stream (Client 主动开 outbound) | Server TCP connect 公网目标 |

---

## 3. 协议设计

### 3.1 连接生命周期

```
Client                                   Server
  │                                        │
  │──── 1. TCP 握手 / TLS 握手 ───────────▶│
  │                                        │
  │──── 2. open stream ───────────────────▶│  建立 yamux 连接后
  │                                        │  client 立即打开第一条 stream
  │──── 3. HandshakeRequest ──────────────▶│  版本、token、client_id
  │                                        │
  │◀─── 4. HandshakeResponse ──────────────│  session_id、服务器能力列表
  │                                        │
  │──── 5. NewProxyRequest ───────────────▶│  注册代理 (name, type, config)
  │                                        │
  │◀─── 6. NewProxyResponse ───────────────│  分配端口/路由信息
  │                                        │
  │     （重复 5-6 注册更多代理）              │
  │                                        │
  │     7. 稳态运行：                         │
  │       - 双向 Heartbeat 保活              │
  │       - Server 按需开 yamux stream        │
  │         + 发请求消息给 Client             │
  │       - Client 开本地连接，relay          │
  │                                        │
  │──── Heartbeat ─────────────────────────▶│  每 30s
  │◀─── HeartbeatAck ──────────────────────│
  │                                        │
  │──── CloseProxyRequest ─────────────────▶│  动态注销代理（预留）
  │                                        │
```

### 3.2 Protobuf 消息

完整定义在 [proto/linker.proto](../proto/linker.proto)。核心消息：

```protobuf
message Message {
  uint32 session_id = 1;
  oneof payload {
    HandshakeRequest   handshake_req   = 10;
    HandshakeResponse  handshake_resp  = 11;
    NewProxyRequest    new_proxy_req   = 20;
    NewProxyResponse   new_proxy_resp  = 21;
    CloseProxyRequest  close_proxy_req = 22;
    CloseProxyResponse close_proxy_resp= 23;
    Heartbeat          heartbeat       = 30;
    HeartbeatAck       heartbeat_ack   = 31;

    // 代理请求 (Server → Client 方向)
    TcpProxyRequest    tcp_req         = 100;
    UdpProxyRequest    udp_req         = 101;
    StcpProxyRequest   stcp_req        = 102;
    XtcpBindRequest    xtcp_bind_req   = 103;

    // SOCKS (Client → Server 方向，与上面反向)
    SocksRequest       socks_req       = 200;
    SocksResponse      socks_resp      = 201;
  }
}
```

### 3.3 yamux 参数

| 参数 | 值 | 说明 |
|---|---|---|
| 最大流数 | 256 | `Config::set_max_num_streams(256)` |
| 模式 | Client / Server | 每个 yamux Connection 明确指定角色 |
| IO Driver | 后台 tokio task | yamux 0.13 Connection 不是 Future，必须持续 poll |

### 3.4 yamux IO Driver（关键实现）

yamux 0.13 的 `Connection<T>` 不是 Future，上层必须自己持续 poll。`linkerd-yamux` 的处理方式：

```
┌───────────────────────────────────┐
│  spawn_driver (后台 tokio task)    │
│                                    │
│  tokio::select! {                 │
│    open_rx.recv()  → poll_new_outbound  │  上层请求开新 stream
│    poll_next_inbound() → inbound_tx.send │  把新 stream 推给上层
│  }                                 │
└───────────────────────────────────┘
```

上层通过 `open_tx`（`mpsc::Sender<oneshot::Sender<Result<Stream>>>`）发开 stream 请求，
收到一个 `oneshot::Sender`，driver 拿到 yamux stream 后回填结果。

### 3.5 yamux SYN 帧挂起坑（重要）

**踩过的坑：** yamux SYN 帧本身不触发 TCP 可读事件。如果 Server 开了 outbound stream 后不立即写数据，Client 侧的 `poll_next_inbound` 永远不会被唤醒 —— TCP 没有新数据，epoll/kqueue 不会返回，yamux 状态机前进不了。

**必须遵守：** 打开 yamux outbound stream 后，**立即写入任意数据**（哪怕一个占位字节），推动对方 TCP 产生可读事件。

```rust
// ✅ 正确：open stream 后立即写
let mut stream = open_stream().await?;
let _ = stream.write_all(b"STCP_INIT").await;  // 关键！
```

---

## 4. Workspace 模块划分

### 4.1 目录结构

```
linker/
├── Cargo.toml                  # workspace 根配置（13 个 crate）
├── rust-toolchain.toml         # 锁定 Rust 1.100.1
├── proto/
│   └── linker.proto           # Protobuf 消息源文件
├── configs/
│   ├── server.toml.example
│   └── client.toml.example
└── crates/
    ├── linkerd-core/           # 公共基础设施
    ├── linkerd-protocol/       # Protobuf 编解码（prost-build）
    ├── linkerd-config/         # TOML 配置解析 + 环境变量插值
    ├── linkerd-yamux/          # yamux 封装 + IO driver
    ├── linkerd-server/         # frps 二进制
    ├── linkerd-client/         # frpc 二进制
    ├── linkerd-proxy-tcp/      # TCP 代理 + relay 函数
    ├── linkerd-proxy-udp/      # UDP 代理
    ├── linkerd-proxy-http/     # HTTP/HTTPS vhost 代理
    ├── linkerd-proxy-stcp/     # STCP 秘密 TCP
    ├── linkerd-proxy-xtcp/     # XTCP P2P 穿透（当前走中继）
    ├── linkerd-proxy-socks/    # SOCKS5 出站代理
    └── linkerd-dashboard/      # axum Web Dashboard
```

### 4.2 模块依赖方向

```
linkerd-core  ←── 所有 crate 都依赖（零运行时开销的基础 trait + 错误 + TLS）
    ↑
linkerd-protocol   linkerd-config   linkerd-yamux
    ↑                  ↑                 ↑
    └────── linkerd-proxy-* ────────────┘   五种代理独立 crate
                    ↑
            linkerd-server  /  linkerd-client
                    ↑
               linkerd-dashboard    （可选 feature 集成到 server）
```

**禁止反向依赖**：proxy crate 不知道 server/client 的存在，server/client 通过通用 trait 交互。

### 4.3 每个 crate 的边界

| Crate | 对外 API | 禁止 |
|---|---|---|
| `linkerd-core` | `LinkerError`, `init_logging()`, `init_metrics()`, `tls::build_acceptor/connector`, `DashboardState` | 依赖 protocol / yamux / server / client |
| `linkerd-protocol` | `Message`, `Payload`, `FramedStream`, 所有 protobuf 消息 struct | 依赖 tokio 运行时 |
| `linkerd-config` | `ServerConfig`, `ClientConfig`, `ProxyItem`, `load_server/load_client()` | 依赖 tokio 运行时 |
| `linkerd-yamux` | `YamuxServerConnection`, `YamuxClientConnection`, `YamuxStream` | 知道 proxy 的存在 |
| `linkerd-proxy-tcp` | `relay()`, TCP 代理 listener 逻辑 | 直接依赖 server/client |
| `linkerd-proxy-http` | `HttpRouteTableV2`, `start_http_ingress()`, `RouteEntry` | 直接依赖 server/client |
| `linkerd-server` | `Server::run()`, `handle_session()`, `handle_register_proxy()` | 包含客户端逻辑 |
| `linkerd-client` | `ClientSession::new()`, `ClientSession::run()` | 包含服务端逻辑 |

---

## 5. Server 运行时

### 5.1 组件总览

```
┌──────────────────────────────────────────────────┐
│                   Server                          │
│                                                    │
│  TcpListener (accept loop)                         │
│    │                                               │
│    └── per-connection tokio::spawn                 │
│         └── TLS 握手 (如果启用)                     │
│              └── YamuxServerConnection::new(stream) │
│                   └── spawn_driver (后台 IO driver) │
│                        │                           │
│                        ▼                           │
│                   handle_session()                  │
│                   ┌────────────┐                   │
│                   │ 握手 + 鉴权 │                   │
│                   │ 主循环：     │                   │
│                   │  Heartbeat → ack               │
│                   │  NewProxy → 注册并返回           │
│                   │  StcpReq → secret 匹配 + relay  │
│                   │  XtcpBind → 简化版走中继         │
│                   │ CloseProxy → ack 并清理          │
│                   │ **accept_stream() → SOCKS 等    │
│                   │   Client 主动开的 outbound**     │
│                   └────────────┘                   │
│                                                    │
│  全局 Registry:                                     │
│    - http_routes:     domain → (session_id, proxy_name, open_tx) │
│    - stcp_registry:   "name:secret_key" → owner entry │
│    - udp_registry:    "session:proxy_name" → entry │
│                                                    │
│  Proxy Listener Tasks (每个 TCP/UDP 代理独立)       │
│    - bind TcpListener / UdpSocket                   │
│    - accept 循环 → 每个新连接 tokio::spawn          │
│    - open yamux outbound → 发代理请求消息 → relay   │
│                                                    │
│  Dashboard Task (可选)                              │
│    - axum serve 在独立 Tokio runtime task            │
│    - HTTP Basic Auth 如果配置了 user/password        │
│                                                    │
│  Metrics Exporter Task (可选)                       │
│    - metrics-exporter-prometheus                    │
└──────────────────────────────────────────────────┘
```

### 5.2 关键数据结构

```rust
/// server 开 yamux stream 的请求通道
/// 上层（proxy listener loop / STCP handler）发 oneshot::Sender
/// driver 拿到 stream 后回填
type OpenSender = mpsc::Sender<
    tokio::sync::oneshot::Sender<Result<YamuxStream, yamux::ConnectionError>>,
>;

/// STCP/XTCP owner 注册条目
pub struct StcpOwnerEntry {
    pub owner_session_id: u32,
    pub open_tx: OpenSender,   // 往 owner yamux 开 stream 的通道
}

/// 全局 STCP registry
pub type StcpRegistry = Arc<RwLock<HashMap<String, StcpOwnerEntry>>>;
// key = "proxy_name:secret_key"
```

### 5.3 代理注册分发

`handle_register_proxy()` 是统一入口，按 `proxy_type` 分发：

| proxy_type | 行为 |
|---|---|
| `"tcp"` | `setup_proxy()` → `TcpListener::bind` + 独立 tokio task |
| `"udp"` | `setup_udp_proxy()` → `UdpSocket::bind` + 会话 map |
| `"http"` | `register_http_proxy()` → `HttpRouteTableV2.add(domain)` + 确保 ingress 已启动 |
| `"stcp"` / `"xtcp"` | 只注册到 `stcp_registry`，**不 bind 端口** |
| `"socks"` | **不走 Server 注册**！Client 端启动 SOCKS5 listener，Server 通过 `accept_stream()` 被动接收 Client 主动开的 outbound yamux streams |

### 5.5 两种 Stream 方向

Linker 有两种 yamux stream 方向：

| 方向 | 谁开 stream | 典型场景 | Server/Client 处理 |
|---|---|---|---|
| **Server outbound** | Server 通过 `open_tx` 请求 | TCP/HTTP/STCP：外部请求进来，Server 给 Client 开 stream | Server 调用 `poll_new_outbound`；Client 侧 `accept_stream()` 拿到 inbound |
| **Client outbound** | Client 通过 `yamux.open_stream()` | **SOCKS5**：本地应用请求，Client 主动开 stream 给 Server | Client 侧 `open_stream()`；Server 侧 `accept_stream()` 拿到 inbound（SOCKS 请求） |

**关键实现点**：Server 的主循环用 `tokio::select!` 同时监听 control stream 的 `recv()` 和 `accept_stream()`，后者会在 Client 主动开 stream 时被唤醒。

### 5.4 HTTP Ingress（共享 8080 端口）

所有 HTTP 代理共享一个 ingress listener：

```
外部 HTTP 请求 → 0.0.0.0:8080
  → 解析 Host header
  → HttpRouteTableV2.lookup(domain)
  → 找到 (session_id, proxy_name, open_tx)
  → open yamux stream 给对应 client
  → relay 外部请求 ↔ yamux stream
```

用 `std::sync::OnceLock` 确保 ingress 只启动一次。

---

## 6. Client 运行时

### 6.1 组件总览

```
┌──────────────────────────────────┐
│         ClientSession             │
│                                    │
│  connect server (TCP 或 TLS)       │
│    │                               │
│    ▼                               │
│  YamuxClientConnection            │
│    └── spawn_driver (后台 IO)      │
│                                    │
│  消息主循环：                        │
│    从 control stream 收 Message     │
│    - Heartbeat → HeartbeatAck      │
│    - TcpReq → 开本地连接 + relay   │
│    - StcpReq → 开本地连接 + relay  │
│    - UdpReq → 开本地 UdpSocket + relay │
│    - 其他 → 忽略                    │
│                                    │
│  连接断开 → 指数退避重连            │
│    → 重新握手 + 重新注册所有代理     │
└──────────────────────────────────┘
```

### 6.2 代理请求处理

以 TCP 代理为例，收到 Server 的 `TcpProxyRequest` 后：

```rust
// client 侧伪代码
msg = framed.recv::<Message>().await?;
match msg.payload {
    Payload::TcpReq(req) => {
        // req.target_proxy_name = "ssh"
        // 在 config.proxies 里查到: local_ip=127.0.0.1, local_port=22

        let local = TcpStream::connect("127.0.0.1:22").await?;

        // server 已开好的 yamux stream（通过 accept_stream 拿到的 inbound）
        let yamux_stream = yamux.accept_stream().await?;

        relay(local, yamux_stream).await;
    }
    ...
}
```

### 6.3 重连策略

- 指数退避：1s → 2s → 4s → ... → 最大 5min
- 重连成功后：**重新** Handshake + 重新注册所有 proxies
- 断线检测：yamux control stream 读到 EOF / 收到 IO 错误

---

## 7. 并发模型

### 7.1 tokio task 层级

```
┌── main() ──────────────────────────────┐
│  Server::run()                          │
│  ├── listener.accept() loop             │
│  │   └── tokio::spawn(handle_session)   │  per client
│  │       └── yamux spawn_driver (内部)  │  per yamux connection
│  │       └── proxy listener tasks       │  per proxy (spawned inside handle_session)
│  │           └── per-external-connection spawn
│  │               └── relay() (tokio::try_join)
│  ├── tokio::spawn(dashboard)            │
│  └── tokio::spawn(metrics)              │
└─────────────────────────────────────────┘
```

### 7.2 共享状态保护

| 数据 | 保护方式 |
|---|---|
| `http_routes` (HttpRouteTableV2) | `Arc<RwLock<HashMap<...>>>` |
| `stcp_registry` | `Arc<RwLock<HashMap<...>>>` |
| `udp_registry` | `Arc<RwLock<HashMap<...>>>` |
| `session_counter` | `AtomicU32` |
| `dashboard state` | `Arc<DashboardState>` + 内部原子变量 |

**避免持有锁时做 `.await`**：所有 `RwLock::read/write().await` 都只在临界区内做简单 HashMap 操作，不在锁内 await 网络 IO。

---

## 8. 错误处理

### 8.1 统一错误类型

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

    #[error("TLS error: {0}")]
    Tls(String),

    #[error("Proxy error: {0}")]
    Proxy(String),

    #[error("{0}")]
    Other(String),
}

pub type LinkerResult<T> = Result<T, LinkerError>;
```

### 8.2 分层

| 层级 | 错误类型 |
|---|---|
| lib crate 内部 | `LinkerResult<T>` |
| main() 边界 | `anyhow::Result<()>` |
| tokio::spawn 入口 | `if let Err(e) = result { tracing::error!(...); }` |

### 8.3 约定

- **禁止 unwrap / expect** 在库代码中使用（除了测试和初始化阶段）
- yamux 和 protobuf 边界允许 assert 验证
- 日志 **绝不打印** token / password / secret_key 原值

---

## 9. 可观测性

### 9.1 日志

- 框架：`tracing` + `tracing-subscriber`
- 输出：默认人类可读；`RUST_LOG_FORMAT=json` 输出 JSON
- 级别约定：
  - `info!` — 组件入口、关键状态变更
  - `debug!` — 代理注册详情
  - `warn!` — 可恢复异常（重连中、端口冲突）
  - `error!` — 不可恢复错误（listener 崩溃、yamux 连接断开）
  - `trace!` — 高频数据路径（字节级转发）

### 9.2 Metrics

框架：`metrics` + `metrics-exporter-prometheus`。自动打点点：

| Metric | 类型 | 标签 |
|---|---|---|
| `linkerd_server_clients_connected` | Gauge | — |
| `linkerd_proxy_bytes_total` | Counter | direction(in/out), proxy_type, proxy_name |
| `linkerd_proxy_connections_active` | Gauge | proxy_name |
| `linkerd_handshake_errors_total` | Counter | error_type |

### 9.3 Dashboard

- 技术：`axum` 框架
- 集成：`linkerd-server` 编译时可选 feature `dashboard`
- 认证：配置了 `user` + `password` 则启用 HTTP Basic Auth
- 端点：
  - `GET /api/status` — 总状态（clients 数、proxies 数、总流量）
  - `GET /api/clients` — 客户端列表
  - `GET /api/proxies` — 代理列表 + 实时状态

---

## 10. 关键依赖

| Crate | 版本 | 用途 |
|---|---|---|
| `tokio` | 1.x | 异步运行时 (full feature) |
| `yamux` | 0.13 | 多路复用 |
| `prost` / `prost-build` | 0.13 | Protobuf 编解码 |
| `toml` | 0.8 | 配置解析 |
| `serde` | 1.x | 序列化框架 |
| `dotenvy` | 0.15 | .env 文件自动加载 |
| `tracing` / `tracing-subscriber` | 0.1 / 0.3 | 日志框架 |
| `metrics` / `metrics-exporter-prometheus` | 0.24 / 0.16 | Metrics |
| `axum` | 0.8 | Dashboard HTTP 服务 |
| `rustls` / `tokio-rustls` | 0.23 / 0.26 | TLS |
| `clap` | 4.x | CLI 参数解析 |
| `thiserror` / `anyhow` | 1.x | 错误处理 |
| `stun` | 0.17 | XTCP NAT 类型检测（已预留） |

---

## 11. 未来扩展

| 方向 | 说明 |
|---|---|
| XTCP P2P 打洞 | 当前 XTCP 走中继模式，后续加 STUN NAT 检测 + UDP 打洞逻辑 |
| 优雅关闭增强 | 当前 30s sleep 等 in-flight 连接自然结束，后续加精确追踪 |
| Dashboard 前端 | 当前后端已有，后续加嵌入式静态前端（Chart.js 流量图表） |
| Admin API | 动态增删代理、热加载配置 |
| Server Plugin | 对标 frp server plugin 体系 |
| OIDC / HTTP 插件鉴权 | 更丰富的认证方式 |
| WebSocket 传输 | WSS 天然带 TLS，兼容更多网络环境 |
| 多 server 集群 | 统一配置中心 + 转发路由 |
