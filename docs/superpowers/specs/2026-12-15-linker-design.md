# Linker — Rust 内网穿透工具设计文档

> 日期: 2026-12-15
> 状态: 设计已确认，待实现

---

## 1. 概述

Linker 是一个用 Rust 开发的内网穿透工具，对标 frp，提供全功能的 TCP/UDP/HTTP/HTTPS/STCP/XTCP 代理能力。设计目标：

- **性能：** 基于 Tokio 异步运行时，单连接多路复用，低开销数据转发
- **安全：** 默认明文、按需 TLS（与 frp 行为对齐），支持 token 认证和 mTLS
- **可观测：** 内置完整 Web Dashboard 和 Prometheus metrics
- **可扩展：** 模块化 crate 结构，新增代理类型只需添加独立 crate
- **跨平台：** 支持 Linux / macOS / Windows

### 竞品对标

| 特性 | frp | Linker |
|---|---|---|
| 语言 | Go | Rust |
| TCP/UDP 代理 | ✅ | ✅ |
| HTTP/HTTPS 代理 | ✅ | ✅ |
| STCP 秘密 TCP | ✅ | ✅ |
| XTCP P2P 穿透 | ✅ | ✅ |
| Dashboard | ✅ | ✅ |
| Prometheus metrics | ✅ | ✅ |
| TLS 传输 | 可选 | 可选（默认明文） |
| WebSocket 传输 | ✅ | ✅ |
| Server Plugin | ✅ | ❌（未来版本） |
| OIDC 认证 | ✅ | ❌（未来版本） |

---

## 2. 整体架构

### 2.1 网络拓扑

```
 [内网服务 A]  [内网服务 B]        [公网用户]
      │              │                │
      ▼              ▼                ▼
 ┌─────────────────────────┐    ┌───────────┐
 │     linker-client       │    │  公网访问   │
 │  (frpc 替代品)          │    └─────┬─────┘
 └───────────┬─────────────┘          │
             │ yamux (TCP, 可选 TLS)   │
             ▼                        ▼
      ┌──────────────────────────────────┐
      │        linker-server            │
      │   (frps 替代品)                  │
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

### 2.2 架构方案选择

选用 **yamux 多路复用 + Protobuf 信令** 方案：

- **控制通道：** 基于 TCP 的 yamux 多路复用，上面跑 Protobuf 编码的信令协议
- **数据通道：** 复用 yamux 开新 stream，一个 client 到 server 只需一条物理 TCP 连接

其他被否决的方案：
- QUIC 底层：强制 TLS 违反默认明文需求；企业网络兼容性差
- 连接池 + 独立数据连接：连接数多、NAT/防火墙不友好

### 2.3 传输安全策略

| 层级 | 安全策略 |
|---|---|
| 默认 | 明文 TCP（与 frp 行为对齐） |
| 可选升级 | TLS（rustls），控制通道和数据通道统一走 TLS |
| 认证方式 | Token 认证（HandshakeRequest 中携带）、可选 mTLS 证书验证 |
| 未来扩展 | WebSocket 传输（WSS 天然带 TLS） |

---

## 3. Workspace 模块划分

### 3.1 目录结构

```
linker/                              # workspace 根
├── Cargo.toml
├── crates/
│   ├── linkerd-protocol/            # Protobuf 定义 + 编解码
│   ├── linkerd-config/              # TOML 配置解析 + 环境变量覆盖
│   ├── linkerd-core/                # 公共：错误类型、日志、metrics、stream 抽象
│   ├── linkerd-yamux/               # yamux 封装，提供统一 Connection trait
│   ├── linkerd-server/              # frps 二进制
│   ├── linkerd-client/              # frpc 二进制
│   ├── linkerd-proxy-tcp/           # TCP 代理实现
│   ├── linkerd-proxy-udp/           # UDP 代理实现
│   ├── linkerd-proxy-http/          # HTTP/HTTPS 代理 + 路由
│   ├── linkerd-proxy-stcp/          # STCP 秘密 TCP
│   ├── linkerd-proxy-xtcp/          # XTCP 点对点穿透
│   └── linkerd-dashboard/           # Dashboard（Rust 后端 + 嵌入式前端）
└── docs/
    └── superpowers/specs/
```

### 3.2 模块依赖关系

```
linkerd-core          ← 所有 crate 都依赖
    ↑
linkerd-protocol, linkerd-config, linkerd-yamux
    ↑                  （server/client 共享）
linkerd-proxy-*       ← 依赖 protocol + core
    ↑
linkerd-server / linkerd-client
    ↑
linkerd-dashboard     ← 可选 feature 集成到 server
```

### 3.3 关键设计原则

- **linkerd-yamux 独立封装：** 上层只看到统一的 `Connection` trait（open_stream / accept_stream），便于未来切换传输层（QUIC）
- **每种代理独立 crate：** 实现统一的 `ProxyHandler` trait，通过注册表管理。新增代理 = 加 crate + 注册
- **Dashboard 可独立可内嵌：** 作为 server 的可选 feature

---

## 4. 协议设计

### 4.1 连接生命周期

```
Client                                Server
  │                                     │
  │──── 1. TCP 握手 / TLS 握手 ───────▶│
  │                                     │
  │──── 2. HandshakeRequest ──────────▶│  版本、token、client_id
  │                                     │
  │◀─── 3. HandshakeResponse ─────────│  session_id、服务器能力列表
  │                                     │
  │──── 4. NewProxyRequest ───────────▶│  注册代理 (name, type, config)
  │                                     │
  │◀─── 5. NewProxyResponse ───────────│  分配端口/路由信息
  │                                     │
  │     （重复 4-5 注册更多代理）         │
  │                                     │
  │     6. 稳态运行：                    │
  │       - 双向 Heartbeat 保活          │
  │       - Server 通过 yamux 开新 stream │
  │         给 Client 发送请求            │
  │       - Client 处理后返回结果         │
  │                                     │
  │──── 7. Heartbeat ─────────────────▶│  每 30s
  │◀─── 8. HeartbeatAck ───────────────│
  │                                     │
  │──── Close 消息 ──────────────────▶│  优雅关闭
  │                                     │
```

### 4.2 Protobuf 消息定义

```protobuf
syntax = "proto3";
package linker.protocol.v1;

// 统一 envelope
message Message {
  uint32 session_id = 1;
  oneof payload {
    HandshakeRequest handshake_req = 10;
    HandshakeResponse handshake_resp = 11;
    NewProxyRequest new_proxy_req = 20;
    NewProxyResponse new_proxy_resp = 21;
    CloseProxyRequest close_proxy_req = 22;
    CloseProxyResponse close_proxy_resp = 23;
    Heartbeat heartbeat = 30;
    HeartbeatAck heartbeat_ack = 31;
    // TCP 代理
    TcpProxyRequest tcp_req = 100;
    TcpProxyResponse tcp_resp = 101;
    // UDP 代理
    UdpProxyRequest udp_req = 102;
    UdpProxyResponse udp_resp = 103;
    // HTTP 代理
    HttpProxyRequest http_req = 110;
    HttpProxyResponse http_resp = 111;
    // STCP 代理
    StcpProxyRequest stcp_req = 120;
    StcpProxyResponse stcp_resp = 121;
    // XTCP 代理
    XtcpNatTypeRequest xtcp_nat_req = 130;
    XtcpNatTypeResponse xtcp_nat_resp = 131;
    XtcpBindRequest xtcp_bind_req = 132;
    XtcpBindResponse xtcp_bind_resp = 133;
  }
}

// 认证握手
message HandshakeRequest {
  string version = 1;
  string token = 2;
  string client_id = 3;
  repeated string capabilities = 4;
}

message HandshakeResponse {
  uint32 session_id = 1;
  repeated string server_capabilities = 2;
  string error = 3;  // 空字符串表示成功
}

// 代理注册
message NewProxyRequest {
  string proxy_name = 1;
  string proxy_type = 2;  // "tcp", "udp", "http", "stcp", "xtcp"
  map<string, string> config = 3;
}

message NewProxyResponse {
  bool success = 1;
  uint32 remote_port = 2;     // TCP/UDP 分配的端口
  string custom_domain = 3;  // HTTP 代理的域名
  string error = 4;
}

// 心跳
message Heartbeat {
  uint64 timestamp = 1;
}

message HeartbeatAck {
  uint64 timestamp = 1;
}

// TCP 代理请求（server 开 stream 通知 client）
message TcpProxyRequest {
  uint64 connection_id = 1;
  string target_proxy_name = 2;
  string source_addr = 3;
}
```

### 4.3 连接管理

| 机制 | 参数 |
|---|---|
| 重连策略 | 指数退避 1s → 2s → 4s → ... 最大 5min |
| 重连后 | 重新 Handshake + 重新注册所有代理 |
| 心跳间隔 | 30s |
| 心跳超时 | 90s 无响应 → 连接断开 |
| 优雅关闭 | Close 消息后等待 5s 让在途数据通过 |

### 4.4 鉴权

| 层级 | 方式 | 说明 |
|---|---|---|
| 基础 | Token 认证 | HandshakeRequest 携带 token，可选强制 |
| 进阶 | mTLS | 双向证书验证，更高安全要求 |
| 暂不支持 | OIDC、HTTP 插件鉴权 | 未来版本 |

---

## 5. 代理实现

### 5.1 统一 ProxyHandler Trait

```rust
pub trait ProxyHandler: Send + 'static {
    fn proxy_type(&self) -> &str;
    fn handle_server_conn(&self, external_conn: TcpStream) -> Result<()>;
    fn handle_client_request(&self, server_stream: YamuxStream) -> Result<()>;
    fn config(&self) -> &ProxyConfig;
}
```

### 5.2 TCP Proxy

```
外部用户 ──▶ Server:public_port ──▶ yamux stream ──▶ Client ──▶ 本地:local_port
```

- Server 监听指定端口，新连接时通过 yamux 开 stream 给 client
- Client 连本地服务后用 `tokio::io::copy_bidirectional` 双向转发

### 5.3 UDP Proxy

- 类似 TCP，但 UDP 无连接
- Server 维护 `HashMap<SocketAddr, UdpSocket>` 会话表
- 会话超时 60s 无数据则关闭

### 5.4 HTTP/HTTPS Proxy

- Server 监听 80/443，根据 Host header 路由
- 支持自定义域名、URL 前缀剥离、Header 修改
- HTTPS：手动配置证书，支持 rustls

### 5.5 STCP（Secret TCP）

- Server 不暴露端口，通过 secret_key 匹配
- Visitor client 通过 secret_key 找到目标代理

### 5.6 XTCP（P2P NAT 穿透）

- 利用 STUN 做 NAT 类型检测和打洞
- 失败时回退中继模式（走 server 转发）
- 需要额外 UDP 打洞逻辑

### 5.7 数据转发核心

所有代理复用同一个转发模式：

```rust
async fn relay(mut a: impl AsyncReadWrite, mut b: impl AsyncReadWrite) -> Result<u64> {
    let (ab, ba) = tokio::try_join!(
        tokio::io::copy(&mut a, &mut b),
        tokio::io::copy(&mut b, &mut a),
    )?;
    Ok(ab + ba)
}
```

不同代理只是 a 和 b 的来源不同（外部连接 ↔ yamux stream ↔ 本地连接）。

---

## 6. Server/Client Runtime

### 6.1 Server 运行时

```
┌──────────────────────────────────────────────────┐
│                   ServerMain                      │
│                                                   │
│  ┌─────────────┐   ┌──────────────┐              │
│  │  Listener    │──▶│  Accept Loop │              │
│  │  (TCP/UDP)   │   │  (每新连接一个 task)          │
│  └─────────────┘   └──────┬───────┘              │
│                            │                      │
│                     ┌──────▼───────┐              │
│                     │  Handshake   │              │
│                     │  鉴权 + 协商  │              │
│                     └──────┬───────┘              │
│                            │                      │
│                     ┌──────▼───────┐              │
│                     │ ClientSession│              │
│                     │  ┌────────┐  │              │
│                     │  │Proxy   │  │              │
│                     │  │注册表  │  │              │
│                     │  │yamux   │  │              │
│                     │  │心跳task│  │              │
│                     │  └────────┘  │              │
│                     └──────────────┘              │
│                                                   │
│  ┌──────────────────────────────────┐             │
│  │        Dashboard (可选)           │             │
│  │   /api/proxies  /api/stats        │             │
│  └──────────────────────────────────┘             │
└──────────────────────────────────────────────────┘
```

**ClientSession 组件：**
- 持有 yamux 连接
- `HashMap<String, Box<dyn ProxyHandler>>` 代理注册表
- 后台 task：心跳、消息处理、代理注册/注销

### 6.2 Client 运行时

```
┌──────────────────────────────────┐
│            ClientMain             │
│                                    │
│  ┌─────────────────────────┐      │
│  │  ConnectionManager       │      │
│  │  - 连接 server            │      │
│  │  - 重连（指数退避）        │      │
│  │  - 代理注册              │      │
│  └──────────┬──────────────┘      │
│             │ yamux                │
│  ┌──────────▼──────────────┐      │
│  │  IncomingStreamHandler  │      │
│  │  accept_stream() 循环    │      │
│  └──────────┬──────────────┘      │
│             │                      │
│  ┌──────────▼──────────────┐      │
│  │  ProxyRegistry          │      │
│  │  路由到对应 Handler      │      │
│  └─────────────────────────┘      │
└──────────────────────────────────┘
```

### 6.3 异步运行时

- **Tokio：** full feature（rt-multi-thread + net + io-util + signal）
- **Rust edition：** 2024（确保依赖兼容）

### 6.4 并发模型

| 场景 | 策略 |
|---|---|
| 外部连接 | 每个连接 → 独立 tokio task |
| yamux stream | 每个 stream → 独立 tokio task |
| 心跳/重连/清理 | 长期运行 task |
| 共享状态 | `Mutex` / `RwLock` 保护注册表和统计 |

### 6.5 优雅关闭

- 监听 Ctrl+C / SIGTERM
- 发通知给所有 ClientSession
- 30s 超时等待在途连接处理完
- 进程保活建议用 systemd/launchd/supervisor

---

## 7. 配置管理

### 7.1 server.toml 示例

```toml
[common]
bind_addr = "0.0.0.0"
bind_port = 7000
bind_udp_port = 7001    # XTCP 需要 UDP
# token = "${LINKER_TOKEN}"

# 可选 TLS
# tls_only = false
# cert_file = "/etc/linkerd/cert.pem"
# key_file = "/etc/linkerd/key.pem"

[dashboard]
addr = "127.0.0.1"
port = 7002
user = "admin"
password = "${DASHBOARD_PASS}"

[metrics]
enabled = true
addr = "127.0.0.1"
port = 7003
```

### 7.2 client.toml 示例

```toml
[common]
server_addr = "linker.example.com"
server_port = 7000
# token = "${LINKER_TOKEN}"
# tls_enable = true

[[proxies]]
name = "web"
type = "http"
local_ip = "127.0.0.1"
local_port = 8080
custom_domains = ["www.example.com"]

[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "192.168.1.100"
local_port = 22
remote_port = 6000

[[proxies]]
name = "secret-db"
type = "stcp"
local_ip = "127.0.0.1"
local_port = 5432
secret_key = "${STCP_KEY}"

[[proxies]]
name = "p2p-transfer"
type = "xtcp"
local_ip = "127.0.0.1"
local_port = 8888
secret_key = "${XTCP_KEY}"
```

### 7.3 环境变量覆盖

- 配置值中 `${VAR_NAME}` 语法替换为环境变量值
- `.env` 文件自动加载（dotenvy crate）
- 优先级：显式配置值 > 环境变量 > 默认值

---

## 8. Dashboard

### 8.1 技术栈

| 层 | 技术 |
|---|---|
| 后端 | axum 框架 |
| 前端 | Vanilla JS + Chart.js，编译后 `include_str!` 嵌入 |
| 集成 | 可选 feature，`linkerd-server` 编译时决定是否包含 |

### 8.2 API 端点

| 方法 | 端点 | 说明 |
|---|---|---|
| GET | `/api/status` | 服务端总状态：在线 client 数、代理总数、总流量 |
| GET | `/api/clients` | 客户端列表及详情 |
| GET | `/api/proxies` | 所有代理及其实时状态 |
| GET | `/api/proxies/{name}/stats` | 单个代理的流量统计 |
| POST | `/api/proxies/{name}/stop` | 动态停止代理 |
| POST | `/api/proxies/{name}/start` | 动态启动代理 |

### 8.3 认证

可选 HTTP Basic Auth，通过配置文件 `[dashboard]` 段配置 user/password。

---

## 9. 可观测性

### 9.1 日志

- **框架：** `tracing` + `tracing-subscriber`
- **输出格式：** 默认人类可读；`RUST_LOG_FORMAT=json` 时输出 JSON
- **集成：** 方便接入 ELK / Loki / OpenTelemetry

### 9.2 Metrics

- **框架：** `metrics` crate + `metrics-exporter-prometheus`
- **自动打点：**

| Metric | 类型 | 标签 |
|---|---|---|
| `linkerd_proxy_bytes_total` | Counter | direction(in/out), proxy_type, proxy_name |
| `linkerd_proxy_connections_active` | Gauge | proxy_name |
| `linkerd_server_clients_connected` | Gauge | - |
| `linkerd_handshake_errors_total` | Counter | error_type |

### 9.3 分布式追踪（可选）

`tracing-opentelemetry` feature，用于深度调试。

---

## 10. 错误处理

- 自定义 `LinkerError` enum，用 `thiserror` derive `#[error("...")]`
- 内部返回具体错误类型；边界层用 `anyhow::Result`
- yamux 和 protobuf 边界做 assert 验证

---

## 11. 关键依赖清单

| Crate | 版本 | 用途 |
|---|---|---|
| `tokio` | 1.x | 异步运行时 (full feature) |
| `yamux` | 0.13+ | 多路复用 |
| `prost` | 0.13+ | Protobuf 编解码 |
| `toml` | 0.8+ | 配置解析 |
| `serde` | 1.x | 序列化框架 |
| `dotenvy` | 0.15+ | .env 文件 |
| `tracing` | 0.1+ | 日志框架 |
| `tracing-subscriber` | 0.3+ | 日志输出 |
| `metrics` | 0.24+ | Metrics 框架 |
| `metrics-exporter-prometheus` | 0.16+ | Prometheus exporter |
| `axum` | 0.8+ | Dashboard 后端 |
| `rustls` | 0.23+ | TLS |
| `tokio-rustls` | 0.26+ | Tokio 适配 |
| `clap` | 4.x | CLI 参数 |
| `thiserror` | 1.x | 错误类型 derive |
| `anyhow` | 1.x | 边界错误处理 |
| `sha2` + `hmac` | - | Token 验证 |
| `stun` | - | XTCP NAT 检测 |

---

## 12. 测试策略

| 层级 | 方法 |
|---|---|
| 单元测试 | 每个 proxy crate 内部对 handler 逻辑测试 |
| 集成测试 | 真实 server + client，本地端口，端到端转发 |
| 模拟网络 | `#[tokio::test]` 起本地 TcpListener |
| 边界测试 | yamux 和 protobuf 反序列化边界做 assert |

> 第一版不做 fuzzing，在 yamux/protobuf 边界加强 assert 即可。

---

## 13. 实现优先级（建议）

为降低风险，建议按以下顺序迭代：

| 阶段 | 内容 |
|---|---|
| **M1 核心框架** | workspace 搭建、linkerd-core / linkerd-config / linkerd-yamux / linkerd-protocol、server/client 骨架、握手+心跳跑通 |
| **M2 TCP 代理** | 第一个代理类型跑通端到端、数据转发 metrics、基本日志 |
| **M3 HTTP 代理** | Host 路由、自定义域名、URL 前缀处理 |
| **M4 UDP + STCP** | UDP 代理、STCP 秘密 TCP |
| **M5 XTCP** | NAT 检测、打洞、中继回退 |
| **M6 Dashboard + Metrics** | Dashboard Web UI、Prometheus exporter 完善、metrics 全覆盖 |
| **M7 TLS + 打磨** | TLS 支持、配置完善、错误处理优化、文档 |

---

## 14. 未来扩展（不在第一版范围）

- Server Plugin 体系（对标 frp server plugin）
- OIDC / HTTP 插件鉴权
- WebSocket 传输层
- 多 server 集群
- Admin API（动态增删代理、热加载配置）
- 图形化 Dashboard 实时流量图表
- Windows service / macOS launchd plist 打包
