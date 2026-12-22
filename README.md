# Linker

[![Rust](https://img.shields.io/badge/rust-1.85+-orange.svg)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE)
[![Tokio](https://img.shields.io/badge/tokio-1.x-pink.svg)](https://tokio.rs)

用 Rust 开发的高性能内网穿透工具，对标 frp（fast reverse proxy）。
单条物理 TCP 连接承载 yamux 多路复用 + Protobuf 信令，支持 TCP / UDP / HTTP / HTTPS / STCP / XTCP 六种代理类型。

---

## 功能特性

| 代理类型 | 说明 |
|---|---|
| **TCP** | 将内网 TCP 服务暴露到公网指定端口（如 SSH、数据库） |
| **UDP** | 内网 UDP 服务穿透 |
| **HTTP / HTTPS** | 基于 Host 头的 vhost 路由，支持自定义域名 |
| **STCP** | Secret TCP — 知道 secret_key 的客户端才能访问 |
| **XTCP** | P2P 点对点 NAT 穿透，失败时回退服务器中继 |

**其他能力：**

- 单连接 yamux 多路复用，节省连接数
- 可插拔 TLS / mTLS（rustls）
- Token 认证 + 可选 mTLS 双向证书
- 指数退避断线重连
- Prometheus metrics + 结构化 tracing 日志
- Web Dashboard（可选，HTTP Basic Auth）
- 模块化 crate 结构，新增代理 = 加 crate + 注册

---

## 快速上手

### 前置要求

- Rust **1.85+**（推荐通过 [rustup](https://rustup.rs) 安装）
- 操作系统：Linux / macOS / Windows

### 编译

```bash
# 克隆仓库
git clone https://github.com/lynnyq/linker
cd linker

# 编译（开发模式）
cargo build

# 编译 release（带 LTO + strip，体积更小）
cargo build --release
```

产物位置：

| 二进制 | 路径 |
|---|---|
| 服务端 | `target/release/linkerd-server` |
| 客户端 | `target/release/linkerd-client` |

### 生成示例配置

```bash
./target/release/linkerd-server --gen-config > server.toml
./target/release/linkerd-client --gen-config > client.toml
```

### 验证配置（dry-run）

```bash
./target/release/linkerd-server -c server.toml --dry-run
./target/release/linkerd-client -c client.toml --dry-run
```

### 运行

```bash
# 终端 A — 启动服务端
./target/release/linkerd-server -c server.toml

# 终端 B — 启动客户端
./target/release/linkerd-client -c client.toml
```

---

## 配置示例

### server.toml

```toml
[common]
bind_addr = "0.0.0.0"
bind_port = 7000
token = "your-secret-token"

# 可选 TLS
# tls_only = false
# cert_file = "/etc/linkerd/cert.pem"
# key_file  = "/etc/linkerd/key.pem"

[dashboard]
addr = "127.0.0.1"
port = 7002
# user = "admin"
# password = "admin123"

[metrics]
enabled = true
addr = "127.0.0.1"
port = 7003
```

### client.toml

```toml
[common]
server_addr = "your-server.com"
server_port = 7000
token = "your-secret-token"    # 必须与 server 一致
# tls_enable = true
# client_id  = "my-macbook"

# TCP 代理 — 暴露内网 SSH
[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6022

# HTTP 代理 — 带自定义域名
[[proxies]]
name = "web"
type = "http"
local_ip = "127.0.0.1"
local_port = 8080
custom_domains = ["www.example.com"]

# STCP — 秘密 TCP，只有知道 secret_key 的 client 能访问
[[proxies]]
name = "secret-db"
type = "stcp"
local_ip = "127.0.0.1"
local_port = 5432
secret_key = "my-stcp-key"
```

环境变量插值支持 `${VAR_NAME}`，`.env` 文件自动加载：

```toml
token = "${LINKER_TOKEN}"
```

---

## 项目结构

```
linker/
├── Cargo.toml                  # workspace 根配置
├── rust-toolchain.toml         # 锁定 Rust 版本
├── proto/linker.proto         # Protobuf 消息定义
├── configs/                    # 示例配置
├── crates/
│   ├── linkerd-core/           # 公共：错误类型、日志、metrics
│   ├── linkerd-protocol/       # Protobuf 编解码
│   ├── linkerd-config/         # TOML 配置解析
│   ├── linkerd-yamux/          # yamux 多路复用封装
│   ├── linkerd-server/         # 服务端二进制
│   ├── linkerd-client/         # 客户端二进制
│   ├── linkerd-proxy-tcp/      # TCP 代理
│   ├── linkerd-proxy-udp/      # UDP 代理
│   ├── linkerd-proxy-http/     # HTTP/HTTPS 代理
│   ├── linkerd-proxy-stcp/     # STCP 秘密 TCP
│   ├── linkerd-proxy-xtcp/     # XTCP P2P 穿透
│   └── linkerd-dashboard/      # Dashboard (axum)
└── docs/
    ├── DESIGN.md               # 设计文档
    ├── DEVELOPMENT.md          # 开发手册
    ├── BUILD.md                # 编译配置文档
    ├── DEPLOYMENT.md           # 生产部署文档
    └── PROJECT_SPEC.md         # 项目规范
```

### 模块依赖关系

```
linkerd-core  ←── 所有 crate 都依赖
    ↑
linkerd-protocol  linkerd-config  linkerd-yamux
    ↑               ↑                ↑
    └──── linkerd-proxy-* ───────────┘ （五种代理各自独立 crate）
                   ↑
           linkerd-server  /  linkerd-client
                   ↑
              linkerd-dashboard （可选 feature 集成到 server）
```

---

## CLI 用法

### linkerd-server

```
linkerd-server [OPTIONS]

Options:
  -c, --config <FILE>     配置文件路径 [default: server.toml]
      --gen-config        打印示例 server.toml 并退出
      --dry-run           只加载+验证配置，不启动服务
  -V, --version           版本号
  -h, --help              帮助信息
```

### linkerd-client

```
linkerd-client [OPTIONS]

Options:
  -c, --config <FILE>     配置文件路径 [default: client.toml]
      --gen-config        打印示例 client.toml 并退出
      --dry-run           只加载+验证配置，不启动连接
  -V, --version           版本号
  -h, --help              帮助信息
```

---

## 文档

| 文档 | 说明 |
|---|---|
| [DESIGN.md](docs/DESIGN.md) | 整体架构、协议设计、yamux 模型、模块边界、关键设计决策 |
| [DEVELOPMENT.md](docs/DEVELOPMENT.md) | 开发环境搭建、工作流、测试、如何新增代理类型 |
| [BUILD.md](docs/BUILD.md) | Cargo features、release profile、交叉编译、体积优化 |
| [DEPLOYMENT.md](docs/DEPLOYMENT.md) | 生产部署：systemd、Docker、TLS 证书、监控 |
| [PROJECT_SPEC.md](docs/PROJECT_SPEC.md) | 项目规范：代码风格、命名约定、错误处理、CI |
| [UDP_TRANSPORT.md](docs/UDP_TRANSPORT.md) | UDP 传输层设计：包格式、ARQ、FEC、pacing、配置与改动清单 |
| [UDP_TRANSPORT_PLAN.md](docs/UDP_TRANSPORT_PLAN.md) | UDP 传输层实施计划：阶段划分、任务清单、验收标准、风险控制 |

---

## 技术栈

| 组件 | 选择 |
|---|---|
| 语言 | Rust 2024 edition |
| 异步运行时 | Tokio (full feature) |
| 多路复用 | yamux 0.13 |
| 协议编解码 | prost 0.13（Protobuf） |
| 配置 | toml + serde + dotenvy |
| TLS | rustls 0.23 + tokio-rustls 0.26 |
| 日志 | tracing + tracing-subscriber |
| Metrics | metrics + metrics-exporter-prometheus |
| HTTP/Dashboard | axum 0.8 |
| CLI | clap 4 |
| 错误处理 | thiserror + anyhow |

---

## License

Dual-licensed under **MIT** or **Apache-2.0**, at your option.
