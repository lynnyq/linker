# Linker

[![Rust](https://img.shields.io/badge/rust-1.85+-orange.svg)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE)
[![Tokio](https://img.shields.io/badge/tokio-1.x-pink.svg)](https://tokio.rs)

用 Rust 开发的高性能内网穿透工具，对标 frp（fast reverse proxy）。
单条 TCP 或可靠 UDP 隧道连接承载 yamux 多路复用 + Protobuf 信令，支持 TCP / UDP / HTTP / STCP / XTCP / SOCKS5 六种代理类型。

---

## 功能特性

| 代理类型 | 说明 |
|---|---|
| **TCP** | 将内网 TCP 服务暴露到公网指定端口（如 SSH、数据库） |
| **UDP** | 内网 UDP 服务穿透（按来源地址建会话，有上限与空闲回收） |
| **HTTP** | 基于明文 HTTP Host 头的 vhost 路由，支持自定义域名；HTTPS 可前置 TLS 终止，或改用 TCP 代理 |
| **STCP** | Secret TCP — 知道 secret_key 的客户端才能访问，`role = "visitor"` 起本地监听 |
| **XTCP** | 先 UDP 打洞（P2P），失败才回退 STCP relay，`role = "visitor"` 起本地监听 |
| **SOCKS5** | client 本地监听，server 出站；默认拒绝回环/私网目标，支持 CIDR 白名单 |

**其他能力：**

- 单连接 yamux 多路复用，节省连接数
- 可插拔 TLS / mTLS（rustls，mTLS 真正校验客户端证书）
- Token 认证 + 可选 mTLS 双向证书
- 指数退避断线重连 + 心跳超时检测
- Prometheus metrics + 结构化 tracing 日志
- Web Dashboard（可选，HTTP Basic Auth，常量时间比较凭证）
- 模块化 crate 结构，新增代理 = 加 crate + 注册

---

## 数据流向

### 1. 控制面：建链 → 注册 → 保活 → 重连

默认所有代理共用**一条长连接**：client 主动连 server，在这条连接上完成握手与代理注册，之后靠心跳维持。
（若某些代理单独指定了不同的 `transport`，client 会按 transport 各建一条会话，各自独立握手与心跳。）

```
 client                                                    server
   │                                                         │
   │ ① 连接 :7000（TCP / 可靠 UDP，可选 TLS）                   │
   ├────────────────────────────────────────────────────────▶│
   │ ② 打开第一条 yamux 流（控制流）                            │
   ├────────────────────────────────────────────────────────▶│
   │ ③ HandshakeRequest(version / token / client_id)         │
   ├────────────────────────────────────────────────────────▶│ 校验 token（可选 mTLS）
   │◀────────────────────────────────────────────────────────┤ ④ HandshakeResponse(session_id)
   │                                                         │
   │ ⑤ NewProxyRequest × N（每个代理一条）                      │
   ├────────────────────────────────────────────────────────▶│ 绑定 remote_port / 注册 vhost
   │◀────────────────────────────────────────────────────────┤ ⑥ NewProxyResponse(实际端口)
   │                                                         │ / 注册 STCP · XTCP owner
   │ ⑦ Heartbeat 每 30s                                       │
   ├────────────────────────────────────────────────────────▶│ 90s 无控制消息 → 回收会话
   │◀────────────────────────────────────────────────────────┤ HeartbeatAck
   │                                                         │
   │ ⑧ 断开 → 1s/2s/4s/8s/16s/30s 退避 + 抖动 → 回到 ①
   │   （鉴权失败不重连，直接退出）                                │
```

### 2. 数据面：六种代理的数据流向

```
① TCP   外部用户 ─TCP─▶ server:remote_port ─新流+TcpProxyRequest─▶ client ─TCP─▶ 后端
② UDP   外部用户 ─UDP─▶ server:remote_port ─新流+UdpProxyRequest─▶ client ─UDP─▶ 后端
        （server 按来源地址建会话表；隧道内 4 字节大端长度前缀封帧）
③ HTTP  外部用户 ─HTTP─▶ server ingress(默认 8080) ─peek Host+路由表─▶ client ─TCP─▶ 本地 Web
        （所有 HTTP 代理共享同一个 ingress 端口）
④ STCP  visitor 应用 ─▶ visitor client ─StcpReq(name+secret)─▶ server ─StcpReq─▶ owner client ─▶ 后端
        （server 只做中继，两端都不暴露公网端口）
⑤ XTCP  visitor client ⇄ 打洞协商（server 交换两端 NAT 地址）⇄ owner client
        成功 = 两端 UDP 直连；失败 = 回退 STCP 中继（不双开）
⑥ SOCKS  本地应用 ─SOCKS5─▶ client:1080 ─新流+SocksRequest─▶ server ─出站策略校验─▶ 公网目标
        （唯一方向相反的代理：client 主动开流，server 作为出口）
```

### 3. 承载层：服务端双监听，客户端逐代理选择

服务端默认同时监听 **7000/tcp** 与 **7001/udp**，两者互不影响（`bind_udp_port = 0` 可彻底关闭 UDP）：

```
 代理层   tcp / udp / http / stcp / xtcp / socks
             │  全部复用同一条隧道，按流多路复用
 隧道层   yamux（每条逻辑连接 = 一条 stream，并发上限 4096）
             │
 承载层   TCP（可选 TLS / mTLS）            可靠 UDP（选择性重传 + FEC + pacing）
         服务端 :7000/tcp                    服务端 :7001/udp（端口由握手能力自动下发）
         未显式声明 / 显式 tcp                显式 udp（严格，不回退）
```

- 在 `[[proxies]]` 里写 `transport = "udp"`，该代理单独走一条 UDP 会话；ssh 之类仍可走 TCP，两条会话互不干扰。
- 显式写 `transport = "udp"` 是**严格模式**：同 transport 的整组失败即报错，不会静默改走 TCP。
- 未显式声明时跟随 `[common] transport`；允许回退时 UDP 握手失败会按 `fallback_to_tcp` 改走 TCP。
- 客户端 `udp_port` 留空即自动发现，无需与服务端 `bind_udp_port` 手工对齐。
- 代理类型、TLS、yamux 行为都与承载层无关；切换 `transport` 只改变 client ↔ server 之间的链路。

---

## 快速上手

### 前置要求

- Rust **1.85+**（推荐通过 [rustup](https://rustup.rs) 安装）
- **protoc**（Protobuf 编译器）**3.21+** —— `linkerd-protocol/build.rs` 编译 `proto/linker.proto` 时依赖它，缺失会导致编译失败
- 操作系统：Linux / macOS / Windows
- （可选）编译桌面客户端时还需 Tauri CLI 与系统 WebView 依赖，见 [客户端前端环境](#客户端前端环境tauri-gui可选)

#### 安装 protoc

`linkerd-protocol` 的 `build.rs` 会调用 `protoc` 把 proto 编译成 Rust 代码，**编译前必须先装好**（推荐 3.21 及以上，CI 使用 25.x）。

**Debian / Ubuntu**

```bash
sudo apt-get update
sudo apt-get install -y protobuf-compiler
protoc --version        # Debian 12 → libprotoc 3.21.x；Ubuntu 22.04 → 3.12.x（均可编译）
```

**RedHat 系列（RHEL / CentOS / Rocky / AlmaLinux / Fedora）**

```bash
# Fedora、RHEL 9+ 仓库自带版本足够
sudo dnf install -y protobuf-compiler

# RHEL 8 / CentOS 8 / Rocky 8 / AlmaLinux 8：EPEL 里仍是 protoc 3.5，版本偏旧，
# 直接用官方 release 二进制更稳妥
sudo dnf install -y unzip
curl -LO https://github.com/protocolbuffers/protobuf/releases/download/v25.3/protoc-25.3-linux-x86_64.zip
sudo unzip -o protoc-25.3-linux-x86_64.zip -d /usr/local
sudo chmod +x /usr/local/bin/protoc
protoc --version
```

**macOS**

```bash
brew install protobuf
protoc --version
```

**Windows**

```powershell
# 方式一：winget
winget install --id Google.Protobuf -e

# 方式二：Chocolatey
choco install protoc -y

# 方式三：手动下载 protoc-25.3-win64.zip，解压后把 bin 目录加入 PATH
# https://github.com/protocolbuffers/protobuf/releases
```

安装完成后 `cargo build` 时会出现 `cargo:warning=using libprotoc ...`，说明 protoc 已被正确识别。

#### 客户端前端环境（Tauri GUI，可选）

仅在需要编译/修改桌面客户端 `linkerd-client-gui` 时才需要。前端为 `crates/linkerd-client-gui/ui/` 下的静态 HTML/CSS/JS，**不依赖 Node.js**，无需 npm/pnpm。

```bash
# 一次性安装 Tauri CLI
cargo install tauri-cli --version "^2" --locked

# 系统依赖
# macOS:          xcode-select --install
# Windows:        安装 MSVC「使用 C++ 的桌面开发」+ WebView2 Runtime（Win11 自带）
# Debian/Ubuntu:  sudo apt-get install -y libwebkit2gtk-4.1-dev libayatana-appindicator3-dev librsvg2-dev libgtk-3-dev patchelf
# Fedora/RHEL:    sudo dnf install -y webkit2gtk4.1-devel libappindicator-gtk3-devel librsvg2-devel gtk3-devel patchelf

cd crates/linkerd-client-gui
cargo tauri dev
```

详见 [DEVELOPMENT.md §1.3](docs/DEVELOPMENT.md) 与 [BUILD.md §10](docs/BUILD.md)。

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

# 可选 TLS（启用时把 tls_only 改为 true，并同时配置 cert_file/key_file）
# tls_only = true
# cert_file = "/etc/linkerd/server.pem"
# key_file  = "/etc/linkerd/server.key"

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
role = "server"          # owner；visitor 端改为 role = "visitor" 并配置本地监听端口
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
│   ├── linkerd-transport-udp/  # 可靠 UDP 隧道传输
│   ├── linkerd-server/         # 服务端二进制
│   ├── linkerd-client/         # 客户端二进制
│   ├── linkerd-client-gui/     # Tauri 桌面客户端
│   ├── linkerd-proxy-tcp/      # TCP 代理与通用 relay
│   ├── linkerd-proxy-udp/      # UDP datagram 转发
│   ├── linkerd-proxy-http/     # HTTP Host 路由与 ingress
│   ├── linkerd-proxy-stcp/     # STCP 参数校验
│   ├── linkerd-proxy-xtcp/     # XTCP STUN 与打洞原语
│   ├── linkerd-proxy-socks/    # SOCKS5 出站代理
│   └── linkerd-dashboard/      # Dashboard (axum)
└── docs/
    ├── USAGE.md                # 用户使用指南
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
    └──── linkerd-proxy-* ───────────┘ （TCP/UDP/HTTP/STCP/XTCP/SOCKS5）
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
| [USAGE.md](docs/USAGE.md) | 用户使用指南：配置字段、六类代理、TLS、双 transport、Dashboard 与排障 |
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
