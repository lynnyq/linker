# Linker 用户使用指南

> frp 替代品 · Rust 编写 · yamux 多路复用 · 支持 TCP / UDP / HTTP / STCP / XTCP / SOCKS5 六种代理

---

## 目录

1. [安装与编译](#1-安装与编译)
2. [快速上手](#2-快速上手)
3. [Server 配置详解](#3-server-配置详解)
4. [Client 配置详解](#4-client-配置详解)
5. [TCP 代理](#5-tcp-代理)
6. [HTTP / HTTPS 代理](#6-http--https-代理)
7. [UDP 代理](#7-udp-代理)
8. [STCP 代理（Secret TCP）](#8-stcp-代理secret-tcp)
9. [XTCP 代理（P2P 穿透）](#9-xtcp-代理p2p-穿透)
10. [SOCKS5 出站代理](#10-socks5-出站代理)
11. [TLS / mTLS 加密](#11-tls--mtls-加密)
12. [隧道传输方式：TCP / UDP](#12-隧道传输方式tcp--udp)
13. [Dashboard & Metrics](#13-dashboard--metrics)
14. [环境变量与 .env](#14-环境变量与-env)
15. [CLI 命令速查](#15-cli-命令速查)
16. [故障排查](#16-故障排查)
17. [协议类型对比](#17-协议类型对比)
18. [桌面客户端（GUI）](#18-桌面客户端gui)

---

## 1. 安装与编译

### 前置要求

- **Rust 1.85+**（推荐 [rustup](https://rustup.rs) 安装）
- 操作系统：Linux / macOS / Windows

### 从源码编译

```bash
git clone https://github.com/lynnyq/linker
cd linker

# 开发模式
cargo build

# Release 模式（LTO + strip，体积更小）
cargo build --release
```

编译产物：

| 二进制 | 路径 | 作用 |
|---|---|---|
| `linkerd-server` | `target/release/linkerd-server` | 服务端（公网入口） |
| `linkerd-client` | `target/release/linkerd-client` | 客户端（内网主机） |

### 生成示例配置

```bash
./linkerd-server --gen-config > server.toml
./linkerd-client --gen-config > client.toml
```

### 验证配置正确性

```bash
./linkerd-server -c server.toml --dry-run
./linkerd-client -c client.toml --dry-run
```

`dry-run` 只校验配置并打印解析结果，不会真正监听端口或连接。

---

## 2. 快速上手

### 最简拓扑

**数据面**（真正跑业务流量的路径）：

```
 外部用户                 server                        client                 内网服务
    │                       │                              │                      │
    │ ① TCP :6022           │                              │                      │
    ├──────────────────────▶│                              │                      │
    │                       │ ② 开新 yamux 流（每个连接一条）   │                      │
    │                       │    + TcpProxyRequest(ssh)     │                      │
    │                       ├─────────────────────────────▶│                      │
    │                       │                              │ ③ TCP 127.0.0.1:22   │
    │                       │                              ├─────────────────────▶│
    │                       │                              │                      │
    │ ④ 双向 relay：外部 ⇄ server ⇄ 同一条 yamux 流 ⇄ client ⇄ 本地服务
    │◀═════════════════════▶│◀════════════════════════════▶│◀════════════════════▶│
    │                       │                              │                      │
    连接关闭 → 该 yamux 流关闭，控制流不受影响，继续等下一个外部连接
```

**控制面**（client 启动时建立、全程常驻的那条连接）：

```
 client                                              server
   │                                                  │
   │ ① 连接 :7000（TCP / 可靠 UDP，可选 TLS）             │
   ├─────────────────────────────────────────────────▶│
   │ ② 打开第一条 yamux 流（控制流）                      │
   ├─────────────────────────────────────────────────▶│
   │ ③ HandshakeRequest(token, client_id)             │
   ├─────────────────────────────────────────────────▶│
   │◀─────────────────────────────────────────────────┤ ④ HandshakeResponse(session_id)
   │ ⑤ NewProxyRequest(name="ssh", remote_port=6022)  │
   ├─────────────────────────────────────────────────▶│ 绑定 6022 / 注册 vhost
   │◀─────────────────────────────────────────────────┤ ⑥ NewProxyResponse(6022)
   │                                                  │
   │ ⑦ Heartbeat ⇄ HeartbeatAck（每 30s；90s 无 ack 断开）
   │ ⑧ 断线 → 指数退避 → 重新握手 + 重新注册所有代理
```

一句话：**控制面常驻一条连接，数据面按连接临时开流**。六种代理的差别只在"谁来发起数据流、流两端的 a 和 b 是什么"，详见各协议章节的数据流向图。

> 例外：代理可以逐条指定 `transport`，client 会为**每种 transport 各建一条会话**（tcp 组 + udp 组），
> 两条会话各自有独立控制面与心跳；同一组内共用一条会话，详见第 12 章。

### 三步跑通

**步骤 1：server.toml**（公网服务器）

```toml
[common]
bind_addr = "0.0.0.0"
bind_port = 7000
token = "my-secret-token"
```

**步骤 2：client.toml**（内网机器）

```toml
[common]
server_addr = "your-server.com"   # 或公网 IP
server_port = 7000
token = "my-secret-token"          # 必须和 server 一致

[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6022
```

**步骤 3：分别启动**

```bash
# 公网服务器
./linkerd-server -c server.toml

# 内网机器
./linkerd-client -c client.toml
```

外部用户就可以通过 `ssh -p 6022 your-server.com` 连接内网机器了。

---

## 3. Server 配置详解

### 完整 server.toml

```toml
# ============================================================
# Linker Server 完整配置 (server.toml)
# ============================================================

[common]
# 监听地址 (0.0.0.0 = 所有网卡)
bind_addr = "0.0.0.0"
# 控制端口 — client 连这个端口建立 yamux 会话
bind_port = 7000
# UDP 隧道端口：不写默认 7001（服务端默认同时监听 7000/tcp 与 7001/udp）
# 写 0 = 关闭 UDP，只保留 TCP
# XTCP 打洞不使用该端口
# bind_udp_port = 7001
# 已弃用：历史单值开关，现在请用 bind_udp_port 表达是否监听 UDP
# transport = "udp"
# 鉴权 token — 所有 client 必须提供相同 token
token = "your-secret-token"

# HTTP 代理共享入口
# http_ingress_port = 8080
# 控制流空闲超时（秒），默认 90
# session_idle_timeout_secs = 90
# SOCKS 出站策略与白名单
# socks_deny_private = true
# socks_allowed_cidrs = ["10.10.0.0/16"]
# UDP proxy 会话上限与空闲回收
# udp_session_limit = 1024
# udp_session_idle_secs = 60

# ---- TLS ----
# 开启后强制 client 用 TLS 连接（普通 TCP 拒绝）
# 注意：只有 tls_only = true 才启用 TLS，仅填证书路径不生效
# 文件名与第 11 章「自签证书生成」的产物一致
# tls_only = false
# cert_file = "/etc/linkerd/server.pem"   # Server 证书
# key_file  = "/etc/linkerd/server.key"   # Server 私钥
# ca_file   = "/etc/linkerd/ca.pem"     # 可选：mTLS 时验证 client 证书
# mtls_enable = false                    # 开启双向证书验证

# ---- UDP 传输层（仅 transport = "udp" 时生效，默认值即最佳实践）----
# [transport.udp]
# mtu = 1200                  # 单包 MTU，公网保持 1200 防分片
# window = 4194304            # 接收窗口 4 MiB
# keepalive_ms = 15000        # 保活 / NAT 映射维持
# handshake_timeout_ms = 5000
#
# [transport.udp.fec]         # 分组冗余，丢包链路建议开
# enabled = true
# data_shards = 8
# parity_shards = 2
#
# [transport.udp.pacing]      # 发送节奏控制，默认关闭
# enabled = false
# max_rate_mbps = 100
# gain = 1.25

[dashboard]
# Web Dashboard — 默认开启
enabled = true
addr = "0.0.0.0"
port = 7002
# 可选：Basic Auth 保护
# user = "admin"
# password = "admin123"

[metrics]
# Prometheus metrics — 默认开启
enabled = true
addr = "0.0.0.0"
port = 7003
```

### [common] 字段说明

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `bind_addr` | string | `"0.0.0.0"` | 主端口监听地址 |
| `bind_port` | u16 | `7000` | yamux 控制端口 |
| `bind_udp_port` | u16 | `7001` | **隧道** UDP 入口：不写默认 7001，写 `0` 关闭 UDP（只监听 TCP）。XTCP 的 P2P 打洞不使用该端口 |
| `transport` | string | 无 | **已弃用**：历史单值开关。请改用 `bind_udp_port`（`0` 关闭 UDP），详见第 12 章 |
| `token` | string | 无 | 鉴权 token，留空则不校验（启动时会告警） |
| `tls_only` | bool | `false` | 为 true 时拒绝普通 TCP 连接 |
| `cert_file` | string | 无 | TLS/mTLS 必须提供（与 `key_file` 成对） |
| `key_file` | string | 无 | TLS/mTLS 必须提供（与 `cert_file` 成对） |
| `ca_file` | string | 无 | mTLS 时验证 client 的 CA（`mtls_enable` 必填） |
| `mtls_enable` | bool | `false` | 开启双向证书验证（要求 `tls_only = true` + `ca_file`） |
| `http_ingress_port` | u16 | `8080` | 所有 HTTP 代理共享的 ingress 端口 |
| `session_idle_timeout_secs` | u64 | `90` | 控制流空闲超时（3 × 心跳），超时回收会话 |
| `socks_deny_private` | bool | `true` | SOCKS 出站默认拒绝回环/私网/链路本地/组播/保留地址 |
| `socks_allowed_cidrs` | []string | `[]` | SOCKS 出站白名单（CIDR），命中即放行 |
| `udp_session_limit` | usize | `1024` | 单个 UDP proxy 并发会话上限 |
| `udp_session_idle_secs` | u64 | `60` | UDP 会话空闲回收时间 |

### [dashboard] 字段说明

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `enabled` | bool | `true` | 是否启用 |
| `addr` | string | `"0.0.0.0"` | 监听地址 |
| `port` | u16 | `7002` | HTTP 端口 |
| `user` | string | 无 | 配了就启用 Basic Auth |
| `password` | string | 无 | 配了就启用 Basic Auth |

### [metrics] 字段说明

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `enabled` | bool | `true` | 是否启用 |
| `addr` | string | `"0.0.0.0"` | 监听地址 |
| `port` | u16 | `7003` | HTTP 端口 |

### 端口一览

| 服务 | 默认端口 | 协议 | 说明 |
|---|---|---|---|
| 主端口 | 7000 | TCP | client 建 yamux 会话 |
| UDP 隧道端口 | 7001 | UDP | 默认与 TCP 同时监听；`bind_udp_port = 0` 可关闭，写其它端口号即改端口 |
| HTTP Ingress | 8080 | TCP | HTTP 代理共享入口（可用 `http_ingress_port` 修改） |
| Dashboard | 7002 | HTTP | `/` 首页、`/api/*` 接口 |
| Metrics | 7003 | HTTP | `/metrics` Prometheus 格式 |

### 防火墙放行

```bash
# ufw
sudo ufw allow 7000/tcp   # 主端口
sudo ufw allow 8080/tcp   # HTTP 代理（如果你有 HTTP proxy）
sudo ufw allow 7002/tcp   # Dashboard（可选）
sudo ufw allow 7003/tcp   # Metrics（可选）

# iptables
sudo iptables -A INPUT -p tcp --dport 7000 -j ACCEPT
sudo iptables -A INPUT -p tcp --dport 8080 -j ACCEPT
```

服务端默认同时监听 **7001/udp**，要让 UDP 承载生效还需要放行它（不放行时客户端会回退 TCP 或按严格模式报错）：

```bash
# ufw
sudo ufw allow 7001/udp

# iptables
sudo iptables -A INPUT -p udp --dport 7001 -j ACCEPT

# 云厂商（阿里云/腾讯云/AWS）：安全组里同时加 TCP:7000 和 UDP:7001 入站规则
# 注意：部分云厂商默认对 UDP 限速或直接丢大流量，需单独确认
# 不需要 UDP 时把 bind_udp_port 设为 0，服务端就只监听 TCP
```

---

## 4. Client 配置详解

### 完整 client.toml

```toml
# ============================================================
# Linker Client 完整配置 (client.toml)
# ============================================================

[common]
server_addr = "your-server.com"
server_port = 7000
token = "your-secret-token"

# 可选（使用 HTTP 代理时必填）
client_id = "my-macbook"         # 用于 Dashboard 识别；HTTP 代理必须配置，防止域名被其他客户端劫持
# tls_enable = true               # Server 开了 tls_only 时必须开
# ca_file = "/etc/linkerd/ca.pem"  # 自签证书时需要
# insecure = true                 # 开发时跳过证书验证（生产别用）
# cert_file = "client.pem"        # mTLS 时需要，与第 11 章产物同名
# key_file  = "client.key"

# 隧道传输方式：默认 "tcp"；服务端默认同时监听 TCP 与 UDP
# 握手失败时按 fallback_to_tcp 自动退回 TCP（显式给代理写 transport = "udp" 时该组不回退）
# transport = "udp"
# UDP 端口：留空即自动发现（服务端握手时下发，通常 7001）；仅在服务端未广播时手填
# udp_port = 7001

# ---- 代理列表 ----
# 每个 [[proxies]] 块定义一个代理
# 可以同时声明多个，类型混合

[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6022

[[proxies]]
name = "web"
type = "http"
local_ip = "127.0.0.1"
local_port = 3000
custom_domains = ["api.yourdomain.com"]

[[proxies]]
name = "secure-db"
type = "stcp"
role = "server"                # owner；visitor 端配置见第 8 章
local_ip = "127.0.0.1"
local_port = 5432
secret_key = "db-connection-secret-abc"

[[proxies]]
name = "iot-sensor"
type = "udp"
local_ip = "127.0.0.1"
local_port = 9000
remote_port = 9000

[[proxies]]
name = "p2p-camera"
type = "xtcp"
role = "server"                # owner；visitor 端配置见第 9 章
local_ip = "127.0.0.1"
local_port = 8081
secret_key = "camera-secret-key"
```

### [common] 字段说明

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `server_addr` | string | 必填 | server 地址 |
| `server_port` | u16 | `7000` | server 主端口 |
| `token` | string | 无 | 必须和 server 一致 |
| `client_id` | string | 无 | Dashboard 里显示的名字 |
| `tls_enable` | bool | `false` | 是否启用 TLS |
| `ca_file` | string | 无 | 自签证书的 CA 文件 |
| `insecure` | bool | `false` | 跳过证书验证（仅开发） |
| `cert_file` | string | 无 | mTLS 客户端证书 |
| `key_file` | string | 无 | mTLS 客户端私钥 |
| `transport` | string | `"tcp"` | 全局默认承载层 `"tcp"` / `"udp"`；代理可用 `transport` 覆盖 |
| `udp_port` | u16 | 自动发现 | 留空即从服务端握手能力自动发现（通常 7001），仅在服务端未广播时手填 |

### ProxyItem 通用字段

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `name` | string | ✅ | 代理唯一名称（同配置内不可重复） |
| `type` | string | ✅ | `"tcp"` / `"http"` / `"udp"` / `"stcp"` / `"xtcp"` / `"socks"` |
| `role` | string | 可选 | 仅 `stcp` / `xtcp`：`"server"`（默认，持有后端）或 `"visitor"`（本地监听） |
| `local_ip` | string | ✅ | owner 为 backend 地址；visitor（stcp/xtcp）与 socks 为本地监听地址 |
| `local_port` | u16 | ✅ | 对应上一条语义，不能为 0 |
| `remote_port` | u16 | 可选 | server 上监听的端口（TCP/UDP） |
| `custom_domains` | []string | HTTP 必填 | Host 域名列表 |
| `secret_key` | string | STCP/XTCP 必填 | 匹配 visitor 的密钥；socks 里作为密码 |
| `username` | string | 可选 | 仅 socks：SOCKS5 认证用户名（配置了才校验） |
| `transport` | string | 可选 | 该代理单独指定 `"udp"`（client 会额外建一条 UDP 会话，见第 12 章） |

### 断线重连机制

client 内置**指数退避 + 抖动**自动重连：

```
1s  → 2s  → 4s  → 8s  → 16s → 30s（上限）
     + [0, base/2] 随机抖动，避免惊群
```

完整重连流程：

```
会话中断（TCP 断开 / 心跳 90s 无 ack / UDP 传输失败）
        │
        ▼
按退避时间等待（1s→2s→4s…上限 30s，含随机抖动）
        │
        ▼
重新连接 :7000（transport = "udp" 时先尝试 UDP 握手）
        │
   ┌────┴──────────────────┐
 成功                     失败 / 超时（UDP 5000ms）
   │                      │
   ▼                      ▼
握手 + 重新注册所有代理      退避翻倍后再试
（拿到新的 remote_port）     鉴权失败（token 错）→ 不重连，直接退出
```

session 正常结束会重置计数器。

---

## 5. TCP 代理

### 适用场景

把内网任意 TCP 服务暴露到公网指定端口：SSH、数据库、Redis、内部 API 等。

### 工作原理

```
外部用户 ──TCP──► server:port ──yamux──► client ──TCP──► 本地服务
                 (server 端独立端口)      (client 端转发)
```

逐步数据流向：

```
 外部用户               server:remote_port             client                 本地服务
    │                         │                          │                       │
    │ ① TCP 建连               │                          │                       │
    ├────────────────────────▶│                          │                       │
    │                         │ ② 开新 yamux 流           │                       │
    │                         │    + TcpProxyRequest     │                       │
    │                         │      (target_proxy_name) │                       │
    │                         ├─────────────────────────▶│                       │
    │                         │                          │ ③ 查本地 registry      │
    │                         │                          │    → local_ip:port     │
    │                         │                          │ ④ TCP connect 后端     │
    │                         │                          ├──────────────────────▶│
    │                         │                          │                       │
    │ ⑤ 一条流 = 一个连接，纯字节 relay（无额外协议头）                                  │
    │◀═══════════════════════▶│◀════════════════════════▶│◀═════════════════════▶│
    │                         │                          │                       │
    任一端正常 EOF → 半关闭并转发反方向剩余数据；任一端出错 → 立即取消另一方向；流关闭后控制流继续
```

每个 TCP 代理在 server 上占用**一个独立监听端口**，每个外部连接对应一条独立的 yamux 流：

- 单代理并发连接上限 1024（`proxy/tcp.rs` 信号量），超出直接丢弃并打日志
- 单条隧道并发流上限 4096（yamux `set_max_num_streams`）
- 流量统计按 `(session_id, proxy)` 归属，不会在多个客户端之间串账

### 配置示例

**场景 A：暴露 SSH**

```toml
[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6022        # 固定端口
```

使用：`ssh -p 6022 user@your-server.com`

**场景 B：暴露 MySQL**

```toml
[[proxies]]
name = "mysql"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 3306
remote_port = 63306
```

使用：`mysql -h your-server.com -P 63306 -u root -p`

**场景 C：自动分配端口（不写 remote_port）**

```toml
[[proxies]]
name = "redis"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 6379
# 不写 remote_port → server 随机分配
```

client 启动日志会打印分配到的端口：
```
INFO tcp proxy registered name=redis remote_port=42178
```

### 多 TCP 代理并行

```toml
[[proxies]]
name = "ssh"
type = "tcp"
local_port = 22
remote_port = 6022

[[proxies]]
name = "mysql"
type = "tcp"
local_port = 3306
remote_port = 63306

[[proxies]]
name = "redis"
type = "tcp"
local_port = 6379
remote_port = 63790
```

三个代理分别占用 server 的 6022、63306、63790 端口。

---

## 6. HTTP / HTTPS 代理

### 适用场景

把内网 Web 服务暴露到公网，基于 **明文 HTTP 的 Host 头路由**。多个 HTTP 代理**共享 server 的 ingress 端口**（默认 8080，可用 `http_ingress_port` 修改）。

### 工作原理

```
外部 ──HTTP──► server:8080 ──peek Host──► 路由表 ──yamux──► client ──► 本地 Web
                  (共享 ingress)         (按域名匹配)
```

逐步数据流向：

```
 外部用户               server ingress (默认 8080)          client              本地 Web
    │                          │                            │                     │
    │ ① HTTP 请求               │                            │                     │
    ├─────────────────────────▶│                            │                     │
    │                          │ ② peek 前 8 KiB（10s 超时）  │                     │
    │                          │    解析 Host 头（转小写）     │                     │
    │                          │ ③ 查路由表 custom_domains    │                     │
    │                          │    未命中 → 直接回 404        │                     │
    │                          │ ④ 开新流 + TcpProxyRequest   │                     │
    │                          ├───────────────────────────▶│                     │
    │                          │                            │ ⑤ TCP connect 本地   │
    │                          │                            ├────────────────────▶│
    │                          │                            │                     │
    │ ⑥ 裸 TCP relay：HTTP 报文原样透传（peek 不消费数据，请求头继续转发）               │
    │◀════════════════════════▶│◀═══════════════════════════▶│◀═══════════════════▶│
```

> ingress 只做 Host 路由，不解析 HTTP 语义、不加 `X-Forwarded-For`；需要这些能力请在本地 Web 前面再接一层反向代理。

### 前置条件

**DNS 解析**：所有 `custom_domains` 必须 A 记录指向 server IP。

```
api.yourdomain.com    →  你的 server IP
admin.yourdomain.com  →  你的 server IP
```

### 配置示例

> **注意**：使用 HTTP 代理时，必须在 `[common]` 中配置 `client_id`。服务端会拒绝未配置 `client_id` 的 HTTP 代理注册，以防止同域名被其他客户端静默劫持。

```toml
[common]
client_id = "my-client"

# Proxy 1: API 服务
[[proxies]]
name = "api"
type = "http"
local_ip = "127.0.0.1"
local_port = 3000
custom_domains = ["api.yourdomain.com"]

# Proxy 2: Admin 后台
[[proxies]]
name = "admin"
type = "http"
local_ip = "127.0.0.1"
local_port = 8081
custom_domains = ["admin.yourdomain.com"]

# Proxy 3: 同个本地服务绑多个域名
[[proxies]]
name = "web"
type = "http"
local_ip = "127.0.0.1"
local_port = 8080
custom_domains = ["www.yourdomain.com", "yourdomain.com", "m.yourdomain.com"]
```

使用：浏览器访问 `http://api.yourdomain.com:8080`（或者把 80/443 也转发到 8080）

### 让 HTTP 代理走 80 端口

server 上 root 用户执行一次端口转发：

```bash
sudo iptables -t nat -A PREROUTING -p tcp --dport 80 -j REDIRECT --to-port 8080
sudo iptables -t nat -A PREROUTING -p tcp --dport 443 -j REDIRECT --to-port 8443
```

或者用 nginx 反代（推荐生产用）：

```nginx
server {
    listen 80;
    server_name api.yourdomain.com;
    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    }
}
```

### HTTPS / TLS 支持

Linker 的 HTTP 代理只从**明文 HTTP** 中读取 Host 头，不做 SNI 路由，也不终止或 originate TLS。因此：

- **前端 HTTPS**：在 server 前面用 nginx/Caddy 终止 TLS，再以明文 HTTP 反代到 linkerd ingress，并保留 `Host` 头
- **后端 HTTPS**：`type = "http"` 不会把明文 HTTP 转成 HTTPS；后端只监听 HTTPS 时，应改用 `type = "tcp"` 做端到端 TCP 转发
- **不要把浏览器直接指向 ingress 的 HTTPS 端口**：裸 TLS ClientHello 没有 HTTP Host 头，无法按 `custom_domains` 路由

```
浏览器 ──TLS──► Caddy/nginx ──HTTP + Host──► linkerd:8080 ──yamux──► client ──► 本地 HTTP
```

### 端口冲突说明

HTTP ingress 默认监听 **8080**，可在 server 的 `[common]` 中通过 `http_ingress_port` 修改。ingress 是在首个 HTTP proxy 注册时启动的；端口被占用时注册会失败并把原因回执给客户端，客户端随后按现有重连机制自动重试，无需人工重启。

```bash
# 检查默认端口占用（改过配置就换成实际端口）
lsof -i :8080
```

---

## 7. UDP 代理

### 适用场景

内网 UDP 服务穿透：游戏服务器、DNS、SNMP、NTP、传感器数据上报等。

### 配置示例

```toml
# 场景：把内网 DNS 暴露到公网
[[proxies]]
name = "dns"
type = "udp"
local_ip = "127.0.0.1"
local_port = 53
remote_port = 15353

# 场景：SNMP 监控
[[proxies]]
name = "snmp"
type = "udp"
local_ip = "192.168.1.50"    # 直接指定内网设备
local_port = 161
remote_port = 1161

# 场景：游戏服务器（NAT 游戏穿透）
[[proxies]]
name = "game"
type = "udp"
local_ip = "127.0.0.1"
local_port = 27015
remote_port = 27015
```

### 工作原理

```
外部 ──UDP──► server:remote_port ──yamux──► client ──UDP──► 本地服务
                 (server 维护会话表)       (client 转发)
```

逐步数据流向：

```
 外部用户            server:remote_port              client              本地 UDP 服务
    │                      │                           │                       │
    │ ① UDP datagram        │                           │                       │
    ├─────────────────────▶│                           │                       │
    │                      │ ② 查会话表 (源地址 → 流)     │                       │
    │                      │    没有 → 开新流 + UdpReq    │                       │
    │                      ├──────────────────────────▶│                       │
    │                      │ ③ 4B 大端长度前缀 + payload  │                       │
    │                      ├──────────────────────────▶│ ④ 解帧 → sendto 后端   │
    │                      │                           ├──────────────────────▶│
    │                      │                           │ ⑤ 后端回包 recvfrom     │
    │◀═════════════════════│◀══════════════════════════│◀──────────────────────│
    │                      │ ⑥ 空闲 60s 或超 1024 并发会话 → 回收该来源的流          │
```

server 用 `client_addr → yamux_stream` 映射维护会话，超时自动回收。client 端 UDP 包通过 **4 字节大端长度前缀** 封装在 yamux stream 上传输。

同一个来源地址始终复用同一条流（顺序与语义保持），**不同来源地址各自独占一条流**，互不干扰；会话表有并发上限与空闲 GC，避免伪造源地址放大。

### 注意事项

1. **remote_port 可省略**：省略时 server 自动分配 UDP 端口，并从注册事件/日志中返回实际端口；需要固定入口时显式配置
2. **NAT 设备穿透不稳定**：UDP 对 NAT 类型敏感，对称 NAT 可能丢包
3. **流量审计**：per-proxy 的 bytes 统计按 `(session, proxy)` 归属，同名 proxy 在不同会话之间互不覆盖
4. **会话上限**：单个 UDP proxy 默认并发会话上限 `udp_session_limit = 1024`，且空闲 `udp_session_idle_secs = 60` 后回收，防伪造源地址放大

---

## 8. STCP 代理（Secret TCP）

### 适用场景

**不暴露公网端口**的私密代理。只有知道 `secret_key` 的 visitor client 才能访问。适合：

- 内部数据库连接（不想暴露到公网）
- Agent 访问管理后台
- IoT 设备远程调试

### 工作原理

```
数据流向（每一跳）：

  visitor 应用
      │ ① 连接 visitor client 的本地监听端口 :15432
      ▼
  visitor client
      │ ② 开新流 + StcpReq(name, secret_key)
      ▼
  server ── ③ 按 name:secret_key 找 owner；未命中 → StcpResp(fail)，链路结束
      │ ④ 开新流 + StcpReq(name)（不再携带 secret）
      ▼
  owner client ── ⑤ 连本地后端 :5432，回 StcpResp(ok)
      │
      ▼
  owner 后端 ⇄ owner client ⇄ server relay ⇄ visitor client ⇄ visitor 应用
                              └────── ⑥ 双向 relay ──────┘
```

数据路径：`visitor 应用 → visitor client → yamux → server relay → yamux → owner client → 本地后端`

- server 只按 `name:secret_key` 找到 owner 会话，然后为**这一条连接**单独开一条 owner 流
- owner 收到 `StcpReq` 后先连本地后端，回 `StcpResp(ok)` 才开始转发；10s 内无回执则向 visitor 返回失败
- 两端都不在公网开端口，唯一入口是 server 的 yamux 主端口

### Owner 端配置（被访问方）

```toml
[common]
server_addr = "your-server.com"
server_port = 7000
token = "my-secret-token"
client_id = "db-server-01"    # 可选：便于区分 owner

[[proxies]]
name = "secret-db"
type = "stcp"
role = "server"               # 默认值；owner 侧 local_ip/local_port 是后端地址
local_ip = "127.0.0.1"
local_port = 5432
secret_key = "abc123-xYz-secret"    # 必须和 visitor 一致
```

### Visitor 端配置（访问方）

```toml
[common]
server_addr = "your-server.com"
server_port = 7000
token = "my-secret-token"
client_id = "dev-laptop"

[[proxies]]
name = "secret-db"
type = "stcp"
role = "visitor"                    # 关键：本端在 local_ip:local_port 上监听
local_ip = "127.0.0.1"
local_port = 15432                  # 本地映射端口
secret_key = "abc123-xYz-secret"    # 和 owner 一致
```

> `name` 必须与 owner 一致（server 用 `name:secret_key` 匹配），`role` 决定 `local_port` 是"后端端口"还是"本地监听端口"。不写 `role` 默认 `server`，此时 visitor 不会监听，连接会失败。

### 使用

visitor 配置好后，本地开一个监听端口（`local_port`），连接就像普通 TCP：

```bash
psql -h 127.0.0.1 -p 15432 -U root -d mydb
```

数据路径：`visitor:15432 → visitor client → yamux → server relay → yamux → owner client → 127.0.0.1:5432`

### 端口暴露说明

**STCP 不在 server 上开端口**！它完全走 yamux 中继，只有 yamux 主端口 7000 需要放行。这是 STCP 和 TCP 最大的区别。

### 多 Owner / 多 Visitor

registry key 是 `name:secret_key`：同名 + 同 secret 的 owner 重新注册会覆盖上一条（重连场景）。多个 visitor 可以同时用同一个 secret_key，server 会分别为每个 visitor 开独立 relay stream。

> 安全提示：`secret_key` 就是访问凭证，泄露等于把后端开放给持有者。请用长随机串，并配合 server 的 `token`。

---

## 9. XTCP 代理（P2P 穿透）

### 适用场景

两端都在 NAT 后面，中间没有公网服务器的 relay 延迟太高。XTCP 优先尝试 **P2P UDP 打洞**，失败自动回退到 STCP 中继模式。

### 工作原理

```
首选：P2P UDP 直连
  owner client  ⇄  （server 只协调交换两端 NAT 地址）  ⇄  visitor client
        │
        │ 打洞失败 / 超时
        ▼
兜底：STCP 中继
  owner 后端 ⇄ owner client ⇄ server relay ⇄ visitor client ⇄ visitor 应用
```

### P2P 流程（当前实现）

1. Visitor 本地连接到达 → 向 server 发 `XtcpBindReq`（独立数据流）
2. Server 给 owner / visitor 各发一次 `XtcpP2pReq`（`target_addr` 为空），两端在**同一个** UDP socket 上做 STUN，回 `XtcpP2pResp`（带 external_addr）
3. Server 交换两边的 external_addr，再发一次 `XtcpP2pReq`（带 target_addr）
4. 两端继续在同一个 socket 上打洞；visitor 作为可靠 UDP 流的**发起方**，owner 作为**接受方**，握手成功即进入 P2P 数据面
5. Visitor 用 `XtcpP2pResult` 回报结果：成功则 server 关闭协调流；失败才回退 STCP relay（**不会**并行双开数据面）

连接建立决策流程：

```
visitor 本地连接到达
        │
        ▼
visitor client ── XtcpBindReq ──▶ server（按 name + secret 找 owner）
        │
        ▼
两端各自在同一个 UDP socket 上 STUN（XtcpP2pReq / XtcpP2pResp）
        │
        ▼
server 交换两端 external_addr，再下发带 target_addr 的 XtcpP2pReq
        │
        ▼
双向打洞 + 可靠 UDP 流握手（visitor 发起 / owner 接受）
        │
   ┌────┴─────────────────┐
 成功                     失败 / 超时
   │                      │
   ▼                      ▼
XtcpP2pResult(成功)      回退 STCP relay（server 中继）
两端 UDP 直连数据面       XtcpP2pResult(失败)
server 关闭协调流        走 yamux relay：功能不降级，延迟更高
```

> 关键点：STUN 与打洞必须复用同一个 socket。另开 socket 探测到的映射端口与打洞端口不同，交换出去的公网地址无效。

### NAT 类型与打洞成功率

| Owner \ Visitor | Open | Full Cone | Restricted | Port Restricted | Symmetric |
|---|---|---|---|---|---|
| **Open** | ✅ | ✅ | ✅ | ✅ | ✅ |
| **Full Cone** | ✅ | ✅ | ✅ | ✅ | ❌ |
| **Restricted** | ✅ | ✅ | ❌ | ❌ | ❌ |
| **Port Restricted** | ✅ | ✅ | ❌ | ❌ | ❌ |
| **Symmetric** | ❌ | ❌ | ❌ | ❌ | ❌ |

> 当前 NAT 检测是简化版，只区分 `Open` / `PortRestricted` / `Blocked`。
> 能否打洞最终由可靠 UDP 流握手是否成功决定，失败会自动回退 relay，因此上表只是经验预期。

### 配置示例

**Owner 端（被访问方）**

```toml
[common]
server_addr = "your-server.com"
server_port = 7000
token = "my-secret-token"
client_id = "office-camera"

[[proxies]]
name = "camera-video"
type = "xtcp"
role = "server"
local_ip = "127.0.0.1"
local_port = 8081
secret_key = "camera-stcp-secret"
```

**Visitor 端（访问方）**

```toml
[common]
server_addr = "your-server.com"
server_port = 7000
token = "my-secret-token"
client_id = "home-laptop"

[[proxies]]
name = "camera-video"            # 必须和 owner 同名
type = "xtcp"
role = "visitor"
local_ip = "127.0.0.1"
local_port = 18081               # 本地映射端口
secret_key = "camera-stcp-secret"
```

### 使用

```bash
# 本地映射端口 18081 → 远程 8081
curl http://127.0.0.1:18081/stream
```

### 日志观察 P2P 结果

Server 日志会打印：
```
INFO xtcp: exchanging external addresses owner_ext=... visitor_ext=...
INFO xtcp: P2P established, dropping relay streams        # 打洞成功
# 或者
INFO xtcp: P2P unavailable, falling back to relay         # 打洞失败，自动回退
```

### STUN Server 列表（代码内置）

```rust
const DEFAULT_STUN_SERVERS: &[&str] = &[
    "stun.l.google.com:19302",
    "stun1.l.google.com:19302",
    "stun.miwifi.com:3478",
    "stun.chat.bilibili.com:3478",
];
```

所有都不通 → NAT 类型判为 `Blocked`，直接走 relay。

---

## 10. SOCKS5 出站代理

### 适用场景

与前面五种**内网穿透**代理方向相反 —— SOCKS5 让**本地应用通过远程 Server 出口访问公网**。典型场景：

- **公司网络限制**：只能访问内网，想通过家里 VPS 出口访问 Google/YouTube
- **地域限制**：让 Server 在海外，Client 出口流量看起来来自海外
- **安全审计**：所有出站流量通过 VPS 中转，留下完整日志
- **代理链**：本地应用 → SOCKS5 → linkerd → Server 出口 → 目标站点

### 工作原理

```
本地应用 (curl/浏览器)        client:1080 SOCKS5 listener          linker-server            公网目标
      │                                │                                │                    │
      │ ① SOCKS5 CONNECT google.com:443│                                │                    │
      ├───────────────────────────────▶│                                │                    │
      │                                │ ② 解析目标 + 认证                │                    │
      │                                │    开新 yamux 流 + SocksRequest │                    │
      │                                ├───────────────────────────────▶│                    │
      │                                │                                │ ③ 校验 socks 归属    │
      │                                │                                │    与出站策略        │
      │                                │                                │ ④ TCP connect       │
      │                                │                                ├───────────────────▶│
      │                                │◀─ ⑤ SocksResponse(success) ────│                    │
      │◀─ ⑥ SOCKS5 应答 success ────────│                                │                    │
      │                                │                                │                    │
      │◀════════════ ⑦ 双向 relay：应用 ⇄ client ⇄ yamux ⇄ server ⇄ 目标 ═══════════════════▶│
```

**和其他代理的关键区别**：

| 维度 | 其他 5 种代理 | SOCKS5 |
|---|---|---|
| 谁发起连接 | Server 收到外部请求 → 给 Client 开 stream | **Client 主动开 stream** 给 Server |
| Server 端口 | Server bind 端口等待外部请求 | Server **不 bind 端口**，只被动 accept_stream() |
| Client 监听 | Client 监听本地后端（被连接） | Client 监听 SOCKS5 端口（接收应用请求） |
| 方向 | 公网 → Server → Client → 内网 | **Client 本地应用 → Client → Server → 公网** |

server 收到 `SocksRequest` 后的校验与建连顺序：

```
SocksRequest(proxy_name, target_addr)
        │
        ▼
① 本会话是否注册过该 socks proxy
   └─ 否 → 直接丢弃请求（防止跨会话借用出口）
        │
        ▼
② 出站策略：目标地址是否命中 loopback / 私网 / 链路本地 / 组播
   ├─ 命中且不在 socks_allowed_cidrs → 拒绝，计 linkerd_socks_egress_denied_total
   └─ 命中白名单 / 公网地址 → 放行
        │
        ▼
③ TCP connect 目标（10s 超时）
        │
        ▼
④ 回 SocksResponse(success) → 双向 relay（SocksResponse 之后的字节全部原样透传）
```

### 配置示例

```toml
[common]
server_addr = "your-vps.com"
server_port = 7000
token = "my-secret-token"
tls_enable = true          # 强对抗场景建议开启 TLS

[[proxies]]
name = "outbound-proxy"
type = "socks"
local_ip = "127.0.0.1"     # SOCKS5 listener 绑定本地回环
local_port = 1080           # SOCKS5 标准端口
# username = "optional"     # 可选：配置了才校验用户名
# secret_key = "socks-pw"   # 配了就作为密码，启用 USERNAME/PASSWORD 认证；留空则 NO_AUTH
```

### 服务端出站策略（重要）

Server 对 SOCKS 请求默认执行出站管控（`[common]`）：

```toml
# 默认拒绝 loopback / 私网 / 链路本地 / 组播 / 保留地址
socks_deny_private = true
# 需要访问内网目标时显式加白名单（CIDR）
socks_allowed_cidrs = ["10.10.0.0/16", "192.168.1.10/32"]
```

此外，只有**本会话注册过 `socks` proxy** 的请求才会被执行，其它请求直接丢弃。
被拒绝的请求会计入 `linkerd_socks_egress_denied_total`。

### 使用方法

**curl**
```bash
# 标准 SOCKS5
curl --socks5 127.0.0.1:1080 https://www.google.com

# SOCKS5H (SOCKS5 解析域名，Client 侧 DNS 不泄露)
curl --socks5-hostname 127.0.0.1:1080 https://www.google.com
```

**SSH 动态转发**
```bash
# 等效 ssh -D 1080，但通过 linkerd 隧道
ssh -o ProxyCommand='nc -X 5 -x 127.0.0.1:1080 %h %p' user@target-server
```

**浏览器**
- Firefox: 设置 → 网络设置 → SOCKS Host `127.0.0.1` Port `1080`
- Chrome: 启动参数 `--proxy-server="socks5://127.0.0.1:1080"`

**Git**
```bash
git config --global http.proxy socks5h://127.0.0.1:1080
git config --global https.proxy socks5h://127.0.0.1:1080
```

**配合终端代理工具**
```bash
export ALL_PROXY=socks5://127.0.0.1:1080
export http_proxy=socks5h://127.0.0.1:1080
export https_proxy=socks5h://127.0.0.1:1080
```

### SOCKS5 协议支持

| 能力 | 说明 |
|---|---|
| 版本 | SOCKS5 (RFC 1928) |
| 命令 | CONNECT ✅（BIND / UDP ASSOCIATE 暂不支持） |
| 地址类型 | IPv4 ✅ / 域名 ✅ / IPv6 ✅ |
| 认证 | NO_AUTH ✅ / USERNAME-PASSWORD ✅（RFC 1929） |
| 并发连接 | 无上限（每个 SOCKS5 CONNECT 独立 yamux stream） |
| 连接上限 | Client 侧默认 2048（通过信号量控制） |

### 安全建议

1. **默认绑定 127.0.0.1**：SOCKS5 listener 不对外暴露，只有本机应用能访问。如果需要局域网其他设备也能用，改 `local_ip = "0.0.0.0"` 并配 `secret_key`
2. **开启 SOCKS5 认证**：`secret_key = "strong-password"`（密码），可选 `username`；防止局域网他人滥用你的代理出口
3. **别放开服务端白名单**：把 `socks_deny_private = false` 等于允许隧道内任意用户探测你服务器所在内网
3. **配合 TLS**：`tls_enable = true` 加密 Client ↔ Server 之间的 yamux 流量，防止中间人嗅探
4. **Server 出口 IP**：Server 就是代理出口，所有流量从 Server IP 出去。不要让 Server 兼做其他业务，避免安全风险

### 故障排查

| 现象 | 可能原因 | 排查 |
|---|---|---|
| SOCKS5 端口连接不上 | Client 没跑起来 / 1080 被占 | `lsof -i :1080` |
| curl 报 `Connection refused` | SOCKS5 listener 已启动但 Server 未就绪 | 检查 Client 日志 `SOCKS5 proxy listener started` |
| curl 超时 | Server `connect(target)` 超时（默认 10s） | 检查 Server 日志 `SOCKS request: connecting target` |
| 某些网站能开、某些不行 | 目标站点 block 了 Server IP / 速率限制 | 换代理 IP 或配合 User-Agent 伪装 |
| DNS 泄露 | curl 没用 --socks5-hostname | 改用 `--socks5-hostname` 或配置 SOCKS5 代理 |

---

## 11. TLS / mTLS 加密

### 自签证书生成

> **⚠️ 三个必踩坑，每个都能导致 rustls/webpki 握手失败**：
> 1. **不要用 `-config /dev/null`**：老 OpenSSL（CentOS/RHEL 系）`req -x509` 强制要求 config 有 `distinguished_name` 段，
>    空文件会报 `unable to find 'distinguished_name' in config`。改用最小临时 config 文件即可屏蔽系统默认。
> 2. **所有命令带 `-addext` / `-extfile`**：老 OpenSSL（macOS 自带）不带扩展会产出 **v1 证书**，
>    webpki 只接受 v3 → `UnsupportedCertVersion`
> 3. **extfile 必须覆盖完整扩展集**：缺 `subjectKeyIdentifier` / `authorityKeyIdentifier` 会让验链失败

**Step 0：写一个最小临时 config 文件**（只含必需字段，屏蔽系统默认 openssl.cnf 的扩展注入）

```bash
cat > /tmp/linker-ca.cnf <<'EOF'
[req]
distinguished_name = req_dn
prompt = no
x509_extensions = v3_ca

[req_dn]
CN = Linker CA

[v3_ca]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
EOF
```

```bash
# ---- 1. CA 根证书 ----
openssl req -x509 -newkey rsa:4096 -sha256 -days 3650 -nodes \
  -keyout ca.key -out ca.pem \
  -config /tmp/linker-ca.cnf

# ---- 2. Server 证书（由 CA 签发）----
# 把 SAN 换成你的 server 实际地址；IP 连接必须写 IP Address
cat > /tmp/linker-server.cnf <<'EOF'
[req]
distinguished_name = req_dn
prompt = no

[req_dn]
CN = your-server.com

[v3_ext]
subjectAltName = DNS:your-server.com,IP:38.55.124.145
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout server.key -out server.csr \
  -config /tmp/linker-server.cnf

openssl x509 -req -sha256 -days 365 \
  -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
  -out server.pem \
  -extfile /tmp/linker-server.cnf -extensions v3_ext

# ---- 3. Client 证书（mTLS 才需要，由 CA 签发）----
cat > /tmp/linker-client.cnf <<'EOF'
[req]
distinguished_name = req_dn
prompt = no

[req_dn]
CN = my-client

[v3_ext]
extendedKeyUsage = clientAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout client.key -out client.csr \
  -config /tmp/linker-client.cnf

openssl x509 -req -sha256 -days 365 \
  -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
  -out client.pem \
  -extfile /tmp/linker-client.cnf -extensions v3_ext
```

**验证生成的证书**（必须全部通过）：

```bash
# ① v3 版本（不是 v1）
openssl x509 -in server.pem -text -noout | head -3
# 应看到: Version: 3 (0x2)

# ② 无重复扩展（同一个扩展名只出现一次）
openssl x509 -in ca.pem -text -noout | grep -c "Basic Constraints"
# 应输出 1（不是 2）

# ③ CA 链完整（server 的 AKI == ca 的 SKI）
openssl x509 -in ca.pem -text -noout | grep "Subject Key Identifier" -A1
openssl x509 -in server.pem -text -noout | grep "Authority Key Identifier" -A1
# 两行的 keyid 应一致

# ④ OpenSSL 验证链通
openssl verify -CAfile ca.pem server.pem
# 应输出: server.pem: OK
```

**部署到示例配置使用的目录**：示例配置默认读 `/etc/linkerd/`，生成物在
当前目录，需要拷贝过去（Server 机器只需 ca/server，客户端证书只发到 client 机器）：

```bash
sudo install -d -m 755 /etc/linkerd
sudo install -m 644 ca.pem /etc/linkerd/ca.pem
sudo install -m 644 server.pem /etc/linkerd/server.pem
sudo install -m 600 server.key /etc/linkerd/server.key

# mTLS 时，在 client 机器上放：
sudo install -m 644 ca.pem /etc/linkerd/ca.pem
sudo install -m 644 client.pem /etc/linkerd/client.pem
sudo install -m 600 client.key /etc/linkerd/client.key
```

### Server 端 TLS

```toml
[common]
bind_addr = "0.0.0.0"
bind_port = 7000
token = "secret"
tls_only = true
cert_file = "/etc/linkerd/server.pem"
key_file  = "/etc/linkerd/server.key"
```

`tls_only = true` 后拒绝普通 TCP 连接，没有 TLS 的 client 握手会失败。

### Client 端 TLS

```toml
[common]
server_addr = "your-server.com"
server_port = 7000
token = "secret"
tls_enable = true
ca_file = "/etc/linkerd/ca.pem"    # 自签证书需要；公开证书可留空
# insecure = true                   # 仅跳过证书验证（开发）
```

### mTLS（双向证书）

Server 配置（`mtls_enable = true` **必须**同时开 `tls_only = true` 并提供 `ca_file`，否则配置校验直接报错）：
```toml
[common]
tls_only = true
mtls_enable = true
cert_file = "server.pem"
key_file  = "server.key"
ca_file   = "ca.pem"              # 用于验证 client 证书
```

Client 配置：
```toml
[common]
tls_enable = true
ca_file   = "ca.pem"
cert_file = "client.pem"
key_file  = "client.key"          # cert_file/key_file 必须成对出现
```

> 行为说明：`insecure = true` 是真正的"跳过证书校验"（使用 rustls 的 dangerous verifier），
> 不是"空信任库"；开启后 `ca_file` 会被忽略。仅限开发调试。

### 证书文件权限

```bash
chmod 600 /etc/linkerd/*.key
chown -R linkerd:linkerd /etc/linkerd/
```

---

## 12. 隧道传输方式：TCP / UDP

client ↔ server 这一段隧道支持两种底层传输：**服务端默认同时监听 7000/tcp 与 7001/udp**，
客户端逐代理选择走哪扇门；旧的"二选一"配置（`transport = "udp"`）仍然兼容。
当链路存在稳定丢包（例如跨境 12% 随机丢包）时，TCP 会被 cwnd/RTO 压到 0.5 Mbps 级别，
此时可以让部分代理走 UDP 传输层（自带选择性重传 / FEC / pacing），其余代理继续走 TCP。

> 代理类型（tcp / udp / http / stcp / xtcp / socks）与 TLS、yamux 全部不变，
> 切换只影响 client↔server 之间的承载方式。

分层关系（承载层可替换，上层无感知）：

```
 代理层    tcp / udp / http / stcp / xtcp / socks（各自逻辑互不影响）
              │
 隧道层    yamux 多路复用（控制流 + 按需数据流，并发上限 4096）
              │
 承载层    TCP（可选 TLS / mTLS）          可靠 UDP（重传 / FEC / pacing）
         服务端 :7000/tcp                  服务端 :7001/udp（端口由握手能力自动下发）
         未显式声明 / 显式 tcp               显式 udp（严格，不回退）
```

- 同一 transport 的代理共用一条会话；不同 transport 各建一条会话，互不干扰。
- 显式写 `transport = "udp"` 是**严格模式**：只要组内任一代理显式声明，该组失败即报错，
  不会静默改走 TCP（避免"以为在跑 UDP，其实跑在 TCP 上"）。
- 未显式声明时跟随 `[common] transport`，UDP 握手失败可按 `fallback_to_tcp` 回退 TCP。
- `udp_port` 留空时客户端先做一次 TCP 探测，从服务端能力清单自动发现 UDP 端口（通常 7001）；
  显式配置优先，与服务端广播不一致时日志里会有 `配置的 udp_port 与服务端广播的 UDP 端口不一致`。

### 何时该用 UDP

| 链路特征 | 建议 |
|---|---|
| 无丢包 / 丢包 < 1%（同机房、专线） | 保持 `tcp`（默认） |
| 稳定随机丢包 5%~20%，带宽充足 | 该代理写 `transport = "udp"`（可选开 FEC / pacing） |
| UDP 被运营商或防火墙阻断 | 保持 `tcp`；或把服务端 `bind_udp_port = 0` 彻底关闭 UDP |

### 配置示例

server.toml（默认即双监听，无需写 `transport`）：

```toml
[common]
bind_addr = "0.0.0.0"
bind_port = 7000           # TCP 控制端口
# bind_udp_port = 7001     # UDP 隧道端口；不写默认 7001，0 = 关闭 UDP

[transport.udp]
mtu = 1200                 # 单包 MTU，默认 1200（规避 PPPoE/VPN 的 PMTU 黑洞）
window = 4194304           # 接收窗口，默认 4 MiB
keepalive_ms = 15000       # 保活间隔
handshake_timeout_ms = 5000

[transport.udp.fec]
enabled = false            # 分组冗余，丢包链路建议 true
data_shards = 8
parity_shards = 2
adaptive = true            # 按实测丢包自适应冗余比

[transport.udp.pacing]
enabled = false            # 按交付速率限速发送，默认关闭
max_rate_mbps = 100
gain = 1.25
```

client.toml（socks 走 UDP、ssh 走 TCP，端口自动发现）：

```toml
[common]
server_addr = "1.2.3.4"
server_port = 7000
token = "your-token"
# transport = "tcp"        # 全局默认承载层
# udp_port = 7001          # 留空即自动发现

[[proxies]]
name = "office-socks"
type = "socks"
local_ip = "127.0.0.1"
local_port = 1080
transport = "udp"          # 该组单独一条 UDP 会话，严格模式

[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6022

[transport.udp]
fallback_to_tcp = true      # 非严格组失败才回退；严格组会被强制关闭
```

UDP 握手与回退流程（client 视角）：

```
启动 / 重连（该组 transport = "udp"）
        │
        ▼
udp_port：显式配置 > 握手能力自动发现 > server_port
        │
        ▼
向该端口发可靠 UDP 握手
        │
   ┌────┴──────────────────────────────┐
 成功                                  失败 / 5000ms 超时 / 被阻断
   │                                   │
   ▼                                   ▼
yamux 跑在可靠 UDP 上               严格组（代理显式写 udp）→ 直接报错，不回退
（日志 using udp transport）        非严格组且 fallback_to_tcp → 改连 TCP :server_port
   │                                   │
   ▼                                   ▼
数据面：控制流 + 各代理数据流         日志出现 udp transport failed, falling back to tcp
全部复用这一条 UDP 隧道              同时 linkerd_transport_fallback_total +1（client 进程内）
```

### 切换步骤

1. **server 端**：确认 `bind_udp_port` 不是 `0`（不写即默认 7001）→ 重启 server，
   启动日志应同时出现 `tcp listening on …:7000` 与 `udp transport listening on …:7001`
2. **放行 UDP**：云安全组 + 本机防火墙都要开 `7001/udp`（TCP 7000 保留，别删）
3. **client 端**：给需要的代理写 `transport = "udp"`（或改 `[common] transport = "udp"` 作为全局默认）
4. **端口**：`udp_port` 留空即可（自动发现）；只有服务端未广播能力时才手填
5. **确认生效**：`curl -s http://<server>:7003/metrics | grep transport_udp`，
   看到 `linkerd_transport_udp_sessions_total{role="server"}` 增加、收发字节持续增长即说明隧道走了 UDP
6. **确认没回退**：client 日志应出现 `using udp transport`，且不应出现
   `udp transport failed, falling back to tcp`

> 严格 UDP 代理不会回退：服务端关掉 UDP 时它们会直接失败并给出 UDP 相关原因，
> 排查端口是否真通，看 client 启动日志里的 `connecting via udp`，
> 以及服务端 `ss -ulnp | grep 7001` 的输出。
> `linkerd_transport_fallback_total` 是 client 进程内埋点；当前 client 不启动 Prometheus exporter，不能从 server 的 `:7003/metrics` 抓取。

### 字段说明（`[transport.udp]`）

| 字段 | 默认 | 说明 |
|---|---|---|
| `mtu` | 1200 | 单包大小，取值 576~1500 |
| `window` | 4 MiB | 接收缓冲窗口，最小 64 KiB |
| `keepalive_ms` | 15000 | 空闲保活间隔（同时维持 NAT 映射） |
| `handshake_timeout_ms` | 5000 | UDP 握手超时 |
| `fallback_to_tcp` | true | 握手失败时自动改用 TCP |
| `fec.enabled` | false | 是否开启分组冗余 |
| `fec.data_shards` / `parity_shards` | 8 / 2 | 每组数据段 / 冗余段数，要求 `parity < data` |
| `fec.adaptive` | true | 依据实测丢包率自动调整冗余比 |
| `pacing.enabled` | false | 是否开启发送节奏控制 |
| `pacing.max_rate_mbps` | 100 | 发送速率硬上限 |
| `pacing.gain` | 1.25 | 速率增益（相对交付速率估计） |

启动时校验失败会直接报错，`linkerd-server --dry-run -c server.toml` / `linkerd-client --dry-run -c client.toml` 可提前验证配置。

### 逐代理选择承载层（双会话 / 严格模式）

client 可以同时保持 TCP 与 UDP 两条（或更多）会话，按 proxy 的 `transport` 分流：

```toml
[common]
transport = "tcp"          # 默认通道（未声明 transport 的代理跟随它）
# udp_port = 7001         # 留空即自动发现

[[proxies]]
name = "rdp"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 3389
remote_port = 13389
transport = "udp"          # 严格：该代理走 UDP 会话，失败不回退 TCP

[[proxies]]
name = "ssh"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 22
remote_port = 6022         # 未声明 → 跟随全局（TCP）
```

分组与严格性语义：

| 情况 | 会话数 | 是否严格 |
|---|---|---|
| 所有代理都不写 `transport` | 1 条（全局 transport） | 否，可按 `fallback_to_tcp` 回退 |
| 全局 `udp` + 某代理显式 `udp` | 1 条 udp | 是（组内任一显式即整组严格） |
| 全局 `tcp` + 某代理显式 `udp` | 2 条（tcp + udp） | udp 组严格，tcp 组不严格 |

- 严格组会强制把 `fallback_to_tcp` 视为 false；失败时 client 直接报错，
  GUI 的代理行会标红并给出含 `udp` 的原因，CLI 日志会打印同样的原因。
- 服务端关闭 UDP（`bind_udp_port = 0`）时，严格 UDP 组在首次建链前就能判定失败，不会耗满重连次数，
  也不会留下一条偷偷跑在 TCP 上的会话。
- 代理类型 `socks` 仅支持 SOCKS5 `CONNECT`（TCP）；`transport = "udp"` 只改变隧道承载，不代表支持 UDP ASSOCIATE。
- XTCP 的 P2P 打洞使用自己的临时 UDP 端口，与本节的 `bind_udp_port` / `udp_port` 无关。

### 观测指标

Server 的 `/metrics` 只包含 **server 进程**产生的指标。下表标注了来源；client-only 指标目前用于进程内统计，不能从 server 端口抓取。

| 指标 | 来源 | 说明 |
|---|---|---|
| `linkerd_transport_udp_tx_bytes_total` / `rx_bytes_total` | server / client | UDP 隧道收发字节 |
| `linkerd_transport_udp_retransmits_total` | server / client | 重传次数（≈ 丢包量） |
| `linkerd_transport_udp_rtt_ms` | server / client | 平滑 RTT |
| `linkerd_transport_udp_loss_ratio` | server / client | 估计丢包率 |
| `linkerd_transport_udp_delivery_mbps` | server / client | 交付速率估计 |
| `linkerd_transport_fec_recovered_total` | server / client | FEC 免重传恢复的段数 |
| `linkerd_transport_udp_inflight_bytes` | server / client | 在途（已发未确认）字节数 |
| `linkerd_transport_udp_sessions_total` | server / client | UDP 会话建立次数（`role="client"/"server"`） |
| `linkerd_transport_fallback_total` | client only | UDP 失败回退 TCP 的次数；同时看 client 日志 |

### 本地实测（loopback + 丢包模拟器，release 构建）

| 场景 | 结果 |
|---|---|
| 无损、8 MiB 单流 | ≈ 29 MiB/s（245 Mbps） |
| 12% 丢包 / 170ms 单向延迟 | ≈ 10.6 Mbps（TCP 基线 ≈ 0.5 Mbps） |
| 12% 丢包 + FEC(8:2) | 约为不开 FEC 的 1.3~2.2 倍（随 RTO 相位波动） |
| 12% 丢包 + pacing(10 Mbps) | 实测 ≈ 1.8 Mbps（限速生效，按交付速率自适应） |

复现命令：

```bash
cargo test -p linkerd-transport-udp --release --test transport -- --nocapture --test-threads=1
```

### 真实链路验证方法

本地模拟数据只能证明实现正确，真实链路必须自己测一遍。按下面顺序做：

```bash
# 1) 先确认这条路径的 UDP 没被限速/封锁（在 client 机器上执行）
iperf3 -c <server-ip> -u -b 20M -R -t 30
#   Lost/Total Datagrams 就是端到端真实丢包率，与 MTR 中间跳的百分比无关

# 2) 切换 transport 后看 server 侧隧道统计
curl -s http://<server-ip>:7003/metrics | grep -E "transport_udp|fec"
#   loss_ratio     ≈ 链路真实丢包（应接近 iperf3 的结果）
#   delivery_mbps  = 当前实际吞吐
#   retransmits    = 重传量，FEC 生效后应明显下降
# 另看 client 日志：出现 "using udp transport" 才未回退 TCP

# 3) 端到端业务验证（通过任意一个代理下载大文件）
curl -o /dev/null http://<server-ip>:8080/64mb.bin -H "Host: your.domain"
```

判读标准：

| 观察 | 结论 |
|---|---|
| `delivery_mbps` 稳定在 2~10 | 正常，相对 TCP 的 0.5 Mbps 已是数倍提升 |
| `delivery_mbps` 长期 < 1 | 检查 FEC 是否开启、`mtu` 是否过大、是否被丢到拥塞队列 |
| client 日志反复出现 `falling back to tcp` | UDP 被阻断/限速，退回 `tcp` 或换线路 |
| `loss_ratio` 远高于 `iperf3` 结果 | 本机或中间设备有 UDP 限速，考虑 `pacing.max_rate_mbps` 降速 |

> **别用 MTR 的中间跳丢包率判断链路质量**。骨干路由器对 ICMP TTL-expired 有速率限制，
> 70%~97% 的中间跳丢包通常只是诊断噪音；只有「端到端 iperf3 丢包」和
> 「隧道自身 `loss_ratio`」两个数字可以作决策依据。
> 若目的机不回 ICMP，在 server 放行 `echo-request` 并放宽
> `net.ipv4.icmp_ratelimit`（1000 → 100）即可让 MTR 显示到最后一跳。

### 常见问题

| 现象 | 原因 | 处理 |
|---|---|---|
| 改完 `transport = "udp"` 没变化，日志有 `falling back to TCP` | 只改了一端 / UDP 端口没放行 | 两端都改；安全组与防火墙放行 `7000/udp` |
| UDP 模式连上但很快断开 | 中间设备对 UDP 会话有超时 | 调小 `keepalive_ms`（如 10000）保活 |
| 吞吐比 TCP 还低 | 丢包率极高（>30%）或 MTU 过大 | 开 `fec.enabled = true`；`mtu` 降到 1000 再试 |
| 开了 pacing 反而更慢 | `max_rate_mbps` 设太低 / 速率估计保守 | 提高上限或先关掉 pacing |
| 云厂商实例完全收不到 UDP | 安全组未放行或被 DDoS 防护限速 | 安全组加 UDP 规则；确认服务商 UDP 策略 |
| 与 `type = "udp"` 代理混淆 | 两者无关 | `type = "udp"` 是代理业务类型；`transport = "udp"` 是隧道承载方式，互不影响 |

### 安全与回退

- UDP 包头不参与认证，但载荷仍然跑在现有 TLS / token 握手之下；伪造包头最多造成重传或掉线
- 关闭 `transport`（即保持 `tcp`）不会绑定 UDP 端口，行为与旧版本一致
- `fallback_to_tcp = true` 时，UDP 握手失败会打 WARN 日志并自动改走 TCP

设计细节见 [UDP_TRANSPORT.md](./UDP_TRANSPORT.md)，实施与验收数据见 [UDP_TRANSPORT_PLAN.md](./UDP_TRANSPORT_PLAN.md)。

---

## 13. Dashboard & Metrics

### Dashboard 访问

默认地址：`http://<server-ip>:7002/`

| 端点 | 格式 | 说明 |
|---|---|---|
| `/` | HTML | **带图表的 Web UI**（2 秒轮询） |
| `/api/health` | JSON | 健康检查 `{"status":"ok"}` |
| `/api/status` | JSON | 全局统计（版本、连接数、流量、错误） |
| `/api/clients` | JSON | 在线客户端列表 |
| `/api/proxies` | JSON | 已注册代理列表 |

### Dashboard 页面组件

```
┌──────────────────────────────────────────────────┐
│ ◆ Linker Dashboard       v0.1.0  ● 正常         │
├─────┬─────┬─────┬─────┬─────────────────────────┤
│客户端│代理数 │入站  │出站  │握手错误                 │
│  3  │  8  │ 12MB│ 8MB │ 0                      │
├─────┴─────┴─────┴─────┴─────────────────────────┤
│ 流量趋势 (B/s)    │ 客户端数量                    │
├────────────────────┼──────────────────────────────┤
│ 在线客户端          │ 注册代理                      │
└────────────────────┴──────────────────────────────┘
```

- 每 2 秒刷新一次
- 流量速率由前端计算（后一次 total − 前一次 total / 时间差）
- 图表保留最近 60 个样本（约 2 分钟）

### Dashboard 开启 Basic Auth

```toml
[dashboard]
addr = "0.0.0.0"
port = 7002
user = "admin"
password = "admin123"
```

浏览器会弹登录框，curl 测试：
```bash
curl -u admin:admin123 http://127.0.0.1:7002/api/status
```

### Prometheus Metrics

默认地址：`http://<server-ip>:7003/metrics`

暴露的指标：

| 指标名 | 类型 | 说明 |
|---|---|---|
| `linkerd_server_clients_connected` | Gauge | 活动会话数；同一 client 的 TCP/UDP 双 transport 会话会分别计数 |
| `linkerd_handshake_errors_total` | Counter | Token 不匹配等握手错误 |
| `linkerd_relay_bytes_total` | Counter | TCP/HTTP/STCP/XTCP relay 与 SOCKS 转发的累计字节数 |
| `linkerd_xtcp_p2p_success_total` / `linkerd_xtcp_p2p_failure_total` | Counter | XTCP 打洞成功 / 失败并回退的次数 |
| `linkerd_socks_egress_denied_total` | Counter | SOCKS 出站被策略拒绝的次数 |
| `linkerd_session_idle_timeout_total` | Counter | 控制流空闲超时回收的会话数 |

> 每个 proxy 的独立流量与活跃状态请看 Dashboard `/api/proxies`；当前没有 `linkerd_proxy_bytes_total` 或 `linkerd_proxy_connections_active` 这两个 Prometheus 指标。
> `linkerd_reconnect_attempts_total`、`linkerd_reconnect_success_total` 和 `linkerd_transport_fallback_total` 是 client 进程内埋点，不会出现在 server 的 `/metrics` 中。

### Prometheus scrape 配置

```yaml
scrape_configs:
  - job_name: 'linkerd'
    static_configs:
      - targets: ['your-server.com:7003']
    scrape_interval: 15s
```

### 关闭 Dashboard 或 Metrics

```toml
[dashboard]
enabled = false

[metrics]
enabled = false
```

---

## 14. 环境变量与 .env

### 环境变量插值

配置文件里可以用 `${VAR_NAME}` 语法引用环境变量：

```toml
[common]
token = "${LINKER_TOKEN}"
server_addr = "${LINKER_SERVER:-127.0.0.1}"   # 支持默认值
```

### .env 文件自动加载

在 client.toml / server.toml **同目录**放 `.env` 文件，会被自动加载：

```bash
# .env
LINKER_TOKEN=my-production-token
LINKER_SERVER=linker.example.com
```

### 启动时注入

```bash
export LINKER_TOKEN=abc123
./linkerd-client -c client.toml
```

---

## 15. CLI 命令速查

### linkerd-server

```
linkerd-server [OPTIONS]

OPTIONS:
  -c, --config <FILE>     配置文件路径 [default: server.toml]
      --gen-config        打印示例 server.toml 并退出
      --dry-run           只加载+验证配置，不启动服务
  -V, --version           版本号
  -h, --help              帮助信息

示例:
  linkerd-server -c /etc/linkerd/server.toml
  linkerd-server --gen-config > server.toml
  linkerd-server -c server.toml --dry-run
```

### linkerd-client

```
linkerd-client [OPTIONS]

OPTIONS:
  -c, --config <FILE>     配置文件路径 [default: client.toml]
      --gen-config        打印示例 client.toml 并退出
      --dry-run           只加载+验证配置，不启动连接
  -V, --version           版本号
  -h, --help              帮助信息

示例:
  linkerd-client -c /etc/linkerd/client.toml
  linkerd-client --gen-config > client.toml
  linkerd-client -c client.toml --dry-run
```

---

## 16. 故障排查

### 常见问题速查表

| 现象 | 可能原因 | 排查命令 |
|---|---|---|
| client 握手失败 `invalid token` | token 不一致 | 检查两边 token 是否完全匹配 |
| server 日志 `Address already in use` | 端口被占 | `lsof -i :7000` |
| client 不断重连 | server 主端口不通 | `telnet server 7000` |
| HTTP 代理 404 | Host 头没匹配到 DNS | `dig api.yourdomain.com` |
| HTTP ingress 启动失败 | ingress 端口被占（默认 8080） | `lsof -i :8080`，或修改 `http_ingress_port` |
| STCP 连不上 | secret_key/name 不匹配、owner 没注册或 visitor 未设 `role = "visitor"` | Dashboard 看 clients/proxies，核对两端配置 |
| XTCP 一直 relay | NAT/防火墙导致打洞失败，或 STUN 不可达 | 日志搜 `P2P established` / `falling back to relay` |
| Dashboard 访问不了 | 绑定了 127.0.0.1 | 改 server.toml `addr = "0.0.0.0"` |
| TLS 握手失败 | 证书过期 / CN 不匹配 | `openssl x509 -in server.pem -text` |
| mTLS 握手失败 | client 证书不被 CA 签发 | 检查 ca_file |
| UDP 代理丢包严重 | NAT 类型或防火墙 | 换 TCP / 用 STCP relay |
| `transport = "udp"` 不生效 | 只改了一端 / 未放行 UDP | 看 client 是否有 `using udp transport`，并检查 server 的 `transport_udp` 指标 |
| UDP 隧道频繁回退 TCP | UDP 被阻断或限速 | 放行 `7000/udp`；日志搜 `falling back to TCP` |
| UDP 模式下吞吐低于 TCP | 丢包过高 / MTU 过大 | 开 `fec.enabled`、`mtu = 1000`，见第 12 章 |
| SOCKS5 端口连接不上 | Client 未启动 / 1080 被占 | `lsof -i :1080` |
| SOCKS5 curl 超时 | Server connect 目标超时（10s） | Server 日志搜 `SOCKS request` |
| SOCKS5 curl 立即被拒 | 认证失败，或目标被 server 出站策略拒绝 | 检查用户名/密码；私网目标需配置 `socks_allowed_cidrs` |

### 日志等级

通过 `RUST_LOG` 环境变量控制：

```bash
RUST_LOG=info    ./linkerd-server -c server.toml     # 默认
RUST_LOG=debug   ./linkerd-server -c server.toml    # 详细
RUST_LOG=trace   ./linkerd-server -c server.toml    # 最详细
RUST_LOG=warn    ./linkerd-server -c server.toml    # 只警告+错误
RUST_LOG=linkerd_proxy_http=trace ./linkerd-server  # 单独模块
```

### 查看在线代理

```bash
curl http://127.0.0.1:7002/api/proxies | jq .
curl http://127.0.0.1:7002/api/clients | jq .
```

### 手动编译检查

```bash
# 全量编译
cargo build --release

# 只编译 server
cargo build --release --bin linkerd-server

# 编译并自动复制到 bin/
cargo build --release --bin linkerd-server && \
  cp target/release/linkerd-server target/release/bin/
```

---

## 17. 协议类型对比

六种代理的数据流向一览：

```
                               入口                                出口
内网穿透（公网 → 内网）
  TCP     server:remote_port  ──yamux──▶  client  ──TCP──▶  本地后端
  UDP     server:remote_port  ──yamux──▶  client  ──UDP──▶  本地后端
  HTTP    server:8080（Host）  ──yamux──▶  client  ──TCP──▶  本地 Web
  STCP    visitor:local_port  ──yamux──▶  server relay ──yamux──▶  owner ──▶ 本地后端
  XTCP    visitor:local_port  ──P2P（失败走 relay）──▶  owner  ──▶ 本地后端

出站代理（内网 → 公网）
  SOCKS   本地应用  ──SOCKS5──▶  client:1080  ──yamux──▶  server  ──▶ 公网目标
```

| 维度 | TCP | UDP | HTTP | STCP | XTCP | **SOCKS5** |
|---|---|---|---|---|---|---|
| **方向** | 内网穿透 | 内网穿透 | 内网穿透 | 内网穿透 | 内网穿透 | **出站代理** |
| **Server 端口暴露** | 独立端口 | 独立端口 | 共享 ingress（默认 8080） | 不暴露 | 不暴露 | **不暴露** |
| **Client 端口监听** | 无 | 无 | 无 | visitor 监听 | visitor 监听 | **SOCKS5 listener** |
| **访问控制** | 无 | 无 | DNS + Host | secret_key | secret_key | NO_AUTH / 用户密码 + server 出站策略 |
| **NAT 穿透** | 依赖 server relay | 依赖 server relay | 依赖 server relay | relay 模式 | P2P 优先+relay | **Server 直接出公网** |
| **加密层** | 明/TLS | 明/TLS | 明/TLS（HTTPS 需前置终止或改用 TCP） | 明/TLS | 明/TLS + P2P UDP | **明/TLS（建议 TLS）** |
| **适用场景** | SSH/DB/通用 | DNS/游戏/SNMP | Web 应用 vhost | 私密内部服务 | 两端都在 NAT 后 | **出口代理/GEO 绕过** |
| **性能** | ⭐⭐⭐⭐⭐ | ⭐⭐⭐⭐ | ⭐⭐⭐⭐ | ⭐⭐⭐ | P2P:⭐⭐⭐⭐⭐ Relay:⭐⭐⭐ | ⭐⭐⭐⭐ |
| **配置复杂度** | 低 | 中 | 中 | 中 | 高 | **低** |
| **默认端口分配** | 可自动 | 可自动 | ingress 默认 8080，可配置 | N/A | N/A | **本地监听端口可配置（示例 1080）** |

### 选型建议

```
内网服务想暴露到公网
  ├── Web 服务  → HTTP 代理
  ├── 数据库    → TCP 代理（或 STCP 不想暴露）
  └── SSH       → TCP 代理

不想暴露端口 + 安全访问
  └── STCP（两端都有公网可达 server）

两端都在 NAT 后面 + 追求性能
  └── XTCP（P2P 优先，失败自动 relay）

本地应用想通过远程 Server 出公网
  ├── 通用代理（curl/浏览器/Git） → SOCKS5
  └── 配合 TLS 防止中间人 → SOCKS5 + tls_enable = true
```

---

## 18. 桌面客户端（GUI）

除命令行之外，Linker 还提供桌面客户端 `linkerd-client-gui`（Tauri 2 打造，macOS / Windows / Linux）。
它把「配置档管理 + 连接控制 + 流量与日志查看」放到一个窗口里，托盘常驻，不必手改 TOML。

### 安装

- **macOS**：下载 `.dmg`，拖进「应用程序」。当前安装包**未签名、未公证**，首次打开会被 Gatekeeper 拦下：
  在 Finder 里右键（或按住 Control 点击）图标 → 选择「打开」→ 再确认一次「打开」。
  之后即可正常双击启动，也可以在「系统设置 → 隐私与安全性」里点「仍要打开」。
- **Windows**：运行 `.msi` 或 `-setup.exe`，按向导安装（未签名，SmartScreen 提示时选「更多信息 → 仍要运行」）。
- **Linux**：按发行版选包 —— Debian/Ubuntu 用 `sudo dpkg -i linker_*.deb`（或 `sudo apt install ./linker_*.deb` 自动补依赖）；
  Fedora/RHEL/openSUSE 用 `sudo rpm -i linker-*.rpm`（或 `sudo dnf install ./linker-*.rpm`）；
  其他发行版给 `.AppImage` 加执行位后直接运行，无需安装。
  运行需要 `libwebkit2gtk-4.1` 与 `libayatana-appindicator3`（Debian/Ubuntu：`sudo apt install libwebkit2gtk-4.1-0 libayatana-appindicator3-1`）。

首次启动会同时出现**主窗口**和**托盘图标**；关掉窗口默认只是收进托盘，不会断开连接。

### 首次配置：向导三步

左下角「+ 新建配置」打开向导：

1. **服务器与认证**：`server_addr` / `server_port` / `token`，以及是否启用 TLS / mTLS
2. **代理**：逐个添加代理（类型、名称、本地地址、远端端口等）。选 `http` 时会多出自定义域名列表；
   `stcp` / `xtcp` 必须填 `secret_key`，并选择 owner / visitor 角色；`socks` 的认证密码可选，目标端由 Server 按出站策略访问
3. **校验与保存**：点「校验」检查必填项与本地端口占用，点「测试连接」会真实建链、握手、注册后立即断开，
   返回每个代理拿到的远端端口

保存后即成为当前配置档。也可以把现成的 `client.toml` 粘进「设置 → 配置档 → 导入此文件」，
或反过来「导出当前配置」交给 CLI 用 `linkerd-client -c <文件> --dry-run` 验证。

### 主窗口

| 页面 | 内容 |
|---|---|
| 概览 | 状态、注册代理数、累计出入站流量、近 2 分钟流量曲线、当前配置摘要、测试连接 |
| 代理 | 每个代理的本地地址 → 远端端口、注册状态、实时速率与累计流量 |
| 日志 | 分级过滤、关键字搜索、自动滚动、复制、清空（日志同时落盘到配置目录的 `app.log`，5 MB 轮转） |
| 设置 | 配置档列表（切换/编辑/导出/删除）、主题、行为开关、更新检查、版本与配置目录 |

顶部栏：左为配置档下拉框（切换即写入 `settings.json`），右为主题切换与「连接 / 断开」。
状态胶囊颜色随连接阶段变化：未连接 / 连接中 / 已连接 / 重连中 / 正在断开。

### 托盘菜单

- 状态摘要（不可点）、连接 / 断开
- 显示主窗口
- **切换配置**：子菜单里列出所有配置档，勾选当前项，点一下即切换（与主窗口下拉框双向同步）
- 关闭窗口时收进托盘（勾选）、开机自启（勾选）
- 打开配置目录…、退出 Linker

托盘图标三态：灰（未连接）、黄（连接中 / 重连中）、绿（已连接）。

### 设置项

| 设置 | 说明 |
|---|---|
| 主题 | 跟随系统 / 深色 / 浅色，写入 `settings.json`，下次启动沿用 |
| 关闭窗口时收进托盘 | 关掉则关窗即退出进程 |
| 连接状态通知 | 连接建立、意外断线正在重连、连续重连 3 次仍失败时弹系统通知（内容不含 token） |
| 开机自启 | macOS 写 LaunchAgent，Windows 写注册表 Run 项，Linux 写 `~/.config/autostart` |
| 检查更新 | 手动检查 GitHub Release；启动后也会静默检查（每天最多一次），发现新版本时设置页出现「下载并安装」 |

窗口尺寸与位置会在退出时记住，下次启动恢复。同一时刻只允许一个实例：再次双击图标会把已有窗口唤到前台。

### 数据目录

| 平台 | 路径 |
|---|---|
| macOS | `~/Library/Application Support/com.linker.client` |
| Windows | `%APPDATA%\com.linker.client` |
| Linux | `~/.config/com.linker.client` |

```
settings.json        # 主题、开关、上次配置档、窗口几何、上次检查更新时间
profiles.json        # 配置档索引（id / 显示名 / 最近使用）
profiles/<id>.toml   # 每个配置档就是一份标准 client.toml
app.log              # GUI 日志（5 MB 轮转，保留 1 份）
```

菜单「打开配置目录…」可以直接定位到此目录。

### GUI 与 CLI 的关系

两者共用 `linkerd-client` 库与同一份 `client.toml` 格式：
配置档就是 TOML 文件，GUI 只是帮你编辑；导出后 CLI 可以原样使用，CLI 用的配置也能导入 GUI。
同一份代理配置不要同时用 CLI 和 GUI 连接（本地监听端口会冲突）。

---

## 附录

### 项目文档索引

| 文档 | 路径 | 说明 |
|---|---|---|
| 设计文档 | [DESIGN.md](DESIGN.md) | 架构、协议、yamux 模型 |
| 开发手册 | [DEVELOPMENT.md](DEVELOPMENT.md) | 开发环境、测试、新增代理 |
| 编译配置 | [BUILD.md](BUILD.md) | Cargo features、交叉编译 |
| 部署指南 | [DEPLOYMENT.md](DEPLOYMENT.md) | systemd、Docker、TLS |
| 项目规范 | [PROJECT_SPEC.md](PROJECT_SPEC.md) | 代码风格、CI、规范 |
| 本文件 | [USAGE.md](USAGE.md) | 用户使用指南（当前） |

### License

Dual-licensed under **MIT** or **Apache-2.0**
