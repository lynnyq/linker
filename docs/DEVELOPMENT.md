# Linker 开发手册

> 面向贡献者的开发指南  
> 最后更新: 2026-12-16

---

## 1. 环境搭建

### 1.1 安装 Rust

```bash
# macOS / Linux
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source "$HOME/.cargo/env"

# Windows
# 下载 https://rustup.rs/ 安装包
```

项目锁定了 `rust-toolchain.toml`，首次进入仓库会自动下载对应工具链：

```toml
[toolchain]
channel = "1.100.1"
```

建议安装以下组件：

```bash
rustup component add rustfmt clippy
```

### 1.2 克隆并编译

```bash
git clone https://github.com/lynnyq/linker
cd linker

# 检查 rust-toolchain 是否生效
rustc --version  # 应显示 1.100.1

# 编译整个 workspace
cargo build

# 编译 + 运行测试
cargo test
```

### 1.3 IDE 推荐

| IDE | 插件 |
|---|---|
| **VS Code** | rust-analyzer, Error Lens, Even Better TOML |
| **JetBrains RustRover** | 内置完整支持 |
| **Vim / Neovim** | rust-tools.nvim / nvim-lspconfig |

---

## 2. 开发工作流

### 2.1 代码格式

项目根目录已有 `rustfmt.toml`：

```toml
edition = "2024"
max_width = 100
tab_spaces = 4
indent_style = "space"
wrap_comments = true
comment_width = 80
use_small_heuristics = "Max"
```

提交前格式化：

```bash
cargo fmt
```

CI 检查命令：

```bash
cargo fmt --check
```

### 2.2 Clippy

```bash
# 检查整个 workspace，包括测试代码
cargo clippy --all-targets --all-features -- -D warnings

# 只检查某个 crate
cargo clippy -p linkerd-server -- -D warnings
```

### 2.3 测试

```bash
# 运行所有测试
cargo test

# 只跑某个 crate 的测试
cargo test -p linkerd-server

# 只跑端到端集成测试
cargo test -p linkerd-server --test e2e_integration

# 运行带详细输出
cargo test -- --nocapture

# 运行被 #[ignore] 标记的慢测试
cargo test -- --ignored
```

当前测试覆盖：
- `linkerd-yamux` — yamux IO driver 开/关 stream 基础通信
- `linkerd-server` — 握手 + 心跳 + TCP relay 端到端
- `linkerd-server/tests/e2e_integration.rs` — 完整 TCP 代理链路

### 2.4 调试技巧

#### 本地起完整链路

```bash
# 终端 A — 起 server
cargo run -p linkerd-server -- --gen-config > /tmp/server.toml
# 编辑 /tmp/server.toml 设置 token 和端口
cargo run -p linkerd-server -- -c /tmp/server.toml

# 终端 B — 起 client
cargo run -p linkerd-client -- --gen-config > /tmp/client.toml
# 编辑 /tmp/client.toml 指向上面的 server
cargo run -p linkerd-client -- -c /tmp/client.toml
```

#### 日志级别

```bash
# 临时改默认级别
RUST_LOG=debug cargo run -p linkerd-server

# JSON 格式（方便接入 ELK）
RUST_LOG=debug,RUST_LOG_FORMAT=json cargo run -p linkerd-server
```

#### dry-run 验证配置

```bash
cargo run -p linkerd-server -- -c server.toml --dry-run
cargo run -p linkerd-client -- -c client.toml --dry-run
```

---

## 3. 项目结构速查

```
linker/
├── crates/
│   ├── linkerd-core/          # 公共基础设施 — 你依赖它，但不要改它的边界
│   │   ├── src/error.rs       # LinkerError enum
│   │   ├── src/tls.rs         # TLS acceptor / connector 封装
│   │   ├── src/logging.rs     # init_logging()
│   │   ├── src/metrics.rs     # init_metrics() + 指标名常量
│   │   └── src/state.rs       # DashboardState 共享状态
│   │
│   ├── linkerd-protocol/      # Protobuf 编解码
│   │   ├── build.rs           # prost-build 编译 proto/linker.proto
│   │   └── src/framed.rs      # FramedStream — 长度前缀帧
│   │
│   ├── linkerd-config/        # TOML 配置
│   │   ├── src/server.rs      # ServerConfig
│   │   ├── src/client.rs      # ClientConfig + ProxyItem
│   │   └── src/interpolate.rs # ${ENV_VAR} 插值
│   │
│   ├── linkerd-yamux/         # yamux 封装（**理解这个 crate 是整个项目的核心**）
│   │   └── src/lib.rs         # YamuxServerConnection, YamuxClientConnection, spawn_driver
│   │
│   ├── linkerd-server/        # 服务端主程序
│   │   ├── src/main.rs        # CLI + 启动流程
│   │   └── src/lib.rs         # Server, handle_session, handle_register_proxy
│   │
│   ├── linkerd-client/        # 客户端主程序
│   │   ├── src/main.rs
│   │   └── src/lib.rs         # ClientSession
│   │
│   └── linkerd-proxy-*/       # 各种代理独立 crate
│       └── src/lib.rs
│
└── proto/
    └── linker.proto           # 消息定义源头
```

---

## 4. 如何新增代理类型

以新增一个假设的 `SOCKS5` 代理为例。

### Step 1: 建 crate

```bash
cargo new --lib crates/linkerd-proxy-socks5
```

### Step 2: 加依赖

在 `crates/linkerd-proxy-socks5/Cargo.toml` 中：

```toml
[package]
name = "linkerd-proxy-socks5"
version.workspace = true
edition.workspace = true

[dependencies]
linkerd-core = { path = "../linkerd-core" }
linkerd-protocol = { path = "../linkerd-protocol" }
linkerd-yamux = { path = "../linkerd-yamux" }
linkerd-proxy-tcp = { path = "../linkerd-proxy-tcp" }  # 复用 relay
tokio = { workspace = true }
tracing = { workspace = true }
```

### Step 3: 实现代理逻辑

参考 `linkerd-proxy-http` / `linkerd-proxy-tcp` 的模式：

```rust
// crates/linkerd-proxy-socks5/src/lib.rs

use linkerd_core::{LinkerError, LinkerResult};
use linkerd_yamux::YamuxStream;
use tokio::net::TcpStream;

/// Server 端：在 yamux stream 上处理 SOCKS5 请求
pub async fn handle_server_side(yamux_stream: YamuxStream, local: TcpStream) -> LinkerResult<(u64, u64)> {
    // 1. SOCKS5 握手
    // 2. 解析目标地址
    // 3. connect 到目标（或通过 relay 转发给 client）
    // 4. relay
    linkerd_proxy_tcp::relay(yamux_stream, local).await
}
```

### Step 4: Server 侧注册入口

在 `linkerd-server/src/lib.rs` 的 `handle_register_proxy()` match 分支中加上：

```rust
"socks5" => {
    let port = setup_proxy(session_id, open_tx.clone(), req).await?;
    Ok((true, port, String::new(), String::new()))
}
```

SOCKS5 走独立端口，所以复用 `setup_proxy()` 即可。如果是不需要端口的类型（类似 STCP），就加到 registry 里而不 bind listener。

### Step 5: Client 侧处理入口

在 `linkerd-client` 的消息主循环 match 里加上：

```rust
Payload::Socks5Req(req) => {
    // 打开本地 SOCKS5 兼容 backend（或 SOCKS5 客户端）
    // 然后 relay
}
```

### Step 6: 更新 `proto/linker.proto`

新增消息类型：

```protobuf
// 必须用新 field number，不能改已存在的
Socks5ProxyRequest socks5_req = 140;
Socks5ProxyResponse socks5_resp = 141;

message Socks5ProxyRequest {
    uint64 connection_id = 1;
    string target_proxy_name = 2;
    string source_addr = 3;
}
```

重新编译 proto：

```bash
cargo build -p linkerd-protocol
# build.rs 会自动跑 prost-build
```

### Step 7: 更新依赖声明

把新 crate 加到 workspace `Cargo.toml`：

```toml
members = [
    ...,
    "crates/linkerd-proxy-socks5",
]
```

### Step 8: 写测试 + 验证

```bash
cargo build
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

---

## 5. Protobuf 消息更新

### 5.1 修改 proto 文件

源文件在 `proto/linker.proto`，格式是 proto3。

**兼容性规则（严格遵守）：**

| 操作 | 允许？ | 说明 |
|---|---|---|
| 新增字段 | ✅ | 用**新** field number，旧 client 忽略 |
| 修改字段类型 | ❌ | break backward compat |
| 修改字段编号 | ❌ | break backward compat |
| 删除字段 | ⚠️ | 用 `reserved` 声明旧编号 |

正确示例：

```protobuf
// 废弃一个字段
message OldMessage {
  reserved 5 to 10;   // 这些编号永远不再使用
  reserved "deprecated_field";
}

// 新增字段
message HandshakeRequest {
  string version = 1;
  string token = 2;
  // 以后加新字段：
  // uint32 protocol_version = 5;  ← 用新编号
}
```

### 5.2 重新生成 Rust 代码

`linkerd-protocol/build.rs` 已配置好：

```rust
fn main() {
    prost_build::compile_protos(&["proto/linker.proto"], &["proto"]).unwrap();
}
```

**不需要手动执行**，每次 `cargo build -p linkerd-protocol` 都会自动编译。
生成的代码在 `target/` 下，**不提交到 git**。

---

## 6. TLS 证书生成（本地测试用）

```bash
# 生成自签名 server 证书（本地测试用，单证书即当 CA 又当 server）
# 用最小临时 config 文件屏蔽系统默认 openssl.cnf，避免扩展重复
cat > /tmp/linker-dev.cnf <<'EOF'
[req]
distinguished_name = req_dn
prompt = no
x509_extensions = v3_ext

[req_dn]
CN = localhost

[v3_ext]
basicConstraints = CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,IP:127.0.0.1
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid:always,issuer
EOF

openssl req -x509 -newkey rsa:2048 -sha256 -days 365 -nodes \
  -keyout server.key -out server.crt \
  -config /tmp/linker-dev.cnf

# 验证：Version: 3 且 Basic Constraints 只出现一次
openssl x509 -in server.crt -text -noout | head -3
openssl x509 -in server.crt -text -noout | grep -c "Basic Constraints"   # 应输出 1

# 或者用 mkcert（更方便）
brew install mkcert
mkcert -install
mkcert localhost 127.0.0.1

# 把证书路径填到 server.toml 的 [common]
# tls_only = true
# cert_file = "localhost+2.pem"
# key_file  = "localhost+2-key.pem"
```

Client 侧：

```toml
[common]
server_addr = "127.0.0.1"
server_port = 7000
tls_enable = true
# 如果是自签名且不想校验，可在 client config 中加 insecure = true（需扩展）
```

---

## 7. Git 提交规范

### 7.1 Commit Message

遵循 Conventional Commits 格式：

```
<type>(<scope>): <subject>

<body>
```

**type：** `feat`, `fix`, `refactor`, `test`, `docs`, `build`, `ci`, `chore`

**scope：** `server`, `client`, `proto`, `yamux`, `proxy-tcp`, `config`, ...

示例：

```
feat(proxy-http): 实现基于 Host 头的 vhost 路由

- 新增 HttpRouteTableV2 共享 ingress
- 用 OnceLock 确保只启动一次 ingress listener
- 每个 HTTP proxy 通过 custom_domains 注册
```

```
fix(yamux): 开 outbound stream 后立即写数据防止 SYN 帧挂起

yamux SYN 帧本身不触发 TCP 可读事件，必须立即写入数据
推动状态机前进。在 STCP、UDP、TCP 三处 open_stream 调用点修复。
```

### 7.2 分支策略

```
main          ← 稳定版本，tag 从这里打
feature/xxx   ← 功能开发分支，合入 main 前过 CI
fix/xxx       ← bug 修复分支
```

---

## 8. 常见问题

### Q: `cargo test` 里报 "port already in use"

端口用完没有释放。检查测试是否在 `#[tokio::test]` 结束前正确 drop 了 listener / stream。

### Q: yamux 连接建立后卡住不动

99% 是忘了在 open outbound stream 后写数据！见 [DESIGN.md §3.5](DESIGN.md#35-yamux-syn-帧挂起坑重要)。

### Q: prost 生成的代码找不到

```bash
cargo clean
cargo build -p linkerd-protocol
```

### Q: 新增 proto 字段后编译报 missing variant

生成代码需要更新。`cargo build` 会自动触发 build.rs，但如果 workspace 增量编译没检测到 .proto 变化：

```bash
touch proto/linker.proto
cargo build
```

### Q: 日志看不到输出

- 检查是否调用了 `linkerd_core::init_logging()`
- 检查 `RUST_LOG` 环境变量：`RUST_LOG=debug cargo run ...`

### Q: TLS 握手失败

- Server 的 `cert_file` + `key_file` 是否都配了
- Client 的 `tls_enable = true` 是否配了
- 自签名证书：Server 的 CN/SAN 是否包含 client 连的地址（mkcert 会自动处理）

---

## 9. CI Checklist

PR 合入前必须通过：

```bash
# 1. 格式化
cargo fmt --check

# 2. Clippy
cargo clippy --all-targets --all-features -- -D warnings

# 3. 编译检查
cargo check --workspace --all-features

# 4. 测试
cargo test --workspace --all-features

# 5. Release 编译
cargo build --release
```
