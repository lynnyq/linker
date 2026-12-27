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

### 1.2 安装 protoc

`linkerd-protocol/build.rs` 依赖 `protoc` 把 `proto/linker.proto` 编译成 Rust 代码，**缺少 protoc 会直接编译失败**。
推荐 **3.21+**（CI 使用 25.x）。build.rs 在找不到 protoc 时也会打印同样的安装提示。

**Debian / Ubuntu**

```bash
sudo apt-get update
sudo apt-get install -y protobuf-compiler
protoc --version
```

Debian 12 自带 3.21.x，Ubuntu 22.04 自带 3.12.x，都能正常编译本项目。

**RedHat 系列（RHEL / CentOS / Rocky / AlmaLinux / Fedora）**

```bash
# Fedora、RHEL 9+：仓库自带版本足够
sudo dnf install -y protobuf-compiler

# RHEL 8 / CentOS 8 / Rocky 8 / AlmaLinux 8：EPEL 中仍是 protoc 3.5，太旧，
# 用官方 release 二进制覆盖安装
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

# 方式三：从 GitHub Releases 下载 protoc-25.3-win64.zip，解压到如 C:\protoc，
# 再把 C:\protoc\bin 加入 PATH（需重开终端生效）
protoc --version
```

验证：

```bash
protoc --version        # 例如 libprotoc 25.3
cargo build -p linkerd-protocol   # 应输出 warning: using libprotoc ...
```

> 若 `protoc` 装在了非 PATH 目录，可通过环境变量 `PROTOC=/abs/path/to/protoc` 指定（prost-build 会读取它）。
> 升级 protoc 后如果生成代码没变化，执行 `touch proto/linker.proto && cargo build -p linkerd-protocol` 强制重跑 build.rs。

### 1.3 客户端前端环境（Tauri GUI）

桌面客户端 `crates/linkerd-client-gui` 用 Tauri 2，前端是 `ui/` 下的静态 `index.html` / `styles.css` / `app.js`，
**不引入 Node.js**，所以无需安装 Node / npm / pnpm / vite，也没有前端 dev server —— tauri-cli 直接把 `ui/` 作为
`frontendDist` 加载，Windows 上 `withGlobalTauri: true` 让前端通过 `window.__TAURI__` 调后端命令。

**1) 安装 Tauri CLI**

```bash
cargo install tauri-cli --version "^2" --locked
cargo tauri --version
```

**2) 系统依赖**

| 平台 | 依赖 |
|---|---|
| **macOS** | `xcode-select --install`（Xcode Command Line Tools，提供 WebKit 与签名工具） |
| **Windows** | MSVC「使用 C++ 的桌面开发」（VS Build Tools）+ WebView2 Runtime（Win10 1803+ 需手动装，Win11 自带） |
| **Debian / Ubuntu** | `sudo apt-get install -y libwebkit2gtk-4.1-dev libayatana-appindicator3-dev librsvg2-dev libgtk-3-dev patchelf` |
| **Fedora / RHEL** | `sudo dnf install -y webkit2gtk4.1-devel libappindicator-gtk3-devel librsvg2-devel gtk3-devel patchelf` |

Ubuntu 22.04 起才有 `libwebkit2gtk-4.1`；20.04 只有 4.0，Tauri 2 无法使用。打包机还需要 `patchelf`、`file`
（deb/rpm 打包用；rpm 由 bundler 内置实现，**不需要 `rpmbuild`**）。

**3) 开发与打包**

```bash
cd crates/linkerd-client-gui
cargo tauri dev                  # 调试运行（直接读 ui/ 静态文件，没有 dev server）
cargo tauri build                # 出安装包（dmg / msi / nsis / deb / rpm / AppImage）
```

只验证能否编过（不打包）用普通 cargo 即可，CLI 无需安装：

```bash
cargo build -p linkerd-client-gui
cargo clippy -p linkerd-client-gui --all-targets -- -D warnings
```

图标、自动更新签名、三平台 CI 发布等细节见 [BUILD.md §10](BUILD.md#10-tauri-桌面客户端构建)。

### 1.4 克隆并编译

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

### 1.5 IDE 推荐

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
│   ├── linkerd-client-gui/    # Tauri 2 桌面客户端（前端为静态文件，无 Node）
│   │   ├── src/               # 后端命令、会话控制、托盘
│   │   ├── ui/                # index.html / styles.css / app.js
│   │   └── tauri.conf.json
│   │
│   └── linkerd-proxy-*/       # 各种代理独立 crate
│       └── src/lib.rs
│
└── proto/
    └── linker.proto           # 消息定义源头（编译需 protoc，见 §1.2）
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

### Q: 编译报 `protoc not found`

`linkerd-protocol/build.rs` 找不到 `protoc`。按 [§1.2 安装 protoc](#12-安装-protoc) 装好后 `cargo clean && cargo build`；
若已装但不在 PATH，用 `PROTOC=/abs/path/to/protoc cargo build` 指定。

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
