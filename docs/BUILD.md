# Linker 编译配置文档

> 最后更新: 2026-12-16

---

## 1. Rust 工具链

```toml
# rust-toolchain.toml
[toolchain]
channel = "1.100.1"
```

项目锁定 Rust 1.100.1（ edition 2024 + rustls 0.26 + Tokio 1.43+ 所需特性）。

```bash
rustc --version
# rustc 1.100.1 (x86_64-apple-darwin)
```

---

## 2. Workspace Cargo Profiles

### 2.1 当前 Release Profile

```toml
# Cargo.toml (workspace 根)
[profile.release]
opt-level = 3         # 最高优化级别
lto = "thin"          # ThinLTO — 跨 crate 内联，体积显著减小
codegen-units = 1     # 单编译单元，最大化优化（牺牲编译速度）
strip = true          # 自动 strip 调试符号
```

这组设置的效果：

| 指标 | 效果 |
|---|---|
| 二进制体积 | 约 3-6MB（strip 掉符号后） |
| 运行性能 | 最优（LTO + 单 codegen unit） |
| 编译时间 | 较慢（ThinLTO + 单 codegen unit 翻倍编译时间） |

### 2.2 各 Profile 对比

| Profile | 用途 | 体积 | 速度 | 编译时间 |
|---|---|---|---|---|
| `dev`（默认） | 日常开发 | ~20-50MB | 一般 | 快 |
| `release` | 生产部署 | 3-6MB | 最优 | 较慢 |
| `release-fast` | 折中方案 | ~10MB | 好 | 快 |
| `minimal` | 极致体积（未配置，可按需新增） | ~1-2MB | 一般 | 较慢 |

### 2.3 添加自定义 Profile

在根 `Cargo.toml` 中追加：

```toml
[profile.release-fast]
inherits = "release"
lto = false
codegen-units = 16

[profile.minimal]
inherits = "release"
opt-level = "z"       # 追求最小体积
lto = true
codegen-units = 1
panic = "abort"       # 去掉 unwind 信息
```

使用：

```bash
cargo build --profile release-fast
```

---

## 3. Cargo Features

### 3.1 linkerd-server

```toml
[features]
default = []              # 默认不包含 dashboard
dashboard = ["dep:linkerd-dashboard"]  # axum Web Dashboard
full = ["dashboard"]      # 未来如果加 metrics feature，full = ["dashboard", "metrics"]
```

**三种编译方式：**

```bash
# 最轻（无 Dashboard）
cargo build --release -p linkerd-server

# 带 Dashboard
cargo build --release -p linkerd-server --features dashboard

# 全部 feature
cargo build --release -p linkerd-server --features full
```

### 3.2 linkerd-client

目前无 feature。TLS 依赖编译进 `linkerd-core`，始终可用。

### 3.3 linkerd-dashboard

```toml
[features]
default = []
```

独立 crate，被 linkerd-server 作为 optional dependency 引入。

### 3.4 未来规划

以下 feature 尚未完全 feature-gated，但设计上预留：

| Feature | 说明 |
|---|---|
| `tls` | 是否编译 TLS 相关代码（当前始终编译） |
| `metrics` | 是否编译 Prometheus exporter（当前始终编译） |
| `dashboard` | Dashboard Web UI（已实现） |
| `full` | 组合所有可选 feature |

要实现 feature-gated TLS/metrics，需要把 `linkerd-core/Cargo.toml` 中的依赖拆出去：

```toml
# 改造示例（当前还没做）
[dependencies]
thiserror = { workspace = true }
tracing = { workspace = true }
# ... 核心依赖

[features]
default = ["tls", "metrics"]
tls = ["dep:rustls", "dep:tokio-rustls"]
metrics = ["dep:metrics-exporter-prometheus"]
```

---

## 4. 编译命令速查

```bash
# ---------- 开发 ----------
cargo build                                    # dev profile，所有 crate
cargo build -p linkerd-server                  # 只编 server
cargo build -p linkerd-server -p linkerd-client  # 只编两个二进制

# ---------- Release ----------
cargo build --release
cargo build --release --all-features
cargo build --release --features dashboard

# ---------- 检查 ----------
cargo check
cargo check --workspace --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo fmt --check

# ---------- 测试 ----------
cargo test
cargo test --release                           # release 性能测试
cargo test -p linkerd-server --test e2e_integration

# ---------- 产物位置 ----------
ls target/debug/linkerd-server
ls target/release/linkerd-server
ls target/release/linkerd-client
```

---

## 5. 交叉编译

### 5.1 支持的目标平台

| 目标 | target triple | 说明 |
|---|---|---|
| Linux x86_64 | `x86_64-unknown-linux-gnu` | 主力部署平台 |
| Linux aarch64 | `aarch64-unknown-linux-gnu` | ARM 服务器（如 Graviton） |
| macOS x86_64 | `x86_64-apple-darwin` | Intel Mac |
| macOS aarch64 | `aarch64-apple-darwin` | Apple Silicon (M1/M2/M3) |
| Windows x86_64 | `x86_64-pc-windows-msvc` | Windows 10/11 |

### 5.2 本地交叉编译（macOS → Linux）

最方便的工具链是 [cross](https://github.com/cross-rs/cross)（基于 Docker）：

```bash
# 安装 cross
brew install cross

# 交叉编译 Linux x86_64
cross build --release --target x86_64-unknown-linux-gnu

# 交叉编译 Linux aarch64
cross build --release --target aarch64-unknown-linux-gnu
```

**注意：** release profile 的 `lto = "thin"` 和 `codegen-units = 1` 在交叉编译时会很慢，可改用自定义 profile：

```toml
[profile.cross]
inherits = "release"
lto = false
codegen-units = 16
strip = false   # 让目标 strip 或用 strip 命令手动处理
```

```bash
cross build --profile cross --target x86_64-unknown-linux-gnu
```

### 5.3 GitHub Actions 交叉编译

```yaml
# .github/workflows/release.yml 示例
- name: Build Linux x86_64
  uses: cross-rs/cross-toolchain-action@v1
  with:
    target: x86_64-unknown-linux-gnu
    command: build --release --features full

- name: Build Linux aarch64
  uses: cross-rs/cross-toolchain-action@v1
  with:
    target: aarch64-unknown-linux-gnu
    command: build --release --features full

- name: Build macOS universal
  run: |
    cargo build --release --target aarch64-apple-darwin
    cargo build --release --target x86_64-apple-darwin
    lipo -create \
      target/aarch64-apple-darwin/release/linkerd-server \
      target/x86_64-apple-darwin/release/linkerd-server \
      -output linkerd-server-universal
```

### 5.4 手动 target 配置（备选）

不用 cross 的纯 rustup 方式：

```bash
# 安装 target
rustup target add x86_64-unknown-linux-gnu

# 需要链接器，macOS 上可以用 Zig
brew install zig
# 配置 .cargo/config.toml
```

```toml
# .cargo/config.toml
[target.x86_64-unknown-linux-gnu]
linker = "zig"
rustflags = ["-C", "linker-flavor=gnu-cc"]
```

---

## 6. 体积优化

### 6.1 当前二进制大小

```bash
cargo build --release
ls -lh target/release/linkerd-server target/release/linkerd-client
# -rwxr-xr-x  5.2M  linkerd-server
# -rwxr-xr-x  3.8M  linkerd-client
```

### 6.2 进一步减小体积

**方法 A：panic = abort**

```toml
[profile.release]
panic = "abort"   # 去掉 unwind 信息，减小 20-40%
```

但会失去 panic 时的 stack trace。权衡：生产环境用 abort，开发环境保留默认（unwind）。

**方法 B：opt-level = "z"**

```toml
[profile.minimal]
inherits = "release"
opt-level = "z"    # 追求最小代码体积
```

**方法 C：使用 UPX 压缩**

```bash
brew install upx
upx --best --lzma target/release/linkerd-server
# 压缩后再减 40-60%，但启动时需要解压（牺牲启动速度）
```

**方法 D：feature-gate TLS/metrics**

如果某些场景不需要 TLS 或 metrics，feature-gate 后能减小几百 KB。

### 6.3 体积分析

```bash
# 查看各 crate 占比
cargo bloat --release --features full
cargo bloat --release --features full -n 20    # Top 20 大符号
cargo bloat --release --features full --crates # 按 crate 分组

# 查看 linker 引入了什么
cargo bloat --release -g -n 100
```

安装：

```bash
cargo install cargo-bloat
```

### 6.4 Rust Symbols 分析

```bash
# 看哪些函数占空间
nm --size-sort target/release/linkerd-server | tail -50

# 看 panic messages 占多少
strings target/release/linkerd-server | grep -c "panicked"
```

---

## 7. 编译速度优化

### 7.1 增量编译

Rust 默认开启增量编译。确保 `.cargo/config.toml` 没有关闭它：

```toml
[build]
incremental = true
```

### 7.2 release profile 加速

开发时不应该用 release profile。如果需要 debug 但要优化：

```bash
# 快速迭代
cargo build

# 需要性能测试时
cargo build --release
```

### 7.3 用 sccache 或 mold

**sccache** — 分布式编译缓存：

```bash
brew install sccache
# .cargo/config.toml
[build]
rustc-wrapper = "sccache"
```

**mold** — 极快链接器：

```bash
brew install mold

# macOS
# .cargo/config.toml (macOS 上 mold 不直接支持，用 lld)
# macOS 默认 ld 已经够快

# Linux
[target.x86_64-unknown-linux-gnu]
linker = "clang"
rustflags = ["-C", "link-arg=-fuse-ld=mold"]
```

### 7.4 多线程编译

cargo 默认会并行编译。可显式控制：

```bash
CARGO_BUILD_JOBS=8 cargo build --release
```

---

## 8. 依赖管理

### 8.1 查看依赖树

```bash
# 整个 workspace
cargo tree

# 某个 crate
cargo tree -p linkerd-server

# 只看最顶层依赖
cargo tree -p linkerd-server -i yamux

# 查看重复依赖
cargo tree -d
```

### 8.2 审计

```bash
cargo audit
```

### 8.3 更新依赖

```bash
cargo update                       # 更新到 Cargo.lock 允许的最新
cargo update -p tokio              # 只更新某个 crate
cargo update --dry-run             # 预览变更
```

workspace 用 `workspace.dependencies` 统一版本，各 crate 只需要：

```toml
tokio = { workspace = true }
```

这样改一处生效全项目。

---

## 9. Docker 编译（多阶段构建）

参考 [DEPLOYMENT.md](DEPLOYMENT.md) 中的 Dockerfile。

```dockerfile
# ---------- 编译阶段 ----------
FROM rust:1.100 AS builder
WORKDIR /build
COPY . .
RUN cargo build --release --features full

# ---------- 运行阶段 ----------
FROM debian:bookworm-slim
COPY --from=builder /build/target/release/linkerd-server /usr/local/bin/
EXPOSE 7000 7002 7003
CMD ["linkerd-server", "-c", "/etc/linkerd/server.toml"]
```

构建：

```bash
docker build -t linkerd-server:latest --features full .
```

---

## 10. Tauri 桌面客户端构建

GUI 在 `crates/linkerd-client-gui`：Tauri 2 + 静态 HTML/CSS/JS，**不引入 Node**，前端文件就是 `ui/` 下三件套。

### 10.1 一次性准备

```bash
# 打包、生成图标、生成更新签名密钥都需要它
cargo install tauri-cli --version "^2" --locked
cargo tauri --version
```

macOS 还需 `xcode-select --install`。

### 10.2 开发与打包

tauri-cli 会就近找 `tauri.conf.json`，所以要先进入 crate 目录：

```bash
cd crates/linkerd-client-gui

cargo tauri dev      # 调试运行（直接读 ui/ 静态文件，没有 dev server）
cargo tauri build    # 出安装包
```

产物在 workspace 根目录的 `target/release/bundle/`：

```
bundle/dmg/Linker_0.1.0_aarch64.dmg        # macOS
bundle/msi/Linker_0.1.0_x64_en-US.msi      # Windows
bundle/nsis/Linker_0.1.0_x64-setup.exe
bundle/deb/linker_0.1.0_amd64.deb          # Linux
bundle/rpm/linker-0.1.0-1.x86_64.rpm
bundle/appimage/linker_0.1.0_amd64.AppImage
```

Linux 上 `bundle.targets: "all"` 默认还会出 pacman 包；CI 里显式指定 `--bundles deb,rpm,appimage`，
少一个没人用的包。rpm 由 bundler 内置的 rpm crate 直接拼装，**不需要装 `rpmbuild`**，
也不依赖 rpm 系发行版的环境。

只想快速验证能否编过，用普通 cargo 命令即可：

```bash
cargo build -p linkerd-client-gui
cargo clippy -p linkerd-client-gui --all-targets -- -D warnings
```

### 10.3 图标

```bash
cd crates/linkerd-client-gui
cargo tauri icon icons/icon.png
```

会生成 `icon.icns`、`icon.ico`、各尺寸 `*x*.png` 与 Windows Store 用的 `Square*Logo.png`。
托盘三态图标 `icons/tray-{idle,ok,warn}.png` 是独立小图（16 像素级），不参与 `tauri icon` 生成，改设计时手工替换。

### 10.4 Linux 依赖

打包机需要：

```bash
sudo apt-get install -y \
  libwebkit2gtk-4.1-dev \
  libayatana-appindicator3-dev \
  librsvg2-dev \
  libgtk-3-dev \
  patchelf
```

Ubuntu 22.04 才有 `libwebkit2gtk-4.1`；20.04 只有 4.0，Tauri 2 无法使用。

### 10.5 自动更新签名

更新包必须签名，客户端用内置公钥校验：

```bash
cargo tauri signer generate -w ~/.tauri/linker.key
```

- 输出的**公钥**写进 `tauri.conf.json` → `plugins.updater.pubkey`
- **私钥** `~/.tauri/linker.key` 不要入库；CI 里放 secrets：
  `TAURI_SIGNING_PRIVATE_KEY`（私钥文件内容）、`TAURI_SIGNING_PRIVATE_KEY_PASSWORD`
- `bundle.createUpdaterArtifacts: true` 才会额外产出 `*.sig` 与 `latest.json`
- 更新端点：`https://github.com/lynnyq/linker/releases/latest/download/latest.json`

本地没有私钥时也能正常开发，只是打不出可用的签名产物（更新检查会报签名相关错误）。

### 10.6 CI 三平台发布

[.github/workflows/release.yml](../.github/workflows/release.yml)：推送 `v*` tag 触发，matrix 覆盖
`macos-14`（aarch64 + x86_64）、`windows-latest`、`ubuntu-22.04`，由 `tauri-apps/tauri-action@v0`
构建并把安装包、`.sig`、`latest.json` 一起发到 **draft Release**，人工检查后发布。

首次打 tag 前先确认仓库 secrets 已配置好签名私钥，否则更新产物不可用。

### 10.7 macOS 未签名包

本地 `cargo tauri build` 没有开发者证书，dmg 里的 `.app` 是未签名/未公证的：拷到其他机器后需要
右键「打开」或在「系统设置 → 隐私与安全性」里放行。要免掉这一步，得配置 Apple Developer ID 证书并公证：

```bash
export APPLE_CERTIFICATE="<base64 p12>"
export APPLE_CERTIFICATE_PASSWORD="..."
export APPLE_SIGNING_IDENTITY="Developer ID Application: ..."
export APPLE_ID="..." APPLE_PASSWORD="..." APPLE_TEAM_ID="..."
cargo tauri build
```

---

## 11. 完整编译 Checklist

Release 构建前检查：

```bash
# 1. 格式化
cargo fmt --check

# 2. Clippy（最严格）
cargo clippy --all-targets --all-features -- -D warnings

# 3. 所有测试通过
cargo test --workspace

# 4. 依赖审计
cargo audit

# 5. Release 编译
cargo build --release --features full

# 6. 产物大小
ls -lh target/release/linkerd-server target/release/linkerd-client

# 7. 快速 smoke test
./target/release/linkerd-server --gen-config > /dev/null
./target/release/linkerd-client --gen-config > /dev/null
```
