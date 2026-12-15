# Linker AI 开发规范

> 版本: v1.0  
> 最后更新: 2026-12-15

---

## 1. 前言

本规范约束 **AI 辅助开发 Linker 项目** 时的行为边界、工作模式和质量标准。目标是让 AI 生成的代码：

- **正确** — 符合 Rust 所有权、生命周期和类型系统
- **一致** — 遵循项目既有风格和约定
- **可维护** — 边界清晰、职责单一、有测试覆盖
- **安全** — 不引入已知漏洞或资源泄漏

> AI 不是"替人写代码"的工具，而是"放大你能力"的协作伙伴。所有 AI 输出的代码必须经过人工 review。

---

## 2. AI 工作模式

### 2.1 任务类型与 AI 参与度

| 任务类型 | AI 角色 | 人类角色 |
|---|---|---|
| **骨架搭建** (workspace, crate 初始化) | 生成目录结构、Cargo.toml、lib.rs 模板 | 确认结构、选依赖版本 |
| **核心逻辑实现** (proxy handler, connection manager) | 提供实现草案 + 伪代码 | 写最终代码、调试、review |
| **配置/协议定义** (TOML schema, Protobuf) | 生成 schema 草案 | 确认字段、写 build.rs |
| **测试编写** | 生成测试骨架 | 运行测试、修复、增强 |
| **bug 修复** | 分析根因、提议修复方案 | 写修复代码、验证 |
| **性能优化** | 提议优化方向、基准测试代码 | 决定是否采纳、度量效果 |
| **文档** | 生成初稿 | 校对、补充项目特定信息 |

### 2.2 Prompt 构造原则

给 AI 的指令必须明确以下信息：

```
## 上下文
- 当前文件路径
- 相关 crate 的 Cargo.toml 依赖
- 正在实现的接口/trait 签名
- 设计 spec 中的相关章节

## 任务
- 要写什么（函数 / struct / impl / test）
- 目标 crate 名称

## 约束
- 禁止使用的 API（如 lib.rs 里禁止依赖 tokio）
- 必须遵循的模式（如 Result 类型、错误处理方式）
- 代码风格（100 字符宽、rustfmt 配置）

## 输出格式
- 直接给代码片段
- 简短说明实现思路
- 列出可能的风险点
```

### 2.3 迭代流程

```
1. AI 生成第一版代码草稿
2. 人类 review：类型检查 + 所有权检查 + 风格检查
3. 编译运行：cargo check / cargo build / cargo test
4. 反馈 AI：编译错误、测试失败、改进点
5. AI 修正
6. 重复 2-5 直到通过
7. 人类做最终 review + commit
```

---

## 3. Rust 语言特有的 AI 约束

### 3.1 所有权与生命周期

AI 生成的代码必须：

- **显式标注** 复杂生命周期，不依赖编译器推断
- **禁止** 在 async fn 中返回未持有所有权的引用（除了明确标注 `'static`）
- **正确使用 `Arc<Mutex<T>>`** 共享可变状态，避免在 `.await` 点持有 lock guard
- **避免** 在 trait object `Box<dyn Trait>` 中混入非 `'static` 生命周期

**AI 常见错误清单：**

| 错误 | 正确做法 |
|---|---|
| async fn 返回 `&[u8]` 引用局部变量 | 用 `Vec<u8>` 或 `Box<[u8]>` 拥有数据 |
| 在 `MutexGuard` 持有期间 `.await` | 用 `{ let g = lock.lock().await; ... }` 块限定作用域 |
| `Box<dyn ProxyHandler>` 缺少 `Send + 'static` | 完整标注 trait bound |
| 跨 task 传递 `&mut T` | 用 `Arc<Mutex<T>>` 包装 |

### 3.2 错误处理

- **库代码** 用我们自定义的 `LinkerError`，不要用 `anyhow`
- **main 函数** 可以用 `anyhow` 简化
- **禁止** 在非测试代码中使用 `.unwrap()` / `.expect()`，除非有充分理由且加注释
- **日志 + 错误**：记录错误上下文，但返回原始错误给上层

```rust
// ✅ 正确
let stream = yamux_conn.open_stream().await.map_err(|e| {
    tracing::warn!(error = %e, "failed to open yamux stream");
    LinkerError::Yamux(e.to_string())
})?;

// ❌ 错误
let stream = yamux_conn.open_stream().await.unwrap();
```

### 3.3 异步安全

AI 生成的异步代码必须：

- **不要阻塞** async runtime：`tokio::fs` 代替 `std::fs`，`tokio::time::sleep` 代替 `std::thread::sleep`
- **用 `tokio::spawn`** 启动任务，返回 `JoinHandle` 以便跟踪
- **用 `tokio::select!`** 管理多个并行操作，特别是 shutdown 场景
- **Task 必须可取消**：在 `select!` 中监听 `CancellationToken` 或 `oneshot::Receiver`

```rust
// ✅ 正确：可取消的心跳循环
async fn heartbeat_loop(conn: Connection, mut cancel: CancellationToken) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(30)) => {
                conn.send_heartbeat().await?;
            }
        }
    }
}
```

### 3.4 Trait 对象与泛型

- **ProxyHandler 这样的 trait 必须是 `Send + 'static`** 才能作为 `Box<dyn ProxyHandler>` 存储
- **避免** 在高频路径用泛型导致代码膨胀（可以用泛型在内部、对外暴露 trait object）
- **`#[async_trait]`** 仅在确实需要时用，优先手写返回 `Pin<Box<dyn Future>>` 避免额外分配

### 3.5 Unsafe

- **默认禁止** AI 生成 unsafe 代码
- 如确需 unsafe（FFI、零拷贝优化），必须：
  1. 人类明确指示需要 unsafe
  2. AI 提供 SAFETY COMMENT 说明为什么安全
  3. 单独 PR 审核

---

## 4. 项目特有的 AI 约束

### 4.1 Crate 边界神圣不可侵犯

AI **绝对不能** 跨 crate 引入不该有的依赖：

| Crate | 禁止依赖 |
|---|---|
| `linkerd-core` | protocol, yamux, server, client, proxy-* |
| `linkerd-protocol` | tokio（只用 prost 的 Sync API） |
| `linkerd-config` | tokio（只用 serde 的 Sync API） |
| `linkerd-yamux` | proxy-*, server, client |
| `linkerd-proxy-*` | server 内部类型、client 内部类型 |

### 4.2 日志必须用 tracing

- **禁止** `println!` / `eprintln!` 出现在库代码中
- **禁止** 混用 `log` crate 和 `tracing`（只用 tracing）
- 日志字段命名用 snake_case，和 metrics tag 一致

### 4.3 Metrics 必须打点

AI 实现数据转发路径时 **必须** 在以下位置加 metrics：

- 连接建立 / 断开
- 数据转发（bytes in / bytes out）
- 代理注册 / 注销
- 重连尝试 / 成功 / 失败
- 心跳超时

```rust
metrics::counter!("linkerd_proxy_bytes_total", "direction" => "in", "proxy_type" => "tcp", "proxy_name" => &name).increment(len as u64);
```

### 4.4 配置解析后必须验证

AI 写 config 代码时，反序列化后必须有独立的验证步骤：

```rust
impl ServerConfig {
    pub fn validate(&self) -> LinkerResult<()> {
        if self.bind_port == 0 || self.bind_port > 65535 {
            return Err(LinkerError::Config(format!("invalid bind_port: {}", self.bind_port)));
        }
        Ok(())
    }
}
```

### 4.5 Secret 字段禁止日志输出

AI 写日志时 **绝对不能** 输出这些字段的原始值：
- token
- secret_key
- password
- private_key 内容

```rust
// ❌ 错误
tracing::info!(token = %cfg.token, "handshake");

// ✅ 正确
tracing::info!(token_len = cfg.token.len(), "handshake");
```

---

## 5. AI 输出后必须做的手动检查

### 5.1 编译验证

每次 AI 生成代码后，人类必须运行：

```bash
cargo check --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
```

### 5.2 所有权检查清单

- [ ] `Box<dyn Trait>` 是否有正确的 trait bound（`Send`, `Sync`, `'static`）
- [ ] `Arc` / `Mutex` 包装的共享状态是否在正确的层级
- [ ] async fn 返回类型是否可能包含悬空引用
- [ ] `&T` 和 `&mut T` 的生命周期是否足够长

### 5.3 安全性检查清单

- [ ] 没有 `.unwrap()` 或 `.expect()`（除非测试且有注释）
- [ ] 没有在 `.await` 点持有 `MutexGuard`
- [ ] 所有 tokio task 都有 join handle 或明确的 detach 理由
- [ ] yamux stream 在所有路径上都会被关闭（正常 + 错误 + panic unwind）
- [ ] 配置验证覆盖所有边界条件（空值、0、溢出、非法字符）

### 5.4 测试检查清单

- [ ] 新逻辑是否有单元测试
- [ ] 测试是否覆盖 happy path + 至少一个 error path
- [ ] 集成测试是否能在本地跑通（不依赖外部服务）

---

## 6. AI Prompt 模板库

### 6.1 新建 Proxy Crate

```
为 Linker 项目新建一个 proxy crate: linkerd-proxy-<type>

## 要做的事
1. 在 crates/linkerd-proxy-<type>/ 创建目录
2. 写 Cargo.toml，依赖 linkerd-core, linkerd-protocol
3. 写 src/lib.rs，实现 ProxyHandler trait
4. 写 src/config.rs，定义该代理的配置结构体

## 约束
- ProxyHandler trait 签名见 linkerd-core::proxy::ProxyHandler
- 错误用 LinkerError，不要用 anyhow
- 日志用 tracing，字段命名 snake_case
- 必须有 #[cfg(test)] mod tests 写基本测试骨架
- 100 字符宽，符合 rustfmt.toml
- 不要用泛型，用 trait object
```

### 6.2 修复编译错误

```
这是编译错误: [粘贴 cargo check 输出]

## 上下文
文件路径: xxx.rs
crate 名: linkerd-xxx
涉及的 trait: yyy

## 要做的事
分析根因，给出修复后的完整文件。

## 约束
- 不要改动函数签名（除非错误本身就是签名问题）
- 保持现有代码风格
- 如果是生命周期问题，优先用 Arc 包装而不是复杂生命周期标注
```

### 6.3 写单元测试

```
为 xxx 函数写单元测试

## 上下文
文件: crates/linkerd-xxx/src/yyy.rs
函数签名: [粘贴签名]
函数行为: [简述]

## 要测试的场景
1. Happy path: [输入] → [期望输出]
2. Error case 1: [输入] → [期望错误类型和消息]
3. Error case 2: ...

## 约束
- 测试名: fn test_yyy_scenario_expected()
- 用 #[tokio::test] 如果是异步的
- 不要 mock 第三方库，用真实的轻量测试对象
- 不要加外部测试依赖（如 mockito），用 cargo 标准能力
```

---

## 7. AI 禁止事项

AI **绝对不可以** 在未经人类明确指示的情况下：

| # | 禁止行为 | 原因 |
|---|---|---|
| 1 | 删除 / 重写 / 移动大量已有代码 | 可能丢失人类意图 |
| 2 | 修改 Cargo.lock 之外的依赖版本 | 版本选择由人类决定 |
| 3 | 添加 `unsafe` 代码 | 安全风险 |
| 4 | 实现 `From<&str>` 做隐式转换 | Rust 风格倾向显式 |
| 5 | 在公开 API 暴露 `tokio` 具体类型（`TcpStream` 等） | 破坏抽象边界 |
| 6 | 用 AI 生成的 unsafe transmute / pointer cast | UB 风险极高 |
| 7 | 省略错误处理直接 unwrap | 生产代码不允许 |
| 8 | 跨 crate 直接访问私有字段/函数 | 破坏模块边界 |
| 9 | 生成 patch 文件之外的二进制产物 | 仓库只存源码 |
| 10 | 猜测未确认的接口/trait 签名 | 必须先看真实定义 |

---

## 8. AI 产出的 Commit Message 格式

AI 建议 commit message 时遵循 [GIT_WORKFLOW.md](./GIT_WORKFLOW.md) 中的 Conventional Commits 规范。

**但：AI 只能"建议"commit message，最终由人类确认和调整。**

---

## 9. 已知 AI 幻觉场景

在以下场景中 AI 特别容易出错，人类需要加倍小心：

| 场景 | 典型幻觉 | 对策 |
|---|---|---|
| 异步生命周期 | 生成在 async fn 中返回局部变量引用的代码 | cargo check 第一时间拦截 |
| trait object 限制 | 忘记加 `Send + 'static` bound | clippy 会警告 |
| yamux stream 管理 | 忘记 drop stream 导致无法 accept 新 stream | 代码 review 时重点看 |
| Protobuf 枚举 | 枚举 variant 编号冲突或漏 reserved | build 时 prost 会报错 |
| 并发安全 | 在 `MutexGuard` 持有期间 await | clippy `await_holding_lock` lint |
| 跨 crate 依赖 | 引入不允许的依赖 | cargo tree 检查 + workspace 级 deny |
| 资源清理 | 忘记关闭 listener / drop task handle | 写专门的 cleanup test |
