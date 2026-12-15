# Linker Git 工作流

> 版本: v1.0  
> 最后更新: 2026-12-15

---

## 1. 分支策略

采用 **简化版 GitHub Flow**，不使用复杂的 release 分支模型。

```
main ────────────────────────────────────●───────●─────── (稳定、可随时发布)
                                          │       │
                     feature/tcp-proxy ───●───────●
                     feature/http-route ───●
                     fix/yamux-reconnect ──────●
```

### 1.1 分支命名

| 类型 | 前缀 | 示例 |
|---|---|---|
| 新功能 | `feature/` | `feature/tcp-proxy`, `feature/dashboard-api` |
| bug 修复 | `fix/` | `fix/yamux-reconnect`, `fix/config-validation` |
| 紧急热修复 | `hotfix/` | `hotfix/memory-leak-heartbeat` |
| 重构 | `refactor/` | `refactor/core-traits` |
| 文档 | `docs/` | `docs/api-readme` |
| 测试 | `test/` | `test/integration-tcp` |

### 1.2 分支规则

- **main 分支**：始终保持可编译、可测试通过。不直接 push，所有改动通过 PR 合并
- **feature 分支**：从 main 创建，完成后合并回 main。生命周期 ≤ 1 周
- **fix 分支**：同上，但关联一个 issue（bug report）
- **hotfix 分支**：从 main 创建，修复后同时合并回 main 并打 tag
- **删除分支**：PR 合并后立即删除远程和本地分支

---

## 2. Commit 规范 — Conventional Commits

所有 commit message 必须遵循 [Conventional Commits](https://www.conventionalcommits.org/) 格式。

### 2.1 格式

```
<type>(<scope>): <subject>

<body>

<footer>
```

### 2.2 Type 列表

| Type | 说明 | 示例 |
|---|---|---|
| `feat` | 新功能 | `feat(proxy-tcp): implement connect relay` |
| `fix` | Bug 修复 | `fix(yamux): prevent reconnect race condition` |
| `docs` | 文档变更 | `docs: add AI guidelines` |
| `style` | 格式调整（不影响代码逻辑） | `style: rustfmt reformat` |
| `refactor` | 重构（非新功能、非修复） | `refactor(core): extract ProxyHandler trait` |
| `perf` | 性能优化 | `perf(tcp): use zero-copy relay` |
| `test` | 添加或更新测试 | `test(proxy-http): add host routing tests` |
| `build` | 构建系统或外部依赖变更 | `build: add prost-build dependency` |
| `ci` | CI 配置变更 | `ci: add cargo clippy check` |
| `chore` | 其他杂项 | `chore: update gitignore` |
| `revert` | 回退某个 commit | `revert: revert feat(proxy-udp)` |

### 2.3 Scope 列表

Scope 对应 crate 名的简写：

| Scope | 对应 Crate |
|---|---|
| `core` | `linkerd-core` |
| `protocol` | `linkerd-protocol` |
| `config` | `linkerd-config` |
| `yamux` | `linkerd-yamux` |
| `server` | `linkerd-server` |
| `client` | `linkerd-client` |
| `proxy-tcp` | `linkerd-proxy-tcp` |
| `proxy-udp` | `linkerd-proxy-udp` |
| `proxy-http` | `linkerd-proxy-http` |
| `proxy-stcp` | `linkerd-proxy-stcp` |
| `proxy-xtcp` | `linkerd-proxy-xtcp` |
| `dashboard` | `linkerd-dashboard` |

### 2.4 Subject 规则

- 不超过 **72 个字符**
- 用 **祈使句**（"implement" 而非 "implemented" 或 "implements"）
- 不加句号
- 全小写（除 Scope 中 crate 名和代码标识符）

**正确示例：**
```
feat(proxy-tcp): implement bidirectional data relay
fix(yamux): handle reconnect race condition on startup
docs: add project specification document
refactor(core): extract Connection trait from YamuxConnection
```

**错误示例：**
```
Added TCP proxy data relay to the server   # 不是祈使句、缺 type/scope
feat:                                      # 空 subject
Fix bug.                                   # 缺 scope、加了句号
FEAT(proxy-tcp): ...                       # type 应小写
```

### 2.5 Body 规则（可选）

- 详细说明 **为什么** 做这个改动（不是"改了什么"）
- 每行不超过 80 字符
- 和 subject 之间空一行

### 2.6 Footer 规则（可选）

- 关联 issue: `Refs: #123` 或 `Closes: #456`
- 破坏性变更: `BREAKING CHANGE: 描述`

### 2.7 Commit 粒度

- 一个 commit 只做一件事
- 相关的小改动可以合并（如：加功能 + 加对应测试）
- **不要** 把不相关的改动混在一个 commit 里
- 大 feature 分支可以有多个 commit，PR 合并时 squash

---

## 3. 提交流程

### 3.1 日常开发流程

```bash
# 1. 更新 main
git checkout main
git pull origin main

# 2. 创建 feature 分支
git checkout -b feature/my-feature

# 3. 编码 + 频繁小步 commit
cargo check --workspace
git add <specific-files>        # 只 add 本次改动相关的文件
git commit -m "feat(proxy-tcp): add relay function"

# 4. 推送 + 提 PR
git push -u origin feature/my-feature
# 在 GitHub/GitLab 上创建 Pull Request
```

### 3.2 Commit 前检查清单

每个 commit 之前必须通过：

```bash
# 格式检查
cargo fmt --all --check

# Clippy 警告清零
cargo clippy --workspace --all-targets -- -D warnings

# 编译
cargo check --workspace

# 测试（至少受影响的 crate）
cargo test -p linkerd-proxy-tcp

# 不提交不该提交的文件
git status          # 确认没有 target/, .env, 临时文件
```

### 3.3 代码审查（Code Review）

PR 审查关注：

| # | 检查项 |
|---|---|
| 1 | **编译通过**：CI 绿了吗？ |
| 2 | **Crate 边界**：没有不该有的跨 crate 依赖 |
| 3 | **所有权**：Arc/Mutex 使用正确，没有生命周期问题 |
| 4 | **错误处理**：没有 unwrap/expect，错误类型正确 |
| 5 | **异步安全**：没有阻塞调用，await 点没持锁 |
| 6 | **日志**：用 tracing，字段 snake_case，没打印 secret |
| 7 | **Metrics**：关键路径有打点 |
| 8 | **测试**：新增逻辑有测试，老测试没破 |
| 9 | **风格**：rustfmt 通过，命名符合规范 |
| 10 | **安全**：输入验证、资源清理、tokio task 可取消 |

### 3.4 PR 合并规则

- **所有 CI 检查通过**（fmt, clippy, test）
- **至少 1 个 approving review**
- 合并方式：**Squash Merge**（保持 main 历史干净）
- 合并后删除远程分支

### 3.5 Squash Merge 后的 commit message

PR 标题自动成为 squash commit 的 subject。PR 描述可以作为 body。格式：

```
feat(proxy-tcp): implement TCP proxy end-to-end

- add TcpProxyHandler with server/client dual role
- implement relay() using tokio::io::copy_bidirectional
- add metrics for bytes in/out and active connections
- add integration test with local TcpListener

Closes: #42
```

---

## 4. 不要做的事

| # | 禁止 | 原因 |
|---|---|---|
| 1 | `git push -f` 到共享分支（main 或他人正在用的分支） | 覆盖他人提交 |
| 2 | 直接 `git push` 到 main | 绕过 review |
| 3 | commit `target/`, `.env`, `*.swp`, IDE 配置 | 污染仓库 |
| 4 | `git commit --amend` 已推送的 commit | 破坏他人的 clone |
| 5 | 在 feature 分支上 merge 旧的 main 多次 | 历史混乱，应该用 rebase |
| 6 | PR 包含不相关的改动（如顺手改了 README 格式） | 增加 review 负担 |

---

## 5. 紧急修复流程（Hotfix）

```bash
# 从 main 创建 hotfix 分支
git checkout main
git pull origin main
git checkout -b hotfix/describe-the-fix

# 修复 + 快速测试
# ...

git commit -m "fix(server): correct reconnect backoff calculation"
git push -u origin hotfix/describe-the-fix
# 提 PR，正常走 review 流程（紧急可以找 reviewer 快速过）

# 合并后打 tag
git checkout main
git pull
git tag -a v0.1.1 -m "hotfix: reconnect backoff fix"
git push origin v0.1.1
```

---

## 6. Tag 与版本

### 6.1 语义化版本（SemVer）

遵循 [SemVer 2.0.0](https://semver.org/)：

- **MAJOR**：破坏性 API 变更
- **MINOR**：向后兼容的新功能
- **PATCH**：向后兼容的 bug 修复

### 6.2 标签格式

```
v{MAJOR}.{MINOR}.{PATCH}       # 正式发布
v{MAJOR}.{MINOR}.{PATCH}-rc.N  # Release Candidate
```

### 6.3 版本 bump 时机

| 时机 | Bump |
|---|---|
| 第一次发布 | v0.1.0 |
| 加了新代理类型 | v0.X+1.0 (MINOR) |
| 修了 bug | v0.X.Y+1 (PATCH) |
| 重构了核心 trait | vX+1.0.0 (MAJOR，破坏性变更) |

### 6.4 Changelog

每个 release 在 GitHub Release 页面写变更日志，按 feat/fix/refactor 分类列出。

---

## 7. 常用速查

### 7.1 提交新功能

```bash
git checkout main && git pull
git checkout -b feature/<name>
# ... code ...
cargo fmt --all && cargo clippy --workspace -- -D warnings && cargo test
git add -A && git commit -m "feat(scope): description"
git push -u origin feature/<name>
```

### 7.2 同步 main 到 feature 分支（用 rebase）

```bash
git checkout feature/<name>
git fetch origin
git rebase origin/main
# 解决冲突后
git push -f origin feature/<name>
```

### 7.3 撤销最后一个 commit（保留改动）

```bash
git reset --soft HEAD~1
# 改动还在暂存区，可以重新 commit
```

### 7.4 清理已合并的本地分支

```bash
git branch --merged main | grep -v '^\*' | xargs git branch -d
```

### 7.5 写 commit message 的心智模型

> "我做了什么" → type
> "在哪个模块" → scope  
> "做了什么事" → subject（祈使句）
> "为什么做 / 怎么做的" → body

---

## 8. 与 AI 协作时的 Git 注意事项

详见 [AI_GUIDELINES.md](./AI_GUIDELINES.md)。要点：

- AI 可以 **建议** commit message，但人类必须确认
- AI 不会自动 commit，每次 commit 都由人类执行
- AI 改动较大时，人类应该拆成多个小 commit

### 8.1 AI 改动后的建议提交方式

```bash
# AI 改了 5 个文件，分布在两个 crate
# 拆成两个 commit：
git add crates/linkerd-core/
git commit -m "refactor(core): extract Connection trait"

git add crates/linkerd-yamux/
git commit -m "feat(yamux): implement Connection trait"
```
