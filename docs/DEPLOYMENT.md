# Linker 生产部署文档

> 最后更新: 2026-12-16

---

## 1. 前置准备

### 1.1 服务器要求

| 组件 | Server 最低配置 | Server 推荐 | Client |
|---|---|---|---|
| CPU | 1 vCPU | 2 vCPU | 任意 |
| 内存 | 512 MB | 1 GB | 任意 |
| 磁盘 | 50 MB | 1 GB（存日志） | 10 MB |
| 系统 | Linux kernel 4.15+ | Ubuntu 22.04 LTS | Linux / macOS / Windows |
| 网络 | 公网 IP + 固定端口 | 公网 VPS | 能访问公网即可 |

### 1.2 编译 Release 二进制

参考 [BUILD.md](BUILD.md)，最终产物：

```bash
cargo build --release --features full
# 产物:
# target/release/linkerd-server   ← 服务端
# target/release/linkerd-client   ← 客户端
```

把二进制传到服务器：

```bash
scp target/release/linkerd-server user@vps:/usr/local/bin/
scp target/release/linkerd-client user@client-host:/usr/local/bin/
```

### 1.3 生成生产配置

```bash
linkerd-server --gen-config > /etc/linkerd/server.toml
linkerd-client --gen-config > /etc/linkerd/client.toml
```

然后编辑配置文件。**生产环境必须：**

- 设置 `token`（强随机字符串，至少 32 字符）
- Dashboard 配 `user` + `password` 开启 Basic Auth
- Metrics 默认开启，绑 `127.0.0.1` 即可（只让本机 Prometheus 访问）

---

## 2. systemd 服务（Linux 推荐）

### 2.1 linkerd-server.service

```ini
# /etc/systemd/system/linkerd-server.service
[Unit]
Description=Linker Server (frps replacement)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/local/bin/linkerd-server -c /etc/linkerd/server.toml
Restart=on-failure
RestartSec=5s

# 如果用了 .env 文件，改成 /etc/linkerd/.env
EnvironmentFile=/etc/linkerd/.env

# 资源限制
LimitNOFILE=65536         # 提高 FD 限制（每个 client 占几条连接）
LimitNPROC=4096

# 安全加固
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
ReadWritePaths=/var/log/linkerd

# 用户（先创建 linkerd 用户）
User=linkerd
Group=linkerd

[Install]
WantedBy=multi-user.target
```

### 2.2 创建专用用户

```bash
useradd --system --home /var/lib/linkerd --shell /usr/sbin/nologin linkerd

# 创建目录并赋权
mkdir -p /etc/linkerd /var/log/linkerd
chown -R linkerd:linkerd /etc/linkerd /var/log/linkerd

# 把二进制权限收紧
chown root:linkerd /usr/local/bin/linkerd-server
chmod 755 /usr/local/bin/linkerd-server

# 配置文件只让 linkerd 用户读
chown linkerd:linkerd /etc/linkerd/server.toml
chmod 640 /etc/linkerd/server.toml
```

### 2.3 .env 文件（存敏感配置）

```bash
# /etc/linkerd/.env
LINKER_TOKEN=your-strong-random-token-here
DASHBOARD_PASSWORD=another-strong-password
STCP_KEY=your-stcp-secret
XTCP_KEY=your-xtcp-secret
```

```bash
chown linkerd:linkerd /etc/linkerd/.env
chmod 600 /etc/linkerd/.env    # 严格权限！
```

### 2.4 启停

```bash
systemctl daemon-reload
systemctl enable linkerd-server    # 开机自启
systemctl start linkerd-server
systemctl status linkerd-server
systemctl stop linkerd-server

# 看日志
journalctl -u linkerd-server -f
journalctl -u linkerd-server --since "1 hour ago"
```

### 2.5 linkerd-client.service

Client 端类似：

```ini
# /etc/systemd/system/linkerd-client.service
[Unit]
Description=Linker Client (frpc replacement)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/local/bin/linkerd-client -c /etc/linkerd/client.toml
Restart=on-failure
RestartSec=10s
EnvironmentFile=/etc/linkerd/.env
LimitNOFILE=65536
User=linkerd
Group=linkerd
# ... 其余安全选项同上

[Install]
WantedBy=multi-user.target
```

---

## 3. Docker 部署

### 3.1 Dockerfile

```dockerfile
# ===== 编译阶段 =====
FROM rust:1.100 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
COPY proto ./proto
COPY rustfmt.toml ./

RUN cargo build --release --features full

# ===== 运行阶段（最小基础镜像）=====
FROM debian:bookworm-slim

# 时区 + TLS CA
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates tini && \
    rm -rf /var/lib/apt/lists/*

RUN useradd --system --home /var/lib/linkerd --shell /usr/sbin/nologin linkerd

COPY --from=builder /build/target/release/linkerd-server /usr/local/bin/linkerd-server
COPY --from=builder /build/target/release/linkerd-client /usr/local/bin/linkerd-client

RUN chmod +x /usr/local/bin/linkerd-*

EXPOSE 7000 7002 7003

ENTRYPOINT ["/usr/bin/tini", "--"]
USER linkerd
CMD ["linkerd-server", "-c", "/etc/linkerd/server.toml"]
```

### 3.2 构建镜像

```bash
docker build -t linkerd:latest .
docker build --target builder -t linkerd-builder:latest .
```

### 3.3 docker-compose

```yaml
# docker-compose.yml
services:
  linkerd-server:
    image: linkerd:latest
    container_name: linkerd-server
    restart: unless-stopped
    user: "1000:1000"
    ports:
      - "7000:7000"       # 控制端口
      - "6000-6100:6000-6100"  # TCP 代理端口范围（按需开放）
      - "8080:8080"       # HTTP ingress（按需开放）
    volumes:
      - ./server.toml:/etc/linkerd/server.toml:ro
      - ./.env:/etc/linkerd/.env:ro
    environment:
      - LINKER_TOKEN=${LINKER_TOKEN}
      - DASHBOARD_PASSWORD=${DASHBOARD_PASSWORD}
    command: ["linkerd-server", "-c", "/etc/linkerd/server.toml"]
    # 如果 TLS 证书也要挂载：
    # volumes:
    #   - ./certs:/etc/linkerd/certs:ro
    read_only: true       # 根文件系统只读，安全加固
    tmpfs:
      - /tmp
    security_opt:
      - no-new-privileges:true
    cap_drop:
      - ALL
```

### 3.4 运行

```bash
docker compose up -d
docker compose logs -f linkerd-server
docker compose ps
docker compose restart linkerd-server
```

### 3.5 快速 smoke test

```bash
docker exec linkerd-server linkerd-server --dry-run -c /etc/linkerd/server.toml
```

---

## 4. TLS 证书部署

### 4.1 方案 A：Let's Encrypt（推荐）

前提：域名 `linker.yourdomain.com` 解析到你的公网 VPS。

```bash
apt-get install certbot
certbot certonly --standalone -d linker.yourdomain.com
```

证书位置：

```
/etc/letsencrypt/live/linker.yourdomain.com/
├── fullchain.pem     ← server.toml cert_file
└── privkey.pem       ← server.toml key_file
```

**server.toml 配置：**

```toml
[common]
bind_addr = "0.0.0.0"
bind_port = 7000
token = "${LINKER_TOKEN}"
tls_only = true
cert_file = "/etc/letsencrypt/live/linker.yourdomain.com/fullchain.pem"
key_file  = "/etc/letsencrypt/live/linker.yourdomain.com/privkey.pem"
```

**自动续期（certbot 已内置 systemd timer）：**

```bash
certbot renew --dry-run   # 测试续期
systemctl list-timers | grep certbot    # 确认定时器在跑
```

续期后需要重启 linkerd-server。当前 TLS acceptor 在启动时构建，不会自动热加载磁盘上的新证书：

```bash
# certbot renew 成功后自动 reload
# 用 certbot 的 --deploy-hook
certbot renew --deploy-hook "systemctl restart linkerd-server"
```

### 4.2 方案 B：自签名证书（内网测试）

```bash
# 生成
openssl req -x509 -newkey rsa:4096 -sha256 -days 3650 -nodes \
  -keyout server.key -out server.crt \
  -subj "/CN=linker.local" \
  -addext "subjectAltName=DNS:linker.local,IP:192.168.1.100"

# client 端把 server.crt（或签发它的 CA）配置为 ca_file
# 仅限开发测试也可设置 tls_enable = true + insecure = true；这会跳过全部证书校验，生产禁用
```

### 4.3 方案 C：mTLS 双向认证

如果安全要求高，要求每个 client 也提供证书：

```bash
# 1. 创建 CA
openssl req -x509 -newkey rsa:4096 -sha256 -days 3650 -nodes \
  -keyout ca.key -out ca.crt -subj "/CN=Linker CA"

# 2. Server 证书（由 CA 签发）
openssl req -new -keyout server.key -out server.csr -subj "/CN=linker.yourdomain.com"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 825 -sha256

# 3. Client 证书（每个 client 一份）
openssl req -new -keyout client.key -out client.csr -subj "/CN=client-001"
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 825 -sha256
```

**server.toml：**

```toml
tls_only = true
cert_file = "/etc/linkerd/certs/server.crt"
key_file  = "/etc/linkerd/certs/server.key"
ca_file   = "/etc/linkerd/certs/ca.crt"     # 验证 client 证书
mtls_enable = true
```

**client.toml：**

```toml
tls_enable = true
ca_file   = "/etc/linkerd/certs/ca.crt"
cert_file = "/etc/linkerd/certs/client.crt"
key_file  = "/etc/linkerd/certs/client.key"
```

### 4.4 证书权限

```bash
chown -R linkerd:linkerd /etc/linkerd/certs
chmod 600 /etc/linkerd/certs/*.key
chmod 644 /etc/linkerd/certs/*.crt
```

---

## 5. 防火墙与安全组

### 5.1 Server 需要开放的端口

| 端口 | 协议 | 说明 | 是否必须 |
|---|---|---|---|
| 7000 | TCP | 控制端口（client 连入） | ✅ 必须 |
| 7000（或 `bind_udp_port`） | UDP | 仅 `transport = "udp"` 的隧道入口；XTCP 打洞不使用 server 固定端口 | 按需 |
| 6000-6100 | TCP/UDP | 代理暴露端口范围（按实际协议开放） | 按需 |
| 8080（可配置） | TCP | HTTP ingress（如用 HTTP 代理） | 按需 |
| 7002 | TCP | Dashboard（建议只绑 127.0.0.1 + SSH tunnel） | 不建议直接公网 |
| 7003 | TCP | Metrics（只绑 127.0.0.1 让本机 Prometheus 拉） | 不建议公网 |

### 5.2 UFW 示例（Ubuntu）

```bash
# 默认拒绝入站，允许出站
ufw default deny incoming
ufw default allow outgoing

# SSH
ufw allow 22/tcp

# Linker 控制端口
ufw allow 7000/tcp

# TCP 代理端口范围（按需）
ufw allow 6000:6100/tcp
# UDP 代理使用相同范围时另行放行（按需）
# ufw allow 6000:6100/udp
# UDP 隧道传输（仅 transport = "udp"）
# ufw allow 7000/udp

# HTTP ingress（默认 8080；修改 http_ingress_port 后需同步调整）
ufw allow 8080/tcp

# 启用
ufw enable
ufw status verbose
```

### 5.3 AWS Security Group

入站规则：

| 类型 | 协议 | 端口范围 | 来源 |
|---|---|---|---|
| SSH | TCP | 22 | 你的 IP |
| Linker | TCP | 7000 | 0.0.0.0/0（或 client IP 范围） |
| TCP Proxies | TCP | 6000-6100 | 0.0.0.0/0 |

### 5.4 Dashboard 安全

**不要把 Dashboard 端口暴露到公网。** 推荐访问方式：

```bash
# 方法 1：SSH 隧道（最安全）
ssh -L 7002:127.0.0.1:7002 user@vps
# 然后浏览器访问 http://localhost:7002

# 方法 2：Dashboard 配 user + password + 内网端口
[dashboard]
addr = "0.0.0.0"
port = 7002
user = "admin"
password = "${DASHBOARD_PASSWORD}"
# 然后前面套 nginx basic auth（双重保险）
```

---

## 6. 日志

### 6.1 日志格式

默认人类可读，适合 `journalctl` / Docker logs：

```bash
RUST_LOG=info linkerd-server -c server.toml
```

JSON 格式（接入 ELK / Loki）：

```bash
RUST_LOG=info,RUST_LOG_FORMAT=json linkerd-server -c server.toml
```

### 6.2 日志级别

| 级别 | 适用场景 |
|---|---|
| `info` | 生产默认，记录启动/连接/关键事件 |
| `debug` | 排查问题，记录每个代理注册详情 |
| `trace` | 极限调试，字节级转发日志（会刷屏） |
| `warn` | 可恢复异常（重连中、心跳超时） |
| `error` | 不可恢复错误（listener 崩溃、yamux 连接彻底断开） |

```bash
# 临时改级别（不改代码重启就行）
RUST_LOG=debug systemctl restart linkerd-server
# 或用 systemd 的方式
systemctl edit linkerd-server
# 在 [Service] 段加 Environment="RUST_LOG=debug"
```

### 6.3 journalctl 常用命令

```bash
# 实时看
journalctl -u linkerd-server -f

# 最近 1 小时
journalctl -u linkerd-server --since "1 hour ago"

# 只看 error 和以上
journalctl -u linkerd-server -p err..alert

# 导出到文件
journalctl -u linkerd-server --since today > /var/log/linkerd.log
```

### 6.4 Docker 日志

```bash
docker logs -f linkerd-server
docker logs -f --tail 1000 linkerd-server
```

### 6.5 日志轮转

journald 自动轮转，不用额外配置。如果把日志写到文件，用 logrotate：

```
# /etc/logrotate.d/linkerd
/var/log/linkerd/*.log {
    daily
    rotate 30
    compress
    delaycompress
    missingok
    notifempty
    create 0640 linkerd linkerd
}
```

---

## 7. 监控（Prometheus + Grafana）

### 7.1 Prometheus 抓取配置

linkerd-server 已内置 `metrics-exporter-prometheus`，默认监听 `0.0.0.0:7003`。生产环境建议只对可信监控网开放；以下本机抓取示例先将接口绑定到回环地址：

```toml
[metrics]
enabled = true
addr = "127.0.0.1"
port = 7003
```

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'linkerd-server'
    static_configs:
      - targets: ['127.0.0.1:7003']
    scrape_interval: 15s
```

如果 Prometheus 在另一台机器，Metrics 端口就**不能绑 127.0.0.1**：

```toml
[metrics]
enabled = true
addr = "0.0.0.0"     # 让 Prometheus 能抓到
port = 7003
```

### 7.2 关键 Metrics

| 指标 | 类型 | 含义 |
|---|---|---|
| `linkerd_server_clients_connected` | Gauge | 当前活动会话数（同一 client 的双 transport 会话分别计数） |
| `linkerd_handshake_errors_total` | Counter | 握手失败次数（认证失败） |
| `linkerd_relay_bytes_total` | Counter | TCP/HTTP/STCP/XTCP relay 与 SOCKS 的累计转发字节数 |
| `linkerd_session_idle_timeout_total` | Counter | 因控制流空闲超时回收的会话数 |
| `linkerd_xtcp_p2p_success_total` / `linkerd_xtcp_p2p_failure_total` | Counter | XTCP 打洞成功 / 失败回退次数 |
| `linkerd_socks_egress_denied_total` | Counter | SOCKS 出站被策略拒绝的次数 |

每个 proxy 的独立流量请看 Dashboard `/api/proxies`。`linkerd_reconnect_*` 与 `linkerd_transport_fallback_total` 是 client 进程内指标，不在 server 的 `/metrics` 中。

### 7.3 Grafana Dashboard

可以自己建，或者用 JSON 导入。一个简化版 panel：

```json
{
  "panels": [
    {
      "title": "Active Sessions",
      "type": "stat",
      "targets": [
        {"expr": "linkerd_server_clients_connected"}
      ]
    },
    {
      "title": "XTCP P2P Failures (5m rate)",
      "type": "timeseries",
      "targets": [
        {"expr": "rate(linkerd_xtcp_p2p_failure_total[5m])"}
      ]
    },
    {
      "title": "Bytes Transferred (5m rate)",
      "type": "timeseries",
      "targets": [
        {"expr": "rate(linkerd_relay_bytes_total[5m])"}
      ]
    },
    {
      "title": "Handshake Errors",
      "type": "stat",
      "targets": [
        {"expr": "rate(linkerd_handshake_errors_total[1h])"}
      ]
    }
  ]
}
```

### 7.4 告警规则

```yaml
# prometheus/alerts.yml
groups:
  - name: linkerd
    rules:
      - alert: LinkerdDown
        expr: up{job="linkerd-server"} == 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Linker Server 挂了"

      - alert: NoClientsConnected
        expr: linkerd_server_clients_connected == 0
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Linker Server 无 client 连接，可能服务异常"

      - alert: HandshakeErrorsHigh
        expr: rate(linkerd_handshake_errors_total[10m]) > 5
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "近期握手错误过多，可能 token 泄露或配置错误"
```

---

## 8. 升级流程

### 8.1 小版本升级（不中断）

```bash
# 1. 下载新版二进制
wget https://github.com/lynnyq/linker/releases/download/v0.x.x/linkerd-server-linux-amd64
chmod +x linkerd-server-linux-amd64

# 2. 替换
systemctl stop linkerd-server
cp linkerd-server-linux-amd64 /usr/local/bin/linkerd-server
systemctl start linkerd-server

# 3. 验证
systemctl status linkerd-server
journalctl -u linkerd-server --since "2 min ago"
```

### 8.2 滚动升级（零中断）

如果有多个 server 实例（HA 场景），逐个替换即可。
单机场景只能接受几秒 downtime（新进程启动快，通常 < 1s）。

### 8.3 配置迁移

新版可能新增配置项。旧配置通常向后兼容（默认值生效）。建议：

```bash
# 备份旧配置
cp server.toml server.toml.bak

# 用新版 --gen-config 对比
linkerd-server --gen-config > /tmp/server.new.toml
diff server.toml /tmp/server.new.toml

# dry-run 验证新配置
linkerd-server --dry-run -c server.toml
```

---

## 9. 常见运维操作

### 9.1 实时查看 Dashboard

```bash
# 有 SSH 隧道
ssh -L 7002:127.0.0.1:7002 user@vps

# 无隧道时临时暴露（用完立刻关闭）
iptables -I INPUT -p tcp --dport 7002 -s 你的IP -j ACCEPT
# ... 用完
iptables -D INPUT -p tcp --dport 7002 -s 你的IP -j ACCEPT
```

### 9.2 检查连接数

```bash
ss -tnp | grep linkerd-server
# 或者
lsof -i -P -n | grep linkerd-server
```

### 9.3 检查端口监听

```bash
ss -tlnp | grep linkerd-server
ss -ulnp | grep linkerd-server     # UDP proxy
```

### 9.4 快速诊断 Checklist

```bash
# 1. 服务状态
systemctl status linkerd-server

# 2. 最近日志（看有没有握手成功、代理注册成功）
journalctl -u linkerd-server --since "5 min ago" | tail -30

# 3. 端口监听
ss -tlnp | grep -E "(7000|7002|7003)"

# 4. Dashboard API 直接调一下
curl -s http://127.0.0.1:7002/api/status | jq

# 5. Metrics 接口
curl -s http://127.0.0.1:7003/metrics | grep -E "^linkerd_"

# 6. 连通性从外部测
nc -zv linker.yourdomain.com 7000
```

---

## 10. 生产 Checklist

### Server 部署前

- [ ] 配置文件 token 已设（随机强密码）
- [ ] token 只在 `.env` 中引用，不硬编码进 toml
- [ ] `.env` 文件权限 `600`，属主非 root
- [ ] Dashboard 配了 user + password
- [ ] Metrics 绑在 `127.0.0.1:7003`
- [ ] dry-run 通过
- [ ] systemd service 文件已配置 Restart=on-failure
- [ ] systemd service 已设 LimitNOFILE
- [ ] 防火墙只开放必要端口（7000 + 代理端口）
- [ ] Dashboard + Metrics 端口**不直接暴露公网**
- [ ] 二进制是 `--release` + `--features full` 编译
- [ ] TLS 证书已配（如果要加密传输），权限正确

### Server 启动后

- [ ] `systemctl status linkerd-server` 显示 active
- [ ] `journalctl` 无 error/warn
- [ ] Dashboard 能访问（SSH 隧道）
- [ ] Prometheus `/metrics` 接口正常
- [ ] 外部能连通 7000 端口
- [ ] 客户端能握手并注册代理
- [ ] TCP proxy 端到端能通（从公网连 server:proxy_port → 内网服务有响应）
- [ ] `linkerd_proxy_connections_active` 有数值变化

### 安全

- [ ] `.env` 和 `server.toml` 权限收紧
- [ ] token 足够复杂（32+ 随机字符）
- [ ] Dashboard password 足够复杂
- [ ] TLS 开启（如果走公网）
- [ ] 防火墙端口只开必要的
- [ ] systemd NoNewPrivileges=true
- [ ] 日志中不打印 token/password 原值
- [ ] 定期 `cargo audit` + 依赖更新

---

## 11. macOS Client (launchd)

如果 linkerd-client 跑在 macOS 上：

```xml
<!-- ~/Library/LaunchAgents/com.linkerd.client.plist -->
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.linkerd.client</string>
    <key>ProgramArguments</key>
    <array>
        <string>/usr/local/bin/linkerd-client</string>
        <string>-c</string>
        <string>/etc/linkerd/client.toml</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>/tmp/linkerd-client.out.log</string>
    <key>StandardErrorPath</key>
    <string>/tmp/linkerd-client.err.log</string>
</dict>
</plist>
```

```bash
launchctl load ~/Library/LaunchAgents/com.linkerd.client.plist
launchctl list | grep linkerd
```
