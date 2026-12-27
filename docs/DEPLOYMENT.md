# Linker 生产部署文档

> 最后更新: 2026-12-27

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

参考 [BUILD.md](BUILD.md)。编译前必须装 `protoc`（`linkerd-protocol/build.rs` 依赖它）：

```bash
# Debian/Ubuntu: sudo apt-get install -y protobuf-compiler
# macOS:         brew install protobuf
protoc --version

cargo build --release --locked -p linkerd-server -p linkerd-client
# 产物:
# target/release/linkerd-server   ← 服务端
# target/release/linkerd-client   ← 客户端
```

> Dashboard 与 Metrics 已默认编译进 `linkerd-server`，不需要 `--features full`
> （该 feature 只是 `linkerd-server` 里的空占位，工作区根目录也不会校验它）。

把二进制传到服务器：

```bash
scp target/release/linkerd-server user@vps:/usr/local/bin/
scp target/release/linkerd-client user@client-host:/usr/local/bin/
```

### 1.3 生成生产配置

```bash
mkdir -p /etc/linkerd
linkerd-server --gen-config > /etc/linkerd/server.toml
linkerd-client --gen-config > /etc/linkerd/client.toml
```

> `--gen-config` 的 Dashboard / Metrics 默认绑 `0.0.0.0`，公网机器要手动改成 `127.0.0.1`。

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
# 没有配置文件就不启动，避免 enable 后刷失败日志
ConditionPathExists=/etc/linkerd/server.toml

[Service]
Type=simple
ExecStart=/usr/local/bin/linkerd-server -c /etc/linkerd/server.toml
Restart=on-failure
RestartSec=5s

# 可选 .env：前面的 '-' 表示文件不存在也不影响启动
EnvironmentFile=-/etc/linkerd/.env

# 资源限制（每个 client 会占多条连接）
LimitNOFILE=65536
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

> deb/rpm 包自带同名 unit，二进制路径是 `/usr/bin/linkerd-server`；本机 scp 安装则按上例用 `/usr/local/bin`。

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
# /etc/linkerd/.env（server 端）
LINKER_TOKEN=your-strong-random-token-here
DASHBOARD_PASSWORD=another-strong-password
# 注意：STCP_KEY / XTCP_KEY 是 client.toml 里 secret_key 引用的变量，
# 应放在 client 机器的 .env，不要配在 server 上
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

用 deb / rpm 的 CLI 包（`linker-cli`）安装时，这个单元已经随包放好
（`/lib/systemd/system/linkerd-client.service`，二进制在 `/usr/bin/linkerd-client`），只要：

```bash
sudo cp /etc/linkerd/client.toml.example /etc/linkerd/client.toml
sudo vi /etc/linkerd/client.toml            # 改 server_addr / server_port / token 与代理
sudo systemctl enable --now linkerd-client
```

下面是手动部署（二进制放在 `/usr/local/bin`）时的等价写法：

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
# 可选 .env：client 侧的 STCP_KEY / XTCP_KEY 等放这里
EnvironmentFile=-/etc/linkerd/.env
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
FROM rust:1.100.1 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
COPY proto ./proto
COPY rustfmt.toml ./

RUN cargo build --release --locked -p linkerd-server -p linkerd-client

# ===== 运行阶段（最小基础镜像）=====
FROM debian:bookworm-slim

# CA 证书（客户端校验用）+ tini（作为 PID 1 正确转发信号）
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates tini && \
    rm -rf /var/lib/apt/lists/*

RUN useradd --system --home /var/lib/linkerd --shell /usr/sbin/nologin linkerd

COPY --from=builder /build/target/release/linkerd-server /usr/local/bin/linkerd-server
COPY --from=builder /build/target/release/linkerd-client /usr/local/bin/linkerd-client

RUN chmod +x /usr/local/bin/linkerd-*

EXPOSE 7000 7002 7003 8080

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
    # 镜像里已是 USER linkerd；挂载的 server.toml / .env 需对该用户可读，
    # 想改用固定 uid 时再取消下面一行（需同步 chown 挂载文件）
    # user: "1000:1000"
    ports:
      - "7000:7000"       # 控制端口
      - "6000-6100:6000-6100"  # TCP 代理端口范围（按需开放）
      - "8080:8080"       # HTTP ingress（按需开放）
      # - "7000:7000/udp" # 仅 transport = "udp" 时开放 UDP 隧道
      # - "7002:7002"     # Dashboard（不建议公网，按需临时映射）
      # - "7003:7003"     # Metrics（同上）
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

### 4.2 方案 B：自签 CA + Server 证书（内网 / 无域名）

> - rustls/webpki **只校验 SAN，不看 CN**；用 IP 直连必须写成 `IP:1.2.3.4`
> - 证书必须是 **v3**：老 OpenSSL（如 macOS 自带）不加扩展会产出 v1，握手报 `UnsupportedCertVersion`
> - 下面命令与 [USAGE.md](USAGE.md) 第 11 章一致，已实测命令可执行、产物为 v3 且 `openssl verify` 通过（满足 rustls 对 SAN + v3 的要求）

**Step 0：最小 CA 配置**（屏蔽系统默认 openssl.cnf，避免扩展重复）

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

**Step 1：CA + Server 证书**

```bash
# CA 根证书
openssl req -x509 -newkey rsa:4096 -sha256 -days 3650 -nodes \
  -keyout ca.key -out ca.pem -config /tmp/linker-ca.cnf

# Server 证书：SAN 换成实际域名 / IP
cat > /tmp/linker-server.cnf <<'EOF'
[req]
distinguished_name = req_dn
prompt = no

[req_dn]
CN = linker.local

[v3_ext]
subjectAltName = DNS:linker.local,IP:192.168.1.100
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

# 必须全部通过再继续
openssl x509 -in server.pem -text -noout | head -3   # 应看到 Version: 3 (0x2)
openssl verify -CAfile ca.pem server.pem              # 应输出 server.pem: OK
```

**部署到 `/etc/linkerd/certs`：**

```bash
sudo install -d -m 755 /etc/linkerd/certs
sudo install -m 644 ca.pem /etc/linkerd/certs/ca.pem
sudo install -m 644 server.pem /etc/linkerd/certs/server.pem
sudo install -m 600 server.key /etc/linkerd/certs/server.key
```

**server.toml：**

```toml
[common]
tls_only = true
cert_file = "/etc/linkerd/certs/server.pem"
key_file  = "/etc/linkerd/certs/server.key"
```

**client.toml**（把 `ca.pem` 拷到 client 机器的同一路径）：

```toml
[common]
tls_enable = true
ca_file   = "/etc/linkerd/certs/ca.pem"
```

> 仅开发测试可改用 `tls_enable = true` + `insecure = true` 跳过全部证书校验（会忽略 ca_file，生产禁用）。

### 4.3 方案 C：mTLS 双向认证

在 4.2 的 CA / Server 证书基础上，再给每个 client 签一份证书（`-extfile` 不能省，否则客户端证书同样是 v1）：

```bash
cat > /tmp/linker-client.cnf <<'EOF'
[req]
distinguished_name = req_dn
prompt = no

[req_dn]
CN = client-001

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

openssl verify -CAfile ca.pem client.pem   # client.pem: OK

# 部署到 client 机器（server 端不要放 client.key）
sudo install -d -m 755 /etc/linkerd/certs
sudo install -m 644 ca.pem /etc/linkerd/certs/ca.pem
sudo install -m 644 client.pem /etc/linkerd/certs/client.pem
sudo install -m 600 client.key /etc/linkerd/certs/client.key
```

**server.toml：**（`mtls_enable = true` 必须同时开 `tls_only = true` 且提供 `ca_file`，否则配置校验直接报错）

```toml
[common]
tls_only = true
mtls_enable = true
cert_file = "/etc/linkerd/certs/server.pem"
key_file  = "/etc/linkerd/certs/server.key"
ca_file   = "/etc/linkerd/certs/ca.pem"     # 验证 client 证书
```

**client.toml：**

```toml
[common]
tls_enable = true
ca_file   = "/etc/linkerd/certs/ca.pem"
cert_file = "/etc/linkerd/certs/client.pem"
key_file  = "/etc/linkerd/certs/client.key"   # cert_file/key_file 必须成对
```

### 4.4 证书权限

```bash
chown -R linkerd:linkerd /etc/linkerd/certs
chmod 600 /etc/linkerd/certs/*.key
chmod 644 /etc/linkerd/certs/*.pem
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
```

```toml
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
RUST_LOG=info RUST_LOG_FORMAT=json linkerd-server -c server.toml
```

### 6.2 日志级别

| 级别 | 适用场景 |
|---|---|
| `info` | 生产建议级别，记录启动/连接/关键事件 |
| `debug` | 排查问题，记录每个代理注册详情 |
| `trace` | 极限调试，字节级转发日志（会刷屏） |
| `warn` | 可恢复异常（重连中、心跳超时） |
| `error` | 不可恢复错误（listener 崩溃、yamux 连接彻底断开） |

> 未设置 `RUST_LOG` 时程序默认用 `info,linker=debug`（本项目自己的日志是 debug 级）。

```bash
# 临时改级别：systemd 服务不继承当前 shell 的环境变量，
# 必须用 drop-in（`RUST_LOG=debug systemctl restart` 不会生效）
systemctl edit linkerd-server
# 在打开的编辑器里加：
# [Service]
# Environment="RUST_LOG=debug"
systemctl restart linkerd-server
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

每个 proxy 的独立流量请看 Dashboard `/api/proxies`。`linkerd_reconnect_*`、
`linkerd_transport_fallback_total`、`linkerd_transport_udp_*` 由 client 侧计数，
而 client 没有启动 metrics exporter，因此不会出现在 server 的 `/metrics` 里。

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

### 8.1 小版本升级（秒级 downtime）

```bash
# 1. 下载 CLI 包（内含 linkerd-server 与 linkerd-client）
ver=0.x.x
wget "https://github.com/lynnyq/linker/releases/download/v${ver}/linker-cli_${ver}_x86_64-unknown-linux-gnu.tar.gz"
tar -xzf "linker-cli_${ver}_x86_64-unknown-linux-gnu.tar.gz"

# 2. 替换
systemctl stop linkerd-server
sudo install -m 755 "linker-cli_${ver}_x86_64-unknown-linux-gnu/linkerd-server" /usr/local/bin/linkerd-server
systemctl start linkerd-server

# 3. 验证
systemctl status linkerd-server
journalctl -u linkerd-server --since "2 min ago"
```

> 也可直接用 deb / rpm / dmg / exe 安装包；服务器包（`linkerd-server_*.deb` / `linkerd-server-*.rpm`）
> 把二进制装到 `/usr/bin/linkerd-server`，并自带指向该路径的 systemd unit。
> CLI 包（`linker-cli_*.deb` / `linker-cli-*.rpm`）同时装 server 与 client 两个二进制，
> 带客户端单元 `linkerd-client.service`（不带服务端单元），
> 与服务器包互斥（二者都写 `/usr/bin/linkerd-server`），按需选一种。

### 8.2 关于零中断

server 是有状态单实例：客户端会话、代理端口注册、统计都在进程内，没有多实例共享状态，
因此重启必然带来短暂 downtime（新进程启动通常 < 1s，客户端会按指数退避自动重连并重新注册代理）。
多实例 HA 不在当前支持范围，无法通过"逐个替换"实现零中断。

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
ss -ulnp | grep linkerd-server     # UDP 隧道 / UDP 代理
```

### 9.4 快速诊断 Checklist

```bash
# 1. 服务状态
systemctl status linkerd-server

# 2. 最近日志（看有没有握手成功、代理注册成功）
journalctl -u linkerd-server --since "5 min ago" | tail -30

# 3. 端口监听
ss -tlnp | grep -E "(7000|7002|7003)"

# 4. Dashboard API 直接调一下（配了 Basic Auth 时所有端点都要 -u，含 /api/health）
curl -s -u admin:你的密码 http://127.0.0.1:7002/api/status | jq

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
- [ ] Metrics 已从默认的 `0.0.0.0:7003` 改成 `127.0.0.1:7003`
- [ ] dry-run 通过
- [ ] systemd service 文件已配置 Restart=on-failure
- [ ] systemd service 已设 LimitNOFILE
- [ ] 防火墙只开放必要端口（7000 + 代理端口）
- [ ] Dashboard + Metrics 端口**不直接暴露公网**
- [ ] 二进制是 `--release` 编译（`-p linkerd-server -p linkerd-client`，dashboard/metrics 已内置）
- [ ] TLS 证书已配（如果要加密传输），权限正确

### Server 启动后

- [ ] `systemctl status linkerd-server` 显示 active
- [ ] `journalctl` 无 error/warn
- [ ] Dashboard 能访问（SSH 隧道）
- [ ] Prometheus `/metrics` 接口正常
- [ ] 外部能连通 7000 端口
- [ ] 客户端能握手并注册代理
- [ ] TCP proxy 端到端能通（从公网连 server:proxy_port → 内网服务有响应）
- [ ] `linkerd_server_clients_connected` / `linkerd_relay_bytes_total` 有数值变化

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
