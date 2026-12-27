#!/bin/sh
# deb: postinst / rpm: %post（linker-cli 包）
set -e

# 运行用户与目录，幂等创建（与 linkerd-server 包共用同一套）
if ! getent group linkerd >/dev/null 2>&1; then
  groupadd --system linkerd || true
fi
if ! id -u linkerd >/dev/null 2>&1; then
  useradd --system --gid linkerd --home-dir /var/lib/linkerd \
    --shell /usr/sbin/nologin linkerd || true
fi

install -d -m 0755 /etc/linkerd
install -d -o linkerd -g linkerd -m 0755 /var/lib/linkerd
install -d -o linkerd -g linkerd -m 0755 /var/log/linkerd

if command -v systemctl >/dev/null 2>&1; then
  systemctl daemon-reload || true
fi

cat <<'EOF'
linker-cli 已安装：
  /usr/bin/linkerd-server
  /usr/bin/linkerd-client
客户端服务单元 /lib/systemd/system/linkerd-client.service（默认未启用）。

以 systemd 方式跑客户端：
  cp /etc/linkerd/client.toml.example /etc/linkerd/client.toml
  vi /etc/linkerd/client.toml            # 至少改 server_addr、server_port、token 与代理
  systemctl enable --now linkerd-client  # 没有 /etc/linkerd/client.toml 时单元会被跳过
  journalctl -u linkerd-client -f

只手动跑：linkerd-server -c <文件> / linkerd-client -c <文件>
本包不含服务端单元；需要 systemd 托管服务端时请改装 linkerd-server 包（两者互斥）。
EOF
