#!/bin/sh
# deb: postinst / rpm: %post
set -e

# 运行用户与目录，幂等创建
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
linkerd-server 已安装到 /usr/bin/linkerd-server，服务单元 /lib/systemd/system/linkerd-server.service。

首次使用：
  cp /etc/linkerd/server.toml.example /etc/linkerd/server.toml
  vi /etc/linkerd/server.toml            # 至少改 token 与 bind_port
  systemctl enable --now linkerd-server
EOF
