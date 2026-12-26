#!/bin/sh
# deb: prerm（$1 = remove|upgrade|deconfigure）/ rpm: %preun（$1 = 0 卸载 | 1 升级）
case "$1" in
  remove|0)
    if command -v systemctl >/dev/null 2>&1; then
      systemctl stop linkerd-server 2>/dev/null || true
      systemctl disable linkerd-server 2>/dev/null || true
    fi
    ;;
esac
exit 0
