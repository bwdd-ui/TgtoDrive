#!/usr/bin/env bash
# TgtoDrive 资源库套件安装脚本
# 用法: sudo ./install.sh [安装目录]   默认 /opt/tgtodrive-suite
set -euo pipefail

INSTALL_DIR="${1:-/opt/tgtodrive-suite}"
SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NODE_BIN="${NODE_BIN:-$(command -v node || true)}"

say() { printf '\033[36m[install]\033[0m %s\n' "$*"; }
die() { printf '\033[31m[error]\033[0m %s\n' "$*" >&2; exit 1; }

# ---- 依赖检查 ----
say "检查依赖 ..."
[ -n "$NODE_BIN" ] || die "找不到 node，请先安装 Node.js 22+ 并确保在 PATH 中"
command -v python3 >/dev/null || die "找不到 python3"
command -v docker  >/dev/null || say "警告：没有 docker，TgtoDrive 相关服务将无法工作"
NODE_MAJOR="$("$NODE_BIN" -p 'process.versions.node.split(".")[0]')"
[ "$NODE_MAJOR" -ge 20 ] || die "Node.js 版本过低（当前 $NODE_MAJOR），需要 20+"

# ---- 复制文件 ----
say "复制到 $INSTALL_DIR ..."
mkdir -p "$INSTALL_DIR"
rsync -a --delete \
  --exclude '.git' --exclude 'node_modules' --exclude '__pycache__' \
  "$SRC_DIR"/ "$INSTALL_DIR"/

# ---- Node 依赖 ----
for d in resource-library tgtodrive-site-watcher; do
  if [ -f "$INSTALL_DIR/$d/package.json" ]; then
    say "安装 $d 的 npm 依赖 ..."
    ( cd "$INSTALL_DIR/$d" && npm install --omit=dev --no-audit --no-fund )
  fi
done

# ---- Python 依赖 ----
if [ -f "$INSTALL_DIR/requirements.txt" ]; then
  say "安装 Python 依赖 ..."
  python3 -m pip install -r "$INSTALL_DIR/requirements.txt" || say "pip 安装失败，请手动处理"
fi

# ---- systemd ----
say "安装 systemd 服务 ..."
for f in "$INSTALL_DIR"/systemd/*.service; do
  name="$(basename "$f")"
  sed -e "s|@INSTALL_DIR@|$INSTALL_DIR|g" -e "s|@NODE_BIN@|$NODE_BIN|g" "$f" > "/etc/systemd/system/$name"
  say "  已写入 /etc/systemd/system/$name"
done
systemctl daemon-reload
for f in "$INSTALL_DIR"/systemd/*.service; do
  systemctl enable "$(basename "$f")" >/dev/null 2>&1 || true
done

say "安装完成。下一步："
cat <<TIP
  1) 检查并修改凭据：
       $INSTALL_DIR/resource-library/server-data/qqbot.json      QQ 官方机器人 appId / secret
       $INSTALL_DIR/resource-library/server-data/bots.json       分类机器人（123离线/123转存/115离线/115转存）
       $INSTALL_DIR/resource-library/server-data/115.json        115 账号 Cookie、目标目录
       $INSTALL_DIR/tgtodrive-site-watcher/settings.json         站点监控与推送目标
  2) AstrBot 插件：把 $INSTALL_DIR/astrbot-plugins/{monitor_115,resource_search}
     复制到 AstrBot 的 data/plugins/ 下，按需改 config.json 里的 relay_url / relay_token。
  3) 启动：
       systemctl start tgtodrive-qq-official tgtodrive-site-watcher \\
         tgtodrive-123-relay tgtodrive-fastlink-watcher tgtodrive-115-channel-watcher
  4) 验证： curl -s -H "X-Res-Token: <token>" http://127.0.0.1:3211/api/115/qqbot
     其中 token 在 $INSTALL_DIR/resource-library/server-data/115.json 的 token 字段。
TIP
