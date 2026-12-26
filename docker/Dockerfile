# TgtoDrive 资源库套件 —— 统一运行时镜像
# 同时提供 Node 24（resource-library / 站点 OCR 脚本）与 Python 3.11（4 个 watcher），
# 代码默认打包到 /srv/app；compose 运行时用宿主目录挂载覆盖，保证配置即时生效。
FROM node:24-slim

ENV DEBIAN_FRONTEND=noninteractive \
    TZ=Asia/Shanghai \
    PYTHONUNBUFFERED=1 \
    NODE_ENV=production

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      python3 python3-pip tzdata ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --no-cache-dir --break-system-packages requests

WORKDIR /srv/app

# 先在镜像里装好 Node 依赖，宿主机没有 node_modules 也能直接跑
COPY resource-library/package.json resource-library/package-lock.json ./resource-library/
RUN cd resource-library && npm install --omit=dev --no-audit --no-fund

COPY tgtodrive-site-watcher/package.json tgtodrive-site-watcher/package-lock.json ./tgtodrive-site-watcher/
RUN cd tgtodrive-site-watcher && npm install --omit=dev --no-audit --no-fund

COPY . /srv/app

# 默认只做健康检查；具体启动命令由 compose 覆盖
CMD ["node", "resource-library/server.js"]
