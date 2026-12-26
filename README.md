# TgtoDrive 资源库套件

把「多来源资源采集 → 规则化转存 → QQ 群按类别反馈」这一整条链路拆成 5 个常驻服务 + 2 个 AstrBot 插件，可直接部署到一台 NAS / Linux 主机上。

支持来源：**QQ 群**（115/123 分享链接）、**Telegram 公开频道**（115、123 秒传、123 分享）、**资源站点**（0bt0 站磁力）。
支持落地：**115 网盘**（分享转存 / 磁力离线）、**123 云盘**（分享转存 / 秒传 JSON / 磁力离线）。
反馈出口：**QQ 官方机器人群**，按类别分流到不同机器人（123离线 / 123转存 / 115离线 / 115转存 / 主机器人）。

> **专题指南**：[`docs/123-云盘链接自动转存-接入指南.md`](docs/123-云盘链接自动转存-接入指南.md) —— 只做「QQ 群 123 分享链接 → 123 云盘自动转存」的最小接入：架构、准备清单（123 凭据 / QQ 机器人 / 群号 / SnowLuma+AstrBot / TgtoDrive）、分步操作、字段速查、常见问题。
>
> **给 AI 一键部署**：把仓库链接 + [`docs/AI-一键部署提示词.md`](docs/AI-一键部署提示词.md) 里的「一句话提示词」发给你的 DSH / AI 助手，它会读文档、列清单、问你凭据并逐步部署验证——你不用自己敲命令。

---

## 一、架构

```
┌──────────────┐   ┌──────────────────┐   ┌───────────────────┐
│ QQ 群（115）  │   │ QQ 群（123）      │   │ Telegram 公开频道  │
│ 个人号只读监听│   │ 个人号只读监听     │   │ t.me/s 网页抓取    │
└──────┬───────┘   └────────┬─────────┘   └─────────┬─────────┘
       │ monitor_115 插件    │ monitor_115 插件      │ 频道 watcher
       └────────┬───────────┴───────────────────────┘
                │ HTTP POST /api/115/relay | /api/123/relay
                ▼
      ┌──────────────────────────────┐
      │ resource-library (Node :3211) │  统一转存流水线
      │  server.js  ← 鉴权/分发        │  · 115 分享 → lib115.saveShare
      │  qqbot.js   ← 规则/反馈/机器人 │  · 123 分享 → lib123share.saveShare
      │  botSenders.js ← 多机器人池    │  · 磁力     → TgtoDrive 离线
      └───────┬──────────────┬───────┘
              │              │
     ┌────────▼───────┐  ┌───▼──────────────────┐
     │ QQ 官方机器人   │  │ TgtoDrive 容器 :12366 │
     │ 5 个 AppID     │  │ 离线/STRM/整理/影库    │
     └────────────────┘  └──────────────────────┘
              ▲                    ▲
              │                    │ 磁力离线提交
     ┌────────┴────────────────────┴────────┐
     │ tgtodrive-site-watcher（站点磁力监控）│
     └──────────────────────────────────────┘
```

## 二、子系统

| 目录 | 语言 | 作用 | 端口/入口 |
|---|---|---|---|
| `resource-library/` | Node.js | 资源库 HTTP 服务 + QQ 官方机器人 + 转存流水线 + Web 控制台 | `:3211` |
| `astrbot-plugins/monitor_115/` | Python | AstrBot 插件：监听 QQ 群，把 115/123 链接原文转发给资源库服务 | AstrBot 内部 |
| `astrbot-plugins/resource_search/` | Python | AstrBot 插件：@ 求片、资源搜索（可选） | AstrBot 内部 |
| `tgtodrive-site-watcher/` | Python | 轮询 0bt0 站点最新资源 → 123/115 磁力离线 → 图文反馈 | `--loop` 常驻 |
| `tgtodrive-115-channel-watcher/` | Python | 轮询 115 相关 Telegram 公开频道 → 转发 CF → 走 115 规则转存 | `--loop` 常驻 |
| `tgtodrive-fastlink-watcher/` | Python | 轮询 123 秒传链接频道 → 提交 TgtoDrive `/api/save_json` | `--loop` 常驻 |
| `tgtodrive-123-relay/` | Python | 把 TgtoDrive 123 频道监控结果转发到 CF 群 | `--loop` 常驻 |
| `tgtodrive-115-tasks/` | Python | TgtoDrive「我的插件」：115 任务记录面板 | 容器内插件 |
| `tgtodrive-qq-bridge/` | Python | 早期 QQ 中转桥（已被 monitor_115 取代，保留参考） | — |
| `systemd/` | — | 5 个服务单元模板（路径用 `@INSTALL_DIR@` 占位） | — |

## 三、环境要求（前置条件）

- **一台常开的 NAS 或 Linux 服务器**（fnOS / 群晖 / 云服务器 / VPS 均可，root/sudo）
- **Docker**（TgtoDrive、SnowLuma、AstrBot 都是容器）
- **TgtoDrive 须先安装**（镜像 `walkingd/tgto123:latest`，容器名 `TgtoDrive`，端口 12366，网页里登录 123 账号）——没有就按 TgtoDrive 官方 README 先装
- Linux（Debian / fnOS / 群晖均可），root
- **Node.js ≥ 20**（`resource-library`、`tgtodrive-site-watcher` 的 OCR 脚本）
- Python 3.10+（`requests`）
- AstrBot（可选，跑 `monitor_115`；新版 QQ 个人号适配用 SnowLuma）

## 四、安装

两种部署方式任选其一：**裸机 systemd**（推荐，资源占用小）或 **Docker Compose**（隔离、好迁移）。

### 4.1 裸机（systemd）

```bash
sudo ./install.sh /opt/tgtodrive-suite
```

脚本会：检查依赖 → 复制文件 → `npm install` → 安装 systemd 单元 → 打印配置清单。

手动安装等价于：

```bash
rsync -a --exclude node_modules --exclude __pycache__ ./ /opt/tgtodrive-suite/
cd /opt/tgtodrive-suite/resource-library && npm install --omit=dev
cd /opt/tgtodrive-suite/tgtodrive-site-watcher && npm install --omit=dev
python3 -m pip install -r /opt/tgtodrive-suite/requirements.txt
```

### 4.2 容器（Docker Compose）

```bash
cp .env.example .env
# 按实际情况修改 .env：
#   SUITE_DIR       套件在宿主机上的绝对路径
#   TGTODRIVE_DB_DIR TgtoDrive 的 db 目录
vi .env

docker compose build
docker compose up -d
docker compose ps
docker compose logs -f reslib
```

编排内容（`docker-compose.yml`）：

| 服务 | 容器名 | 说明 |
|---|---|---|
| `reslib` | `tgtodrive-suite-reslib` | 资源库服务 + 官方 QQ 机器人（`:3211`） |
| `site-watcher` | `tgtodrive-suite-site-watcher` | 站点磁力监控 |
| `channel-watcher` | `tgtodrive-suite-channel-watcher` | 115 Telegram 频道订阅 |
| `fastlink` | `tgtodrive-suite-fastlink` | 123 秒传频道 |
| `relay-123` | `tgtodrive-suite-relay-123` | 123 频道结果中转 |

四个设计要点：

1. **`network_mode: host`** —— 与 TgtoDrive（也是 host 网络）一致，容器内 `127.0.0.1:12366` 直接可达，所有配置里的地址不用改。如果必须用 bridge 网络，需要把配置里的 `127.0.0.1` 改成 `host.docker.internal` 并加 `extra_hosts: ["host.docker.internal:host-gateway"]`。
2. **整目录挂载到容器内相同绝对路径** —— 所以 `settings.json` 里 `/vol1/...`、`/opt/...` 这类绝对路径原样可用，不会因为搬进容器而失效。
3. **挂载 `docker.sock` 与 `/usr/bin/docker`** —— `resource-library` 刷新 123 token 和站点监控生成目录树时需要执行 `docker exec TgtoDrive ...`。
4. **`init-deps` 一次性服务** —— 整目录挂载会覆盖镜像里的代码，所以第一次 `up` 之前先把镜像内的 `node_modules` 同步到挂载目录（已存在的跳过）。其余服务用 `depends_on: service_completed_successfully` 等它跑完。

镜像只有一个：`node:24-slim` + Python 3.11 + `requests`，Node/Python 服务共用。运行时依赖在构建阶段装好，宿主机不需要 `npm install`。

> AstrBot 不在本编排内。它需要另外跑，然后把 `astrbot-plugins/` 下的两个插件目录挂载或复制进 AstrBot 的 `data/plugins/`。
>
> **公开仓库说明**：本仓库不含任何凭据（Cookie/Token/密码）。所有 `*.json` 配置与 `115_cookie.txt` 需按 `*.example.json` 模板与「五、必须配置的凭据」自行填写；`resource-library/server-data/*.json` 由服务首次启动/绑定自动生成。

#### 镜像安全说明

`.dockerignore` **把全部配置与凭据排除在镜像外**（`server-data/`、各 `settings.json`、cookie、token、`astrbot-plugins/`）。镜像里只有代码和依赖，可以安全地推到私有 registry 或拷给别人；配置一律靠 `docker compose` 的绑定挂载在运行时提供。

镜像实测体积 312 MB，内含 `server-data` 0 个文件、无任何 key/cookie。

#### ⚠️ 不要和 systemd 版同时运行

容器版与裸机版**功能完全重叠**，同时跑会：

- `reslib` 抢 `:3211`，第二个起来的容器直接 `EADDRINUSE` 退出（已实测）
- 多个 watcher 重复抓同一份数据，同一条链接被转存两次、群消息发两遍

切换步骤：

```bash
# 裸机 → 容器
sudo systemctl disable --now tgtodrive-qq-official tgtodrive-site-watcher \
  tgtodrive-123-relay tgtodrive-fastlink-watcher tgtodrive-115-channel-watcher
docker compose up -d

# 容器 → 裸机
docker compose down
sudo systemctl enable --now tgtodrive-qq-official tgtodrive-site-watcher \
  tgtodrive-123-relay tgtodrive-fastlink-watcher tgtodrive-115-channel-watcher
```

#### 镜像升级后依赖变化

`init-deps` 只在目标目录**没有** `node_modules` 时才复制。镜像里 `package.json` 新增依赖后，需要手动同步一次：

```bash
sudo rm -rf resource-library/node_modules tgtodrive-site-watcher/node_modules
docker compose run --rm init-deps
docker compose up -d --force-recreate
```

## 五、必须配置的凭据

| 文件 | 字段 | 说明 |
|---|---|---|
| `resource-library/server-data/qqbot.json` | `appId` / `secret` | 主机器人（CF 群互动、@求片） |
| `resource-library/server-data/bots.json` | 各角色 `appId` / `secret` / `groupOpenid` | 分类机器人池，角色：`123_offline` `123_transfer` `115_offline` `115_transfer` |
| `resource-library/server-data/115.json` | `cookie` / `pid` / `sharePid` / `token` | 115 账号与两个目标目录；`token` 是 API 鉴权 |
| `resource-library/server-data/123-qq-done.json` | — | 运行时生成，可留空 |
| `tgtodrive-site-watcher/settings.json` | `115_cookie_file`、推送目标、`site_push_bot` | 站点监控 |
| `tgtodrive-site-watcher/115_cookie.txt` | 115 Cookie 原文 | 与 `115.json` 的 cookie 保持一致 |
| `astrbot-plugins/monitor_115/config.json` | `relay_url` `relay_token` `target_group` | 指向资源库服务 |

> `groupOpenid` 无法通过 API 查询，必须在目标群里 @ 每个机器人一次，用 `resource-library/capture_group_openids.js` 抓取写入。

## 六、启动与验证

```bash
systemctl start tgtodrive-qq-official tgtodrive-site-watcher \
  tgtodrive-123-relay tgtodrive-fastlink-watcher tgtodrive-115-channel-watcher

# 机器人连通性 + 各角色配额
curl -s -H "X-Res-Token: <115.json 里的 token>" http://127.0.0.1:3211/api/115/qqbot
curl -s -H "X-Res-Token: <token>" http://127.0.0.1:3211/api/bots/status
```

手动跑一轮：

```bash
python3 tgtodrive-site-watcher/site_watcher.py --once
python3 tgtodrive-115-channel-watcher/watcher.py --once
python3 tgtodrive-fastlink/fastlink_watcher.py --once
```

## 七、内置规则（可改）

> **完整规则（判定顺序、跳过/失败/成功分类、通知策略、存量库、参数总表、变更流程）见 [`docs/转存规则.md`](docs/转存规则.md)。** 下表只是摘要。

115 分享转存的判定顺序（2026-12-25 版）：

```
整包级（>800 文件 / >600 目录 / >1TB）→ 文件级：ISO/BDMV → .ts → <500MB → 非视频 → 只留 mkv/mp4
→ 存量去重（优先）→ 上映日期（180 天）→ 年份/时效 → 无片名 → 刮削不友好 → 文件名不完整
→ 全部被过滤=跳过；剩文件=转存
```

| 规则 | 当前值 | 位置 |
|---|---|---|
| 115 转存：文件数 / 目录数上限 | **>800 / >600** → 规则跳过（静默） | `lib115.js` → `shareWalk()` |
| 115 转存：分享总大小上限 | **1024 GB**（`shareinfo.file_size` 快速预判，0.3~0.4s） | `qqbot.json` → `maxShareSize` |
| 115 转存：跳过 ISO 原盘 / TS 流 / 小体积 / 非 mkv-mp4 | 开 | `skipIso` `skipTs` `minVideoSize` / `onlyMkvMp4` |
| 115 转存：上映日期窗口 | **180 天**（动漫走最新上传时间） | `lib115.js` → `maxReleaseDays` 默认 180 |
| 115 转存：年份下限 / 上传时间窗 | 2026 / 电影 180 天、剧集 180 天 | `minYear` `movieDays` `tvDays` |
| 115 转存：存量去重 | 开启；**影库目录树优先 + 旧库兜底 + 本地增量**；无年份文件名用「片名→年份」补 | `stockDedup` / `server-data/stock-*.json` |
| 115 转存：纯跳过 | **不转发原消息、不发反馈** | `qqbot.js` 判定后发原消息 |
| 115 转存：失败 | **必发失败反馈**（即使同时有跳过项、无 `msg_id`） | `qqbot.js` 反馈分支 |
| 115 转存：原消息转发 | **仅成功时转发**；成功反馈不列跳过项 | `qqbot.js` |
| 115 转存：自动改名 | 仅「资源库转存」；**待归档禁止改名**（硬规则） | `lib115.js` → `RENAME_ON_SHARE` / `RENAME_ON_ARCHIVE` |
| 123 转存：整包总大小上限 | **500 GB**（QQ 群 123 分享，超过直接跳过） | `lib123share.js` → `MAX_SHARE_BYTES` |
| 每群每日主动消息上限 | 1000 条，命中后暂停至次日 0 点 | `botSenders.js` / `qqbot.js` 配额表 |
| 不太灵磁力更新 → QQ 群 | 同步转发到 **100000003**（个人号 100000002，OneBot HTTP；**图片卡片 + 磁力文字，与 CF 群同格式**，每条一条消息，同一磁力只发一次） | `tgtodrive-site-watcher/settings.json` → `qq_group_forward_enabled` `qq_group_forward_groups` `snowluma_http` `onebot_token` |
| 中转发送节流 | 3.2 秒/条 | `monitor_115/config.json` → `relay_min_interval_sec` |

## 七点五、运行期调优（实测数据）

| 项 | 原值 | 调优后 | 依据 |
|---|---|---|---|
| 转存任务并发 | 单链串行 | **3 路并发**（`QUEUE_LIMIT`） | 原来一条消息遇 115 限流重试（最长 19 分钟）会堵住后面所有群链接 |
| 限流时剩余链接 | 一起等 | **回滚 done 占位，不等** | 避免整批陪跑 |
| done 去重文件写盘 | 每次转存写 2 遍 | **统一写 1 次** | `pruneDone()` 与 `save()` 重复调用同一个 70KB 同步写 |
| `aa-dsh-reattach.timer` | 20 秒 | 60 秒 | 每天 4300+ 条 journal |
| `qq-autologin.timer` | 2 分钟 | 5 分钟 | 已登录时仅一次 curl；掉线有 monitor_115 24h 补扫兜底 |

systemd timer 用 drop-in 覆盖时注意：`OnUnitActiveSec` 是**列表型**指令，只写新值会累加，必须先写一行空的 `OnUnitActiveSec=` 清空。

## 八、踩过的坑（部署前必读）

1. **115 Cookie 有三处**：`115.json`、`115_cookie.txt`、TgtoDrive `db/user.env` 的 `ENV_115_COOKIES`。换账号必须三处同步，否则会出现「TgtoDrive 正常但反馈报登录超时」。
2. **115 云下载额度是独立配额**（0/5000 时磁力离线全部失败，分享转存不受影响）。
3. **官方机器人单群 1000 条/天**，超了返回 `40034146`；短时间高频发送返回 `40034100`，所以中转要节流。
4. **`40034100` 不代表发不出去**，只是过快；重试即可，不要当配额耗尽处理。
5. **`/v2/groups` 接口不存在**，拿不到群列表，`group_openid` 只能靠收消息事件捕获。
6. **Telegram 直连不稳**：`telegram.me` 会 SSL EOF / 15s 超时，务必配 `ENV_WEB_PROXY` 或 `proxy`。
7. **TgtoDrive 频道监控失败后会「永久跳过」**：账号问题修好后也不会自动重试，需要清记录或手动补转。
8. **多机器人分流后要屏蔽互相的消息**：主机器人需用 `ignoreSenderOpenids` 忽略分类机器人，否则同一条链接被转存两遍。
9. **登录超时 / 父目录不存在（20009）** 多为 Cookie 过期或目标 PID 不属于当前账号。

## 九、目录结构

```
tgtodrive-suite/
├── install.sh                 一键安装（裸机）
├── docker-compose.yml         容器编排（5 个服务）
├── docker/Dockerfile          统一运行时镜像
├── .dockerignore
├── requirements.txt           Python 依赖
├── .env.example               环境变量样例
├── systemd/                   5 个服务模板
├── docs/                      架构与排障补充（转存规则.md / 123-云盘链接自动转存-接入指南.md …）
├── resource-library/          Node 服务（server.js / qqbot.js / lib*.js / js / server-data）
├── astrbot-plugins/           monitor_115、resource_search
├── tgtodrive-site-watcher/    站点磁力监控
├── tgtodrive-115-channel-watcher/  115 TG 频道 watcher
├── tgtodrive-fastlink/        123 秒传频道 watcher
├── tgtodrive-123-relay/       123 频道结果中转
├── tgtodrive-115-tasks/       TgtoDrive 插件：115 任务面板
└── tgtodrive-qq-bridge/      早期桥接实现（参考）
```

## 十、免责声明

本项目仅用于个人媒体库自动化。所有采集、转存行为由使用者自行配置与负责，请遵守所在地区法律及各平台服务条款。
