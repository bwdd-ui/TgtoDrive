# AI 一键部署提示词（把链接发给 DSH / AI 就能做）

> 适用：**https://github.com/bwdd-ui/TgtoDrive/tree/suite**（TgtoDrive 资源库套件 · 脱敏公开版）
>
> 用法：把本仓库链接 + 下面「一句话提示词」原样发给你的 AI 助手（DSH 等），它会读文档 → 列清单 → 问你凭据 → 一步步部署并验证。
> 你不需要自己敲命令，只需要回答 AI 的问题（给手机号/群号/机器人密钥等）。

---

## ★ 极简版（一句话，复制这一段直接发）

```
请读 https://github.com/bwdd-ui/TgtoDrive（suite 分支）的 README.md 和 docs/123-云盘链接自动转存-接入指南.md，帮我在本机部署「QQ 群 123 云盘分享链接 → 自动转存到我的 123 云盘」。先确认先决条件：我需要一台常开的 NAS/服务器（或 VPS，能装 Docker、有 root）；如果还没装 TgtoDrive，请先教我装好它（walkingd/tgto123:latest，端口 12366）并登录 123 账号；再列一份要我提供的凭据清单（123 登录手机号+密码、QQ 群号、123_transfer 机器人 appId/appSecret、QQ 小号等）问我，然后按指南一步步做、每步验证并汇报，凭据不要写进 git。
```

---

## 零、先决条件（先自我确认——没有的话 AI 要先带你补）

| 先决条件 | 说明 | 没有怎么办 |
|---|---|---|
| **一台常开的 NAS 或 Linux 服务器** | 24h 开机、root/sudo、能 SSH；建议 ≥2核4G、≥10GB 磁盘 | 先准备（NAS：fnOS/群晖…，或云服务器/VPS） |
| **Docker** | TgtoDrive、SnowLuma、AstrBot 都是容器 | 先装 Docker |
| **TgtoDrive 已安装**（`walkingd/tgto123:latest`，容器名 TgtoDrive，端口 12366，网页登录 123 账号） | 本套件的 123 token 续期 / 123 离线全靠它 | **没装就先装 TgtoDrive**，装完再继续 |
| Node.js ≥ 20、Python ≥ 3.10 | 跑 resource-library / watcher | 装 |
| 网络（api.123278.com 直连；Telegram/TMDB 需代理） | — | 配代理 |
| QQ 群、QQ 小号、QQ 官方机器人 | 监听 + 反馈用 | 见指南 2.3/2.4 |

> 提示词里要明确让 AI 先问这些：**有没有一台常开的服务器/NAS？Docker 有没有？TgtoDrive 装没装？** 没有就让 AI 先教用户装。

---

## 一、只做「QQ 群 123 云盘链接 → 自动转存」（推荐先做这个）

**把下面整段复制给你的 AI：**

```
请帮我部署这个仓库里的「QQ 群 123 云盘分享链接 → 自动转存到我的 123 云盘」功能：
仓库：https://github.com/bwdd-ui/TgtoDrive （分支 suite）
先读 README.md 和 docs/123-云盘链接自动转存-接入指南.md，然后按指南做：

1. 先检查先决条件：这台机器是不是一台常开的 NAS/服务器？有没有 Docker？TgtoDrive（walkingd/tgto123 容器，端口 12366）装了没有？Node ≥20？Python ≥3.10？——没有的不要假设，先告诉我需要什么、怎么装（尤其 TgtoDrive 没装要先装它）。
2. 把需要我提供的凭据/信息列成清单，等我确认再继续，至少要问：
   - 我的 123 云盘【登录手机号 + 登录密码】（填进 TgtoDrive 网页「123 云盘 → 123 账号配置」，首次登录会发短信验证码，我来收）
   - 要监听的 QQ 群号（有 123 分享的群）和反馈群号
   - QQ 官方机器人的 appId / appSecret（必需：123_transfer；还要 123 离线就加 123_offline）
   - 我的 QQ 小号（SnowLuma 登录用）、SnowLuma OneBot 地址和 accessToken
   - 123 云盘里目标文件夹的目录 ID（我先建好一个文件夹）
   - 只有还要做 115 转存时才要 115 Cookie
3. 按指南逐项执行：TgtoDrive 容器 → 填 123 手机号/密码 → 生成 123_web_token.json → 改 resource-library/qqbot.js 的 TGTO_123_TARGET_PID
   → 配 bots.json / qqbot.json → 部署 SnowLuma + AstrBot + monitor_115 插件（share_123_groups / relay_123_url / relay_token）
   → 启动 resource-library(:3211)。
4. 每完成一步都验证并向我汇报（命令 + 日志 + 结果）；凭据一律不要写进 git、不要发到聊天；
   仓库里 *.example.json 只是模板，照抄成各自配置文件后再填。
5. 最后用 curl 打 /api/123/relay，或往群里发一条 123 链接验证：
   看到日志「123 分享转存成功」+ 群里出现「📡 123转存反馈」就算成功。
```

---

## 二、全套（115 + 123 群分享 → 自动转存；不太灵站点磁力 → 自动离线）

**把下面整段复制给你的 AI：**

```
请按 https://github.com/bwdd-ui/TgtoDrive 的 suite 分支（README.md + docs/转存规则.md）帮我部署完整版资源库套件：
QQ 群 115/123 分享链接自动转存 + 不太灵站点磁力自动离线 + QQ 官方机器人图文反馈。

1. 先读 README.md（一～六节）、docs/转存规则.md、docs/数据流与接口.md，并先确认先决条件：有没有一台常开 NAS/服务器、Docker、TgtoDrive 是否已装（没装要先装）、Node ≥20 / Python ≥3.10、代理；再给我一份准备清单；
2. 逐项问我（不要自己编）：115 Cookie（扫码）、115 目标目录 ID、QQ 官方机器人各角色 appId/appSecret/groupOpenid、
   QQ 群号、SnowLuma 登录小号 + OneBot token、TgtoDrive 管理员账号、0bt0 站点账号（site_account/site_secret/site_secret_key）、
   TMDB key、123 登录手机号+密码、TMDB/Telegram 代理地址；
3. 按 README「四、安装」逐项执行并每步验证（systemd 5 个服务 + docker compose），不确定的地方先停下来问我；
4. 所有凭据只写本机配置文件，不 commit、不打印；
5. 全部完成后跑一遍验证：/api/115/qqbot 状态、/api/bots/status、site_watcher --once、发一条 115/123 链接看反馈。
```

---

## 三、AI 需要向用户问的清单（可直接照读）

| 需要提供的 | 用在哪 | 备注 |
|---|---|---|
| **123 云盘登录手机号 + 登录密码** | TgtoDrive「123 云盘 → 123 账号配置」→ `db/user.env` 的 `ENV_123_CLIENT_ID` / `ENV_123_CLIENT_SECRET` | **就是 123 的手机号 + 密码**（不是开放平台 client_id/secret）；首次登录按提示收一次短信验证码 |
| 123 目标文件夹目录 ID | `resource-library/qqbot.js` → `TGTO_123_TARGET_PID` | 在 123 云盘里先建一个文件夹，看它的目录 ID |
| QQ 群号（来源群） | `astrbot-plugins/monitor_115/config.json` → `share_123_groups` | 要监听哪些群就列哪些 |
| QQ 群号（反馈群） | `monitor_115/config.json` → `target_group` | 回执发到这里 |
| **QQ 官方机器人 appId + appSecret** | `resource-library/server-data/bots.json` → `123_transfer`（必需）/ `123_offline`（可选）/ 主机器人 `qqbot.json` | 在 q.qq.com 注册；把机器人拉进群后 @ 一次，用 `capture_group_openids.js` 抓 `groupOpenid` |
| QQ 小号（SnowLuma 登录） | SnowLuma 容器 | 群消息监听用的个人 QQ 号（建议小号） |
| SnowLuma OneBot 地址 + accessToken | `monitor_115/config.json` → `snowluma_http` / `onebot_token`（部署时看 SnowLuma 设置） | 默认 `http://127.0.0.1:3000` |
| TgtoDrive 管理员账号密码 | `tgtodrive-site-watcher/settings.json` → `tgto_username` / `tgto_password` | 123 token 续期 / 离线要用 |
| 115 Cookie / 115 目标目录 ID | `server-data/115.json`、`115_cookie.txt`、`settings.json` 的 `115_target_pid` | 只在做 115 时才要（扫码拿 Cookie） |
| 0bt0 站点账号 | `settings.json` → `site_account` / `site_secret` / `site_secret_key` | 只在做站点磁力监控时才要 |
| TMDB API key | `server-data/tmdb.json` → `apiKey` | 生成海报卡片 |
| 代理地址 | `settings.json` → `github_proxy` / `image_proxy` 等 | 访问 TMDB / Telegram 需要时填 |

---

## 四、AI 容易搞错的点（提前说明）

1. `ENV_123_CLIENT_ID` / `ENV_123_CLIENT_SECRET` **= 123 登录手机号 / 登录密码**，不是开放平台的 client id / secret。
2. 123 的 `accessToken`（`tgtodrive-site-watcher/123_web_token.json`）由 `P123Client(手机号, 密码)` 生成，临期会自动经 `docker exec TgtoDrive` 续期——所以 TgtoDrive 容器必须能跑。
3. `groupOpenid` 拿不到群列表，只能把机器人拉进群后 @ 一次，用 `resource-library/capture_group_openids.js` 抓。
4. 123 分享转存**不消耗** 115 云下载额度；123 单分享整包 > 500GB 会被规则跳过。
5. 群消息监听走的是**个人 QQ 号**（SnowLuma → AstrBot → monitor_115），不是官方机器人；官方机器人才负责发反馈。
6. 仓库里 `resource-library/AI-DEPLOY-ENTRY.md`、`INSTALL.md` 是早期 resource-library 的旧包说明，以根目录 README 和 docs/ 为准。
