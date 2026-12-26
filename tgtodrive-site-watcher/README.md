# TgtoDrive 站点磁力监控（0bt0 / 不太灵）

监控「不太灵」站点的最新资源列表，发现新增条目后取磁力链接，按 TMDB 信息校验并推送到官方 QQ 机器人 CF 群；同时提交 **123 云盘**和 **115 云盘（待归档）** 离线下载，并写入 TgtoDrive 插件可读的记录文件。

实现参考 `bwdd-ui/resource-library` 的站点监控逻辑，但提交端使用 TgtoDrive 里同一套 123 账号：站点监控仍在独立 sidecar，TgtoDrive 的 123 登录态、目录和插件记录保持权威。

## 工作流

1. 每 10 分钟请求站点 `getTList?sc=1..5&page=1&limit=20`。
2. 首次运行只建立基线，不提交历史资源。
3. 之后按 `mv/idcode` 归组，用 `ezt` 判断新增；按集数/版本分组，选质量最高、体积最大的候选。
4. 请求 `recordMagnetView` 获取 `magnet:?xt=urn:btih:...`。
5. 用 TgtoDrive 内 `P123Client` 取得的 123 web token，调 `/b/api/v2/offline_download/task/resolve` 与 `/task/submit`，目标目录 `TTD频道监控`（`57744923`）。
   - 站点磁力默认不带 tracker，提交前补 4 个公共 tracker；否则 123 会返回 `result=1 / err_code=3`。
   - 只勾选视频文件，避免把种子里的广告 PNG 一起离线。
6. 同时用 115 Cookie 调 `web/lixian/?ct=lixian&ac=add_task_url`，目标 `待归档`（`3588683698595170160`）。
7. 通过官方 QQ 机器人的 `/api/115/push_image` 把影片详情卡片和磁力链接作为同一条富媒体消息发到 CF 群，并发送 115 离线反馈。
8. 记录写入 `state.json`，并镜像到 `/vol1/1000/docker/tgtodrive/db/site_watcher_state.json`。

`state.json` 按 `btih` 分别记录 123/115 目标完成状态（`target_done`），某一目标失败只重试该目标，不会重复提交已成功的目标；CF 图文通过 `notified` 去重。过滤项默认排除 ISO 原盘、`.ts` 视频流和小于 500MB 的文件；TMDB 搜索失败不缓存永久未命中，交易日超过 `tmdb_release_days`（默认 180 天）的作品跳过。

## 文件

| 文件 | 说明 |
|---|---|
| `site_watcher.py` | 主程序，支持 `--once` / `--loop` / `--dry-run` |
| `settings.json` | 站点、分类、目标目录、轮询参数（600 权限） |
| `123_web_token.json` | 123 web authorToken（由 TgtoDrive 的 P123Client 自动续期，600 权限） |
| `115_cookie.txt` | 早期 115 验证用 Cookie（当前提交端不走它） |
| `site_token.json` | 站点 access_token 与到期时间（自动维护） |
| `site_login.js` + `libeq.js` + `js/` | 站点算式验证码 OCR 自动续登 |
| `state.json` | 基线、已见 ezt、已提交磁力、提交记录 |
| `site_records_plugin.py` | TgtoDrive「我的插件」记录查看器（已导入） |
| `watcher.log` | 运行日志 |

## 运维命令

```bash
systemctl status tgtodrive-site-watcher
journalctl -u tgtodrive-site-watcher -f
tail -f /vol1/@appshare/fn-deepseek-harness/tgtodrive-site-watcher/watcher.log
```

手动预览（不提交）：

```bash
cd /vol1/@appshare/fn-deepseek-harness/tgtodrive-site-watcher
sudo python3 site_watcher.py --once --dry-run
```

## 修改监控范围

编辑 `settings.json`：

- `categories`: 默认 `[1,2,3,4,5]`（电影/剧集/综艺/动漫等）
- `max_per_run`: 每轮最多提交数，默认 5
- `min_seed_mb`: 体积下限，默认 500
- `exclude_iso` / `exclude_ts`: 默认过滤原盘和 TS
- `submit_mode`: `123`（当前）；`target_dir_id`: `57744923`（TTD频道监控）
- `123_token_file`: 123 web token 文件
- `tgto_container`: `TgtoDrive`
- `tmdb_release_days`: 默认 180（0 关闭）
- `poll_seconds`: 默认 600

改完 `sudo systemctl restart tgtodrive-site-watcher`。

## 记录查看

TgtoDrive → 实用工具 → 我的插件 → **站点磁力离线记录**（`tgtodrive-site-records`）。

也可以直接看：

- `/vol1/@appshare/fn-deepseek-harness/tgtodrive-site-watcher/state.json` → `submitted`
- `watcher.log`
- `journalctl -u tgtodrive-site-watcher`

## 站点登录态

站点 token 当前有效到 2026-12-29。到期前 1 天会自动尝试本地 OCR 登录；若 OCR 失败，会从私有仓库 `server-data/115.json` 读取较新的 `siteToken`。两条路都失败时，把新的站点 token 填回 `site_token.json` 即可。

123 web token 当前有效到 **2027-03-22**；临期时 watcher 会在 `TgtoDrive` 容器里调用 `P123Client` 自动续期，凭据直接读容器内 `db/user.env`，不会出现在 watcher 日志。