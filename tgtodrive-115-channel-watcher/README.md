# TgtoDrive 115 Telegram 公开频道 watcher

轮询 115 网盘资源相关的公开 Telegram 频道，把新消息原样转发到 QQ 群 CF（通过资源库服务 `/api/115/relay`，由 115转存 机器人发群），并进入现有的 115 分享转存流水线（同一套规则、同一份 done 去重）。

## 频道（settings.json → channels）

- QukanMovie — 115影视资源分享频道（已有 TgtoDrive 原生 115 频道监控）
- lsp115 — 115网盘资源分享频道
- vip115hot — 懒狗集中营
- oneonefivewpfx — 115网盘资源收藏
- Channel_Shares_115 — Shares_115_Channel

## 文件

| 文件 | 说明 |
|---|---|
| `watcher.py` | 主程序；`--once` / `--loop` |
| `settings.json` | 频道列表、代理、轮询间隔（默认 300 秒） |
| `state.json` | 每个频道已处理到的 Telegram message id、全局 seen_codes |
| `watcher.log` | 运行日志 |

首次运行只记录当前最新 message id 作为基线，不处理历史消息；之后只看新消息。同一个分享码全局限一次（并跳过 `qqbot-done.json` 里已转存过的）。
常驻服务：`tgtodrive-115-channel-watcher.service`。
