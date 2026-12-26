# TgtoDrive 123 云盘秒传链接频道 watcher

TgtoDrive 自带的 123 频道监控只识别普通 123 分享链接，不识别 `123FLCPV2$...` / `123FSLinkV2$...` 秒传链接。本目录是一个旁路 watcher：

- 轮询 TgtoDrive 的 `ENV_TG_CHANNEL` 里的频道，外加 `settings.json` 的 `extra_channels`（默认 `https://t.me/Pan123Movie`，该频道只发 123FSLinkV2 秒传链接）
- 发现新的秒传链接后，按 123FastLink JSON 格式解析（把 base62 etag 转成 hex）
- 调 TgtoDrive 自己的 `POST /api/save_json`（同「123云盘 → 转存与秒传 JSON」），目标目录默认取 123 频道监控的保存目录 `ENV_123_UPLOAD_PID`

## 文件

| 文件 | 说明 |
|---|---|
| `fastlink_watcher.py` | 主程序；支持 `--once` / `--loop` |
| `fastlink_records_plugin.py` | TgtoDrive「我的插件」用的单文件插件：123云盘秒传记录（已导入） |
| `settings.json` | TgtoDrive 地址、登录账号、额外频道、轮询间隔（默认 300 秒） |
| `state.json` | 每个频道已处理到的 Telegram message id（自动维护） |
| `watcher.log` | 运行日志 |

watcher 每次保存 state 时还会在 `/vol1/1000/docker/tgtodrive/db/fastlink_watcher_state.json`（容器内 `/app/db/fastlink_watcher_state.json`）写一份镜像，供 TgtoDrive 插件「123云盘秒传记录」读取。

首次运行会记录当前各频道的最新 message id 作为基线，不处理历史消息；之后只看新消息。

## 运行

已由 systemd 服务 `tgtodrive-fastlink-watcher.service` 常驻（开机自启）：

```bash
systemctl status tgtodrive-fastlink-watcher
journalctl -u tgtodrive-fastlink-watcher -f
```

手动跑一次：

```bash
python3 /vol1/@appshare/fn-deepseek-harness/tgtodrive-fastlink/fastlink_watcher.py --once
```

## 解析规则

- `123FLCPV2$<commonPath>%<etag>#<size>#<path>$...`：`%` 前是公共路径
- `123FSLinkV2$<etag>#<size>#<path>$...`：无公共路径
- etag 为 base62（若本身已是 32 位 hex 则原样保留，与 123 助手 `validEtag` 逻辑一致）
