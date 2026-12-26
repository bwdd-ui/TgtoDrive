# 123 频道监控 → CF 群 中继

把 TgtoDrive「123 频道监控」抓到的**每一条**消息，用官方 QQ 机器人单独发一条到 CF 群。

## 数据源

TgtoDrive 容器内 `/app/db/TG_monitor-123.db` 的 `messages` 表：

| 字段 | 说明 |
|---|---|
| `msg_id` | 自增主键，作为增量游标 |
| `id` | TG 消息 ID |
| `message_url` | 原消息链接 |
| `target_url` | 抓到的 123 分享链接 |
| `transfer_status` | 转存状态 |
| `transfer_result` | 转存结果正文（含片名/画质/体积） |

## 推送

`POST http://127.0.0.1:3211/api/115/push`，头部 `X-Res-Token` 取自
`resource-library/server-data/115.json`，由官方 QQ 机器人发到 CF 群。

每条独立一条群消息，不合并、不节流。发送失败不推进游标，下一轮重发。

## 状态

`/vol1/1000/docker/tgtodrive/db/relay_123_to_cf_state.json` → `{"cursor": <msg_id>}`

首次启动只记录当前最大 `msg_id`，不回补历史，避免刷屏。

## 运维

```bash
systemctl status tgtodrive-123-relay
journalctl -u tgtodrive-123-relay -f
tail -f /vol1/@appshare/fn-deepseek-harness/tgtodrive-123-relay/relay.log
```

手动跑一轮：

```bash
sudo python3 /vol1/@appshare/fn-deepseek-harness/tgtodrive-123-relay/relay_123_to_cf.py --once
```