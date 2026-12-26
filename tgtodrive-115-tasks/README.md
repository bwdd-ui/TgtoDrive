# TgtoDrive 115网盘任务记录

TgtoDrive 插件 `tgtodrive-115-tasks` 的聚合记录。

- 插件：`tgtodrive-115-tasks` → 实用工具 → 我的插件 →「115网盘任务记录」
- 数据文件：`/vol1/1000/docker/tgtodrive/db/tgtodrive_115_tasks.json`
- 内置 115 转存历史：`/api/transfer-history?source=115网盘`（已补入 1 条自测记录）

写入方：
- `tgtodrive-qq-relay`：SnowLuma 个人号 QQ 监控的 115 转存成功记录
- `resource-library/qqbot.js`：官方 QQ 机器人转存成功记录（`log('ok','转存成功...')` 时写入）
- 手动测试/一次性记录

相关服务：`tgtodrive-qq-relay.service`、`tgtodrive-qq-official.service`、`tgtodrive-site-watcher.service`
