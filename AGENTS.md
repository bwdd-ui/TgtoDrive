# 项目规则（115 / 123 资源转存）

本工作区（`/vol1/@appshare/fn-deepseek-harness`）的 TgtoDrive / QQ 资源库转存规则，以
`tgtodrive-suite/docs/转存规则.md` 为**唯一权威**（判定顺序、跳过/失败/成功分类、通知策略、存量库、参数总表、变更流程）。
改动转存规则或参数前先读它；改完同步文档「变更记录」与 `tgtodrive-suite` 仓库。

## 硬规则（不可违反，除非用户明确要求修改本文件）

1. **跳过静默**：被规则跳过的分享不转发原消息、不发任何反馈（纯跳过一条消息都不发；带 `msg_id` 也不回）。例外：消息级「全部已转存」属于重复消息，有 `msg_id` 时回一条提示。
2. **失败必反馈**：转存失败必须发失败反馈（混合批次、无 `msg_id` 也要发）；失败反馈只列失败项，不列跳过项。
3. **原消息仅成功转发**：只有出现成功转存才把原消息发到 CF 群；成功反馈不列跳过项。
4. **先判跳过**：「分享文件 >800 / 目录 >600」算**规则跳过**（不是失败）；分享 >1TB 用 `shareinfo.file_size` 快速预判，不遍历整棵目录树。
5. **存量去重优先**：文件级过滤先做存量去重（影库目录树优先 + 旧库 legacy 兜底 + 本地增量；无年份文件名用「片名→年份」映射补年份），再走上映日期 / 年份 / 命名规则。
6. **待归档不改名**：`RENAME_ON_ARCHIVE=false`、`DELETE_NON_VIDEO=false`、`isArchiveTarget()` 兜底；任何改名/删除入口都不得动「待归档」目录（pid `3588683698595170160`）。
7. **改规则/改配置前先说明影响**；覆盖前备份（`qqbot.json`、存量文件等）。

## 常用位置

- 代码：`resource-library/lib115.js`（115 过滤链 / 存量）、`resource-library/qqbot.js`（结果分类 / 反馈）、`resource-library/lib123share.js`
- 配置：`resource-library/server-data/qqbot.json`、`115.json`、`bots.json`
- 存量：`resource-library/server-data/stock-fingerprints.json`、`115片级存量.json`、`影库片名年份.json`、`*-legacy.json`、`本地增量存量.json`
- 构建存量：`node build-stock-from-tree.js <目录树.txt> --write`（重建后重启 `tgtodrive-qq-official`）
- 仓库：`tgtodrive-suite/`（线上改动同步过去后 commit / push）
