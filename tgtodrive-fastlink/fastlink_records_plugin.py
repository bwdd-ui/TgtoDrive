# TgtoDrive Python plugin: view 123 cloud fast-link watcher records.
#
# Import via: 实用工具 → 我的插件 → 导入插件
# It reads the state mirror written by tgtodrive-fastlink-watcher:
#   /app/db/fastlink_watcher_state.json

PLUGIN_MANIFEST = {
    "schema_version": 1,
    "id": "tgtodrive-fastlink-records",
    "name": "123云盘秒传记录",
    "version": "1.0.0",
    "description": "查看 123 云盘秒传链接频道 watcher 的转传记录（最近提交的消息和文件）。",
    "author": "tgtodrive-fastlink-watcher",
    "timeout": 30,
    "inputs": [
        {"name": "limit", "label": "最多显示条数", "type": "number", "default": 50, "min": 1, "max": 200},
        {"name": "keyword", "label": "文件名关键词（可选）", "type": "text", "default": ""},
    ],
}

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

STATE_PATHS = [
    Path("/app/db/fastlink_watcher_state.json"),
]

CST = timezone(timedelta(hours=8))


def _load_state():
    for path in STATE_PATHS:
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            continue
        except Exception as exc:
            raise RuntimeError("读取秒传记录文件失败: %s: %s" % (path, exc))
    return None


def _fmt_time(raw):
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00")).astimezone(CST).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return str(raw or "")


def run(params, context):
    state = _load_state()
    if state is None:
        return {
            "error": "找不到 /app/db/fastlink_watcher_state.json，请确认 tgtodrive-fastlink-watcher 正在运行。",
            "ui": [{"type": "alert", "text": "找不到秒传记录文件，请确认 tgtodrive-fastlink-watcher 正在运行。", "style": {"tone": "warning"}}],
        }

    try:
        limit = int(params.get("limit", 50))
    except Exception:
        limit = 50
    limit = max(1, min(200, limit))
    keyword = str(params.get("keyword") or "").strip().lower()

    records = []
    for channel, ch in (state.get("channels") or {}).items():
        for rec in ch.get("submitted") or []:
            files = rec.get("files") or []
            records.append({
                "channel": channel,
                "message_id": rec.get("message_id"),
                "time": _fmt_time(rec.get("at")),
                "files": files,
            })

    records.sort(key=lambda r: (int(r.get("message_id") or 0), str(r.get("time") or "")), reverse=True)
    total = len(records)
    if keyword:
        records = [r for r in records if any(keyword in str(f).lower() for f in r["files"])]
    shown = records[:limit]

    rows = []
    for r in shown:
        rows.append([
            str(r.get("time") or ""),
            str(r.get("channel") or ""),
            str(r.get("message_id") or ""),
            "\n".join(str(f) for f in r["files"]),
        ])

    if shown:
        components = [
            {"type": "heading", "text": "123 云盘秒传记录"},
            {"type": "text", "text": "共 %d 条记录，显示 %d 条。最近更新：%s" % (total, len(shown), state.get("last_cycle_at") or "-")},
            {"type": "table", "label": "最近秒传记录", "headers": ["时间（北京时间）", "频道", "消息 ID", "文件"], "rows": rows},
        ]
    else:
        components = [
            {"type": "heading", "text": "123 云盘秒传记录"},
            {"type": "alert", "text": "没有符合条件的秒传记录。", "style": {"tone": "info"}},
        ]

    return {
        "summary": {"total": total, "shown": len(shown), "last_cycle_at": state.get("last_cycle_at")},
        "records": shown,
        "ui": components,
    }
