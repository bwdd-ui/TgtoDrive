# TgtoDrive Python plugin: aggregated 115 cloud task records.
# Reads /app/db/tgtodrive_115_tasks.json (written by QQ relays/bridges and seed).
PLUGIN_MANIFEST = {
    "schema_version": 1,
    "id": "tgtodrive-115-tasks",
    "name": "115网盘任务记录",
    "version": "1.0.0",
    "description": "聚合查看 115 网盘的转存/离线任务记录（QQ 监控、0bt0 站点测试等）。",
    "author": "tgtodrive-115-tasks",
    "timeout": 30,
    "inputs": [
        {"name": "limit", "label": "最多显示条数", "type": "number", "default": 100, "min": 1, "max": 200},
        {"name": "keyword", "label": "标题/链接关键词（可选）", "type": "text", "default": ""},
    ],
}

import json
import sqlite3
from pathlib import Path

LEDGER = Path("/app/db/tgtodrive_115_tasks.json")
HISTORY_DB = Path("/app/db/TG_monitor-115.db")


def _load():
    try:
        return json.loads(LEDGER.read_text(encoding="utf-8"))
    except Exception:
        return {"tasks": []}


def _history_count():
    try:
        con = sqlite3.connect("file:%s?mode=ro" % HISTORY_DB, uri=True)
        try:
            return int(con.execute("SELECT COUNT(*) FROM messages").fetchone()[0])
        finally:
            con.close()
    except Exception:
        return None


def run(params, context):
    data = _load()
    tasks = list(data.get("tasks") or [])
    total = len(tasks)
    try:
        limit = int(params.get("limit", 100))
    except Exception:
        limit = 100
    limit = max(1, min(200, limit))
    kw = str(params.get("keyword") or "").strip().lower()
    if kw:
        tasks = [t for t in tasks if kw in json.dumps(t, ensure_ascii=False).lower()]
    tasks = sorted(tasks, key=lambda x: str(x.get("time") or ""), reverse=True)[:limit]

    rows = [[str(t.get("time") or ""), str(t.get("source") or ""), str(t.get("type") or ""),
             str(t.get("status") or ""), str(t.get("title") or ""), str(t.get("target") or ""),
             str(t.get("share_url") or "")] for t in tasks]
    hc = _history_count()
    summary = "115网盘任务记录：%s 条 · TgtoDrive 115转存历史：%s 条" % (total, hc if hc is not None else "?")
    components = [
        {"type": "heading", "text": "115网盘任务记录"},
        {"type": "text", "text": summary},
        {"type": "table", "label": "115任务", "headers": ["时间", "来源", "类型", "状态", "标题", "目标", "链接"], "rows": rows},
    ] if rows else [
        {"type": "heading", "text": "115网盘任务记录"},
        {"type": "text", "text": summary},
        {"type": "alert", "text": "暂无 115 任务记录。", "style": {"tone": "info"}},
    ]
    return {"summary": {"total": total, "shown": len(rows), "history_count": hc}, "tasks": tasks, "ui": components}
