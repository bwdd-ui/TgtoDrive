# TgtoDrive Python plugin: site magnet watcher records.
#
# Reads the state mirror written by tgtodrive-site-watcher:
#   /app/db/site_watcher_state.json

PLUGIN_MANIFEST = {
    "schema_version": 1,
    "id": "tgtodrive-site-records",
    "name": "站点磁力离线记录",
    "version": "1.2.0",
    "description": "查看 0bt0（不太灵）最新资源监控的新增磁力与 115/123 离线提交记录。",
    "author": "tgtodrive-site-watcher",
    "timeout": 30,
    "inputs": [
        {"name": "limit", "label": "最多显示条数", "type": "number", "default": 100, "min": 1, "max": 200},
        {"name": "keyword", "label": "片名/文件名关键词（可选）", "type": "text", "default": ""},
    ],
}

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

STATE_PATHS = [Path("/app/db/site_watcher_state.json")]
CST = timezone(timedelta(hours=8))


def _load_state():
    for path in STATE_PATHS:
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            continue
        except Exception as exc:
            raise RuntimeError("读取站点监控记录失败: %s: %s" % (path, exc))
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
            "error": "找不到 /app/db/site_watcher_state.json，请确认 tgtodrive-site-watcher 正在运行。",
            "ui": [{"type": "alert", "text": "找不到站点监控状态文件，请确认 tgtodrive-site-watcher 正在运行。", "style": {"tone": "warning"}}],
        }

    try:
        limit = int(params.get("limit", 100))
    except Exception:
        limit = 100
    limit = max(1, min(200, limit))
    keyword = str(params.get("keyword") or "").strip().lower()

    records = list(state.get("submitted") or [])
    total = len(records)
    if keyword:
        records = [r for r in records if keyword in str(r.get("title") or "").lower() or keyword in str(r.get("seed_name") or "").lower()]
    records = records[::-1][:limit]

    rows = []
    for rec in records:
        rows.append([
            _fmt_time(rec.get("at")),
            str(rec.get("provider") or ""),
            str(rec.get("target_dir_name") or ""),
            str(rec.get("title") or ""),
            str(rec.get("episode_key") or ""),
            str(rec.get("size") or ""),
            str(rec.get("seed_name") or ""),
        ])

    last_cycle = _fmt_time(state.get("last_cycle_at") or "")
    baseline = "已建立" if state.get("baseline_done") else "未建立（首轮只做基线）"
    components = [
        {"type": "heading", "text": "站点磁力离线记录"},
        {"type": "text", "text": "监控站点：0bt0（不太灵） · 基线：%s · 最近检查：%s · 已提交：%d 条" % (baseline, last_cycle or "-", total)},
    ]
    batch = state.get("today_batch") or {}
    if batch:
        components.append({"type": "text", "text": "今日批次（%s）：发现 %s 条 · 成功 %s 条 · 未解析 %s 条" % (
            batch.get("date") or "-", batch.get("found", 0), batch.get("done", 0), batch.get("failed", 0))})
        failures = batch.get("failed_items") or []
        if failures:
            components.append({"type": "alert", "text": "尚未离线：" + "；".join(
                "%s（%s）" % (x.get("title") or x.get("seed_id"), x.get("error") or "解析失败") for x in failures
            ), "style": {"tone": "warning"}})
    if state.get("last_errors"):
        components.append({"type": "alert", "text": "最近一轮有 %s 个错误，详见 watcher.log。" % state.get("last_errors"), "style": {"tone": "warning"}})
    if rows:
        components.append({"type": "table", "label": "最近提交", "headers": ["时间（北京时间）", "网盘", "目录", "片名", "集", "体积", "文件名"], "rows": rows})
    else:
        components.append({"type": "alert", "text": "暂无匹配记录。基线建立后，站点出现新资源才会提交。", "style": {"tone": "info"}})

    return {
        "summary": {
            "total": total,
            "shown": len(rows),
            "baseline_done": bool(state.get("baseline_done")),
            "last_cycle_at": state.get("last_cycle_at"),
            "last_errors": state.get("last_errors"),
        },
        "records": records,
        "ui": components,
    }