#!/usr/bin/env python3
"""把 TgtoDrive「123 频道监控」的每条消息，通过官方 QQ 机器人推到 CF 群。

数据源：TgtoDrive 容器内 /app/db/TG_monitor-123.db 的 messages 表
       （msg_id 自增，作为增量游标）

推送：官方 QQ 机器人 http://127.0.0.1:3211/api/115/post（Markdown 卡片）
      鉴权头 X-Res-Token 取自 resource-library/server-data/115.json
      标题固定为「📡 123转存反馈」，与 115 的「📡 115转存反馈」区分

每条消息单独一条群消息，不做合并、不做节流；发送失败不推进游标，
下一轮会重发（保证「每一条都要发」）。
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent
STATE_PATH = Path("/vol1/1000/docker/tgtodrive/db/relay_123_to_cf_state.json")
LOG_PATH = BASE_DIR / "relay.log"
CONTAINER = "TgtoDrive"
DB_IN_CONTAINER = "/app/db/TG_monitor-123.db"
DB_LOCAL_TMP = BASE_DIR / "TG_monitor-123.snapshot.db"
PUSH_URL = "http://127.0.0.1:3211/api/115/post"
TOKEN_FILE = Path("/vol1/@appshare/fn-deepseek-harness/resource-library/server-data/115.json")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("relay123")


def load_state() -> dict[str, Any]:
    try:
        data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except FileNotFoundError:
        return {}
    except Exception as exc:
        log.warning("读取状态失败: %s", exc)
        return {}


def save_state(state: dict[str, Any]) -> None:
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, STATE_PATH)


def snapshot_db() -> sqlite3.Connection | None:
    """把容器内数据库快照到本地，避免和 TgtoDrive 抢 WAL 锁。"""
    try:
        subprocess.run(
            ["docker", "cp", f"{CONTAINER}:{DB_IN_CONTAINER}", str(DB_LOCAL_TMP)],
            check=True, capture_output=True, timeout=120,
        )
    except Exception as exc:
        log.warning("快照 123 监控库失败: %s", exc)
        return None
    try:
        return sqlite3.connect(f"file:{DB_LOCAL_TMP}?mode=ro", uri=True)
    except Exception as exc:
        log.warning("打开快照库失败: %s", exc)
        return None


def fetch_rows(cursor: int, limit: int = 200) -> list[tuple]:
    conn = snapshot_db()
    if conn is None:
        return []
    try:
        return conn.execute(
            "SELECT msg_id, id, date, message_url, target_url, transfer_status, transfer_result "
            "FROM messages WHERE msg_id > ? ORDER BY msg_id ASC LIMIT ?",
            (cursor, limit),
        ).fetchall()
    except Exception as exc:
        log.warning("查询消息失败: %s", exc)
        return []
    finally:
        conn.close()


def token() -> str:
    try:
        return str(json.loads(TOKEN_FILE.read_text(encoding="utf-8")).get("token") or "")
    except Exception as exc:
        log.warning("读取官方机器人 token 失败: %s", exc)
        return ""


def _brief(result: Any) -> str:
    """取 TgtoDrive transfer_result 正文，丢掉追加的「消息内容/链接」尾巴。"""
    body = str(result or "").strip()
    brief = re.split(r"(?:消息内容|消息链接|原消息)\s*[:：]", body)[0]
    kept = []
    for line in brief.splitlines():
        if re.match(r"^\s*(?:消息内容|消息链接|原消息|链接)\s*[:：]\s*\S*$", line):
            continue
        if line.strip() in ("✅123云盘转存成功", "❌123云盘秒传链接转存失败"):
            continue
        kept.append(line)
    return "\n".join(kept).strip()


def _title_of(brief: str, origin_url: str) -> str:
    m = re.search(r"名称\s*[：:]\s*([^\n]{1,90}?)(?=📁|📦|📼|🖥|🎥|🔊|🔄|✅|🔗|$)", brief)
    if m:
        return m.group(1).strip()
    first = next((x.strip() for x in brief.splitlines() if x.strip()), "")
    if first:
        return re.sub(r"^🎬\s*", "", first)[:80]
    return str(origin_url or "123 频道消息")[:80]


def _split_meta(text: str) -> list[str]:
    """把「🎬名称：…📁类型：…📦大小：…」拆成多行。"""
    t = re.sub(r"(?=[🎬📁📦📼🖥🎥🔊🔄✅🔗])", "\n", str(text or ""))
    return [x.strip() for x in t.splitlines() if x.strip()]


def build_text(row: tuple) -> str:
    """生成与 115 反馈同款的 Markdown 卡片（## 标题 + > 引用）。"""
    _msg_id, tg_id, date, message_url, target_url, status, result = row
    ok = "成功" in str(status or "") and "失败" not in str(status or "")
    brief = _brief(result)
    title = _title_of(brief, message_url)
    lines = []
    lines.append("✅ 1 个分享转存成功" if ok else "⏭️ 1 个分享全部跳过")
    lines.append(("✅ " if ok else "⏭️ ") + title)
    meta = _split_meta(brief)
    # 第一行通常是「🎬名称：…」，已经作为标题，去掉
    meta = [x for x in meta if not re.search(r"名称\s*[：:]", x)]
    for l in meta[:8]:
        clean = re.sub(r"^[^\w\u4e00-\u9fff]+", "", l).strip()
        if re.match(r"^链接\s*[：:]", clean):
            continue  # 下面已有 🔗 行
        if clean:
            lines.append("　" + clean[:200])
    if target_url:
        lines.append("🔗 " + target_url)
    if not ok:
        lines.append("　该频道消息已跳过，不再重试。")
    body = "\n".join(line if line.startswith("　") else "> " + line for line in lines)
    # 引用块需要每个非空行都带 >
    quoted = "\n".join(("" if not line.strip() else (line if line.startswith(">") else "> " + line)) for line in lines)
    md = "## 📡 123转存反馈（TGtoDrive）\n\n" + quoted
    return md


def push(text: str, tok: str) -> bool:
    import requests

    try:
        r = requests.post(PUSH_URL, json={"md": text, "bot": "123_transfer"}, headers={"X-Res-Token": tok}, timeout=60)
        if r.status_code != 200:
            log.warning("推送失败 HTTP %s: %s", r.status_code, r.text[:200])
            return False
        data = r.json()
        results = data.get("results") or []
        sent = sum(int(x.get("sent") or 0) for x in results)
        if sent <= 0:
            log.warning("推送未确认: %s", json.dumps(data, ensure_ascii=False)[:200])
            return False
        return True
    except Exception as exc:
        log.warning("推送异常: %s", exc)
        return False


def run_once(state: dict[str, Any], tok: str, limit: int = 200) -> int:
    cursor = int(state.get("cursor") or 0)
    if cursor == 0:
        # 首次运行：只记录当前最大 msg_id，不回补历史，避免刷屏
        rows = fetch_rows(0, 1)
        conn = snapshot_db()
        if conn is not None:
            try:
                mx = conn.execute("SELECT COALESCE(MAX(msg_id), 0) FROM messages").fetchone()[0]
            finally:
                conn.close()
            state["cursor"] = int(mx)
            save_state(state)
            log.info("首次运行，游标设为 %s（不回补历史）", mx)
        return 0

    posted = 0
    for row in fetch_rows(cursor, limit):
        text = build_text(row)
        if not push(text, tok):
            log.warning("消息 %s 推送失败，暂停本轮，保持游标 %s", row[0], cursor)
            break
        cursor = int(row[0])
        posted += 1
        state["cursor"] = cursor
        save_state(state)
        time.sleep(1.0)
    if posted:
        log.info("本轮推送 %s 条，游标 -> %s", posted, cursor)
    return posted


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--interval", type=int, default=60)
    args = ap.parse_args()

    state = load_state()
    tok = token()
    if not tok:
        log.error("没有官方机器人 token，退出")
        return 1

    if args.once or not args.loop:
        run_once(state, tok)
        return 0

    log.info("123频道监控 → CF 群 中继已启动（interval=%ss）", args.interval)
    while True:
        try:
            run_once(state, tok)
        except Exception as exc:
            log.error("循环异常: %s", exc)
        time.sleep(max(10, args.interval))


if __name__ == "__main__":
    raise SystemExit(main())