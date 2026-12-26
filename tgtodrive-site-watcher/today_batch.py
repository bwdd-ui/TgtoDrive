#!/usr/bin/env python3
"""One-shot: submit every 0bt0 item whose displayed eztime falls on today."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import time
from pathlib import Path

import site_watcher as w

LOG = w.log


def parse_eztime(ez: str, now: dt.datetime) -> dt.datetime | None:
    ez = str(ez or "").strip()
    if ez in ("刚刚", "今天"):
        return now
    if ez == "昨天":
        return now - dt.timedelta(days=1)
    if ez in ("前天",):
        return now - dt.timedelta(days=2)
    m = re.match(r"(\d+)\s*分钟前", ez)
    if m:
        return now - dt.timedelta(minutes=int(m.group(1)))
    m = re.match(r"(\d+)\s*小时前", ez)
    if m:
        return now - dt.timedelta(hours=int(m.group(1)))
    m = re.match(r"(\d+)\s*天前", ez)
    if m:
        return now - dt.timedelta(days=int(m.group(1)))
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(ez, fmt)
        except ValueError:
            pass
    m = re.match(r"(\d{1,2})-(\d{1,2})$", ez)
    if m:
        try:
            return dt.datetime(now.year, int(m.group(1)), int(m.group(2)))
        except ValueError:
            pass
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    w.setup_logging()
    settings = w.load_settings()
    state = w.load_json(w.STATE_PATH, {"version": 1, "baseline_done": True, "seen_ezt": {}})
    token = w.ensure_token(settings)
    if not token:
        raise SystemExit("site token unavailable")
    site = w.SiteClient(settings, token)
    cloud = w.Cloud123(settings)
    now = dt.datetime.now(w.CST)
    today = now.date()

    found: dict[str, dict] = {}
    for sc in range(1, 10):
        for page in range(1, 12):
            try:
                items = site.latest(sc, page, 20)
            except Exception as exc:
                LOG.warning("list sc=%s page=%s failed: %s", sc, page, exc)
                break
            if not items:
                break
            for item in items:
                when = parse_eztime(item.get("eztime"), now)
                if not when or when.date() != today:
                    continue
                rid = str(item.get("id") or "")
                if not rid or rid in found:
                    continue
                found[rid] = {"item": item, "sc": sc, "page": page, "when": when}

    ordered = sorted(found.values(), key=lambda x: x["when"], reverse=True)
    LOG.info("today=%s, found %s item(s)", today, len(ordered))
    if args.dry_run:
        for x in ordered:
            it = x["item"]
            print(x["when"].strftime("%H:%M"), it.get("id"), it.get("title"), it.get("size") or it.get("zsize"), str(it.get("zname"))[:100])
        return 0

    seen = state.setdefault("seen_magnets", {})
    submitted = state.setdefault("submitted", [])
    seen_ezt = state.setdefault("seen_ezt", {})
    target_id = str(settings.get("target_dir_id") or "")
    target_name = str(settings.get("target_dir_name") or "")
    done = 0
    failed = 0

    for x in ordered:
        item = x["item"]
        seed_id = str(item.get("id") or "")
        code = w.item_code(item)
        title = str(item.get("title") or "")
        seed_name = str(item.get("zname") or "")
        try:
            magnet = site.magnet(seed_id)
            m = re.search(r"btih:([0-9a-fA-F]{32,40})", magnet)
            info_hash = m.group(1).lower() if m else magnet
            if info_hash in seen or any(r.get("hash") == info_hash for r in submitted):
                LOG.info("skip duplicate: %s", info_hash)
                continue
            result = cloud.add_task(magnet, target_id)
            rec = {
                "at": dt.datetime.now(w.CST).isoformat(timespec="seconds"),
                "site": "0bt0",
                "code": code,
                "title": title,
                "seed_id": seed_id,
                "seed_name": seed_name,
                "size": str(item.get("zsize") or item.get("size") or ""),
                "episode_key": w.episode_key(seed_name),
                "magnet": magnet,
                "hash": info_hash,
                "provider": "123",
                "target_dir_id": target_id,
                "target_dir_name": target_name,
                "response": result,
                "note": "today batch " + today.isoformat(),
            }
            submitted.append(rec)
            state["submitted"] = submitted[-500:]
            seen[info_hash] = {"at": rec["at"], "record": len(state["submitted"]) - 1}
            seen_ezt[code] = max(int(seen_ezt.get(code, 0)), w.item_ezt(item))
            state["today_batch"] = {"date": today.isoformat(), "found": len(ordered), "done": done + 1, "failed": failed}
            w.save_json(w.STATE_PATH, state)
            w.mirror_state(state)
            done += 1
            LOG.info("submitted %s/%s | %s | %s | task=%s", done, len(ordered), title, info_hash[:10], (result or {}).get("task_id"))
            time.sleep(1.2)
        except Exception as exc:
            failed += 1
            LOG.error("failed %s %s: %s", seed_id, title, exc)
            state["today_batch"] = {"date": today.isoformat(), "found": len(ordered), "done": done, "failed": failed}
            w.save_json(w.STATE_PATH, state)
            w.mirror_state(state)

    state["last_cycle_at"] = w.now_iso()
    w.save_json(w.STATE_PATH, state)
    w.mirror_state(state)
    LOG.info("today batch finished: found=%s done=%s failed=%s", len(ordered), done, failed)
    return 0 if failed == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
