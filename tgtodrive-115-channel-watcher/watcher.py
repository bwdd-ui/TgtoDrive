#!/usr/bin/env python3
"""115 公开 Telegram 频道订阅 → QQ群 CF 转发 → 按现有 115 规则转存。

轮询 t.me/s/<channel>，发现包含 115 网盘分享链接的新消息后：
  1) 把原消息文本（附「—— 来自TG频道 xxx」）POST 到资源库服务 /api/115/relay；
     服务端用 115转存 机器人发到 CF 群，并走与 115 QQ 群相同的转存流水线/规则。
  2) 用频道 + message id 做游标，首次只建基线；每个分享码全局限一次。

Run:  python3 watcher.py --once   /  --loop
"""
from __future__ import annotations

import argparse
import html
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

BASE_DIR = Path(__file__).resolve().parent
SETTINGS_PATH = BASE_DIR / "settings.json"
STATE_PATH = BASE_DIR / "state.json"
LOG_PATH = BASE_DIR / "watcher.log"
SERVER_115_JSON = Path("/vol1/@appshare/fn-deepseek-harness/resource-library/server-data/115.json")
QQBOT_DONE = Path("/vol1/@appshare/fn-deepseek-harness/resource-library/server-data/qqbot-done.json")

LINK_RE = re.compile(r"(?:https?://)?(?:www\.)?115(?:cdn)?\.com/s/([0-9A-Za-z]+)", re.I)
HREF_115 = re.compile(r"https?://(?:www\.)?115(?:cdn)?\.com/s/[0-9A-Za-z]+[^\s\"'<>]*", re.I)

log = logging.getLogger("tgtodrive-115-channel")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def load_settings() -> dict[str, Any]:
    try:
        return json.loads(SETTINGS_PATH.read_text(encoding="utf-8"))
    except Exception as exc:
        log.warning("load settings failed: %s", exc)
        return {}


def load_state() -> dict[str, Any]:
    try:
        d = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        if isinstance(d, dict) and isinstance(d.get("channels"), dict):
            return d
    except FileNotFoundError:
        pass
    except Exception as exc:
        log.warning("load state failed: %s", exc)
    return {"version": 1, "channels": {}}


def save_state(state: dict[str, Any]) -> None:
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, STATE_PATH)


def html_to_text(fragment: str) -> str:
    fragment = re.sub(r"<br\s*/?>", "\n", fragment, flags=re.I)
    # show href for anchors whose visible text isn't the URL (e.g. 点击查看/直达链接)
    def _a(m: re.Match) -> str:
        href = html.unescape(m.group(1) or "")
        inner = re.sub(r"<[^>]+>", "", m.group(2) or "")
        inner = html.unescape(inner).strip()
        if HREF_115.search(href):
            return (inner + "\n" + href) if inner and href not in inner else (href if href else inner)
        return inner
    fragment = re.sub(r"""<a[^>]*?href=["']([^"']*)["'][^>]*>(.*?)</a>""", _a, fragment, flags=re.I | re.S)
    fragment = re.sub(r"<[^>]+>", "", fragment)
    fragment = html.unescape(fragment)
    return fragment.replace("\u200b", "").replace("\xa0", " ").strip()


def parse_page(page_html: str) -> list[dict[str, Any]]:
    starts = list(re.finditer(r'<div[^>]*\bdata-post="([^"]+)"[^>]*>', page_html))
    out: list[dict[str, Any]] = []
    for i, m in enumerate(starts):
        post = m.group(1).split("/")[-1]
        if not post.isdigit():
            continue
        end = starts[i + 1].start() if i + 1 < len(starts) else len(page_html)
        block = page_html[m.start():end]
        tm = re.search(r'<div[^>]*class="[^"]*tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', block, re.S)
        text = html_to_text(tm.group(1)) if tm else ""
        # 115 links can live only in <a href> (QukanMovie) — scan the whole block too.
        hrefs = []
        for h in re.findall(r'href="([^"]+)"', block):
            h = html.unescape(h).strip()
            if HREF_115.search(h) and h not in hrefs:
                hrefs.append(h)
        for h in hrefs:
            if h not in text:
                text = (text + "\n" + h).strip()
        out.append({"id": int(post), "text": text})
    out.sort(key=lambda x: x["id"])
    return out


def fetch_channel(username: str, proxies: dict[str, str] | None, timeout: int) -> list[dict[str, Any]]:
    url = f"https://t.me/s/{username}"
    r = requests.get(url, headers={"User-Agent": "Mozilla/5.0 (compatible; tgtodrive-115-channel-watcher/1.0)"},
                     proxies=proxies or None, timeout=timeout)
    r.raise_for_status()
    return parse_page(r.text)


def read_token() -> str:
    try:
        return str(json.loads(SERVER_115_JSON.read_text(encoding="utf-8")).get("token") or "")
    except Exception:
        return ""


def load_qqbot_done() -> set[str]:
    try:
        d = json.loads(QQBOT_DONE.read_text(encoding="utf-8"))
        return {str(k).lower() for k in (d or {}).keys()}
    except Exception:
        return set()


def link_codes(text: str) -> list[str]:
    return [m.group(1).lower() for m in LINK_RE.finditer(text or "")]


def post_relay(api_base: str, token: str, text: str, username: str, timeout: int) -> bool:
    payload = {"text": text, "src": "TG:" + username, "bot": "115_transfer"}
    r = requests.post(api_base.rstrip("/") + "/api/115/relay", json=payload,
                      headers={"X-Res-Token": token}, timeout=max(timeout, 60))
    try:
        out = r.json()
    except Exception:
        out = {}
    ok = r.status_code == 200 and bool(out.get("ok"))
    if not ok:
        log.warning("relay failed channel=%s http=%s body=%s", username, r.status_code, r.text[:200])
    return ok


def cycle(settings: dict[str, Any], state: dict[str, Any]) -> int:
    channels = settings.get("channels") or []
    proxy_url = str(settings.get("proxy") or "").strip()
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
    timeout = int(settings.get("timeout_seconds", 30))
    api_base = str(settings.get("api_base") or "http://127.0.0.1:3211")
    pause = float(settings.get("relay_min_interval_sec", 3.2) or 3.2)
    token = read_token()
    done = load_qqbot_done()
    global_seen = state.setdefault("seen_codes", {})
    total = 0

    for username in channels:
        try:
            messages = fetch_channel(str(username), proxies, timeout)
        except Exception as exc:
            log.warning("channel %s fetch failed: %s", username, exc)
            continue
        if not messages:
            log.info("channel %s: no messages parsed", username)
            continue

        ch = state["channels"].setdefault(str(username).lower(), {"last_message_id": 0})
        last = int(ch.get("last_message_id") or 0)
        mx = max(m["id"] for m in messages)

        if last == 0:
            ch["last_message_id"] = mx
            ch["baseline_at"] = now_iso()
            log.info("channel %s: baseline=%s (existing messages skipped)", username, mx)
            save_state(state)
            continue

        for msg in messages:
            if msg["id"] <= last:
                continue
            codes = link_codes(msg["text"])
            if not codes:
                ch["last_message_id"] = msg["id"]
                save_state(state)
                continue
            fresh = [c for c in codes if c not in global_seen and c not in done]
            if not fresh:
                log.info("channel %s message %s: already seen/done (%s), skip", username, msg["id"], ",".join(codes))
                ch["last_message_id"] = msg["id"]
                save_state(state)
                continue
            text = msg["text"].strip() + "\n\n—— 来自TG频道 " + str(settings.get("display_names", {}).get(str(username), username))
            if post_relay(api_base, token, text, str(username), timeout):
                for c in codes:
                    global_seen[c] = now_iso()
                ch["last_message_id"] = msg["id"]
                ch.setdefault("submitted", []).append({"message_id": msg["id"], "at": now_iso(), "codes": codes})
                ch["submitted"] = ch["submitted"][-100:]
                total += 1
                log.info("channel %s message %s: relayed %d link(s)", username, msg["id"], len(codes))
            else:
                log.warning("channel %s message %s: relay failed, will retry", username, msg["id"])
                break  # retry this message in next cycle
            save_state(state)
            time.sleep(pause)

        if mx < last:
            ch["last_message_id"] = mx
        save_state(state)

    state["last_cycle_at"] = now_iso()
    save_state(state)
    return total


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--loop", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(LOG_PATH, encoding="utf-8")])
    settings = load_settings()
    state = load_state()
    if args.once or not args.loop:
        try:
            n = cycle(settings, state)
            log.info("cycle done: %d new relay(s)", n)
            return 0
        except Exception:
            log.exception("cycle failed")
            return 1
    log.info("tgtodrive 115 channel watcher starting (poll=%ss channels=%s)", settings.get("poll_seconds", 300), settings.get("channels"))
    while True:
        try:
            cycle(settings, state)
        except Exception:
            log.exception("cycle failed")
        time.sleep(int(settings.get("poll_seconds", 300)))


if __name__ == "__main__":
    raise SystemExit(main())
