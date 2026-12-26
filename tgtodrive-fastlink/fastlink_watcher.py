#!/usr/bin/env python3
"""
TgtoDrive 123 fast-link channel watcher.

TgtoDrive's built-in 123 channel monitor only understands ordinary share URLs.
This sidecar watches the same public channels for 123 cloud fast links
(`123FLCPV2$...` / `123FSLinkV2$...`), converts them to the standard
123FastLink JSON shape, and submits them through TgtoDrive's own
`POST /api/save_json` endpoint (the same endpoint as
123云盘 → 转存与秒传 JSON).

Run:  python3 fastlink_watcher.py --once     # one cycle
      python3 fastlink_watcher.py --loop     # keep polling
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
USER_ENV_PATH = Path("/vol1/1000/docker/tgtodrive/db/user.env")
# Mirror of state.json inside the container's /app/db volume so the
# TgtoDrive Python plugin "123云盘秒传记录" can read the same records.
MIRROR_STATE_PATH = Path("/vol1/1000/docker/tgtodrive/db/fastlink_watcher_state.json")

BASE62 = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
FASTLINK_RE = re.compile(r"123(?:FLCPV2|FSLinkV2)\$")
HEX32_RE = re.compile(r"^[0-9a-fA-F]{32}$")
CHANNEL_RE = re.compile(r"(?:t\.me|telegram\.me)/(?:s/)?([A-Za-z0-9_]+)")

log = logging.getLogger("tgtodrive-fastlink")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def read_user_env(key: str, default: str | None = None) -> str | None:
    """Read one KEY=value line from TgtoDrive's persisted settings file."""
    try:
        with open(USER_ENV_PATH, "r", encoding="utf-8", errors="ignore") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                if k.strip() == key:
                    return v.strip()
    except OSError:
        pass
    return default


def load_settings() -> dict[str, Any]:
    try:
        return json.loads(SETTINGS_PATH.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except Exception as exc:  # keep the loop alive on a bad file
        log.error("读取 settings.json 失败: %s", exc)
        return {}


def load_state() -> dict[str, Any]:
    try:
        data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("channels"), dict):
            return data
    except FileNotFoundError:
        pass
    except Exception as exc:
        log.error("读取 state.json 失败: %s", exc)
    return {"version": 1, "channels": {}}


def save_state(state: dict[str, Any]) -> None:
    text = json.dumps(state, ensure_ascii=False, indent=2) + "\n"
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, STATE_PATH)
    try:
        MIRROR_STATE_PATH.write_text(text, encoding="utf-8")
    except OSError as exc:
        log.warning("write state mirror failed: %s", exc)


def channel_username(url_or_name: str) -> str | None:
    """Accept https://t.me/foo, https://t.me/s/foo, telegram.me/foo, @foo or foo."""
    value = str(url_or_name or "").strip()
    m = CHANNEL_RE.search(value)
    if m:
        return m.group(1)
    value = value.lstrip("@").strip()
    if value and re.fullmatch(r"[A-Za-z0-9_]+", value):
        return value
    return None


def resolve_channels(settings: dict[str, Any]) -> list[str]:
    """Configured TgtoDrive channels + the fast-link-capable channels in settings."""
    raw: list[str] = []

    for item in settings.get("channels", []) or []:
        raw.append(str(item))

    for item in (read_user_env("ENV_TG_CHANNEL") or "").replace(",", "|").split("|"):
        if item.strip():
            raw.append(item.strip())

    for item in settings.get("extra_channels", []) or []:
        raw.append(str(item))

    out: list[str] = []
    seen: set[str] = set()
    for item in raw:
        u = channel_username(item)
        if u and u.lower() not in seen:
            seen.add(u.lower())
            out.append(u)
    return out


def _message_text_from_html(fragment: str) -> str:
    """Turn a Telegram message HTML fragment into plain text (newlines kept)."""
    fragment = re.sub(r"<br\s*/?>", "\n", fragment, flags=re.I)
    fragment = re.sub(r"<[^>]+>", "", fragment)
    fragment = html.unescape(fragment)
    return fragment.replace("\u200b", "").replace("\xa0", " ")


def parse_page(page_html: str) -> list[dict[str, Any]]:
    """Extract message blocks: [{"id": int, "text": str}]."""
    starts = list(re.finditer(r'<div[^>]*\bdata-post="([^"]+)"[^>]*>', page_html))
    out: list[dict[str, Any]] = []
    for i, m in enumerate(starts):
        post = m.group(1).split("/")[-1]
        if not post.isdigit():
            continue
        end = starts[i + 1].start() if i + 1 < len(starts) else len(page_html)
        block = page_html[m.start():end]
        tm = re.search(r'<div[^>]*class="[^"]*tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', block, re.S)
        if not tm:
            continue
        text = _message_text_from_html(tm.group(1))
        out.append({"id": int(post), "text": text})
    out.sort(key=lambda x: x["id"])
    return out


def fetch_channel(username: str, proxies: dict[str, str] | None, timeout: int) -> list[dict[str, Any]]:
    url = f"https://t.me/s/{username}"
    headers = {"User-Agent": "Mozilla/5.0 (compatible; tgtodrive-fastlink-watcher/1.0)"}
    resp = requests.get(url, headers=headers, proxies=proxies or None, timeout=timeout)
    resp.raise_for_status()
    return parse_page(resp.text)


def base62_to_hex(value: str) -> str:
    value = value.strip()
    if HEX32_RE.fullmatch(value):
        return value.lower()
    n = 0
    for ch in value:
        idx = BASE62.find(ch)
        if idx < 0:
            raise ValueError(f"invalid base62 etag: {value!r}")
        n = n * 62 + idx
    return format(n, "x").zfill(32)


def parse_fastlink(token: str) -> dict[str, Any]:
    """Parse a 123FLCPV2$/123FSLinkV2$ text link into a 123FastLink JSON payload."""
    token = token.strip().strip("`")
    if token.startswith("123FLCPV2$"):
        body = token[len("123FLCPV2$"):]
        sep = body.find("%")
        if sep < 0:
            raise ValueError("123FLCPV2 link missing commonPath separator (%)")
        common_path = body[:sep].strip()
        body = body[sep + 1:]
    elif token.startswith("123FSLinkV2$"):
        common_path = ""
        body = token[len("123FSLinkV2$"):]
    else:
        raise ValueError("unsupported fast-link prefix")

    files: list[dict[str, Any]] = []
    for entry in body.split("$"):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.split("#", 2)
        if len(parts) != 3:
            raise ValueError(f"malformed fast-link entry: {entry[:120]!r}")
        etag, size, path = parts
        etag = base62_to_hex(etag.strip())
        if not HEX32_RE.fullmatch(etag):
            raise ValueError(f"invalid etag: {etag!r}")
        files.append({"path": path.strip(), "size": int(size.strip()), "etag": etag.lower()})

    if not files:
        raise ValueError("fast-link has no file entries")
    return {
        "commonPath": common_path,
        "files": files,
        "usesBase62EtagsInExport": False,
        "totalFilesCount": len(files),
        "totalSize": sum(f["size"] for f in files),
    }


def extract_fastlinks(text: str) -> list[str]:
    """Return candidate fast-link tokens from a message's plain text."""
    candidates: list[str] = []
    for line in text.splitlines():
        pos = 0
        while True:
            m = FASTLINK_RE.search(line, pos)
            if not m:
                break
            nxt = FASTLINK_RE.search(line, m.end())
            end = nxt.start() if nxt else len(line)
            cand = line[m.start():end].strip()
            if cand:
                candidates.append(cand)
            pos = end
    # Deduplicate while preserving order.
    out: list[str] = []
    for c in candidates:
        if c not in out:
            out.append(c)
    return out


class TgtoDriveClient:
    def __init__(self, base_url: str, username: str, password: str, timeout: int = 30):
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = timeout
        self.session = requests.Session()

    def _login(self) -> None:
        r = self.session.post(
            self.base_url + "/api/login",
            json={"username": self.username, "password": self.password},
            timeout=self.timeout,
        )
        try:
            body = r.json()
        except Exception:
            body = {}
        if r.status_code != 200 or not body.get("success"):
            raise RuntimeError(f"TgtoDrive login failed: HTTP {r.status_code} {r.text[:200]}")

    def submit_payload(self, payload: dict[str, Any], target_dir_id: int | str) -> dict[str, Any]:
        if not getattr(self, "_logged_in", False):
            self._login()
            self._logged_in = True
        body = dict(payload)
        body["target_dir_id"] = target_dir_id
        r = self.session.post(self.base_url + "/api/save_json", json=body, timeout=max(self.timeout, 120))
        if r.status_code == 401:
            self._logged_in = False
            self._login()
            self._logged_in = True
            r = self.session.post(self.base_url + "/api/save_json", json=body, timeout=max(self.timeout, 120))
        try:
            data = r.json()
        except Exception:
            data = {"raw": r.text[:500]}
        if r.status_code != 200 or not data.get("success"):
            raise RuntimeError(f"save_json failed: HTTP {r.status_code} {str(data)[:500]}")
        return data


def build_client(settings: dict[str, Any]) -> TgtoDriveClient:
    return TgtoDriveClient(
        settings.get("tgto_base", "http://127.0.0.1:12366"),
        settings.get("username") or "admin",
        settings.get("password") or "",
        int(settings.get("timeout_seconds", 30)),
    )


def setup_logging(verbose: bool = True) -> None:
    fmt = "%(asctime)s %(levelname)s %(message)s"
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    try:
        handlers.append(logging.FileHandler(LOG_PATH, encoding="utf-8"))
    except OSError:
        pass
    logging.basicConfig(level=logging.INFO if verbose else logging.WARNING, format=fmt, handlers=handlers, force=True)


def cycle(settings: dict[str, Any], state: dict[str, Any], client: TgtoDriveClient) -> bool:
    """One polling pass. Returns True when something was submitted."""
    proxies = None
    proxy_url = read_user_env("ENV_WEB_PROXY") or settings.get("proxy") or ""
    if proxy_url:
        proxies = {"http": proxy_url, "https": proxy_url}
    timeout = int(settings.get("timeout_seconds", 30))
    target = read_user_env("ENV_123_UPLOAD_PID")  # same default as built-in 123 channel monitor
    if target is None or str(target).strip() == "":
        target = settings.get("target_dir_id", "0")
    if target is None or str(target).strip() == "":
        target = "0"

    changed = False
    channels = resolve_channels(settings)
    for username in channels:
        try:
            messages = fetch_channel(username, proxies, timeout)
        except Exception as exc:
            log.warning("channel %s fetch failed: %s", username, exc)
            continue
        if not messages:
            log.info("channel %s: no messages parsed", username)
            continue
        ch_state = state["channels"].setdefault(username.lower(), {"last_message_id": 0})
        last_id = int(ch_state.get("last_message_id") or 0)
        max_id = max(m["id"] for m in messages)

        if last_id == 0:
            # First sighting: set a baseline without transferring old history.
            ch_state["last_message_id"] = max_id
            ch_state["baseline_at"] = now_iso()
            log.info("channel %s: baseline set to message %s (existing messages skipped)", username, max_id)
            changed = True
            continue

        for msg in messages:
            if msg["id"] <= last_id:
                continue
            links = extract_fastlinks(msg["text"])
            if not links:
                ch_state["last_message_id"] = msg["id"]
                changed = True
                continue
            log.info("channel %s message %s: %d fast-link(s) found", username, msg["id"], len(links))
            all_ok = True
            for token in links:
                try:
                    payload = parse_fastlink(token)
                except Exception as exc:
                    log.error("channel %s message %s: fast-link parse failed: %s", username, msg["id"], exc)
                    all_ok = False
                    continue
                log.info(
                    "channel %s message %s: submit %s, commonPath=%r, files=%d, size=%d",
                    username, msg["id"], token[:40], payload["commonPath"], payload["totalFilesCount"], payload["totalSize"],
                )
                try:
                    result = client.submit_payload(payload, target)
                    log.info("channel %s message %s: submitted %s", username, msg["id"], str(result)[:200])
                    ch_state.setdefault("submitted", []).append({
                        "message_id": msg["id"], "at": now_iso(),
                        "files": [f["path"] for f in payload["files"]],
                    })
                    ch_state["submitted"] = ch_state["submitted"][-50:]
                except Exception as exc:
                    log.error("channel %s message %s: submit failed: %s", username, msg["id"], exc)
                    all_ok = False
            if all_ok:
                ch_state["last_message_id"] = msg["id"]
                changed = True
            else:
                # Leave last_message_id unchanged: retry this message next cycle.
                break

        if max_id < last_id:
            ch_state["last_message_id"] = max_id
            changed = True

    state["last_cycle_at"] = now_iso()
    save_state(state)
    return changed


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="run one polling cycle")
    ap.add_argument("--loop", action="store_true", help="run forever")
    args = ap.parse_args()

    setup_logging()
    settings = load_settings()
    state = load_state()
    client = build_client(settings)
    interval = int(settings.get("poll_seconds", 300))

    if args.once or not args.loop:
        try:
            cycle(settings, state, client)
        except Exception:
            log.exception("cycle failed")
            return 1
        return 0

    log.info("tgtodrive fast-link watcher starting (poll=%ss, channels=%s)", interval, resolve_channels(settings))
    while True:
        try:
            cycle(settings, state, client)
        except Exception:
            log.exception("cycle failed")
        time.sleep(interval)


if __name__ == "__main__":
    raise SystemExit(main())
