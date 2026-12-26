#!/usr/bin/env python3
"""
TgtoDrive site magnet watcher (0bt0 / 不太灵 "最新资源").

Reads the site's latest-resource listing, selects new entries, resolves their
magnet links with the site account, then submits each magnet to TgtoDrive's
`POST /api/media/resources/offline` using the configured media transfer target
(the default here is 115 "云下载").

Inspired by bwdd-ui/resource-library's site monitor, but submits through
TgtoDrive so its 115 account, folder settings and task log stay authoritative.

Run: python3 site_watcher.py --once
     python3 site_watcher.py --loop
"""
from __future__ import annotations

import argparse
import base64
import io
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests

BASE_DIR = Path(__file__).resolve().parent
SETTINGS_PATH = BASE_DIR / "settings.json"
STATE_PATH = BASE_DIR / "state.json"
TOKEN_PATH = BASE_DIR / "site_token.json"
LOG_PATH = BASE_DIR / "watcher.log"
LOGIN_SCRIPT = BASE_DIR / "site_login.js"
GATE_OCR_SCRIPT = BASE_DIR / "view_gate_ocr.js"
NODE_BIN = "/var/apps/nodejs_v24/target/bin/node"
MIRROR_STATE_PATH = Path("/vol1/1000/docker/tgtodrive/db/site_watcher_state.json")

APP_ID = "83768d9ad4"
IDENTITY = "23734adac0301bccdcb107c4aa21f96c"
UA = "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Mobile Safari/537.36"
CST = timezone(timedelta(hours=8))

log = logging.getLogger("tgtodrive-site-watcher")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def qq_group_send_image(settings: dict[str, Any], group_ids: list[int], image: bytes | None, text: str) -> bool:
    """用 SnowLuma 个人号（OneBot HTTP，登录号 153272457）发「图片 + 磁力文字」图文消息到 QQ 群。
    与 CF 群格式一致（同一张卡片图 + `🎬 标题\n1️⃣ 磁力`）；图片走 base64 段，一条消息一次请求。"""
    base = str(settings.get("snowluma_http") or "http://127.0.0.1:3000").rstrip("/")
    tok = str(settings.get("onebot_token") or "")
    segs: list[dict[str, Any]] = []
    if image:
        segs.append({"type": "image", "data": {"file": "base64://" + base64.b64encode(image).decode()}})
    segs.append({"type": "text", "data": {"text": text}})
    return _qq_send_segs(settings, group_ids, segs)


def _qq_send_segs(settings: dict[str, Any], group_ids: list[int], segs: list[dict[str, Any]]) -> bool:
    """OneBot 段数组发送（send_group_msg），任一群成功即 True。"""
    base = str(settings.get("snowluma_http") or "http://127.0.0.1:3000").rstrip("/")
    tok = str(settings.get("onebot_token") or "")
    any_ok = False
    for gid in group_ids:
        try:
            r = requests.post(
                base + "/send_group_msg",
                json={"group_id": int(gid), "message": segs},
                headers={"Authorization": "Bearer " + tok},
                timeout=60,
            )
            out: dict[str, Any] = {}
            try:
                out = r.json() if r.content else {}
            except ValueError:
                out = {}
            if r.status_code == 200 and str(out.get("status")) == "ok":
                any_ok = True
            else:
                log.warning("QQ 群 %s 图文转发失败: HTTP %s %s", gid, r.status_code, str(out or r.text)[:160])
        except Exception as exc:
            log.warning("QQ 群 %s 图文转发异常: %s", gid, exc)
    return any_ok


def push_cf(settings: dict[str, Any], text: str, bot: str | None = None) -> bool:
    """Send a text via the official QQ bot to the CF group (official /api/115/push)."""
    try:
        state_path = str(settings.get("qq_official_state_file") or "")
        token = ""
        if state_path:
            token = str(json.loads(Path(state_path).read_text(encoding="utf-8")).get("token") or "")
        payload = {"text": text}
        if bot:
            payload["bot"] = bot
        r = requests.post(str(settings.get("cf_push_url") or "http://127.0.0.1:3211/api/115/push"),
                          json=payload, headers={"X-Res-Token": token}, timeout=30)
        if r.status_code != 200:
            log.warning("CF 推送失败 HTTP %s: %s", r.status_code, r.text[:200])
            return False
        try:
            data = r.json()
            return int((data.get("post") or {}).get("sent") or 0) > 0
        except Exception:
            return True
    except Exception as exc:
        log.warning("CF 推送异常: %s", exc)
        return False


def push_cf_md(settings: dict[str, Any], md: str, bot: str | None = None) -> bool:
    """Send a Markdown card via the official QQ bot to the CF group (/api/115/post)."""
    try:
        state_path = str(settings.get("qq_official_state_file") or "")
        token = ""
        if state_path:
            token = str(json.loads(Path(state_path).read_text(encoding="utf-8")).get("token") or "")
        payload = {"md": md}
        if bot:
            payload["bot"] = bot
        r = requests.post(str(settings.get("cf_push_md_url") or "http://127.0.0.1:3211/api/115/post"),
                          json=payload, headers={"X-Res-Token": token}, timeout=45)
        if r.status_code != 200:
            log.warning("CF Markdown 推送失败 HTTP %s: %s", r.status_code, r.text[:200])
            return False
        data = r.json()
        results = data.get("results") or []
        return any(int(x.get("sent") or 0) > 0 for x in results)
    except Exception as exc:
        log.warning("CF Markdown 推送异常: %s", exc)
        return False


def site_feedback_md(provider: str, ok: bool, title: str, seed_name: str, size: str, target: str, reason: str = "") -> str:
    """Build a 115/123 turn feedback card similar to the 115 share feedback."""
    kind = "123转存反馈（站点磁力）" if provider == "123" else "115转存反馈（站点磁力）"
    if ok:
        head = "✅ 1 个磁力离线提交成功"
    else:
        head = "❌ 1 个磁力离线失败"
    lines = [head, "", "⏭️ " + title if not ok else "✅ " + title]
    body = []
    if seed_name: body.append("　" + seed_name[:200])
    if size: body.append("　大小 " + size)
    if target: body.append("　目标 " + target)
    if reason: body.append("　原因 " + reason[:200])
    lines.extend(body)
    text = "\n".join(lines)
    return "## 📡 " + kind + "\n\n" + "\n".join("> " + l if l else "" for l in text.split("\n"))


_TMDB_SESSION = None


_TMDB_DIRECT = {"key": "", "proxy": None}


def tmdb_direct_search(query: str, year: str = "") -> dict[str, Any] | None:
    """TMDB 官方 API 兜底搜索（tgto 网关搜不到时用；需要 17890 代理）。
    网关搜不到 ≠ TMDB 没有：如「打歌2026」带年份尾缀时网关搜不到，官方 API 去掉年份能命中。"""
    if not _TMDB_DIRECT.get("key"):
        try:
            cfg = json.loads(Path("/vol1/@appshare/fn-deepseek-harness/resource-library/server-data/tmdb.json").read_text(encoding="utf-8"))
            _TMDB_DIRECT["key"] = str(cfg.get("apiKey") or "")
            _TMDB_DIRECT["proxy"] = "http://127.0.0.1:17890"
        except Exception:
            return None
    key = _TMDB_DIRECT["key"]
    proxy = {"https": _TMDB_DIRECT["proxy"], "http": _TMDB_DIRECT["proxy"]}
    q = str(query or "").strip()
    if not q:
        return None
    # 尝试_tv + _movie，_tv 先（站点多为剧集）；query 去掉年份尾缀再试一次
    queries = [q]
    q_noyear = re.sub(r"[\s._]*20\d{2}$", "", q).strip()
    if q_noyear and q_noyear != q:
        queries.append(q_noyear)
    # 再试：剥掉非中文/英文/数字字符（外语副标题会让 TMDB 搜索落空，如「爱恨交织 รักเท่ากับร้าย」）
    q_clean = re.sub(r"[^\u4e00-\u9fa5a-zA-Z0-9 ]", " ", q_noyear or q).strip()
    if q_clean and q_clean not in queries:
        queries.append(q_clean)
    for mt in ("tv", "movie"):
        for qq in queries:
            try:
                r = requests.get("https://api.themoviedb.org/3/search/" + mt,
                                 params={"query": qq, "language": "zh-CN", "api_key": key},
                                 proxies=proxy, timeout=25)
                if r.status_code != 200:
                    continue
                res = (r.json().get("results") or [])
                if not res:
                    continue
                hit = res[0]
                name = hit.get("name") or hit.get("title") or ""
                orig = hit.get("original_name") or hit.get("original_title") or ""
                date = hit.get("first_air_date") or hit.get("release_date") or ""
                out = {
                    "tmdb_id": hit.get("id"), "media_type": mt,
                    "title": name, "original_title": orig,
                    "year": int(date[:4]) if date[:4].isdigit() else None,
                    "release_date": date,
                    "overview": hit.get("overview") or "",
                    "genres": [], "score": hit.get("vote_average") or 0,
                    "vote_count": hit.get("vote_count") or 0,
                    "poster_url": ("https://image.tmdb.org/t/p/w500" + hit["poster_path"]) if hit.get("poster_path") else "",
                    "backdrop_url": ("https://image.tmdb.org/t/p/w1280" + hit["backdrop_path"]) if hit.get("backdrop_path") else "",
                    "source": "tmdb-direct",
                }
                log.info("TMDB 官方 API 兜底命中：《%s》→ %s (%s, %s) [%s]", q, name, out.get("year"), date, mt)
                return out
            except Exception as exc:
                log.warning("TMDB 官方 API 搜索失败 %s/%s: %s", mt, qq, exc)
    return None


def tmdb_search(settings: dict[str, Any], query: str) -> dict[str, Any] | None:
    """TMDB search through TgtoDrive's /api/media/search (TMDB-backed)."""
    global _TMDB_SESSION
    q = str(query or "").strip()
    if not q:
        return None
    try:
        if _TMDB_SESSION is None:
            _TMDB_SESSION = requests.Session()
            base = str(settings.get("tgto_base") or "http://127.0.0.1:12366").rstrip("/")
            _TMDB_SESSION.post(base + "/api/login",
                               json={"username": settings.get("tgto_username") or "admin",
                                     "password": settings.get("tgto_password") or ""}, timeout=15)
        base = str(settings.get("tgto_base") or "http://127.0.0.1:12366").rstrip("/")
        r = _TMDB_SESSION.get(base + "/api/media/search", params={"q": q}, timeout=45)
        if r.status_code != 200:
            log.warning("TMDB 搜索 HTTP %s: %s", r.status_code, r.text[:200])
            return None
        items = (r.json().get("data") or {}).get("items") or []
        if not items:
            return None
        it = items[0]
        out = {"tmdb_id": it.get("tmdb_id") or it.get("external_id"), "media_type": it.get("media_type"),
               "title": it.get("title") or it.get("original_title"), "original_title": it.get("original_title"),
               "year": it.get("year"), "release_date": it.get("release_date"),
               "overview": it.get("overview") or "", "genres": it.get("genres") or [],
               "poster_url": it.get("poster_url") or "", "backdrop_url": it.get("backdrop_url") or "",
               "score": it.get("score") or 0, "vote_count": it.get("vote_count") or 0}
        try:
            rid = out.get("tmdb_id"); mt = out.get("media_type")
            if rid and mt:
                rr = _TMDB_SESSION.get(base + "/api/media/details/tmdb/%s/%s" % (mt, rid), timeout=45)
                if rr.status_code == 200:
                    d = (rr.json().get("data") or {})
                    for k in ("title", "original_title", "year", "release_date", "overview", "genres", "poster_url",
                              "backdrop_url", "score", "vote_count", "number_of_seasons", "number_of_episodes",
                              "runtime", "episode_run_time", "origin_country", "original_language", "status",
                              "seasons", "last_air_date"):
                        if d.get(k) not in (None, "", []):
                            out[k] = d.get(k)
        except Exception as exc:
            log.warning("TMDB 详情查询失败 %s: %s", q, exc)
        return out
    except Exception as exc:
        log.warning("TMDB 搜索异常 %s: %s", q, exc)
        return None


def tmdb_effective_date(tmdb: dict[str, Any]) -> str:
    """Use the latest season air date for ongoing TV, otherwise TMDB release_date."""
    if str(tmdb.get("media_type") or "") == "tv":
        dates = [str(s.get("air_date") or "") for s in (tmdb.get("seasons") or []) if isinstance(s, dict) and s.get("air_date")]
        if dates:
            return max(dates)
        if tmdb.get("last_air_date"):
            return str(tmdb.get("last_air_date"))
    return str(tmdb.get("release_date") or "")


def build_movie_card(settings, tmdb, group_title, seed, extra_items=None):
    """Draw the original 1080px resource card using the matched TMDB details."""
    try:
        packages = str(BASE_DIR.parent / ".local/lib/python3.11/site-packages")
        if packages not in sys.path:
            sys.path.append(packages)
        from PIL import Image
        from cf_card import render_card
        proxy = settings.get("image_proxy") or settings.get("github_proxy")
        proxies = {"https": proxy} if proxy else None

        def artwork(key):
            url = str(tmdb.get(key) or "")
            if not re.fullmatch(r"https://image\.tmdb\.org/t/p/[A-Za-z0-9_/.-]+", url):
                return None
            try:
                response = requests.get(url, proxies=proxies, timeout=12, allow_redirects=False)
                if response.status_code == 200:
                    with Image.open(io.BytesIO(response.content)) as src:
                        return src.convert("RGB")
            except (requests.RequestException, OSError):
                pass
            return None

        countries = {"CN": "中国", "JP": "日本", "KR": "韩国", "US": "美国", "GB": "英国", "TW": "中国台湾", "HK": "中国香港"}
        languages = {"zh": "汉语", "cn": "粤语", "ja": "日语", "ko": "韩语", "en": "英语", "fr": "法语", "th": "泰语"}
        language = str(tmdb.get("original_language") or "")
        meta = {"genres": " / ".join(tmdb.get("genres") or []),
                "countries": " / ".join(countries.get(c, c) for c in (tmdb.get("origin_country") or [])),
                "languages": languages.get(language, language),
                "release_date": tmdb.get("release_date"), "runtime": tmdb.get("runtime"),
                "rating": f"{float(tmdb['score']):.1f}" if tmdb.get("score") else "暂无",
                "overview": tmdb.get("overview")}
        item = {**seed, "title": group_title or tmdb.get("title") or "", "conta": ""}
        out = io.BytesIO()
        extras = []
        for extra in (extra_items or []):
            if isinstance(extra, dict) and extra.get("zname"):
                if str(extra.get("id") or "") == str(item.get("id") or ""):
                    continue   # 首个种子已渲染，跳过重复
                extras.append({**extra, "conta": ""})
        render_card([item], meta, [(item,)], out, (artwork("poster_url"), artwork("backdrop_url")),
                    extra_items=extras)
        return out.getvalue()
    except Exception as exc:
        log.warning("生成影片卡片失败: %s", exc)
        return None


def push_cf_image(settings: dict[str, Any], image_bytes: bytes, text: str, bot: str | None = None) -> bool:
    try:
        state_path = str(settings.get("qq_official_state_file") or "")
        token = ""
        if state_path: token = str(json.loads(Path(state_path).read_text(encoding="utf-8")).get("token") or "")
        url = str(settings.get("cf_push_image_url") or "http://127.0.0.1:3211/api/115/push_image")
        payload = {"image_base64": base64.b64encode(image_bytes).decode(), "text": text}
        if bot:
            payload["bot"] = bot
        r = requests.post(url, json=payload,
                          headers={"X-Res-Token": token}, timeout=180)
        r.raise_for_status()
        result = r.json()
        return result.get("ok") is True and (result.get("post") or {}).get("sent") == 1
    except Exception as exc:
        log.warning("CF 图片推送异常: %s", exc); return False


def push_quota_blocked(settings: dict[str, Any]) -> bool:
    """检查站点实际使用的 123/115 离线机器人是否因单群每日主动消息上限而暂停。"""
    try:
        state_path = str(settings.get("qq_official_state_file") or "")
        token = ""
        if state_path:
            token = str(json.loads(Path(state_path).read_text(encoding="utf-8")).get("token") or "")
        base = str(settings.get("cf_push_url") or "http://127.0.0.1:3211/api/115/push").split("/api/", 1)[0]
        r = requests.get(base + "/api/bots/status", headers={"X-Res-Token": token}, timeout=10)
        if r.status_code != 200:
            return False
        data = r.json() or {}
        bots = data.get("bots") or {}
        main = data.get("main") or {}
        now_ms = time.time() * 1000
        roles = ["115_offline", "123_offline", str(settings.get("site_push_bot") or "115_offline")]
        for role in set(roles):
            b = bots.get(role) or {}
            q = b.get("quotaBlocked")
            if isinstance(q, dict) and float(q.get("until") or 0) > now_ms:
                return True
            # 未绑定群 openid 时服务端会回退主机器人；此时主机器人受限也必须暂停
            if not b.get("hasGroupOpenid"):
                for item in (main.get("quotaBlocked") or []):
                    if float((item or {}).get("until") or 0) > now_ms:
                        return True
        return False
    except Exception:
        return False


def append_115_ledger(settings: dict[str, Any], record: dict[str, Any]) -> None:
    """Add a site-watcher 115 offline record to the shared TgtoDrive 115 task ledger."""
    try:
        p = Path(str(settings.get("tgtodrive_115_ledger") or "/vol1/1000/docker/tgtodrive/db/tgtodrive_115_tasks.json"))
        d = json.loads(p.read_text(encoding="utf-8")) if p.exists() else {"tasks": []}
        d.setdefault("tasks", []).insert(0, record)
        d["tasks"] = d["tasks"][:1000]
        d["updated_at"] = now_iso()
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_text(json.dumps(d, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, p)
    except Exception as exc:
        log.warning("115任务账本写入失败: %s", exc)


def save_json(path: Path, data: Any) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def load_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default
    except Exception as exc:
        log.error("读取 %s 失败: %s", path.name, exc)
        return default


def load_settings() -> dict[str, Any]:
    data = load_json(SETTINGS_PATH, {})
    if not isinstance(data, dict):
        raise RuntimeError("settings.json 格式不正确")
    return data


def decode_site_password(settings: dict[str, Any]) -> str:
    raw = base64.b64decode(str(settings.get("site_secret") or "")).decode("latin-1")
    key = int(settings.get("site_secret_key", 90))
    return "".join(chr(ord(ch) ^ key) for ch in raw)


def token_exp(token: str) -> int:
    try:
        part = token.split(".")[1]
        part += "=" * (-len(part) % 4)
        payload = json.loads(base64.urlsafe_b64decode(part).decode("utf-8"))
        return int(payload.get("exp") or 0)
    except Exception:
        return 0


def ensure_token(settings: dict[str, Any]) -> str | None:
    data = load_json(TOKEN_PATH, {})
    token = str(data.get("token") or "")
    exp = int(data.get("exp") or token_exp(token) or 0)
    if token and exp > time.time() + 86400:
        return token

    log.info("站点 token 临期或缺失，尝试自动登录续期…")
    node = NODE_BIN if Path(NODE_BIN).exists() else "node"
    env = os.environ.copy()
    env.update({
        "SITE_BASE": str(settings.get("site_base") or "https://www.0bt0.com"),
        "SITE_ACCOUNT": str(settings.get("site_account") or ""),
        "SITE_PASSWORD": decode_site_password(settings),
    })
    try:
        proc = subprocess.run(
            [node, str(LOGIN_SCRIPT)],
            cwd=str(BASE_DIR), env=env, capture_output=True, text=True, timeout=180,
        )
        if proc.returncode != 0:
            log.warning("站点自动登录失败: %s", (proc.stderr or proc.stdout or "").strip()[:300])
            return token or None
        parsed = json.loads(proc.stdout.strip())
        new_token = str(parsed.get("token") or "")
        new_exp = int(parsed.get("exp") or token_exp(new_token) or 0)
        if not new_token:
            log.warning("站点自动登录未返回 token")
            return token or None
        save_json(TOKEN_PATH, {
            "token": new_token, "exp": new_exp, "updated_at": now_iso(),
        })
        log.info("站点 token 已续期，有效至 %s", datetime.fromtimestamp(new_exp, CST).strftime("%Y-%m-%d %H:%M:%S"))
        return new_token
    except Exception as exc:
        log.warning("站点自动登录异常: %s", exc)
    fallback = refresh_token_from_repo(settings)
    return fallback or token or None


def refresh_token_from_repo(settings: dict[str, Any]) -> str | None:
    """Fallback: pull the newest siteToken from the private resource-library repo.

    The reference deployment commits its server-data/115.json, so when local OCR
    login is unavailable this keeps the watcher alive as long as that instance
    keeps refreshing the site token.
    """
    repo = str(settings.get("github_repo") or "").strip()
    gh = str(settings.get("github_token") or "").strip()
    if not repo or not gh:
        return None
    url = f"https://raw.githubusercontent.com/{repo}/main/server-data/115.json"
    try:
        proxy = str(settings.get("github_proxy") or "").strip()
        proxies = {"http": proxy, "https": proxy} if proxy else None
        r = requests.get(url, headers={
            "Authorization": f"Bearer {gh}",
            "Accept": "application/vnd.github.raw",
            "User-Agent": "tgtodrive-site-watcher",
        }, proxies=proxies, timeout=45)
        r.raise_for_status()
        data = r.json()
        new_token = str(data.get("siteToken") or "")
        new_exp = token_exp(new_token)
        if new_token and new_exp > time.time():
            save_json(TOKEN_PATH, {"token": new_token, "exp": new_exp, "updated_at": now_iso(), "source": "resource-library-repo"})
            log.info("已从 resource-library 仓库读取站点 token，有效至 %s", datetime.fromtimestamp(new_exp, CST).strftime("%Y-%m-%d %H:%M:%S"))
            return new_token
    except Exception as exc:
        log.warning("从仓库读取站点 token 失败: %s", exc)
    return None


class SiteClient:
    def __init__(self, settings: dict[str, Any], token: str | None):
        self.settings = settings
        self.token = token or ""
        self.base = str(settings.get("site_base") or "https://www.0bt0.com").rstrip("/")
        self.timeout = int(settings.get("timeout_seconds", 30))
        self.s = requests.Session()

    def _params(self, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        p = {"app_id": APP_ID, "identity": IDENTITY}
        if self.token:
            p["access_token"] = self.token
        if extra:
            p.update(extra)
        return p

    def get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = self.base + path
        headers = {"Referer": self.base + "/", "User-Agent": UA, "Accept": "application/json"}
        last_exc = None
        for attempt in range(3):
            try:
                r = self.s.get(url, params=self._params(params), headers=headers, timeout=self.timeout)
                r.raise_for_status()
                data = r.json()
                if not isinstance(data, dict):
                    raise ValueError("站点返回非 JSON 对象")
                return data
            except Exception as exc:
                last_exc = exc
                time.sleep(1 + attempt)
        raise RuntimeError(f"站点请求失败 {path}: {last_exc}")

    def latest(self, sc: int, page: int = 1, limit: int = 20) -> list[dict[str, Any]]:
        data = self.get("/prod/api/v1/getTList", {"sc": sc, "page": page, "limit": limit})
        if data.get("success") is False or int(data.get("code") or 200) != 200:
            raise RuntimeError(f"getTList sc={sc} 返回 {data.get('code')} {data.get('message')}")
        payload = data.get("data") or {}
        items = payload.get("list") or payload.get("data") or []
        return [x for x in items if isinstance(x, dict)]

    def pass_view_gate(self) -> bool:
        """过 0bt0 观看验证：取 GIF 验证码 → 本地 OCR → verifyMovieView。"""
        password = decode_site_password(self.settings)
        headers = {"Referer": self.base + "/", "User-Agent": UA, "Accept": "application/json"}
        for attempt in range(1, 5):
            tmp = None
            try:
                data = self.get("/prod/api/v1/getViewGateCaptcha")
                d = data.get("data") or {}
                key = str(d.get("key") or "")
                img = str(d.get("img") or "")
                if not key or not img:
                    raise RuntimeError("验证码接口未返回 key/img")
                raw = base64.b64decode(img.split(",", 1)[-1])
                with tempfile.NamedTemporaryFile(prefix="viewgate_", suffix=".gif", delete=False) as f:
                    f.write(raw)
                    tmp = f.name
                node = NODE_BIN if Path(NODE_BIN).exists() else "node"
                proc = subprocess.run([node, str(GATE_OCR_SCRIPT), tmp], cwd=str(BASE_DIR),
                                      capture_output=True, text=True, timeout=60)
                if proc.returncode != 0:
                    raise RuntimeError((proc.stderr or proc.stdout or "OCR 失败")[:200])
                try:
                    ocr = json.loads(proc.stdout or "{}")
                except Exception:
                    ocr = {}
                code = str(ocr.get("code") or "").strip()
                if not code or "?" in code:
                    raise RuntimeError("验证码识别结果无效")
                r = requests.post(self.base + "/prod/api/v1/verifyMovieView", params=self._params(),
                                  json={"code": code, "key": key, "password": password},
                                  headers={**headers, "Content-Type": "application/json"},
                                  timeout=self.timeout)
                r.raise_for_status()
                j = r.json()
                if int(j.get("code") or 0) == 200:
                    log.info("0bt0 观看验证通过（第 %d 次识别：%s）", attempt, code)
                    return True
                raise RuntimeError(f"verifyMovieView 返回 {j.get('code')} {j.get('message')}")
            except Exception as exc:
                log.warning("0bt0 观看验证第 %d 次失败: %s", attempt, exc)
            finally:
                if tmp:
                    try:
                        os.unlink(tmp)
                    except OSError:
                        pass
        return False

    def magnet(self, seed_id: str, grant: str = "") -> str:
        # 2026-12-26：站点从 22:52 起对空 grant 返回 500「请开通VIP后查看磁力」；
        # 传列表 row 里的 magnet_grant 即可正常拿磁力（实测 code 200），无需 VIP。
        data = self.get("/prod/api/v1/recordMagnetView", {"id": seed_id, "grant": str(grant or "")})
        if data.get("success") is False or int(data.get("code") or 200) != 200:
            raise RuntimeError(f"recordMagnetView {data.get('code')} {data.get('message')}")
        d = data.get("data") or {}
        if isinstance(d, dict) and d.get("need_view_verify"):
            if not self.pass_view_gate():
                raise RuntimeError("站点要求观看验证，自动过码失败")
            data = self.get("/prod/api/v1/recordMagnetView", {"id": seed_id, "grant": str(grant or "")})
            if data.get("success") is False or int(data.get("code") or 200) != 200:
                raise RuntimeError(f"recordMagnetView {data.get('code')} {data.get('message')}")
            d = data.get("data") or {}
        link = str((d or {}).get("zlink") or "")
        if not link.startswith("magnet:?"):
            raise RuntimeError("站点未返回 magnet 链接")
        return link


def parse_size_mb(value: str) -> float:
    m = re.search(r"([\d.]+)\s*(TB|GB|MB|KB)", str(value or ""), re.I)
    if not m:
        return 0.0
    n = float(m.group(1))
    unit = m.group(2).upper()
    return n * (1024 * 1024 if unit == "TB" else 1024 if unit == "GB" else 1 / 1024 if unit == "KB" else 1)


def is_iso(name: str) -> bool:
    return bool(re.search(r"\.iso($|[.\s_-])", name, re.I) or "原盘" in name)


def is_ts(name: str) -> bool:
    return bool(re.search(r"\.ts($|[.\s_-])", name, re.I) and not re.search(r"\.m2?ts", name, re.I))


def quality_score(name: str) -> int:
    n = name.upper()
    score = 0
    if re.search(r"(?:4320|2160)P|\b4K\b|\b8K\b", n):
        score += 1000
    elif "1080P" in n:
        score += 800
    elif "720P" in n:
        score += 600
    elif re.search(r"480P|360P", n):
        score += 300
    if re.search(r"DOVI|DOLBY[ ._-]*VISION|\bDV\b", n):
        score += 120
    elif re.search(r"HDR10\+?|\bHDR\b", n):
        score += 100
    if "REMUX" in n:
        score += 40
    if re.search(r"BLU-?RAY|蓝光", n):
        score += 20
    if re.search(r"高码|高码率|高帧|高帧率|60帧|\bHQ\b", n):
        score += 30
    return score


def episode_key(name: str) -> str:
    """Best-effort grouping: same episode variants must yield the same key."""
    season = 1
    m = re.search(r"第\s*(\d+)\s*季", name)
    if m:
        season = int(m.group(1))
    else:
        m = re.search(r"(?:^|[^A-Za-z0-9])S(\d{1,2})(?:[^A-Za-z0-9]|$)", name)
        if m:
            season = int(m.group(1))
    m = re.search(r"S(\d{1,2})\s*E(\d{1,3})", name, re.I)
    if m:
        return f"S{int(m.group(1))}E{int(m.group(2))}"
    m = re.search(r"第\s*(\d{1,4})\s*[-~–—到至]\s*(\d{1,4})\s*[集话話期回]", name)
    if m:
        lo, hi = sorted((int(m.group(1)), int(m.group(2))))
        return f"S{season}R{lo}-{hi}"
    m = re.search(r"第\s*(\d{1,4})\s*[集话話期回]", name)
    if m:
        return f"S{season}E{int(m.group(1))}"
    if re.search(r"全\s*\d{1,4}\s*[集话話期回]|全集", name):
        return f"S{season}ALL"
    return "MOVIE"


def item_code(row: dict[str, Any]) -> str:
    m = re.search(r"/mv/(\d+)", str(row.get("mv") or row.get("aurl") or ""))
    return str(row.get("idcode") or row.get("doub_id") or (m.group(1) if m else "") or row.get("id") or "")


def item_ezt(row: dict[str, Any]) -> int:
    try:
        return int(row.get("ezt") or 0)
    except Exception:
        return 0


class Cloud115:
    """Minimal 115 offline client bound to the resource-library account.

    TgtoDrive's public media-offline endpoint only accepts links from configured
    media sources, so the watcher submits straight to 115 using the same account
    and target folder that the reference project uses (待归档).
    """

    def __init__(self, settings: dict[str, Any]):
        self.base = "https://115.com"
        self.timeout = max(30, int(settings.get("timeout_seconds", 30)))
        cookie_file = Path(settings.get("115_cookie_file") or (BASE_DIR / "115_cookie.txt"))
        if not cookie_file.is_absolute():
            cookie_file = BASE_DIR / cookie_file
        self.cookie = cookie_file.read_text(encoding="utf-8").strip()
        self.ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        self.s = requests.Session()

    def _headers(self, referer: str) -> dict[str, str]:
        return {"Referer": referer, "Cookie": self.cookie, "User-Agent": self.ua, "Accept": "application/json"}

    def _space(self) -> dict[str, Any]:
        r = self.s.get(self.base + "/", params={"ct": "offline", "ac": "space", "_": int(time.time() * 1000)},
                       headers=self._headers(self.base + "/"), timeout=self.timeout)
        r.raise_for_status()
        return r.json()

    def quota(self) -> tuple[int | None, int | None]:
        try:
            r = self.s.get(self.base + "/web/lixian/", params={"ct": "lixian", "ac": "get_quota_info", "_": int(time.time() * 1000)},
                           headers=self._headers(self.base + "/web/lixian/"), timeout=self.timeout)
            data = r.json()
            if data.get("state"):
                return int(data.get("quota")), int(data.get("total"))
        except Exception:
            pass
        return None, None

    def add_task(self, magnet: str, pid: str) -> dict[str, Any]:
        space = self._space()
        if not space.get("state"):
            raise RuntimeError(f"115 Cookie 无效或未登录: {space.get('error_msg') or space.get('error') or space.get('errno')}")
        ts = int(time.time() * 1000)
        form = {
            "url": magnet,
            "savepath": "",
            "wp_path_id": str(pid),
            "sign": str(space.get("sign") or ""),
            "time": str(ts),
        }
        r = self.s.post(self.base + "/web/lixian/", params={"ct": "lixian", "ac": "add_task_url", "_": ts},
                        data=form, headers={**self._headers(self.base + "/web/lixian/"),
                                            "Content-Type": "application/x-www-form-urlencoded"},
                        timeout=max(self.timeout, 60))
        r.raise_for_status()
        try:
            data = r.json()
        except Exception:
            raise RuntimeError(f"115 返回非 JSON: {r.text[:200]}")
        if not data.get("state"):
            msg = str(data.get("error_msg") or data.get("error") or data.get("errtype") or data.get("errcode") or data)[:300]
            # 幂等：同一链接已在任务列表里 → 视为已成功，不重复计失败
            if "任务已存在" in msg or "重复" in msg:
                return {"state": True, "duplicate": True, "raw": data}
            raise RuntimeError("115 离线任务提交失败: " + msg)
        return {"state": True, "task_id": data.get("task_id"), "info_hash": data.get("info_hash"), "raw": data}


class Cloud123:
    """123 cloud web offline client.

    Uses the web authorToken obtained by TgtoDrive's own P123Client (inside the
    TgtoDrive container), then the /b/api/v2/offline_download resolve+submit
    flow.  Site magnets carry no trackers; public trackers are appended before
    resolution because 123 otherwise fails with result=1/err_code=3.
    """

    BASE = "https://api.123278.com/b/api"
    TRACKERS = (
        "&tr=udp://tracker.openbittorrent.com:80"
        "&tr=udp://tracker.opentrackr.org:1337/announce"
        "&tr=udp://9.rarbg.to:2710/announce"
        "&tr=udp://tracker.torrent.eu.org:451/announce"
    )
    VIDEO_EXTS = (".mkv", ".mp4", ".avi", ".mov", ".rmvb", ".wmv", ".m2ts", ".flv", ".webm", ".ts", ".iso")

    def __init__(self, settings: dict[str, Any]):
        self.settings = settings
        self.timeout = max(60, int(settings.get("timeout_seconds", 30)))
        self.token_path = BASE_DIR / str(settings.get("123_token_file") or "123_web_token.json")
        self.container = str(settings.get("tgto_container") or "TgtoDrive")
        self.docker = str(settings.get("docker_bin") or "/usr/bin/docker")
        self.token = ""
        self.exp = 0

    def _load_token(self) -> str:
        data = load_json(self.token_path, {})
        token = str(data.get("accessToken") or data.get("token") or "")
        exp = int(data.get("exp") or token_exp(token) or 0)
        if token and exp > time.time() + 86400:
            self.token, self.exp = token, exp
            return token
        log.info("123 web token 临期或缺失，使用 TgtoDrive 的 P123Client 续期…")
        code = r'''
import re,json
from tokenapi import P123Client
env=open('/app/db/user.env',encoding='utf-8').read()
def g(k):
    m=re.search('^'+k+'=(.*)$',env,re.M)
    return m.group(1).strip() if m else ''
c=P123Client(g('ENV_123_CLIENT_ID'),g('ENV_123_CLIENT_SECRET'))
print('BEGINRESULT'+json.dumps({'token':c.token}))
'''
        cmd = [self.docker, "exec", self.container, "python3", "-c", code]
        if os.geteuid() != 0:
            cmd = ["sudo", "-n"] + cmd
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
            lines = [x for x in (proc.stdout or "").splitlines() if x.startswith("BEGINRESULT")]
            if proc.returncode != 0 or not lines:
                raise RuntimeError((proc.stderr or proc.stdout or "no output")[-300:])
            token = str(json.loads(lines[-1][len("BEGINRESULT"):])["token"])
            exp = token_exp(token)
            if not token:
                raise RuntimeError("empty token")
            save_json(self.token_path, {"accessToken": token, "exp": exp, "source": "TgtoDrive/P123Client", "updated_at": now_iso()})
            self.token, self.exp = token, exp
            log.info("123 web token 已续期，有效至 %s", datetime.fromtimestamp(exp, CST).strftime("%Y-%m-%d %H:%M:%S") if exp else "未知")
            return token
        except Exception as exc:
            if token and exp > time.time():
                log.warning("123 web token 续期失败，沿用未过期 token: %s", exc)
                self.token, self.exp = token, exp
                return token
            raise RuntimeError(f"123 web token 不可用: {exc}")
        return token

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": "Bearer " + self.token,
            "platform": "web",
            "app-version": "3",
            "origin": "https://yun.123pan.com",
            "referer": "https://yun.123pan.com/",
            "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/120 Safari/537.36",
            "Content-Type": "application/json",
        }

    def _request(self, method: str, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        if not self.token:
            self._load_token()
        r = requests.request(method, self.BASE + path, json=payload, headers=self._headers(), timeout=self.timeout)
        if r.status_code == 401:
            self._load_token()
            r = requests.request(method, self.BASE + path, json=payload, headers=self._headers(), timeout=self.timeout)
        if r.status_code != 200:
            raise RuntimeError(f"123 web API HTTP {r.status_code}: {r.text[:250]}")
        data = r.json()
        if int(data.get("code") or 0) != 0:
            raise RuntimeError(f"123 web API {data.get('code')}: {data.get('message')}")
        return data

    def _magnet(self, magnet: str) -> str:
        if "tr=" in magnet:
            return magnet
        return magnet + self.TRACKERS

    def add_task(self, magnet: str, pid: str) -> dict[str, Any]:
        magnet = self._magnet(magnet)
        try:
            resolved = self._request("POST", "/v2/offline_download/task/resolve", {"urls": magnet})
        except RuntimeError as exc:
            msg = str(exc)
            if "正在下载" in msg or "已存在" in msg or "重复" in msg:
                return {"state": True, "duplicate": True, "raw": msg[:300]}
            raise
        items = ((resolved.get("data") or {}).get("list") or [])
        if not items:
            raise RuntimeError("123 解析未返回资源")
        item = items[0]
        if int(item.get("result") or 0) != 0 or not item.get("id"):
            raise RuntimeError("123 解析失败: result=%s err_code=%s %s" % (item.get("result"), item.get("err_code"), item.get("err_msg") or ""))
        files = item.get("files") or []
        selected = [f.get("id") for f in files if f.get("id") and str(f.get("name") or "").lower().endswith(self.VIDEO_EXTS)]
        if not selected:
            selected = [f.get("id") for f in files if f.get("id")]
        if not selected:
            raise RuntimeError("123 解析结果没有可提交文件")
        try:
            submitted = self._request("POST", "/v2/offline_download/task/submit", {
                "resource_list": [{"resource_id": item.get("id"), "select_file_id": selected}],
                "upload_dir": int(pid),
            })
        except RuntimeError as exc:
            msg = str(exc)
            if "正在下载" in msg or "已存在" in msg or "重复" in msg:
                return {"state": True, "duplicate": True, "raw": msg[:300]}
            raise
        tasks = ((submitted.get("data") or {}).get("task_list") or [])
        if not tasks:
            raise RuntimeError("123 提交未返回任务")
        task = tasks[0]
        if int(task.get("result") or 0) != 0 or not task.get("task_id"):
            msg = str(task.get("message") or task.get("msg") or task)
            # 幂等：已在下载中/任务已存在 → 视为已提交
            if "正在下载" in msg or "已存在" in msg or "重复" in msg:
                return {"state": True, "duplicate": True, "raw": task}
            raise RuntimeError(f"123 提交失败: {task}")
        return {"state": True, "task_id": task.get("task_id"), "resource_id": item.get("id"), "info_hash": task.get("info_hash"), "raw": task}


class TgtoDrive:
    def __init__(self, settings: dict[str, Any]):
        self.base = str(settings.get("tgto_base") or "http://127.0.0.1:12366").rstrip("/")
        self.username = str(settings.get("tgto_username") or "admin")
        self.password = str(settings.get("tgto_password") or "")
        self.timeout = int(settings.get("timeout_seconds", 30))
        self.s = requests.Session()
        self._logged = False

    def _login(self) -> None:
        r = self.s.post(self.base + "/api/login", json={"username": self.username, "password": self.password}, timeout=self.timeout)
        try:
            data = r.json()
        except Exception:
            data = {}
        if r.status_code != 200 or not data.get("success"):
            raise RuntimeError(f"TgtoDrive 登录失败: HTTP {r.status_code} {r.text[:200]}")
        self._logged = True

    def offline(self, link: str, provider: str, source: str) -> dict[str, Any]:
        if not self._logged:
            self._login()
        r = self.s.post(self.base + "/api/media/resources/offline",
                        json={"link": link, "provider": provider, "source": source},
                        timeout=max(self.timeout, 120))
        if r.status_code == 401:
            self._logged = False
            self._login()
            r = self.s.post(self.base + "/api/media/resources/offline",
                            json={"link": link, "provider": provider, "source": source},
                            timeout=max(self.timeout, 120))
        try:
            data = r.json()
        except Exception:
            data = {"raw": r.text[:500]}
        if r.status_code != 200 or data.get("success") is False:
            raise RuntimeError(f"离线提交失败: HTTP {r.status_code} {str(data)[:400]}")
        return data


def setup_logging() -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    try:
        handlers.append(logging.FileHandler(LOG_PATH, encoding="utf-8"))
    except OSError:
        pass
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", handlers=handlers, force=True)


def gather_rows(site: SiteClient, settings: dict[str, Any]) -> list[dict[str, Any]]:
    categories = settings.get("categories") or [1]
    pages = max(1, int(settings.get("pages_per_category", 1)))
    rows: list[dict[str, Any]] = []
    for sc in categories:
        for page in range(1, pages + 1):
            try:
                part = site.latest(int(sc), page, 20)
            except Exception as exc:
                log.warning("列表 sc=%s page=%s 失败: %s", sc, page, exc)
                continue
            for row in part:
                row["_sc"] = int(sc)
                rows.append(row)
            if len(part) < 20:
                break
    # Drop duplicate rows returned in multiple categories.
    deduped: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for row in rows:
        rid = str(row.get("id") or "")
        if rid and rid in seen_ids:
            continue
        if rid:
            seen_ids.add(rid)
        deduped.append(row)
    return deduped


def choose_seed(rows: list[dict[str, Any]], settings: dict[str, Any]) -> dict[str, Any] | None:
    min_mb = float(settings.get("min_seed_mb") or 0)
    exclude_iso = bool(settings.get("exclude_iso", True))
    exclude_ts = bool(settings.get("exclude_ts", True))
    usable = []
    for row in rows:
        name = str(row.get("zname") or "")
        if exclude_iso and is_iso(name):
            continue
        if exclude_ts and is_ts(name):
            continue
        mb = parse_size_mb(str(row.get("zsize") or ""))
        if min_mb and mb and mb < min_mb:
            continue
        usable.append(row)
    if not usable:
        return None
    usable.sort(key=lambda r: (quality_score(str(r.get("zname") or "")), parse_size_mb(str(r.get("zsize") or "")), item_ezt(r)), reverse=True)
    return usable[0]


def mirror_state(state: dict[str, Any]) -> None:
    try:
        save_json(MIRROR_STATE_PATH, state)
    except OSError as exc:
        log.warning("写入 site_watcher_state.json 镜像失败: %s", exc)


def cycle(settings: dict[str, Any], state: dict[str, Any], site: SiteClient, submitter: Any, dry_run: bool = False) -> bool:
    rows = gather_rows(site, settings)
    if not rows:
        log.warning("本次未获取到站点列表")
        state["last_cycle_at"] = now_iso()
        mirror_state(state)
        return False

    groups: dict[str, dict[str, Any]] = {}
    for row in rows:
        code = item_code(row)
        if not code:
            continue
        g = groups.setdefault(code, {"code": code, "title": row.get("title") or "", "rows": [], "max_ezt": 0})
        g["rows"].append(row)
        g["max_ezt"] = max(g["max_ezt"], item_ezt(row))
        if not g["title"] and row.get("title"):
            g["title"] = row["title"]

    seen_ezt: dict[str, int] = state.setdefault("seen_ezt", {})
    baseline = not bool(state.get("baseline_done"))

    if baseline:
        for code, g in groups.items():
            seen_ezt[code] = max(seen_ezt.get(code, 0), int(g["max_ezt"]))
        state["baseline_done"] = True
        state["baseline_at"] = now_iso()
        state["last_cycle_at"] = now_iso()
        save_json(STATE_PATH, state)
        mirror_state(state)
        log.info("站点监控基线已建立：%s 条资源，历史不提交；之后只处理新增", len(groups))
        return False

    provider = str(settings.get("provider") or "115")
    target_id = str(settings.get("target_dir_id") or "")
    target_name = str(settings.get("target_dir_name") or "")
    source = str(settings.get("source") or "site")
    budget = max(1, int(settings.get("max_per_run", 5)))
    if isinstance(submitter, Cloud115):
        left, total = submitter.quota()
        state["quota"] = {"left": left, "total": total, "at": now_iso()}
        if left is not None and left <= 0:
            log.warning("115 离线额度已用尽（剩余 %s / %s），本轮暂停", left, total)
            state["last_cycle_at"] = now_iso()
            save_json(STATE_PATH, state)
            mirror_state(state)
            return False
    cloud115 = Cloud115(settings) if settings.get("site_115_enabled", True) else None
    cloud115_ok = cloud115 is not None
    if cloud115 is not None:
        left115, total115 = cloud115.quota()
        state["quota"] = {"left": left115, "total": total115, "at": now_iso()}
        if left115 is not None and left115 <= 0:
            cloud115_ok = False
            log.warning("115 云下载额度已用尽（剩余 %s / %s），本轮跳过 115 离线，等待额度恢复", left115, total115)
    site_push_bot = str(settings.get("site_push_bot") or "115_offline")
    quota_blocked = push_quota_blocked(settings)
    if quota_blocked:
        log.warning("QQ 官方机器人主动消息已达单群每日上限：本轮继续离线，图文/反馈进入待补发队列")
    attempts: dict[str, int] = state.setdefault("attempts", {})
    seen_magnets: dict[str, Any] = state.setdefault("seen_magnets", {})
    target_done: dict[str, dict[str, Any]] = state.setdefault("target_done", {})
    notified: dict[str, Any] = state.setdefault("notified", {})
    feedback_sent: dict[str, dict[str, Any]] = state.setdefault("feedback_sent", {})
    # 磁力更新同步转发 QQ 群（个人号 153272457 → 122311570）：待发队列 + 已转发记录
    qq_fwd_enabled = bool(settings.get("qq_group_forward_enabled", False))
    qq_fwd_groups = [int(x) for x in (settings.get("qq_group_forward_groups") or []) if str(x).isdigit()]
    qq_forwarded: dict[str, Any] = state.setdefault("qq_forwarded", {})
    qq_fwd_pending: list[dict[str, Any]] = state.setdefault("qq_fwd_pending", [])

    def forward_qq_notify(recs: list[dict[str, Any]], card: bytes | None = None, card_text: str | None = None) -> bool:
        """把新资源以「图片卡片 + 磁力文字」（与 CF 群同一张卡、同一段文字）同步转发到 QQ 群。
        recs 可为一条或多条：多条 = 同一部片短时间更新的多个磁力，合并进一条消息（编号 1️⃣2️⃣…）。
        card 未提供时用 recs 里的 tmdb/seed 重绘（仅失败重试时才会发生，正常路径复用 CF 已生成的卡片）。"""
        if not qq_fwd_enabled or not qq_fwd_groups:
            return False
        recs = [r for r in (recs or []) if isinstance(r, dict) and r.get("hash")]
        recs = [r for r in recs if str(r["hash"]) not in qq_forwarded]
        if not recs:
            return True
        title = str(recs[0].get("title") or "")
        if card_text is None:
            nums = ["1️⃣", "2️⃣", "3️⃣", "4️⃣", "5️⃣", "6️⃣", "7️⃣", "8️⃣", "9️⃣", "🔟"]
            card_text = "🎬 %s\n%s" % (title, "\n".join(
                "%s %s" % (nums[i - 1] if i <= 10 else str(i) + ".", str(r.get("link") or r.get("magnet") or ""))
                for i, r in enumerate(recs, 1)))
        if card is None and recs[0].get("tmdb"):
            try:
                card = build_movie_card(settings, recs[0].get("tmdb"), title, recs[0].get("seed") or {})
            except Exception as exc:
                log.warning("QQ 群卡片重绘失败（改为纯文字）：%s", exc)
                card = None
        if _qq_send_segs(settings, qq_fwd_groups,
                         ([{"type": "image", "data": {"file": "base64://" + base64.b64encode(card).decode()}}] if card else [])
                         + [{"type": "text", "data": {"text": card_text}}]):
            now = now_iso()
            for r in recs:
                qq_forwarded[str(r["hash"])] = now
            log.info("QQ 群图文已发送：%s（%s 条磁力）→ %s", title, len(recs), qq_fwd_groups)
            return True
        for r in recs:
            if not any(str(x.get("hash")) == str(r["hash"]) for x in qq_fwd_pending):
                rr = dict(r)
                rr.setdefault("at", now_iso())
                qq_fwd_pending.append(rr)
        log.warning("QQ 群图文发送失败，已入待重试：%s（%s 条）", title, len(recs))
        return False

    def flush_qq_group_forward() -> None:
        """重试之前发送失败的 QQ 群图文（用缓存的 tmdb/seed 重绘卡片，不请求站点）。"""
        if not qq_fwd_enabled or not qq_fwd_groups or not qq_fwd_pending:
            return
        pending = list(qq_fwd_pending)
        qq_fwd_pending[:] = []
        for rec in pending:
            if not isinstance(rec, dict) or not rec.get("hash"):
                continue
            if str(rec["hash"]) in qq_forwarded:
                continue
            forward_qq_notify(rec)
        if len(qq_forwarded) > 4000:
            for k in list(qq_forwarded.keys())[:len(qq_forwarded) - 2000]:
                qq_forwarded.pop(k, None)
    # Backfill per-target completion from historical submissions after an upgrade.
    for old in state.get("submitted", []):
        h = old.get("hash")
        p = old.get("provider")
        if h and p:
            target_done.setdefault(str(h), {})[str(p)] = old.get("at") or now_iso()
    submitted_before = len(state.get("submitted", []))
    errors = 0

    def send_target_feedback(info_hash: str, info_hash_title: str, provider_name: str, ok: bool,
                             seed: dict[str, Any], reason: str = "") -> None:
        key = provider_name + ("_ok" if ok else "_fail")
        if feedback_sent.setdefault(info_hash, {}).get(key):
            return
        target_name = str(settings.get("115_target_name") if provider_name == "115" else settings.get("target_dir_name")) or ("待归档" if provider_name == "115" else "TTD频道监控")
        md = site_feedback_md(provider_name, ok, info_hash_title,
                              str(seed.get("zname") or ""), str(seed.get("zsize") or ""), target_name, reason)
        feedback_bot = "123_offline" if provider_name == "123" else "115_offline"
        sent_ok = False if quota_blocked else push_cf_md(settings, md, feedback_bot)
        if sent_ok:
            feedback_sent[info_hash][key] = now_iso()
            pending = state.get("pending_feedback") or []
            if pending:
                state["pending_feedback"] = [x for x in pending if not (str(x.get("hash")) == info_hash and str(x.get("key")) == key)]
            log.info("CF %s转存反馈已发送：%s", "123" if provider_name == "123" else "115", info_hash_title)
        else:
            pending = state.setdefault("pending_feedback", [])
            if not any(str(x.get("hash")) == info_hash and str(x.get("key")) == key for x in pending):
                pending.append({
                    "hash": info_hash, "key": key, "provider": provider_name, "ok": bool(ok),
                    "title": info_hash_title, "seed_name": str(seed.get("zname") or ""),
                    "size": str(seed.get("zsize") or ""), "target": target_name,
                    "reason": str(reason or "")[:200], "at": now_iso(),
                })
            if quota_blocked:
                log.info("QQ 配额已耗尽，%s转存反馈已入待补发队列：%s", provider_name, info_hash_title)
            else:
                log.warning("CF %s转存反馈发送失败，已入待补发队列：%s", provider_name, info_hash_title)

    def flush_pending_feedback() -> None:
        """配额恢复后补发此前失败的 123/115 站点反馈。"""
        pending = state.get("pending_feedback") or []
        if not pending:
            return
        remaining = []
        sent_n = 0
        for rec in pending:
            h = str(rec.get("hash") or "")
            key = str(rec.get("key") or "")
            if not h or (feedback_sent.get(h) or {}).get(key):
                continue
            md = site_feedback_md(str(rec.get("provider") or "115"), bool(rec.get("ok")),
                                  str(rec.get("title") or ""), str(rec.get("seed_name") or ""),
                                  str(rec.get("size") or ""), str(rec.get("target") or ""),
                                  str(rec.get("reason") or ""))
            feedback_bot = "123_offline" if str(rec.get("provider") or "115") == "123" else "115_offline"
            if push_cf_md(settings, md, feedback_bot):
                feedback_sent.setdefault(h, {})[key] = now_iso()
                sent_n += 1
            else:
                remaining.append(rec)
        state["pending_feedback"] = remaining
        if sent_n or remaining:
            log.info("待补发站点反馈：本轮发送 %s 条，剩余 %s 条", sent_n, len(remaining))

    def record_submission(info_hash: str, provider_name: str, record: dict[str, Any]) -> None:
        state.setdefault("submitted", []).append(record)
        state["submitted"] = state["submitted"][-200:]
        target_done.setdefault(info_hash, {})[provider_name] = record.get("at") or now_iso()

    def push_notify_record(rec: dict[str, Any]) -> bool:
        info_hash = str(rec.get("hash") or "")
        title = str(rec.get("title") or "")
        seed = rec.get("seed") or {}
        tmdb_data = rec.get("tmdb") or None
        link = str(rec.get("link") or "")
        if not info_hash or notified.get(info_hash):
            return True
        card_text = f"🎬 {title}\n1️⃣ {link}"
        card = build_movie_card(settings, tmdb_data or {}, title, seed) if tmdb_data else None
        # 同步转发 QQ 群（个人号 153272457）：同一张卡 + 同一段磁力文字，与 CF 群格式一致
        try:
            forward_qq_notify(rec, card, card_text)
        except Exception as exc:
            log.warning("QQ 群同步转发异常（不影响 CF 推送）：%s", exc)
        if not card:
            if push_cf(settings, card_text, site_push_bot):
                notified[info_hash] = now_iso()
                log.info("CF 文字已发送（无 TMDB 卡片）：%s", title)
                return True
            return False
        if not push_cf_image(settings, card, card_text, site_push_bot):
            return False
        notified[info_hash] = now_iso()
        log.info("CF 图文已发送：%s", title)
        return True

    def post_channel(title: str, link: str, seed: dict[str, Any]) -> bool:
        """把站点磁力推到「画帧•115」QQ 频道的「115 专区」。
        走 GUI 自动化脚本（容器内 Xvfb + XTest），串行且有间隔，失败不影响主流程。"""
        if not settings.get("qqchannel_post_enabled", False):
            return False
        if not str(link or "").startswith("magnet:"):
            return False
        script = str(settings.get("qqchannel_post_script")
                     or "/vol1/@appshare/fn-deepseek-harness/resource-library/qqbot-deploy/scripts/qqchannel/post.sh")
        size = str(seed.get("zsize") or "").strip()
        lines = [str(title or "").strip()[:160], link]
        if size:
            lines.append("大小 " + size + " · 不太灵资源站")
        text = "\n".join(x for x in lines if x)
        lock = Path("/tmp/.qqchannel_post.lock")
        try:
            import fcntl
            with open(lock, "w") as lf:
                fcntl.flock(lf, fcntl.LOCK_EX)          # GUI 操作必须串行
                log.info("推送到 QQ 频道：%s", title)
                r = subprocess.run(["bash", script, text], capture_output=True, text=True, timeout=240)
            ok = r.returncode == 0
            if ok:
                log.info("QQ 频道已发表：%s", title)
            else:
                log.warning("QQ 频道发帖失败(rc=%s)：%s", r.returncode, (r.stdout or r.stderr or "")[-200:])
            return ok
        except Exception as exc:
            log.warning("QQ 频道发帖异常：%s", exc)
            return False

    # 按片（code/title）缓冲本轮新磁力，统一合并推送（同一部片短时间多个版本/集数 → 一条消息多个磁力）
    notify_groups: dict[str, dict[str, Any]] = {}
    qq_fwd_cfg = bool(settings.get("qq_group_forward_enabled", False)) and bool(qq_fwd_groups)

    def notify_item(info_hash: str, title: str, seed: dict[str, Any], tmdb_data: dict[str, Any] | None, link: str) -> bool:
        if notified.get(info_hash):
            return True
        rec = {"hash": info_hash, "title": title, "seed": seed, "tmdb": tmdb_data, "link": link, "at": now_iso()}
        if quota_blocked:
            pending = state.setdefault("pending_notify", [])
            if not any(str(x.get("hash")) == info_hash for x in pending):
                pending.append(rec)
            log.info("QQ 配额已耗尽，图文已入待补发队列：%s", title)
            return False
        key = (title or "").strip()[:160]
        grp = notify_groups.setdefault(key, {"title": key, "tmdb": tmdb_data, "recs": []})
        if tmdb_data and not grp.get("tmdb"):
            grp["tmdb"] = tmdb_data
        grp["recs"].append(rec)
        return True

    def flush_notify_groups() -> None:
        """把按片缓冲的新磁力合并推送：一张卡片（底部资源块按条数增加）+ 编号磁力文字。
        CF 群与 QQ 群各发一次；同一 hash 只发一次；失败保留待重试。"""
        for key, grp in list(notify_groups.items()):
            recs = [r for r in grp["recs"] if str(r.get("hash")) not in notified]
            if not recs:
                notify_groups.pop(key, None)
                continue
            title = grp["title"]
            tmdb_data = grp.get("tmdb")
            seed0 = recs[0].get("seed") or {}
            nums = ["1️⃣", "2️⃣", "3️⃣", "4️⃣", "5️⃣", "6️⃣", "7️⃣", "8️⃣", "9️⃣", "🔟"]
            card_text = "🎬 %s\n%s" % (title, "\n".join(
                "%s %s" % (nums[i - 1] if i <= 10 else str(i) + ".", str(r.get("link") or ""))
                for i, r in enumerate(recs, 1)))
            card = None
            if tmdb_data:
                try:
                    card = build_movie_card(settings, tmdb_data, title, seed0, extra_items=[r.get("seed") or {} for r in recs])
                except Exception as exc:
                    log.warning("合并卡片生成失败 %s（降级单卡）：%s", title, exc)
                    try:
                        card = build_movie_card(settings, tmdb_data, title, seed0)
                    except Exception:
                        card = None
            ok_cf = False
            if card:
                ok_cf = push_cf_image(settings, card, card_text, site_push_bot)
            else:
                ok_cf = push_cf(settings, card_text, site_push_bot)
            # QQ 群同步（同一张卡/同一段文字）
            if qq_fwd_cfg:
                try:
                    forward_qq_notify(recs, card, card_text)
                except Exception as exc:
                    log.warning("QQ 群同步转发异常（不影响 CF 推送）：%s", exc)
            if ok_cf:
                for r in recs:
                    notified[str(r["hash"])] = now_iso()
                    pp = state.get("pending_notify") or []
                    if pp:
                        state["pending_notify"] = [x for x in pp if str(x.get("hash")) != str(r["hash"])]
                try:
                    post_channel(title, str(recs[0].get("link") or ""), seed0)
                except Exception as exc:
                    log.debug("频道推送跳过：%s", exc)
                log.info("CF 图文已发送：%s（%s 条磁力）", title, len(recs))
            else:
                pp = state.setdefault("pending_notify", [])
                for r in recs:
                    if not any(str(x.get("hash")) == str(r["hash"]) for x in pp):
                        pp.append(r)
                log.warning("CF 合并图文推送失败，已入待补发：%s（%s 条）", title, len(recs))
            notify_groups.pop(key, None)

    def flush_pending_notify() -> None:
        """配额恢复后补发此前失败的图文（按片合并，走与正常路径相同的 flush_notify_groups）。"""
        pending = state.get("pending_notify") or []
        if not pending:
            return
        state["pending_notify"] = []
        for rec in pending:
            if notified.get(str(rec.get("hash") or "")):
                continue
            key = (str(rec.get("title") or "")).strip()[:160]
            grp = notify_groups.setdefault(key, {"title": key, "tmdb": rec.get("tmdb"), "recs": []})
            if rec.get("tmdb") and not grp.get("tmdb"):
                grp["tmdb"] = rec.get("tmdb")
            grp["recs"].append(rec)
        flush_notify_groups()

    if not quota_blocked:
        flush_pending_feedback()
        flush_pending_notify()
    flush_qq_group_forward()
    # Older unprocessed groups first so a burst does not silently skip entries.
    ordered = sorted((g for g in groups.values() if g["max_ezt"] > int(seen_ezt.get(g["code"], 0))),
                     key=lambda g: (g["max_ezt"], g["code"]))

    for group in ordered:
        code = group["code"]
        max_ezt = int(group["max_ezt"])
        fresh = [r for r in group["rows"] if item_ezt(r) > int(seen_ezt.get(code, 0))]
        if not fresh:
            seen_ezt[code] = max_ezt
            continue

        by_episode: dict[str, list[dict[str, Any]]] = {}
        for row in fresh:
            by_episode.setdefault(episode_key(str(row.get("zname") or "")), []).append(row)

        selected: list[dict[str, Any]] = []
        for ep_rows in by_episode.values():
            best = choose_seed(ep_rows, settings)
            if best:
                selected.append(best)
        selected.sort(key=lambda r: item_ezt(r))

        if not selected:
            seen_ezt[code] = max_ezt
            log.info("「%s」新增资源均被过滤规则排除，已跳过", group["title"] or code)
            continue

        tmdb_cache = state.setdefault("tmdb_cache", {})
        tkey = str(group["title"] or "").strip()
        if tkey and tkey in tmdb_cache and not tmdb_cache.get(tkey):
            tmdb_cache.pop(tkey, None)
        if tkey and tkey not in tmdb_cache:
            found = tmdb_search(settings, tkey)
            if not found:
                # 网关搜不到 → TMDB 官方 API 兜底（否则这些片没有海报卡片）
                found = tmdb_direct_search(tkey)
            if found:
                tmdb_cache[tkey] = found
        tmdb = tmdb_cache.get(tkey) if tkey else None
        if settings.get("tmdb_search_enabled", True) and not tmdb:
            if settings.get("tmdb_required", True):
                # Do not cache a miss forever: a transient TMDB failure must be retried.
                log.warning("「%s」TMDB 暂时搜不到，保留待下一轮重试", group["title"] or code)
                continue
            log.info("「%s」TMDB 无匹配，按照单全收继续离线", group["title"] or code)
        if tmdb:
            release_days = int(settings.get("tmdb_release_days") or 0)
            effective_date = tmdb_effective_date(tmdb)
            if release_days > 0:
                try:
                    rel = datetime.strptime(effective_date[:10], "%Y-%m-%d").replace(tzinfo=CST)
                    age_days = (datetime.now(CST) - rel).days
                    if age_days > release_days:
                        seen_ezt[code] = max_ezt
                        log.info("「%s」TMDB 日期 %s 超过 %s 天，跳过", group["title"], effective_date, release_days)
                        continue
                except Exception:
                    log.warning("「%s」TMDB 日期无法解析（%s），保留待下一轮重试", group["title"], effective_date or "-")
                    continue
            log.info("「%s」TMDB 命中：%s (%s, %s)", group["title"], tmdb.get("title"), tmdb.get("year"), effective_date or tmdb.get("release_date"))

        group_ok = True
        offline_failed = False
        quota_skipped_115 = False
        for seed in selected:
            if budget <= 0:
                group_ok = False
                offline_failed = True
                break
            seed_id = str(seed.get("id") or "")
            seed_name = str(seed.get("zname") or "")
            link = ""
            info_hash = ""
            try:
                link = site.magnet(seed_id, str(seed.get("magnet_grant") or ""))
                m = re.search(r"btih:([0-9a-fA-F]{32,40})", link)
                info_hash = (m.group(1).lower() if m else link)
                done = target_done.setdefault(info_hash, {})
                primary_done = bool(done.get(provider))
                need_primary = not primary_done
                if cloud115 is not None and not cloud115_ok and provider != "115" and not bool(done.get("115")):
                    quota_skipped_115 = True
                need_115 = cloud115 is not None and cloud115_ok and provider != "115" and not bool(done.get("115"))
                need_notify = not bool(notified.get(info_hash))
                if not need_primary and not need_115 and not need_notify:
                    log.info("磁力目标均已处理，跳过: %s", info_hash)
                    budget -= 1
                    continue
                if dry_run:
                    log.info("[DRY-RUN] %s | %s | %.1f MB | %s", group["title"], seed_name, parse_size_mb(seed.get("zsize") or ""), link[:100])
                    budget -= 1
                    seen_magnets[info_hash] = {"at": now_iso(), "dry_run": True}
                    continue
                if need_primary:
                    try:
                        if provider == "115" and cloud115 is not None:
                            result = cloud115.add_task(link, target_id)
                        elif isinstance(submitter, (Cloud115, Cloud123)):
                            result = submitter.add_task(link, target_id)
                        else:
                            result = submitter.offline(link, provider, source)
                        record = {
                            "at": now_iso(), "site": source, "code": code,
                            "title": group["title"], "seed_id": seed_id, "seed_name": seed_name,
                            "size": str(seed.get("zsize") or ""), "episode_key": episode_key(seed_name),
                            "magnet": link, "hash": info_hash, "provider": provider,
                            "target_dir_id": target_id, "target_dir_name": target_name,
                            "response": result, "tmdb": tmdb,
                        }
                        record_submission(info_hash, provider, record)
                        if provider == "123":
                            send_target_feedback(info_hash, str(group["title"] or ""), "123", True, seed)
                    except Exception as exc:
                        group_ok = False
                        offline_failed = True
                        errors += 1
                        log.error("主目标 %s 离线失败 %s %s: %s", provider, code, seed_id, exc)
                        if provider == "123":
                            send_target_feedback(info_hash, str(group["title"] or ""), "123", False, seed, str(exc))
                if need_115:
                    target115 = str(settings.get("115_target_pid") or "")
                    try:
                        result115 = cloud115.add_task(link, target115)
                    except Exception as exc:
                        errors += 1
                        group_ok = False
                        offline_failed = True
                        log.error("115 离线失败 %s %s: %s", code, seed_id, exc)
                        append_115_ledger(settings, {"time": now_iso(), "source": "0bt0站点监控", "type": "离线",
                            "status": "失败", "title": group["title"], "share_url": link,
                            "target": str(settings.get("115_target_name") or "待归档"), "detail": str(exc)[:300]})
                        send_target_feedback(info_hash, str(group["title"] or ""), "115", False, seed, str(exc))
                        budget -= 1
                        continue
                    rec115 = {"at": now_iso(), "site": source, "code": code, "title": group["title"],
                              "seed_id": seed_id, "seed_name": seed_name, "size": str(seed.get("zsize") or ""),
                              "episode_key": episode_key(seed_name), "magnet": link, "hash": info_hash,
                              "provider": "115", "target_dir_id": target115,
                              "target_dir_name": str(settings.get("115_target_name") or "待归档"),
                              "response": result115, "note": "site-115", "tmdb": tmdb}
                    record_submission(info_hash, "115", rec115)
                    append_115_ledger(settings, {"time": now_iso(), "source": "0bt0站点监控",
                        "type": "离线", "status": "成功", "title": group["title"], "share_url": link,
                        "target": str(settings.get("115_target_name") or "待归档"), "detail": "115离线已提交"})
                    send_target_feedback(info_hash, str(group["title"] or ""), "115", True, seed)
                # Both target stores are now done (or only the configured primary is enabled).
                if need_notify and (target_done.get(info_hash, {}).get(provider) or target_done.get(info_hash, {}).get("115")):
                    if not notify_item(info_hash, str(group["title"] or "").replace("\n", " ")[:160], seed, tmdb, link):
                        log.warning("CF 图文推送未成功，已保留待补发：%s", group["title"])
                seen_magnets[info_hash] = {"at": now_iso(), "record": len(state.get("submitted", [])) - 1}
                budget -= 1
                log.info("已提交离线：%s | %s", group["title"], seed_name)
            except Exception as exc:
                group_ok = False
                offline_failed = True
                errors += 1
                log.error("处理失败 code=%s seed=%s: %s", code, seed_id, exc)
                if info_hash and provider == "123" and not target_done.get(info_hash, {}).get("123"):
                    send_target_feedback(info_hash, str(group["title"] or ""), "123", False, seed, str(exc))

        if quota_skipped_115:
            # 115 云下载额度已用尽：保留该组，下一轮继续等待额度恢复后补 115
            log.info("「%s」115 云下载额度已用尽，保留待下一轮补 115", group["title"] or code)
        elif group_ok:
            seen_ezt[code] = max_ezt
            attempts.pop(code, None)
        elif not offline_failed:
            # 离线目标都已成功，仅图文/通知推送失败：保留下一轮重试，不累计失败次数
            attempts.pop(code, None)
            log.warning("「%s」离线已提交，仅推送失败，保留下一轮重试", group["title"] or code)
        elif quota_blocked:
            # QQ 配额耗尽期间不累计失败次数，避免把待补发/待重试条目永久跳过
            log.warning("「%s」本轮有离线失败，QQ 配额已耗尽，保留下一轮重试", group["title"] or code)
        else:
            attempts[code] = int(attempts.get(code, 0)) + 1
            if attempts[code] >= int(settings.get("max_attempts", 3)):
                seen_ezt[code] = max_ezt
                log.error("「%s」连续 %s 次失败，标记跳过", group["title"] or code, attempts[code])
        if budget <= 0:
            break

    flush_notify_groups()
    flush_qq_group_forward()
    state["last_cycle_at"] = now_iso()
    state["last_errors"] = errors
    save_json(STATE_PATH, state)
    mirror_state(state)
    new_count = len(state.get("submitted", [])) - submitted_before
    if new_count:
        log.info("本轮新增 %s 条离线任务（目标 %s / %s）", new_count, provider, target_name or target_id)
    return new_count > 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    setup_logging()
    settings = load_settings()
    state = load_json(STATE_PATH, {"version": 1, "baseline_done": False, "seen_ezt": {}})
    token = ensure_token(settings)
    if not token:
        log.error("没有可用的站点 token，停止本轮")
        if not args.loop:
            return 1
    site = SiteClient(settings, token)
    submit_mode = str(settings.get("submit_mode") or "115").lower()
    if submit_mode in ("115", "115_direct", "direct"):
        submitter: Any = Cloud115(settings)
    elif submit_mode in ("123", "123_web", "123_direct"):
        submitter = Cloud123(settings)
    else:
        submitter = TgtoDrive(settings)
    interval = int(settings.get("poll_seconds", 600))

    if args.once or not args.loop:
        try:
            cycle(settings, state, site, submitter, dry_run=args.dry_run)
        except Exception:
            log.exception("cycle failed")
            return 1
        return 0

    log.info("tgtodrive site magnet watcher starting (poll=%ss, categories=%s, provider=%s, target=%s)",
             interval, settings.get("categories"), settings.get("provider"), settings.get("target_dir_name") or settings.get("target_dir_id"))
    while True:
        try:
            # Refresh a near-expiry token once per cycle.
            if site.token and token_exp(site.token) <= time.time() + 86400:
                site.token = ensure_token(settings) or site.token
            cycle(settings, state, site, submitter, dry_run=args.dry_run)
        except Exception:
            log.exception("cycle failed")
        time.sleep(interval)


if __name__ == "__main__":
    raise SystemExit(main())