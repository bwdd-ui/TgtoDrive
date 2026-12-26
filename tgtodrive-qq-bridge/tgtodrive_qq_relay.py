#!/usr/bin/env python3
"""TgtoDrive QQ relay: receives monitor_115 forwarded text and
1) forwards it to the target QQ group via SnowLuma OneBot HTTP;
2) transfers each 115 share link via TgtoDrive's own tgto115.transfer_shared_link.
"""
from __future__ import annotations
import json, logging, os, re, subprocess, threading, time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE = Path(__file__).resolve().parent
SETTINGS = json.loads((BASE / "settings.json").read_text(encoding="utf-8"))
LOG_PATH = BASE / "relay.log"
LEDGER_PATH = "/vol1/1000/docker/tgtodrive/db/tgtodrive_115_tasks.json"
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()])
log = logging.getLogger("tgtodrive-qq-relay")

LINK_RE = re.compile(r"https?://(?:www\.)?(?:115\.com|115cdn\.com|anxia\.com|115drive)/s/[0-9A-Za-z\-]+[^\"'\s<>]*", re.I)
PWD_RE = re.compile(r"(?:访问码|提取码|密码|pwd)[::\s]+([0-9A-Za-z]{4,6})", re.I)
LOCK = threading.Lock()

def load_runtime():
    """Load tokens from the deployed qqbot config so they stay in sync."""
    rsc = json.loads(Path(SETTINGS["resource_search_config"]).read_text(encoding="utf-8"))
    mon = json.loads(Path(SETTINGS["monitor_config"]).read_text(encoding="utf-8"))
    return rsc, mon

def send_group(text: str) -> list[dict]:
    rsc, mon = load_runtime()
    http = SETTINGS.get("onebot_http") or "http://127.0.0.1:3000"
    token = rsc.get("onebot_token") or ""
    groups = SETTINGS.get("target_groups") or []
    out = []
    for gid in groups:
        try:
            import requests
            r = requests.post(http.rstrip("/") + "/send_group_msg",
                              json={"group_id": int(gid), "message": text},
                              headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                              timeout=20)
            j = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
            out.append({"group": str(gid), "sent": 1 if (r.status_code == 200 and j.get("status") == "ok") else 0,
                        "status_code": r.status_code, "response": j.get("message") or j.get("wording") or ""})
        except Exception as exc:
            out.append({"group": str(gid), "sent": 0, "err": str(exc)})
    return out

def clean_link(raw: str, text: str) -> str:
    s = raw.split("\\")[0].strip().rstrip("，。；！？）】》\"'")
    if "#" in s:
        s = s.split("#", 1)[0]
    if "password=" not in s.lower() and "pwd=" not in s.lower():
        m = PWD_RE.search(text)
        if m:
            s += ("&" if "?" in s else "?") + "password=" + m.group(1)
    return s

TGTO_CODE = r'''
import sys,json,tgto115
d=json.loads(sys.stdin.read())
tgto115.COOKIES=d["cookie"]
c=tgto115.init_115_client()
out=[]
for u in d["urls"]:
    try:
        ok=tgto115.transfer_shared_link(c,u,d["target_pid"])
        out.append({"url":u,"ok":bool(ok)})
    except Exception as e:
        out.append({"url":u,"ok":False,"err":str(e)[:300]})
print("QQRELAY_JSON:"+json.dumps(out,ensure_ascii=False))
'''

def transfer_links(urls: list[str]) -> dict:
    if not urls:
        return {"ok": True, "results": []}
    cookie_path = Path(SETTINGS["cookie_file"])
    cookie = cookie_path.read_text(encoding="utf-8").strip()
    payload = json.dumps({"cookie": cookie, "urls": urls, "target_pid": int(SETTINGS["target_pid"])})
    cmd = ["docker", "exec", "-i", SETTINGS.get("tgto_container", "TgtoDrive"), "python3", "-c", TGTO_CODE]
    if os.geteuid() != 0:
        cmd = ["sudo", "-n"] + cmd
    try:
        p = subprocess.run(cmd, input=payload, text=True, capture_output=True, timeout=600)
        lines = [x for x in (p.stdout or "").splitlines() if x.startswith("QQRELAY_JSON:")]
        if not lines:
            return {"ok": False, "err": (p.stderr or p.stdout or "")[-500:]}
        results = json.loads(lines[-1][len("QQRELAY_JSON:"):])
        ok = bool(results) and all(x.get("ok") for x in results)
        return {"ok": ok, "results": results}
    except Exception as exc:
        return {"ok": False, "err": str(exc)}


def append_ledger(urls, results):
    """Append successful 115 transfers to the shared TgtoDrive 115 task ledger."""
    try:
        import json as _json
        p = Path(LEDGER_PATH)
        d = _json.loads(p.read_text(encoding="utf-8")) if p.exists() else {"tasks": []}
        tasks = d.setdefault("tasks", [])
        now = datetime.now().astimezone().isoformat(timespec="seconds")
        for r in results:
            if r.get("ok"):
                u = str(r.get("url") or "")
                tasks.insert(0, {"time": now, "source": "QQ监控(SnowLuma)", "type": "转存", "status": "成功",
                                 "title": "115分享 " + (u.split("/s/")[-1].split("?")[0] if "/s/" in u else u[:80]),
                                 "share_url": u, "target": "资源库转存", "detail": "tgtodrive-qq-relay"})
        d["updated_at"] = now
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_text(_json.dumps(d, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, p)
    except Exception as exc:
        log.warning("append ledger failed: %s", exc)

class Handler(BaseHTTPRequestHandler):
    server_version = "tgtodrive-qq-relay/1.0"

    def _send(self, code: int, obj: dict):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code); self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)

    def do_GET(self):
        if self.path in ("/health", "/api/115/relay"):
            self._send(200, {"ok": True, "service": "tgtodrive-qq-relay"})
        else: self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        if self.path != "/api/115/relay":
            return self._send(404, {"ok": False, "error": "not found"})
        _, mon = load_runtime()
        tok = mon.get("relay_token") or SETTINGS.get("relay_token") or ""
        if tok and self.headers.get("X-Res-Token", "") != tok:
            return self._send(401, {"ok": False, "error": "bad token"})
        try:
            n = int(self.headers.get("Content-Length", "0")); body = json.loads(self.rfile.read(n) or b"{}")
        except Exception as exc:
            return self._send(400, {"ok": False, "error": str(exc)})
        text = str(body.get("text") or "").strip(); src = str(body.get("src") or "")
        if not text: return self._send(400, {"ok": False, "error": "empty text"})
        links = [clean_link(x, text) for x in LINK_RE.findall(text)]
        with LOCK:
            posted = send_group(text)
            posted_count = sum(int(x.get("sent") or 0) for x in posted)
            tr = transfer_links(links) if links else {"ok": True, "results": []}
            append_ledger(links, tr.get("results") or [])
            ok_post = posted_count > 0
            log.info("relay src=%s links=%s posted=%s transfer_ok=%s results=%s", src, len(links), posted_count, tr.get("ok"), tr)
            return self._send(200, {"ok": True, "post": {"sent": posted_count, "posted": posted}, "transfer": tr})

if __name__ == "__main__":
    srv = ThreadingHTTPServer(("0.0.0.0", int(SETTINGS.get("listen_port", 3210))), Handler)
    print("tgtodrive-qq-relay listening %s:%s" % ("0.0.0.0", SETTINGS.get("listen_port", 3210)), flush=True)
    srv.serve_forever()
