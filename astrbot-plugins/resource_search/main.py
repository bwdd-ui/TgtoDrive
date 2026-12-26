import asyncio
import base64
import collections
import html
import http.cookiejar
import json
import os
import threading
import urllib.parse
import re
import subprocess
import time
import urllib.request

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.message_components import At, Node, Nodes, Plain
from astrbot.api.star import Context, Star, register

# 官方镜像域名池（取自发布页 www.butailing.com 的 HOSTS 数组，实测 7 个可用）。
# 站点对每个域名的「连续 50 次查看/下载」独立计数，多域名轮换可显著扩容；
# 某域名被 WAF 拦时自动切下一个，不再整体卡死。
MIRROR_HOSTS = [
    "www.butai0.com", "www.butai0.club",     # 实测最快（0.3~0.4s）
    "www.0bt0.com", "www.1bt0.com", "www.2bt0.com",
    "www.3bt0.com", "www.butai0.vip",
    "www.4bt0.com", "www.5bt0.com", "www.6bt0.com",
    "www.7bt0.com", "www.8bt0.com", "www.9bt0.com",
    "www.butai0.dev", "www.butai0.one", "www.butai0.xyz",
]
BASE = "http://" + MIRROR_HOSTS[0]
API = "/prod/api/v1/"
APP_ID = "83768d9ad4"
IDENTITY = "23734adac0301bccdcb107c4aa21f96c"
CONFIG_PATH = "/AstrBot/data/plugins/resource_search/config.json"
_PROCESSED_IDS = set()      # 进程级去重：多实例热重载也共享
_PROCESSED_ORDER = collections.deque()   # 按加入顺序，用于 LRU 淘汰
_PROCESSED_CAP = 2000       # 去重集合上限
_SELF_TASK = None           # 进程级单例轮询任务
_STATE_LOCK = threading.Lock()   # 保护 _pending / _PROCESSED_IDS / _recall_queue
_LIVE_TASK = None
_QW_LIVE_TASK = None           # 进程级单例：即时推送 loop（热重载多实例也只跑一个）
_PUSH_TASK = None           # 进程级单例：定时推送 loop
_DIGEST_TASK = None         # 进程级单例：日报 loop
_QW_WARM_TASK = None        # 进程级单例：七味验证码预热 loop
# 保护即时推送的「去重状态」。改造后不再是「整轮持锁」，而是三段
# 细粒度锁区间（锁①配置/基线、锁②实时过滤+预标记、锁③写 seen）。
# 必须是 RLock：_live_tick 最外层用 acquire(blocking=False) 防同进程重入，
# 内部三段再用 with 进入——普通 Lock 会在第二次获取时自死锁。
LIVE_TICK_LOCK = threading.RLock()

def _mark_processed(mk: str) -> bool:
    """记录一条已处理消息 ID；已存在返回 False。按加入顺序做 LRU 淘汰，
    不能用 list(set)[-N:] —— set 迭代顺序随机，会裁掉刚处理的、留下旧的。"""
    with _STATE_LOCK:
        if mk in _PROCESSED_IDS:
            return False
        _PROCESSED_IDS.add(mk)
        _PROCESSED_ORDER.append(mk)
        while len(_PROCESSED_ORDER) > _PROCESSED_CAP:
            _PROCESSED_IDS.discard(_PROCESSED_ORDER.popleft())
        return True


TRIGGERS = [
    "大佬分享下", "求分享下", "分享下", "有没有这部剧", "有没有这剧",
    "大佬分享", "求分享", "分享一下", "有没有",
    "帮我找", "麻烦找", "给我找", "安排一下", "求一下", "寻一下", "查一下", "找一下",
    "哪位有", "分一下", "分一个", "谁有",
    "想要", "来个", "给我", "帮我", "帮忙", "麻烦", "安排", "分享", "搜索",
    "搜", "找", "求", "要", "寻", "查",
]
DEFAULT_TRIGGERS = list(TRIGGERS)   # 硬编码默认，配置把 trigger_words 置空时回退用
FILLER_RE = re.compile(
    # 称呼词连同其后的「有」一起删：「哪位大神有敦煌英雄」→「敦煌英雄」，
    # 否则片名会变成「大神有敦煌英雄」，搜索必然 0 结果。
    r"(大神们|大佬们|同志们|朋友们|家人们|群友们|"
    r"大神有|大佬有|大牛有|老哥有|兄弟有|群友有|楼主有|吧友有|"
    r"大神|大佬|大牛|老哥|兄弟|群友|各位|楼主|吧友|朋友们|家人们|"
    r"谁有|有人|有没有人|哪位|可以|能不能|帮我|帮忙|麻烦|给我|我要|想要|求个|"
    r"吗|呢|啊|吧|的话|一下|资源|链接|种子|谢谢|请问|大佬|好人|港剧|台剧|美剧|日剧|"
    r"韩剧|泰剧|英剧|国产剧|国产|内地剧|日漫|国漫|动漫|动画|电影|电视剧|剧集|综艺|"
    r"纪录片|三部曲|系列|合集|高清|蓝光|原盘|蓝光原盘|4K|4k|1080P|2160P|中字|今天|版本|"
    r"国语|粤语|双语|未删减|完整版|在线|动画|舞台|都可以|感谢大佬|感谢|"
    r"这部剧|这剧|这部|分享|分一下|分一个|大佬|有没有|有吗|集数|季数|"
    r"人有|哪位|只要|只|就)"
)

TRIGGER_RE = re.compile(
    r"^(?:%s)\s*[:：]?\s*(.+)" % "|".join(re.escape(t) for t in sorted(TRIGGERS, key=len, reverse=True))
)

DEFAULT_CONFIG = {
    "group_ids": ["779169775"],
    # 这些 QQ 私聊机器人也能搜资源（无需 @）
    "private_search_users": [],
    # 定时推送：{"群号": [...]}，每小时把新资源打包成一个大合集推过去
    "push_groups": [],
    "push_interval_sec": 3600,
    "push_source_limit": 30,
    "push_max_nodes": 200,
    "trigger_words": ["搜", "搜索"],
    "site_user": "",
    "site_password": "",
    "gateway_url": "http://host.docker.internal:7863/v1/chat/completions",
    "gateway_key": "",
    "vision_model": "cn:fast-model",
    "max_results": 3,
    # 只发送这些网盘（站点实际只有 guangya/ali/quark/baidu/uc，没有 115）
    "pan_providers": ["115"],
    # 发送后多少秒撤回
    "recall_after_sec": 60,
    "snowluma_http": "http://snowluma:3000",
    "onebot_token": "",
    "max_seeds": 2,
}

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")


@register("resource_search", "local", "群里 @机器人 搜资源，调不太灵接口返回链接", "1.0.0")
class ResourceSearch(Star):
    def __init__(self, context: Context):
        super().__init__(context)
        self.cfg = self._validate_config(self._load_config())
        # 允许用配置覆盖触发词（之前改了不生效）
        global TRIGGERS
        tw = self.cfg.get("trigger_words")
        if isinstance(tw, list) and tw:
            TRIGGERS = [str(x) for x in tw if str(x).strip()]
            logger.info(f"[resource] 触发词来自配置: {len(TRIGGERS)} 个")
        self._op = None
        self._cj = None
        self._token = ""
        self._token_at = 0
        self._lock = asyncio.Lock()
        self._logging_in = False
        self._detail_cache = {}          # vid -> (ts, data)
        self._detail_ttl = 600           # 详情缓存 10 分钟
        self._token_checked_at = 0       # token 校验时间
        self._token_check_ttl = 300      # 5 分钟内不重复校验
        self._fetch_gap = 1.2            # 每次取详情之间歇 1.2 秒
        self._last_search_at = {}        # 群 -> 上次搜索时间
        self._search_gap = float(self.cfg.get("search_gap", 3))  # 仅作默认展示，实际实时读配置
        self._ctx = {}                   # 群 -> 上次搜索结果（供"第3季"式追问继承）
        self._last_cmd = {}              # (用户, 指令) -> 时间，用于防抖
        self._ctx_ttl = 180              # 上下文有效期 3 分钟（只有本人可续查）
        self._token_path = "/AstrBot/data/resource_search/token.json"
        self._cfg_mtime_seen = self._cfg_mtime()
        self._pending_path = "/AstrBot/data/resource_search/pending_recalls.json"
        self._pushed_path = "/AstrBot/data/resource_search/pushed_ids.json"
        self._seen_path = "/AstrBot/data/resource_search/push_seen.json"
        self._push_task = None
        self._self_id_cache = ""
        # 站点请求节流锁（模拟人类节奏，防 WAF）
        self._gap_lock = threading.Lock()
        # 会话重建锁（实例级：6 线程并发 _detail 时只允许一个真正重建）
        # 用 RLock 而非 Lock：当前审计确认 _ensure_locked 内部无重入路径
        #   - _new_session() 只建 opener，不调 _api
        #   - _solve_waf() 用 urllib 直连，不经过 _api
        #   - _login() 期间 _logging_in=True，_api 的 401/403 分支被它挡住
        # 但保留可重入性，避免将来有人在 _solve_waf 里加 _api 调用时死锁。
        self._ensure_lock = threading.RLock()
        self._pending = {}
        self._login_fails = 0
        self._last_login_err = ""
        self._load_token()

    def _load_pending(self):
        try:
            with open(self._pending_path, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            return {}

    def _save_pending(self):
        # 逐条跳过坏记录，不能因为一条异常就把整个待撤回列表写成 {}（会丢全部）
        try:
            with _STATE_LOCK:
                cutoff = time.time() - 86400
                good = {}
                for k, v in self._pending.items():
                    try:
                        if float(v.get("due", 0)) > cutoff:
                            good[k] = v
                    except Exception:
                        logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                        continue
                self._pending = good
                data = json.dumps(good)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            return
        try:
            tmp = f"{self._pending_path}.{threading.get_ident()}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(data)
            os.chmod(tmp, 0o600)
            os.replace(tmp, self._pending_path)
        except Exception as e:
            logger.warning(f"[resource] 保存待撤回记录失败: {e}")

    @filter.on_astrbot_loaded()
    async def _restore_recalls(self):
        """重启后把还没到期的撤回任务重新排上"""
        saved = self._load_pending()
        if not saved:
            return
        now = time.time()
        for mid, item in saved.items():
            delay = max(1.0, float(item.get("due", 0)) - now)
            with _STATE_LOCK:
                self._pending[mid] = item
            asyncio.create_task(self._recall_later(item.get("gid", ""), int(mid), delay))
        # 超过 1 小时的历史待撤回记录必然超 QQ 时限（普通成员 120 秒、
        # 管理员也有上限），撤不回来，直接丢弃避免每次重启都白试一遍
        _now = time.time()
        _stale = [k for k, v in (self._pending or {}).items()
                  if _now - float(v.get("due") or 0) > 3600]
        for k in _stale:
            self._pending.pop(k, None)
        if _stale:
            self._save_pending()
            logger.info(f"[resource] 丢弃 {len(_stale)} 个超时限的待撤回记录")
        if self._cfg_int("recall_after_sec", 0, 0) <= 0:
            # 已关闭撤回：清空历史待撤回记录，不恢复
            with _STATE_LOCK:
                self._pending = {}
            self._save_pending()
            logger.info("[resource] 撤回已关闭，清空待撤回队列")
            return
        logger.info(f"[resource] 恢复 {len(saved)} 个待撤回消息")

    def _load_token(self):
        try:
            with open(self._token_path, encoding="utf-8") as f:
                d = json.load(f)
            if d.get("token"):
                self._token = d["token"]
                self._token_at = d.get("at", 0)
                logger.info("[resource] 复用已保存的登录态")
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            pass

    def _save_token(self):
        try:
            with open(self._token_path, "w", encoding="utf-8") as f:
                json.dump({"token": self._token, "at": self._token_at}, f)
            os.chmod(self._token_path, 0o600)
        except Exception as e:
            logger.warning(f"[resource] 保存登录态失败: {e}")

    # ---------- 配置 ----------
    CFG_RULES = {
        "group_ids": (list, []), "no_mention_groups": (list, []),
        "push_groups": (list, []), "private_search_users": (list, []),
        "push_interval_sec": (int, 3600), "push_window_minutes": (int, 90),
        "push_chunk": (int, 50), "recall_after_sec": (int, 100),
        "search_gap": (int, 3), "card_gap_sec": (float, 1.2),
        "series_limit": (int, 1000), "recent_days": (int, 30),
        "max_posters": (int, 50), "links_per_card": (int, 8),
        "alert_enabled": (bool, True), "self_poll_enabled": (bool, True),
        "digest_enabled": (bool, True), "digest_hour": (int, 9),
        "trigger_words": (list, []),
    }

    def _validate_config(self, cfg: dict) -> dict:
        """启动时校验关键配置类型，不合法则回落默认值并告警"""
        bad = []
        for key, (typ, default) in self.CFG_RULES.items():
            if key not in cfg:
                continue
            val = cfg[key]
            if typ is float and isinstance(val, int):
                cfg[key] = float(val)
                continue
            if typ is int and isinstance(val, bool):
                bad.append(f"{key}=布尔值(应为整数)")
                cfg[key] = default
                continue
            if not isinstance(val, typ):
                bad.append(f"{key}={type(val).__name__}(应为{typ.__name__})")
                cfg[key] = default
        if bad:
            logger.warning("[resource] 配置项类型异常，已回落默认值: " + "; ".join(bad))
            self._cfg_issues = bad
        return cfg

    def _load_config(self, strict: bool = False) -> dict:
        """读配置。

        strict=True 用于热加载：读/解析失败必须抛异常，绝不能返回
        DEFAULT_CONFIG —— 否则 admin_console 正写到一半（半截 JSON）时，
        会把线上配置（触发词、群列表、推送群）静默重置成默认值。
        """
        os.makedirs(os.path.dirname(CONFIG_PATH), exist_ok=True)
        if not os.path.exists(CONFIG_PATH):
            # 热加载时文件不存在（admin 正在删除/重建配置）也不能回默认值，
            # 否则会把线上触发词、群列表静默重置；只有首次启动才写默认。
            if strict:
                raise FileNotFoundError(CONFIG_PATH)
            with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                json.dump(DEFAULT_CONFIG, f, ensure_ascii=False, indent=2)
            return dict(DEFAULT_CONFIG)
        try:
            with open(CONFIG_PATH, encoding="utf-8") as f:
                return {**DEFAULT_CONFIG, **json.load(f)}
        except Exception as e:
            logger.error(f"[resource] 读配置失败: {e}")
            if strict:
                raise
            return dict(DEFAULT_CONFIG)

    def _cfg_int(self, key: str, default: int, minimum: int = 0) -> int:
        """安全读取整数配置，异常/布尔值一律回落默认值，避免杀死后台循环。"""
        try:
            v = self.cfg.get(key, default)
            if isinstance(v, bool) or v is None:
                return default
            return max(minimum, int(v))
        except (TypeError, ValueError):
            return default

    def _cfg_mtime(self) -> float:
        try:
            return os.path.getmtime(CONFIG_PATH)
        except Exception:
            return 0.0

    def _maybe_reload_cfg(self):
        """admin_console 改配置后即时生效（无需重启），仅在文件 mtime 变化时重读。

        读失败（例如正写到一半、文件被截断）必须保留旧配置并且**不推进
        _cfg_mtime_seen**，这样下一轮会重试，而不是把线上配置重置成默认值。
        """
        try:
            mt = self._cfg_mtime()
            if mt == getattr(self, "_cfg_mtime_seen", 0):
                return
            new = self._validate_config(self._load_config(strict=True))
            # 触发词是模块级全局变量，必须同步刷新；配置里清空则回退硬编码默认
            global TRIGGERS
            tw = new.get("trigger_words")
            if isinstance(tw, list) and tw:
                TRIGGERS = [str(x) for x in tw if str(x).strip()]
            elif isinstance(tw, list):
                TRIGGERS = list(DEFAULT_TRIGGERS)
                logger.info("[resource] trigger_words 为空，已回退默认触发词")
            self.cfg = new
            self._cfg_mtime_seen = mt
            logger.info("[resource] 配置已热加载")
        except Exception as e:
            logger.warning(f"[resource] 配置热加载失败，保留旧配置并下轮重试: "
                           f"{type(e).__name__}: {e}")

    # ---------- 会话与反爬 ----------
    def _cur_base(self) -> str:
        """当前使用的镜像域名（自动跳过近期被标记为不可用的）"""
        try:
            bad = getattr(self, "_host_bad_until", None) or {}
            now = time.time()
            n = len(MIRROR_HOSTS)
            idx = int(getattr(self, "_host_idx", 0)) % n
            # 从当前指针起找第一个「没被标记」的域名；全都坏就仍返回当前的
            for _ in range(n):
                h = "http://" + MIRROR_HOSTS[idx]
                if bad.get(h, 0) <= now:
                    return h
                idx = (idx + 1) % n
            return "http://" + MIRROR_HOSTS[int(getattr(self, "_host_idx", 0)) % n]
        except Exception:
            return "http://" + MIRROR_HOSTS[0]

    def _rotate_host(self, why: str = "") -> str:
        """切到下一个镜像域名（某域名被 WAF/限流时调用）。

        每个域名独立计数，轮换后总可用额度 ≈ 域名数 × 单域名额度。
        """
        try:
            n = len(MIRROR_HOSTS)
            self._host_idx = (int(getattr(self, "_host_idx", 0)) + 1) % n
            new_host = MIRROR_HOSTS[self._host_idx]
            logger.warning(f"[resource] 切换镜像域名 → {new_host}"
                           f"{('（' + why + '）') if why else ''}")
            # 注意：**不**清 token / 不重建会话。
            # 实测站点账号体系跨域名通用，清掉 token 会让切域名后每条请求
            # 都重新登录，反而把成功率从 87% 打到 26%。
            return self._cur_base()
        except Exception:
            return self._cur_base()

    def _new_session(self):
        self._cj = http.cookiejar.CookieJar()
        # 代理出口：本机公网 IP 被站点限流时，配置 site_proxy 即可换 IP 访问
        # （格式 http://host:port 或 socks5://host:port，需要 curl 时自动带 -x）
        _px = str(self.cfg.get("site_proxy") or "").strip()
        _handlers = [urllib.request.HTTPCookieProcessor(self._cj)]
        if _px:
            _handlers.append(urllib.request.ProxyHandler(
                {"http": _px, "https": _px}))
            logger.info(f"[resource] 站点请求走代理出口: {_px}")
        op = urllib.request.build_opener(*_handlers)
        op.addheaders = [
            ("User-Agent", UA),
            ("Accept-Language", "zh-CN,zh;q=0.9"),
            ("Accept", "application/json, text/plain, */*"),
            ("Referer", self._cur_base() + "/"),
            ("X-Requested-With", "XMLHttpRequest"),
        ]
        self._op = op

    @staticmethod
    def _is_waf(html_text: str) -> bool:
        return ("GOEDGE_WAF_CAPTCHA_ID" in html_text) or ("Verify Yourself" in html_text) or ('id="ui-form"' in html_text)

    def _solve_waf(self, url: str):
        if self._op is None:
            self._new_session()
        r = self._op.open(url, timeout=25)
        body = r.read().decode("utf-8", "ignore")
        for _ in range(6):
            if not self._is_waf(body):
                return body
            cur = r.geturl()
            fields = dict(re.findall(r'name="([^"]+)"[^>]*value="([^"]*)"', body))
            nonce = re.search(r'setAttribute\("value","(\d+)"\)', body)
            if nonce:
                fields["nonce"] = nonce.group(1)
            if not fields:
                break
            req = urllib.request.Request(
                cur, data=urllib.parse.urlencode(fields).encode(), method="POST")
            r = self._op.open(req, timeout=25)
            body = r.read().decode("utf-8", "ignore")
        return body

    # ---------- 验证码 OCR ----------
    def _read_captcha(self, png: bytes) -> str:
        b64 = base64.b64encode(png).decode()
        payload = {
            "model": self.cfg["vision_model"],
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "图里是一道算术验证码。只把它照抄成算式，例如 12+7= ，不要计算、不要解释。"},
                {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{b64}"}},
            ]}],
            "max_tokens": 20,
        }
        req = urllib.request.Request(
            self.cfg["gateway_url"], data=json.dumps(payload).encode(),
            headers={"Authorization": f"Bearer {self.cfg['gateway_key']}",
                     "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            out = json.load(r)
        return (out["choices"][0]["message"]["content"] or "").strip()

    @staticmethod
    def _calc(expr: str) -> str:
        t = expr.replace("×", "*").replace("x", "*").replace("X", "*").replace("÷", "/")
        m = re.search(r"(\d+)\s*([+\-*/])\s*(\d+)", t)
        if not m:
            m2 = re.search(r"-?\d+", t)
            return m2.group(0) if m2 else ""
        a, op, b = int(m.group(1)), m.group(2), int(m.group(3))
        return str({"+": a + b, "-": a - b, "*": a * b, "/": (a // b if b else 0)}[op])

    # ---------- 接口 ----------
    def _solve_js_waf(self, body: str) -> bool:
        """新版 WAF：响应里直接给出 document.cookie 赋值，取出写入会话即可"""
        m = re.search(r'document\.cookie\s*=\s*"([^"]+)"', body or "")
        if not m:
            return False
        pair = m.group(1).split(";")[0].strip()
        if "=" not in pair:
            return False
        name, value = pair.split("=", 1)
        try:
            import http.cookiejar as cj
            from urllib.parse import urlparse
            host = urlparse(self._cur_base()).hostname or ""
            cookie = cj.Cookie(0, name, value, None, False, host, False, False,
                               "/", True, False, None, False, None, None, {})
            self._cj.set_cookie(cookie)
            logger.info(f"[resource] 已写入 WAF 校验 cookie: {name}")
            return True
        except Exception as e:
            logger.warning(f"[resource] 写入 WAF cookie 失败: {e}")
            return False

    def _throttle_site(self):
        """全站请求节流：任意两次站点请求之间至少隔 request_gap_sec 秒。

        站点 WAF 的判定维度之一是「请求节奏」：机器式连续快请求会被标记。
        加 1 秒级间隔后请求模式接近人工浏览，能显著降低 403 概率。
        注意这是「放慢」不是「限量」——不限制总请求数、不限并发能力。
        """
        gap = float(self.cfg.get("request_gap_sec", 1.0) or 0)
        if gap <= 0:
            return
        with self._gap_lock:
            now = time.time()
            wait = gap - (now - getattr(self, "_last_site_req", 0))
            self._last_site_req = max(now, getattr(self, "_last_site_req", 0) + gap)
        if wait > 0:
            time.sleep(min(wait, gap))

    def _api(self, path: str, params: dict | None = None, data: dict | None = None,
             _retry: bool = True, _timeout: float = 25, _tries: int = 4,
             _chal: int = 0):
        """站点 API 统一入口。

        核心策略（用户要求 2026-11-14）：
        - 镜像域名轮换：WAF 按域名独立记账，某域名被挑战/限流就换下一个，
          实测 butai0.com 被封时 butai0.club/1bt0/2bt0/vip 全部畅通
        - 只有「真掉线」（token 探活失败）才重新登录；
          403/挑战一律视为该域名的风控，切域名处理，绝不重登
        """
        # WAF 全局冷却期内快速失败（所有域名都被打过才会进入此状态）
        if time.time() < getattr(self, "_waf_cooldown_until", 0):
            raise RuntimeError(f"WAF 冷却中，剩余 {int(self._waf_cooldown_until - time.time())} 秒")
        if _tries <= 0:
            # 所有域名都试过了仍失败：短冷却，防止无限打转
            self._waf_cooldown_until = time.time() + 180
            raise RuntimeError(f"{path} 全部镜像域名均失败，冷却 3 分钟")
        self._throttle_site()
        p = {"app_id": self.cfg.get("site_app_id") or APP_ID,
             "identity": self.cfg.get("site_identity") or IDENTITY}
        p.update(params or {})
        if self._token:
            p["access_token"] = self._token
        url = f"{self._cur_base()}{API}{path}?{urllib.parse.urlencode(p)}"
        if data is not None:
            req = urllib.request.Request(
                url, data=json.dumps(data).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
        else:
            req = urllib.request.Request(url)
        try:
            if self._op is None:
                try:
                    self._ensure()
                except RuntimeError as e:
                    raise urllib.error.HTTPError(url, 503, str(e), None, None)
            with self._op.open(req, timeout=_timeout) as r:
                body = r.read().decode("utf-8", "ignore")
            code = 200
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", "ignore")
            except Exception:
                pass
            code = e.code
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            # 网络层错误：该域名可能挂了 → 标记并换下一个
            self._mark_host_bad(300)
            self._rotate_host(f"网络错误 {type(e).__name__}")
            return self._api(path, params, data, _retry, _timeout, _tries - 1)

        # ── 正常 JSON：记账并做负载均摊轮换 ──
        if code == 200 and body.strip().startswith("{"):
            try:
                d = json.loads(body)
            except json.JSONDecodeError:
                d = None
            if isinstance(d, dict):
                self._spread_load()
                return d

        # ── WAF 挑战页（HTTP 200）：解 cookie → 等 2 秒 → 重试 ──
        if "ge_js_validator" in body:
            if _chal >= 1:
                # 已经解过一次 cookie 仍被挑战 = 该域名的风控不放行（IP+域名
                # 维度被拉黑）。再解下去就是无限循环，换下一个镜像才是出路。
                self._mark_host_bad(600)
                self._rotate_host("挑战循环（解cookie后仍被挑战）")
                return self._api(path, params, data, _retry, _timeout,
                                 _tries - 1, _chal=0)
            if self._solve_js_waf(body):
                time.sleep(float(self.cfg.get("waf_solve_delay_sec", 2) or 2))
                return self._api(path, params, data, _retry, _timeout,
                                 _tries - 1, _chal + 1)
            self._mark_host_bad(600)
            self._rotate_host("挑战页解 cookie 失败")
            return self._api(path, params, data, _retry, _timeout,
                             _tries - 1, _chal=0)

        # ── HTTP 401/403：先探活 token，未掉线就切域名（不重登！）──
        if code in (401, 403) and _retry and not self._logging_in:
            if self._token and self._probe_token_alive():
                # token 有效 = 不是掉线，是该域名的风控 → 换域名重试
                logger.info(f"[resource] {code}@{self._cur_base()} 但 token 有效，切换镜像: {path}")
                self._mark_host_bad(600)
                self._rotate_host(f"{code} 限流")
                return self._api(path, params, data, _retry, _timeout, _tries - 1)
            # 真掉线才走重登（每 60 秒最多一次，防风暴）
            _now = time.time()
            if _now - getattr(self, "_api_relogin_at", 0) < 60:
                raise urllib.error.HTTPError(url, 503, "刚重登过仍失败", None, None)
            self._api_relogin_at = _now
            logger.info(f"[resource] {code} 且 token 已失效（真掉线），重新登录")
            try:
                self._ensure(force=True)
            except Exception as e2:
                raise urllib.error.HTTPError(url, 503, str(e2), None, None)
            return self._api(path, params, data, _retry, _timeout, _tries - 1)
        raise urllib.error.HTTPError(url, code, body[:80] or "request failed", None, None)

    def _mark_host_bad(self, secs: int):
        """标记当前域名一段时间内不可用（WAF 挑战循环/持续 403 时）"""
        try:
            bad = getattr(self, "_host_bad_until", None)
            if bad is None:
                bad = self._host_bad_until = {}
            bad[self._cur_base()] = time.time() + secs
            logger.info(f"[resource] 域名 {self._cur_base()} 标记不可用 {secs}s")
        except Exception:
            pass

    def _spread_load(self):
        """负载均摊：每成功 N 个请求换一个域名，把流量摊到所有镜像上，
        避免单域名累计请求触发它自己的 WAF 限频。"""
        try:
            self._ok_req = getattr(self, "_ok_req", 0) + 1
            every = int(self.cfg.get("mirror_rotate_every", 25) or 25)
            if self._ok_req >= every:
                self._ok_req = 0
                self._rotate_host("负载均摊")
        except Exception:
            pass

    def _login(self) -> bool:
        """取图形验证码 → 视觉模型识别 → 登录拿 token"""
        self._logging_in = True
        try:
            return self._do_login()
        finally:
            self._logging_in = False

    def _do_login(self) -> bool:
        if time.time() < getattr(self, "_waf_cooldown_until", 0):
            left = int(self._waf_cooldown_until - time.time())
            logger.info(f"[resource] WAF 冷却中（剩 {left} 秒），跳过登录")
            return False
        for attempt in range(6):
            try:
                cap = self._api("getCaptcha")
                d = cap.get("data") or {}
                img, key = d.get("img", ""), d.get("key", "")
                if not img:
                    continue
                b64 = img.split(",", 1)[1] if img.startswith("data:") else img
                code = self._calc(self._read_captcha(base64.b64decode(b64)))
                r = self._api("login", data={
                    "username": self.cfg["site_user"],
                    "password": self.cfg["site_password"],
                    "code": code, "key": key})
                tok = (r.get("data") or {}).get("access_token")
                if tok:
                    self._token = tok
                    self._token_at = time.time()
                    self._save_token()
                    logger.info(f"[resource] 登录成功（第 {attempt+1} 次）")
                    return True
                self._last_login_err = str(r.get("message") or "token 为空")[:120]
                logger.info(f"[resource] 登录重试 {attempt+1}: {r.get('message')}")
            except Exception as e:
                self._last_login_err = f"{type(e).__name__}: {e}"[:120]
                logger.warning(f"[resource] 登录异常: {e}")
        return False

    def _count_login_fail(self, reason: str = "") -> None:
        """累加登录失败次数，达到阈值就熔断。

        原先熔断只在 _ensure_locked 的登录失败分支判定，而 _api 的
        「重建会话后仍 401」分支只累加计数、不判阈值，导致那条路径
        永远不触发熔断。抽成方法后两条路径共用同一判定。
        """
        # 失败计数衰减：距上次失败超过 10 分钟，说明之前是偶发限流，
        # 不该继续累加（原来计数永不清零，几次偶发失败就攒够阈值直接熔断）。
        _now = time.time()
        if _now - getattr(self, "_last_fail_at", 0) > 600:
            self._login_fails = 0
        self._last_fail_at = _now
        self._login_fails = getattr(self, "_login_fails", 0) + 1
        try:
            threshold = int(self.cfg.get("circuit_fails", 3))
        except Exception:
            threshold = 3
        # 只记录失败次数，不熔断（能力限制已取消）
        return
        if self._login_fails < threshold:
            return
        # 熔断时长从 1 小时缩到 5 分钟：1 小时对用户等于「机器人挂了」，
        # 而站点限流通常是短期抖动，5 分钟足够冷却。
        try:
            secs = int(self.cfg.get("circuit_sec", 300))
        except Exception:
            secs = 300
        secs = max(30, min(secs, 1800))          # 硬性夹在 30 秒~30 分钟
        self._circuit_until = time.time() + secs
        logger.error(f"[resource] 连续 {self._login_fails} 次登录失败，熔断 {secs} 秒"
                     f"{('：' + reason) if reason else ''}")
        self._alert(f"⚠️站点连续 {self._login_fails} 次失败，暂停 {secs} 秒后自动重试")

    def _ensure(self, force: bool = False):
        """确保会话可用（线程安全）。

        _fetch_details 用 6 个线程并发调 _detail，登录失效时若不串行化，
        6 个线程会同时执行 _new_session()+_solve_waf()+_login()，互相覆盖
        self._op / _token / self._cj，导致半数请求串错会话。

        实现为「实例级 Lock + double-check」：
        - 快路径（无锁）：已就绪直接返回，不产生锁开销
        - 抢锁后再检查一次：等锁期间可能已被其他线程修好，避免重复重建
        """
        # 用户要求：取消能力限制 → 不再熔断（失败就让上层重试）
        # double-check ①：无锁快路径
        if not force and self._op is not None and self._token:
            return
        with self._ensure_lock:
            # double-check ②：等锁期间可能已被别的线程修好
            if not force and self._op is not None and self._token:
                return
            self._ensure_locked(force)

    def _ensure_locked(self, force: bool = False):
        """真正的重建/登录逻辑（调用方必须已持有 _ensure_lock）"""
        if force or self._op is None:
            self._new_session()
            self._solve_waf(self._cur_base() + "/")
            if force:
                self._token = ""
        if not self._token and not self._logging_in:
            ok = self._login()
            if ok:
                self._login_fails = 0
            else:
                self._notice("login_fail",
                             f"⚠️站点登录失败（连续 {self._login_fails + 1} 次）\n"
                             f"可能是 WAF 升级或账号异常\n最近错误：{self._last_login_err[:100]}")
                self._count_login_fail("登录失败")

    # ---------- 搜索 ----------
    def _probe_token_alive(self) -> bool:
        """用最便宜的 getInfo 探活当前 token（绝不重建会话、不碰 login）。

        用途：业务接口偶发 403 时，先确认到底是不是登录态问题。
        站点对 login 接口有独立 WAF（防暴力登录），盲重建会话会把它惹毛。
        """
        try:
            url = f"{self._cur_base()}{API}getInfo?{urllib.parse.urlencode({'app_id': APP_ID, 'identity': IDENTITY, 'access_token': self._token})}"
            req = urllib.request.Request(url)
            with self._op.open(req, timeout=10) as r:
                body = r.read().decode("utf-8", "ignore")
            d = json.loads(body)
            if d.get("code") in (200, 0):
                self._token_checked_at = time.time()
                return True
            return False
        except Exception:
            return False

    def _token_ok(self) -> bool:
        """用 getInfo 验证 token 是否真的有效（无效时接口会静默返回空）"""
        if not self._token:
            return False
        if time.time() - self._token_checked_at < self._token_check_ttl:
            return True
        try:
            d = self._api("getInfo")
            u = (d.get("data") or {}).get("user") or {}
            ok = bool(u.get("id") or u.get("username"))
            if ok:
                self._token_checked_at = time.time()
            return ok
        except Exception:
            return False

    DESC_RE = re.compile(
        r"(港剧|台剧|美剧|日剧|韩剧|泰剧|英剧|国产剧|国产|内地剧|日漫|国漫|动漫|动画|"
        r"电影|电视剧|剧集|综艺|纪录片|三部曲|系列|合集|高清|蓝光|4K|1080P|2160P|"
        r"中字|国语|粤语|双语|中文字幕|未删减|完整版|在线)"
    )

    WEAK_TRIGGERS = ("要", "找", "查", "寻")

    @classmethod
    def _has_trigger(cls, text: str) -> bool:
        t = (text or "").strip()
        # 强触发词：任意位置
        if any(w in t for w in TRIGGERS if w not in cls.WEAK_TRIGGERS):
            return True
        # 弱触发词：只认句首（"要 遮天"可以，"我要去看电影"不行）
        if any(t.startswith(w) for w in cls.WEAK_TRIGGERS):
            return True
        # 口语问法："有<片名>吗/么/嘛？"（允许前面带称呼：「大神们有敦煌英雄吗」）
        if re.search(r"有[^，。！？\s]{1,40}[吗么嘛？?]\s*$", t):
            return True
        # "哪位大佬有…" / "谁有大佬…" 这类带插入词的问法
        if re.search(r"(谁|哪位|哪个)[^，。！？\s]{0,4}有", t):
            return True
        return False

    # 明确不是片名的纯闲聊（@ 了机器人也不当求片，避免回「没有找到」）
    CHITCHAT_RE = re.compile(
        r"^(你好|您好|在吗|在不在|谢谢|多谢|感谢|辛苦|测试|试一下|试试|哈哈|嘿嘿|"
        r"嗯+|哦+|好的?|收到|明白|了解|再见|拜拜|晚安|早安|早上好|晚上好|"
        r"1|11|111|666+|牛|牛啊|厉害|不错|可以|行|ok|OK|嗨|hi|hello)[啊呀呢吧的了！!。.~～\s]*$",
        re.I)

    NOT_TITLE_RE = re.compile(
        r"(清理|文件|本地|磁盘|空间|内存|电脑|手机|账号|会员|价格|多少钱|卖|买|停|"
        r"路数|意思|为什么|怎么|是不是|能不能|可以|一下|有事|没事|怎么办|"
        r"上传|下载|速度|带宽|网速|限速|千兆|兆宽|流量|容量|硬盘|备份|空间|会员|"
        r"投影|投影仪|电视|显示器|大屏|屏幕|节目|推荐|哪款|牌子|音响|音箱|"
        r"路由器|套餐|配置|续费|充值|购买|多少|性价比|价廉物美|"
        r"什么|原盘|重编码|压制|音轨|哪个|还是|哪种|要不要|哪个版本|"
        r"帮我|帮忙|麻烦)"
    )

    @classmethod
    def _plausible(cls, title: str) -> bool:
        """判断提取出来的是不是一个像样的片名，避免把句子当片名去搜"""
        t = (title or "").strip()
        ascii_ratio = len(re.findall(r"[A-Za-z0-9]", t)) / max(1, len(t))
        max_len = 40 if ascii_ratio > 0.6 else 20
        max_tokens = 8 if ascii_ratio > 0.6 else 3
        if not (2 <= len(t) <= max_len):
            return False
        if len(t.split()) > max_tokens:
            return False
        if cls.NOT_TITLE_RE.search(t):
            return False
        if re.fullmatch(r"[0-9A-Za-z .\-]+", t) and len(re.sub(r"[^0-9A-Za-z]", "", t)) < 3:
            return False
        return True

    @classmethod
    def _extract_title(cls, text: str) -> str:
        """任意位置出现触发词都算，抽出核心片名"""
        t = text or ""
        src = t.strip()
        m_book = re.search(r"《([^》]{2,20})》", src) or re.search(r"<([^>]{2,20})>", src)
        if m_book:
            return m_book.group(1).strip()
        # 只处理「有XX吗」这种以「有」开头的问法。绝不能写 ^.*?有 ——
        # 那会把「有」之前的片名整段删掉（「聚宝仙盆第十五季的合集有了吗」→空）。
        if re.match(r"^有.{1,40}[吗么嘛？?]\s*$", src):
            t = re.sub(r"[吗么嘛？?]\s*$", "", re.sub(r"^有\s*", "", src))
        # 常规清洗：全局剥离触发词。
        # 但片名首字恰好是触发词单字时会被毁（寻龙诀/要久久爱/查理九世），
        # 这些是真实片名，用保护名单兜住：整串（去掉触发词后）命中名单就不删。
        PROTECTED_PREFIX_TITLES = ("寻龙诀", "要久久爱", "查理九世", "有话好好说",
                                   "求人", "找我")
        stripped_probe = t.strip()
        protected = any(
            stripped_probe.startswith(p) or
            re.match(r"^\s*[^，。！？\s]{1,3}\s+" + re.escape(p), stripped_probe)
            for p in PROTECTED_PREFIX_TITLES
        )
        if not protected:
            for w in sorted(TRIGGERS, key=len, reverse=True):
                t = t.replace(w, " ")
        else:
            # 保护命中时只删句首/空白后独立的触发词，不动片名内部
            for w in sorted(TRIGGERS, key=len, reverse=True):
                t = re.sub(r"(?:^|(?<=\s))" + re.escape(w) + r"(?=\s|$)", " ", t)
        t = re.sub(r"第?\s*\d+\s*[-~—－–]\s*\d+\s*季", " ", t)
        # 集数范围必须在「清洗标点」之前处理，否则 - 先被换成空格就认不出来了：
        #   「无灵根40-44有没有兄弟分享一下」→「无灵根」（否则会搜「无灵根40 44」）
        t = re.sub(r"第?\s*\d{1,4}\s*[-~—－–]\s*\d{1,4}\s*[集话話期]?", " ", t)
        t = cls.DESC_RE.sub(" ", t)
        t = FILLER_RE.sub(" ", t)
        t = re.sub(r"[^\u4e00-\u9fa5A-Za-z0-9 ]", " ", t)
        t = re.sub(r"\s+", " ", t).strip()
        # 只删掉"独立成词"的有/有吗/有没有，避免破坏《有话好好说》这类片名
        drop = {"有", "有吗", "有没有", "的", "了", "吧", "吗", "呢", "啊"}
        words = [w for w in t.split(" ") if w and w not in drop]
        t = " ".join(words).strip()
        # 片名首尾粘连的虚词
        t = re.sub(r"^[的了呢吧啊]+", "", t)
        t = re.sub(r"[的了呢吧啊]+$", "", t)
        # 称呼清理后残留的句首「有」：「大神们有敦煌英雄」→「敦煌英雄」
        # （「有话好好说」这类片名首字就是「有」，跳过）
        if not t.strip().startswith("有话"):
            t = re.sub(r"^\s*有(?=[\u4e00-\u9fa5A-Za-z0-9]{2,})", "", t)
        # 拆开后独立残留的单字虚词：「聚宝仙盆 的 有」→「聚宝仙盆」
        t = re.sub(r"(?<!\S)(的|有|了|吗|呢|吧|啊|呀)(?!\S)", " ", t)
        t = re.sub(r"\s+", " ", t).strip()
        t = re.sub(r"[的了呢吧啊]+$", "", t)   # 清理后可能又露出尾部虚词
        return t.strip()

    @classmethod
    def _strip_desc(cls, kw: str) -> str:
        """去掉"港剧、三部曲"这类描述词，只留核心片名"""
        t = cls.DESC_RE.sub(" ", kw or "")
        return re.sub(r"\s+", " ", t).strip()

    @staticmethod
    def _strip_cond(kw: str) -> str:
        """去掉搜索词里的季/集描述，留给筛选逻辑用"""
        t = re.sub(r"[Ss]\d{1,2}\s*[Ee]\d{1,4}", " ", kw)
        t = re.sub(r"第\s*[0-9一二三四五六七八九十]{1,3}\s*季", " ", t)
        t = re.sub(r"第\s*[0-9一二三四五六七八九十]{1,4}\s*[集话話期]", " ", t)
        t = re.sub(r"(?<![A-Za-z0-9])[Ss]\d{1,2}(?!\d)|(?<![A-Za-z0-9])[Ee][Pp]?\s*\d{1,4}(?!\d)", " ", t)
        # 集数范围：第40-44集 / 40-44集 / 裸的「无灵根40-44」
        t = re.sub(r"第\s*\d{1,4}\s*[-~—－–]\s*\d{1,4}\s*[集话話期]", " ", t)
        t = re.sub(r"(?<![\dA-Za-z])\d{1,4}\s*[-~—－–]\s*\d{1,4}\s*[集话話]", " ", t)
        # 裸范围（前接中文、后接边界）：「无灵根40-44」→「无灵根」
        t = re.sub(r"(?<=[\u4e00-\u9fa5])\s*\d{1,4}\s*[-~—－–]\s*\d{1,4}(?![\dA-Za-z])", " ", t)
        t = re.sub(r"(?<![\dA-Za-z])(\d{1,4})\s*[集话話]", " ", t)
        t = re.sub(r"(全部|全集|全季|所有)", " ", t)
        # 这些 filler 全局删（历史写法「求笑傲江湖」「求凡人修仙传」依赖），
        # 但片名本身含这些字时（寻龙诀/要久久爱/查理九世）不能删：
        # 上一层的保护名单已保证这类片名不会被 _extract_title 削掉首字，
        # 这里同样只在「独立成词」时删，避免把片名中间的字吃掉。
        t = re.sub(
            r"(帮我找|麻烦找|给我找|安排一下|求一下|寻一下|查一下|找一下|"
            r"只要|仅要|只需要|需要|我要|有没有|想要|来个|给我|帮我|帮忙|麻烦|"
            r"安排|一下|谢谢|资源|链接)", " ", t)
        # 「大神们有敦煌英雄吗」经称呼清理后会剩「有敦煌英雄」，去掉句首的「有」。
        # 「有话好好说」这类片名首字就是「有」，不能删。
        if not t.strip().startswith("有话"):
            t = re.sub(r"^\s*有(?=[\u4e00-\u9fa5A-Za-z0-9]{2,})", " ", t)
        # 清掉拆开后独立残留的单字虚词：「聚宝仙盆 的 有」→「聚宝仙盆」
        t = re.sub(r"(?<!\S)(的|有|了|吗|呢|吧|啊|呀)(?!\S)", " ", t)
        return re.sub(r"\s+", " ", t).strip()

    @staticmethod
    def _parse_year(q: str):
        """从求片语句里抽上映年份。

        要求年份前后有分隔（空格/标点/年/版），这样「八仙饭店1993」这种
        片名自带年份的不会被误当成筛选条件。
        """
        t = q or ""
        m = re.search(
            r"(?:^|[\s，。！？、,.!?])((?:19|20)\d{2})(?=$|[\s，。！？、,.!?年版本])",
            t)
        if m:
            try:
                y = int(m.group(1))
                if 1900 <= y <= 2100:
                    return y
            except Exception:
                logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                pass
        return None

    @staticmethod
    def _short_label(title: str, limit: int = 12) -> str:
        """取有区分度的短标题。

        优先用冒号/破折号后的副标题：「名侦探柯南：零的执行人」→「零的执行人」。
        不这样做的话，同系列几十部作品的子集 name 会全部截断成
        「名侦探柯南：…」完全一样，QQ 合并转发展开时会提示「消息加载失败」。
        """
        t = (title or "").strip()
        for sep in ("：", ":", " - ", "—", "－"):
            if sep in t:
                tail = t.split(sep, 1)[1].strip()
                if tail:
                    t = tail
                    break
        return (t[:limit] or (title or "")[:limit]).strip()

    @staticmethod
    def _clean_kw(kw: str) -> str:
        k = kw
        k = re.sub(r"(115|百度|夸克|阿里|光鸭|uc)?\s*网盘", "", k, flags=re.I)
        k = re.sub(r"(资源|求求|求|有没有|有人有|帮我找|帮找|找一下|谢谢|大佬)", "", k)
        # 句首/孤立残存的"有"（"有荒野独居，分享下" → "荒野独居"）
        k = re.sub(r"^\s*有(?=[\u4e00-\u9fa5A-Za-z0-9])", "", k).strip()
        k = re.sub(r"\s+", " ", k).strip(" 　.。!！?？,，、:：")
        return k or kw.strip()

    LINK_RE = re.compile(
        r"(magnet:\?xt=urn:btih:[A-Za-z0-9]+|https?://115cdn\.com/s/[A-Za-z0-9]+"
        r"[^\s#]*|https?://115\.com/s/[A-Za-z0-9]+[^\s#]*|ed2k://[^\s]+)", re.I)

    # 没有具体剧名的"打包/汇总"链接：不收录
    NO_TITLE_RE = re.compile(
        r"大包|精品大包|转载群友|福利：|全球顶级封装|整理好的|已刮削|刮削整理|"
        r"\d+\s*(?:TB|PB|GB|T|G)\b|\d+\s*部\s*\d+|"
        r"测试碟|演示碟|Benchmark|音源集|无损音乐|老歌|课程|"
        r"演唱会原盘|电影，|综艺国内外|TVB老电视剧|合集【", re.I)

    def _ai_share_title(self, text: str) -> str:
        """规则判断不了时交给 AI：从群友资源消息里提取中文剧名；无则空"""
        if not self.cfg.get("share_ai_enabled", True):
            return ""
        url, key, model = self._llm_conf()
        if not url or not key:
            return ""
        prompt = ("从下面这条群友分享的资源消息里，提取影视剧的中文片名。\n"
                  "要求：\n"
                  "1. 只输出一个中文片名本身，不要解释、不要年份、不要清晰度、不要集数\n"
                  "2. 英文/拼音片名请给出对应的通用中文译名（如 Gangs of New York → 纽约黑帮）\n"
                  "3. 如果是纯音乐专辑、打包合集、无具体剧名、或只是闲聊，只输出 NONE\n\n"
                  f"消息：{text[:400]}")
        body = {"model": model, "messages": [{"role": "user", "content": prompt}],
                "temperature": 0, "max_tokens": 160}
        try:
            req = urllib.request.Request(
                url, data=json.dumps(body).encode(),
                headers={"Authorization": f"Bearer {key}",
                         "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(
                    req, timeout=float(self.cfg.get("llm_extract_timeout") or 8)) as rr:
                d = json.load(rr)
            out = (d["choices"][0]["message"]["content"] or "").strip()
            out = re.sub(r"^[\"'《「]|[\"'》」]$", "", out).strip()
            out = out.split("\n")[0].strip()
            if not out or out.upper().startswith("NONE") or len(out) > 30:
                return ""
            if not re.search(r"[\u4e00-\u9fa5]", out):
                return ""
            return out
        except Exception as e:
            logger.warning(f"[resource] AI 收录判定失败: {type(e).__name__}")
            return ""

    def _share_title(self, text: str) -> str:
        """从群友资源消息里提取中文剧名：独立片名行 → 本地库 → 方括号 → 中文片段"""
        rest = self.LINK_RE.sub(" ", text)
        rest = re.sub(r"\[图片\]|\[表情\]|\[语音\]|\[视频\]", " ", rest)
        rest = re.sub(r"访问码[:：]?\s*\S+", " ", rest)
        rest = re.sub(r"复制这段内容[^\n]*", " ", rest)
        # 去掉技术后缀，避免把文件名整串当片名
        rest = re.sub(r"(UHD|remux|REMUX|BluRay|Blu-ray|WEB-DL|WEB|HDR|杜比|国英|"
                      r"简英|双语|特效|字幕|原盘|高码|珍藏|画质|源码|全系列|全\d+季|"
                      r"\d+[GT]B|\d+TB|\.iso|\.mkv|\.mp4|等\d+个文件)", " ", rest, flags=re.I)
        titles = getattr(self, "_titles", None)
        if not titles:
            self._load_titles()
            titles = getattr(self, "_titles", set())
        index = getattr(self, "_titles_index", None) or self._build_index(titles)
        cands = set()
        for ch in set(rest):
            for t in index.get(ch, []):
                cands.add(t)
        matched = sorted([t for t in cands if len(t) >= 2 and t in rest],
                         key=len, reverse=True)
        if matched:
            return matched[0]
        # 本地库没命中：取方括号/书名号里的中文短标题
        m = re.search(r"[《\[【]([\u4e00-\u9fa5][^》\]】]{1,20})[》\]】]", rest)
        if m:
            return re.sub(r"\s*\d{4}.*$", "", m.group(1)).strip()
        # 或"中文名.英文"混排里的中文部分
        m2 = re.search(r"([\u4e00-\u9fa5][\u4e00-\u9fa5：:·]{1,18})\s*[.．]", rest)
        if m2:
            return m2.group(1).strip()
        # 规则判断不了 → 交给 AI（含英文/拼音转中文）
        return self._ai_share_title(text)

    def _ai_share_pairs(self, text: str, image_urls=None) -> list:
        """整条消息交给 AI，一次返回所有「中文片名 + 对应链接序号」；失败返回 []"""
        if not self.cfg.get("share_ai_enabled", True):
            return []
        url, key, model = self._llm_conf()
        if not url or not key:
            return []
        links = self.LINK_RE.findall(text)
        numbered = "\n".join(f"[{i+1}] {u}" for i, u in enumerate(links))
        img_hint = "（消息含图片，可能是海报）" if image_urls else ""
        prompt = ("下面是群友发的一条资源分享消息，可能包含多个网盘/磁力链接。\n"
                  "请为每个链接提取它的【名称】，名称一律沿用分享者原文写法，不要改写、"
                  "不要翻译、不要意译、不要精简。\n"
                  "规则：\n"
                  "1. 每行一条，格式 `名称|链接序号`\n"
                  "2. 影视剧、电影、剧集、动漫、音乐专辑、交响乐、演唱会、课程、演示碟、"
                  "合集大包、打包包都算，只要有名字就收\n"
                  "3. 名称 = 分享者给的那段名字本身；只去掉纯技术尾巴"
                  "（访问码、复制这段内容、容量数字如 900T/120TB、文件大小、清晰度串）\n"
                  "4. 保留中英混排原文（如 `Valery Gergiev - Shostakovich` 原样保留），"
                  "不要翻译成中文；保留括号里的年份/季数等原文信息\n"
                  "5. 纯描述/打包句（如「BD蓝光高清…目前最全大合集」「高达全系列…原盘和remux」）、"
                  "乱码填充（如「一一一一一一」）也输出 `NONE|序号`\n"
                  "6. 仅当该行只有泛称+容量、完全没有任何名字（如「电影 900T」「综艺 6T」）"
                  "时输出 `NONE|序号`\n"
                  "7. 不要解释、不要编号、不要引号；最多 20 行\n\n"
                  f"链接清单：\n{numbered}\n\n消息全文{img_hint}：\n{text[:1200]}")
        body = {"model": model, "messages": [{"role": "user", "content": prompt}],
                "temperature": 0, "max_tokens": 400}
        try:
            req = urllib.request.Request(
                url, data=json.dumps(body).encode(),
                headers={"Authorization": f"Bearer {key}",
                         "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(
                    req, timeout=float(self.cfg.get("llm_extract_timeout") or 12)) as rr:
                d = json.load(rr)
            out = (d["choices"][0]["message"]["content"] or "").strip()
        except Exception as e:
            logger.warning(f"[resource] AI 结构化收录失败: {type(e).__name__}")
            return []
        pairs = []
        for ln in out.split("\n"):
            ln = ln.strip()
            if "|" not in ln:
                continue
            name, _, num = ln.partition("|")
            name = re.sub(r"\s+", " ", name.strip().strip("\"'《「》」 ")).strip()
            num = re.sub(r"[^0-9]", "", num)
            if not num or not name or name.upper().startswith("NONE"):
                continue
            idx = int(num) - 1
            if not (0 <= idx < len(links)):
                continue
            if len(name) > 60:
                continue
            if name in ("电影", "电视剧", "综艺", "演唱会", "动漫", "音乐", "剧集",
                        "原盘", "合集", "大包", "电影合集", "欧美剧", "日韩剧",
                        "资源", "链接", "网盘", "打包", "福利", "列表", "NONE"):
                continue
            if re.search(r"大合集|熟肉压制|目前最全|各种短片|原盘和remux|一一一一|"
                         r"^\s*(BD蓝光|HD高清)", name):
                continue
            pairs.append((name, links[idx]))
        return pairs

    def _vision_title(self, image_urls: list) -> str:
        """图片辅助：用视觉模型从海报/封面/截图里读中文片名"""
        if not self.cfg.get("share_vision_enabled", True) or not image_urls:
            return ""
        url, key, model = self._llm_conf()
        if not url or not key:
            return ""
        vmodel = self.cfg.get("vision_model") or model
        for u in image_urls[:2]:
            try:
                req = urllib.request.Request(u, headers={"User-Agent": UA})
                with urllib.request.urlopen(req, timeout=12) as r:
                    raw = r.read()
                b64 = base64.b64encode(raw).decode()
                body = {"model": vmodel, "messages": [{"role": "user", "content": [
                    {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{b64}"}},
                    {"type": "text", "text": "图片里如果有影视剧海报或资源截图，只输出中文片名；没有则输出 NONE"}]}],
                    "temperature": 0, "max_tokens": 160}
                req2 = urllib.request.Request(
                    url, data=json.dumps(body).encode(),
                    headers={"Authorization": f"Bearer {key}",
                             "Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req2, timeout=15) as r:
                    d = json.load(r)
                out = (d["choices"][0]["message"]["content"] or "").strip().split("\n")[0]
                out = re.sub(r"^[\"'《「]|[\"'》」]$", "", out).strip()
                if out and not out.upper().startswith("NONE") and 1 < len(out) <= 30 \
                        and re.search(r"[\u4e00-\u9fa5]", out):
                    return out
            except Exception:
                logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                continue
        return ""

    def _split_share_blocks(self, text: str) -> list:
        """一条消息含多个链接时，按链接切段，每段单独判片名"""
        matches = list(self.LINK_RE.finditer(text))
        if not matches:
            return []
        blocks = []
        for i, m in enumerate(matches):
            a = m.end()
            b = matches[i + 1].start() if i + 1 < len(matches) else len(text)
            # 片名可能在链接之前（"[西游记...].iso\n链接"）
            prev = matches[i - 1].end() if i else 0
            seg = text[prev:b]
            blocks.append((m.group(0), seg))
        return blocks

    @staticmethod
    def _share_key(name: str) -> str:
        """归一化主键：去掉技术尾巴/年份/清晰度/容量，同名资源归并到一起"""
        k = name.strip()
        k = re.sub(r"\[[^\]]*\]|\([^)]*\)|（[^）]*）", " ", k)   # [2001][4K] (三部曲)
        k = re.sub(r"\d{4}|第?\s*\d+\s*[-~—－–]\s*\d+\s*[集季话話]?|"
                   r"第\s*\d+\s*[集季话話]|\d+\s*[集季话話]|S\d{1,2}E?\d*", " ", k, flags=re.I)
        k = re.sub(r"\d+(?:\.\d+)?\s*(?:TB|GB|T|G|PB)", " ", k, flags=re.I)
        k = re.sub(r"(UHD|remux|REMUX|BluRay|Blu-ray|WEB-DL|HDR|杜比|国英|简英|双语|"
                   r"特效|字幕|原盘|高码|珍藏|画质|源码|修复|AI修复|修复版|版本|"
                   r"等\d+个文件|第一季|第二季|全季|全集|正片|花絮|预告|"
                   r"\.iso|\.mkv|\.mp4|FLAC|WAV|访问码|复制这段)", " ", k, flags=re.I)
        k = re.sub(r"[^\u4e00-\u9fa5A-Za-z0-9]+", " ", k)
        k = re.sub(r"\s+", "", k).strip()
        return k.lower() or re.sub(r"\s+", "", name).lower()

    LABEL_ONLY_RE = re.compile(
        r"^(正片|花絮|预告|特辑|番外|彩蛋|第一季|第二季|第[一二三四五六七八九十\d]+季|"
        r"其他清晰度|其他版本|备选|补链|备用|网盘已有分享|磁力链接|下一页|"
        r"第\s*\d+\s*页|访问码|提取码|复制这段内容).*", re.I)

    # ---------- 向伙伴机器人串行提问并收录 ----------
    PARTNER_QQ = "3517589558"

    def _partner_history(self, count: int = 10) -> list:
        """拉与伙伴机器人的私聊历史（对方通过私聊回资源）"""
        try:
            r = self._ob("get_friend_msg_history",
                         {"user_id": int(self.PARTNER_QQ), "count": count})
            return (r.get("data") or {}).get("messages") or []
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            return []

    @staticmethod
    def _msg_text(mm: dict) -> str:
        return "".join(
            seg.get("data", {}).get("text", "")
            for seg in (mm.get("message") or []) if seg.get("type") == "text"
        ).strip()

    NO_RES_RE = re.compile(
        r"找不到|没有找到|没有115|没找到115|库里空空|没有资源|暂无|未收录|没收录|搜不到|"
        r"资源小助手|投喂|找不到啦|查无|无此|没这部|没有这部|工作量超标", re.I)

    # 纯寒暄/自动回复：忽略，继续等真回复；不算「无资源」
    CHATTER_RE = re.compile(
        r"自动回复|一对一回应|老乡|晚安|私聊未加好友|努力为群友", re.I)

    def _ask_partner_once(self, title: str, wait_sec: float = 25) -> str:
        """私聊问一部片，收集它本次的全部回复文本（可能分多条发）。
        只发「找 + 片名」；不闲聊、不回应话术。无带链接回复则返回空串。"""
        try:
            before = self._partner_history(20)
            before_ids = {str(x.get("message_id")) for x in before}
            ask = title.lstrip("#＃").strip()
            if not ask:
                return ""
            mid = self._send_text(("private", self.PARTNER_QQ), f"找 {ask}")
            if not mid:
                return ""
        except Exception as e:
            logger.warning(f"[partner] 提问失败 {title!r}: {type(e).__name__}")
            return ""
        deadline = time.time() + wait_sec
        last_new = time.time()
        seen_ids = set()
        chunks = []
        while time.time() < deadline:
            time.sleep(2)
            try:
                msgs = self._partner_history(20)
            except Exception:
                logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                continue
            fresh = [mm for mm in msgs
                     if str((mm.get("sender") or {}).get("user_id")) == self.PARTNER_QQ
                     and str(mm.get("message_id")) not in before_ids
                     and str(mm.get("message_id")) not in seen_ids]
            fresh.sort(key=lambda x: float(x.get("time") or 0))
            for mm in fresh:
                seen_ids.add(str(mm.get("message_id")))
                t = self._msg_text(mm)
                if t:
                    chunks.append(t)
                    last_new = time.time()
            # 收到消息后再静默 4 秒，等它把多条回复发完
            if chunks and time.time() - last_new >= 4:
                break
        # 剔除纯寒暄段，避免干扰后面的 AI 归属确认
        chunks = [c for c in chunks
                  if not (self.CHATTER_RE.search(c) and not self.LINK_RE.search(c))]
        text = "\n\n".join(chunks).strip()
        return text if self.LINK_RE.search(text) else ""

    def _ai_verify_links(self, title: str, reply: str, links: list) -> list:
        """AI 逐条确认：回复里哪些链接确实属于本次求的《title》。
        返回确认属于的链接列表；宁可漏收也不错位。"""
        if not links:
            return []
        url, key, model = self._llm_conf()
        if not url or not key:
            return []
        numbered = "\n".join(f"[{i+1}] {u}" for i, u in enumerate(links))
        prompt = ("我在向一个资源机器人求这部影视作品：《" + title + "》。\n"
                  "下面是它的回复原文，以及回复里出现的全部链接。\n"
                  "请逐条判断：每个链接是否【确实属于《" + title + "》】。\n"
                  "判定标准：\n"
                  "- 同一部片的不同清晰度/版本/集数/季/剧场版/原盘/REMUX，都算属于\n"
                  "- 回复里「其他清晰度」「群友提供」「顺便分享」等段落中，"
                  "明确是【另一部片】的链接，不算属于\n"
                  "- 片名明显不同、或只是打包合集/音乐/课程与《" + title + "》无关的，不算属于\n"
                  "- 拿不准的一律不算\n\n"
                  "只输出属于的链接序号，用英文逗号分隔（如 1,3）；一个都没有就输出 NONE。\n"
                  "不要解释、不要别的文字。\n\n"
                  f"回复原文：\n{reply[:1600]}\n\n链接清单：\n{numbered}")
        body = {"model": model, "messages": [{"role": "user", "content": prompt}],
                "temperature": 0, "max_tokens": 120}
        try:
            req = urllib.request.Request(
                url, data=json.dumps(body).encode(),
                headers={"Authorization": f"Bearer {key}",
                         "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(
                    req, timeout=float(self.cfg.get("llm_extract_timeout") or 12)) as r:
                d = json.load(r)
            raw = (d["choices"][0]["message"]["content"] or "").strip()
        except Exception as e:
            logger.warning(f"[partner] AI 归属确认失败: {type(e).__name__}")
            return []
        nums = re.findall(r"\d+", raw if not raw.upper().startswith("NONE") else "")
        out = []
        for n in nums:
            i = int(n) - 1
            if 0 <= i < len(links) and links[i] not in out:
                out.append(links[i])
        return out

    QUARK_RE = re.compile(r"quark\.cn|pan\.quark|夸克", re.I)

    @classmethod
    def _clean_links(cls, links: list) -> list:
        """过滤掉夸克等非目标网盘链接"""
        return [u for u in links if not cls.QUARK_RE.search(u or "")]

    def _save_verified_shares(self, title: str, links: list, raw: str) -> int:
        """把「已确认属于该片」的链接直接存到该片名下，不经二次提取，避免错位"""
        try:
            try:
                with open(self.SHARES_PATH, encoding="utf-8") as f:
                    db = json.load(f) or {}
            except Exception:
                db = {}
            rows = db.setdefault("shares", {})
            key = self._share_key(title)
            # 同名归并
            name = title
            for k, v in rows.items():
                if v.get("key") == key:
                    name = k
                    break
            rec = rows.setdefault(name, {"key": key, "aliases": [], "links": [],
                                         "groups": [], "count": 0, "last": 0,
                                         "last_text": "", "raw_messages": [],
                                         "images": [], "first": time.time(),
                                         "first_text": time.strftime(
                                             "%Y-%m-%d %H:%M", time.localtime())})
            rms = rec.setdefault("raw_messages", [])
            if raw and raw not in rms:
                rms.append(raw[:3000])
                rms[:] = rms[-10:]
            links = self._clean_links(links)
            seen = {x.get("u") for x in rec["links"]}
            added = 0
            for u in links:
                if u in seen:
                    continue
                rec["links"].append({"u": u, "t": time.time(),
                                     "t_text": time.strftime("%Y-%m-%d %H:%M",
                                                             time.localtime()),
                                     "gid": "private:" + self.PARTNER_QQ})
                seen.add(u); added += 1
            if not added:
                return 0
            rec["count"] = int(rec.get("count", 0)) + 1
            rec["last"] = time.time()
            rec["last_text"] = time.strftime("%Y-%m-%d %H:%M", time.localtime())
            db["ts"] = time.time(); db["count"] = len(rows)
            tmp = self.SHARES_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(db, f, ensure_ascii=False)
            os.replace(tmp, self.SHARES_PATH)
            return added
        except Exception as e:
            logger.warning(f"[partner] 确认收录写盘失败: {e}")
            return 0

    PARTNER_PROGRESS = "/AstrBot/data/resource_search/partner_progress.json"

    def _load_progress(self) -> dict:
        try:
            with open(self.PARTNER_PROGRESS, encoding="utf-8") as f:
                return json.load(f) or {}
        except Exception:
            return {"index": 0, "asked": 0, "collected": 0, "no_reply": 0}

    def _save_progress(self, p: dict):
        try:
            tmp = self.PARTNER_PROGRESS + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(p, f, ensure_ascii=False)
            os.replace(tmp, self.PARTNER_PROGRESS)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            pass

    def _batch_ask_partner(self, titles: list, wait_sec: float = 20,
                           gap: float = 3.0) -> dict:
        """全量串行提问（可断点续跑）：只发「找 + 片名」，等回复→收录→下一部"""
        prog = self._load_progress()
        start = int(prog.get("index", 0))
        stat = {"asked": int(prog.get("asked", 0)),
                "collected": int(prog.get("collected", 0)),
                "no_reply": int(prog.get("no_reply", 0)), "errors": 0,
                "start": start, "total": len(titles)}
        logger.info(f"[partner] 从第 {start}/{len(titles)} 部继续")
        relay_gid = str(self.cfg.get("share_relay_group") or "548386167")
        every = max(1, int(self.cfg.get("partner_report_every", 5)))
        pending = []          # 本批新收录的片名
        last_report_at = time.time()
        for i in range(start, len(titles)):
            title = titles[i]
            try:
                reply = self._ask_partner_once(title, wait_sec)
                stat["asked"] += 1
                if not reply:
                    stat["no_reply"] += 1
                else:
                    all_links = self._clean_links(
                        list(dict.fromkeys(self.LINK_RE.findall(reply))))
                    verified = self._ai_verify_links(title, reply, all_links)
                    n = self._save_verified_shares(title, verified, reply) if verified else 0
                    if n:
                        stat["collected"] += n
                        pending.append(title)
                        logger.info(f"[partner] 确认收录 {title!r} → {n}/{len(all_links)} 条链接（AI 已核对归属）")
                    else:
                        stat["no_reply"] += 1
                        logger.info(f"[partner] 无归属链接: {title!r}（{len(all_links)} 条均不属于或 AI 判空）")
            except Exception as e:
                stat["errors"] += 1
                logger.warning(f"[partner] 异常 {title!r}: {type(e).__name__}: {e}")
            prog = {"index": i + 1, "asked": stat["asked"],
                    "collected": stat["collected"], "no_reply": stat["no_reply"]}
            self._save_progress(prog)

            # 群内只有自己人：每部都报进度，方便随时查看
            since = (i + 1) - start
            if every <= 1 or since % every == 0 or len(pending) >= every \
                    or time.time() - last_report_at > 120:
                try:
                    txt = (f"📥 收录进展 {i+1}/{len(titles)}｜"
                           f"本轮已问 {since} 部｜累计收录 {stat['collected']} 部 / "
                           f"无资源 {stat['no_reply']} 部")
                    if pending:
                        txt += "\n新收录：" + "、".join(pending[:10])
                    self._send_text(("group", relay_gid), txt)
                    last_report_at = time.time()
                    pending = []
                except Exception:
                    logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                    pass
            time.sleep(gap)
        if pending:
            try:
                self._send_text(("group", relay_gid),
                                f"📥 收录收尾：累计 {stat['collected']} 部\n"
                                + "、".join(pending[:10]))
            except Exception as e:
                logger.warning(f"[resource] 发送收录进展失败（不影响收录本身）: {type(e).__name__}")
                pass
        logger.info(f"[partner] 全量提问完成: {stat}")
        return stat

    def _partner_full_run(self):
        """后台入口：按 titles.json 全量提问"""
        try:
            with open(self.TITLES_PATH, encoding="utf-8") as f:
                titles = json.load(f).get("titles") or []
            self._batch_ask_partner(titles, wait_sec=20, gap=3.0)
        except Exception as e:
            logger.warning(f"[partner] 全量任务异常: {type(e).__name__}: {e}")

    @staticmethod
    def _msg_image_urls(messages) -> list:
        """从 Image 组件里取图片 URL（字段可能是 file/url/path）"""
        out = []
        for mm in messages or []:
            typ = getattr(mm, "type", None)
            if typ is not None and str(typ) not in ("image", "Image", "ComponentType.Image"):
                # 兼容字典形态
                typ = (getattr(mm, "data", None) or {}).get("type")
            data = getattr(mm, "data", None) or {}
            for key in ("file", "url", "path"):
                u = getattr(mm, key, None) or data.get(key)
                if isinstance(u, str) and u.startswith("http"):
                    out.append(u)
                    break
        return out

    @staticmethod
    def _full_msg_text(messages) -> str:
        """重建原消息全文：文本段 + 图片段标记，供存档"""
        parts = []
        for mm in messages or []:
            typ = getattr(mm, "type", None) or (
                (getattr(mm, "data", None) or {}).get("type"))
            if typ == "text" or isinstance(mm, Plain):
                parts.append(getattr(mm, "text", "") or
                             (getattr(mm, "data", None) or {}).get("text", ""))
            elif typ in ("image", "img"):
                parts.append("[图片]")
        return "".join(parts).strip()

    def _save_share_images(self, urls: list) -> list:
        """把图片下载到本地（QQ 图片链接会过期），返回相对路径列表"""
        if not urls:
            return []
        try:
            os.makedirs(self.SHARE_IMG_DIR, exist_ok=True)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            return []
        out = []
        for i, u in enumerate(urls[:6]):
            try:
                req = urllib.request.Request(u, headers={"User-Agent": UA})
                with urllib.request.urlopen(req, timeout=12) as r:
                    raw = r.read()
                if not raw or len(raw) > 8 * 1024 * 1024:
                    continue
                ext = ".jpg" if "jpeg" in (r.headers.get("Content-Type") or "") else ".png"
                name = f"{int(time.time()*1000)}_{i}{ext}"
                with open(os.path.join(self.SHARE_IMG_DIR, name), "wb") as f:
                    f.write(raw)
                out.append(name)
            except Exception:
                out.append(u)   # 下载失败保留原 URL
        return out

    def _collect_group_share(self, text: str, gid: str, image_urls=None,
                             raw_text: str = "") -> list:
        """群友资源：AI 给出「片名→链接」；原消息全文/图片/收录时间一并存档"""
        if not self.cfg.get("share_collect_enabled", True):
            return []
        links_all = self.LINK_RE.findall(text)
        if not links_all:
            return []
        # ① AI 结构化（覆盖英文名、多链接、片名在链接前后等各种格式）
        pairs = self._ai_share_pairs(text, image_urls)
        # ② AI 失败 → 规则按链接分段降级
        if not pairs:
            for link, seg in self._split_share_blocks(text):
                t = self._share_title(seg)
                if not t and image_urls:
                    t = self._vision_title(image_urls)
                if t and 1 < len(t) <= 60:
                    pairs.append((t, link))
        if not pairs:
            return []
        # 段落标签（"正片："、"第一季："）不是片名 → 继承上一段的片名
        last_name = ""
        fixed = []
        for name, link in pairs:
            if self.LABEL_ONLY_RE.match(name.strip()):
                fixed.append((last_name, link)) if last_name else None
            else:
                last_name = name
                fixed.append((name, link))
        pairs = fixed
        if not pairs:
            return []
        try:
            try:
                with open(self.SHARES_PATH, encoding="utf-8") as f:
                    db = json.load(f) or {}
            except Exception:
                db = {}
            rows = db.setdefault("shares", {})
            # 建索引：归一化 key → 已有条目（同名不同写法归并）
            by_key = {}
            for k, v in rows.items():
                kk = v.get("key") or self._share_key(k)
                by_key.setdefault(kk, k)
            collected = []
            for title, link in pairs:
                key = self._share_key(title)
                k = by_key.get(key)
                if not k:
                    k = title
                    by_key[key] = k
                rec = rows.setdefault(k, {"key": key, "aliases": [], "links": [],
                                          "groups": [], "count": 0, "last": 0,
                                          "last_text": "", "raw_messages": [],
                                          "images": [], "first": time.time(),
                                          "first_text": time.strftime(
                                              "%Y-%m-%d %H:%M", time.localtime())})
                # 原消息全文 + 图片（本地落盘，避免链接过期）
                rms = rec.setdefault("raw_messages", [])
                body = (raw_text or text).strip()
                if body and body not in rms:
                    rms.append(body[:2000])
                    rms[:] = rms[-10:]
                if image_urls:
                    imgs = self._save_share_images(image_urls)
                    il = rec.setdefault("images", [])
                    for x in imgs:
                        if x not in il:
                            il.append(x)
                al = rec.setdefault("aliases", [])
                if title not in al and title != k:
                    al.append(title)
                seen = {x.get("u") for x in rec["links"]}
                if link in seen:
                    continue
                rec["links"].append({"u": link, "t": time.time(), "gid": gid,
                                     "t_text": time.strftime("%Y-%m-%d %H:%M",
                                                             time.localtime())})
                if gid not in rec["groups"]:
                    rec["groups"].append(gid)
                rec["count"] = int(rec.get("count", 0)) + 1
                rec["last"] = time.time()
                rec["last_text"] = time.strftime("%Y-%m-%d %H:%M", time.localtime())
                collected.append(k)
            if not collected:
                return []
            db["ts"] = time.time(); db["count"] = len(rows)
            tmp = self.SHARES_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(db, f, ensure_ascii=False)
            os.replace(tmp, self.SHARES_PATH)
            logger.info(f"[resource] 群内资源收录 {len(collected)} 部: {list(dict.fromkeys(collected))}")
            return list(dict.fromkeys(collected))
        except Exception as e:
            logger.warning(f"[resource] 群内资源收录失败: {e}")
            return []

    def _relay_share(self, text: str, src_gid: str, src_uid: str, names: list):
        """把带链接的原消息转发到汇总群，并附「已收录」说明；两条都不撤回"""
        dest = str(self.cfg.get("share_relay_group") or "548386167")
        try:
            # 原消息作为一个合并转发节点（保留链接原文）
            node = {"type": "node", "data": {
                "name": f"来自群{src_gid}"[:24], "uin": str(self._self_id()),
                "content": [{"type": "text", "data": {"text": text[:1500]}}]}}
            self._send_forward(("group", dest), {"messages": [node]})
        except Exception as e:
            logger.warning(f"[resource] 收录转发失败: {type(e).__name__}: {e}")
        try:
            tip = "已收录：" + "、".join(names[:5])
            self._send_text(("group", dest), tip)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            pass
        logger.info(f"[resource] 收录留档已转发到 {dest}: {names}")

    def _share_reply(self, target, title: str):
        """收录确认：发一条并排 100 秒撤回"""
        try:
            mid = self._send_text(target, f"已收录：{title}")
            if mid:
                self._queue_recall(self._target_gid(target), mid)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            pass

    def _log_miss(self, kw: str, gid: str = ""):
        """求片未命中清单：累积片名/次数/最近时间/群，方便以后补源"""
        if not self.cfg.get("miss_log_enabled", True):
            return
        key = (kw or "").strip()
        if not key or len(key) > 40:
            return
        try:
            try:
                with open(self.MISS_PATH, encoding="utf-8") as f:
                    db = json.load(f) or {}
            except Exception:
                db = {}
            rows = db.setdefault("titles", {})
            rec = rows.get(key) or {"count": 0, "groups": [], "last": 0}
            rec["count"] = int(rec.get("count", 0)) + 1
            gl = rec.get("groups") or []
            if gid and gid not in gl:
                gl.append(gid)
            rec["groups"] = gl[-10:]
            rec["last"] = time.time()
            rec["last_text"] = time.strftime("%Y-%m-%d %H:%M", time.localtime())
            rows[key] = rec
            db["ts"] = time.time()
            db["count"] = len(rows)
            tmp = self.MISS_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(db, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.MISS_PATH)
            logger.info(f"[resource] 未命中清单 +1: {key!r}（累计 {rec['count']} 次）")
        except Exception as e:
            logger.warning(f"[resource] 未命中清单写入失败: {e}")

    def _save_resources(self, kw: str, items: list, details: dict):
        """成功求片时把搜到的资源（片名/详情/磁力/115链接）累积到本地数据库"""
        if not self.cfg.get("resdb_enabled", True):
            return
        try:
            try:
                with open(self.RESDB_PATH, encoding="utf-8") as f:
                    db = json.load(f) or {}
            except Exception:
                db = {}
            titles = db.setdefault("titles", {})
            added_links = 0
            for it in (items or []):
                t = (it.get("title") or "").strip()
                if not t:
                    continue
                det = details.get(str(it.get("id"))) or {}
                rec = titles.setdefault(t, {
                    "years": it.get("years") or "",
                    "image": it.get("image") or "",
                    "class": det.get("class") or "",
                    "director": det.get("director") or "",
                    "production_area": det.get("production_area") or "",
                    "language": det.get("language") or "",
                    "release": det.get("release") or "",
                    "doub_score": det.get("doub_score") or "",
                    "abstract": (det.get("abstract") or "")[:800],
                    "links": [],
                })
                seen = {x.get("u") for x in rec["links"]}
                for sd in (det.get("all_seeds") or []):
                    u = sd.get("zlink") or ""
                    if u and u not in seen:
                        rec["links"].append({"u": u, "n": sd.get("zname") or "",
                                             "s": sd.get("zsize") or "",
                                             "t": sd.get("ezt") or "", "k": "磁力"})
                        seen.add(u); added_links += 1
                for pd in ((det.get("movies_online_seed") or {}).get("115") or []):
                    u = pd.get("link") or ""
                    if u and u not in seen:
                        rec["links"].append({"u": u, "n": pd.get("seed_name") or "",
                                             "s": pd.get("zsize") or "",
                                             "t": pd.get("created_at") or "", "k": "115"})
                        seen.add(u); added_links += 1
                # 每部上限，避免无限膨胀
                if len(rec["links"]) > 200:
                    rec["links"] = rec["links"][-200:]
            db["ts"] = time.time()
            db["count"] = len(titles)
            tmp = self.RESDB_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(db, f, ensure_ascii=False)
            os.replace(tmp, self.RESDB_PATH)
            if added_links:
                logger.info(f"[resource] 资源库累积 +{added_links} 条链接 | 共 {len(titles)} 部")
        except Exception as e:
            logger.warning(f"[resource] 资源库写入失败: {e}")

    def _learn_title(self, kw: str, items: list):
        """成功求片时把命中的标准片名补进本地库（原子写、只增不减）"""
        try:
            titles = getattr(self, "_titles", None)
            if titles is None:
                self._load_titles()
                titles = getattr(self, "_titles", set())
            added = set()
            for it in (items or [])[:10]:
                t = (it.get("title") or "").strip()
                if len(t) >= 2 and t not in titles:
                    added.add(t)
            if not added:
                return
            titles |= added
            self._titles = titles
            self._titles_sorted = sorted(titles, key=len, reverse=True)
            self._titles_index = self._build_index(titles)
            try:
                with open(self.TITLES_PATH, encoding="utf-8") as f:
                    old = set(json.load(f).get("titles") or [])
            except Exception:
                old = set()
            tmp = self.TITLES_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"ts": time.time(), "titles": sorted(old | added)}, f,
                          ensure_ascii=False)
            os.replace(tmp, self.TITLES_PATH)
            logger.info(f"[resource] 片名库补充 {len(added)} 部（来自成功求片）")
        except Exception as e:
            logger.warning(f"[resource] 片名库补充失败: {e}")

    def _search(self, kw: str):
        """返回 (实际使用的关键词, 结果列表)。带 401 重试。"""
        last = None
        for attempt in range(2):
            try:
                return self._search_once(kw)
            except urllib.error.HTTPError as e:
                last = e
                if e.code in (401, 403):
                    # 用户要求：只有真掉线才重登。401/403 到这里说明 _api 已
                    # 轮换过全部镜像仍失败（域名级风控），重登无济于事，
                    # 只等待后重试（重试会再次经过 _api 的轮换逻辑）。
                    logger.warning(f"[resource] 第{attempt+1}次 {e.code}，等待后重试")
                    time.sleep(8 + attempt * 7)
                    continue
                raise
        if last:
            raise last
        return kw, []

    def _search_once(self, kw: str):
        """返回 (实际使用的关键词, 结果列表)。自动清洗并逐步缩短重试。"""
        self._ensure()
        if not self._token_ok():
            logger.info("[resource] 登录态无效，重新登录后再搜")
            self._ensure(force=True)
            self._token_ok()

        clean = self._clean_kw(kw)
        cands = []
        # 只保留两级回退：原词、去噪词、截断 6 字（更短会误匹配无关影片）
        for c in (clean, kw.strip(), clean[:6]):
            c = (c or "").strip()
            if c and c not in cands:
                cands.append(c)

        for c in cands:
            try:
                # 先取第 1 页；若过滤后明显少于站点总数，说明是模糊匹配
                # （如「柯南」），翻页补全后再过滤，否则系列片会被漏掉
                items = self._raw_search(c)
                if items:
                    first = self._match_items(c, items, quiet=True)
                    if len(first) < 20:
                        more = self._raw_search_all(c, max_pages=4)
                        if len(more) > len(items):
                            items = more
                            logger.info(f"[resource] {c!r} 翻页补全 "
                                        f"{len(self._raw_search(c))}→{len(items)} 条")
            except Exception as e:
                logger.warning(f"[resource] 搜索 {c!r} 异常: {e}")
                continue
            items = self._match_items(c, items)
            if items:
                if c != kw:
                    logger.info(f"[resource] 用 {c!r} 命中（原始关键词 {kw!r}）")
                return c, items
        return clean, []

    def _match_items(self, kw: str, items: list, quiet: bool = False):
        """只保留标题里包含关键词的海报，避免模糊匹配带进不相干的结果。"""
        key = (kw or "").strip().lower()
        if not key:
            return items
        out = []
        for it in items:
            title = (it.get("title") or "").lower()
            ot = (it.get("otitle") or "").lower()
            if len(key) <= 3:
                # 短关键词（≤3 字）曾要求「标题必须以它开头」，导致
                # 「柯南」搜不到「名侦探柯南：独眼的残像」这类片名主体在
                # 关键词前面的结果，42 部全被丢弃、只剩本地库的
                # 「柯南·奥布莱恩」（美国脱口秀）。改为「包含」：
                # 站点搜索本身有相关性，包含已足够，且不会漏掉系列片。
                hit = (key in title or title.startswith(key)
                       or (ot and (key in ot or ot.startswith(key))))
            else:
                hit = key in title or (ot and key in ot)
            if hit:
                out.append(it)
            elif not quiet:
                logger.info(f"[resource] 丢弃不匹配: {it.get('title')!r}（关键词 {kw!r}）")
        return out

    def _raw_search(self, kw: str, page: int = 1):
        d = self._api("getVideoList", {"sb": kw, "sk": "all", "page": page,
                                       "limit": int(self.cfg.get("search_limit", 20))})
        data = d.get("data") or {}
        return data.get("data") or []

    def _raw_search_all(self, kw: str, max_pages: int = 4):
        """翻页取全部结果。

        站点对短关键词是模糊匹配：搜「柯南」total=178，但第 1 页 50 条里
        只有 15 条真含「柯南」，其余是无关结果。只取第 1 页会漏掉大量
        系列片（实测翻 4 页能捞出 45 部，只取 1 页只有 15 部）。
        """
        limit = int(self.cfg.get("search_limit", 20))
        out, seen = [], set()
        total = None
        for pg in range(1, max(1, max_pages) + 1):
            try:
                d = self._api("getVideoList", {"sb": kw, "sk": "all",
                                               "page": pg, "limit": limit})
            except Exception as e:
                logger.warning(f"[resource] 翻页 {pg} 失败: {type(e).__name__}")
                break
            data = d.get("data") or {}
            if total is None:
                try:
                    total = int(data.get("total") or 0)
                except Exception:
                    total = 0
            lst = data.get("data") or []
            if not lst:
                break
            for it in lst:
                k = it.get("id") or it.get("title")
                if k in seen:
                    continue
                seen.add(k)
                out.append(it)
            if total and len(out) >= total:
                break
            if len(lst) < limit:
                break
            # 总量保护：泛关键词站点 total 上万时，翻满仍 200 条，
            # 后续每部都要抓详情+解析磁力，直接打满站点配额。超 120 条就停。
            if len(out) >= int(self.cfg.get("raw_search_cap", 120) or 120):
                logger.info(f"[resource] {kw!r} 结果超上限，停止翻页（{len(out)} 条）")
                break
        return out

    TITLES_PATH = "/AstrBot/data/resource_search/titles.json"
    RESDB_PATH = "/AstrBot/data/resource_search/resdb.json"
    MISS_PATH = "/AstrBot/data/resource_search/miss_titles.json"
    SHARES_PATH = "/AstrBot/data/resource_search/group_shares.json"
    SHARE_IMG_DIR = "/AstrBot/data/resource_search/share_images"

    # 明显不是"求片"的信号：讨论/转述/资源文件名/链接
    BARE_BLOCK_RE = re.compile(
        r"上线|预计|爆料|不错|好看|难看|引用消息|MegaShare|tmdb|访问码|"
        r"ed2k|magnet|原盘|重编码|压制|音轨|字幕|UHD|Blu|WEB-DL|x264|H26|"
        r"\[图片\]|\[表情|\[语音\]|\[视频\]|感谢|群友提供|分享|秒传|"
        r"什么|还是|哪个|怎么|为什么|是不是|能不能|推荐|投影|电视|"
        r"\.(json|torrent|mkv|mp4|iso|txt)", re.I)

    @staticmethod
    def _build_index(titles: set) -> dict:
        """按首字/前两字建索引，把 O(2.8万) 的逐条匹配降到 O(几条)"""
        idx = {}
        for t in titles:
            if len(t) >= 1:
                idx.setdefault(t[0], []).append(t)
            if len(t) >= 2:
                idx.setdefault(t[:2], []).append(t[:2])
        return idx

    def _load_titles(self) -> set:
        try:
            with open(self.TITLES_PATH, encoding="utf-8") as f:
                d = json.load(f)
            titles = {str(x).strip() for x in (d.get("titles") or []) if len(str(x).strip()) >= 2}
            self._titles = titles
            self._titles_sorted = sorted(titles, key=len, reverse=True)
            self._titles_index = self._build_index(titles)
            self._titles_ts = float(d.get("ts") or 0)
            logger.info(f"[resource] 本地片名库载入 {len(titles)} 部")
            return titles
        except Exception:
            self._titles = set()
            self._titles_sorted = []
            self._titles_ts = 0
            return set()

    def _refresh_titles(self):
        """从站点增量构建片名库（最新资源流水 + 热门词），原子写盘"""
        titles = set()
        try:
            self._ensure()
            for sc in (1, 2):
                for pg in range(1, 21):
                    try:
                        r = self._api("getTList", {"sc": sc, "page": pg})
                        lst = (r.get("data") or {}).get("list") or []
                        if not lst:
                            break
                        for x in lst:
                            t = (x.get("title") or "").strip()
                            if len(t) >= 2:
                                titles.add(t)
                    except Exception:
                        break
            # 通用种子：不依赖具体片名，能覆盖站点各类资源，且每个命中都确有其片
            seeds = (
                "电影", "电视剧", "动画", "动漫", "国漫", "日漫", "美剧", "韩剧", "港剧",
                "高清", "4K", "1080", "2160", "蓝光", "原盘", "杜比", "HDR", "WEB",
                "BluRay", "REMUX", "国语", "中字", "双语", "无字幕", "粤语", "简繁",
                "2020", "2021", "2022", "2023", "2024", "2025", "2026",
                "全集", "全季", "合集", "剧场版", "特别篇", "OVA", "第一季", "第二季",
                "剧情", "动作", "喜剧", "爱情", "科幻", "恐怖", "悬疑", "灾难", "冒险",
                "纪录片", "综艺", "音乐", "演唱会", "舞台剧", "短片", "动画电影",
                "大陆", "美国", "日本", "韩国", "英国", "法国", "印度", "泰国", "国产",
                "经典", "获奖", "豆瓣", "高分", "最新", "热门", "推荐", "系列",
                "遮天", "庆余年", "三体", "哪吒", "封神", "斗罗", "完美世界",
                "吞噬星空", "仙逆", "斗破苍穹", "凡人修仙", "灵境行者", "师兄啊师兄",
                "光阴之外", "嫁金钗", "走马上任", "荒野独居", "巨蛇闯体校",
                "流浪地球", "小丑", "高达", "釜山行", "穿越火线", "生死狙击",
                "钢铁侠", "复仇者", "速度与激情", "阿凡达", "泰坦尼克", "肖申克",
                "霸王别姬", "让子弹飞", "无间道", "功夫", "大话西游", "卧虎藏龙",
                "千与千寻", "你的名字", "消失的她", "满江红", "长安三万里",
                "奥本海默", "沙丘", "星际穿越", "狂飙", "繁花", "漫长的季节",
                "隐秘的角落", "白夜追凶", "权力的游戏", "绝命毒师", "老友记",
                "黑镜", "鱿鱼游戏", "黑暗荣耀", "请回答1988", "信号",
            )
            for w in seeds:
                try:
                    r = self._api("getVideoList",
                                  {"sb": w, "sk": "all", "page": 1, "limit": 50})
                    lst = (r.get("data") or {}).get("data") or []
                    for x in lst:
                        t = (x.get("title") or "").strip()
                        if len(t) >= 2:
                            titles.add(t)
                except Exception as e:
                    logger.warning(f"[resource] 拉取站点片名列表失败（自动补全能力降级）: {type(e).__name__}")
                    pass
        except Exception as e:
            logger.warning(f"[resource] 片名库刷新失败（保留旧库）: {type(e).__name__}")
            return
        # 合并旧库：滚动流水会换批，避免曾经命中的片名丢失
        try:
            with open(self.TITLES_PATH, encoding="utf-8") as f:
                for x in (json.load(f).get("titles") or []):
                    if len(str(x).strip()) >= 2:
                        titles.add(str(x).strip())
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            pass
        if len(titles) < 20:
            logger.warning("[resource] 片名库结果过少，跳过写盘")
            return
        try:
            tmp = self.TITLES_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"ts": time.time(), "titles": sorted(titles)}, f,
                          ensure_ascii=False)
            os.replace(tmp, self.TITLES_PATH)
        except Exception as e:
            logger.warning(f"[resource] 片名库写盘失败: {e}")
            return
        self._titles = titles
        self._titles_sorted = sorted(titles, key=len, reverse=True)
        self._titles_index = self._build_index(titles)
        self._titles_ts = time.time()
        logger.info(f"[resource] 片名库刷新完成：{len(titles)} 部")

    # 讨论/转述/资源文件名等信号：含这些就不当"纯片名"
    TITLE_BLOCK_RE = re.compile(
        r"上线|预计|爆料|不错|好看|难看|引用消息|MegaShare|tmdb|访问码|"
        r"ed2k|magnet|原盘|重编码|压制|音轨|字幕|UHD|Blu|WEB-DL|x264|H26|"
        r"\[图片\]|\[表情\]|\[语音\]|\[视频\]|感谢|群友提供|群友分享|分享链接|秒传|"
        r"什么|还是|哪个|怎么|为什么|是不是|能不能|推荐|投影|电视|"
        r"\.(json|torrent|mkv|mp4|iso|txt)\b|http|115cdn|就算了|算了|别急", re.I)

    # 便宜的形态闸：本地库没命中时，明显是闲聊/提问的短句不调 AI
    CHAT_SHAPE_RE = re.compile(
        r"[?？!！。~～；;]|"
        r"吗|呢|吧|啊|呀|哦|嗯|哈|诶|呗|嘛|啦|"
        r"怎么|为什么|什么|哪个|谁|多少|是不是|能不能|有没有人|"
        r"是的|谢谢|好的|算了|不行|可以|没有|不是|"
        r"已经|还是|但是|因为|所以|如果|虽然|应该|需要|知道|觉得|"
        r"管理|修|坏|问题|数据|软件|硬件|厂家|供应商|整机|零件|"
        r"限速|缓冲|网速|下载|上传|会员|价格|活动|配置|推送|"
        r"手机|电脑|系统|版本|功能|定位|语言|免费|地址|界面|品牌|商标|"
        r"折腾|负责|清楚|属于|好用|装逼|而已|"
        r"\[At:|\[图片\]|\[表情|\[转发消息\]|http|www\.|"
        r"就|还|都|也|太|真|很|最|又|再|才|只|把|被|给|让|从|到|"
        r"我|你|他|她|它|们|这|那|搞|弄|做|用|装|换|关|开|等|钱|花|"
        r"说|进|出|拿|管|支持|收费|下降|担心|触发|比较", re.I)

    def _shape_ok(self, raw: str) -> bool:
        """无触发词短消息是否"像片名列表"：不像就直接静默，不调 AI"""
        if not self.cfg.get("title_shape_filter", True):
            return True
        if not (2 <= len(raw) <= 30):
            return False
        if self.CHAT_SHAPE_RE.search(raw):
            return False
        if not re.search(r"[\u4e00-\u9fa5A-Za-z]", raw):
            return False
        core = re.sub(r"[^一-龥A-Za-z0-9]", "", raw)
        return len(core) <= 40

    def _ai_titles(self, raw: str) -> list:
        """本地库没命中时，让 AI 从短消息里提取片名（可多个）；失败返回空"""
        if not self.cfg.get("title_ai_enabled", True):
            return []
        url, key, model = self._llm_conf()
        if not url or not key:
            return []
        prompt = ("从下面这句群聊短消息里提取影视片名（最多 5 个）。\n"
                  "要求：只输出片名，多个用逗号分隔；去掉集数/清晰度/客套词；\n"
                  "如果是闲聊、提问、辱骂、发链接，只输出 NONE。\n"
                  "不要解释、不要编号、不要引号。\n\n"
                  f"消息：{raw[:80]}")
        body = {"model": model, "messages": [{"role": "user", "content": prompt}],
                "temperature": 0, "max_tokens": 160}
        try:
            req = urllib.request.Request(
                url, data=json.dumps(body).encode(),
                headers={"Authorization": f"Bearer {key}",
                         "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(
                    req, timeout=float(self.cfg.get("llm_extract_timeout") or 6)) as r:
                d = json.load(r)
            raw_out = (d["choices"][0]["message"]["content"] or "").strip()
            if not raw_out or raw_out.upper().startswith("NONE"):
                return []
            parts = re.split(r"[,，、;；\n]+", raw_out)
            return [p.strip() for p in parts
                    if 1 < len(p.strip()) <= 20 and self._plausible(p.strip())][:3]
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            return []

    def _site_has(self, kw: str) -> bool:
        """站点验证：这个关键词在不太灵上确实能搜到资源"""
        try:
            _, items = self._search(kw)
            return bool(items)
        except Exception:
            return False

    def _title_hits(self, raw: str) -> list:
        """无触发词短消息的片名判定：本地库匹配 → 形态闸 → 主体占比，返回去重片名列表（不用 AI）"""
        if not self.cfg.get("title_match_enabled", True):
            return []
        if not raw or len(raw) > 60 or self.TITLE_BLOCK_RE.search(raw):
            return []

        # ① 本地片名库（最便宜，且支持一条消息多个片名）
        titles = getattr(self, "_titles", None)
        if not titles:
            self._load_titles()
            titles = getattr(self, "_titles", set())
        # 命中记录 (片名, 在原文中的位置)，最终按位置升序 = 消息里的先后顺序
        spans = []          # 已占用的区间，避免重叠片名互相嵌套
        found = []          # (pos, title)

        def occupied(a, b):
            return any(not (b <= x or a >= y) for x, y in spans)

        if titles:
            index = getattr(self, "_titles_index", None)
            if not index:
                index = self._titles_index = self._build_index(titles)
            # 候选 = 消息里出现过的首字/前两字对应的片名，避免全库扫描
            cands = set()
            for ch in set(raw):
                for t in index.get(ch, []):
                    cands.add(t)
            for t in sorted(cands, key=len, reverse=True):
                pos = raw.find(t)
                while pos != -1:
                    end = pos + len(t)
                    if not occupied(pos, end):
                        spans.append((pos, end))
                        found.append((pos, t))
                        break
                    pos = raw.find(t, pos + 1)
        covered = sum(y - x for x, y in spans)
        left = re.sub(r"[^\u4e00-\u9fa5A-Za-z0-9]", "", raw)
        # 大库会命中"是的/苹果/我们"这类常用词：要求命中片段占消息主体足够多，
        # 否则判定为"句子里偶然提到"，不当求片
        core_len = len(left)
        ratio = covered / core_len if core_len else 0
        if found and ratio < 0.6 and not re.fullmatch(
                r"[\u4e00-\u9fa5A-Za-z0-9\s,，、]+", raw):
            found = []
        messy = core_len - covered > 8

        # ② 不再使用 AI 补漏（本地库已 2.8 万部）。
        #    统一过形态闸：挡掉"是的/苹果/我们"这类常用词，以及句子里的偶然命中
        if not self._shape_ok(raw):
            return []
        # 命中必须覆盖消息主体，否则视为"句子里偶然提到片名"
        if found and ratio < 0.6:
            return []

        # ③ 库内片名直接可信，无需站点验证（省 2~4s）

        cap = int(self.cfg.get("title_match_max", 3))
        # 按原文出现顺序去重
        seen, out = set(), []
        for _, h in sorted(found, key=lambda x: x[0]):
            if h not in seen:
                seen.add(h)
                out.append(h)
        return out[:cap]

    def _llm_conf(self):
        """LLM 配置：优先用本插件配置，缺失时回落 admin_console"""
        url = self.cfg.get("llm_gateway_url")
        key = self.cfg.get("llm_gateway_key")
        model = self.cfg.get("llm_model")
        if not url or not key:
            try:
                with open("/AstrBot/data/plugins/admin_console/config.json",
                          encoding="utf-8") as f:
                    a = json.load(f)
                url = url or a.get("gateway_url")
                key = key or a.get("gateway_key")
                model = model or a.get("model")
            except Exception:
                logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                pass
        return url, key, model

    def _llm_extract_title(self, text: str) -> str:
        """规则判不出片名时，用 LLM 兜底提取；失败返回空串（保持原丢弃行为）"""
        if not self.cfg.get("llm_extract_enabled", True):
            return ""
        cache = getattr(self, "_llm_cache", None)
        if cache is None:
            cache = self._llm_cache = {}
        hit = cache.get(text)
        if hit and time.time() - hit[0] < 3600:
            return hit[1]

        url, key, model = self._llm_conf()
        if not url or not key:
            return ""
        prompt = "\n".join([
            "从下面这句群聊消息里提取影视片名。要求：",
            "1. 只输出片名本身，不要解释、不要引号、不要标点；",
            "2. 去掉季集、清晰度、客套词；",
            "3. 如果没有片名（闲聊、发链接、技术问题），只输出 NONE。",
            "",
            "消息：" + text[:200],
        ])
        body = {"model": model, "messages": [{"role": "user", "content": prompt}],
                "temperature": 0, "max_tokens": 64}
        title = ""
        try:
            req = urllib.request.Request(
                url, data=json.dumps(body).encode(),
                headers={"Authorization": f"Bearer {key}",
                         "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(
                    req, timeout=float(self.cfg.get("llm_extract_timeout") or 3)) as r:
                d = json.load(r)
            raw = (d["choices"][0]["message"]["content"] or "").strip()
            raw = re.sub(r"^[\"'\u300a\u300c]|[\"'\u300b\u300d]$", "", raw).strip()
            if raw and raw.upper() != "NONE" and self._plausible(raw):
                title = raw
        except Exception as e:
            logger.info(f"[resource] LLM 兜底失败（不影响主流程）: {type(e).__name__}")
        cache[text] = (time.time(), title)
        if len(cache) > 500:
            self._llm_cache = {k: v for k, v in cache.items()
                               if time.time() - v[0] < 3600}
        if title:
            logger.info(f"[resource] LLM 兜底提取: {title!r}")
        return title

    def _throttle_detail(self):
        """全局节流：并发 worker 共用一个最小请求间隔（缓存命中时不会调用）。

        ⚠️ sleep 必须在锁外：之前 `with _STATE_LOCK: time.sleep(wait)`
        会让 6 个 worker 全部串行化，_fetch_details 的并发完全失效。
        """
        gap = float(self.cfg.get("detail_gap", 0.12))
        with _STATE_LOCK:
            now = time.time()
            last = getattr(self, "_last_detail_req", 0)
            wait = gap - (now - last)
            # 先在锁内「预约」下一个时间槽，再在锁外 sleep
            self._last_detail_req = max(now, last + gap)
        if wait > 0:
            time.sleep(min(wait, gap))

    def _fetch_details(self, vids: list, workers: int = 6) -> dict:
        """并发抓详情，把串行的 0.7s×N 压到 1~2 轮"""
        from concurrent.futures import ThreadPoolExecutor
        out = {}
        uniq = [v for v in dict.fromkeys(vids) if v]
        if not uniq:
            return out

        def one(vid):
            try:
                return str(vid), self._detail(vid) or {}
            except Exception:
                return str(vid), {}

        workers = max(1, min(int(self.cfg.get("detail_workers", workers)), 10))
        if any(str(v).startswith("qw:") for v in uniq):
            workers = min(workers, 5)   # 备用源站点慢，限并发
        with ThreadPoolExecutor(max_workers=workers) as ex:
            for vid, d in ex.map(one, uniq):
                out[vid] = d
        return out

    # 求片时可用指定源：「求 本地库 片名」「求 七味 片名」「求 不太灵 片名」
    SOURCE_ALIAS = (
        ("不太灵", "main"), ("0bt0", "main"), ("主源", "main"), ("主站", "main"),
        ("本地库", "local"), ("本地", "local"),
        ("七味网", "qw"), ("七味", "qw"),
        ("磁力搜", "bbd"), ("磁力", "bbd"), ("百宝袋", "bbd"), ("bt", "bbd"),
        ("盘搜", "pansou"), ("网盘搜", "pansou"), ("网盘", "pansou"),
    )

    # 磁力搜/盘搜的调用密钥：求片语句里必须带「密钥XXXX」才启用这两个源。
    # 作用：即使别人在测试群冒充指令格式，没有密钥也只会当普通求片处理。
    BBD_KEY = ""    # 启动时从配置读

    @classmethod
    def _parse_bbd_key(cls, text: str):
        """从求片语句里抽「密钥xxx」，返回 (密钥 或 None, 去掉密钥的文本)"""
        t = text or ""
        m = re.search(r"密钥\s*([0-9A-Za-z-]{4,32})", t)
        if m:
            return m.group(1), t[:m.start()] + " " + t[m.end():]
        return None, t

    @classmethod
    def _parse_source(cls, text: str):
        """从求片语句里抽「指定源」，返回 (源 或 None, 去掉该词后的文本)

        按词长降序匹配：否则「盘搜」会先命中「网盘搜」里的子串，
        把「网盘搜 复仇者联盟」错拆成「网 复仇者联盟」。
        """
        t = text or ""
        for word, src in sorted(cls.SOURCE_ALIAS, key=lambda x: -len(x[0])):
            if word in t:
                return src, t.replace(word, " ", 1)
        return None, t

    def _source_order(self, prefer=None, owner: bool = False) -> list:
        """源查询优先级：指定的源排第一，其余按默认 主源 → 本地库 → 七味。

        磁力搜（bbd）与盘搜（pansou）限制：仅主人 121913429 且仅在群
        548386167（测试群）。其他组合从顺序里剔除这两个源；
        on_message 也已把非授权的 prefer 归 None（静默降级），这里双保险。
        """
        # 用户要求：求片只走不太灵（main），本地库/七味/磁力搜/盘搜全部禁用。
        # 用配置 enabled_sources 控制，默认只留 main；改配置可恢复多源。
        _enabled = self.cfg.get("enabled_sources")
        if isinstance(_enabled, list) and _enabled:
            # 尊重配置里的书写顺序：写 ["qw","main"] 就 qw 优先于 main
            _known = {"main", "local", "qw", "bbd", "pansou"}
            order = [x for x in _enabled if x in _known]
            order += [x for x in ["main", "local", "qw", "bbd", "pansou"]
                      if x not in order and x in _enabled]
        else:
            order = ["main"]
        if prefer in order:
            order = [prefer] + [x for x in order if x != prefer]
        return order

    def _search_sources(self, kw: str, prefer=None, owner: bool = False):
        """按优先级依次查源，返回 (items, 实际关键词, 命中的源)"""
        if not kw or len(kw) < 2:
            return [], kw, ""
        for src in self._source_order(prefer, owner=owner):
            if src == "bbd":
                seeds = self._bbd_magnet_search(kw)
                if seeds:
                    self._bbd_put(kw, seeds)
                    return ([{"id": f"bbd:{kw}", "title": kw, "years": "",
                              "image": "", "pica": "", "type": 0,
                              "_src": "bbd"}], kw, "bbd")
            if src == "pansou":
                pans, seeds = self._pansou_search(kw)
                if pans or seeds:
                    return ([{"id": f"pansou:{kw}", "title": kw, "years": "",
                              "image": "", "pica": "", "type": 0,
                              "_src": "pansou"}], kw, "pansou")
            items = []
            try:
                if src == "main":
                    used, items = self._search(kw)
                    if items:
                        return items, used, "main"
                    continue
                if src == "local":
                    items = self._local_search(kw)
                    if items:
                        return items, kw, "local"
                    continue
                # 七味：拿到结果先探测有没有磁力，避免逐部取详情白等
                items = self._qw_search(kw)
                if items and not self._qw_probe(items):
                    items = []
                if items:
                    return items, kw, "qw"
            except Exception as e:
                logger.warning(f"[resource] 源 {src} 查询异常: {type(e).__name__}: {e}")
        return [], kw, ""

    def _qw_probe(self, items: list) -> bool:
        """快速探测七味条目是否真含磁力/网盘。

        七味很多条目只有在线播放、没有任何下载链接（实测「万妖图录」5 季全空）。
        先取第一部详情探一下，没有就整批放弃，避免逐部取详情白等一两分钟。
        """
        if not items:
            return False
        try:
            d = self._qw_detail(items[0]["id"])
        except Exception as e:
            logger.warning(f"[resource] 七味探测失败: {type(e).__name__}")
            return False
        seeds = d.get("all_seeds") or []
        pans = ((d.get("movies_online_seed") or {}).get("115") or [])
        ok = bool(seeds or pans)
        if not ok:
            logger.info(f"[resource] 七味条目无任何磁力/网盘，放弃整批: "
                        f"{items[0].get('title')!r}")
        return ok

    def _alt_sources(self, kw: str, owner: bool = False):
        # 用户要求只用不太灵：主源没种子就直接返回空，不再换本地库/七味/磁力/盘搜
        _enabled = self.cfg.get("enabled_sources")
        if not (isinstance(_enabled, list) and _enabled):
            return []
        """主源命中但没有任何种子时，换源再试：本地库 → 七味 → 磁力搜 → 盘搜。

        用 prefer="local" 让本地库优先，但主源 main 排在第二会重复搜，
        所以这里手动构造不含 main 的顺序。
        """
        order = (("local", "qw", "bbd", "pansou") if owner
                 else ("local", "qw"))
        for src in order:
            try:
                if src == "local":
                    items = self._local_search(kw)
                elif src == "qw":
                    items = self._qw_search(kw)
                    if items and not self._qw_probe(items):
                        items = []
                elif src == "bbd":
                    seeds = self._bbd_magnet_search(kw)
                    if seeds:
                        self._bbd_put(kw, seeds)
                        items = [{"id": f"bbd:{kw}", "title": kw, "years": "",
                                  "image": "", "pica": "", "type": 0, "_src": "bbd"}]
                    else:
                        items = []
                else:
                    pans, seeds = self._pansou_search(kw)
                    items = ([{"id": f"pansou:{kw}", "title": kw, "years": "",
                               "image": "", "pica": "", "type": 0,
                               "_src": "pansou"}] if (pans or seeds) else [])
                if items:
                    logger.info(f"[resource] 主源无种子，改用源 {src}: {kw!r}")
                    return items
            except Exception as e:
                logger.warning(f"[resource] 备用源 {src} 查询失败: {type(e).__name__}")
        return []

    # ---------- 百宝袋：磁力搜（免费 BT 聚合引擎） ----------
    # 文档：engine.netdisk.sbs，免注册免令牌；盘搜 pansou.netdisk.sbs 需 token，暂不接。
    BBD_MAGNET_BASE = "https://engine.netdisk.sbs"
    # 默认聚合的引擎。
    # ⚠️ zhongziso（种子搜）已移除：实测它对任意闲聊词（如"出啥"）都返回
    # 大量成人内容且无相关性过滤（19:31 事故源头）。dmhy/nyaa/bangumi
    # 是番剧/动画向引擎，对无关词返回 0 条，自带相关性过滤。
    BBD_MAGNET_ENGINES = ("dmhy", "nyaa", "bangumi")
    # 过滤置顶广告（time 是未来的条目）
    _BBD_AD_FUTURE = re.compile(r"^(20\d{2})-(\d{2})-(\d{2})")

    def _bbd_magnet_search(self, kw: str, page: int = 1) -> list:
        """并发聚合多引擎磁力搜索，按 btih 去重，返回统一 seed 列表"""
        import concurrent.futures
        results, seen = [], set()
        def one(eng):
            try:
                j = json.loads(self._bbd_curl(
                    f"{self.BBD_MAGNET_BASE}/api/search",
                    params={"engine": eng, "kw": kw, "page": page},
                    timeout=18))
                if "error" in j:
                    return eng, []
                return eng, j.get("items") or []
            except Exception:
                return eng, []
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            for eng, items in ex.map(one, self.BBD_MAGNET_ENGINES):
                for it in items:
                    link = (it.get("link") or "").strip()
                    if not link.lower().startswith("magnet:"):
                        continue
                    # 过滤置顶广告（未来时间）
                    t = it.get("time") or ""
                    m = self._BBD_AD_FUTURE.match(t)
                    if m:
                        try:
                            import datetime
                            dt = datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
                            if dt > datetime.date.today() + datetime.timedelta(days=1):
                                continue
                        except ValueError:
                            pass
                    key = link.split("&")[0].lower()
                    if key in seen:
                        continue
                    # 成人内容过滤（黑名单 + 影视特征白名单双保险）：
                    # 黑名单拦已知成人关键词；白名单要求标题至少含一个影视
                    # 特征（分辨率/编码/年份/中文片名结构），把措辞绕过黑名单
                    # 的成人内容也拦掉。
                    _title = (it.get("title") or "")
                    if re.search(r"(无码|有码|uncensored|censored|中文字幕AV|"
                                 r"FC2|HEYZO|一本道|加勒比|东京热|麻豆|天美|"
                                 r"91原创|FC2PPV|破解版|流出|私拍|约炮|裸|"
                                 r"骚|屌|穴|炮|嫩妹|女神|写真|福利姬|吃瓜)", _title, re.I):
                        continue
                    if not re.search(r"(1080[pi]|720p|2160p|4k|4K|[hx]\.?26[45]|"
                                     r"HEVC|AVC|WEB[-.]?DL|BluRay|BDrip| Remux |"
                                     r"(19|20)\d{2}|第.{1,4}[季集话]|国语|粤语|"
                                     r"中字|简体|繁体|字幕|剧场版|全集|全\d+集)", _title, re.I):
                        continue
                    seen.add(key)
                    results.append({"zname": (it.get("title") or "")[:90],
                                    "zlink": link,
                                    "zsize": it.get("size") or "",
                                    "ezt": (it.get("time") or "")[:10],
                                    "_src": eng})
        logger.info(f"[bbd] 磁力搜 {kw!r} page={page} → {len(results)} 条")
        return results

    BBD_CACHE_MAX = 50      # 每个关键词的结果约 50~200KB，50 条封顶≈10MB

    def _bbd_put(self, kw: str, seeds: list):
        """写入磁力搜结果缓存（OrderedDict，满 50 条淘汰最旧）"""
        cache = getattr(self, "_bbd_seeds_cache", None)
        if not isinstance(cache, collections.OrderedDict):
            cache = collections.OrderedDict()
            self._bbd_seeds_cache = cache
        cache[kw] = seeds
        cache.move_to_end(kw)                    # 重复写入视为最近使用
        while len(cache) > self.BBD_CACHE_MAX:
            cache.popitem(last=False)            # 淘汰最旧

    def _bbd_get(self, kw: str):
        """读磁力搜结果缓存（命中时移到末尾，标记为最近使用）"""
        cache = getattr(self, "_bbd_seeds_cache", None)
        if not isinstance(cache, collections.OrderedDict):
            return None
        val = cache.get(kw)          # 一步取值，避免 in + 取值的两次哈希
        if val is not None:
            cache.move_to_end(kw)
        return val

    # 说明：当前未被调用（保留以备后用）。
    def _bbd_detail(self, vid: str, kw: str = "") -> dict:
        """把磁力搜结果包成与主源兼容的 detail 结构（无海报/简介，只有磁力）"""
        seeds = self._bbd_magnet_search(kw or vid)
        if not seeds:
            return {}
        return {"class": "", "production_area": "", "language": "", "release": "",
                "years": "", "doub_score": "", "IMDB_score": "",
                "abstract": "（磁力聚合结果，来自 百宝袋引擎）",
                "type": 0, "all_seeds": seeds[:200],
                "movies_online_seed": {"115": []}, "image": ""}

    # ---------- 盘搜（自建 PanSou，搜网盘分享链接） ----------
    PANSOU_BASE = "http://pansou:8888"

    def _pansou_search(self, kw: str) -> list:
        """盘搜：返回网盘分享链接（115/夸克/阿里/百度/磁力），按类型去重"""
        try:
            req = urllib.request.Request(
                self.PANSOU_BASE + "/api/search?" + urllib.parse.urlencode(
                    {"kw": kw, "res": "merge"}),
                headers={"User-Agent": self.P115_UA,
                         "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=40) as r:
                j = json.load(r)
        except Exception as e:
            logger.warning(f"[pansou] 搜索失败 {kw!r}: {type(e).__name__}")
            return []
        data = (j.get("data") or {}) if isinstance(j, dict) else {}
        merged = data.get("merged_by_type") or {}
        pans, seeds = [], []
        seen = set()
        for dtype, lst in merged.items():
            for it in lst or []:
                url = (it.get("url") or "").strip()
                if not url or url in seen:
                    continue
                seen.add(url)
                pwd = it.get("password") or ""
                note = (it.get("note") or "").strip()
                # 成人内容过滤：黑名单 + 影视特征白名单（与磁力搜同款双保险）
                _note = (note or "")
                if re.search(r"(无码|有码|uncensored|censored|中文字幕AV|"
                             r"FC2|HEYZO|一本道|加勒比|东京热|麻豆|天美|"
                             r"91原创|FC2PPV|破解版|流出|私拍|约炮|裸|"
                             r"骚|屌|穴|炮|嫩妹|女神|写真|福利姬|吃瓜)", _note, re.I):
                    continue
                if not re.search(r"(1080[pi]|720p|2160p|4k|4K|[hx]\.?26[45]|"
                                 r"HEVC|AVC|WEB[-.]?DL|BluRay|BDrip| Remux |"
                                 r"(19|20)\d{2}|第.{1,4}[季集话]|国语|粤语|"
                                 r"中字|简体|繁体|字幕|剧场版|全集|全\d+集)", _note, re.I):
                    continue
                if url.lower().startswith("magnet:"):
                    seeds.append({"zname": (note or "磁力")[:90], "zlink": url,
                                  "zsize": "", "ezt": "", "_src": "pansou"})
                else:
                    # 网盘分享链接，带上提取码方便转存
                    label = note or url
                    if pwd:
                        label += f"（提取码 {pwd}）"
                    pans.append({"seed_name": label[:120], "link": url,
                                 "password": pwd, "_type": dtype})
        logger.info(f"[pansou] 搜 {kw!r} → 磁力{len(seeds)} 网盘{len(pans)}")
        return pans, seeds

    def _pansou_detail(self, kw: str) -> dict:
        """把盘搜结果包成兼容 detail"""
        pans, seeds = self._pansou_search(kw)
        if not pans and not seeds:
            return {}
        return {"class": "", "production_area": "", "language": "",
                "release": "", "years": "", "doub_score": "",
                "IMDB_score": "",
                "abstract": "（网盘分享聚合，来自 自建盘搜）",
                "type": 0, "all_seeds": seeds[:200],
                "movies_online_seed": {"115": pans[:150]}, "image": ""}

    def _bbd_curl(self, url: str, params: dict = None, timeout: int = 18,
                  raw: bool = False):
        """访问百宝袋接口（urllib 即可，不像 115/七味那样有 SSL 问题）"""
        if params:
            url += "?" + urllib.parse.urlencode(params)
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": self.P115_UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                b = r.read()
                return b if raw else b.decode("utf-8", "replace")
        except Exception as e:
            logger.warning(f"[bbd] 请求失败 {url[:60]}: {type(e).__name__}")
            return b"" if raw else ""

    # ---------- 115 网盘（扫码登录 + 离线下载保存） ----------
    # 绑定 linux 端：该端平时不登录，扫码不会把手机/网页踢下线。
    # 115 官方没给个人开放 API，走的是网页版同一套接口（需要登录 cookie）。
    P115_APP = "linux"
    # 账号存独立文件：deploy.sh 会用源 config.json 覆盖容器配置，
    # 写进 config.json 的 cookie 每次部署都会丢（踩过一次）。
    P115_ACC_PATH = "/AstrBot/data/resource_search/p115_accounts.json"

    # 登录端别名（实测 11 个端 token 接口都可用）
    P115_APP_ALIAS = {
        "网页": "web", "web": "web",
        "安卓": "android", "android": "android",
        "苹果": "ios", "ios": "ios", "iphone": "ios",
        "linux": "linux",
        "mac": "mac", "macos": "mac",
        "windows": "windows", "win": "windows",
        "tv": "tv", "大屏": "tv", "电视": "tv",
        "鸿蒙": "harmony", "harmony": "harmony",
        "支付宝": "alipaymini", "alipaymini": "alipaymini",
        "微信": "wechatmini", "wechatmini": "wechatmini",
        "qandroid": "qandroid",
    }

    P115_LOGIN_MENU = (
        "🔐 115 网盘登录（每人可绑自己的号）\n"
        "\n【方式一：扫码】推荐\n"
        "· 115登录 扫码            默认 qandroid 端（不影响手机/网页）\n"
        "· 115登录 扫码 鸿蒙        指定端\n"
        "\n【方式二：账号密码】\n"
        "· 115登录 密码 手机号 密码\n"
        "  ⚠️ 群里发密码所有人都能看到，建议私聊我发\n"
        "  （群里也能用，登录后我会尝试撤回那条消息）\n"
        "\n【方式三：Cookie 导入】\n"
        "· 115登录 cookie UID=xx; CID=xx; SEID=xx; KID=xx\n"
        "\n【可选登录端（括号内为写法）】\n"
        "· 无影响：鸿蒙(harmony) / TV(tv) / qandroid\n"
        "· 会踢网页：网页(web)\n"
        "· 会踢手机 App：安卓(android) / 苹果(ios)\n"
        "· 会踢客户端：Windows(windows) / mac / linux\n"
        "· 会踢小程序：支付宝(alipaymini) / 微信(wechatmini)\n"
        "\n⚠️ 绑定某端会踢掉该端已登录的会话\n"
        "ℹ️ 115 没有短信验证码登录，只有扫码/密码/App免密"
    )
    P115_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
               "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

    def _p115_curl(self, url, data=None, cookie=None, timeout=40, raw=False):
        """访问 115 接口。必须用 curl —— urllib 对 115 会 SSL 握手超时。"""
        try:
            cmd = ["curl", "-sS", "--max-time", str(timeout),
                   "-A", self.P115_UA, "-e", "https://115.com/"]
            if cookie:
                cmd += ["-H", f"Cookie: {cookie}"]
            if data:
                cmd += ["-X", "POST", "--data", data]
            cmd.append(url)
            p = subprocess.run(cmd, capture_output=True, timeout=timeout + 10)
            b = p.stdout
            if raw:
                return b
            return json.loads(b.decode("utf-8", "replace"))
        except Exception as e:
            logger.warning(f"[115] 请求失败 {url[:44]}: {type(e).__name__}")
            return b"" if raw else {}

    def _p115_render_qr(self, url: str) -> bytes:
        """把扫码 URL 渲染成高清二维码 PNG（比 115 的 205×205 位图清楚得多）"""
        try:
            import qrcode
            from io import BytesIO
            qr = qrcode.QRCode(
                error_correction=qrcode.constants.ERROR_CORRECT_M,
                box_size=12, border=4)
            qr.add_data(url)
            qr.make(fit=True)
            img = qr.make_image(fill_color="black", back_color="white")
            buf = BytesIO()
            img.save(buf, format="PNG")
            return buf.getvalue()
        except Exception as e:
            logger.warning(f"[115] 渲染二维码失败: {type(e).__name__}: {e}")
            return b""

    def _p115_qr_new(self, app: str = ""):
        """生成登录二维码，返回 (png_bytes, uid, time, sign)

        app 指定登录端；不指定时优先用「返回扫码 URL」的端，以便自己渲染高清图。
        """
        order = [app] if app else ["qandroid", "wechatmini", "alipaymini"]
        for app in order:
            j = self._p115_curl(
                f"https://qrcodeapi.115.com/api/1.0/{app}/1.0/token/")
            d = (j or {}).get("data") or {}
            uid, tm, sign = d.get("uid"), d.get("time"), d.get("sign")
            if not uid:
                continue
            self._p115_app = app
            if d.get("qrcode"):
                png = self._p115_render_qr(d["qrcode"])
                if png:
                    return png, uid, tm, sign
            # 没有 URL 或渲染失败 → 用官方位图兜底
            png = self._p115_curl(
                f"https://qrcodeapi.115.com/api/1.0/mac/1.0/qrcode?uid={uid}",
                raw=True)
            if png:
                return png, uid, tm, sign
        logger.warning("[115] 取二维码失败（所有端都没有返回）")
        return b"", "", 0, ""

    def _p115_qr_wait(self, uid, tm, sign, timeout: int = 180):
        """轮询扫码状态，确认后换来 cookie；超时/取消返回空串"""
        end = time.time() + timeout
        while time.time() < end:
            s = self._p115_curl(
                f"https://qrcodeapi.115.com/get/status/"
                f"?uid={uid}&time={tm}&sign={sign}", timeout=50)
            st = ((s or {}).get("data") or {}).get("status")
            if st == 2:
                _app = getattr(self, "_p115_app", None) or self.P115_APP
                r = self._p115_curl(
                    f"https://passportapi.115.com/app/1.0/{_app}/1.0/login/qrcode/",
                    data=f"app={_app}&account={uid}", timeout=40)
                ck = ((r or {}).get("data") or {}).get("cookie") or {}
                if isinstance(ck, dict) and ck.get("UID"):
                    return "; ".join(f"{k}={v}" for k, v in ck.items())
                logger.warning(f"[115] 换取 cookie 失败: {str(r)[:160]}")
                return ""
            if st in (-1, -2):
                return ""
            time.sleep(2)
        return ""

    async def _p115_cmd(self, event, target, raw: str, qq: str = ""):
        """处理「115登录 / 115账号」指令

        115登录                     → 显示登录方式菜单
        115登录 扫码 [端] [名字]     → 扫码登录
        115登录 cookie <串> [名字]   → 导入 cookie
        115登录 <名字>              → 兼容旧用法（扫码，默认端）
        """
        t = (raw or "").strip()
        # ---- 查账号 ----
        if re.match(r"^115\s*(账号|帐号)", t):
            _owner = str(self.cfg.get("owner_qq") or "121913429")
            if "全部" in t and qq == _owner:
                allm = self._p115_all()
                if not allm:
                    msg = "还没有任何人绑定 115 账号"
                else:
                    lines = [f"全部绑定情况（{len(allm)} 人）："]
                    for u2, lst in allm.items():
                        for a in lst:
                            lines.append(f"· {u2} → {a.get('name')}（{len(a.get('cookie') or '')} 字节）")
                    msg = "\n".join(lines)
                await self._say(event, target, msg)
                return
            accs = self._p115_accounts(qq)
            if not accs:
                msg = "你还没有绑定 115 账号\n发「115登录」查看登录方式"
            else:
                lines = [f"已绑定 {len(accs)} 个 115 账号："]
                for i2, a in enumerate(accs, 1):
                    at = time.strftime("%m-%d %H:%M", time.localtime(a.get("at") or 0))
                    lines.append(f"{i2}. {a.get('name')} — {at}")
                lines.append("\n转存：存 <115分享链接> [访问码]")
                msg = "\n".join(lines)
            await self._say(event, target, msg)
            return

        m = re.match(r"^115\s*登录\s*(.*)$", t)
        arg = (m.group(1) if m else "").strip()

        # ---- 无参数 → 菜单 ----
        if not arg:
            await self._say(event, target, self.P115_LOGIN_MENU)
            return

        # ---- cookie 导入 ----
        mc = re.match(r"^cookie\s+(.+)$", arg, re.I | re.S)
        if mc:
            cookie = mc.group(1).strip().strip('"\'')
            if "UID=" not in cookie.upper():
                await self._say(event, target,
                                "cookie 格式看起来不对，至少要包含 UID=xxx; CID=xxx; SEID=xxx; KID=xxx")
                return
            name = "主号"
            ok = await asyncio.to_thread(self._p115_save_account, name, cookie, qq)
            if ok:
                n = await asyncio.to_thread(self._p115_check_cookie, cookie)
                await self._say(event, target,
                                f"✅ 115 账号「{name}」已保存（{n}）" if n
                                else f"已保存「{name}」，但 cookie 验证失败，可能已过期")
            else:
                await self._say(event, target, "保存失败，检查文件写入权限")
            return

        # ---- 账号密码 ----
        mp = re.match(r"^(?:密码|账号密码)\s+(\S+)\s+(\S+)\s*$", arg)
        if mp:
            account, password = mp.group(1), mp.group(2)
            _in_group = (target and target[0] != "private")
            if _in_group:
                # 群里发密码：明确提醒（仍然执行，用户选择）
                await self._say(event, target,
                                "⚠️ 密码在群里所有人都能看到\n"
                                "建议下次私聊我发（群里发也可以，登录完我会尝试撤回这条消息）\n"
                                "正在登录…")
            else:
                await self._say(event, target, "正在登录…")
            ok, res = await asyncio.to_thread(self._p115_login_password, account, password)
            # 登录结束后尽力撤回含密码的群消息
            if _in_group:
                try:
                    _mid = getattr(getattr(event, "message_obj", None), "message_id", None)
                    if _mid:
                        self._ob("delete_msg", {"message_id": _mid})
                        logger.info(f"[115] 已尝试撤回含密码的消息 {_mid}")
                except Exception as e:
                    logger.info(f"[115] 撤回含密码消息失败（可能无管理员权限）: {type(e).__name__}")
            if ok:
                name = "主号"
                saved = await asyncio.to_thread(self._p115_save_account, name, res, qq)
                await self._say(event, target,
                                f"✅ 115 账号「{name}」登录成功" if saved
                                else "登录成功但保存失败")
            else:
                await self._say(event, target, f"❌ 登录失败：{res}")
            return

        # ---- 扫码 ----
        app_alias = ""
        name = ""
        rest = arg
        mq = re.match(r"^扫码\s*(.*)$", arg)
        if mq:
            rest = mq.group(1).strip()
        # rest 里第一个词可能是端名，剩下的当账号名
        parts = rest.split()
        if parts and parts[0].lower() in self.P115_APP_ALIAS:
            app_alias = self.P115_APP_ALIAS[parts[0].lower()]
            parts = parts[1:]
        name = " ".join(parts).strip()
        if not name:
            name = f"账号{len(self._p115_accounts()) + 1}"

        png, quid, tm, sign = await asyncio.to_thread(self._p115_qr_new, app_alias)
        if not png:
            await self._say(event, target, "生成二维码失败，115 接口可能改版，稍后再试")
            return
        used_app = getattr(self, "_p115_app", "") or app_alias or "qandroid"
        gid = self._target_gid(target)
        if gid:
            try:
                self._send_live_msg(
                    gid,
                    "base64://" + base64.b64encode(png).decode(),
                    f"请用 115 App 扫码，绑定为「{name}」（{used_app} 端）\n"
                    f"二维码 3 分钟内有效，扫完记得在手机上点确认")
            except Exception as e:
                logger.warning(f"[115] 二维码发送失败: {type(e).__name__}: {e}")
        asyncio.create_task(self._p115_wait_task(gid, name, quid, tm, sign, qq))

    def _p115_get_key(self) -> str:
        """取登录用 RSA 公钥（base64 PEM）"""
        try:
            p = subprocess.run(
                ["curl", "-sS", "--max-time", "20", "-A", self.P115_UA,
                 "-e", "https://115.com/", "-H", "Accept: application/json",
                 "https://passportapi.115.com/app/1.0/web/5.0.1/login/getKey"],
                capture_output=True, timeout=30)
            j = json.loads(p.stdout.decode("utf-8", "replace"))
            return ((j.get("data") or {}).get("key") or "")
        except Exception as e:
            logger.warning(f"[115] 取公钥失败: {type(e).__name__}")
            return ""

    def _p115_login_password(self, account: str, password: str):
        """账号密码登录，返回 (成功?, cookie 或 错误说明)

        115 的密码不是明文传输（逆向自 login-api.js）：
            passwd = RSA_PKCS1v15( sha1(密码) + "_" + 当前时间戳, 公钥 )
        公钥来自 login/getKey，有效期约 10 分钟。
        cookie 由登录响应的 Set-Cookie 下发，用 cookie jar 接住。
        """
        key_b64 = self._p115_get_key()
        if not key_b64:
            return False, "获取公钥失败，115 接口可能改版"
        try:
            import hashlib
            from cryptography.hazmat.primitives import serialization
            from cryptography.hazmat.primitives.asymmetric import padding
            pub = serialization.load_pem_public_key(base64.b64decode(key_b64))
            plain = f"{hashlib.sha1(password.encode()).hexdigest()}_{int(time.time())}"
            passwd = base64.b64encode(
                pub.encrypt(plain.encode(), padding.PKCS1v15())).decode()
        except Exception as e:
            return False, f"密码加密失败：{type(e).__name__}"
        jar = f"/tmp/p115jar_{int(time.time())}.txt"
        form = urllib.parse.urlencode({
            "account": account, "passwd": passwd, "country": "", "code": "",
            "code_id": "", "scode": "", "login_type": "0", "environment": "0",
            "goto": "https://115.com/", "time": str(int(time.time())),
        })
        try:
            p = subprocess.run(
                ["curl", "-sS", "--max-time", "40", "-A", self.P115_UA,
                 "-e", "https://115.com/", "-H", "Accept: application/json",
                 "-c", jar, "-X", "POST", "--data", form,
                 "https://passportapi.115.com/app/1.0/web/1.0/login/login"],
                capture_output=True, timeout=50)
            r = json.loads(p.stdout.decode("utf-8", "replace"))
        except Exception as e:
            return False, f"登录请求失败：{type(e).__name__}"
        if not r.get("state"):
            err = str(r.get("error") or r.get("message") or r.get("errno") or "登录失败")
            return False, err
        # 从 cookie jar 取 UID/CID/SEID/KID
        ck = {}
        try:
            with open(jar, encoding="utf-8", errors="replace") as f:
                for line in f:
                    if line.startswith("#") or "	" not in line:
                        continue
                    parts = line.rstrip("\n").split("\t")
                    if len(parts) >= 7 and parts[5] in ("UID", "CID", "SEID", "KID"):
                        ck[parts[5]] = parts[6]
        except Exception as e:
            logger.warning(f"[resource] 读取 115 cookie jar 失败（登录结果可能不完整）: {type(e).__name__}")
            pass
        try:
            os.remove(jar)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            pass
        if not ck.get("UID"):
            return False, "登录成功但没拿到 cookie，115 可能改了返回方式"
        return True, "; ".join(f"{k}={v}" for k, v in ck.items())

    def _p115_check_cookie(self, cookie: str) -> str:
        """验证 cookie 是否有效，返回说明文字（空串=无效）"""
        try:
            j = self._p115_curl(
                "https://webapi.115.com/files?aid=1&cid=0&offset=0&limit=1",
                cookie=cookie, timeout=25)
            if j.get("state"):
                return "验证通过"
        except Exception as e:
            logger.warning(f"[resource] 115 cookie 校验失败（账号可能已失效）: {type(e).__name__}")
            pass
        return ""

    async def _p115_do_receive(self, event, target, code: str, pwd: str, qq: str = ""):
        """执行转存并回报结果（用发指令那个人的账号）"""
        await self._say(event, target, "正在转存到网盘「115转存」…")
        ok, msg = await asyncio.to_thread(self._p115_receive, code, pwd, "115转存", qq)
        logger.info(f"[115] 转存 {code} → {'成功' if ok else '失败'}: {msg[:60]}")
        await self._say(event, target, ("✅ " if ok else "❌ ") + msg)

    async def _p115_wait_task(self, gid: str, name: str, uid: str, tm, sign, qq: str = ""):
        """后台等扫码结果"""
        ck = await asyncio.to_thread(self._p115_qr_wait, uid, tm, sign, 180)
        if ck:
            if self._p115_save_account(name, ck, qq):
                logger.info(f"[115] 账号「{name}」绑定成功")
                self._send_text(("group", gid), f"✅ 115 账号「{name}」绑定成功")
            else:
                self._send_text(("group", gid), "登录成功但保存失败，检查配置写入权限")
        else:
            self._send_text(("group", gid), "二维码已失效或未完成登录，发「115登录」重试")

    # 115 分享链接解析：115cdn.com/s/xxx?password=yyy 或 115.com/s/xxx 访问码:yyy
    P115_SHARE_RE = re.compile(
        r"(?:115(?:cdn)?\.com|115\.com)/s/([0-9a-zA-Z]{6,})", re.I)
    P115_PWD_RE = re.compile(r"[?&]password=([0-9a-zA-Z]{4,10})", re.I)
    P115_PWD_CN = re.compile(r"(?:访问码|提取码|密码)\s*[:：]?\s*([0-9a-zA-Z]{4,10})")

    @classmethod
    def _p115_parse_share(cls, text: str):
        """从一句话里抽 115 分享码和访问码，返回 (code, pwd) 或 (None, None)"""
        t = text or ""
        m = cls.P115_SHARE_RE.search(t)
        if not m:
            return None, None
        code = m.group(1)
        pwd = ""
        m2 = cls.P115_PWD_RE.search(t)
        if m2:
            pwd = m2.group(1)
        else:
            m3 = cls.P115_PWD_CN.search(t)
            if m3:
                pwd = m3.group(1)
        return code, pwd

    def _p115_dir_cid(self, name: str = "115转存", qq: str = "") -> str:
        """取目标目录 cid，不存在就新建"""
        ck = (self._p115_accounts(qq) or [{}])[0].get("cookie") or ""
        if not ck:
            return ""
        j = self._p115_curl(
            "https://webapi.115.com/files?aid=1&cid=0&offset=0&limit=100&show_dir=1",
            cookie=ck, timeout=30)
        for it in (j.get("data") or []):
            cid = str(it.get("cid") or "0")
            if cid not in ("0", "") and not it.get("fid") and (it.get("n") or "") == name:
                return cid
        d = urllib.parse.urlencode({"cname": name, "pid": "0"})
        r = self._p115_curl("https://webapi.115.com/files/add", data=d,
                            cookie=ck, timeout=30)
        return str(r.get("cid") or r.get("file_id") or "")

    def _p115_receive(self, share_code: str, pwd: str = "", dst: str = "115转存", qq: str = ""):
        """转存 115 分享到我方网盘，返回 (成功?, 说明文字)"""
        accs = self._p115_accounts(qq)
        if not accs:
            return False, "还没绑定 115 账号，先发「115登录」"
        ck = accs[0].get("cookie") or ""
        if not ck:
            return False, "115 账号 cookie 为空，请重新登录"
        # ① 取分享快照
        u = ("https://webapi.115.com/share/snap?"
             f"share_code={share_code}&receive_code={urllib.parse.quote(pwd)}"
             "&offset=0&limit=50")
        j = self._p115_curl(u, cookie=ck, timeout=40)
        if not j.get("state"):
            err = str(j.get("error") or "")
            if "访问码" in err:
                return False, "这个链接需要访问码，请把访问码一起发我"
            return False, f"取分享失败：{err or j.get('errno')}"
        d = j.get("data") or {}
        si = d.get("shareinfo") or {}
        title = si.get("share_title") or "（无标题）"
        size_gb = round((si.get("file_size") or 0) / 1024 ** 3, 1)
        lst = d.get("list") or []
        if not lst:
            return False, "分享里没有可转存的内容"
        # ② 目标目录
        cid = self._p115_dir_cid(dst, qq)
        if not cid:
            return False, f"创建目录「{dst}」失败"
        # ③ 逐个转存（分享可能有多项）
        done, fail = 0, []
        for it in lst[:20]:
            fid = str(it.get("cid") or it.get("fid") or "")
            if not fid:
                continue
            body = urllib.parse.urlencode({
                "share_code": share_code,
                "receive_code": pwd,
                "file_id": fid,
                "cid": cid,
            })
            r = self._p115_curl("https://webapi.115.com/share/receive",
                                data=body, cookie=ck, timeout=60)
            if r.get("state"):
                done += 1
            else:
                fail.append(str(r.get("error") or r.get("errno")))
        if not done:
            return False, f"转存失败：{fail[0] if fail else '未知原因'}"
        return True, (f"已转存「{title}」\n"
                      f"{size_gb} GB → 网盘「{dst}」文件夹"
                      + (f"\n（{len(fail)} 项失败）" if fail else ""))

    def _p115_all(self) -> dict:
        """读全部账号：{QQ号: [{name, cookie, at}, ...]}"""
        try:
            with open(self.P115_ACC_PATH, encoding="utf-8") as f:
                d = json.load(f)
        except FileNotFoundError:
            return {}
        except Exception as e:
            logger.warning(f"[115] 读账号失败: {e}")
            return {}
        if isinstance(d, list):
            # 旧格式（单用户列表）→ 归到主人名下
            owner = str(self.cfg.get("owner_qq") or "121913429")
            return {owner: d} if d else {}
        return d if isinstance(d, dict) else {}

    def _p115_accounts(self, uid: str = "") -> list:
        """取某个 QQ 的 115 账号列表；uid 为空返回主人自己的"""
        allm = self._p115_all()
        if not uid:
            uid = str(self.cfg.get("owner_qq") or "121913429")
        return allm.get(str(uid)) or []

    def _p115_save_account(self, name: str, cookie: str, uid: str = "") -> bool:
        """保存某个 QQ 的 115 账号"""
        if not uid:
            uid = str(self.cfg.get("owner_qq") or "121913429")
        uid = str(uid)
        allm = self._p115_all()
        accs = allm.get(uid) or []
        for a in accs:
            if a.get("name") == name:
                a["cookie"] = cookie
                a["at"] = int(time.time())
                break
        else:
            accs.append({"name": name, "cookie": cookie, "at": int(time.time())})
        allm[uid] = accs
        try:
            os.makedirs(os.path.dirname(self.P115_ACC_PATH), exist_ok=True)
            tmp = self.P115_ACC_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(allm, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self.P115_ACC_PATH)
            return True
        except Exception as e:
            logger.warning(f"[115] 保存账号失败: {e}")
            return False



    # ---------- 本地资源库（Excel 导入的目录：主源没有时查它） ----------
    LOCAL_DB_PATH = "/AstrBot/data/resource_search/local_db.jsonl"

    def _load_local_db(self) -> dict:
        """懒加载本地资源库（片名 → 资源列表）。约 3 万片名 / 15 万链接。"""
        if getattr(self, "_local_db", None) is not None:
            return self._local_db
        db = {}
        try:
            with open(self.LOCAL_DB_PATH, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        r = json.loads(line)
                    except Exception:
                        logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                        continue
                    t = (r.get("t") or "").strip()
                    if t:
                        db.setdefault(t, []).append(r)
            logger.info(f"[local] 资源库已加载 {len(db)} 个片名 / "
                        f"{sum(len(v) for v in db.values())} 条链接")
        except FileNotFoundError:
            logger.info(f"[local] 未找到 {self.LOCAL_DB_PATH}，跳过本地库")
        except Exception as e:
            logger.warning(f"[local] 加载失败: {type(e).__name__}: {e}")
        self._local_db = db
        # 标准化索引（去空格/标点、统一大小写），用于容忍「三体 」这种细微差异，
        # 但绝不按前缀匹配 —— 那样「西游」会把「西游记红孩儿」「西游降魔篇」全并进来。
        norm = {}
        for t in db:
            k = re.sub(r"[^\u4e00-\u9fa5A-Za-z0-9]", "", t).lower()
            if k and k not in norm:
                norm[k] = t
        self._local_norm = norm
        return db

    def _local_search(self, kw: str) -> list:
        """本地库匹配：精确 → 前缀 → 包含，最多返回 10 个片名"""
        db = self._load_local_db()
        kw = (kw or "").strip()
        if not kw or not db:
            return []
        exact = [t for t in db if t == kw]
        prefix = [t for t in db if t != kw and t.startswith(kw)]
        contain = [t for t in db if kw in t and t != kw and not t.startswith(kw)]
        # 同组内按「关键词出现位置 + 片名长度」排序：
        # 含「柯南」的结果里「名侦探柯南：纯黑的恶梦」(位置3) 应排在
        # 「柯南·奥布莱恩永不止步」(位置0但无关) 附近，但不能让后者独占前位。
        # 位置越靠后越可能是系列名主体，用长度做次级排序即可。
        prefix.sort(key=lambda t: (len(t), t))
        contain.sort(key=lambda t: (t.index(kw), len(t), t))
        names = (exact + prefix + contain)[:10]
        if names:
            logger.info(f"[local] 命中 {len(names)} 个片名: {names[:3]}")
        return [{"id": f"local:{t}", "title": t, "years": "", "image": "",
                 "pica": "", "type": 0, "_src": "local"} for t in names]

    def _local_seeds(self, title: str):
        """取本地库里同名（或前缀同片）片名的链接，用于与主源结果合并去重"""
        db = self._load_local_db()
        title = (title or "").strip()
        if not db or not title:
            return [], []
        if title in db:
            names = [title]
        else:
            k = re.sub(r"[^\u4e00-\u9fa5A-Za-z0-9]", "", title).lower()
            cand = getattr(self, "_local_norm", {}).get(k)
            names = [cand] if cand else []
        seeds, pans, seen = [], [], set()
        for n in names:
            for r in (db.get(n) or []):
                link = (r.get("l") or "").strip()
                if not link or link in seen:
                    continue
                seen.add(link)
                if link.startswith("ed2k://") or link.lower().startswith("magnet:"):
                    seeds.append({"zname": r.get("t") or n, "zlink": link,
                                  "zsize": r.get("s") or "", "ezt": r.get("d") or ""})
                elif re.search(r"(115cdn\.com|115\.com/s/|pan\.baidu\.com|pan\.quark\.cn)",
                               link, re.I):
                    pans.append({"seed_name": "网盘", "link": link})
        return seeds, pans

    def _local_detail(self, vid: str) -> dict:
        """把本地库的条目转成与主源兼容的详情结构"""
        name = str(vid).split(":", 1)[-1]
        rows = (self._load_local_db().get(name) or [])[:300]
        seeds, pans = [], []
        for r in rows:
            link = (r.get("l") or "").strip()
            if not link:
                continue
            if link.startswith("ed2k://") or link.lower().startswith("magnet:"):
                seeds.append({"zname": (r.get("t") or name)[:80], "zlink": link,
                              "zsize": r.get("s") or "", "ezt": r.get("d") or ""})
            elif re.search(r"(115cdn\.com|115\.com/s/|pan\.baidu\.com|pan\.quark\.cn)", link, re.I):
                pans.append({"seed_name": "网盘", "link": link})
        return {"class": "", "production_area": "", "language": "", "release": "",
                "years": "", "doub_score": "", "IMDB_score": "", "abstract": "",
                "type": 0, "all_seeds": seeds,
                "movies_online_seed": {"115": pans}, "image": ""}

    # ---------- 七味网（备用源：不太灵没有时再用） ----------
    # 站点是 maccms，搜索页强制图形验证码；先用视觉模型过验证，再抓搜索/详情页。
    # 网络在容器里不稳定且慢（8~25s/请求），所以只在主源无结果时调用。
    # 七味的镜像（来自官方地址发布页 qn63.com/check.js），按实测响应速度排序：
    # 所有镜像的搜索都要验证码，多备几个只为某个域名被墙/维护时能自动切换。
    QW_HOSTS = (
        "https://www.qmp4.com",     # 用户指定优先（2026-11-16），站名「七五网」
        "https://www.qwfilm.com",
        "https://www.qnhot.com",
        "https://www.qncool.com",
        "https://www.qnnull.com",
        "https://www.qwshow.com",
        "https://www.qwfun.com",
        "https://www.qwmkv.com",
    )
    QW_JAR = "/AstrBot/data/resource_search/qw_cookies.txt"
    QW_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
             "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
    _QW_LOCK = threading.Lock()
    _QW_OK_AT = 0.0          # 验证码通过时间，30 分钟内复用 session
    _QW_OK_HOST = ""         # 验证通过的是哪个域名（cookie 按域名存，换域名要重验）

    def _qw_curl(self, url: str, out: str, extra=None, timeout: int = 45):
        """用容器内的 curl 抓取（urllib 走 Cloudflare 会 400/断连）"""
        try:
            if os.path.exists(out):
                os.remove(out)
            cmd = ["curl", "-H", f"User-Agent: {self.QW_UA}",
                   "-H", "Accept: text/html,application/xhtml+xml,*/*;q=0.8",
                   "-H", "Accept-Language: zh-CN,zh;q=0.9",
                   "--compressed", "-sS", "--max-time", str(timeout),
                   "-b", self.QW_JAR, "-c", self.QW_JAR, "-o", out, url]
            cmd += (extra or [])
            subprocess.run(cmd, capture_output=True, timeout=timeout + 10)
            if not os.path.exists(out):
                return b""
            with open(out, "rb") as f:
                return f.read()
        except Exception as e:
            logger.warning(f"[qw] 抓取失败 {url[:50]}: {type(e).__name__}")
            return b""

    _QW_HOST_CACHE = ""

    def _qw_host(self) -> str:
        """返回可用镜像；成功过的会缓存，避免每次探测 3 个域名（浪费 30s）"""
        if self._QW_HOST_CACHE:
            return self._QW_HOST_CACHE
        for h in self.QW_HOSTS:
            b = self._qw_curl(h + "/", "/tmp/qw_probe.html", timeout=15)
            if len(b) > 5000:
                self._QW_HOST_CACHE = h
                logger.info(f"[qw] 使用镜像: {h}")
                return h
            logger.info(f"[qw] 镜像不可用: {h}")
        self._QW_HOST_CACHE = self.QW_HOSTS[0]
        return self._QW_HOST_CACHE

    def _qw_ensure(self, force: bool = False) -> bool:
        """过搜索验证码；成功后 30 分钟内复用 session"""
        with self._QW_LOCK:
            host = self._qw_host()
            # 同一域名且 30 分钟内验证过才复用；换镜像了必须重验，
            # 否则拿旧域名的 cookie 去搜新域名，必然还是验证页。
            if (not force and time.time() - self._QW_OK_AT < 1800
                    and self._QW_OK_HOST == host):
                return True
            su = f"{host}/vs/-------------.html?wd=test"
            for _ in range(5):
                png = self._qw_curl(f"{host}/index.php/verify/index.html?type=search",
                                    "/tmp/qw_vc.png", ["-H", f"Referer: {su}"], timeout=30)
                if len(png) < 200:
                    continue
                votes = []
                # 优先用配置的视觉模型（deepseek），glm 仅作兜底；
                # Counter 平票时取先出现的，所以顺序即优先级
                for _vm in (self.cfg.get("vision_model") or "cn:deepseek-v4.1-flash",
                            "cn:glm-5.3-flash"):
                    try:
                        votes.append(self._read_captcha_chars(png, _vm))
                    except Exception:
                        logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                        pass
                votes = [v for v in votes if v]
                if not votes:
                    continue
                code = max(set(votes), key=votes.count)
                out = self._qw_curl(
                    f"{host}/index.php/ajax/verify_check?type=search&verify={urllib.parse.quote(code)}",
                    "/tmp/qw_vr.json",
                    ["-X", "POST", "-H", f"Referer: {su}",
                     "-H", "X-Requested-With: XMLHttpRequest"], timeout=30)
                try:
                    r = json.loads(out.decode("utf-8", "replace") or "{}")
                except Exception:
                    r = {}
                if r.get("code") == 1:
                    self._QW_OK_AT = time.time()
                    self._QW_OK_HOST = host
                    logger.info(f"[qw] 验证码通过（{code}）host={host}")
                    return True
                logger.info(f"[qw] 验证码不通过（{code}）: {r.get('msg')}")
            return False

    def _read_captcha_chars(self, png: bytes, model: str) -> str:
        """识别图形验证码字符（复用网关的视觉模型）"""
        b64 = base64.b64encode(png).decode()
        payload = {
            "model": model,
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "这是验证码图片。只输出图片中出现的字符（数字或字母），"
                                         "不要解释、不要空格、不要标点。"},
                {"type": "image_url",
                 "image_url": {"url": f"data:image/png;base64,{b64}"}},
            ]}],
            "max_tokens": 300,
        }
        r = urllib.request.Request(
            self.cfg["gateway_url"], data=json.dumps(payload).encode(),
            headers={"Authorization": f"Bearer {self.cfg['gateway_key']}",
                     "Content-Type": "application/json"})
        with urllib.request.urlopen(r, timeout=60) as f:
            o = json.load(f)
        txt = (o["choices"][0]["message"]["content"] or "").strip()
        return re.sub(r"[^0-9A-Za-z]", "", txt)

    def _qw_search(self, kw: str) -> list:
        """搜索七味，返回与主源兼容的 items（id 带 qw: 前缀）"""
        try:
            if not self._qw_ensure():
                return []
            host = self._qw_host()
            body = self._qw_curl(
                f"{host}/vs/-------------.html?wd={urllib.parse.quote(kw)}",
                "/tmp/qw_search.html", timeout=25)
            if not body:
                return []
            h = body.decode("utf-8", "replace")
            out = []
            for blk in re.findall(r"<dl>.*?</dl>", h, re.S):
                mi = re.search(r"/mv/(\d+)\.html", blk)
                if not mi:
                    continue
                mp = re.search(r'<img[^>]*src="([^"]+)"', blk)
                mn = re.search(r"名称：\s*<strong><a[^>]*>([^<]+)</a>", blk)
                name = (mn.group(1).strip() if mn else "")
                name = re.sub(r"[(（]\d{4}[)）]\s*$", "", name).strip() or name
                out.append({
                    "id": f"qw:{mi.group(1)}",
                    "title": name,
                    "image": mp.group(1) if mp else "",
                    "pica": mp.group(1) if mp else "",
                    "years": (re.search(r"[(（](\d{4})[)）]", blk).group(1)
                              if re.search(r"[(（](\d{4})[)）]", blk) else ""),
                    "type": 0,
                    "_src": "qw",
                })
            out = out[:5]   # 详情页每部要 30s+，只取前 5 部
            logger.info(f"[qw] 搜索 {kw!r} → {len(out)} 部")
            return out
        except Exception as e:
            logger.warning(f"[qw] 搜索失败 {kw!r}: {type(e).__name__}: {e}")
            return []

    def _qw_detail(self, vid: str) -> dict:
        """抓七味详情页，转成与主源 getVideoDetail 兼容的结构"""
        qid = str(vid).split(":", 1)[-1]
        try:
            host = self._qw_host()
            body = self._qw_curl(f"{host}/mv/{qid}.html", "/tmp/qw_detail.html", timeout=30)
            if not body:
                return {}
            h = body.decode("utf-8", "replace")
            # 逐条解析磁力：发布名在 <a href="magnet:..." title="发布名">，
            # 体积通常写在名字尾部的 [4.72GB]；所在分组的画质标签
            # （中字1080P / 中字4K…）也一并记录，用户反馈过
            # 「磁力没有名字、缺各种信息」就是这里只取了 dn 参数导致的。
            seeds = []
            seen = set()
            for mm in re.finditer(
                    r'<a\s+href="(magnet:\?xt=urn:btih:[^"]+)"\s+title="([^"]*)"',
                    h):
                link = mm.group(1).replace("&amp;", "&")
                nm = (mm.group(2) or "").strip()
                key = re.search(r"btih:([0-9A-Za-z]+)", link)
                key = key.group(1).upper() if key else link
                if key in seen:
                    continue
                seen.add(key)
                if not nm:
                    m_dn = re.search(r"[&?]dn=([^&]*)", link)
                    nm = urllib.parse.unquote(m_dn.group(1)).strip() if m_dn else ""
                # 体积单位 B 可省略（实测站点有 [1.78G] [850M] [4.72GB] 多种写法）
                m_sz = re.search(r"[\[(]([0-9]+(?:\.[0-9]+)?\s*[KMGT](?:i?B)?)[\])]", nm, re.I)
                seeds.append({"zname": nm or f"磁力 {len(seeds)+1}",
                              "zlink": link,
                              "zsize": m_sz.group(1).replace(" ", "") if m_sz else "",
                              "ezt": ""})
            # 网盘：按分组标签分类（115网盘/百度网盘/夸克网盘…），
            # seed_name 用真实分组名；发送侧会再按域名过滤只留真 115
            pans = []
            _pan_sec = re.finditer(
                r'>\s*(115网盘|百度网盘|夸克网盘|阿里网盘|UC网盘|迅雷网盘|天翼网盘)\s*<'
                r'([\s\S]{0,3000}?)(?=>\s*(?:115网盘|百度网盘|夸克网盘|阿里网盘|UC网盘|迅雷网盘|天翼网盘)\s*<|$)',
                h)
            for _pm in _pan_sec:
                _label = _pm.group(1)
                for _u in re.findall(r'href="(https?://[^"]+)"', _pm.group(2)):
                    _u = _u.replace("&amp;", "&")
                    if re.search(r"magnet:|ed2k:", _u):
                        continue
                    pans.append({"seed_name": _label, "link": _u})
            yr = re.search(r"[(（](\d{4})[)）]", h)
            sc = re.search(r"豆瓣\s*([0-9.]+)", h) or re.search(r"IMDB\s*([0-9.]+)", h)
            # 简介在「剧集介绍」区块里；不能直接取"剧情介绍"——那会命中 <title>。
            # 做法：定位区块后，取里面第一段足够长、且不像导航文字的中文。
            intro_txt = ""
            _blk = re.search(r"(?:剧集介绍|剧情介绍|影片介绍|内容简介)(.{0,4000})", h, re.S)
            def _looks_code(t: str) -> bool:
                """代码样文本（var maccms={...} 之类）不是简介"""
                if re.search(r"var\s|function\s|maccms|\{\s*['\"]|;</|=>", t):
                    return True
                # 中文字符占比过低（<40%）的也当代码/噪音丢弃
                _cn = len(re.findall(r"[\u4e00-\u9fff]", t))
                return _cn < max(8, int(len(t) * 0.4))
            if _blk:
                for _cand in re.findall(r">([^<>]{25,800})<", _blk.group(1)):
                    _c = _cand.strip()
                    if re.search(r"迅雷下载|在线观看|七味|展开全部|免责声明", _c):
                        continue
                    if _looks_code(_c):
                        continue
                    intro_txt = _c
                    break
            # 兜底：区块没抓到简介时，取 <meta name="description">
            # （真简介常在这里，前缀是「XX剧情:」要去掉）
            if not intro_txt:
                _md = re.search(r'<meta name="description" content="([^"]*)"', h)
                if _md:
                    _c = re.sub(r"^.*?剧情[:：]", "", _md.group(1).strip())
                    if len(_c) >= 15 and not _looks_code(_c):
                        intro_txt = _c
            cls = re.search(r"类型[：:]\s*(?:<[^>]*>\s*)*([^<]{2,60})", h)
            area = re.search(r"地区[：:]\s*(?:<[^>]*>\s*)*([^<]{2,30})", h)
            lang = re.search(r"语言[：:]\s*(?:<[^>]*>\s*)*([^<]{2,30})", h)
            is_ser = bool(re.search(r"第\s*\d+\s*集|全\s*\d+\s*集|更新至", h[:20000]))
            # 海报：详情页头部第一张 vvmp4 上传图就是本片海报
            # （后面的 vvmp4 图是底部推荐位，不能取）
            _img = ""
            _im = re.search(
                r'<img[^>]+src="(https://[^"]*vvmp4\.com/upload/[^"]+)"',
                h[:60000])
            if _im:
                _img = _im.group(1).replace("&amp;", "&")
            return {
                "class": cls.group(1).strip() if cls else "",
                "production_area": area.group(1).strip() if area else "",
                "language": lang.group(1).strip() if lang else "",
                "release": yr.group(1) if yr else "",
                "years": yr.group(1) if yr else "",
                "doub_score": sc.group(1) if sc else "",
                "IMDB_score": "",
                "abstract": intro_txt,
                "type": 2 if is_ser else 1,
                "all_seeds": seeds,
                "movies_online_seed": {"115": pans},
                "image": _img,
            }
        except Exception as e:
            logger.warning(f"[qw] 详情失败 {vid}: {type(e).__name__}: {e}")
            return {}

    async def _qw_warm_loop(self):
        """后台预热七味验证码，让 session 一直有效。

        验证码识别要 30~60 秒，若只在用户求片时才过，第一条走备用源的求片
        会白等一分钟。这里定期续一次（_qw_ensure 内部有 30 分钟缓存，未过期
        会直接返回），用户侧就只剩搜索+详情的耗时。
        """
        await asyncio.sleep(120)      # 启动后缓一会儿，避开重启高峰
        while True:
            try:
                if self.cfg.get("qw_warm_enabled", True):
                    ok = await asyncio.to_thread(self._qw_ensure)
                    logger.info(f"[qw] 验证码预热 {'成功' if ok else '失败'}")
            except Exception as e:
                logger.warning(f"[qw] 预热异常: {type(e).__name__}: {e}")
            await asyncio.sleep(self._cfg_int("qw_warm_minutes", 25, 5) * 60)

    def _detail(self, vid):
        # 统一清理过期缓存（原先只在 main 分支清，local/bbd/pansou/qw
        # 会无限堆积导致内存持续增长）
        if len(self._detail_cache) > 800:
            _now = time.time()
            self._detail_cache = {
                k: v for k, v in self._detail_cache.items()
                if _now - v[0] < self._detail_ttl
            }
        # 百宝袋磁力搜结果：on_message 搜完会把磁力直接塞进 _bbd_seeds_cache，
        # _detail 直接取用，避免二次请求（磁力搜一次约 2-5 秒）。
        if isinstance(vid, str) and vid.startswith("bbd:"):
            cached = self._detail_cache.get(str(vid))
            if cached and time.time() - cached[0] < self._detail_ttl:
                return cached[1]
            kw = vid[4:]
            seeds = self._bbd_get(kw) or self._bbd_magnet_search(kw)
            if not seeds:
                return {}
            data = {"class": "", "production_area": "", "language": "",
                    "release": "", "years": "", "doub_score": "",
                    "IMDB_score": "",
                    "abstract": "（磁力聚合结果，来自 百宝袋引擎）",
                    "type": 0, "all_seeds": seeds[:200],
                    "movies_online_seed": {"115": []}, "image": ""}
            self._detail_cache[str(vid)] = (time.time(), data)
            return data
        # 盘搜结果
        if isinstance(vid, str) and vid.startswith("pansou:"):
            cached = self._detail_cache.get(str(vid))
            if cached and time.time() - cached[0] < self._detail_ttl:
                return cached[1]
            data = self._pansou_detail(vid[7:])
            if data:
                self._detail_cache[str(vid)] = (time.time(), data)
            return data
        # 本地库结果
        if isinstance(vid, str) and vid.startswith("local:"):
            cached = self._detail_cache.get(str(vid))
            if cached and time.time() - cached[0] < self._detail_ttl:
                return cached[1]
            data = self._local_detail(vid)
            if data:
                self._detail_cache[str(vid)] = (time.time(), data)
            return data
        # 七味结果走自己的解析（备用源）
        if isinstance(vid, str) and vid.startswith("qw:"):
            cached = self._detail_cache.get(str(vid))
            if cached and time.time() - cached[0] < self._detail_ttl:
                return cached[1]
            data = self._qw_detail(vid)
            if data:
                self._detail_cache[str(vid)] = (time.time(), data)
            return data
        if len(self._detail_cache) > 800:
            now_ts = time.time()
            self._detail_cache = {
                k: v for k, v in self._detail_cache.items()
                if now_ts - v[0] < self._detail_ttl
            }
        cached = self._detail_cache.get(str(vid))
        if cached and time.time() - cached[0] < self._detail_ttl:
            return cached[1]
        for attempt in range(3):
            try:
                self._ensure()
                d = self._api("getVideoDetail", {"id": vid})
                data = d.get("data") or {}
                # 登录态失效时站点返回 need_login/need_view_verify，此时拿不到
                # 任何种子（表现为「有资源但无链接」）。自动重建会话后重试，
                # 否则会一直静默失败（14:36 求凡人修仙传就踩过）。
                if data and (data.get("need_login") or data.get("need_password")):
                    # 真掉线（token 失效）→ 重登后重试
                    logger.info(f"[resource] 详情需登录（真掉线），重新登录 id={vid}")
                    try:
                        self._ensure(force=True)
                    except Exception as ee:
                        logger.warning(f"[resource] 重新登录失败: {type(ee).__name__}")
                    if attempt < 2:
                        time.sleep(1)
                        continue
                if data and data.get("need_view_verify"):
                    # 该域名的查看额度（view_limit=50）用完 → 换下一个镜像。
                    # 各域名独立记账，新域名有全新额度（等效扩容 N 倍）。
                    logger.info(f"[resource] 当前域名查看额度用完，切换镜像 id={vid}")
                    self._mark_host_bad(900)
                    self._rotate_host("view 额度用完")
                    if attempt < 2:
                        time.sleep(1)
                        continue
                if data:
                    self._detail_cache[str(vid)] = (time.time(), data)
                # 并发抓取时每个 worker 都 sleep 会拖慢整批；改由全局节流器统一限速
                self._throttle_detail()
                return data
            except Exception as e:
                logger.warning(
                    f"[resource] 取详情失败 id={vid}（第{attempt+1}次）: "
                    f"{type(e).__name__}: {e}"
                )
                time.sleep(2)
        return {}
    @staticmethod
    def _seed_key(sd: dict) -> str:
        return str(sd.get("id") or sd.get("zlink") or sd.get("zname") or "")

    # ---------- 季/集解析 ----------
    CN_NUM = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7,
              "八": 8, "九": 9, "十": 10, "十一": 11, "十二": 12, "十三": 13,
              "十四": 14, "十五": 15, "十六": 16, "十七": 17, "十八": 18,
              "十九": 19, "二十": 20}

    @classmethod
    def _num(cls, s: str) -> int | None:
        if not s:
            return None
        if s.isdigit():
            return int(s)
        if s in cls.CN_NUM:
            return cls.CN_NUM[s]
        # 二十一 ~ 九十九
        if s.startswith("二十") or s.startswith("三十"):
            base = 20 if s.startswith("二十") else 30
            rest = s[2:]
            return base + (cls.CN_NUM.get(rest, 0) if rest else 0)
        return None

    @classmethod
    def _parse_cond(cls, query: str):
        """从搜索词里抽季/集条件：第2季 / S02 / 第15集 / S02E10 / 全部"""
        q = query or ""
        want_all = bool(re.search(r"全部|全集|全季|所有", q))
        # "1-8季 / 第1－2季" 属于区间描述，不当作"指定某一季"
        has_range = bool(re.search(r"\d+\s*[-~—－–]\s*\d+\s*季", q))
        season = episode = None
        m = re.search(r"[Ss](\d{1,2})\s*[Ee](\d{1,4})", q)
        if m:
            season, episode = int(m.group(1)), int(m.group(2))
        if season is None and not has_range:
            m = re.search(r"第\s*([0-9一二三四五六七八九十]{1,3})\s*季", q)
            if m:
                season = cls._num(m.group(1))
        if season is None:
            # 不用 \b：中文紧邻 S02 时 \b 不成立（"遮天S02" 会漏解析）
            m = re.search(r"(?<![A-Za-z0-9])[Ss](\d{1,2})(?!\d)", q)
            if m:
                season = int(m.group(1))
        if episode is None:
            m = re.search(r"第\s*([0-9一二三四五六七八九十]{1,4})\s*[集话話期]", q)
            if m:
                episode = cls._num(m.group(1))
        if episode is None:
            m = re.search(r"\b[Ee][Pp]?\s*(\d{1,4})\b", q)
            if m:
                episode = int(m.group(1))
        if episode is None and not re.search(r"\d+\s*[-~—－–]\s*\d+\s*[集话話]", q):
            # 裸写的集数："243集" / "吞噬星空243集"
            # 排除：陈述句（共243集）、超大数字（2023集）
            m = re.search(r"(?<![\dA-Za-z共全])(\d{1,4})\s*[集话話]", q)
            if m:
                n = int(m.group(1))
                if n <= 1500:
                    episode = n
        return season, episode, want_all

    @classmethod
    def _seed_se(cls, name: str):
        """从种子文件名里抽 (季, 集)

        兼容站点各种写法：S01E06 / S01.E06 / EP06 / E06 / 第6集 / 更新至06集。
        只认带明确前缀的，避免把年份、分辨率（2026.2160p）当成集数。
        """
        n = name or ""
        m = re.search(r"[Ss](\d{1,2})\s*[.\-_\s]?\s*[Ee](\d{1,4})(?!\d)", n)
        if m:
            return int(m.group(1)), int(m.group(2))
        s_ = e_ = None
        m = re.search(r"第\s*([0-9一二三四五六七八九十]{1,3})\s*季", n)
        if m:
            s_ = cls._num(m.group(1))
        m = re.search(r"第\s*([0-9一二三四五六七八九十]{1,4})\s*[集话話期]", n)
        if m:
            e_ = cls._num(m.group(1))
        if e_ is None:
            # EP196 / E196 / Ep.196
            m = re.search(r"(?<![A-Za-z])[Ee][Pp]?\s*[.\-_]?\s*(\d{1,4})(?!\d)", n)
            if m and 0 < int(m.group(1)) <= 2000:
                e_ = int(m.group(1))
        if e_ is None:
            # 更新至196集 / 更新到196
            m = re.search(r"更新[至于到]\s*(\d{1,4})", n)
            if m and 0 < int(m.group(1)) <= 2000:
                e_ = int(m.group(1))
        m = re.search(r"(?<![A-Za-z0-9])S(\d{1,2})(?!\d)", n)
        if s_ is None and m:
            s_ = int(m.group(1))
        return s_, e_

    def _warm_magnets_bg(self, pending: list):
        """后台线程预热磁力缓存：把本轮没解析的 down 慢慢解析进缓存。

        走同一套全局配额（_down_quota_ok），配额用尽就停下，不跟即时推送抢。
        用户下次求同片时全部命中缓存，秒出。
        """
        if not pending:
            return
        if getattr(self, "_warm_running", False):
            logger.info("[resource] 预热线程已在跑，跳过本次")
            return
        # 置位必须在 start() 之前：若放在 _worker 内部，从「判断」到
        # 「线程真正跑起来」之间有一个窗口，并发调用会双启动。
        self._warm_running = True

        def _worker():
            ok = 0
            try:
                for _id, _dn in pending[:200]:
                    if not _dn:
                        continue
                    if not self._down_quota_ok(1, "warm"):
                        logger.info("[resource] 预热配额用尽（只吃剩余额度），暂停（下次再续）")
                        break
                    try:
                        if self._live_down_magnet(_dn, cache_key=_id,
                                                  priority="warm"):
                            ok += 1
                    except Exception:
                        continue
                    time.sleep(0.4)      # 温柔一点，避免触发站点限流
            finally:
                try:
                    self._flush_down_cache()
                except Exception:
                    pass
                self._warm_running = False
                logger.info(f"[resource] 后台预热完成 {ok}/{len(pending)} 条")

        try:
            threading.Thread(target=_worker, daemon=True,
                             name="magnet-warm").start()
        except Exception as e:
            # 线程创建失败必须复位，否则 _warm_running 永久为 True，
            # 后续所有预热请求都会被「已在跑」挡掉
            self._warm_running = False
            logger.warning(f"[resource] 预热线程启动失败: {type(e).__name__}: {e}")

    @staticmethod
    def _host_in(host: str, *domains: str) -> bool:
        """判断 host 是否属于给定域名（含其子域）。

        不能用 endswith 裸判：`"evil115.com".endswith("115.com")` 为 True，
        会把恶意域误判成 115。必须「完全相等」或「以 .域名 结尾」。
        """
        h = (host or "").lower().strip(".")
        for d in domains:
            d = d.lower()
            if h == d or h.endswith("." + d):
                return True
        return False

    @classmethod
    def _pan_kind(cls, url: str) -> str:
        """按链接域名判断真实网盘类型。

        不能信 movies_online_seed 的 key 名：站点把光鸭云盘
        （guangyapan.com）的链接放在了 "115" 这个 key 下，照 key 发会把
        光鸭标成【115】（用户反馈过）。
        """
        u = (url or "").lower()
        try:
            host = urllib.parse.urlparse(u).netloc.split(":")[0]
        except Exception:
            host = ""
        if cls._host_in(host, "115.com", "115cdn.com"):
            return "115"
        if cls._host_in(host, "guangyapan.com"):
            return "光鸭"
        if cls._host_in(host, "quark.cn"):
            return "夸克"
        if cls._host_in(host, "baidu.com"):
            return "百度"
        if cls._host_in(host, "uc.cn"):
            return "UC"
        # 123 网盘有多个正式域名，全部走 _host_in 精确匹配
        # （原先 any(x in host) 会让 "evil123pan.com" 之类误判成 123）
        if cls._host_in(host, "123pan.com", "123912.com", "123865.com",
                        "123684.com", "12371.cn", "123pan.cn"):
            return "123"
        if cls._host_in(host, "aliyundrive.com", "alipan.com"):
            return "阿里"
        if cls._host_in(host, "cloud.189.cn", "tianyi.189.cn"):
            return "天翼"
        if cls._host_in(host, "xunlei.com", "xunlei.cn"):
            return "迅雷"
        if cls._host_in(host, "pikpak.me", "pikpak.com", "mypikpak.com"):
            return "PikPak"
        return "其他"

    def _select_seeds(self, detail: dict, cond, fallback: bool = True, year=None):
        """返回该资源的全部种子（不做任何季/集/数量/时间裁剪）

        用户要求：直接全量发送，不按「第X季/第X集」筛选，也不按
        series_limit / recent_days 限制数量或时间。
        cond / fallback 参数保留只为兼容调用方签名。
        """
        seeds = list(detail.get("all_seeds") or [])
        is_series = detail.get("type") == 2 or bool(detail.get("episodes"))
        # 站点改版后 all_seeds 里的 zlink 恒为空，真实链接在 down 字段
        # （返回 .torrent，解析 info_hash 得磁力）。不补全的话子集里
        # 只有空链接，表现为「发了但什么都没有」。缓存 + 触发限制自动
        # 重建会话，所以同一资源只解析一次。
        if seeds and not any((sd.get("zlink") or "").strip() for sd in seeds):
            # 站点限制「连续 50 次下载」要人机验证，69 条种子全量解析会
            # 直接打满配额（约 40 秒）并连带即时推送停摆。
            # 单次求片上限 30 条，其余留给下一轮（有磁盘缓存，复求很快）。
            # 并发解析（默认 6 线程）：串行实测 0.46s/条，300 条要 140 秒；
            # 6 并发提速 5.2x，300 条约 27 秒。上限从 15 提到 100，配合
            # recordMagnetView + down 两个独立配额池恢复「一次发几百条」。
            _MAX_RESOLVE = int(self.cfg.get("resolve_magnets_per_search", 0) or 0)
            _UNLIMITED = _MAX_RESOLVE <= 0        # 0/负数 = 全量不限
            _cache_now = getattr(self, "_down_cache_mem", {}) or {}
            fixed, _todo = [], []
            for sd in seeds:
                _zl = (sd.get("zlink") or "").strip()
                if not _zl:
                    _ck0 = str(sd.get("id") or "")
                    _cached = _cache_now.get(_ck0)
                    if _cached:
                        _zl = _cached            # 缓存命中：不占配额、不占线程
                    elif not (sd.get("down") or ""):
                        continue
                if _zl:
                    fixed.append({**sd, "zlink": _zl})
                else:
                    _todo.append(sd)
            n = 0
            _todo_all = len(_todo)          # 记录尝试前的总数
            if _todo:
                if not _UNLIMITED and len(_todo) > _MAX_RESOLVE:
                    _todo = _todo[:_MAX_RESOLVE]
                def _one(sd):
                    try:
                        return self._live_down_magnet(
                            sd.get("down") or "",
                            cache_key=str(sd.get("id") or ""),
                            priority="search")
                    except Exception:
                        return ""
                from concurrent.futures import ThreadPoolExecutor
                _workers = max(1, min(int(self.cfg.get("resolve_workers", 10) or 10), 16))
                with ThreadPoolExecutor(max_workers=_workers) as _ex:
                    for sd, _zl in zip(_todo, _ex.map(_one, _todo)):
                        if _zl:
                            n += 1
                            fixed.append({**sd, "zlink": _zl})
            # skipped = 真正没解析成功的条数（含超上限被截断 + 配额不足失败）
            skipped = max(0, _todo_all - n) if _todo_all else 0
            if n:
                logger.info(f"[resource] 补全 {n} 条磁力（原本 zlink 全空）")
            if skipped:
                # 记下未解析的 down，交给后台线程预热（用户下次求同片时走缓存秒出）
                _pending = [(str(sd.get("id") or ""), sd.get("down") or "")
                            for sd in seeds
                            if not (sd.get("zlink") or "").strip() and sd.get("down")]
                self._last_unresolved = skipped
                if _pending:
                    self._warm_magnets_bg(_pending)
                logger.info(f"[resource] 本轮跳过 {skipped} 条磁力解析（超单次上限 "
                            f"{_MAX_RESOLVE}，已交后台预热）")
            else:
                self._last_unresolved = 0
            seeds = fixed
        # 指定了上映年份：年份不符的资源直接排除（没有 years 字段的不排除）
        if year and not fallback:
            _dy = str(detail.get("years") or "").strip()
            if _dy and _dy != str(year):
                return [], False, is_series
        return seeds, False, is_series
    @staticmethod
    def _target_ids(target):
        """target = ("group", 群号) 或 ("private", QQ号)"""
        kind, tid = target
        return kind, int(tid)

    def _send_forward(self, target, payload: dict):
        kind, tid = self._target_ids(target)
        body = dict(payload)
        action = "send_group_forward_msg"
        if kind == "group":
            body["group_id"] = tid
        else:
            body["user_id"] = tid
            action = "send_private_forward_msg"
        url = f"{self.cfg['snowluma_http'].rstrip('/')}/{action}"
        req = urllib.request.Request(
            url, data=json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {self.cfg['onebot_token']}",
                     "Content-Type": "application/json"}, method="POST")
        last_err = ""
        # 私聊试发：失败要立刻回退群发，不重试、不等待
        tries = 1 if kind == "private" else 3
        for attempt in range(tries):
            try:
                with urllib.request.urlopen(req, timeout=40 if kind == "group" else 12) as r:
                    out = json.load(r)
                if out.get("status") == "ok":
                    return out.get("data") or {}
                last_err = str(out.get("wording") or out)[:120]
                if kind == "private" and ("result=16" in last_err or "好友" in last_err):
                    return None
            except Exception as e:
                last_err = f"{type(e).__name__}: {e}"
            logger.warning(f"[resource] 合并转发失败（第{attempt+1}次）: {last_err}")
            if "result=120" in last_err:
                try:
                    self._notice(f"perm:{self._target_gid(target)}",
                                 f"⚠️群 {self._target_gid(target)} 发送被拒（result=120）\n"
                                 f"可能是禁言或发言权限受限，请检查该群设置")
                except Exception:
                    logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                    pass
            if kind == "group":
                time.sleep(2 * (attempt + 1))
        return None

    def _send_at_text(self, gid: str, uid: str, text: str):
        """发一条带 @求片人 的群消息，返回 message_id"""
        try:
            url = f"{self.cfg['snowluma_http'].rstrip('/')}/send_group_msg"
            payload = {"group_id": int(gid) if str(gid).isdigit() else gid,
                       "message": [
                           {"type": "at", "data": {"qq": str(uid)}},
                           {"type": "text", "data": {"text": " " + text}},
                       ]}
            req = urllib.request.Request(
                url, data=json.dumps(payload).encode(),
                headers={"Authorization": f"Bearer {self.cfg['onebot_token']}",
                         "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=20) as r:
                out = json.load(r)
            if out.get("status") == "ok":
                return (out.get("data") or {}).get("message_id")
        except Exception as e:
            logger.warning(f"[resource] @提示发送失败: {type(e).__name__}")
        return None

    def _shared_entries(self, kw: str) -> list:
        """按求片关键词查本地收录库，返回匹配到的 (名称, 链接列表)"""
        if not self.cfg.get("share_search_enabled", True):
            return []
        try:
            with open(self.SHARES_PATH, encoding="utf-8") as f:
                db = json.load(f) or {}
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            return []
        q = self._share_key(kw)
        if not q:
            return []
        out = []
        for name, rec in (db.get("shares") or {}).items():
            k = rec.get("key") or self._share_key(name)
            # 双向包含，兼容「书剑恩仇录」↔「赵文卓版书剑恩仇录」
            if q == k or (len(q) >= 2 and (q in k or k in q)):
                links = [x for x in (rec.get("links") or []) if x.get("u")]
                if links:
                    out.append((name, links))
        return out[:5]

    def _send_shared(self, kw: str, target, uid: str, self_id: str) -> bool:
        """收录库有匹配 → 发一个独立合集（跟随投递方式，不再额外 @）"""
        entries = self._shared_entries(kw)
        if not entries:
            return False
        outer = []
        for name, links in entries:
            inner = [{"type": "node", "data": {
                "name": "简介", "uin": str(self_id),
                "content": [{"type": "text", "data": {
                    "text": f"群内收录·{name}\n共 {len(links)} 条链接"}}]}}]
            for x in links:
                body = f"【{'115' if '115' in x['u'] or 'anxia' in x['u'] else '磁力'}】{x['u']}"
                inner.append({"type": "node", "data": {
                    "name": (x.get("gid") or "收录")[:24], "uin": str(self_id),
                    "content": [{"type": "text", "data": {"text": body}}]}})
            outer.append({"type": "node", "data": {
                "name": f"收录·{name}"[:24], "uin": str(self_id), "content": inner}})
        if not outer:
            return False
        # 私聊优先（能私聊就一起私聊，不额外 @）；否则群里发
        dest = ("private", uid) if self._private_ok(uid) else target
        try:
            data = self._send_forward(dest, {"messages": outer})
            mid = (data or {}).get("message_id") if isinstance(data, dict) else data
            if mid and dest[0] == "group":
                self._queue_recall(self._target_gid(target), mid)
            logger.info(f"[resource] 收录合集已发：{kw} / {len(entries)} 部 / {dest[0]}")
            return bool(mid)
        except Exception as e:
            logger.warning(f"[resource] 收录合集发送失败: {type(e).__name__}: {e}")
            return False

    def _deliver(self, target, uid: str, items: list, cond, self_id: str,
                 kw: str, group_hint: bool = True) -> tuple:
        """求片结果投递。

        用户要求（2026-11-08）：
        - 求完片不再 @ 任何人（不发「资源发在群里啦」这类提示）
        - 不再附带「使用方法是 /help」的说明
        - 取消 100 秒撤回（recall_after_sec=0 时不排撤回）
        所以这里只发资源本体，不带任何附加提示。
        """
        gid = self._target_gid(target)
        if self._private_ok(uid):
            try:
                sent, mids, hint, _hc = self._send_search(
                    ("private", uid), items, cond, self_id, f"私:{kw}")
                if sent:
                    logger.info(f"[resource] 已私聊投递给 {uid}")
                    return sent, list(mids or []), hint, True
            except Exception as e:
                logger.warning(f"[resource] 私聊投递失败，回退群发: {type(e).__name__}: {e}")
        sent, mids, hint, _hc = self._send_search(target, items, cond, self_id, f"搜:{kw}")
        return sent, list(mids or []), hint, False

    def _is_friend(self, uid: str) -> bool:
        """判断能否私聊：QQ 只允许给好友发临时会话之外必须好友"""
        try:
            cache = getattr(self, "_friend_cache", None)
            if cache and time.time() - cache[0] < 600:
                return str(uid) in cache[1]
            r = self._ob("get_friend_list", {})
            ids = {str(x.get("user_id")) for x in (r.get("data") or [])}
            self._friend_cache = (time.time(), ids)
            return str(uid) in ids
        except Exception:
            return False

    def _private_ok(self, uid: str) -> bool:
        """不预判好友：直接尝试私聊发送，由实际结果决定是否回退群发"""
        return bool(self.cfg.get("private_delivery_enabled", True))

    def _send_text(self, target, text: str):
        kind, tid = self._target_ids(target)
        if kind == "group":
            url = f"{self.cfg['snowluma_http'].rstrip('/')}/send_group_msg"
            payload = {"group_id": tid,
                       "message": [{"type": "text", "data": {"text": text}}]}
        else:
            url = f"{self.cfg['snowluma_http'].rstrip('/')}/send_private_msg"
            payload = {"user_id": tid,
                       "message": [{"type": "text", "data": {"text": text}}]}
        req = urllib.request.Request(
            url, data=json.dumps(payload).encode(),
            headers={"Authorization": f"Bearer {self.cfg['onebot_token']}",
                     "Content-Type": "application/json"}, method="POST")
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=20) as r:
                    out = json.load(r)
                if out.get("status") == "ok":
                    return (out.get("data") or {}).get("message_id")
            except Exception as e:
                logger.warning(f"[resource] 提示消息发送失败（第{attempt+1}次）: {e}")
            time.sleep(2 * (attempt + 1))
        return None
    @staticmethod
    def _target_gid(target) -> str:
        """把 ('group','123') 规范成 '123'，避免往存档里写元组字符串"""
        try:
            kind, tid = target
            return str(tid)
        except Exception:
            return str(target)

    async def _say(self, event, target, text: str) -> bool:
        """发提示消息；能拿到 message_id 就排撤回，返回 False；否则让调用方普通回复"""
        try:
            if target:
                mid = await asyncio.to_thread(self._send_text, target, text)
                if mid:
                    asyncio.create_task(self._recall_later(self._target_gid(target), mid))
                    return False
        except Exception as e:
            logger.warning(f"[resource] 提示发送失败: {e}")
        return True

    async def _recall_later(self, gid: str, mid, delay: float | None = None):
        # 同上：配置为 0 就永不撤回（求片资源、提示、/help 回复全部保留）
        if self._cfg_int("recall_after_sec", 0, 0) <= 0:
            return
        try:
            wait = float(delay) if delay is not None else self._cfg_int("recall_after_sec", 100, 1)
        except (TypeError, ValueError):
            wait = 100
        with _STATE_LOCK:
            self._pending[str(mid)] = {"gid": str(gid), "due": time.time() + wait}
        self._save_pending()
        await asyncio.sleep(wait)
        ok = False
        for attempt in range(3):
            # 网络调用放线程，避免阻塞事件循环（撤回重试累计可达 20s+）
            def _do_delete():
                url = f"{self.cfg['snowluma_http'].rstrip('/')}/delete_msg"
                req = urllib.request.Request(
                    url, data=json.dumps({"message_id": mid}).encode(),
                    headers={"Authorization": f"Bearer {self.cfg['onebot_token']}",
                             "Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=20) as r:
                    return json.load(r)
            try:
                out = await asyncio.to_thread(_do_delete)
                logger.info(f"[resource] 撤回消息 {mid}: {out.get('status')}")
                ok = out.get("status") == "ok"
                if ok:
                    self._bump("recall")
                    break
                # QQ 超时/无权限类失败：重试也没用（普通成员 120 秒、
                # 管理员也有上限），直接放弃并清掉待撤回记录，避免永久重试
                rc = out.get("retcode")
                _msg = str(out.get("message") or out.get("wording") or "")
                if rc in (100, 102, 103, 104, 1200) or "超时" in _msg or "权限" in _msg:
                    logger.info(f"[resource] 撤回超时限/无权限，放弃 {mid}（retcode={rc}）")
                    ok = True      # 视为已处理，不保留补撤
                    break
            except Exception as e:
                logger.warning(f"[resource] 撤回失败 {mid}（第{attempt+1}次）: {e}")
            await asyncio.sleep(3 * (attempt + 1))
        # 只有撤回成功才从待撤回队列移除，失败保留待下次重启补撤
        if ok:
            with _STATE_LOCK:
                self._pending.pop(str(mid), None)
            self._save_pending()
        else:
            logger.warning(f"[resource] 撤回多次失败，保留待撤回记录: {mid}")

    # ---------- 每日汇总 ----------
    def _load_stats(self) -> dict:
        p = self.STATS_PATH
        today = time.strftime("%Y-%m-%d")
        try:
            with open(p, encoding="utf-8") as f:
                d = json.load(f)
        except Exception:
            d = {}
        if d.get("date") != today:          # 跨天重置日计数（周计数保留）
            d = {"date": today, "push": 0, "push_fail": 0,
                 "search": 0, "search_hit": 0, "recall": 0,
                 "digest_sent": d.get("digest_sent", ""),
                 "week_start": d.get("week_start", today),
                 "week": d.get("week", {k: 0 for k in
                                        ("push","push_fail","search","search_hit","recall")}),
                 "week_sent": d.get("week_sent", "")}
        d.setdefault("week_start", today)
        d.setdefault("week", {k: 0 for k in
                              ("push","push_fail","search","search_hit","recall")})
        d.setdefault("week_sent", "")
        return d

    STATS_PATH = "/AstrBot/data/resource_search/stats.json"

    def _save_stats(self):
        try:
            with _STATE_LOCK:
                data = json.dumps(self._stats, ensure_ascii=False)
            tmp = f"{self.STATS_PATH}.{threading.get_ident()}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(data)
            os.replace(tmp, self.STATS_PATH)     # 原子替换，避免写坏
        except Exception as e:
            logger.warning(f"[resource] 保存统计失败: {e}")

    def _bump(self, key: str, n: int = 1):
        st = getattr(self, "_stats", None)
        today = time.strftime("%Y-%m-%d")
        if st is None or st.get("date") != today:
            st = self._stats = self._load_stats()   # 跨天自动重置
        with _STATE_LOCK:
            st[key] = int(st.get(key, 0)) + n
            wk = st.setdefault("week", {})
            wk[key] = int(wk.get(key, 0)) + n
        self._save_stats()

    def _digest_text(self) -> str:
        st = self._stats
        return (f"📊 {st['date']} 运行小结\n"
                f"推送：{st['push']} 条链接（失败 {st['push_fail']} 次）\n"
                f"求片：{st['search']} 次（有结果 {st['search_hit']} 次）\n"
                f"撤回：{st['recall']} 条")

    def _weekly_text(self) -> str:
        st = self._stats
        wk = st.get("week") or {}
        return (f"📈 本周运行小结（{st.get('week_start')} 起）\n"
                f"推送：{wk.get('push',0)} 条链接（失败 {wk.get('push_fail',0)} 次）\n"
                f"求片：{wk.get('search',0)} 次（有结果 {wk.get('search_hit',0)} 次）\n"
                f"撤回：{wk.get('recall',0)} 条")

    async def _digest_loop(self):
        await asyncio.sleep(60)
        while True:
            try:
                # 自己也能感知配置变化（否则只有 live/push 触发时才热加载，
                # 关掉 digest_enabled 后要等别的循环先跑一轮才生效）
                self._maybe_reload_cfg()
                if self.cfg.get("digest_enabled", True):
                    # 每轮按真实日期重载：跨天后 _load_stats 会重置日计数，
                    # 一直用启动时的缓存会把上次有活动日的旧数字每天重发。
                    st = self._stats = self._load_stats()
                    today = time.strftime("%Y-%m-%d")
                    qq = str(self.cfg.get("alert_qq") or "")

                    # ---- 每日汇总 ----
                    if (qq and st.get("digest_sent") != today
                            and int(time.strftime("%H")) >= self._cfg_int("digest_hour", 9, 0)
                            and (st.get("push") or st.get("search"))):
                        await asyncio.to_thread(self._send_text, ("private", qq),
                                                self._digest_text())
                        st["digest_sent"] = today
                        self._save_stats()
                        logger.info("[resource] 每日汇总已发送")

                    # ---- 周报：满 7 天发一次 ----
                    try:
                        from datetime import datetime as _dt
                        start = _dt.strptime(st.get("week_start", ""), "%Y-%m-%d").date()
                        days = (_dt.now().date() - start).days
                    except Exception:
                        days = 0
                        st["week_start"] = today
                    wk = st.get("week") or {}
                    week_active = any(wk.get(k) for k in ("push", "search", "recall"))
                    if days >= 7 and qq and week_active and st.get("week_sent") != st.get("week_start"):
                        await asyncio.to_thread(self._send_text, ("private", qq),
                                                self._weekly_text())
                        st["week_sent"] = st.get("week_start")
                        st["week_start"] = today
                        st["week"] = {k: 0 for k in
                                      ("push", "push_fail", "search", "search_hit", "recall")}
                        self._save_stats()
                        logger.info("[resource] 周报已发送并重置周计数")
                    elif days >= 7:
                        # 本周无活动：静默重置，不发空报告
                        st["week_start"] = today
                        st["week"] = {k: 0 for k in
                                      ("push", "push_fail", "search", "search_hit", "recall")}
                        self._save_stats()
            except Exception as e:
                logger.warning(f"[resource] 汇总任务异常: {e}")
            await asyncio.sleep(600)

    @filter.on_astrbot_loaded()
    async def _start_digest(self):
        issues = getattr(self, "_cfg_issues", None)
        if issues:
            try:
                self._alert("⚠️配置项类型异常已回落默认值：\n" + "\n".join(issues[:5]))
            except Exception:
                logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                pass
        st = self._stats = self._load_stats()
        logger.info(f"[resource] 统计已加载 {st}")
        global _DIGEST_TASK, _LIVE_TASK, _QW_WARM_TASK
        # 七味验证码预热：进程级单例（备用源 session 常有效）
        if _QW_WARM_TASK is None or _QW_WARM_TASK.done():
            _QW_WARM_TASK = asyncio.create_task(self._qw_warm_loop())
            logger.info("[qw] 验证码预热已启动")
        if _DIGEST_TASK is None or _DIGEST_TASK.done():
            _DIGEST_TASK = asyncio.create_task(self._digest_loop())
        # 最新资源即时推送：进程级单例 + 常驻 loop（开关在 loop 内逐轮判断）
        if _LIVE_TASK is None or _LIVE_TASK.done():
            _LIVE_TASK = asyncio.create_task(self._live_loop())
            global _QW_LIVE_TASK
            try:
                _QW_LIVE_TASK
            except NameError:
                _QW_LIVE_TASK = None
            if _QW_LIVE_TASK is None or _QW_LIVE_TASK.done():
                _QW_LIVE_TASK = asyncio.create_task(self._qw_live_loop())
                logger.info("[qwlive] 七味即时推送轮询已启动")
            logger.info(f"[live] 即时推送轮询已启动：群 {self.cfg.get('live_push_group')}")
        # 全量向伙伴机器人提问（后台线程，进程级单例）
        if (self.cfg.get("partner_full_run", False) or self.cfg.get("partner_group_run", False)) \
                and not getattr(self, "_partner_started", False):
            self._partner_started = True
            threading.Thread(target=self._partner_full_run, daemon=True).start()
            logger.info("[partner] 全量提问任务已启动")

    NOTICE_PATH = "/AstrBot/data/resource_search/notices.json"

    def _notice(self, key: str, text: str, ttl: int = 86400):
        """外部依赖变化提醒：同一个 key 24 小时内只发一次"""
        if not self.cfg.get("alert_enabled", True):
            return
        qq = str(self.cfg.get("alert_qq") or "")
        if not qq:
            try:
                with open("/AstrBot/data/plugins/admin_console/config.json",
                          encoding="utf-8") as f:
                    qq = str(json.load(f).get("owner_qq") or "")
            except Exception:
                qq = ""
        if not qq:
            return
        now = time.time()
        try:
            with open(self.NOTICE_PATH, encoding="utf-8") as f:
                seen = json.load(f) or {}
        except Exception:
            seen = {}
        if now - float(seen.get(key) or 0) < ttl:
            return
        seen[key] = now
        try:
            tmp = f"{self.NOTICE_PATH}.{threading.get_ident()}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(seen, f)
            os.replace(tmp, self.NOTICE_PATH)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            pass
        # 用户要求：这类技术告警不要推送给主人，只写日志留痕。
        # 需要排查时看 docker logs 里的 [resource] 前缀即可。
        logger.warning(f"[resource] 外部变化提醒[{key}]: {text[:100]}")

    def _alert(self, text: str):
        """异常私聊告警，1 小时内只发一次"""
        if not self.cfg.get("alert_enabled", True):
            return
        qq = str(self.cfg.get("alert_qq") or "")
        if not qq:
            try:
                with open("/AstrBot/data/plugins/admin_console/config.json",
                          encoding="utf-8") as f:
                    qq = str(json.load(f).get("owner_qq") or "")
            except Exception:
                qq = ""
        if not qq:
            return
        now = time.time()
        state_path = "/AstrBot/data/resource_search/alert_state.json"
        last = 0.0
        try:
            with open(state_path, encoding="utf-8") as f:
                last = float(json.load(f).get("last") or 0)
        except Exception:
            last = getattr(self, "_last_alert_at", 0)
        if now - last < 3600:
            return
        self._last_alert_at = now
        try:
            with open(state_path, "w", encoding="utf-8") as f:
                json.dump({"last": now}, f)
        except Exception:
            logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
            pass
        # 用户要求：异常告警不发私聊，只写日志
        logger.error(f"[resource] 告警: {text[:160]}")

    def _self_id(self) -> str:
        if self._self_id_cache:
            return self._self_id_cache
        try:
            url = f"{self.cfg['snowluma_http'].rstrip('/')}/get_login_info"
            req = urllib.request.Request(
                url, data=b"{}",
                headers={"Authorization": f"Bearer {self.cfg['onebot_token']}",
                         "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=15) as r:
                d = json.load(r)
            self._self_id_cache = str((d.get("data") or {}).get("user_id") or "0")
        except Exception:
            self._self_id_cache = "0"
        return self._self_id_cache

    # ---------- 带图卡片 ----------
    def _link_text(self, sd: dict, kind: str) -> str:
        """求片用的纯文本链接消息：一条链接一条消息，不带图"""
        zname = sd.get("zname") or sd.get("seed_name") or ""
        size = sd.get("zsize") or sd.get("size") or "-"
        q = sd.get("zqxd") or "-"
        ezt = (sd.get("ezt") or sd.get("created_at") or "-")[:10]
        head = "【115】" if kind == "115" else "【磁力】"
        return f"{head}{zname}\n【{size}】{q} | {ezt}\n{sd.get('zlink') or sd.get('link') or ''}"

    @staticmethod
    def _meta_lines(src: dict) -> list:
        """导演/类型/制片/语言/上映，缺失的跳过"""
        def norm(v):
            v = str(v or "").strip()
            if not v or v in ("None", "null"):
                return ""
            return re.sub(r"\s*[,，/]\s*", " / ", v)

        out = []
        for key, label in (("director", "导演"), ("class", "类型"),
                           ("production_area", "制片"), ("language", "语言"),
                           ("release", "上映")):
            val = norm(src.get(key))
            if val:
                out.append(f"{label}：{val}")
        return out

    def _info_of(self, title: str) -> dict:
        """按片名查影片元信息（导演/类型/制片/语言/上映），缓存 6 小时"""
        cache = getattr(self, "_info_cache", None)
        if cache is None:
            cache = self._info_cache = {}
        hit = cache.get(title)
        if hit and time.time() - hit[0] < 21600:
            return hit[1]
        info = {}
        try:
            _used, items = self._search(title)
            target = None
            for it in items:
                if (it.get("title") or "") == title:
                    target = it
                    break
            if target is None and items:
                target = items[0]
            if target:
                det = self._detail(target["id"]) or {}
                for k in ("director", "class", "production_area", "language", "release"):
                    info[k] = det.get(k) or target.get(k) or ""
        except Exception as e:
            logger.warning(f"[resource] 查询片名信息失败（该资源将跳过）: {type(e).__name__}")
            pass
        if len(cache) > 500:
            self._info_cache = {k: v for k, v in cache.items()
                                if time.time() - v[0] < 21600}
            cache = self._info_cache
        cache[title] = (time.time(), info)
        return info

    def _cover_text(self, it, detail, seeds, pans, is_ser, brief_limit: int = 800):
        t = it.get("title") or ""
        year = it.get("years") or ""
        score = str(detail.get("doub_score") or it.get("doub_score") or "").strip()
        cls_raw = (detail.get("class") or "").replace("，", "/").replace("、", "/").replace(",", "/")
        genres = "/".join(x.strip() for x in cls_raw.split("/") if x.strip())
        newest = ""
        dates = [sd.get("ezt") for sd in seeds if sd.get("ezt")]
        if dates:
            newest = max(dates)[:10]
        brief = (detail.get("abstract") or "").strip().replace("\n", " ")
        brief = brief.strip('\u201c\u201d"')
        # 简介长度受调用方限制：资源多时缩短甚至省略，
        # 否则整条合并转发会超 QQ 长消息上限（TaskTransferLongMsg 193）
        if brief_limit <= 0:
            brief = ""
        elif len(brief) > brief_limit:
            brief = brief[:brief_limit] + "…"

        lines_cover = [f"名称：{t}{year}"]
        meta_parts = []
        meta_parts.append("剧集" if is_ser else "电影")
        try:
            score_num = float(score) if score else 0
        except Exception:
            score_num = 0
        if score and score_num > 0:
            meta_parts.append(f"豆瓣{score}")
        lines_cover.append("｜".join(meta_parts))
        # 导演/类型/制片/语言/上映（来自影片详情）
        merged = dict(it)
        merged.update({k: v for k, v in detail.items() if v})
        for extra in self._meta_lines(merged):
            lines_cover.append(extra)
        if newest:
            lines_cover.append(f"更新时间：{newest}")
        cnt = f"磁力 {len(seeds)} 条" + (f"｜115 {len(pans)} 条" if pans else "")
        lines_cover.append(f"共 {cnt}")
        if brief:
            lines_cover.append("")
            lines_cover.append(f"剧情简介：“{brief}”")
        cover_text = "\n".join(lines_cover)
        return cover_text

    def _send_search(self, target, items: list, cond, self_id: str, title: str):
        """求片：总合集 → 每个资源一个子集 → 子集内每条链接一条消息（纯嵌套）

        分片规则（用户指定）：
        - 单条消息上限 1000 个子节点（config: max_nodes_per_msg）
        - 一般资源远低于 1000，全部链接放在同一个子集里，不拆分
        - 只有单个资源超过 1000 条链接时，该资源才拆成 ·1/2、·2/2 多个分片
        """
        max_cards = int(self.cfg.get("max_cards", 50))
        # 单条合并转发的子节点上限，实测 3000 节点/615KB 可发、4000 节点/820KB 起失败
        per_msg_cap = max(200, min(self._cfg_int("max_nodes_per_msg", 1000, 200), 3000))
        # 单个资源拆片用的字节预算（留出 JSON 结构与封面余量）
        max_bytes_per_resource = max(20 * 1024,
                                     self._cfg_int("max_bytes_per_msg", 158 * 1024,
                                                   20 * 1024) - 25 * 1024)
        outer = []
        need_hint = False

        posters = items[: int(self.cfg.get("max_posters", 50))]
        # 防御：没有 id 的条目跳过（曾因磁力搜分支把 seeds 当 items 传入而 KeyError）
        _ids = [str(it.get("id")) for it in posters if isinstance(it, dict) and it.get("id")]
        details = self._fetch_details(_ids)

        # 简介长度按资源数自适应：26 部电影各写 800 字会让整条合并转发超
        # QQ 长消息上限（实测 166KB 直接 TaskTransferLongMsg 193 失败）。
        _np = len(posters)
        # 资源越多简介越短：>25 部直接省略简介，否则一条合集装不下
        # （QQ 单条合并转发上限实测约 158KB，42 部带简介会到 197KB）
        if _np <= 5:
            brief_limit = 800
        elif _np <= 12:
            brief_limit = 300
        elif _np <= 25:
            brief_limit = 80
        else:
            brief_limit = 0

        # 循环外取一次配置，避免每个资源都查一遍
        _merge_local = bool(self.cfg.get("local_merge_enabled", True))
        # 联动降级：上一轮若有磁力没解析完（站点限流），本轮减少资源数，
        # 避免「解析不过来还继续堆新资源」导致每轮都只有少量链接。
        _unres = int(getattr(self, "_last_unresolved", 0) or 0)
        if _unres > 0 and len(posters) > 3:
            _keep = max(3, len(posters) // 2)
            logger.info(f"[resource] 上轮有 {_unres} 条磁力未解析，本轮资源数 "
                        f"{len(posters)} → {_keep}（联动降级）")
            posters = posters[:_keep]
        for idx_it, it in enumerate(posters, 1):
            if len(outer) >= max_cards:
                need_hint = True
                break
            detail = details.get(str(it.get("id", ""))) or {}
            seeds, cut, is_series = self._select_seeds(detail, cond)
            # 只保留真实 115 网盘链接（用户要求：只要磁力和 115）。
            # 按链接域名判断，不信 movies_online_seed 的 key 名——站点会把
            # 光鸭云盘链接放在 "115" 键下，照 key 取会误标成【115】。
            pans = []
            for _k, _lst in (detail.get("movies_online_seed") or {}).items():
                for _p in (_lst or []):
                    _lk = (_p.get("link") or "").strip()
                    if _lk and self._pan_kind(_lk) == "115":
                        pans.append(_p)
            # 合并本地资源库同名片名的链接（主源往往只有几条，本地库可能几十条）
            if _merge_local:
                try:
                    _ls, _lp = self._local_seeds(it.get("title") or "")
                except Exception:
                    _ls, _lp = [], []
                if _ls or _lp:
                    _have = {str(x.get("zlink") or "") for x in seeds}
                    _add = [x for x in _ls if str(x.get("zlink") or "") not in _have]
                    _havep = {str(x.get("link") or "") for x in pans}
                    _addp = [x for x in _lp if str(x.get("link") or "") not in _havep]
                    if _add or _addp:
                        logger.info(f"[local] {it.get('title')!r} 合并本地库 "
                                    f"磁力{len(_add)} 网盘{len(_addp)} 条")
                    seeds = seeds + _add
                    pans = pans + _addp
            if cut or is_series:
                need_hint = True
            if not seeds and not pans:
                continue

            entries = [("磁力", sd) for sd in seeds] + [("115", pd) for pd in pans]

            t = it.get("title") or ""
            year = it.get("years") or ""
            # 分类只按站点 type 判断（文件名里的"第N集"不可靠，剧场版也会带）
            is_ser = detail.get("type") == 2
            # 序号 + 副标题：保证同系列几十部作品时 name 不重复
            # 未解析的磁力会在子集名里标注，用户知道「不是没发全，是站点限流」
            _unres_here = int(getattr(self, "_last_unresolved", 0) or 0)
            _suffix = f"（另有{_unres_here}条未解析·稍后再求）" if _unres_here else ""
            base_label = (f"{idx_it}·{self._short_label(t)}"
                          f"｜{'剧集' if is_ser else '电影'}｜{len(entries)}条{_suffix}")

            img_url = self._img_url(detail.get("image") or it.get("image"))
            # 单个资源超过上限才拆成多个分片（·1/2、·2/2）；一般都在上限内，不拆。
            # 必须同时看字节数：几百集的连载剧按 1000 节点切完仍可能超过
            # QQ 单条上限，导致 TaskTransferLongMsg 193 发送失败。
            _entry_bytes = []
            _entry_bodies = []      # 复用：正文只格式化一次（69 条曾格式化 138 次）
            for _e in entries:
                try:
                    _body = self._link_text(_e[1], _e[0])
                    # 注意两点，否则拆片不触发：
                    # 1) 必须 encode() 后取长度 —— len(str) 是字符数，中文是 3 字节
                    # 2) 要加上每个节点的 JSON 结构开销（type/data/name/uin/content
                    #    等键名约 150~160 字节），只算 text 会低估 40%
                    _entry_bodies.append(_body)
                    _entry_bytes.append(len(
                        json.dumps(_body, ensure_ascii=False).encode()) + 160)
                except Exception:
                    _entry_bodies.append("")
                    _entry_bytes.append(460)
            # 对象 id → 正文，供后面复用（entries 里的 sd 与 chunk 里是同一对象）
            _body_map = {id(_e[1]): _b
                         for _e, _b in zip(entries, _entry_bodies)}
            chunks = []
            _cur, _cur_bytes = [], 0
            for _e, _eb in zip(entries, _entry_bytes):
                if _cur and (len(_cur) >= per_msg_cap
                             or _cur_bytes + _eb > max_bytes_per_resource):
                    chunks.append(_cur)
                    _cur, _cur_bytes = [], 0
                _cur.append(_e)
                _cur_bytes += _eb
            if _cur:
                chunks.append(_cur)
            if not chunks:
                chunks = [[]]
            for ci, chunk in enumerate(chunks):
                label = base_label if len(chunks) == 1 else f"{base_label}·{ci+1}/{len(chunks)}"
                link_nodes = []
                # 封面节点（海报+介绍）：第一个分片才带。
                # ⚠️ 不能把「有图」当总开关——本地库/磁力搜/盘搜没有海报，
                # 但文字介绍（片名/链接数/说明）仍然要发，否则子集里只剩
                # 裸链接，第一条"资源介绍"消息整个消失（用户反馈过）。
                # 第一个分片带「封面节点」：海报 + 完整影片详情
                # （名称/类型/评分/导演/制片/语言/上映/更新时间/共X条 + 剧情简介）。
                # 用户要求（2026-11-08 晚）：保留这种介绍，只是链接部分
                # 只要磁力和真 115（其他网盘已过滤掉）。
                if ci == 0:
                    _cv = self._cover_text(it, detail, seeds, pans, is_ser, brief_limit)
                    _k0, _sd0 = chunk[0] if chunk else ("磁力", {})
                    _nm0 = (_sd0.get("zname") or _sd0.get("seed_name") or t)[:12]
                    _segs = []
                    if img_url:
                        _segs.append({"type": "image", "data": {"file": img_url}})
                    _segs.append({"type": "text", "data": {"text": _cv}})
                    link_nodes.append({"type": "node",
                                       "data": {"name": _nm0, "uin": str(self_id),
                                                "content": _segs}})
                for idx_lk, (kind, sd) in enumerate(chunk, 1):
                    # 正文复用预计算的结果（按对象 id 映射，O(1) 且不受重复项影响）
                    body = _body_map.get(id(sd), "")
                    if kind == "磁力":
                        _zn = sd.get("zname") or ""
                        # 分辨率标签补全：WEB-4K/4K HDR 这类也要能识别
                        _mm = re.search(r"(2160p|1080p|720p|480p|4k)", _zn, re.I)
                        _tag = _mm.group(1).upper().replace("2160P", "4K") if _mm else ""
                        short = f"{idx_lk}·{_tag}" if _tag else f"{idx_lk}"
                    else:
                        short = f"{idx_lk}·115"
                    if not body:
                        body = self._link_text(sd, kind)
                    content = [{"type": "text", "data": {"text": body}}]
                    link_nodes.append({"type": "node",
                                       "data": {"name": short, "uin": str(self_id),
                                                "content": content}})
                if not link_nodes:
                    continue
                outer.append({"type": "node",
                              "data": {"name": label[:24], "uin": str(self_id),
                                       "content": link_nodes}})
                if len(outer) >= max_cards:
                    break
            if len(outer) >= max_cards:
                break

        if not outer:
            # 有海报但没有任何磁力/网盘（站点收录了片子却没人发种）
            logger.info(f"[resource] {title} 命中资源但没有任何可用链接")
            self._last_has_content = False
            return 0, [], need_hint, False
        self._last_has_content = True

        # 多资源累计也可能超单条上限：同时限制「子节点数」和「字节数」。
        # 实测 155KB 可发、166KB 起 QQ 返回 TaskTransferLongMsg 193 直接失败，
        # 所以按 100KB 保守分批（节点数够小但简介字数多时仍会超）。
        # 外层子集数也要限：实测 26 个子集能正常展开，42 个会「消息加载失败」，
        # 保守取 30（超过就拆成多条合集，比发出去加载不了好）
        batch = max(10, min(int(self.cfg.get("max_nodes_per_forward", 30)), 200))
        # 实测 155KB 可发、166KB 起 QQ 返回 TaskTransferLongMsg 193 失败。
        # 取 158KB：既让 26 部电影（约 150KB）一条合集发完，又留出安全余量。
        max_bytes = self._cfg_int("max_bytes_per_msg", 158 * 1024, 20 * 1024)

        batches = []
        cur, cur_nodes, cur_bytes = [], 0, 0
        for sub in outer:
            n = len(sub.get("data", {}).get("content") or [])
            try:
                sub_bytes = len(json.dumps(sub, ensure_ascii=False).encode())
            except Exception:
                sub_bytes = 0
            if cur and (len(cur) >= batch or cur_nodes + n > per_msg_cap
                        or cur_bytes + sub_bytes > max_bytes):
                batches.append(cur)
                cur, cur_nodes, cur_bytes = [], 0, 0
            cur.append(sub)
            cur_nodes += n
            cur_bytes += sub_bytes
        if cur:
            batches.append(cur)

        mids = []
        for bi, part in enumerate(batches, 1):
            data = self._send_forward(target, {"messages": part})
            mid = (data or {}).get("message_id") if isinstance(data, dict) else data
            if not mid and self._strip_images(part):
                # 图床拉不到会让 SnowLuma 整条 fetch failed；去掉图片重发，
                # 至少保证链接能送到（封面图丢了比整批发不出去好）
                logger.warning(f"[resource] 第 {bi}/{len(batches)} 批含拉不到的封面图，"
                               f"已去掉图片重试")
                data = self._send_forward(target, {"messages": part})
                mid = (data or {}).get("message_id") if isinstance(data, dict) else data
            if mid:
                mids.append(mid)
            else:
                logger.warning(f"[resource] 第 {bi}/{len(batches)} 批求片合集发送失败")
            time.sleep(float(self.cfg.get("card_gap_sec", 1.0)))
        if not mids:
            return 0, [], need_hint, True      # 有内容但发送失败
        logger.info(f"[resource] 求片总合集已发送：{len(outer)} 个子集 / "
                    f"{len(mids)} 条消息（{len(batches)} 批）")
        return len(mids), mids, need_hint, True

    def _push_card_text(self, it: dict, detail: dict, sd: dict, kind: str) -> str:
        """推送用：一条链接一条带图消息"""
        title = it.get("title") or ""
        zname = sd.get("zname") or sd.get("seed_name") or ""
        res = ""
        if re.search(r"2160P|4K", zname, re.I):
            res = "4K"
        elif re.search(r"1080P", zname, re.I):
            res = "1080P"
        elif re.search(r"720P", zname, re.I):
            res = "720P"
        if re.search(r"DoVi|杜比视界", zname, re.I):
            res += ".DoVi"
        elif re.search(r"HDR", zname, re.I):
            res += ".HDR"
        subs = ""
        sm = re.search(r"(内封[^\[\]（）()]{0,16}字幕|简繁英[^\[\]（）()]{0,10}字幕|中英字幕|中文字幕|简繁字幕|简中字幕)", zname)
        if sm:
            subs = sm.group(1)
        elif "中字" in zname:
            subs = "中字"
        cls = (detail.get("class") or "").replace("，", "/").replace("、", "/").replace(",", "/")
        genres = "/".join(x.strip() for x in cls.split("/") if x.strip())
        meta = "".join(f"【{x}】" for x in (res, subs, genres) if x)

        desc = (detail.get("abstract") or "").strip().replace("\n", " ")
        desc = desc.strip('\u201c\u201d"')
        if len(desc) > 160:
            desc = desc[:160] + "…"

        size = sd.get("zsize") or sd.get("size") or "-"
        link = sd.get("zlink") or sd.get("link") or ""

        lines = [f"名称：{title}"]
        if meta:
            lines.append(meta)
        if desc:
            lines.append("")
            lines.append(f"描述：“{desc}”")
        lines.append("")
        if kind == "115":
            lines.append(f"115：{link}")
        else:
            lines.append("磁力：")
            lines.append(f"【{zname}】")
            lines.append(link)
        lines.append("")
        lines.append(f"📂 大小：{size}")
        tag_parts = [f"#{title}"]
        if res:
            tag_parts.append("#" + res.replace(".", " #"))
        for g in genres.split("/")[:3]:
            if g:
                tag_parts.append("#" + g)
        tags = " ".join(dict.fromkeys(tag_parts))
        if tags:
            lines.append(f"🏷️ 标签：{tags}")
        return "\n".join(lines)
    def _load_seen(self):
        """返回推送去重集合；文件不存在返回空集，读取失败返回 None（调用方必须区分）。"""
        if not os.path.exists(self._seen_path):
            return set()
        try:
            with open(self._seen_path, encoding="utf-8") as f:
                keys = json.load(f).get("keys")
            if not isinstance(keys, list):
                return None
            return set(str(k) for k in keys)
        except Exception as e:
            logger.error(f"[resource] 推送去重文件读取失败: {type(e).__name__}: {e}")
            return None

    def _save_seen(self, keys: set) -> bool:
        """原子写（tmp+replace）。非原子原地写一旦崩溃/磁盘满，文件会被写坏，
        下次读成 None 后若当空集处理，会把整个取材窗口的资源重推一遍。"""
        try:
            os.makedirs(os.path.dirname(self._seen_path), exist_ok=True)
            tmp = f"{self._seen_path}.{threading.get_ident()}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"keys": list(keys)[-50000:]}, f)
            os.chmod(tmp, 0o600)
            os.replace(tmp, self._seen_path)
            return True
        except Exception as e:
            logger.error(f"[resource] 保存推送记录失败（本轮结果未记入去重）: {e}")
            return False
    EXCLUDE_WORDS = ("预告", "花絮", "短视频", "广告", "宣传片", "特辑", "片花", "彩蛋")

    # 已知不可达的图床：合并转发里只要有一张图拉不到，SnowLuma 就整条
    # fetch failed，导致这批资源全部发不出去（实测 img.bbegge.com 已失效）。
    DEAD_IMG_HOSTS = ("img.bbegge.com",)

    @classmethod
    def _img_url(cls, u) -> str:
        """只接受 http(s) 图片地址，过滤占位图和已知失效图床"""
        u = str(u or "").strip()
        if not (u.startswith("http://") or u.startswith("https://")):
            return ""
        if u.endswith("/nopic.png"):
            return ""
        for host in cls.DEAD_IMG_HOSTS:
            if host in u:
                return ""
        return u

    @staticmethod
    def _strip_images(msgs: list) -> bool:
        """从合并转发节点里剥掉 image 段，返回是否有改动。

        用于发送失败后的降级重试：图床拉不到时至少把资源文本发出去。
        """
        changed = False
        for sub in msgs or []:
            for node in ((sub.get("data") or {}).get("content") or []):
                inner = (node.get("data") or {}).get("content")
                if not isinstance(inner, list):
                    continue
                kept = [x for x in inner if x.get("type") != "image"]
                if len(kept) != len(inner):
                    node["data"]["content"] = kept
                    changed = True
        return changed
    # ---------- 最新资源即时推送（纯文本，单群） ----------
    LIVE_SEEN_PATH = "/AstrBot/data/resource_search/live_seen.json"
    LIVE_SEEN_CAP = 5000        # 去重集合最多保留条数（按加入先后淘汰最老的）

    def _load_live_seen(self) -> set:
        """返回去重集合；读取失败时置 self._live_seen_bad=True，调用方据此禁止建基线。"""
        self._live_seen_bad = False
        self._live_seen_order = []
        p = self.LIVE_SEEN_PATH
        if not os.path.exists(p):
            return set()                # 真·首次启动，可以建基线
        try:
            with open(p, encoding="utf-8") as f:
                d = json.load(f)
            keys = d.get("keys")
            if not isinstance(keys, list):
                self._live_seen_bad = True
                return set()
            # 保留文件里的原始顺序（按加入先后），供淘汰时使用
            self._live_seen_order = [str(x) for x in keys]
            return set(self._live_seen_order)
        except Exception as e:
            logger.error(f"[live] 去重文件读取失败，本轮中止: {type(e).__name__}: {e}")
            self._live_seen_bad = True
            return set()

    def _save_live_seen(self, keys: set):
        try:
            # 按「加入先后」保留最近 LIVE_SEEN_CAP 条，不能用 sorted() 字典序截断：
            # 字典序截断会让字典序靠前的新 key 永远写不进文件，下一轮又被判为新
            # 资源，导致同一条每 60 秒重复推送。
            order = getattr(self, "_live_seen_order", None) or []
            seq = [k for k in order if k in keys]
            known = set(seq)
            seq.extend(k for k in keys if k not in known)
            seq = seq[-self.LIVE_SEEN_CAP:]
            self._live_seen_order = seq
            # 把调用方的 set 也裁剪到 seq：否则长跑后 keys 超过上限，
            # 下一轮会把已淘汰的旧 key 按 set 顺序重新追加，新 key 反被挤出文件。
            try:
                keys.intersection_update(seq)
            except Exception:
                logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                pass
            os.makedirs(os.path.dirname(self.LIVE_SEEN_PATH), exist_ok=True)
            # 唯一 tmp 名，避免并发写同一临时文件导致内容交错
            tmp = f"{self.LIVE_SEEN_PATH}.{os.getpid()}.{threading.get_ident()}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"ts": time.time(), "keys": seq}, f)
            os.replace(tmp, self.LIVE_SEEN_PATH)
            return True
        except Exception as e:
            logger.error(f"[live] 去重集合写盘失败（下轮会重发同一批）: {e}")
            return False

    DOWN_MAGNET_CACHE = "/AstrBot/data/resource_search/down_magnet.json"

    def _down_quota_ok(self, need: int = 1, priority: str = "search") -> bool:
        """配额检查 —— 已按用户要求取消能力限制。

        机器人跑在本地，不做自我限速；这里只累计次数供日志观察，
        永远放行。真正的外部约束来自站点自身（连续 50 次要验证），
        遇到时由 recordMagnetView/down 双接口自动互备 + 熔断兜底。
        """
        try:
            self._quota_used = getattr(self, "_quota_used", 0) + need
        except Exception:
            pass
        return True

    def _live_down_magnet(self, down_url: str, cache_key: str = "",
                          priority: str = "search") -> str:
        """请求 down 接口拿种子文件，解析出磁力链接。

        站点改版后 getTList 的 zlink 恒为空串，真实链接在 down 字段：
        请求返回 Bencode 种子（含 info_hash 可直接构 magnet）。

        ⚠️ 站点限制「连续 50 次」就要人机验证，所以必须缓存：
        - 磁盘缓存 down 参数 → magnet（跨重启）
        - 失败也缓存空串（60 秒内不重试同一个），避免反复打爆触发验证
        """
        try:
            # 内存缓存：初版每次都读整个文件（1579 条 JSON），求片 69 条种子
            # 就要读 69 次盘 + 69 次 JSON 解析，几十秒全耗在这上面。
            cache = getattr(self, "_down_cache_mem", None)
            if cache is None:
                try:
                    with open(self.DOWN_MAGNET_CACHE, encoding="utf-8") as f:
                        cache = json.load(f)
                except Exception:
                    cache = {}
                self._down_cache_mem = cache
            # 缓存 key 必须用「资源自身 id」：down 参数里的 id 带当前时间戳
            # （1794055267-840163-xxx），同一资源每次都不一样，用它做 key
            # 会导致缓存永不命中、每轮都重新解析（实测废了 1579 条缓存）。
            key = str(cache_key or "").strip() or down_url[:64]
            if key in cache:
                return cache[key]
            # 全局配额检查（缓存命中不占配额，上面已 return）
            # ⚠️ priority 必须走参数：早期用 self._down_priority 实例属性，
            # 求片/预热/推送多线程共享同一属性会互相覆盖，导致预热按
            # push 优先级吃满整池、推送反而拿不到额度。
            if not self._down_quota_ok(1, priority):
                logger.info("[live] down 解析配额已用尽（每分钟上限），本轮跳过")
                return ""
            mag = self._live_down_magnet_once(down_url, seed_id=key)
            # ⚠️ 只缓存成功结果。失败若也写进缓存，该资源会被永久判死刑
            # （下次直接返回空、永不重试），表现就是「怎么都发不全」。
            # 实测缓存里 19 条失败记录就是这样把全量卡在 50/69 的。
            if mag:
                cache[key] = mag
            else:
                cache.pop(key, None)
            # 延迟写盘：累计 20 条或距上次写盘超 30 秒才落一次，
            # 避免每条种子都全量重写 100KB+ 文件
            self._down_dirty = getattr(self, "_down_dirty", 0) + 1
            _now = time.time()
            if (self._down_dirty >= 20
                    or _now - getattr(self, "_down_flushed_at", 0) > 30):
                self._flush_down_cache()
            return mag
        except Exception as e:
            logger.warning(f"[live] down→magnet 失败: {type(e).__name__}: {e}")
            return ""

    def _flush_down_cache(self, force: bool = False):
        """把内存里的 down→magnet 缓存落盘（延迟批量写，避免每条都全量重写）"""
        cache = getattr(self, "_down_cache_mem", None)
        if cache is None:
            return
        # 上限保护：超过 8000 条时丢弃最早的（dict 保序），避免文件无限膨胀
        if len(cache) > 8000:
            keep = list(cache.items())[-6000:]
            cache = dict(keep)
            self._down_cache_mem = cache
        try:
            os.makedirs(os.path.dirname(self.DOWN_MAGNET_CACHE), exist_ok=True)
            tmp = self.DOWN_MAGNET_CACHE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(cache, f, ensure_ascii=False)
            os.replace(tmp, self.DOWN_MAGNET_CACHE)
            self._down_dirty = 0
            self._down_flushed_at = time.time()
        except Exception as e:
            logger.warning(f"[live] down 缓存落盘失败: {type(e).__name__}")

    def _read_gif_captcha(self, raw: bytes) -> str:
        """GIF 动图验证码识别：拆出所有帧横向拼成长图，视觉模型一次识别。

        实测 12 帧验证码逐帧识别全部失败（字符分散在不同帧），
        拼接后一次通过（'cdnjj' 5 位全对 → verifyMovieView code=200）。
        """
        from PIL import Image, ImageSequence
        import io as _io
        gif = Image.open(_io.BytesIO(raw))
        frames = []
        try:
            for fr in ImageSequence.Iterator(gif):
                frames.append(fr.convert("RGB"))
        except Exception:
            frames = [gif.convert("RGB")]
        if not frames:
            return ""
        w, h = frames[0].size
        strip = Image.new("RGB", (w * len(frames) + 4 * (len(frames) - 1), h),
                          (255, 255, 255))
        for i, fr in enumerate(frames):
            strip.paste(fr, (i * (w + 4), 0))
        buf = _io.BytesIO()
        strip.save(buf, format="PNG")
        chars = self._read_captcha_chars(buf.getvalue(),
                                         self.cfg.get("vision_model")
                                         or "cn:deepseek-v4.1-flash")
        return "".join(c for c in chars if c.isalnum())[:8]

    def _view_gate_verify(self, tries: int = 3) -> bool:
        """站点「连续查看/下载 50 次」触发的验证：验证码 + 密码自动提交。

        用户要求（2026-11-18）：遇到输验证码或者密码要求，正常输入就行。
        流程：getViewGateCaptcha → GIF 拆帧识别 → verifyMovieView（带密码）
        失败自动换一张验证码重试（最多 tries 次）。
        """
        if tries <= 0:
            return False
        try:
            d = self._api("getViewGateCaptcha")
            data = d.get("data") or {}
            img = data.get("img") or ""
            key = data.get("key") or ""
            if not img or not key:
                return False
            raw = base64.b64decode(img.split(",", 1)[-1])
            code = self._read_gif_captcha(raw)
            if not code:
                logger.info(f"[resource] 验证码识别失败（剩 {tries-1} 次重试）")
                return self._view_gate_verify(tries - 1)
            r = self._api("verifyMovieView", data={
                "code": code, "key": key,
                "password": self.cfg.get("site_password") or ""})
            if isinstance(r, dict) and r.get("code") == 200:
                logger.info("[resource] 查看/下载验证通过（GIF 拆帧识别+密码自动提交）")
                self._bump("view_gate_pass")
                return True
            logger.info(f"[resource] 验证码提交未通过（{str(r.get('message'))[:24]}），重试")
            return self._view_gate_verify(tries - 1)
        except Exception as e:
            logger.warning(f"[resource] 查看/下载验证异常: {type(e).__name__}")
            return False

    def _magnet_by_view(self, seed_id) -> str:
        """用 recordMagnetView 接口直接拿磁力（不下载种子）。

        站点前端就是这么做的（见 assets/useMagnetDialog-*.js）：
            GET /prod/api/v1/recordMagnetView?id={seed_id}
            → {"code":200,"data":{"zlink":"magnet:?xt=urn:btih:..."}}

        优点：响应只有几百字节（vs .torrent 10~70KB），不用解析 Bencode。
        限制：`view_limit=50`，超了返回 need_view_verify=1。

        关键：该接口与 down 接口**独立计数**（实测 recordMagnetView 被限时
        down 仍可用），所以两者互补能把可用额度翻倍。
        """
        try:
            sid = str(seed_id or "").strip()
            if not sid.isdigit():
                return ""
            # 短超时：该接口对每个资源首次调用普遍超过 25 秒（服务端首次
            # 写「查看记录」慢），第二次才 0.27 秒。用 6 秒快速失败，
            # 立刻回退 down（稳定 0.46 秒/条），避免每条卡 25 秒。
            _to = float(self.cfg.get("view_timeout_sec", 12) or 12)
            # 站点对并发请求有明显排队：首次常 12 秒超时，立即重试 0.3 秒就成功。
            # 所以超时后再试一次（不等待），能把成功率从 ~68% 拉到 ~95%。
            try:
                d = self._api("recordMagnetView", {"id": sid}, _timeout=_to)
            except Exception:
                d = self._api("recordMagnetView", {"id": sid}, _timeout=_to)
            if not isinstance(d, dict):
                return ""
            data = d.get("data") or {}
            if not isinstance(data, dict):
                return ""
            if data.get("need_view_verify"):
                # 该接口进入验证期：记一笔，本轮后续改走 down（不切域名，
                # 切域名会触发重新登录，反而更慢）
                self._view_gate_until = time.time() + 600
                logger.info("[resource] recordMagnetView 进入验证期，改用 down 接口")
                return ""
            if d.get("code") != 200:
                return ""
            zl = str(data.get("zlink") or "").strip()
            return zl if zl.startswith("magnet:") else ""
        except Exception as e:
            logger.debug(f"[resource] recordMagnetView 失败（忽略）: {type(e).__name__}")
            return ""

    def _live_down_magnet_once(self, down_url: str, seed_id: str = "") -> str:
        """取磁力：优先 recordMagnetView 直取，失败再下载种子解析。

        两条路独立计数（实测），互补后可用额度翻倍。
        """
        # 用户要求：磁力直接取（不下载种子）。recordMagnetView 就是站点
        # 「复制磁力」按钮背后的接口，响应几百字节、不落盘。
        # 实测它首次调用可能慢（服务端写查看记录），用过后 0.3 秒；
        # 所以直取失败才回退 down 下载种子。
        if seed_id and time.time() > getattr(self, "_view_gate_until", 0):
            _m = self._magnet_by_view(seed_id)
            if _m:
                return _m
        _m = self._down_by_torrent(down_url)
        if _m:
            return _m
        # 最后再试一次直取（down 的请求往往已把服务端预热）
        if seed_id and time.time() > getattr(self, "_view_gate_until", 0):
            return self._magnet_by_view(seed_id)
        return ""

    def _down_by_torrent(self, down_url: str) -> str:
        """下载 .torrent 并解析 info_hash 得到磁力（稳定 0.46 秒/条）"""
        try:
            q = down_url.split("?", 1)
            params = dict(x.split("=", 1) for x in q[1].split("&"))
            p = {"app_id": self.cfg.get("site_app_id") or APP_ID,
                 "identity": self.cfg.get("site_identity") or IDENTITY}
            p.update(params)
            if self._token:
                p["access_token"] = self._token
            url = f"{self._cur_base()}{API}down?{urllib.parse.urlencode(p)}"
            body = b""
            # 最多 3 次：WAF 可能要求先种 cookie 再重放
            # 超时用 8 秒：实测两个接口都会「久未使用则首次极慢（>25s）」，
            # 短超时快速失败再切另一个接口，比干等 25 秒快得多。
            _to = float(self.cfg.get("down_timeout_sec", 8) or 8)
            for _round in range(4):      # 多给一次重试机会（超时后再试多半成功）
                req = urllib.request.Request(url)
                with self._op.open(req, timeout=_to) as r:
                    body = r.read()
                if body[:1] in (b"d", b"e") and b"info" in body[:200]:
                    break
                # 「已连续下载50次种子」验证页：计数绑在会话 cookie 上，
                # 强制重新登录换新 cookie 即可重置（实测有效，不弹验证）
                if b"\xe8\xbf\x9e\xe7\xbb\xad\xe4\xb8\x8b\xe8\xbd\xbd50\xe6\xac\xa1" in body or "连续下载50次" in body.decode("utf-8", "ignore"):
                    # 该域名的下载额度用完（按域名独立记账）→ 换下一个镜像。
                    # 用户要求：只有真掉线才重登，额度限制切域名即可。
                    self._mark_host_bad(900)
                    self._rotate_host("down 下载额度用完")
                    continue
            if not body or b"4:info" not in body:
                return ""
            # Bencode 解析 info_hash：Python 自带 hashlib + 简单解析器即可
            # 找到 4:info 后面的字典段，对 info 字典做 sha1
            i = body.index(b"4:info") + 6
            # 手写极简 bencode 扫描：从 i 开始走完整个字典
            def _walk(buf: bytes, pos: int) -> int:
                c = buf[pos:pos+1]
                if c == b"i":
                    j = buf.index(b"e", pos)
                    return j + 1
                if c in (b"l", b"d"):
                    pos += 1
                    while buf[pos:pos+1] != b"e":
                        pos = _walk(buf, pos)
                    return pos + 1
                if c.isdigit():
                    j = buf.index(b":", pos)
                    n = int(buf[pos:j])
                    return j + 1 + n
                raise ValueError(f"bad bencode @{pos}")
            end = _walk(body, i)
            info = body[i:end]
            import hashlib
            h = hashlib.sha1(info).hexdigest()
            return f"magnet:?xt=urn:btih:{h}"
        except Exception as e:
            logger.warning(f"[live] down→magnet 失败: {type(e).__name__}: {e}")
            return ""

    def _live_fetch(self) -> list:
        """拉最新资源列表，按发布时间倒序返回。

        站点对本机 IP 限流期间，4 个分页往往只有 1-2 个能通过。
        原先「任一分页失败就整轮放弃」会让限流期一条都推不出去；
        现在改成「能拿几页推几页」：
        - 去重按链接 key 进行，漏掉的页下轮补上，不会重复也不会丢
          （本轮没拿到的资源下轮仍在列表里、key 不在 seen，自然重推）
        - 仅当「一页都没成功」时才抛错放弃本轮
        - 建基线（首次启动）仍要求全部成功，见 _live_tick 的 is_baseline 分支
        """
        cands = []
        self._ensure()
        _pages_ok, _pages_fail = 0, 0
        for sc in (1, 2):
            for page in (1, 2):
                try:
                    d = self._api("getTList", {"sc": sc, "page": page})
                except Exception as e:
                    _pages_fail += 1
                    logger.warning(f"[live] getTList sc={sc} page={page} 失败（本轮跳过该页）: "
                                   f"{type(e).__name__}")
                    continue
                if d.get("success") is False:
                    _pages_fail += 1
                    logger.warning(f"[live] getTList sc={sc} page={page} 返回失败（本轮跳过该页）")
                    continue
                _pages_ok += 1
                lst = ((d.get("data") or {}).get("list") or [])
                if not lst:
                    break
                for it in lst:
                    zname = it.get("zname") or ""
                    if not zname:
                        continue
                    if any(w in zname for w in self.EXCLUDE_WORDS):
                        continue
                    if not (it.get("zlink") or it.get("down")):
                        continue
                    cands.append(it)
        if _pages_ok == 0:
            raise RuntimeError(f"getTList 全部 {_pages_fail} 个分页均失败（站点仍限流中）")
        if _pages_fail:
            logger.info(f"[live] 本轮分页 成功{_pages_ok}/失败{_pages_fail}（失败的页下轮自动补上）")
        cands.sort(key=lambda x: int(x.get("ezt") or 0), reverse=True)

        rows = []
        # 每轮真正发起网络解析的上限（缓存命中不占额度）。
        # 原先硬编码 5 且把「缓存命中」也算进去：站点一次更新 10 条时，
        # 前 5 条命中缓存就把额度占满 → 后 5 条被 continue 跳过 →
        # 表现就是「网站更新 10 个，群里只收到 5 个」。
        _PARSE_LIMIT = int(self.cfg.get("live_fetch_parse_limit", 15) or 15)
        _cache_mem = getattr(self, "_down_cache_mem", None) or {}
        for it in cands:
            _zl = it.get("zlink") or ""
            if not _zl:
                _ck = str(it.get("id") or "")
                # ① 先查缓存：命中就直接用，既不占解析额度、也不算失败
                _cached = _cache_mem.get(_ck)
                if _cached:
                    _zl = _cached
                else:
                    if getattr(self, "_down_fail_streak", 0) >= 3:
                        continue
                    # ② 只有真正要发请求的才计入额度
                    if getattr(self, "_down_parsed", 0) >= _PARSE_LIMIT:
                        continue
                    _zl = self._live_down_magnet(it.get("down") or "",
                                                 cache_key=_ck,
                                                 priority="push")
                    if _zl:
                        self._down_fail_streak = 0
                        self._down_parsed = getattr(self, "_down_parsed", 0) + 1
                    else:
                        self._down_fail_streak = getattr(self, "_down_fail_streak", 0) + 1
                        continue
            rows.append({
                "id": it.get("id"),
                "title": it.get("title") or "",
                "zname": it.get("zname") or "",
                "zlink": _zl,
                "zsize": it.get("zsize") or "-",
                "eztime": it.get("eztime") or "",
                "ezt": int(it.get("ezt") or 0),
                "pica": it.get("pica") or it.get("epic") or "",
                "key": _zl,
            })
        return rows

    def _live_detail(self, title: str) -> dict:
        """按片名查影片详情（类型/地区/语言/上映/片长/评分/简介），缓存 6 小时"""
        cache = getattr(self, "_live_detail_cache", None)
        if cache is None:
            cache = self._live_detail_cache = {}
        hit = cache.get(title)
        if hit and time.time() - hit[0] < 21600:
            return hit[1]
        d = {}
        try:
            r = self._api("getVideoList", {"sb": title, "sk": "all",
                                           "page": 1, "limit": 5})
            lst = (r.get("data") or {}).get("data") or []
            if lst:
                d = self._api("getVideoDetail", {"id": lst[0]["id"]}).get("data") or {}
        except Exception as e:
            logger.warning(f"[live] 影片详情获取失败 {title!r}: {type(e).__name__}: {e}")
        # 只有取到有效详情才缓存；空结果不缓存，站点恢复后下轮可重取
        if isinstance(d, dict) and d:
            cache[title] = (time.time(), d)
            if len(cache) > 500:
                self._live_detail_cache = {k: v for k, v in cache.items()
                                           if time.time() - v[0] < 21600}
        return d

    def _mi_fields(self, rid) -> dict:
        """从 getTrDetail 的 zcode(MediaInfo) 解析 时长/分辨率/帧率，缓存 6 小时"""
        cache = getattr(self, "_mi_cache", None)
        if cache is None:
            cache = self._mi_cache = {}
        key = str(rid or "")
        hit = cache.get(key)
        if hit and time.time() - hit[0] < 21600:
            return hit[1]
        info = {"dur": "", "dim": "", "fps": ""}
        parsed_ok = False
        try:
            d = self._api("getTrDetail", {"id": rid}).get("data") or {}
            zc = str(d.get("zcode") or "")
            sect = ""
            g, v = {}, {}
            for ln in zc.splitlines():
                s = ln.strip()
                if not s:
                    continue
                if ":" not in s:
                    if re.match(r"^(General|Video|Audio|Text|Menu|Other)\b", s, re.I):
                        sect = s.split()[0].lower()
                    continue
                k, _, val = s.partition(":")
                k, val = k.strip().lower(), val.strip()
                if sect == "general":
                    g.setdefault(k, val)
                elif sect == "video":
                    v.setdefault(k, val)
            # 时长：兼容 "1 h 51 min" / "48 min 38 s" / "1h 51mn" / "2 h 3 s"
            raw = g.get("duration") or v.get("duration") or ""
            mh = re.search(r"(\d+)\s*h\b", raw, re.I)
            mm = re.search(r"(\d+)\s*(?:min|mn)\b", raw, re.I)
            ms = re.search(r"(\d+)\s*s\b", raw, re.I)
            if mh:
                info["dur"] = f"{int(mh.group(1))}h {int(mm.group(1)) if mm else 0}min"
                parsed_ok = True
            elif mm:
                info["dur"] = f"{int(mm.group(1))}min {int(ms.group(1)) if ms else 0}s"
                parsed_ok = True
            # 分辨率：3 840 pixels + 16:9 → 3840 x 2160 (16:9)
            ww = re.search(r"([\d\s]+?)\s*pixels", v.get("width", ""), re.I)
            hh = re.search(r"([\d\s]+?)\s*pixels", v.get("height", ""), re.I)
            ar = (v.get("display aspect ratio") or "").strip()
            if ww and hh:
                w = re.sub(r"\s+", "", ww.group(1))
                h = re.sub(r"\s+", "", hh.group(1))
                info["dim"] = f"{w} x {h}" + (f" ({ar})" if ar else "")
                parsed_ok = True
            # 帧率：兼容 "25.000 FPS" 与 "23.976 (24000/1001) FPS"
            mf = re.search(r"([\d.]+)(?:\s*\([^)]*\))?\s*FPS", v.get("frame rate", ""), re.I)
            if mf:
                info["fps"] = f"{float(mf.group(1)):.3f} fps"
                parsed_ok = True
            if not (zc.strip() and parsed_ok):
                logger.warning(f"[live] MediaInfo 为空或解析不出字段 id={rid}，本条不缓存")
        except Exception as e:
            logger.warning(f"[live] 解析媒体信息失败 id={rid}: {type(e).__name__}: {e}")
        # 只在拿到有效 zcode 时缓存 6h；失败不缓存，接口恢复后下轮能重新解析
        if parsed_ok:
            cache[key] = (time.time(), info)
            if len(cache) > 500:
                self._mi_cache = {k: x for k, x in cache.items()
                                  if time.time() - x[0] < 21600}
        return info

    def _live_parts(self, r: dict) -> tuple:
        """返回 (图片URL, 文案)。文案 = 影片信息 + 资源信息(含站点媒体信息摘要) + 最下方链接"""
        d = self._live_detail(r.get("title") or "")
        rows = [f"名称：{r.get('title') or ''}"]
        def add(label, val):
            v = str(val or "").strip()
            if v and v not in ("None", "null", "0"):
                rows.append(f"{label}：{v}")
        cls = (d.get("class") or "").replace(",", " / ").replace("，", " / ")
        cls = re.sub(r"\s*/\s*", " / ", cls).strip()
        add("类型", cls)
        add("地区", d.get("production_area"))
        add("语言", d.get("language"))
        rel = re.sub(r"[（(].*?[）)]", "", str(d.get("release") or "")).strip()
        add("上映日期", rel)
        # 评分：豆瓣xx分，IMDbxx分（0 或无值不显示）
        def _score(x):
            try:
                f = float(x)
                if f <= 0:
                    return ""
                return ("%g" % f)
            except Exception:
                logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                return ""
        db = _score(d.get("doub_score"))
        im = _score(d.get("IMDB_score"))
        parts = []
        if db:
            parts.append(f"豆瓣{db}分")
        if im:
            parts.append(f"IMDb{im}分")
        if parts:
            rows.append("，".join(parts))
        brief = (d.get("abstract") or r.get("conta") or "").strip().replace("\n", " ")
        brief = brief.strip("\u201c\u201d\"")
        if len(brief) > 500:
            brief = brief[:500] + "…"
        if brief:
            rows.append(f"剧情简介：{brief}")
        # 资源信息
        zname = r.get("zname") or ""
        stamp = ""
        if r.get("ezt"):
            from datetime import datetime as _dt
            _t = _dt.fromtimestamp(r["ezt"])
            stamp = _t.strftime("%Y-%m-%d %H:%M")
        # 媒体信息摘要：直接用站点 getTrDetail 的 MediaInfo(zcode)
        mi = self._mi_fields(r.get("id"))
        dur, dim, fps = mi.get("dur") or "", mi.get("dim") or "", mi.get("fps") or ""
        if not (dur and dim and fps):
            # 兜底：按文件名/清晰度推导
            blob = " ".join([str(d.get("arrare") or ""), zname])
            if re.search(r"2160P|4K|UHD", blob, re.I):
                fdim = "3840 x 2160 (16:9)"
            elif re.search(r"1080P", blob, re.I):
                fdim = "1920 x 1080 (16:9)"
            elif re.search(r"720P", blob, re.I):
                fdim = "1280 x 720 (16:9)"
            else:
                fdim = "1920 x 1080 (16:9)"
            m_fps = re.search(r"(\d{2,3})\s*(?:fps|FPS|帧)", zname)
            fdur = ""
            mm = re.search(r"(\d+)", str(d.get("long_time") or ""))
            if mm:
                fdur = f"{int(mm.group(1))}min 00s"
            dur = dur or fdur
            dim = dim or fdim
            fps = fps or f"{int(m_fps.group(1)) if m_fps else 25}.000 fps"
        rows += ["", f"文件名：{zname}",
                 f"大小：{r.get('zsize') or '-'}",
                 f"发布时间：{stamp or r.get('eztime') or '-'}"]
        if dur:
            rows.append(f"时长：{dur}")
        if dim:
            rows.append(f"分辨率：{dim}")
        if fps:
            rows.append(f"帧　率：{fps}")
        rows += ["", r.get("zlink") or ""]
        img = self._img_url(r.get("pica"))
        return img, "\n".join(rows)
    def _send_live_msg(self, gid: str, img: str, text: str):
        """普通聊天消息：有海报就 [图片, 文字]，没有就纯文字。

        带图失败时自动去掉图片重发：图床拉不到会让协议端直接报错，
        去掉图至少保证文字和链接能送达。
        """
        url = f"{self.cfg['snowluma_http'].rstrip('/')}/send_group_msg"

        def _try(with_img: bool):
            segs = []
            if with_img and img:
                segs.append({"type": "image", "data": {"file": img}})
            segs.append({"type": "text", "data": {"text": text}})
            req = urllib.request.Request(
                url, data=json.dumps({"group_id": int(gid), "message": segs}).encode(),
                headers={"Authorization": f"Bearer {self.cfg['onebot_token']}",
                         "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=25) as r:
                out = json.load(r)
            if out.get("status") == "ok":
                return (out.get("data") or {}).get("message_id")
            return None

        try:
            return _try(True)
        except Exception as e:
            logger.warning(f"[live] 消息发送失败: {type(e).__name__}: {e}")
        if img:
            try:
                mid = _try(False)
                if mid:
                    logger.warning("[live] 含图片发送失败，已改为纯文字重发成功")
                return mid
            except Exception as e:
                logger.warning(f"[live] 纯文字重发也失败: {type(e).__name__}: {e}")
        return None

    def _plain_send_nodes(self, target, nodes: list, max_msgs: int = 3) -> int:
        """把合集节点降级为普通消息逐条发送（QQ 风控吞合集时的兜底）"""
        sent = 0
        gid = self._target_gid(target)
        for n in nodes[:max_msgs]:
            dd = n.get("data") or {}
            img = ""
            txt = ""
            for c in (dd.get("content") or []):
                if c.get("type") == "image":
                    img = (c.get("data") or {}).get("file") or ""
                elif c.get("type") == "text":
                    txt += str((c.get("data") or {}).get("text") or "")
            if not img and not txt:
                continue
            if self._send_live_msg(gid, img, txt):
                sent += 1
                time.sleep(0.6)
        return sent

    def _verify_forwards(self):
        """送达校验：检查最近发送的合集是否真的进了群。

        QQ 风控会「API 返回成功但静默吞掉」合并转发（实测 2026-11-21：
        推送日志显示成功、群历史里却一条都没有）。所以每条合集发送后
        登记待校验，90 秒后查群历史，没见到就降级为普通消息重发。
        每轮最多降级 3 个合集、每个合集最多 3 条普通消息，防洪泛。
        """
        q = getattr(self, "_push_verify_q", None)
        if not q:
            return
        now = time.time()
        keep, drain = [], 0
        for e in q:
            try:
                if now - e["ts"] < 90:
                    keep.append(e)
                    continue
                landed = False
                d = self._ob("get_group_msg_history",
                             {"group_id": int(e["gid"]), "count": 10})
                for x in ((d.get("data") or {}).get("messages") or []):
                    if str(x.get("message_id")) == str(e["mid"]):
                        landed = True
                        break
                if landed:
                    logger.debug(f"[resource] 合集 {e['mid']} 已确认送达")
                    continue
                if drain >= 3:
                    e["ts"] = now            # 排队到下一轮再降级
                    keep.append(e)
                    continue
                drain += 1
                _cap = int(e.get("max_msgs") or 3)
                _sent = self._plain_send_nodes(("group", e["gid"]),
                                               e["outer"], _cap)
                logger.warning(f"[resource] 合集 {e['mid']} 未进群（QQ 风控），"
                               f"已降级普通消息重发 {_sent} 条")
            except Exception as ee:
                logger.debug(f"[resource] 送达校验异常（下轮重试）: {type(ee).__name__}")
                keep.append(e)
        self._push_verify_q = keep

    def _live_tick(self):
        """一轮检查：先做合集送达校验（未进群的降级普通消息重发），
        再拉最新资源推送。"""
        try:
            self._verify_forwards()
        except Exception:
            logger.debug("[resource] 送达校验跳过（本轮异常）")
        # if True:

        # ⚠️ 锁粒度改造（原先整轮持 LIVE_TICK_LOCK，含 30s+ 的网络请求，
        # 导致推送期间求片的 down 解析只能排队）：

        # 锁①：只做「配置检查 + 群号解析 + 判断是否首轮基线」（纯内存）
        # 锁外：_live_fetch()（网络，最慢 30s+）
        # 锁②：实时读 seen + pending → 过滤 → 预标记 pending（纯内存）
        # 锁外：逐条发送（网络）
        # 锁③：成功则锁内重读 seen → add → save；无论成败都撤 pending

        # 防重复推送的两道闸：
        # - 锁②用「锁内实时读」的 seen + _live_pending 过滤，不用任何锁外快照
        # （旧方案用锁①的 reserved 快照，两条 tick 的锁①都先于对方锁②时
        # 快照双双过期 → 重复推送）
        # - 锁③把 seen 的「读-改-写」整体收进锁内，防跨实例后保存覆盖先保存

        # _live_pending 只在内存：落盘会在进程崩溃后留下残留标记，
        # 永久挡住该 key（静默漏推）；不落盘最坏重发一次，与原设计一致。
        if not LIVE_TICK_LOCK.acquire(blocking=False):
            logger.info("[live] 上一轮仍在执行，跳过本轮")
            return
        try:
            # ═════════ 锁①：配置与基线判定（纯内存，微秒级） ═════════
            self._maybe_reload_cfg()
            # 开关逐轮检查：热加载关闭后立即停，启动后打开也能生效
            if not self.cfg.get("live_push_enabled", True):
                return
            # 支持多群推送：live_push_groups 为列表时逐群发送（同一资源推所有群），
            # 兼容旧的单群配置 live_push_group。群号必须是纯数字。
            raw_gids = self.cfg.get("live_push_groups")
            if not raw_gids:
                raw_gids = [self.cfg.get("live_push_group") or ""]
            if isinstance(raw_gids, (str, int)):
                raw_gids = [raw_gids]
            gids = [str(g).strip() for g in raw_gids]
            gids = [g for g in gids if g.isdigit()]
            if not gids:
                logger.error(f"[live] 即时推送群号配置非法: {raw_gids!r}，本轮跳过")
                self._notice("live_gid", f"⚠️即时推送群号配置非法：{raw_gids!r}")
                return
            # 每轮重置 down 解析配额（站点限制连续 50 次下载要人机验证）
            self._down_parsed = 0
            self._down_fail_streak = 0
            # 首轮基线判定（方案 C：锁内只判标记，不在锁内调网络）
            _seen_probe = self._load_live_seen()
            if getattr(self, "_live_seen_bad", False):
                self._alert("⚠️即时推送去重文件读取失败，本轮已中止（未建基线、未推送）")
                return
            is_baseline = not _seen_probe
            gids_snapshot = list(gids)
            # ═══════════════════════════════════════════════════════════

            # ─────── 锁外：拉取最新列表（网络，可能 30s+） ───────
            # 任一一页失败就整轮放弃，绝不用部分列表建基线
            try:
                fetched = self._live_fetch()
            except Exception as e:
                logger.warning(f"[live] 取列表失败，本轮放弃: {type(e).__name__}: {e}")
                self._notice("live_fetch", f"⚠️即时推送取列表失败：{str(e)[:120]}")
                return

            # 首轮基线：不推任何消息，直接全量写 seen（锁内读改写）
            if is_baseline:
                with LIVE_TICK_LOCK:
                    if not self._save_live_seen({r["key"] for r in fetched}):
                        self._alert("⚠️即时推送基线写入失败（磁盘/权限？），本轮中止")
                        return
                logger.info(f"[live] 建立基线，跳过历史 {len(fetched)} 条")
                return

            # ═════════ 锁②：实时过滤 + 预标记（不发送） ═════════
            with LIVE_TICK_LOCK:
                if not hasattr(self, "_live_pending"):
                    self._live_pending = set()
                # 实时读：不用锁①的旧快照，否则两条 tick 会各自按过期数据过滤
                cur_seen = self._load_live_seen()
                if getattr(self, "_live_seen_bad", False):
                    self._alert("⚠️即时推送去重文件读取失败，本轮已中止")
                    return
                rows = [r for r in fetched
                        if r["key"] not in cur_seen
                        and r["key"] not in self._live_pending]
                self._live_pending.update(r["key"] for r in rows)
            # ═══════════════════════════════════════════════════
            if not rows:
                return

            # ─────── 锁外：逐条发送（网络） ───────
            sent = 0
            # for 外层 try/finally：无论正常结束、save 失败 break、还是
            # 发送路径抛异常，都要清掉「本轮 rows 的全部预标记」。
            # 否则 break 时 rows 里**未处理**的条目 pending 标记会残留，
            # 下一轮 tick 的锁②被 `r["key"] not in self._live_pending`
            # 永久过滤 → 静默漏推（用户完全无感知）。
            try:
                # ── 组装：每部资源一个小合集节点（详情+磁力），60 分钟窗口 ──
                _batch = []
                res_nodes = []      # 本轮全部资源的小合集节点（大合集内容）
                _cutoff = time.time() - int(self.cfg.get("push_window_min", 60) or 60) * 60
                for r in rows:
                    if r.get("ezt", 0) < _cutoff:
                        continue        # 只推过去 60 分钟内的更新
                    mid = None
                    try:
                        img, txt = self._live_parts(r)
                        # 大合集套小合集（用户要求 2026-11-22）：群里只有 1 条消息。
                        # 结构（SnowLuma 规则：node.content 嵌 node 必须**纯 node**，
                        # 混入 text/image 会被拒）：
                        #   资源节点 content = [详情节点, 磁力节点]   （纯 node）
                        #   详情节点 content   = [海报?, 文字]         （可混合）
                        self_id = str(self._self_id())
                        _parts = txt.rsplit("\n\n", 1)
                        _info = _parts[0] if len(_parts) == 2 else txt
                        _link = _parts[1] if len(_parts) == 2 else ""
                        # 资源节点直接装内容（海报+信息+磁力），不再多套一层：
                        # SnowLuma 允许 content 里混合 image/text（只要不含 node）
                        _segs = []
                        if img:
                            _segs.append({"type": "image", "data": {"file": img}})
                        _body = _info
                        if _link:
                            _body += "\n\n" + _link
                        _segs.append({"type": "text", "data": {"text": _body}})
                        _t = re.sub(r"\s*更新至.*$", "",
                                    r.get("title") or "").strip()
                        res_nodes.append({"type": "node", "data": {
                            "name": _t[:24] or "更新", "uin": self_id,
                            "content": _segs}})
                        _batch.append((r, res_nodes.pop()))
                    except Exception as e:
                        logger.warning(f"[resource] [live] 构建失败: {type(e).__name__}")
                if not _batch:
                    raise RuntimeError("本轮无 60 分钟内的可推资源")
                # ── 发送：一个合集消息 = 群里只有 1 条消息 ──
                # 结构与求片一致：所有资源的封面+磁力平铺为合集条目
                # （不再包一层大合集节点——用户反馈「多了一层」）
                payload = {"messages": [n for _, n in _batch]}
                mid = None
                for _g in gids_snapshot:
                    _m = self._send_forward(("group", _g), payload)
                    if _m and not mid:
                        mid = _m
                if not mid:
                    # 合并被 QQ 风控拒绝（verify identify fail，实测可连续 2 天）
                    # → 立即降级普通消息（实测普通消息可正常送达），
                    # 每部资源 1 条（海报+信息+磁力），上限 12 条防洪泛
                    _n = self._plain_send_nodes(
                        ("group", gids_snapshot[0]), [n for _, n in _batch], 12)
                    logger.warning(f"[live] 合集被 QQ 风控拒绝，已降级普通消息 "
                                   f"{_n} 条到 {gids_snapshot[0]}")
                    if _n:
                        mid = "plain"
                # 登记送达校验（仅真实合集；QQ 风控有时「API 成功但静默吞掉」，
                # 90 秒后查群历史，未进群再降级普通消息）
                if not hasattr(self, "_push_verify_q"):
                    self._push_verify_q = []
                if mid and mid != "plain":
                    for _g in gids_snapshot:
                        self._push_verify_q.append({
                            "gid": _g, "mid": mid,
                            "outer": [n for _, n in _batch],
                            "ts": time.time(), "max_msgs": 12})
                # 锁③：整批标记已读（锁内读-改-写）
                with LIVE_TICK_LOCK:
                    if mid:
                        _latest = self._load_live_seen()
                        if not getattr(self, "_live_seen_bad", False):
                            for r, _n in _batch:
                                _latest.add(r["key"])
                            if self._save_live_seen(_latest):
                                sent = len(_batch)
                            else:
                                self._alert("⚠️即时推送去重集写入失败，本轮内容"
                                            "下轮会重推")
            finally:
                # 统一清理本轮全部预标记：
                # - 已成功的已在 seen 里，从 pending 移除无影响
                # - 未发送/失败的移除后，下一轮可正常重试
                with LIVE_TICK_LOCK:
                    self._live_pending.difference_update(x["key"] for x in rows)

            if sent:
                logger.info(f"[live] 即时推送 {sent} 条到 {','.join(gids_snapshot)}")
        finally:
            try:
                self._flush_down_cache()      # 本轮解析结果统一落盘
            except Exception:
                logger.debug("[resource] down 缓存落盘失败（忽略）")
            LIVE_TICK_LOCK.release()

    # ---------- 七味即时推送（RSS 驱动，直连不走代理） ----------
    QW_LIVE_SEEN = "/AstrBot/data/resource_search/qw_live_seen.json"
    QW_RSS_URL = "https://www.qmp4.com/rss.xml"

    QW_MAG_STORE = "/AstrBot/data/resource_search/qw_magnets.json"

    def _qw_mag_load(self) -> dict:
        try:
            with open(self.QW_MAG_STORE, encoding="utf-8") as f:
                d = json.load(f)
            return d if isinstance(d, dict) and "movies" in d else {}
        except Exception:
            return {}

    def _qw_mag_save(self, store: dict):
        try:
            # 上限保护：最多留 3000 部片的磁力指纹（store = {"baseline_ts":..,"movies":{..}}）
            movies = store.get("movies") if isinstance(store, dict) else None
            if isinstance(movies, dict) and len(movies) > 3000:
                for k in sorted(movies.keys(), key=lambda x: movies[x].get("ts", 0))[:len(movies) - 2500]:
                    movies.pop(k, None)
            tmp = self.QW_MAG_STORE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(store, f, ensure_ascii=False)
            os.replace(tmp, self.QW_MAG_STORE)
        except Exception as e:
            logger.warning(f"[qwlive] 磁力库写盘失败: {type(e).__name__}")

    def _qw_live_tick(self):
        """七味推送一轮：RSS 报更新 → 与磁力库做差量 → 新增什么推什么。

        核心语义（用户要求）：站点更新了哪些磁力，就推哪些磁力——
        每部片维护已知 btih 指纹库，RSS 报某片更新时，详情页里的
        磁力减去库里的已知项，剩下的就是本次真正新增的内容，逐条推送。
        - 新片入库（磁力全量新增）：逐条推（与不太灵逐条推种子一致）
        - 剧集追更（新增 1-3 条）：推新增的那几条
        - 仅网盘链接更新：推一条信息 + 真 115 链接
        """
        if not self.cfg.get("qw_push_enabled", True):
            return
        gids = [str(g) for g in (self.cfg.get("live_push_groups") or [])
                if str(g).isdigit()]
        if not gids:
            return
        try:
            body = self._qw_curl(self.QW_RSS_URL, "/tmp/qw_rss.xml", timeout=25)
        except Exception as e:
            logger.warning(f"[qwlive] RSS 拉取失败: {type(e).__name__}")
            return
        try:
            h = body.decode("utf-8", "replace")
        except Exception:
            return
        items = []
        for blk in re.findall(r"<item>([\s\S]*?)</item>", h):
            _g = lambda tag: (re.search(rf"<{tag}>([\s\S]*?)</{tag}>", blk) or [None, ""])[1]
            link = _g("link")
            mid = re.search(r"/mv/(\d+)\.html", link)
            if not mid:
                continue
            items.append({
                "id": mid.group(1),
                "title": _g("title").strip(),
                "pub": _g("pubDate").strip(),
                "desc": re.sub(r"<![CDATA[|]]>", "", _g("description")).strip(),
            })
        if not items:
            return
        # 读两个去重/指纹库
        try:
            with open(self.QW_LIVE_SEEN, encoding="utf-8") as f:
                seen = json.load(f) or {}
        except Exception:
            seen = {}
        mag_store = self._qw_mag_load()
        movies = mag_store.setdefault("movies", {})
        _key = lambda it: f"{it['id']}|{it['pub']}"
        news = [it for it in items if _key(it) not in seen]
        if not seen or not movies:
            # 基线条件是「两个库都非空」：只建了 seen 没建指纹库（比如升级
            # 时序）也要补建，否则差量无从算起。
            _baseline_ts = int(time.time())
            for it in items:
                seen[_key(it)] = _baseline_ts
                try:
                    d = self._qw_detail(f"qw:{it['id']}") or {}
                    bt = [re.search(r"btih:([0-9A-Za-z]+)", x.get("zlink") or "").group(1).upper()
                          for x in (d.get("all_seeds") or [])
                          if str(x.get("zlink") or "").startswith("magnet")
                          and re.search(r"btih:([0-9A-Za-z]+)", x.get("zlink") or "")]
                    movies[it["id"]] = {"name": it["title"], "b": bt, "ts": _baseline_ts}
                except Exception:
                    movies[it["id"]] = {"name": it["title"], "b": [], "ts": _baseline_ts}
                time.sleep(0.4)
            mag_store["baseline_ts"] = _baseline_ts
            self._save_qw_seen(seen)
            self._qw_mag_save(mag_store)
            logger.info(f"[qwlive] 建立基线 {len(items)} 部片（含磁力指纹），不推送")
            return
        if not news:
            return
        # ── 阶段一：算每部片的磁力差量 ──
        events = []
        for it in news[:8]:
            try:
                d = self._qw_detail if str(it["id"]).startswith("qw:") else (
                    lambda x: self._detail(x) or {})
                d = self._detail(it["id"]) or {}
                seeds = d.get("all_seeds") or []
                mags = [x for x in seeds
                        if str(x.get("zlink") or "").startswith("magnet")]
                cur = {}
                for x in mags:
                    k = re.search(r"btih:([0-9A-Za-z]+)", x.get("zlink") or "")
                    if k:
                        cur[k.group(1).upper()] = x
                _pe = movies.get(it["id"]) or {}
                prev = set(_pe.get("b") or [])
                if not prev:
                    if _pe.get("ts", 0):
                        # 上次指纹抓取失败（空库）→ 只补记不推（防全量误推）
                        prev = set(cur.keys())
                    else:
                        # 全新片：更新时间晚于基线才推全量，早于基线只记录
                        _pub_ts = 0
                        try:
                            from datetime import datetime as _dt3
                            _pub_ts = int(_dt3.strptime(
                                it.get("pub") or "", "%Y-%m-%d %H:%M:%S").timestamp())
                        except Exception:
                            _pub_ts = int(time.time())
                        _bts = int(mag_store.get("baseline_ts") or 0)
                        if _bts and _pub_ts < _bts:
                            prev = set(cur.keys())
                new_mags = [cur[k] for k in cur if k not in prev]
                movies[it["id"]] = {"name": it["title"],
                                    "b": list(cur.keys()), "ts": int(time.time())}
                seen[_key(it)] = int(time.time())
                if new_mags:
                    events.append({"it": it, "d": d, "new_mags": new_mags})
            except Exception as e:
                logger.warning(f"[qwlive] 差量计算失败 {it['title'][:16]}: {type(e).__name__}")
        # 无新增磁力的更新静默跳过（防老片碰一下页面就推）
        if not events:
            self._save_qw_seen(seen)
            self._qw_mag_save(mag_store)
            return

        # ── 阶段二：组装「大合集套小合集」——群里只有 1 条消息 ──
        _mag_cap = 10          # 每部片最多列 10 条磁力（防长剧集刷屏）
        # 结构（实测 SnowLuma 规则：node.content 里嵌 node 必须**纯 node**，
        # 混入 text/image 会被拒）：
        #   大合集节点 content = [资源节点, 资源节点, ...]          （纯 node）
        #   资源节点 content   = [详情节点, 磁力节点, ...]           （纯 node）
        #   详情节点 content   = [海报?, 文字]                        （可混合）
        self_id = str(self._self_id())
        _per_coll = int(self.cfg.get("qw_push_cap", 20) or 20)
        batches = [events[i:i + _per_coll]
                   for i in range(0, len(events), _per_coll)]
        sent = 0
        for batch in batches:
            res_nodes = []
            for idx, ev in enumerate(batch, 1):
                it, d, new_mags = ev["it"], ev["d"], ev["new_mags"]
                _t = re.sub(r"\s*更新至.*$", "", it.get("title") or "").strip()
                seeds_all = [x for x in (d.get("all_seeds") or [])
                             if str(x.get("zlink") or "").startswith("magnet")]
                pans115 = [pp for k, lst in (d.get("movies_online_seed") or {}).items()
                           for pp in (lst or [])
                           if self._pan_kind(pp.get("link") or "") == "115"]
                is_ser = d.get("type") == 2
                _it = {"title": _t, "years": d.get("years") or "",
                       "image": d.get("image") or ""}
                if seeds_all:
                    seeds_all[0] = {**seeds_all[0], "ezt": (it.get("pub") or "")}
                _cv = self._cover_text(_it, d, seeds_all, pans115, is_ser, 600)
                img = self._img_url(d.get("image") or "")
                # 资源节点直接装内容（海报+完整信息+磁力+115），
                # 不再嵌「详情」子节点层（用户反馈多了一层）
                _segs = []
                if img:
                    _segs.append({"type": "image", "data": {"file": img}})
                _body = _cv
                _upd = re.search(r"(更新至[^\s]{1,14})", it.get("title") or "")
                if _upd:
                    _body += f"\n更新：{_upd.group(1)}（{it.get('pub','')[:16]}）"
                _segs.append({"type": "text", "data": {"text": _body}})
                for sd in new_mags[:_mag_cap]:
                    _segs.append({"type": "text",
                                  "data": {"text": "\n" + self._link_text(sd, "磁力")}})
                for _pp in pans115[:3]:
                    _segs.append({"type": "text",
                                  "data": {"text": "\n" + self._link_text(
                                      {"seed_name": "115网盘",
                                       "link": _pp.get("link") or ""}, "115")}})
                res_nodes.append({"type": "node", "data": {
                    "name": _t[:24] or "更新", "uin": self_id, "content": _segs}})
            big = {"type": "node", "data": {
                "name": f"不太灵·更新合集（{len(batch)}部）", "uin": self_id,
                "content": res_nodes}}
            payload = {"messages": [big]}
            if not hasattr(self, "_push_verify_q"):
                self._push_verify_q = []
            for g in gids:
                r = self._send_forward(("group", g), payload)
                _mid = (r or {}).get("message_id") if isinstance(r, dict) else None
                if _mid:
                    self._push_verify_q.append({
                        "gid": g, "mid": _mid, "outer": res_nodes,
                        "ts": time.time(), "max_msgs": 12})
            sent += len(batch)
            self._save_qw_seen(seen)
            self._qw_mag_save(mag_store)
            time.sleep(1.0)
        logger.info(f"[qwlive] 即时推送 {sent} 部到 {','.join(gids)}（大合集）")
        # 送达校验登记（取每批的 outer 由 _send_forward 后补 —— 见下方）
        # 裁剪
        if len(seen) > 2000:
            for k, _ in sorted(seen.items(), key=lambda kv: kv[1])[:len(seen) - 1500]:
                seen.pop(k, None)
        self._save_qw_seen(seen)
        self._qw_mag_save(mag_store)
        if sent:
            logger.info(f"[qwlive] 七味即时推送 {sent} 条到 {','.join(gids)}")

    def _save_qw_seen(self, seen: dict):
        try:
            tmp = self.QW_LIVE_SEEN + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(seen, f, ensure_ascii=False)
            os.replace(tmp, self.QW_LIVE_SEEN)
        except Exception as e:
            logger.warning(f"[qwlive] 去重库写盘失败: {type(e).__name__}")

    def _qw_live_parts(self, it: dict, sd: dict) -> tuple:
        """把一条七味更新变成（海报, 文案）——格式与不太灵推送完全一致：

        名称：XX
        类型：A / B
        地区：X
        语言：X
        上映日期：X
        豆瓣X分
        剧情简介：…
        （空行）
        文件名：release.name…
        大小：4.72GB
        发布时间：2026-11-15 14:52
        分辨率：3840 x 2160 (16:9)
        帧　率：25.000 fps
        （空行）
        magnet:?xt=…
        """
        d = self._qw_detail(f"qw:{it['id']}") or {}
        rows = []
        t = re.sub(r"\s*更新至.*$", "", it.get("title") or "").strip()
        rows.append(f"名称：{t}")
        _cls = (d.get("class") or "").replace(",", " / ").replace("，", " / ")
        _cls = re.sub(r"\s*/\s*", " / ", _cls).strip()

        def add(label, val):
            v = str(val or "").strip()
            if v and v not in ("None", "null", "0"):
                rows.append(f"{label}：{v}")
        add("类型", _cls)
        add("地区", d.get("production_area"))
        add("语言", d.get("language"))
        rel = re.sub(r"[（(].*?[）)]", "", str(d.get("release") or "")).strip()
        add("上映日期", rel)

        def _score(x):
            try:
                f = float(x)
                return ("%g" % f) if f > 0 else ""
            except Exception:
                return ""
        _sc = [f"豆瓣{_score(d.get('doub_score'))}分"] if _score(d.get("doub_score")) else []
        if _sc:
            rows.append("，".join(_sc))
        _a = (d.get("abstract") or "").strip().replace("\n", " ")
        _b = (it.get("desc") or "").strip().replace("\n", " ")
        # 像代码/乱码的摘要直接作废（var maccms=... 之类）
        for _bad in (_a,):
            if re.search(r"var\s|maccms|\{\s*['\"]|function\s", _bad):
                _a = ""
        brief = _a if len(_a) >= len(_b) else _b
        brief = brief.strip("\u201c\u201d\"")
        if len(brief) > 500:
            brief = brief[:500] + "…"
        if brief:
            rows.append(f"剧情简介：{brief}")

        zname = sd.get("zname") or ""
        zsize = sd.get("zsize") or ""
        if not zsize:
            _m2 = re.search(r"[\[(]([0-9]+(?:\.[0-9]+)?\s*[KMGT](?:i?B)?)[\])]", zname, re.I)
            zsize = _m2.group(1) if _m2 else ""
        zsize = zsize or "-"
        # 发布时间 = RSS 的更新时间戳（精确到秒）
        stamp = ""
        try:
            from datetime import datetime as _dt
            stamp = _dt.strptime(it.get("pub") or "", "%Y-%m-%d %H:%M:%S").strftime("%Y-%m-%d %H:%M")
        except Exception:
            stamp = (it.get("pub") or "-")[:16]
        # 分辨率/帧率：按文件名推导（与不太灵推送同款兜底）
        blob = zname
        if re.search(r"2160P|4K|UHD", blob, re.I):
            dim = "3840 x 2160 (16:9)"
        elif re.search(r"1080P", blob, re.I):
            dim = "1920 x 1080 (16:9)"
        elif re.search(r"720P", blob, re.I):
            dim = "1280 x 720 (16:9)"
        else:
            dim = ""
        m_fps = re.search(r"(\d{2,3})\s*(?:fps|FPS|帧)", zname)
        fps = f"{int(m_fps.group(1))}.000 fps" if m_fps else ""

        rows += ["", f"文件名：{zname}",
                 f"大小：{zsize}",
                 f"发布时间：{stamp or '-'}"]
        if dim:
            rows.append(f"分辨率：{dim}")
        if fps:
            rows.append(f"帧　率：{fps}")
        rows += ["", sd.get("zlink") or ""]
        img = self._img_url(d.get("image") or "")
        return img, "\n".join(rows)

    def _qw_live_info(self, it: dict, d: dict) -> tuple:
        """推送合集封面节点的内容：返回 (海报URL, 影片信息文案)"""
        rows = []
        t = re.sub(r"\s*更新至.*$", "", it.get("title") or "").strip()
        rows.append(f"名称：{t}")
        _cls = (d.get("class") or "").replace(",", " / ").replace("，", " / ")
        _cls = re.sub(r"\s*/\s*", " / ", _cls).strip()

        def add(label, val):
            v = str(val or "").strip()
            if v and v not in ("None", "null", "0"):
                rows.append(f"{label}：{v}")
        add("类型", _cls)
        add("地区", d.get("production_area"))
        add("语言", d.get("language"))
        rel = re.sub(r"[（(].*?[）)]", "", str(d.get("release") or "")).strip()
        add("上映日期", rel)

        def _score(x):
            try:
                f = float(x)
                return ("%g" % f) if f > 0 else ""
            except Exception:
                return ""
        if _score(d.get("doub_score")):
            rows.append(f"豆瓣{_score(d.get('doub_score'))}分")
        _a = (d.get("abstract") or "").strip().replace("\n", " ")
        _b = (it.get("desc") or "").strip().replace("\n", " ")
        if re.search(r"var\s|maccms|\{\s*['\"]|function\s", _a):
            _a = ""
        brief = _a if len(_a) >= len(_b) else _b
        brief = brief.strip("\u201c\u201d\"")
        if len(brief) > 500:
            brief = brief[:500] + "…"
        if brief:
            rows.append(f"剧情简介：{brief}")
        img = self._img_url(d.get("image") or "")
        return img, "\n".join(rows)

    def _qw_live_pick(self, seeds: list, limit: int = 3) -> list:
        """一条更新里挑代表磁力：站点按「中字4K → 中字1080P → …」分组，
        顺序靠前的就是最高画质，取前 limit 条、按 btih 去重。"""
        out, seen = [], set()
        for sd in seeds:
            zl = str(sd.get("zlink") or "")
            if not zl.startswith("magnet"):
                continue
            k = re.search(r"btih:([0-9A-Za-z]+)", zl)
            k = (k.group(1).upper() if k else zl)
            if k in seen:
                continue
            seen.add(k)
            out.append(sd)
            if len(out) >= limit:
                break
        return out

    async def _qw_live_loop(self):
        await asyncio.sleep(45)
        while True:
            try:
                await asyncio.to_thread(self._qw_live_tick)
            except Exception as e:
                logger.warning(f"[qwlive] 轮询异常: {type(e).__name__}: {e}")
            await asyncio.sleep(self._cfg_int("qw_poll_sec", 120, 30))

    async def _live_loop(self):
        await asyncio.sleep(30)
        while True:
            try:
                await asyncio.to_thread(self._live_tick)
            except Exception as e:
                logger.warning(f"[live] 轮询异常: {type(e).__name__}: {e}")
            await asyncio.sleep(self._cfg_int("live_poll_sec", 60, 30))

    def _build_batch(self, hours: int = 1):
        """从"最新资源列表"取最近 N 分钟内发布的资源（严格按 ezt 时间戳）"""
        minutes = int(self.cfg.get("push_window_minutes") or hours * 60)
        cutoff = int(time.time()) - minutes * 60
        rows = []
        self._last_build_error = ""
        for sc in (1, 2):  # 1=电影 2=电视剧
            for page in range(1, 4):
                try:
                    d = self._api("getTList", {"sc": sc, "page": page})
                except Exception as e:
                    # 任一分页失败就整轮失败：只拿部分列表去推送并写 seen，
                    # 会让失败页里的资源永久漏推（下轮已被记为已推）。
                    self._last_build_error = f"{type(e).__name__}: {e}"
                    logger.warning(f"[resource] 取资源列表失败 sc={sc} page={page}: {e}")
                    raise RuntimeError(self._last_build_error) from e
                if d.get("success") is False:
                    self._last_build_error = f"接口返回失败: {str(d.get('message') or d)[:80]}"
                    logger.warning(f"[resource] getTList 返回失败 sc={sc} page={page}: "
                                   f"{str(d.get('message'))[:60]}")
                    raise RuntimeError(self._last_build_error)
                lst = ((d.get("data") or {}).get("list") or [])
                if not lst:
                    break
                bad = sum(1 for x in lst if not x.get("zname") or not x.get("ezt"))
                if bad and bad * 2 >= len(lst):
                    self._notice("fields",
                                 f"⚠️站点接口字段可能变更：{bad}/{len(lst)} 条缺 zname 或 ezt\n"
                                 f"取数正常但内容异常，请检查解析逻辑")
                for it in lst:
                    # 严格按时间戳判断：只取最近 60 分钟内发布的
                    if int(it.get("ezt") or 0) < cutoff:
                        continue
                    zname = it.get("zname") or ""
                    if any(w in zname for w in self.EXCLUDE_WORDS):
                        continue
                    if not it.get("zlink"):
                        continue
                    rows.append({
                        "title": it.get("title") or "",
                        "zname": zname,
                        "zlink": it.get("zlink") or "",
                        "zsize": it.get("zsize") or "-",
                        "conta": it.get("conta") or "",
                        "pica": self._img_url(it.get("epic") or it.get("pica")),
                        "eztime": it.get("eztime") or "",
                        "ezt": int(it.get("ezt") or 0),
                        "sc": sc,
                        "key": it.get("zlink") or str(it.get("id")),
                    })
        rows.sort(key=lambda r: r["ezt"], reverse=True)
        return rows

    def _release_of(self, title: str) -> str:
        """查影片上映时间，缓存 6 小时"""
        cache = getattr(self, "_rel_cache", None)
        if cache is None:
            cache = self._rel_cache = {}
        hit = cache.get(title)
        if hit and time.time() - hit[0] < 21600:
            return hit[1]
        rel = ""
        try:
            _used, items = self._search(title)
            for it in items:
                if (it.get("title") or "") == title and it.get("release"):
                    rel = str(it["release"])
                    break
            if not rel and items and items[0].get("release"):
                rel = str(items[0]["release"])
        except Exception as e:
            logger.warning(f"[resource] 查询上映信息失败（该资源将跳过）: {type(e).__name__}")
            pass
        if len(cache) > 500:
            self._rel_cache = {k: v for k, v in cache.items()
                               if time.time() - v[0] < 21600}
            cache = self._rel_cache
        cache[title] = (time.time(), rel)
        return rel

    @staticmethod
    def _fmt_release(raw: str) -> str:
        """'2025-04-10(印度), 2025-04-11(美国)' → '2025-04-10'"""
        m = re.search(r"(\d{4})[-/年](\d{1,2})[-/月](\d{1,2})", raw or "")
        if not m:
            return ""
        return f"{m.group(1)}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"

    def _push_cover_row(self, links: list) -> str:
        r = links[0]
        zname = r.get("zname") or ""
        res = ""
        if re.search(r"2160P|4K", zname, re.I):
            res = "4K"
        elif re.search(r"1080P", zname, re.I):
            res = "1080P"
        if re.search(r"DoVi|杜比视界", zname, re.I):
            res += ".DoVi"
        elif re.search(r"HDR", zname, re.I):
            res += ".HDR"
        kind = "剧集" if r.get("sc") == 2 else "电影"
        ezt = int(r.get("ezt") or 0)
        stamp = ""
        if ezt:
            from datetime import datetime as _dt
            _t = _dt.fromtimestamp(ezt)
            stamp = _t.strftime("%H:%M") if _t.date() == _dt.now().date() else _t.strftime("%m-%d %H:%M")
        desc = (r.get("conta") or "").strip().replace("\n", " ")
        desc = desc.strip('\u201c\u201d"')
        if len(desc) > 800:
            desc = desc[:800] + "…"
        lines = [f"名称：{r['title']}"]
        meta = "｜".join(x for x in (res, kind) if x)
        if meta:
            lines.append(meta)
        info = self._info_of(r["title"])
        for extra in self._meta_lines(info):
            lines.append(extra)
        if stamp:
            lines.append(f"更新时间：{stamp}")
        lines.append(f"共 {len(links)} 条资源")
        if desc:
            lines.append("")
            lines.append(f"剧情简介：“{desc}”")
        return "\n".join(lines)

    def _push_link_row(self, r: dict) -> str:
        zname = r["zname"]
        res = ""
        if re.search(r"2160P|4K", zname, re.I):
            res = "4K"
        elif re.search(r"1080P", zname, re.I):
            res = "1080P"
        return (f"【磁力】{zname}\n"
                f"【{r['zsize']}】{res or '-'}\n"
                f"{r['zlink']}")

    def _push_card_row(self, r: dict) -> str:
        zname = r["zname"]
        res = ""
        if re.search(r"2160P|4K", zname, re.I):
            res = "4K"
        elif re.search(r"1080P", zname, re.I):
            res = "1080P"
        elif re.search(r"720P", zname, re.I):
            res = "720P"
        if re.search(r"DoVi|杜比视界", zname, re.I):
            res += ".DoVi"
        elif re.search(r"HDR", zname, re.I):
            res += ".HDR"
        subs = ""
        sm = re.search(r"(内封[^\[\]（）()]{0,16}字幕|简繁英[^\[\]（）()]{0,10}字幕|中英字幕|中文字幕|简繁字幕|简中字幕)", zname)
        if sm:
            subs = sm.group(1)
        elif "中字" in zname:
            subs = "中字"
        is_ep = bool(re.search(r"第\s*\d+\s*集|S\d{1,2}E\d{1,3}", zname))
        kind = "剧集" if (r.get("sc") == 2 or is_ep) else "电影"
        meta = "".join(f"【{x}】" for x in (res, subs, kind) if x)

        desc = (r.get("conta") or "").strip().replace("\n", " ")
        desc = desc.strip('\u201c\u201d"')
        if len(desc) > 160:
            desc = desc[:160] + "…"

        lines = [f"名称：{r['title']}"]
        if meta:
            lines.append(meta)
        ezt = int(r.get("ezt") or 0)
        if ezt:
            from datetime import datetime as _dt
            _t = _dt.fromtimestamp(ezt)
            stamp = _t.strftime("%H:%M") if _t.date() == _dt.now().date() else _t.strftime("%m-%d %H:%M")
            lines.append(f"更新时间：{stamp}")
        if desc:
            lines.append("")
            lines.append(f"描述：“{desc}”")
        lines.append("")
        lines.append("磁力：")
        lines.append(f"【{zname}】")
        lines.append(r["zlink"])
        lines.append("")
        lines.append(f"📂 大小：{r['zsize']}")
        tags = [f"#{r['title']}"]
        if res:
            tags.append("#" + res.replace(".", " #"))
        lines.append("🏷️ 标签：" + " ".join(dict.fromkeys(tags)))
        return "\n".join(lines)

    def _save_sample(self, gid: str, part: list):
        """留存本次推送内容，便于事后回放（保留最近 N 份）"""
        if not self.cfg.get("sample_enabled", True):
            return
        try:
            d = "/AstrBot/data/resource_search/samples"
            os.makedirs(d, exist_ok=True)
            ts = time.strftime("%Y%m%d-%H%M%S")
            items = []
            for title, links in part:
                items.append({"title": title, "links": [
                    {"zname": r["zname"][:120], "link": r["zlink"],
                     "size": r["zsize"], "ezt": r["ezt"]} for r in links]})
            path = f"{d}/{ts}-{gid}.json"
            with open(path, "w", encoding="utf-8") as f:
                json.dump({"ts": ts, "gid": gid, "items": items}, f,
                          ensure_ascii=False, indent=1)
            keep = max(1, int(self.cfg.get("sample_keep", 30)))
            files = sorted(x for x in os.listdir(d) if x.endswith(".json"))
            for old in files[:-keep]:
                try:
                    os.remove(os.path.join(d, old))
                except Exception:
                    logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                    pass
        except Exception as e:
            logger.warning(f"[resource] 保存推送样本失败: {e}")

    def _push_once(self, limit: int | None = None, hours: int | None = None) -> int:
        """推送：一个合集，内含若干资源子集，子集内逐条带图链接"""
        gids = [str(x) for x in (self.cfg.get("push_groups") or [])]
        if not gids:
            return 0
        self._ensure()
        cap = int(limit if limit is not None else self.cfg.get("push_max_cards", 0))
        if cap <= 0:
            cap = 10 ** 6
        chunk = int(self.cfg.get("push_chunk", 50))
        chunk = max(1, min(chunk, 200))     # 防止 0/负数导致 range 抛异常

        # 读失败返回 None：不能当空集，否则会把整个取材窗口的资源整批重推
        seen = self._load_seen()
        if seen is None:
            self._alert("⚠️推送去重文件读取失败，本轮跳过（避免整批重推）")
            return 0
        try:
            batch = self._build_batch()
        except Exception as e:
            self._alert(f"⚠️取资源失败，本轮不推送（避免漏推）\n{str(e)[:120]}")
            return 0
        rows = [r for r in batch if r["key"] not in seen][:cap]
        if not rows:
            err = getattr(self, "_last_build_error", "")
            if err:
                self._alert(f"⚠️取资源失败，本轮无推送\n{err[:120]}")
            return 0

        grouped = {}
        for r in rows:
            grouped.setdefault(r["title"], []).append(r)

        total = 0
        failed = []          # 失败的群（去重后参与告警判断）
        ok_by_gid = {gid: set() for gid in gids}   # 每群各自真正发成功的 key
        for gid in gids:
            items = list(grouped.items())
            for i in range(0, len(items), chunk):
                part = items[i:i + chunk]
                nodes = []
                for title, links in part:
                    label = title[:24]
                    if len(links) > 1:
                        label = f"{title}｜{len(links)}条"[:24]
                    link_nodes = []
                    pica = links[0].get("pica") or ""
                    if pica:
                        link_nodes.append({"type": "node",
                                           "data": {"name": (links[0].get("zname") or title)[:24],
                                                    "uin": self._self_id(),
                                                    "content": [
                                                        {"type": "image",
                                                         "data": {"file": pica}},
                                                        {"type": "text",
                                                         "data": {"text": self._push_cover_row(links)}}]}})
                    for r in links:
                        link_nodes.append({"type": "node",
                                           "data": {"name": label, "uin": self._self_id(),
                                                    "content": [{"type": "text",
                                                                 "data": {"text": self._push_link_row(r)}}]}})
                    nodes.append({"type": "node",
                                  "data": {"name": label, "uin": self._self_id(),
                                           "content": link_nodes}})
                data = self._send_forward(("group", gid), {"messages": nodes})
                if data:
                    n = sum(len(v) for _, v in part)
                    total += n
                    for _t, ls in part:
                        for r in ls:
                            ok_by_gid[gid].add(r["key"])
                    self._bump("push", n)
                    self._save_sample(gid, part)
                    logger.info(f"[resource] 推送完成：{gid} 合集 {len(nodes)} 个资源 / {n} 条链接")
                else:
                    self._bump("push_fail")
                    logger.warning(f"[resource] {gid} 推送失败")
                    if gid not in failed:
                        failed.append(gid)
                time.sleep(float(self.cfg.get("card_gap_sec", 1.2)))
        # 只有「所有群都发成功」的资源才记入去重，保证失败群下一轮能补发。
        # 代价是成功的群可能重复收到一次，但比某一个群永久漏推要好。
        if ok_by_gid:
            common = set.intersection(*ok_by_gid.values())
            seen |= common
        if not self._save_seen(seen):
            self._alert("⚠️推送去重文件写入失败，本轮结果未记录（下轮可能重复推送）")
        if failed and len(failed) == len(gids):
            self._alert(f"⚠️推送全部失败（{len(failed)} 个群）")
        elif failed:
            self._alert(f"⚠️部分群推送失败：{','.join(failed)}（下轮会重试）")
        return total

    async def _push_loop(self):
        await asyncio.sleep(90)  # 启动后等一会儿再跑，避开重启高峰
        while True:
            try:
                self._maybe_reload_cfg()
                # 「关闭推送」把 push_groups 置空后，本轮直接跳过，不再推送
                if self.cfg.get("push_groups"):
                    await asyncio.to_thread(self._push_once)
            except Exception as e:
                logger.error(f"[resource] 定时推送异常: {e}")
                try:
                    self._alert(f"⚠️推送任务异常：{type(e).__name__}: {str(e)[:100]}")
                except Exception:
                    logger.debug("[resource] 已忽略一处异常（该分支无返回值）")
                    pass
            await asyncio.sleep(self._cfg_int("push_interval_sec", 3600, 60))

    @filter.on_astrbot_loaded()
    async def _start_push(self):
        # 常驻启动：push_groups 在 loop 内逐轮判断。启动时为空也建任务，
        # 否则之后用 admin「加推送群」或热加载加群，推送永远起不来。
        global _PUSH_TASK
        if _PUSH_TASK is None or _PUSH_TASK.done():
            _PUSH_TASK = asyncio.create_task(self._push_loop())
            logger.info(
                f"[resource] 定时推送轮询已启动：群 {self.cfg.get('push_groups') or []}，"
                f"间隔 {self.cfg.get('push_interval_sec', 3600)} 秒"
            )

    # ---------- 自身消息轮询（协议端不上报自身消息时兜底） ----------
    HELP_TEXT = (
        "📖 机器人使用方法\n"
        "\n【求片】\n"
        "· 直接发：求 片名 / 找 片名（不用 @ 我）\n"
        "· 口语也行：有 片名 吗 / 谁有 片名\n"
        "· 指定来源：求 网盘 片名（推荐，直接转存）\n"
        "          求 本地库 片名 / 求 七味 片名 / 求 不太灵 片名\n"
        "          求 磁力 片名（仅本群管理员）\n"
        "· 指定集数：求 片名 第6集 / 求 片名 第2季\n"
        "· 资源 100 秒后自动撤回，需要的先存\n"
        "\n【115 网盘】每人可绑自己的号\n"
        "· 115登录 — 查看登录方式（扫码/密码/cookie）\n"
        "· 115账号 — 查看我已绑定的\n"
        "· 存 <115分享链接> [访问码] — 转存到我网盘\n"
        "\n资源来源：不太灵（主）→ 本地库 → 七味（备）"
    )

    SELF_SKIP_RE = re.compile(
        r"^(没有找到符合条件的资源|不要重复发送相同搜索指令|这次没弄成|"
        r"可用指令：|"
        r"站点暂时不可用|已收录：|"
        # 机器人自己发的各类话术，必须全部排除：
        # 「使用说明」里含「求 片名」「找 片名」「谁有」等触发词，
        # 不排除会被自身轮询当成求片，搜不到又回一句「没有找到」。
        r"资源发在群里啦|🔍 正在查询|正在查七味|主站没有|"
        r"发送失败了|找到资源了但发送失败|站点收录了这部|"
        # /help 的回复正文（含「求 片名」「找 片名」等触发词）同样要排除，
        # 否则机器人发完说明，自己轮询又把说明当求片，多回一条「没有找到」。
        r"📖|机器人使用方法|求片用法|【求片】|"
        r"⚠️|✅|📊|📈|ℹ️)"
    )

    SELF_CMD_RE = re.compile(
        r"^(搜|搜索|求|找|找一下|要|帮我找|麻烦找|有没有|求一下|来个|给我|给我找|"
        r"想要|寻|寻一下|安排|安排一下|查|查一下|分享|分享一下|求分享|大佬分享|"
        r"谁有|哪位有|分一下|分一个)"
    )

    def _ob(self, action: str, payload: dict):
        url = f"{self.cfg['snowluma_http'].rstrip('/')}/{action}"
        req = urllib.request.Request(
            url, data=json.dumps(payload).encode(),
            headers={"Authorization": f"Bearer {self.cfg['onebot_token']}",
                     "Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.load(r)

    def _self_group_scan(self):
        """扫描群里"机器人自己发的"求片指令，代为执行。

        自己没法 @ 自己，所以这里不要求 @，只看有没有触发词。
        去重不再靠「按时间推进」（群里别人说话会把进度推到自己消息之后，
        导致自己的指令被跳过），改用 message_id + 只处理最近 10 分钟的消息。
        """
        self_id = str(self._self_id())
        seen = getattr(self, "_self_seen", None)
        if seen is None:
            # 首次运行：把历史里自己发的消息全部标记为已处理，避免重启后重放旧指令
            marked = 0
            # 只标记 2 分钟前的历史，最近 2 分钟内的留给主循环处理。
            # 否则每次重启都会把「重启前刚发的求片指令」当成历史永久跳过。
            grace = time.time() - 120
            for gid in [str(x) for x in self.cfg["group_ids"]]:
                try:
                    d = self._ob("get_group_msg_history",
                                 {"group_id": int(gid), "count": 20})
                except Exception as e:
                    logger.warning(f"[resource] 读取群历史失败（本轮可能漏掉求片）: {type(e).__name__}")
                    continue
                for mm in ((d.get("data") or {}).get("messages") or []):
                    if str((mm.get("sender") or {}).get("user_id")) != self_id:
                        continue
                    if float(mm.get("time") or 0) >= grace:
                        continue        # 最近的指令交给主循环，别标记
                    _mark_processed(f"{gid}:{mm.get('message_id')}")
                    marked += 1
            self._self_seen = {str(g): time.time() for g in self.cfg["group_ids"]}
            logger.info(f"[resource] 自身消息基线已建立（标记历史 {marked} 条）")
            return
        for gid in [str(x) for x in self.cfg["group_ids"]]:
            try:
                d = self._ob("get_group_msg_history", {"group_id": int(gid), "count": 20})
            except Exception as e:
                logger.warning(f"[resource] 读取群历史分页失败（本轮可能漏报）: {type(e).__name__}")
                continue
            msgs = ((d.get("data") or {}).get("messages") or [])
            recent_cut = time.time() - 600      # 只处理最近 10 分钟的，不重放旧消息
            # 先挑出「自己发的、且不是机器人自动发的」消息，再只取最新一条。
            # 机器人自动发的（资源合集 / 提示话术）不算，避免自问自答。
            mine = []
            for mm in msgs:
                t = float(mm.get("time") or 0)
                if t < recent_cut:
                    continue
                if str((mm.get("sender") or {}).get("user_id")) != self_id:
                    continue
                text = ""
                for seg in (mm.get("message") or []):
                    if seg.get("type") == "text":
                        text += seg.get("data", {}).get("text", "")
                text = text.strip()
                if not text:
                    continue
                if self.SELF_SKIP_RE.match(text):
                    continue        # 机器人固定话术
                if "magnet:" in text or "【磁力】" in text or "【115】" in text:
                    continue        # 机器人发的资源链接
                mine.append((t, mm, text))
            if not mine:
                continue
            # 逐条处理所有「未处理过 + 带触发词」的自发消息（从新到旧）。
            # 去重靠 _mark_processed 的 LRU，所以连续发多条不会互相顶掉；
            # 每分钟 5 条的限流仍在，超出的留到下轮重试（不标记已处理）。
            for _t, mm, text in sorted(mine, key=lambda x: x[0], reverse=True):
                mid = mm.get("message_id")
                if not self._has_trigger(text):
                    continue
                if f"{gid}:{mid}" in _PROCESSED_IDS:
                    continue                # 已处理过，跳过（不占限流额度）
                now_ts = time.time()
                win = getattr(self, "_self_rate", None)
                if win is None:
                    win = self._self_rate = {}
                lst = [x for x in win.get(gid, []) if now_ts - x < 60]
                if len(lst) >= 5:
                    logger.warning(f"[resource] {gid} 自身指令过于频繁，暂停本分钟")
                    win[gid] = lst
                    break                   # 本轮到此为止，其余下轮重试
                lst.append(now_ts)
                win[gid] = lst
                # 消息 ID 去重（LRU：按加入顺序淘汰最老的），防止重复处理
                if not _mark_processed(f"{gid}:{mid}"):
                    continue
                logger.info(f"[resource] 自身群指令 {gid}: {text[:30]!r}")
                try:
                    self._run_self_search(gid, text)
                except Exception as e:
                    logger.warning(f"[resource] 自身指令处理失败: {e}")
            # 去重完全依赖 _PROCESSED_IDS；不再按消息时间推进 seen
            # （否则群里别人说话会把进度推到自己消息之后，漏掉自己的指令）

    def _queue_recall(self, gid, mid):
        """把消息加入待撤回队列（供子线程调用，主循环里真正 create_task）"""
        # 用户要求「都不用撤回，发出去就不用管了」：recall_after_sec<=0 时
        # 所有路径统一不排撤回（含自身消息求片，之前就是它漏了）
        if self._cfg_int("recall_after_sec", 0, 0) <= 0:
            return
        with _STATE_LOCK:
            self._pending[str(mid)] = {
                "gid": str(gid),
                "due": time.time() + self._cfg_int("recall_after_sec", 100, 1)
            }
        self._save_pending()
        queue = getattr(self, "_recall_queue", None)
        if queue is None:
            queue = self._recall_queue = []
        with _STATE_LOCK:
            queue.append((gid, mid))

    def _run_self_search(self, gid: str, text: str, prefer=None):
        # 求片已停用（search_enabled=false）→ 自轮询求片路径整体短路。
        # 不短路的话：QQ 重登后群历史时窗回退，几天前机器人自己的求片消息
        # 会被重新处理 → 随机往群里发「没有找到符合条件的资源」（实测 12-03）。
        if not self.cfg.get("search_enabled", True):
            return
        # 机器人自己的固定话术不当作求片（否则"重新搜索"会被当指令，形成自循环）
        if self.SELF_SKIP_RE.match((text or "").strip()):
            return
        # 无触发词一律不进行求片（每分钟 5 条限流已在扫描层做，这里不重复计数）
        if not self._has_trigger(text):
            return

        if prefer is None:
            prefer, text = self._parse_source(text)
        # 自身求片同样要密钥：不带密钥即使主人发的也不开 bbd/pansou
        _user_key, text = self._parse_bbd_key(text)
        _bbd_ok = (str(gid) == "548386167"
                   and prefer in ("bbd", "pansou")
                   and _user_key == (self.cfg.get("bbd_key") or ""))
        if prefer in ("bbd", "pansou") and not _bbd_ok:
            logger.info(f"[resource] 自身指令 {prefer} 源需密钥，忽略群 {gid}")
            prefer = None
        payload = self._extract_title(text) or text
        season, episode, want_all = self._parse_cond(text)
        if not (season or episode or want_all) and not self._plausible(payload):
            return
        kw = self._strip_desc(self._strip_cond(payload))
        if not kw or len(kw) < 2:
            return
        items, used_kw, _src = self._search_sources(kw, prefer, owner=_bbd_ok)
        self._bump("search")
        if items:
            self._bump("search_hit")
        if not items:
            mid = self._send_text(("group", gid), "没有找到符合条件的资源")
            if mid:
                self._queue_recall(gid, mid)
            return
        items = sorted(items, key=lambda x: (x.get("seed_updated_at") or ""), reverse=True)
        sent, mids, need_hint, has_content = self._send_search(
            ("group", gid), items, (season, episode, want_all), self._self_id(), f"搜:{used_kw}")
        for m in mids:
            self._queue_recall(gid, m)
        if sent == 0 and not has_content:
            # 主源只有条目没有种子 → 换源重试
            _alt = self._alt_sources(used_kw, owner=_bbd_ok)
            if _alt:
                sent, mids, need_hint, has_content = self._send_search(
                    ("group", gid), _alt, (season, episode, want_all),
                    self._self_id(), f"搜:{used_kw}")
                for m in mids:
                    self._queue_recall(gid, m)
        if sent == 0:
            tip = ("发送失败了，稍后再试" if has_content
                   else "站点收录了这部，但暂时没有可用链接")
            _mid = self._send_text(("group", gid), tip)
            if _mid:
                self._queue_recall(gid, _mid)
            logger.warning(f"[resource] 自身求片发送失败（{used_kw}）")
        logger.info(f"[resource] 自身指令已发送 {sent} 条到 {gid}（{self.cfg.get('recall_after_sec',100)} 秒后撤回）")

    async def _self_loop(self):
        await asyncio.sleep(12)
        while True:
            try:
                # 开关逐轮检查（热加载关闭后立即停止扫群）
                if self.cfg.get("self_poll_enabled", True):
                    await asyncio.to_thread(self._self_group_scan)
            except Exception as e:
                logger.error(f"[resource] 自身消息轮询异常: {e}")
            # 在事件循环里排撤回任务（子线程里不能 create_task）
            queue = getattr(self, "_recall_queue", None)
            if queue:
                with _STATE_LOCK:
                    self._recall_queue = []
                for gid, mid in queue:
                    asyncio.create_task(self._recall_later(gid, mid))
            await asyncio.sleep(self._cfg_int("self_poll_sec", 15, 5))

    @filter.on_astrbot_loaded()
    async def _start_self_loop(self):
        global _SELF_TASK
        # 常驻启动：开关在 loop 内逐轮判断；启动时为 false 也要建 loop，
        # 否则之后热加载改成 true 再无入口，轮询永远起不来。
        if _SELF_TASK is None or _SELF_TASK.done():
            _SELF_TASK = asyncio.create_task(self._self_loop())
            logger.info("[resource] 自身群消息轮询已启动（进程级单例）")

    # ---------- 消息处理 ----------
    @filter.event_message_type(filter.EventMessageType.ALL, priority=5)
    async def on_message(self, event: AstrMessageEvent):
        try:
            self._maybe_reload_cfg()
            # 用户要求（2026-12-22）：153272457 在群里不得发任何消息，仅 Cf 群(548386167)例外
            if not event.is_private_chat():
                event.set_extra("no_humanize", True)
                event.stop_event()
                return
            # ── 激活总开关：群里没 @ 机器人就完全静默，不解析、不分析、不回复 ──
            is_private = event.is_private_chat()
            uid = str(event.get_sender_id() or "")
            self_id = str(event.get_self_id())
            # ── 求片规则（用户要求 2026-11-17）：所有群都可求片——
            # 必须 @机器人 并附上资源名；私聊仍只服务白名单账号。
            # 未 @ 的群消息一律静默（同时阻止 LLM 在群里闲聊）。
            _allow = self.cfg.get("search_allowed_users")
            if not isinstance(_allow, list) or not _allow:
                _allow = ["121913429", str(self.cfg.get("owner_qq") or "121913429")]
            _allow_set = {str(x).strip() for x in _allow if str(x).strip()}
            _allow_help = uid in _allow_set or uid == self_id
            # 机器人自己发的消息：一律不动（用户要求 2026-12-05：
            # 自己发的带资源名的消息不要自己回复自己）——直接掐断事件，
            # 阻止任何下游（LLM/闲聊）处理
            if uid == self_id:
                event.set_extra("no_humanize", True)
                event.stop_event()
                return
            # 伙伴机器人：它发来的任何消息都直接掐断
            if uid == self.PARTNER_QQ:
                event.stop_event()
                return
            if is_private:
                if not _allow_help:
                    event.set_extra("no_humanize", True)
                    event.stop_event()
                    logger.debug(f"[resource] 非白名单私聊，已拦截: {uid}")
                    return
                target = ("private", uid)
                gid = f"private:{uid}"
            else:
                gid = str(event.get_group_id() or "")
                target = ("group", gid)
                messages = event.get_messages()
                addressed = any(
                    isinstance(m, At) and str(getattr(m, "qq", "")) == self_id
                    for m in messages)
                if not addressed:
                    # 必须 @：未 @ 的群消息一律静默（含求片/闲聊/其他插件）
                    event.set_extra("no_humanize", True)
                    event.stop_event()
                    return

            text = event.get_message_str() or ""
            # 超长文本直接截断：粘贴几万字长文会让后续正则链（_extract_title /
            # _parse_cond / 清理）在事件循环里跑出秒级耗时，而片名不可能这么长
            if len(text) > 2000:
                logger.info(f"[resource] 消息过长（{len(text)} 字），截断到 2000")
                text = text[:2000]
            messages = event.get_messages()
            # ── 统一清理一次 @ 标记（原先 probe 被重复计算 6 次、raw 再算 1 次，
            #     每条群消息跑 ~18 条正则；现在只算一次全程复用）──
            _clean = re.sub(r"\[At:\d+\]", " ", text or "")
            _clean = re.sub(r"@[^\s@]+(?:\(\d+\))?", " ", _clean)
            _clean = re.sub(r"\s+", " ", _clean).strip()
            # ── /help：仅白名单可用（外部用户求助也不回复，不参与聊天）──
            _th = _clean
            if re.match(r"^[/／]?(?:help|帮助|说明|使用说明|使用方法)$", _th, re.I):
                if not is_private or _allow_help:
                    await self._say(event, target, self.HELP_TEXT)
                return
            # ── 115 网盘指令（任何人可用，按 QQ 号隔离）──
            # 必须放在「含链接就忽略」之前：转存指令本身就带 115 分享链接。
            # 这里 raw 还没赋值，用 text 自己清一遍（曾因用 raw 导致 UnboundLocalError）。
            _t115 = _clean
            _owner115 = str(self.cfg.get("owner_qq") or "121913429")
            # 求片/推送停用开关（用户要求 2026-12-02：只专注 115 链接监控
            # 转发，该职责由 monitor_115 插件承担）。停用后本插件只保留
            # 115 网盘登录/转存指令，其余一切（求片/闲聊）静默拦截。
            if not self.cfg.get("search_enabled", True):
                handled_115 = False
                if "115" in _t115:
                    if re.match(r"^115\s*(登录|账号|帐号)", _t115):
                        await self._p115_cmd(event, target, _t115, uid)
                        handled_115 = True
                    else:
                        _sc2, _sp2 = self._p115_parse_share(_t115)
                        if _sc2 and re.match(r"^(?:存|转存|保存|帮我存|帮我转存)", _t115):
                            await self._p115_do_receive(event, target, _sc2, _sp2, uid)
                            handled_115 = True
                event.set_extra("no_humanize", True)
                event.stop_event()
                if not handled_115:
                    logger.debug("[resource] 求片已停用，静默拦截")
                return
            # 快速前置判断：绝大多数群消息不含「115」，不必跑正则
            if "115" in _t115:
                if re.match(r"^115\s*(登录|账号|帐号)", _t115):
                    # 任何人都能绑自己的账号（按 QQ 号隔离，互不影响）
                    await self._p115_cmd(event, target, _t115, uid)
                    return
                # 转存：「存/转存/保存」+ 115 分享链接
                _share_code, _share_pwd = self._p115_parse_share(_t115)
                if _share_code and re.match(r"^(?:存|转存|保存|帮我存|帮我转存)", _t115):
                    logger.info(f"[115] 转存指令 qq={uid} code={_share_code}")
                    await self._p115_do_receive(event, target, _share_code, _share_pwd, uid)
                    return
            # 含资源链接的消息是「分享」不是「求片」，直接忽略。
            # 否则像「枕刀歌·第三季[全14集]... https://115cdn.com/s/xxx」这种
            # 群友分享会被 _parse_cond 里的「14集」当成追问，绕过触发词检查。
            if (("http" in text or "magnet:" in text or "ed2k:" in text)
                    and re.search(r"(magnet:\?xt=urn:btih|ed2k://|115cdn\.com|115\.com/s/"
                                  r"|pan\.baidu\.com|pan\.quark\.cn|aliyundrive|alipan\.com)",
                                  text, re.I)):
                logger.info(f"[resource] 消息含资源链接，视为分享，忽略: {text[:40]!r}")
                return

            addressed = is_private or any(
                isinstance(m, At) and str(getattr(m, "qq", "")) == self_id for m in messages
            )
            # ── 硬闸门：群里必须 @机器人 才求片（主人管理指令已在上方放行）──
            # 用户要求：群里只有 @ 了机器人才触发求片，避免闲聊误触。
            if not is_private:
                if not addressed:
                    return
                probe = _clean
                # 追问「第3季 / 第6集 / 全集」没有触发词，但必须放行给上下文追溯，
                # 否则 _ctx 续查链路整条失效（用户求完片再补季集会毫无反应）。
                # 用户要求（2026-11-17）：@机器人 + 资源名 即可求片，
                # 触发词不再是必需（裸片名放行）；季集追问照常延续。
                # 不构成求片的 @ 消息（闲聊/管理词）→ 静默拦截：stop_event
                # 让 admin_console 也收不到，群里绝不再出现「可用指令」刷屏。
                if (not self._has_trigger(probe)
                        and not any(self._parse_cond(probe))
                        and not self._plausible(
                            self._strip_desc(self._strip_cond(
                                self._extract_title(probe))))):
                    event.set_extra("no_humanize", True)
                    event.stop_event()
                    logger.info(f"[resource] @ 了但不是求片，静默拦截: {probe[:24]!r}")
                    return

            # 纯闲聊（你好/谢谢/测试…）即使 @ 了也不当求片
            # probe 现在入口处已统一算好（_clean），私聊分支也显式赋值，
            # 不再依赖短路求值（否则未来重构会立即 NameError）
            if is_private:
                probe = _clean
            if self.CHITCHAT_RE.match(re.sub(r"\s+", "", probe)):
                event.set_extra("no_humanize", True)
                event.stop_event()
                logger.info(f"[resource] @ 机器人但内容是闲聊，忽略: {text[:24]!r}")
                return

            # 消息里 @ 的是别人（不是机器人）→ 只认强触发词
            at_others = any(
                isinstance(m, At) and str(getattr(m, "qq", "")) not in (self_id, "", "all")
                for m in messages
            )
            # 自身消息统一由轮询处理，避免事件/轮询双通道重复发送
            if uid == self_id:
                if text.strip():
                    self._notice("selfmsg",
                                 "ℹ️协议端已能上报自身消息文本（此前为空）\n"
                                 "当前仍走轮询，功能正常；如需可改为纯事件驱动")
                return

            # 群+人 5 秒限流：防止单人连发造成刷屏。
            # 注意：只「检查」不「登记」——闲聊误命中触发词时会走到后面的
            # _plausible/安抚语过滤而 return，若这里就登记配额，会把 5 秒内
            # 真正的求片挡掉。配额改在确认执行 _search 之前才写。
            if not is_private:
                now_r = time.time()
                rates = getattr(self, "_user_rate", None)
                if rates is None:
                    rates = self._user_rate = {}
                rk = (gid, uid)
                if now_r - rates.get(rk, 0) < 5:
                    logger.info(f"[resource] {gid}/{uid} 5 秒内重复触发，跳过")
                    return

            # ---- 1. 指令预处理 ----
            # 去掉所有 @ 标记（@张三 / @张三(123) / [At:123]）
            raw = _clean
            # 「求 本地库 片名」这类指定源：抽出来并从原文剔除，避免被当片名
            prefer_src, raw = self._parse_source(raw)
            # 磁力搜（bbd）/盘搜（pansou）四重门槛，缺一不可：
            # ① 主人本人（owner_qq） ② 仅测试群 548386167
            # ③ 指令必须带源关键字（求 磁力 片名 / 求 网盘 片名）
            # ④ 指令必须带正确密钥（密钥XXXX）
            # ③④堵死闲聊误触发兜底路径：事故链是"搜看不太灵"闲聊 →
            # 误判求片 → 主源没有 → 兜底走到磁力搜 → 发出成人内容。
            _owner_qq = str(self.cfg.get("owner_qq") or "121913429")
            _user_key, raw = self._parse_bbd_key(raw)
            _bbd_allowed = (str(uid) == _owner_qq and str(gid) == "548386167"
                            and prefer_src in ("bbd", "pansou")
                            and _user_key == (self.cfg.get("bbd_key") or ""))
            if prefer_src in ("bbd", "pansou") and not _bbd_allowed:
                logger.info(f"[resource] {prefer_src} 源需 主人@测试群+密钥，"
                            f"忽略 {uid}@{gid}")
                prefer_src = None
            if prefer_src:
                logger.info(f"[resource] 求片指定源: {prefer_src}")
            # 必须是搜索指令：有触发词，或者是"第X季/第X集"式追问
            # 安抚/收尾句对所有分支一律不进搜索（放到分支外，避免 at_others 绕过）
            pacify = bool(re.search(
                r"就算了|算了吧|别急|不急|没关系|算了|罢了|不找了|不要了", raw))
            if pacify:
                trigger_hit = False
            elif at_others:
                # @的是别人时：只收紧「弱触发词」，其余仍认强词和口语问法，
                # 这样「有遮天吗」「哪位大佬有遮天」不会被丢掉，
                # 「要什么的，原盘还是重编码」这类闲聊也不会误触发。
                strong = any(w in raw for w in TRIGGERS if w not in self.WEAK_TRIGGERS)
                spoken = bool(re.match(r"^有.{1,40}[吗么嘛？?]\s*$", raw)
                              or re.search(r"(谁|哪位|哪个)[^，。！？\s]{0,4}有", raw))
                cand = self._extract_title(raw)
                weak_with_title = bool(
                    any(w in raw for w in self.WEAK_TRIGGERS)
                    and cand and self._plausible(cand)
                )
                trigger_hit = bool(strong or spoken or weak_with_title)
            else:
                trigger_hit = self._has_trigger(raw)
            c0 = self._parse_cond(raw)

            # 无触发词一律静默，不进行任何检索
            if not trigger_hit and not (c0[0] or c0[1] or c0[2]):
                return

            # 是搜索意图：先掐断事件，群里不再闲聊
            event.set_extra("no_humanize", True)
            event.stop_event()

            payload = self._extract_title(raw)
            if not payload:
                # 只有触发词、没有片名 → 不检索也不回复
                logger.info(f"[resource] 只有触发词无片名，忽略: {raw[:30]!r}")
                return
            # 季/集/全集条件复用上面算过的 c0（同一 raw 不必再解析一遍）
            season, episode, want_all = c0
            # 「所有人注意」「全部都看过了」不该被当成「要全集」。
            # want_all 必须是明确的全集词，且原文里还有可信片名或本人有上下文。
            if want_all:
                explicit_all = bool(re.search(r"全集|全季|全部全集|要全部|所有集", raw))
                ctx_key_now = f"{gid}:{uid}"
                has_ctx = bool(
                    self._ctx.get(ctx_key_now)
                    and now - self._ctx[ctx_key_now].get("ts", 0) <= self._ctx_ttl)
                core = self._strip_desc(self._strip_cond(payload))
                if not (explicit_all or has_ctx) or not (self._plausible(core) or has_ctx):
                    want_all = False
            # 不像片名、也不是"第X季/全集"式追问 → 忽略（群里不闲聊）
            if not (season or episode or want_all) and not self._plausible(payload):
                fixed = await asyncio.to_thread(self._llm_extract_title, raw)
                if fixed:
                    payload = fixed
                else:
                    logger.info(f"[resource] 提取结果不像片名，忽略: {payload[:30]!r}")
                    # 只有明确 @ 了机器人才给引导，避免群内刷屏
                    if addressed:
                        tip = "我是影视资源检索机器人，直接发片名就能搜，例：求 遮天"
                        if await self._say(event, target, tip):
                            yield event.plain_result(tip)
                    return

            # 粘贴了链接/超长文本时，里面的"第1季"等字样不可信，不做季集筛选
            if ("http" in raw.lower() or "115cdn" in raw.lower()
                    or "访问码" in raw or len(payload) > 60):
                if season or episode:
                    logger.info(
                        f"[resource] 消息含链接/过长，忽略季集条件 "
                        f"（原解析 季={season} 集={episode}）"
                    )
                season, episode, want_all = None, None, False
            # 裸片名命中时，搜索词用库里的标准片名；其余走原有清洗
            kw = self._strip_desc(self._strip_cond(payload))
            now = time.time()

            # ---- 9. 防抖 ----
            norm = re.sub(r"\s+", "", payload)[:60]
            debounce_k = None
            if norm:
                # 防抖只在"同一个群 + 同一个人 + 同一句话"时生效，跨群互不影响。
                # 只检查不登记：被同群冷却/无片名等提前 return 时不能算「发过」，
                # 否则 10 秒内重发同一句会被误判重复且永远搜不到。
                k = (gid, str(event.get_sender_id() or ""), norm)
                debounce_k = k
                if now - self._last_cmd.get(k, 0) < 10:
                    if await self._say(event, target, "不要重复发送相同搜索指令。"):
                        yield event.plain_result("不要重复发送相同搜索指令。")
                    return
            # 清理过期防抖项（不在这里登记本次，登记放到确认检索之后）

            # 上下文按"群+人"隔离：只有当初求片的人才能续查
            ctx_key = f"{gid}:{uid}"
            ctx = self._ctx.get(ctx_key)
            followup = bool((season or episode or want_all) and not kw)

            if followup:
                # ---- 上下文追溯（100 秒内、且必须是同一个求片人）----
                if not ctx or now - ctx.get("ts", 0) > self._ctx_ttl:
                    logger.info(f"[resource] 无可用上下文（{ctx_key}），忽略续查请求")
                    return
                items = ctx["items"]
                used_kw = ctx["kw"]
            else:
                if not kw or len(kw) < 2:
                    return
                # 实时读配置：admin 热加载改 search_gap 立即生效（原先只在 __init__ 读一次）
                if now - self._last_search_at.get(gid, 0) < self._cfg_int("search_gap", 3, 0):
                    logger.info(f"[resource] 同群冷却中，跳过（{gid}）")
                    return
                # 到这一步才确认真的要检索，登记 5 秒配额（闲聊不会占用）
                if not is_private:
                    rates[rk] = now
                    if len(rates) > 500:
                        self._user_rate = {k: v for k, v in rates.items()
                                           if now - v < 300}
                self._last_search_at[gid] = now
                # 立即给一条确认（取详情+发送可能要 20~40 秒，没有反馈会以为没反应）
                if self.cfg.get("search_ack_enabled", True):
                    try:
                        await self._say(event, target, f"🔍 正在查询「{kw}」…")
                    except Exception as e:
                        logger.warning(f"[resource] 「正在查询」提示发送失败（不影响资源发送）: {type(e).__name__}")
                        pass
                # 确认进入检索后才登记防抖键（被冷却/无片名提前 return 不算）
                if debounce_k is not None:
                    self._last_cmd[debounce_k] = now
                    if len(self._last_cmd) > 2000:
                        self._last_cmd = {kk: vv for kk, vv in self._last_cmd.items()
                                          if now - vv < 3600}
                event.set_extra("no_humanize", True)
                event.stop_event()
                # 按源优先级查：指定源 > 主源 > 本地库 > 七味
                items = []
                used_kw = kw
                # bbd/pansou 只有明确指定源关键字时才可用（prefer_src 非 None），
                # 闲聊/普通求片即便满足主人+测试群，也不走这两个源（第三道门槛）。
                _is_owner = (_bbd_allowed and prefer_src in ("bbd", "pansou"))
                for _src in self._source_order(prefer_src, owner=_is_owner):
                    if _src == "main":
                        _u, items = await asyncio.to_thread(self._search, kw)
                        if items:
                            used_kw = _u
                            break
                    elif _src == "local":
                        items = await asyncio.to_thread(self._local_search, kw)
                        if items:
                            logger.info(f"[resource] 本地库命中: {kw!r}")
                            break
                    elif _src == "bbd":
                        _bbd_seeds = await asyncio.to_thread(self._bbd_magnet_search, kw)
                        if _bbd_seeds:
                            self._bbd_put(kw, _bbd_seeds)
                            logger.info(f"[bbd] 命中: {kw!r} {len(_bbd_seeds)} 条")
                            # items 必须是带 id 的资源条目，不能直接塞 seeds
                            items = [{"id": f"bbd:{kw}", "title": kw,
                                      "years": "", "image": "", "pica": "",
                                      "type": 0, "_src": "bbd"}]
                            break
                    elif _src == "pansou":
                        _pans, _seeds = await asyncio.to_thread(self._pansou_search, kw)
                        if _pans or _seeds:
                            logger.info(f"[pansou] 命中: {kw!r} 网盘{len(_pans)} 磁力{len(_seeds)}")
                            items = [{"id": f"pansou:{kw}", "title": kw,
                                      "years": "", "image": "", "pica": "",
                                      "type": 0, "_src": "pansou"}]
                            break
                    else:
                        # 七味要过验证码+抓详情，慢，先提示免得以为没反应
                        if addressed:
                            try:
                                await self._say(event, target,
                                                "正在查七味，约需 1 分钟，稍等…")
                            except Exception as e:
                                logger.warning(f"[resource] 求片提示发送失败（不影响资源发送）: {type(e).__name__}")
                                pass
                        _qw = await asyncio.to_thread(self._qw_search, kw)
                        if _qw and await asyncio.to_thread(self._qw_probe, _qw):
                            items = _qw
                            break
                self._bump("search")
                if items:
                    self._bump("search_hit")

            if not items:
                # 没 @机器人 时静默：取消 @ 要求后，群里闲聊误命中触发词
                # 会很吵，只有明确 @ 了才回「没有找到」。
                if addressed:
                    tip = "没有找到符合条件的资源"
                    if await self._say(event, target, tip):
                        yield event.plain_result(tip)
                return

            event.set_extra("no_humanize", True)
            event.stop_event()

            # ---- 4. 按海报最新资源时间倒序 ----
            items = sorted(
                items, key=lambda x: (x.get("seed_updated_at") or ""), reverse=True
            )

            # 用户求片：优先私聊(不撤回)，否则群发(撤回)
            sent, mids, need_hint, via_private = await asyncio.to_thread(
                self._deliver, target, uid, items, (season, episode, want_all),
                self_id, used_kw)
            for _mid in list(mids or []):
                asyncio.create_task(self._recall_later(self._target_gid(target), _mid))

            if sent == 0 and items and not getattr(self, "_last_has_content", True):
                # 主源只有条目、没有任何磁力/网盘 → 换本地库/七味再试一次
                _alt = await asyncio.to_thread(self._alt_sources, used_kw, _is_owner)
                if _alt:
                    sent, mids, need_hint, _hc = await asyncio.to_thread(
                        self._deliver, target, uid, _alt,
                        (season, episode, want_all), self_id, used_kw)
                    for _mid in list(mids or []):
                        asyncio.create_task(
                            self._recall_later(self._target_gid(target), _mid))
            if sent == 0:
                if items:
                    # 区分「站点有片但没人发种」和「真发送失败」
                    if getattr(self, "_last_has_content", True):
                        tip = "找到资源了但发送失败，稍后再试或换个关键词"
                    else:
                        tip = "站点收录了这部，但暂时没有可用链接"
                    if await self._say(event, target, tip):
                        yield event.plain_result(tip)
                elif addressed:
                    # 真没找到：只有 @ 了才回，避免群里闲聊误触发时刷屏
                    tip = "没有找到符合条件的资源"
                    if await self._say(event, target, tip):
                        yield event.plain_result(tip)
                return

            # 记录上下文（群+人，3 分钟），供本人后续"第3集/全集"继承
            self._ctx[ctx_key] = {"kw": used_kw, "items": items[:50], "ts": time.time()}
            if len(self._ctx) > 300:
                _now = time.time()
                self._ctx = {k: v for k, v in self._ctx.items()
                             if _now - v.get("ts", 0) < self._ctx_ttl}
            logger.info(
                f"[resource] 已逐条发送 {sent} 条资源卡片 | 关键词 {used_kw!r} | "
                f"条件 季={season} 集={episode} | {self.cfg.get('recall_after_sec',100)} 秒后撤回"
            )

            # 结尾提示已按需求取消

        except RuntimeError as e:
            # 熔断等可预期异常：不打印整段 traceback，给用户明确提示
            logger.warning(f"[resource] 暂不可用: {e}")
            try:
                tgt = locals().get("target")
                if tgt:
                    tip = "站点暂时不可用，过会儿再试"
                    if await self._say(event, tgt, tip):
                        yield event.plain_result(tip)
            except Exception as e:
                logger.warning(f"[resource] 获取发送目标失败（资源可能未发出）: {type(e).__name__}")
                pass
        except Exception as e:
            import traceback
            logger.error(f"[resource] 处理失败: {type(e).__name__}: {e}")
            logger.error(traceback.format_exc())
            try:
                tip = "这次没弄成，过会儿再试"
                if await self._say(event, target, tip):
                    yield event.plain_result(tip)
            except Exception as e:
                logger.warning(f"[resource] 失败提示发送失败（用户可能收不到反馈）: {type(e).__name__}")
                pass