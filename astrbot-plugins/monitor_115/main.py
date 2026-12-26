"""115 网盘链接监控：群里出现 115 分享链接时，原文转发到指定群。

- 监控范围：config.json 的 monitor_groups（当前 4 个群）
- 机器人自己发的消息不转发（防自循环）；伙伴机器人同样排除
- 去重：按分享码持久化，同一链接只转发一次（用户确认保留去重）
- 转发格式：原消息一字不改（原文转发，用户要求不加工不添加）
- 已知限制：合并转发消息内部的链接无法捕获（协议端不上报子消息文本）
"""

import asyncio
import json
import os
import re
import threading
import time
import urllib.request

from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star, register
from astrbot.api import logger

# 模块级任务引用：AstrBot 热重载插件会创建新实例，旧实例的 asyncio 任务
# 不会自动取消 → 多个求片任务并发抢发（实测 2026-12-10 八仙！/熊出没
# 被重复提问）。全局单例保证同一进程只有一个求片/补扫任务。
_ASK_TASK = None
_CATCHUP_TASK = None
# 官方机器人主动消息有频率上限（同群约 20~30 条/分钟）：中转串行化并至少间隔 3.2 秒，
# 避免补扫时短时间发送大量原文导致 40034100/HTTP 502。
_RELAY_GATE = threading.Lock()
_RELAY_NEXT_AT = [0.0]

mod_LINK_RE = None      # 在 LINK_RE 定义后回填（卡片路径用）
CONFIG_PATH = "/AstrBot/data/plugins/monitor_115/config.json"
SEEN_PATH = "/AstrBot/data/plugins/monitor_115/seen.json"

DEFAULTS = {
    "enabled": True,
    "target_group": "548386167",
    "target_groups": ["548386167", "122311570"],  # 多群转发（都发一份）
    "skip_self": True,          # 不转发机器人自己发的链接（防自循环）
    "monitor_all_groups": False,
    "exclude_groups": [],            # 不监控的群（优先级最高）
    "monitor_groups": ["122311570", "779169775", "943549097", "342692348"],
    "max_len": 500,              # 原消息摘录上限
    "catchup_window_hours": 6,       # 补扫窗口（小时）
    "ask_bot_enabled": True,         # 自动 @ 资源机器人求片
    "ask_bot_group": "1065464208",   # 在哪个群 @
    "ask_bot_qq": "18855799",        # 资源机器人的 QQ
    "ask_prefix": "",                # 提问前缀（留空 = @机器人 + 片名，模糊搜索）
    "ask_second_pass": True,         # 第一轮超时跳过的，最后补问一遍
    "ask_auto_expand": True,         # 名单问完后是否自动扩充（固定名单设 false）
    "ask_reply_poll_sec": 2,         # 等回复时的轮询间隔（越小越跟手）
    "ask_after_reply_sec": 1,        # 收到回复后多久发下一条
    "ask_interval_sec": 15,          # 发送失败时的退避间隔
    "ask_repeat": True,              # 一轮问完自动从头再来
    "ask_names_file": "/AstrBot/data/plugins/monitor_115/ask_names.txt",
    # 跳过规则：不转发这些发送者/这些文本模式的 115 链接消息
    "skip_uids": ["4019319873"],
    "skip_text_patterns": ["求片反馈"],
    # 转发时附带来源群号（用户要求 2026-12-10）
    "source_group_tag": True,
    # TMDB 数据源（片名库自动扩充）：电影近 365 天 / 剧集近 90 天
    "tmdb_token": "",
    "tmdb_proxy": "http://172.18.0.1:7897",
    "tmdb_countries": "CN|JP|KR|US|GB",
    "tmdb_movie_days": 365,
    "tmdb_tv_days": 90,
    "tmdb_pages": 2,
    "asked_file": "/AstrBot/data/plugins/monitor_115/asked.json",
    "save_groups": [],               # 自动转存已停用（用户要求只转发）
    "save_dir": "115转存",           # 转存目标目录（不存在自动创建）
    "save_qq": "121913429",          # 用哪个 QQ 绑定的 115 账号转存
}

# 115 分享链接（网页/分享码），覆盖 115.com / 115cdn.com / anxia.com 等常用域
# (?:www\.)? 可选前缀——实测 2026-12-03：www.115cdn.com/s/xxx 这种写法
# 之前匹配不到（正则要求域名紧跟 https://）。"115 Drive" 带空格是死分支，删除。
LINK_RE = re.compile(
    r"https?://(?:www\.)?(?:115\.com|115cdn\.com|anxia\.com|115drive)/s/[0-9A-Za-z\-]+[^\"'\s<>]*",
    re.I)
# 提取访问码（提取码/访问码/密码：4-6 位字母数字；自动转存需要）
PWD_RE = re.compile(r"(?:访问码|提取码|密码|pwd)[::\s]+([0-9A-Za-z]{4,6})", re.I)
mod_LINK_RE = LINK_RE

# 123 云盘分享链接（短链 /s/ 与长链 /123pan/）
LINK_RE_123 = re.compile(
    r"https?://(?:[A-Za-z0-9-]+\.)*(?:123pan\.(?:com|cn)|123684\.com|123865\.com)/(?:s|123pan)/[0-9A-Za-z_-]+[^\s\"'<>]*",
    re.I)


@register("monitor_115", "monitor_115", "监控群内 115 网盘链接并转发到指定群", "1.0.0")
class Monitor115(Star):
    def __init__(self, context: Context):
        super().__init__(context)
        self.cfg = self._load_cfg()
        self._seen = self._load_seen()
        # 正在中转中的分享码（内存态）：跨群并发收到同一链接时，后续消息立即跳过
        self._pending = set()
        self._seen_flush_needed = False
        self._cfg_mtime = self._cfg_mtime_now()
        # 卡片兜底状态：SnowLuma 对合并转发事件不上报任何段（空事件），
        # 收到空事件后拉群最新消息补抓卡片；mid 集合防重复处理
        self._card_check_at = {}
        self._card_seen_mid = set()
        self._group_names = {}
        # 定期补扫循环（最终兜底）：每 10 分钟把每个监控群的最近消息全部
        # 过一遍，任何漏网的文本/卡片补转——不依赖事件流的任何特性
        # （实测 2026-12-04 夜：高频群卡片全部漏过事件+兜底两条路径）
        self._catchup_task = None
        # ⚠️ 不能等首条消息才启动——群里安静时永远没有消息，补扫永不运行
        #（实测 2026-12-04 懒启动死锁）。AstrBot 异步加载插件，
        # __init__ 时 running loop 已存在。
        self._start_catchup_singleton()
        if self.cfg.get("ask_bot_enabled", False):
            self._start_ask_singleton()
        logger.info("[monitor115] 115 链接监控已加载：目标群 "
                    f"{self.cfg.get('target_group')}")

    def _start_catchup_singleton(self):
        """补扫任务单例：取消旧实例的任务，只保留当前实例的"""
        global _CATCHUP_TASK
        try:
            if _CATCHUP_TASK is not None and not _CATCHUP_TASK.done():
                _CATCHUP_TASK.cancel()
            _CATCHUP_TASK = asyncio.get_running_loop().create_task(
                self._catchup_loop())
            self._catchup_task = _CATCHUP_TASK
            logger.info("[monitor115] 补扫循环已启动")
        except Exception as e:
            logger.warning(f"[monitor115] 补扫启动失败: {type(e).__name__}")

    def _start_ask_singleton(self):
        """求片任务单例：取消旧任务，避免热重载后并发重复提问"""
        global _ASK_TASK
        try:
            if _ASK_TASK is not None and not _ASK_TASK.done():
                _ASK_TASK.cancel()
                logger.info("[monitor115] 已取消旧的求片任务（防并发重复）")
            _ASK_TASK = asyncio.get_running_loop().create_task(self._ask_loop())
            self._ask_task = _ASK_TASK
            logger.info(f"[monitor115] 自动求片已启动：@"
                        f"{self.cfg.get('ask_bot_qq')} 在群"
                        f"{self.cfg.get('ask_bot_group')}，"
                        f"前缀={self.cfg.get('ask_prefix')!r}，"
                        f"待问 {len(self._ask_names())} 条")
        except Exception as e:
            logger.warning(f"[monitor115] 求片循环启动失败: {type(e).__name__}")

    def _cfg_mtime_now(self) -> float:
        try:
            return os.path.getmtime(CONFIG_PATH)
        except Exception:
            return 0

    def _maybe_reload_cfg(self):
        """配置文件变更时热加载（与 resource_search 同款机制），
        改监控群列表/开关后无需重启。"""
        try:
            mt = self._cfg_mtime_now()
            if mt and mt != getattr(self, "_cfg_mtime_seen", 0):
                self.cfg = self._load_cfg()
                self._cfg_mtime_seen = mt
                logger.info("[monitor115] 配置已热加载")
        except Exception as e:
            logger.debug(f"[monitor115] 配置热加载失败: {type(e).__name__}")

    # ---------- 配置 / 去重库 ----------
    def _load_cfg(self) -> dict:
        try:
            with open(CONFIG_PATH, encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict):
                merged = dict(DEFAULTS)
                merged.update(d)
                return merged
        except Exception:
            pass
        return dict(DEFAULTS)

    def _load_seen(self) -> dict:
        try:
            with open(SEEN_PATH, encoding="utf-8") as f:
                d = json.load(f)
            return d if isinstance(d, dict) else {}
        except Exception:
            return {}

    def _save_seen(self):
        try:
            # 上限 5000 条，丢最旧的
            if len(self._seen) > 5000:
                for k in sorted(self._seen.keys(),
                                key=lambda k: self._seen[k].get("ts", 0)
                                )[:len(self._seen) - 4000]:
                    self._seen.pop(k, None)
            tmp = SEEN_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._seen, f, ensure_ascii=False)
            os.replace(tmp, SEEN_PATH)
        except Exception as e:
            logger.warning(f"[monitor115] 去重库写盘失败: {type(e).__name__}")

    # ---------- 主入口 ----------
    # priority=6 > resource_search(5)：必须先于它执行——resource_search 的
    # 「未 @ 一律 stop_event」闸门会把群消息事件拦下，monitor 排后面就
    # 永远收不到 115 链接消息（实测 2026-12-02 踩坑）。
    # monitor 自身不 stop_event，转发完放行，求片/静默逻辑照常工作。
    def _ensure_catchup(self):
        """补扫循环懒启动：__init__ 时事件循环可能还没跑起来，
        首条消息时 asyncio.get_running_loop() 一定可用。"""
        if self._catchup_task is not None and not self._catchup_task.done():
            return
        try:
            self._catchup_task = asyncio.get_running_loop().create_task(
                self._catchup_loop())
            logger.info("[monitor115] 补扫循环已启动（每10分钟一轮）")
        except Exception as e:
            logger.warning(f"[monitor115] 补扫启动失败: {type(e).__name__}")

    @filter.event_message_type(filter.EventMessageType.ALL, priority=6)
    async def on_message(self, event: AstrMessageEvent):
        try:
            self._ensure_catchup()
            self._maybe_reload_cfg()
            cfg = self.cfg
            if not cfg.get("enabled", True):
                return
            # 只处理群聊
            try:
                if event.is_private_chat():
                    return
            except Exception:
                return
            uid = str(event.get_sender_id() or "")
            self_id = str(event.get_self_id())
            # 缓存自身 QQ 号，供补扫/卡片路径使用（避免硬编码）
            if self_id and not getattr(self, "_self_id_cache", ""):
                self._self_id_cache = self_id
            # 机器人自己发的（求片/推送结果里带 115 链接）→ 不转发防自循环
            if cfg.get("skip_self", True) and uid == self_id:
                return
            # 伙伴机器人
            if uid == "3517589558":
                return
            gid = str(event.get_group_id() or "")
            if not gid:
                return
            # 目标群自身不监控（防自循环）
            if self._is_target_group(gid):
                return
            # 排除群（优先级最高）
            if gid in [str(x) for x in (cfg.get("exclude_groups") or [])]:
                return
            # 监控范围
            if not cfg.get("monitor_all_groups", True):
                if gid not in [str(x) for x in (cfg.get("monitor_groups") or [])]:
                    return
            if self._quota_blocked():
                return

            text = event.get_message_str() or ""
            # ── 路径一：卡片（合并转发）消息 ──
            # ⚠️ 必须放在文本早退之前：卡片消息的正文（get_message_str）
            # 为空，放在 `if not text: return` 之后永远走不到（实测
            # 2026-12-03 群1065464208 六个卡片全部漏转发）。
            target_v = self._target_groups()
            # ⚠️ event.get_messages() 返回的是 AstrBot 消息组件对象
            # （Image/Plain/At/Forward），不是字典——用 .get() 会直接
            # AttributeError（实测 2026-12-03：每条消息都死在这里）。
            # 兼容对象与字典两种形态取段类型与 data。
            fwd_ids = []
            _sts = []
            for sgm in (event.get_messages() or []):
                stype = ""
                dta = None
                if isinstance(sgm, dict):
                    stype = str(sgm.get("type") or "")
                    dta = sgm.get("data")
                else:
                    stype = str(getattr(sgm, "type", "") or "")
                    dta = getattr(sgm, "data", None)
                # ⚠️ AstrBot 段对象的 type 是 "ComponentType.Forward" 这种
                # 带前缀形式（实测 2026-12-03：直接比较 "forward" 永远不等，
                # 卡片分支从未触发）——取点号后的部分并转小写。
                stype = stype.rsplit(".", 1)[-1].strip().lower()
                _sts.append(stype)
                if stype != "forward":
                    continue
                fid = ""
                if isinstance(dta, dict):
                    fid = dta.get("id") or ""
                else:
                    fid = getattr(dta, "id", "") or ""
                if fid:
                    fwd_ids.append(str(fid))
            # 临时诊断：看卡片事件的真实段形态（定位漏转发根因后删除）
            logger.info(f"[monitor115][dbg] 群{gid} 段{_sts} "
                        f"textlen={len(event.get_message_str() or '')} "
                        f"fwd_ids={len(fwd_ids)}")
            if fwd_ids:
                card_links = []
                for fid in fwd_ids[:2]:
                    try:
                        fr = await asyncio.to_thread(
                            self._ob, "get_forward_msg", {"id": fid})
                        raw = json.dumps(fr.get("data") or {},
                                         ensure_ascii=False)
                        pos = 0
                        for link in mod_LINK_RE.findall(raw):
                            pos = raw.find(link, pos)
                            # JSON 转义串（\n 等）会被 [^\s] 吸进链接，
                            # 在第一个反斜杠处截断——URL 不含反斜杠
                            link = link.split("\\")[0]
                            link = link.rstrip("，。；！？）】》\"'")
                            code = re.search(r"/s/([0-9A-Za-z\-]+)", link)
                            key = (code.group(1).lower() if code
                                   else link[:80])
                            if key in self._seen:
                                pos += len(link)
                                continue
                            # 提取码优先取链接自带的 ?password=；
                            # 没有就在链接附近的原文里就近找（多链接卡片
                            # 不能全局取第一个——每条链接的密码不同）
                            m_p = re.search(r"password=([0-9A-Za-z]+)", link)
                            pwd = m_p.group(1) if m_p else ""
                            if not pwd:
                                m_pwd = re.search(
                                    r"(?:提取码|访问码|密码)[::\s]+"
                                    r"([0-9A-Za-z]{4,6})",
                                    raw[pos:pos + 200], re.I)
                                pwd = m_pwd.group(1) if m_pwd else ""
                            card_links.append((link, key, pwd))
                            pos += len(link)
                    except Exception as e:
                        logger.debug(f"[monitor115] 合并转发读取失败: "
                                     f"{type(e).__name__}")
            if not fwd_ids and not _sts and not text.strip():
                # ⚠️ SnowLuma 对合并转发消息不上报任何段（实测 2026-12-03：
                # 事件只有空段列表）——空事件即卡片信号。
                # 兜底：拉该群最新消息，若为卡片（forward）则取其 id 处理。
                _now = time.time()
                if _now - self._card_check_at.get(gid, 0) > 8:
                    self._card_check_at[gid] = _now
                    # 事件自带的 message_id 可精确定位这条卡片消息
                    _e_mid = ""
                    try:
                        _e_mid = str(event.get_message_id()
                                     or getattr(event, "message_id", "")
                                     or "")
                    except Exception:
                        _e_mid = ""
                    # 历史接口可能滞后于事件：查一次没找到就 5 秒后重试一次
                    for _attempt in (0, 1):
                        if _attempt:
                            await asyncio.sleep(5)
                        try:
                            h = await asyncio.to_thread(
                                self._ob, "get_group_msg_history",
                                {"group_id": int(gid), "count": 12})
                            _msgs = ((h.get("data") or {})
                                     .get("messages") or [])
                            _types = []
                            _hit = False
                            for x in reversed(_msgs):
                                _mt = [sgg.get("type")
                                       for sgg in (x.get("message") or [])]
                                _types.append(_mt)
                                mid = str(x.get("message_id") or "")
                                # ① 精确匹配：空事件对应的那条消息
                                _match = (mid and _e_mid and mid == _e_mid)
                                # ② 非目标消息里未处理过的卡片也顺带处理
                                _is_fwd = "forward" in _mt
                                if _match or _is_fwd:
                                    if mid and mid in self._card_seen_mid:
                                        if _match:
                                            break       # 自己已处理过 → 结束
                                        continue
                                    if mid:
                                        self._card_seen_mid.add(mid)
                                    if len(self._card_seen_mid) > 500:
                                        self._card_seen_mid = set(
                                            list(self._card_seen_mid)[-300:])
                                    if _is_fwd:
                                        for sgg in (x.get("message") or []):
                                            if sgg.get("type") == "forward":
                                                _f = (sgg.get("data") or {})                                                     .get("id")
                                                if _f:
                                                    fwd_ids.append(_f)
                                                _hit = True
                                    if _match:
                                        break
                            logger.info(f"[monitor115][dbg] 兜底 群{gid} "
                                        f"第{_attempt+1}次 拉到{len(_msgs)}条 "
                                        f"匹配={bool(_e_mid)} fwd={len(fwd_ids)}")
                            if fwd_ids or (_e_mid and _hit):
                                break
                        except Exception as e:
                            logger.debug(f"[monitor115] 卡片兜底查询失败: "
                                         f"{type(e).__name__}")
            if fwd_ids:
                # 个人号只读取；实时与补扫共用官方中转，不再发合并卡片。
                for fid in fwd_ids[:2]:
                    await self._catchup_card(gid, uid, fid)
                return

            if not text:
                return
            await self._handle_123_text(gid, uid, text)
            links = LINK_RE.findall(text)
            if not links:
                return
            if self._skip_message(uid, text):
                return

            # 发送者与群信息
            sender = ""
            try:
                sender = str(event.get_sender_name() or uid)
            except Exception:
                sender = uid
            tstamp = time.strftime("%m-%d %H:%M")

            # 原文转发（用户要求 2026-12-02：什么都不要动、什么都不要添加）：
            # 消息里有 115 链接 → 原消息一字不改转发到目标群。
            # 去重：消息里所有链接都已转发过才跳过，否则整条原文转发。
            new_links = []
            for link in links:
                link_clean = link.split("\\")[0]
                link_clean = link_clean.rstrip("，。；！？）】》\"'")
                code = re.search(r"/s/([0-9A-Za-z\-]+)", link_clean)
                key = code.group(1).lower() if code else link_clean[:80]
                if key not in self._seen and key not in self._pending:
                    new_links.append((link_clean, key))
            if not new_links:
                return      # 文本里所有链接都已转发过（卡片路径已在上面处理）
            body = text + self._group_tag(gid)
            for _l, _k in new_links:
                self._pending.add(_k)
            ok = False
            try:
                if str(cfg.get("relay_url") or "").strip():
                    ok = await asyncio.to_thread(self._relay, body, gid)
                else:
                    for _tg in self._target_groups():
                        if await asyncio.to_thread(self._send_group, _tg, body):
                            ok = True
                if ok:
                    for _l, _k in new_links:
                        self._seen[_k] = {"ts": time.time(), "gid": gid, "uid": uid}
                    self._save_seen()
                    logger.info(f"[monitor115] 原文转发 {len(new_links)} 条链接来自群{gid}")
                else:
                    logger.warning("[monitor115] 原文转发失败（目标群不可达？）")
            finally:
                for _l, _k in new_links:
                    self._pending.discard(_k)
            # 自动转存（save_groups 群的链接 → 转存进 115 网盘，后台执行）
            save_groups = [str(x) for x in (cfg.get("save_groups") or [])]
            if gid in save_groups and new_links and ok:
                await asyncio.to_thread(self._auto_save, gid, text, new_links)
        except Exception as e:
            logger.error(f"[monitor115] 处理失败: {type(e).__name__}: {e}")

    # ---------- 自动转存 ----------
    SAVED_PATH = "/AstrBot/data/plugins/monitor_115/saved_115.json"

    def _auto_save(self, gid: str, text: str, codes: list):
        """把群里的 115 链接自动转存进 115 网盘（后台线程调用）。

        复用 resource_search 的 115 接口（_p115_receive）：
        用 save_qq 绑定的账号，转存到 save_dir 目录。
        每个分享码只转存一次（独立于转发去重）。
        """
        try:
            saved = {}
            try:
                with open(self.SAVED_PATH, encoding="utf-8") as f:
                    saved = json.load(f)
            except Exception:
                saved = {}
            # 加载 resource_search 模块，构造最小转存实例
            rs = getattr(self, "_rs_helper", None)
            if rs is None:
                import importlib.util as _ilu
                rspec = _ilu.spec_from_file_location(
                    "rs_helper", "/AstrBot/data/plugins/resource_search/main.py")
                rmod = _ilu.module_from_spec(rspec)
                rspec.loader.exec_module(rmod)
                rs = object.__new__(rmod.ResourceSearch)
                rs.cfg = {"owner_qq": str(self.cfg.get("save_qq") or "121913429")}
                self._rs_helper = rs
            qq = str(self.cfg.get("save_qq") or "121913429")
            dst = str(self.cfg.get("save_dir") or "115转存")
            for link_clean, key in codes:
                if key in saved:
                    continue
                m_pwd = re.search(r"(?:访问码|提取码|密码|pwd)[::\s]+([0-9A-Za-z]{4,6})",
                                      text, re.I)
                pwd = ""
                mp = re.search(r"password=([0-9A-Za-z]+)", link_clean)
                if mp:
                    pwd = mp.group(1)
                elif m_pwd:
                    pwd = m_pwd.group(1)
                try:
                    ok, info = rs._p115_receive(key, pwd, dst, qq)
                except Exception as e:
                    ok, info = False, f"{type(e).__name__}: {e}"
                saved[key] = {"ts": time.time(), "gid": gid, "ok": ok,
                              "info": str(info)[:120]}
                try:
                    tmp = self.SAVED_PATH + ".tmp"
                    with open(tmp, "w", encoding="utf-8") as f:
                        json.dump(saved, f, ensure_ascii=False)
                    import os as _os
                    _os.replace(tmp, self.SAVED_PATH)
                except Exception:
                    pass
                # 结果播报到目标群（简短一条）
                mark = "✅" if ok else "❌"
                self._send_group(self._target_groups()[0],
                                 f"{mark} 自动转存{'成功' if ok else '失败'}："
                                 f"{str(info)[:80]}\n分享码：{key[:20]}\n来源群：{gid}")
                time.sleep(1.0)
        except Exception as e:
            logger.error(f"[monitor115] 自动转存异常: {type(e).__name__}: {e}")

    # ---------- OneBot 调用 ----------
    def _ob(self, action: str, params: dict):
        cfgfile = ("/AstrBot/data/plugins/resource_search/config.json")
        c = json.load(open(cfgfile, encoding="utf-8"))
        base = c["snowluma_http"].rstrip("/")
        tok = c.get("onebot_token", "")
        req = urllib.request.Request(
            base + "/" + action,
            data=json.dumps(params).encode(),
            headers={"Authorization": f"Bearer {tok}",
                     "Content-Type": "application/json"},
            method="POST")
        with urllib.request.urlopen(req, timeout=25) as r:
            return json.load(r)

    # ---------- 定期补扫 ----------
    CATCHUP_INTERVAL = 300       # 每 5 分钟一轮（45+ 群时一轮约 170 秒，需留余量）
    CATCHUP_WINDOW = 40          # 每群拉最近 40 条（加深窗口）

    async def _catchup_loop(self):
        try:
            await asyncio.sleep(60)      # 启动后 60 秒开始第一轮
            while True:
                try:
                    await self._catchup_once()
                except Exception as e:
                    logger.warning(f"[monitor115] 补扫轮异常: {type(e).__name__}")
                await asyncio.sleep(self.CATCHUP_INTERVAL)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"[monitor115] 补扫循环退出: {type(e).__name__}: {e}")

    async def _catchup_once(self):
        # 总开关关闭（用户要求 2026-12-19：不再转发，转存交给官方机器人）→ 不扫不转
        if not self.cfg.get("enabled", True):
            return
        if not self._target_groups():
            return
        if self._quota_blocked():
            return
        # 补扫范围：monitor_all_groups=true 时覆盖机器人所在的所有群
        #（此前只扫 monitor_groups 列表 → 非列表群的卡片漏转发，实测 2026-12-05）
        if self.cfg.get("monitor_all_groups", False):
            try:
                gl = await asyncio.to_thread(self._ob, "get_group_list", {})
                self._group_names = {
                    str(g.get("group_id")): str(g.get("group_name") or "")
                    for g in (gl.get("data") or [])}
                mon = list(self._group_names.keys())
            except Exception:
                mon = [str(x) for x in (self.cfg.get("monitor_groups") or [])]
        else:
            mon = [str(x) for x in (self.cfg.get("monitor_groups") or [])]
        _ex = [str(x) for x in (self.cfg.get("exclude_groups") or [])]
        mon = [g for g in mon
               if not self._is_target_group(g) and g not in _ex]
        for gid in mon:
            try:
                h = await asyncio.to_thread(
                    self._ob, "get_group_msg_history",
                    {"group_id": int(gid), "count": self.CATCHUP_WINDOW})
                msgs = ((h.get("data") or {}).get("messages") or [])
                for x in reversed(msgs):
                    ts = int(x.get("time") or 0)
                    # 补扫窗口（默认 6 小时）：把窗口内所有漏网的都补上。
                    # 去重保证不重复转发，翻旧账也只会发一次。
                    _wh_hours = int(self.cfg.get("catchup_window_hours", 6) or 6)
                    if self._is_123_group(gid):
                        # 123 群消息量小；配额耗尽可能持续到次日，放宽补扫窗口
                        _wh_hours = int(self.cfg.get("catchup_window_hours_123", 48) or 48)
                    else:
                        # 115 群配额耗尽期间不中转，用更长窗口保留待补扫链接
                        _wh_hours = int(self.cfg.get("catchup_window_hours_115", 24) or 24)
                    _wh = _wh_hours * 3600
                    if ts < time.time() - _wh:
                        continue
                    segs = x.get("message") or []
                    types = [sg.get("type") for sg in segs]
                    uid = str((x.get("sender") or {}).get("user_id") or "")
                    if uid == "153272457":
                        continue
                    if "forward" in types:
                        fid = [sg.get("data", {}).get("id") for sg in segs
                               if sg.get("type") == "forward"][0]
                        await self._catchup_card(gid, uid, fid)
                    else:
                        tx = "".join(str(sg.get("data", {}).get("text") or "")
                                     for sg in segs if sg.get("type") == "text")
                        await self._catchup_text(gid, uid, tx)
            except Exception as e:
                logger.debug(f"[monitor115] 补扫群{gid}失败: {type(e).__name__}")
            await asyncio.sleep(2)       # 群间隔 2 秒，控请求节奏

    def _keys_of(self, text: str) -> list:
        """提取文本里的分享码（去重键）"""
        keys = []
        for link in LINK_RE.findall(text):
            lc = link.split("\\")[0].rstrip("，。；！？）】》\"'")
            code = re.search(r"/s/([0-9A-Za-z\-]+)", lc)
            k = (code.group(1).lower() if code else lc[:80])
            if k not in keys:
                keys.append(k)
        return keys

    async def _catchup_text(self, gid: str, uid: str, text: str):
        if not text:
            return
        await self._handle_123_text(gid, uid, text)
        if not LINK_RE.findall(text):
            return
        if self._skip_message(uid, text):
            return
        keys = self._keys_of(text)
        new_keys = [k for k in keys if k not in self._seen and k not in self._pending]
        if not new_keys:
            return
        body = text + self._group_tag(gid)
        for k in new_keys:
            self._pending.add(k)
        ok = False
        try:
            if str(self.cfg.get("relay_url") or "").strip():
                ok = await asyncio.to_thread(self._relay, body, gid)
            else:
                for _tg in self._target_groups():
                    if await asyncio.to_thread(self._send_group, _tg, body):
                        ok = True
            if ok:
                for k in new_keys:
                    self._seen[k] = {"ts": time.time(), "gid": gid, "uid": uid}
                self._save_seen()
                logger.info(f"[monitor115][补扫] 原文转发 {len(new_keys)} 条来自群{gid}")
                return True
            return False
        finally:
            for k in new_keys:
                self._pending.discard(k)

    async def _catchup_card(self, gid: str, uid: str, fid: str):
        if str(uid) in [str(x) for x in (self.cfg.get("skip_uids") or [])]:
            return
        try:
            fr = await asyncio.to_thread(self._ob, "get_forward_msg",
                                         {"id": fid})
        except Exception:
            return
        data = fr.get("data") or {}
        sub_msgs = data.get("messages") or []
        if not sub_msgs:
            return
        sent = False
        # 每条子消息都按原文整条转发（不改成只发 URL+提取码，也不截断），并附来源群号。
        for text in self._card_texts(sub_msgs):
            if not text.strip():
                continue
            if self._skip_message(uid, text):
                continue
            if await self._catchup_text(gid, uid, text):
                sent = True
        if sent:
            logger.info(f"[monitor115] 合集链接已交官方机器人中转，来源群{gid}")
        return sent

    @staticmethod
    def _card_texts(messages, depth=0):
        if depth > 6:
            return
        for sub in messages[:60]:
            if not isinstance(sub, dict):
                continue
            segs = sub.get("message") or sub.get("content") or []
            if isinstance(segs, str):
                yield segs
                continue
            if not isinstance(segs, list):
                continue
            parts = []
            for seg in segs[:120]:
                if not isinstance(seg, dict) or not isinstance(seg.get("data"), dict):
                    continue
                data = seg["data"]
                if seg.get("type") == "text":
                    parts.append(str(data.get("text") or ""))
                elif seg.get("type") == "node":
                    yield from Monitor115._card_texts([data], depth + 1)
            if parts:
                yield "".join(parts)

    # ---------- 自动 @ 资源机器人求片 ----------
    ASK_STATE = "/AstrBot/data/plugins/monitor_115/asked.json"

    def _ask_names(self) -> list:
        """读剧名清单（每行一个），asked.json 里记已问过的"""
        try:
            with open(self.cfg.get("ask_names_file", ""), encoding="utf-8") as f:
                names = [x.strip() for x in f if x.strip()]
        except Exception:
            return []
        asked = {}
        try:
            with open(self.ASK_STATE, encoding="utf-8") as f:
                asked = json.load(f)
        except Exception:
            asked = {}
        return [n for n in names if n not in asked]

    def _mark_asked(self, name: str):
        asked = {}
        try:
            with open(self.ASK_STATE, encoding="utf-8") as f:
                asked = json.load(f)
        except Exception:
            asked = {}
        asked[name] = time.time()
        try:
            with open(self.ASK_STATE + ".tmp", "w", encoding="utf-8") as f:
                json.dump(asked, f, ensure_ascii=False)
            os.replace(self.ASK_STATE + ".tmp", self.ASK_STATE)
        except Exception:
            pass

    RETRY_PATH = "/AstrBot/data/plugins/monitor_115/retried.json"

    def _load_retry(self) -> dict:
        try:
            with open(self.RETRY_PATH, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    def _save_retry(self, d: dict):
        try:
            tmp = self.RETRY_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, ensure_ascii=False)
            os.replace(tmp, self.RETRY_PATH)
        except Exception:
            pass

    def _schedule_retry(self, name: str) -> bool:
        """无回复的片名：撤出已问列表 → 重新进入提问队列（限次数）。

        用户要求（2026-12-05）：没回复、也没发资源卡片的，再发一遍。
        """
        try:
            _cap_raw = self.cfg.get("ask_max_retries", 1)
            cap = 1 if _cap_raw is None else int(_cap_raw)   # 允许 0=不重试
            rp = self._load_retry()
            tries = int((rp.get(name) or {}).get("tries", 0)) + 1
            if tries > cap:
                return False          # 重试次数用完，保持已问不再重问
            asked = {}
            try:
                with open(self.ASK_STATE, encoding="utf-8") as f:
                    asked = json.load(f)
            except Exception:
                asked = {}
            asked.pop(name, None)     # 撤出已问 → 自动重新进入队列
            with open(self.ASK_STATE, "w", encoding="utf-8") as f:
                json.dump(asked, f, ensure_ascii=False)
            rp[name] = {"tries": tries, "ts": time.time()}
            self._save_retry(rp)
            return True
        except Exception as e:
            logger.warning(f"[monitor115] 重试安排失败: {type(e).__name__}")
            return False

    def _ask_send(self, name: str) -> bool:
        """个人号已改为只读；求片消息不再由 153272457 发送。"""
        logger.warning("[monitor115] 个人号已禁用发群，跳过求片发送: %s", name)
        return False

    QW_RSS = "https://www.qmp4.com/rss.xml"

    def _tmdb(self, path: str) -> dict:
        """调 TMDB（走代理，国内直连超时）"""
        import subprocess
        tok = str(self.cfg.get("tmdb_token") or "")
        proxy = str(self.cfg.get("tmdb_proxy") or "")
        if not tok:
            return {}
        cmd = ["curl", "-sS", "--max-time", "30"]
        if proxy:
            cmd += ["-x", proxy]
        cmd += ["-H", f"Authorization: Bearer {tok}",
                f"https://api.themoviedb.org/3/{path}"]
        try:
            r = subprocess.run(cmd, capture_output=True, timeout=45)
            return json.loads(r.stdout.decode("utf-8", "replace"))
        except Exception:
            return {}

    def _expand_names(self) -> int:
        """用 TMDB 扩充片名库（完整数据源）：
        电影 = 近 365 天上映（中/日/韩/美/英，按热度排序）
        剧集 = 近 90 天首播（同国家集）
        标题用 zh-CN 本地化名（无声。按中文名检索），只追加新名。
        失败时回退七味 RSS。
        """
        try:
            import datetime as _dt
            now = _dt.date.today()
            mv_from = (now - _dt.timedelta(
                days=int(self.cfg.get("tmdb_movie_days", 365)))).isoformat()
            tv_from = (now - _dt.timedelta(
                days=int(self.cfg.get("tmdb_tv_days", 90)))).isoformat()
            today = now.isoformat()
            countries = str(self.cfg.get("tmdb_countries")
                            or "CN|JP|KR|US|GB").replace("|", "%7C")
            pages = int(self.cfg.get("tmdb_pages", 2) or 2)
            names = []
            for pg in range(1, pages + 1):
                d = self._tmdb(
                    "discover/movie?with_origin_country=" + countries +
                    f"&primary_release_date.gte={mv_from}"
                    f"&primary_release_date.lte={today}"
                    f"&sort_by=popularity.desc&page={pg}&language=zh-CN")
                for x in (d.get("results") or []):
                    t = (x.get("title") or "").strip()
                    ot = (x.get("original_title") or "").strip()
                    if t:
                        names.append(t)
                    elif ot:
                        names.append(ot)
                d = self._tmdb(
                    "discover/tv?with_origin_country=" + countries +
                    f"&first_air_date.gte={tv_from}"
                    f"&first_air_date.lte={today}"
                    f"&sort_by=popularity.desc&page={pg}&language=zh-CN")
                for x in (d.get("results") or []):
                    t = (x.get("name") or "").strip()
                    ot = (x.get("original_name") or "").strip()
                    if t:
                        names.append(t)
                    elif ot:
                        names.append(ot)
            if not names:
                return self._expand_from_rss()
            # 清洗 + 去重（已问/已在清单/本轮重复）
            import re as _re
            clean = []
            for t in names:
                t2 = _re.sub(r"\s*更新至.*$", "", t).strip(" -·，。")
                if 2 <= len(t2) <= 40 and t2 not in clean:
                    clean.append(t2)
            try:
                with open(self.cfg.get("ask_names_file"), encoding="utf-8") as f:
                    existing = set(x.strip() for x in f if x.strip())
            except Exception:
                existing = set()
            try:
                asked = set(json.load(open(self.ASK_STATE, encoding="utf-8")))
            except Exception:
                asked = set()
            added = [t for t in clean if t not in existing and t not in asked]
            if added:
                try:
                    with open(self.cfg.get("ask_names_file"), "a",
                              encoding="utf-8") as f:
                        for t in added:
                            f.write(t + "\n")
                    logger.info(f"[monitor115] TMDB 扩充清单 {len(added)} 个新片名："
                                f"{added[:5]}")
                except Exception:
                    return 0
            return len(added)
        except Exception as e:
            logger.warning(f"[monitor115] TMDB 扩充失败: {type(e).__name__}")
            return self._expand_from_rss()

    def _expand_from_rss(self) -> int:
        """从七味站更新流（RSS）提取新片名，追加进 ask_names.txt。

        七味 RSS 本身就是「最近更新的影视」——天然落在
        「电影 365 天 / 剧集 90 天」窗口内。标题清洗掉
        更新至/集数/格式等后缀，取干净片名。
        已问过（asked.json）或已在清单里的不重复追加。
        """
        try:
            import subprocess
            r = subprocess.run(
                ["curl", "-sS", "--max-time", "30", "-A",
                 "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                 self.QW_RSS], capture_output=True, timeout=40)
            body = r.stdout.decode("utf-8", "replace")
        except Exception:
            return 0
        import re as _re
        titles = _re.findall(r"<title>([^<]+)</title>", body)
        clean = []
        for t in titles:
            t = t.strip()
            # 清洗：更新至/第N集/集数/清晰度/年份后缀
            t2 = _re.sub(r"\s*更新至.*$", "", t)
            t2 = _re.sub(r"\[[^\]]*\]", "", t2)
            t2 = _re.sub(r"\s*\(\d{4}\).*$", "", t2)
            t2 = _re.sub(r"\s*第?\d+集.*$", "", t2)
            t2 = _re.sub(r"\s*(4K|1080P|720P|蓝光|高码|杜比).*$", "", t2,
                         flags=_re.I)
            t2 = t2.strip(" -·，。")
            if 2 <= len(t2) <= 40:
                clean.append(t2)
        if not clean:
            return 0
        try:
            with open(self.cfg.get("ask_names_file"), encoding="utf-8") as f:
                existing = set(x.strip() for x in f if x.strip())
        except Exception:
            existing = set()
        try:
            asked = set(json.load(open(self.ASK_STATE, encoding="utf-8")))
        except Exception:
            asked = set()
        added = []
        for t in clean:
            if t in existing or t in asked or t in added:
                continue
            added.append(t)
        if added:
            try:
                with open(self.cfg.get("ask_names_file"), "a",
                          encoding="utf-8") as f:
                    for t in added:
                        f.write(t + "\n")
                logger.info(f"[monitor115] 清单自动扩充 {len(added)} 个新片名："
                            f"{added[:5]}")
            except Exception:
                return 0
        return len(added)

    async def _recall_later(self, mid: str, sec: int):
        """提问后 sec 秒撤回那条 @ 消息（用户要求 2026-12-05：100 秒）"""
        try:
            await asyncio.sleep(sec)
            await asyncio.to_thread(self._ob, "delete_msg",
                                    {"message_id": int(mid)})
            logger.info(f"[monitor115] 已撤回求片消息 {mid}（发送后 {sec} 秒）")
        except Exception as e:
            logger.debug(f"[monitor115] 撤回失败: {type(e).__name__}")

    async def _ask_loop(self):
        """自动求片：每 interval 秒 @ 资源机器人 + 一个剧名。
        清单文件可随时编辑（增删剧名立即生效）；全部问完即停，
        新增名字后需重启或改配置开关重启。"""
        try:
            await asyncio.sleep(15)      # 启动缓冲
            while True:
                if not self.cfg.get("ask_bot_enabled", False):
                    return
                # 暂停恢复时间（用户要求：24 小时后再问）
                _resume = str(self.cfg.get("ask_resume_at") or "")
                if _resume:
                    try:
                        _rt = time.mktime(time.strptime(
                            _resume, "%Y-%m-%d %H:%M:%S"))
                    except Exception:
                        _rt = 0
                    if _rt and time.time() < _rt:
                        logger.info(f"[monitor115] 提问暂停中，将于 {_resume} 恢复")
                        await asyncio.sleep(600)
                        continue
                names = await asyncio.to_thread(self._ask_names)
                if not names:
                    # ① 二轮补问：把第一轮超时跳过的重新问一遍（每片只补一次）
                    if self.cfg.get("ask_second_pass", True):
                        _m = await asyncio.to_thread(self._promote_skipped)
                        if _m:
                            logger.info(f"[monitor115] 开始二轮补问："
                                        f"{_m} 个超时片名重新排队")
                            continue
                    # ② 问过的资源不再问：不重置已问记录。
                    # 清单空了 → 可选自动扩充（TMDB/七味）。用固定名单时
                    # 关掉 ask_auto_expand，避免名单外片名被自动掺入。
                    if self.cfg.get("ask_auto_expand", True):
                        _n = await asyncio.to_thread(self._expand_names)
                        if _n:
                            logger.info(f"[monitor115] 清单扩充 {_n} 个新片名，继续问")
                            continue
                    logger.info("[monitor115] 名单已全部问完"
                                "（ask_auto_expand=%s），等待人工更新名单"
                                % self.cfg.get("ask_auto_expand", True))
                    await asyncio.sleep(600)
                    continue
                name = names[0]
                _mid = await asyncio.to_thread(self._ask_send, name)
                ok = bool(_mid)
                if ok:
                    try:
                        asyncio.get_running_loop().create_task(
                            self._recall_later(
                                _mid,
                                int(self.cfg.get("ask_recall_sec", 100) or 100)))
                    except Exception:
                        pass
                    await asyncio.to_thread(self._mark_asked, name)
                    logger.info(f"[monitor115] 已 @ 资源机器人求片：{name} "
                                f"（剩余 {len(names)-1}）")
                    # 严格 1:1（用户要求 2026-12-05）：问一条、等一条回复。
                    # 收到回复（资源卡片或「找不到」文本）→ 转发 → 再问下一条；
                    # 绝不在回复前抢先提问（旧逻辑 90 秒超时会抢跑）。
                    # 回复判定用消息 ID 去重，防止把上一条的迟到回复误判。
                    _ask_ts = time.time()
                    _gid = str(self.cfg.get("ask_bot_group"))
                    # _bot_recent_mids 是 async 函数——必须直接 await，
                    # 用 to_thread 调用会得到未执行的协程 → 排除集失效 →
                    # 回复永远检测不到（实测 2026-12-05 卡死根因）
                    _before = await self._bot_recent_mids(_gid)
                    _timeout = self._adaptive_timeout()
                    _replied = False
                    # 超时值每轮重读（配置热加载后立即生效，
                    # 否则改小超时要等当前等待结束才生效）
                    _poll = float(self.cfg.get("ask_reply_poll_sec", 2) or 2)
                    while time.time() - _ask_ts < _timeout:
                        await asyncio.sleep(max(0.8, _poll))
                        try:
                            _rep, _n = await self._quick_scan_group(
                                _gid, _ask_ts, _before, name)
                        except Exception:
                            _rep, _n = False, 0
                        if _rep:
                            _replied = True
                            _lat = time.time() - _ask_ts
                            self._record_latency(_lat)
                            logger.info(f"[monitor115] 收到资源机器人回复"
                                        f"（转发 {_n} 条，用时 {_lat:.1f}s，"
                                        f"超时阈值 {_timeout}s），发下一条")
                            break
                    if not _replied:
                        # 无回复 → 记入跳过清单，主名单问完后二轮补问
                        self._record_skip(name)
                        logger.warning(f"[monitor115] 等待 {_timeout} 秒无回复，"
                                       f"跳过后补（已记录待二轮）")
                    # 回复后缓冲（默认 1 秒）：对方一分享完就立刻问下一条
                    await asyncio.sleep(
                        float(self.cfg.get("ask_after_reply_sec", 1) or 1))
                else:
                    logger.warning(f"[monitor115] 求片消息发送失败（下轮重试）：{name}")
                    await asyncio.sleep(int(self.cfg.get("ask_interval_sec", 15) or 15))
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"[monitor115] 求片循环退出: {type(e).__name__}: {e}")

    SELF_QQ = "153272457"

    def _self_id(self) -> str:
        """机器人自己的 QQ 号（避免硬编码）。

        优先级：配置 self_qq → 内存缓存 → OneBot get_login_info。
        都拿不到返回空串（此时防自循环判断退化为不拦截，但正常流程
        会在首条消息时把 event.get_self_id() 缓存下来）。
        """
        v = str(self.cfg.get("self_qq") or "")
        if v:
            return v
        cached = getattr(self, "_self_id_cache", "")
        if cached:
            return str(cached)
        try:
            d = self._ob("get_login_info", {})
            qq = str(((d.get("data") or {}).get("user_id")) or "")
            if qq:
                self._self_id_cache = qq
                return qq
        except Exception:
            pass
        return ""

    LAT_PATH = "/AstrBot/data/plugins/monitor_115/latency.json"

    def _record_latency(self, sec: float):
        """记录一次成功回复的延迟，用于自适应超时"""
        try:
            hist = []
            try:
                with open(self.LAT_PATH, encoding="utf-8") as f:
                    hist = json.load(f)
            except Exception:
                hist = []
            if not isinstance(hist, list):
                hist = []
            hist.append(round(float(sec), 1))
            hist = hist[-50:]          # 只保留最近 50 次
            tmp = self.LAT_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(hist, f)
            os.replace(tmp, self.LAT_PATH)
        except Exception:
            pass

    def _adaptive_timeout(self) -> int:
        """超时 = 最近成功回复的平均延迟 + 15 秒（夹在 20-120 秒）。

        实测正常回复 3-6 秒；夹下限 20 秒防误判，上限 120 秒防卡死。
        可在配置里用 ask_reply_timeout 强制固定值。
        """
        fixed = self.cfg.get("ask_reply_timeout")
        if fixed and int(fixed) > 0:
            return int(fixed)
        try:
            with open(self.LAT_PATH, encoding="utf-8") as f:
                hist = json.load(f)
        except Exception:
            return 20
        vals = [float(x) for x in hist if isinstance(x, (int, float))
                and float(x) > 0]
        if not vals:
            return 20
        # 去掉离群值（>3倍中位数视为异常）
        med = sorted(vals)[len(vals) // 2]
        keep = [v for v in vals if v <= med * 3] or vals
        avg = sum(keep) / len(keep)
        return max(20, min(120, int(round(avg + 15))))

    SKIP_PATH = "/AstrBot/data/plugins/monitor_115/skipped.json"

    def _load_json_path(self, path: str) -> dict:
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            return d if isinstance(d, dict) else {}
        except Exception:
            return {}

    def _save_json_path(self, path: str, d: dict):
        try:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception:
            pass

    def _record_skip(self, name: str):
        """记录超时未回复的片名（供二轮补问）"""
        d = self._load_json_path(self.SKIP_PATH)
        rec = d.get(name) or {}
        rec["ts"] = time.time()
        if "pass" not in rec:
            rec["pass"] = 1          # 第一轮跳过的
        d[name] = rec
        self._save_json_path(self.SKIP_PATH, d)

    def _promote_skipped(self) -> int:
        """二轮补问：把第一轮超时跳过的片名重新放回队列（只补一次）"""
        sk = self._load_json_path(self.SKIP_PATH)
        todo = [n for n, v in sk.items() if int(v.get("pass", 1)) == 1]
        if not todo:
            return 0
        asked = self._load_json_path(self.ASK_STATE)
        for n in todo:
            asked.pop(n, None)       # 撤出已问 → 重新进队列
            sk[n]["pass"] = 2        # 标记已补问过，不再循环
            sk[n]["promoted"] = time.time()
        self._save_json_path(self.ASK_STATE, asked)
        self._save_json_path(self.SKIP_PATH, sk)
        return len(todo)

    def _target_groups(self) -> list:
        """转发目标群列表：target_groups 优先，兼容旧的 target_group"""
        gs = self.cfg.get("target_groups")
        if isinstance(gs, list) and gs:
            return [str(x) for x in gs if str(x).strip()]
        tg = str(self.cfg.get("target_group") or "").strip()
        return [tg] if tg else []

    def _is_target_group(self, gid: str) -> bool:
        return str(gid) in self._target_groups()

    def _group_tag(self, gid: str) -> str:
        """来源群标识（可关闭：source_group_tag=false）"""
        if not self.cfg.get("source_group_tag", True):
            return ""
        return f"\n\n—— 来自QQ群 {gid}"

    def _group_tag_node(self, gid: str) -> dict:
        """卡片用：来源群节点"""
        if not self.cfg.get("source_group_tag", True):
            return {}
        return {"type": "node", "data": {
            "name": "来源", "uin": "153272457",
            "content": [{"type": "text",
                         "data": {"text": f"来自QQ群 {gid}"}}]}}

    def _skip_message(self, uid: str, text: str) -> bool:
        """跳过规则：指定发送者/特殊文本模式的内容不转发"""
        if str(uid) in [str(x) for x in (self.cfg.get("skip_uids") or [])]:
            return True
        for pat in (self.cfg.get("skip_text_patterns") or []):
            if pat and pat in (text or ""):
                return True
        return False

    def _is_our_reply(self, name: str, segs: list, raw: str) -> bool:
        """判断资源机器人的这条消息是否在回复**我们**的提问。

        群里其他人也在提问，别人的回复不能算我们的（否则会抢跑）。
        属于我们的回复需满足其一：
        ① 消息里 @ 了我们的机器人号（对方回复时会 @ 提问者）
        ② 正文/卡片内容里出现我们的片名（归一化去空白/标点后包含）
        ③ 片名前 6 个字出现在内容里（卡片标题常被截断/改写）
        """
        if not name:
            return False
        # ① @ 我们
        for sg in (segs or []):
            if sg.get("type") == "at":
                if str((sg.get("data") or {}).get("qq") or "") == self.SELF_QQ:
                    return True
        if not raw:
            return False
        import re as _re
        def _norm(t: str) -> str:
            return _re.sub(r"[\s\-_：:·・.，,（）()【】\[\]]+", "", t).lower()
        n = _norm(name)
        r = _norm(raw)
        if n and n in r:
            return True
        # 片名被卡片截断/改写：取前 6 字，再退到前 4 字
        for _l in (6, 4):
            if len(n) >= _l and n[:_l] in r:
                return True
        return False

    def _reply_title(self, raw: str) -> str:
        """从对方回复里提取它实际检索的片名。

        文本：「《X》暂无数据」「找到《X》相关资源」
        卡片：同样含这些字样，或 "影视资源: 1. X 2160P"
        """
        if not raw:
            return ""
        m = re.search(r"《([^》]{1,40})》", raw)
        if m:
            return m.group(1).strip()
        m = re.search(r"(?:影视资源|资源)[^\n]{0,6}?(?:找到|搜索|匹配)[^\n]{0,10}?"
                      r"[:：]?\s*([^\n\\]{2,40})", raw)
        if m:
            return m.group(1).strip()
        return ""

    def _title_matches(self, asked: str, replied: str) -> bool:
        """片名是否匹配（归一化后包含 / 前 4 字相同）"""
        if not asked or not replied:
            return False
        def norm(t):
            return re.sub(r"[\s\-_：:·・.，,（）()【】\[\]]+", "", str(t)).lower()
        a, b = norm(asked), norm(replied)
        if not a or not b:
            return False
        if a in b or b in a:
            return True
        for n in (4,):
            if len(a) >= n and len(b) >= n and (a[:n] in b or b[:n] in a):
                return True
        return False

    def _resolve_skipped(self, name: str):
        """迟到的回复命中了之前跳过的片名 → 从补问清单销案"""
        sk = self._load_json_path(self.SKIP_PATH)
        hit = [k for k in sk if self._title_matches(k, name)]
        if not hit:
            return
        for k in hit:
            sk.pop(k, None)
        self._save_json_path(self.SKIP_PATH, sk)
        logger.info(f"[monitor115] 迟到回复匹配跳过片名，已销案：{hit}")

    def _match_skipped_name(self, raw: str) -> str:
        """回复内容是否能对上某个被跳过的片名"""
        if not raw:
            return ""
        sk = self._load_json_path(self.SKIP_PATH)
        for k in sk:
            if self._title_matches(k, raw):
                return k
        return ""

    async def _bot_recent_mids(self, gid: str) -> set:
        """提问前采集资源机器人最近的消息 ID（防把上一条的迟到回复
        误判为这一条的回复——实测 2026-12-05 连续两条提问挤一起的根因）"""
        try:
            h = await asyncio.to_thread(self._ob, "get_group_msg_history",
                                        {"group_id": int(gid), "count": 10})
        except Exception:
            return set()
        ask_qq = str(self.cfg.get("ask_bot_qq") or "")
        mids = set()
        for x in (((h.get("data") or {}).get("messages")) or []):
            uid = str((x.get("sender") or {}).get("user_id") or "")
            if uid == ask_qq:
                mids.add(str(x.get("message_id") or ""))
        return mids

    async def _quick_scan_group(self, gid: str, since_ts: float = 0,
                                exclude_mids: set = None,
                                ask_name: str = ""):
        """轻量扫描单个群最近消息：文本/卡片有未转发链接就立即转发。

        返回 (是否看到针对**我们提问**的回复, 新转发条数)。
        exclude_mids：提问前机器人已有的消息 ID，出现在其中的不算回复。
        ask_name：我们提问的片名——群里别人也在提问，只有回复 @我们
        或内容含这个片名的才算我们的回复（2026-12-05 用户要求）。
        """
        reply_seen = False
        n_fwd = 0
        exc = exclude_mids or set()
        try:
            h = await asyncio.to_thread(self._ob, "get_group_msg_history",
                                        {"group_id": int(gid), "count": 8})
        except Exception:
            return False, 0
        # 先扫一遍：其他人对资源机器人的提问时间点（用于时间窗归属判定）
        others_ask_ts = []
        ask_bot_qq = str(self.cfg.get("ask_bot_qq") or "")
        for x in (((h.get("data") or {}).get("messages")) or []):
            _u = str((x.get("sender") or {}).get("user_id") or "")
            if _u in ("153272457", ask_bot_qq):
                continue
            _t = int(x.get("time") or 0)
            if _t < since_ts - 60:
                continue
            _hit = False
            for _sg in (x.get("message") or []):
                if _sg.get("type") == "at" and str(
                        (_sg.get("data") or {}).get("qq") or "") == ask_bot_qq:
                    _hit = True
                    break
            if _hit:
                others_ask_ts.append(_t)
        ask_qq = str(self.cfg.get("ask_bot_qq") or "")
        for x in reversed(((h.get("data") or {}).get("messages") or [])):
            ts = int(x.get("time") or 0)
            if ts < time.time() - 600:
                continue
            segs = x.get("message") or []
            types = [sg.get("type") for sg in segs]
            uid = str((x.get("sender") or {}).get("user_id") or "")
            if uid == "153272457":
                continue
            _mid = str(x.get("message_id") or "")
            _from_ask_bot = bool(ask_qq and uid == ask_qq
                                 and _mid not in exc
                                 and ts >= since_ts - 2)
            if "forward" in types:
                fid = [sg.get("data", {}).get("id") for sg in segs
                       if sg.get("type") == "forward"][0]
                if _from_ask_bot and ask_name:
                    # 卡片回复：必须能对上我们提问的片名（防止错位：
                    # 群里别人也在提问，对方可能回复别人或回复延迟）
                    try:
                        _fr = await asyncio.to_thread(
                            self._ob, "get_forward_msg", {"id": fid})
                        _raw = json.dumps(_fr.get("data") or {},
                                          ensure_ascii=False)
                    except Exception:
                        _raw = ""
                    if self._is_our_reply(ask_name, segs, _raw):
                        reply_seen = True
                    else:
                        _sk = self._match_skipped_name(_raw)
                        if _sk:
                            self._resolve_skipped(_sk)
                        else:
                            logger.info(f"[monitor115] 回复与提问不符，忽略"
                                        f"（问:{ask_name[:12]}）")
                if await self._catchup_card(gid, uid, fid):
                    n_fwd += 1
            else:
                tx = "".join(str(sg.get("data", {}).get("text") or "")
                             for sg in segs if sg.get("type") == "text")
                if _from_ask_bot and ask_name:
                    if self._is_our_reply(ask_name, segs, tx):
                        reply_seen = True
                    else:
                        _sk = self._match_skipped_name(tx)
                        if _sk:
                            self._resolve_skipped(_sk)
                        else:
                            logger.info(f"[monitor115] 文本回复与提问不符，忽略"
                                        f"（问:{ask_name[:12]}）")
                if await self._catchup_text(gid, uid, tx):
                    n_fwd += 1
        return reply_seen, n_fwd

    # ---------- 发送 ----------
    def _quota_blocked(self) -> bool:
        """官方机器人单群每日主动消息上限；耗尽时暂停扫描，避免重复撞 502。"""
        now = time.time()
        until = float(getattr(self, "_quota_paused_until", 0) or 0)
        if now < until:
            return True
        last = float(getattr(self, "_quota_checked_at", 0) or 0)
        if now - last < 60:
            return False
        self._quota_checked_at = now
        url = str(self.cfg.get("relay_url") or "").strip()
        if not url:
            return False
        base = url.split("/api/", 1)[0]
        try:
            req = urllib.request.Request(
                base + "/api/bots/status",
                headers={"X-Res-Token": str(self.cfg.get("relay_token") or "")},
                method="GET")
            with urllib.request.urlopen(req, timeout=10) as r:
                out = json.loads(r.read().decode("utf-8", "replace"))
            bots = out.get("bots") or {}
            main = out.get("main") or {}
            until_ms = 0.0
            for role in ("115_transfer", "123_transfer"):
                bot = bots.get(role) or {}
                q = bot.get("quotaBlocked")
                if isinstance(q, dict):
                    until_ms = max(until_ms, float(q.get("until") or 0))
                # 新机器人未绑定群时服务端会回退主机器人
                if not bot.get("hasGroupOpenid"):
                    for item in (main.get("quotaBlocked") or []):
                        until_ms = max(until_ms, float((item or {}).get("until") or 0))
            if until_ms > now * 1000:
                self._quota_paused_until = until_ms / 1000.0
                logger.warning(
                    "[monitor115] 分类机器人单群主动消息配额已耗尽，暂停中转至 %s",
                    time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self._quota_paused_until)))
                return True
        except Exception:
            return False
        return False

    def _relay_gate(self) -> None:
        try:
            with _RELAY_GATE:
                wait = _RELAY_NEXT_AT[0] - time.time()
                if wait > 0:
                    time.sleep(wait)
                interval = float(self.cfg.get("relay_min_interval_sec", 3.2) or 3.2)
                _RELAY_NEXT_AT[0] = time.time() + max(0.0, interval)
        except Exception:
            pass

    def _relay(self, text: str, src_gid: str = "") -> bool:
        """NAS 中转（2026-12-19）：个人号只读不发消息。
        把抓到的带 115 链接的消息 POST 给资源库服务，由官方机器人发群并按规则转存。"""
        url = str(self.cfg.get("relay_url") or "").strip()
        if not url:
            return False
        if self._quota_blocked():
            return False
        self._relay_gate()
        try:
            payload = json.dumps({"text": text, "src": str(src_gid or "")}).encode()
            req = urllib.request.Request(
                url, data=payload,
                headers={"Content-Type": "application/json",
                         "X-Res-Token": str(self.cfg.get("relay_token") or "")},
                method="POST")
            with urllib.request.urlopen(req, timeout=40) as r:
                out = json.loads(r.read().decode("utf-8", "replace"))
            ok_post = int((out.get("post") or {}).get("sent") or 0) > 0
            tr = out.get("transfer") or {}
            ok_queue = bool(tr.get("ok")) and bool(tr.get("queued"))
            logger.info("[monitor115] NAS 中转：发群=" + ("ok" if ok_post else "fail")
                        + " 转存=" + ("queued" if ok_queue else str(tr.get("reason") or tr.get("err") or "fail")))
            return ok_post and ok_queue
        except Exception as e:
            try:
                self._quota_checked_at = 0
                if self._quota_blocked():
                    return False
            except Exception:
                pass
            logger.warning(f"[monitor115] NAS 中转异常: {type(e).__name__}: {e}")
            return False

    # ---------- 123 群分享链接（只读监听，后台转给官方机器人） ----------
    def _is_123_group(self, gid: str) -> bool:
        gid = str(gid or "")
        if gid in [str(x) for x in (self.cfg.get("share_123_groups") or [])]:
            return True
        names = getattr(self, "_group_names", None) or {}
        return "123" in str(names.get(gid, ""))

    def _relay_123(self, text: str, src_gid: str = "") -> bool:
        url = str(self.cfg.get("relay_123_url") or "").strip()
        if not url:
            logger.warning("[monitor115] 未配置 relay_123_url，无法转发 123 链接")
            return False
        if self._quota_blocked():
            return False
        self._relay_gate()
        try:
            payload = json.dumps({"text": text, "src": str(src_gid or "")}).encode()
            req = urllib.request.Request(
                url, data=payload,
                headers={"Content-Type": "application/json",
                         "X-Res-Token": str(self.cfg.get("relay_token") or "")},
                method="POST")
            with urllib.request.urlopen(req, timeout=60) as r:
                out = json.loads(r.read().decode("utf-8", "replace"))
            ok_post = int((out.get("post") or {}).get("sent") or 0) > 0
            tr = out.get("transfer") or {}
            ok_queue = bool(tr.get("ok")) and bool(tr.get("queued"))
            logger.info("[monitor115] 123中转：发群=" + ("ok" if ok_post else "fail")
                        + " 转存=" + ("queued" if ok_queue else str(tr.get("reason") or tr.get("err") or "fail")))
            return ok_post and ok_queue
        except Exception as e:
            logger.warning(f"[monitor115] 123中转异常: {type(e).__name__}: {e}")
            return False

    async def _handle_123_text(self, gid: str, uid: str, text: str) -> bool:
        if not self._is_123_group(gid):
            return False
        if not text or not LINK_RE_123.findall(text):
            return False
        if self._skip_message(uid, text):
            return False
        new_keys = []
        for link in LINK_RE_123.findall(text):
            lc = link.split("\\")[0].rstrip("，。；！？）】》\"'")
            m = re.search(r"/(?:s|123pan)/([0-9A-Za-z_-]+)", lc)
            k = "123:" + ((m.group(1) if m else lc[:80]).lower())
            if k not in self._seen and k not in self._pending and k not in new_keys:
                new_keys.append(k)
        if not new_keys:
            return False
        body = text + self._group_tag(gid)
        for k in new_keys:
            self._pending.add(k)
        try:
            ok = await asyncio.to_thread(self._relay_123, body, gid)
            if ok:
                for k in new_keys:
                    self._seen[k] = {"ts": time.time(), "gid": gid, "uid": uid}
                self._save_seen()
                logger.info(f"[monitor115] 123链接已交官方机器人中转 {len(new_keys)} 条来自群{gid}")
            else:
                logger.warning(f"[monitor115] 123链接中转失败 来自群{gid}")
            return ok
        finally:
            for k in new_keys:
                self._pending.discard(k)

    def _send_group(self, gid: str, text: str) -> bool:
        """个人号已改为只读，任何群消息都不再由 153272457 发出。"""
        logger.warning("[monitor115] 个人号已禁用发群，忽略发送: gid=%s text=%s", gid, str(text)[:80])
        return False
