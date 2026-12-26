#!/usr/bin/env python3
"""把最近 N 小时「不太灵」站点更新的资源，按 CF 群同样格式（图片卡片 + 磁力文字）补推到 QQ 群。

用法:
  python3 backfill_qq_24h.py [--hours 24] [--group 100000003] [--dry-run] [--limit N]

范围: 站点最近 N 小时列表按 CF 规则（每集选最佳种子）选出的「集」= 这段时间的「更新」全集。
数据来源:
  1) state.json → submitted：CF 群已推过的磁力（含 magnet/tmdb/title/seed_name/size），直接复用，不再请求站点
  2) 其余（22:52 后 VIP 报错等漏掉的）→ 现场取磁力（magnet_grant，免 VIP）+ TMDB（优先 tmdb_cache，缺则查）
发送格式与 CF 群完全一致：同一张 1080 宽 TMDB 卡片 + `🎬 标题 / 1️⃣ 磁力`。
节流：每条 1.8s，每 25 条停 15s；已发 hash 记入 backfill_qq_state.json（可续跑、不重复）。
不改 state.json（避免与常驻 site_watcher 竞争写）。
"""
import argparse
import datetime
import json
import re
import sys
import time
from collections import Counter
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))
import site_watcher as W  # noqa: E402

BACKFILL_STATE = BASE / "backfill_qq_state.json"


def ts_of(s):
    try:
        return datetime.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--group", type=int, default=100000003)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()

    settings = W.load_settings()
    state = json.load(open(BASE / "state.json", encoding="utf-8"))
    try:
        bf = json.load(open(BACKFILL_STATE, encoding="utf-8"))
    except Exception:
        bf = {}
    done = bf.setdefault("forwarded", {})
    cut = time.time() - args.hours * 3600

    # 1) 站点最近 N 小时 → 按 CF 规则选出「集」
    tok = json.load(open(BASE / "site_token.json", encoding="utf-8")).get("token")
    site = W.SiteClient(settings, tok)
    rows = []
    for sc in (settings.get("categories") or [1, 2, 3, 4, 5]):
        for page in range(1, 41):
            try:
                part = site.latest(int(sc), page, 20)
            except Exception as exc:
                print(f"[warn] 列表 sc={sc} page={page} 失败: {exc}", flush=True)
                break
            if not part:
                break
            fresh = [r for r in part if int(r.get("ezt") or 0) >= cut]
            rows.extend(fresh)
            if len(fresh) < len(part):
                break
            time.sleep(0.15)
    groups = {}
    for row in rows:
        code = W.item_code(row)
        if not code:
            continue
        g = groups.setdefault(code, {"code": code, "title": row.get("title") or "", "rows": []})
        g["rows"].append(row)
        if not g["title"] and row.get("title"):
            g["title"] = row["title"]
    selected = []
    for code, g in groups.items():
        byep = {}
        for r in g["rows"]:
            byep.setdefault(W.episode_key(str(r.get("zname") or "")), []).append(r)
        for ep, rs in byep.items():
            best = W.choose_seed(rs, settings)
            if best:
                selected.append((g["title"], ep, best))

    # 2) 与 CF 已推记录（state.submitted，时间窗内）按 (title, episode_key) 匹配
    sub_by_key = {}
    for x in (state.get("submitted") or []):
        t = ts_of(x.get("at") or "")
        if t < cut:
            continue
        h = str(x.get("hash") or "")
        if not h or not x.get("magnet"):
            continue
        key = (str(x.get("title") or ""), str(x.get("episode_key") or ""))
        sub_by_key[key] = {
            "hash": h, "at": t, "title": str(x.get("title") or ""),
            "link": str(x.get("magnet") or ""),
            "seed": {"id": x.get("seed_id"), "zname": x.get("seed_name") or "", "zsize": x.get("size") or ""},
            "tmdb": x.get("tmdb") or None, "src": "submitted",
        }
    recs = []
    missing = []
    matched = set()
    for title, ep, row in selected:
        key = (title, ep)
        if key in sub_by_key:
            recs.append(sub_by_key[key])
            matched.add(key)
        else:
            missing.append({"title": title, "row": row, "ezt": int(row.get("ezt") or 0), "ep": ep})
    extra = [v for k, v in sub_by_key.items() if k not in matched]
    recs.extend(extra)

    print(f"时间窗 {args.hours}h | 站点条目 {len(rows)} → 选中「集」{len(selected)} 条 | "
          f"CF 记录可复用 {len(matched)} 条 | 现场补取 {len(missing)} 条 | CF 额外记录 {len(extra)} 条 | "
          f"之前已补推 {len(done)} 条", flush=True)
    if args.dry_run:
        print("现场补取按片:", Counter(m["title"] for m in missing).most_common(12), flush=True)
        uniq = {r["hash"]: r for r in recs if r["hash"] not in done}
        print(f"待补推（去重后）: {len(uniq) + len([m for m in missing if m['title'] not in {r['title'] for r in recs}])} 条左右", flush=True)
        return

    # 现场补取：磁力 + TMDB
    tmdb_cache = state.get("tmdb_cache") or {}
    for m in missing:
        row = m["row"]
        title = m["title"]
        try:
            link = site.magnet(str(row.get("id") or ""), str(row.get("magnet_grant") or ""))
            mm = re.search(r"btih:([0-9a-fA-F]{32,40})", link)
            h = (mm.group(1).lower() if mm else link)
            tm = tmdb_cache.get(title)
            if tm is None:
                try:
                    tm = W.tmdb_search(settings, title)
                except Exception:
                    tm = None
                if tm:
                    tmdb_cache[title] = tm
            recs.append({
                "hash": h, "at": m["ezt"], "title": title, "link": link,
                "seed": {"id": row.get("id"), "zname": row.get("zname") or "", "zsize": row.get("zsize") or ""},
                "tmdb": tm, "src": "site-missed",
            })
        except Exception as exc:
            print(f"[warn] 漏项取磁力失败 {title}: {exc}", flush=True)
        time.sleep(0.3)

    uniq = {}
    for r in recs:
        if r["hash"] in done:
            continue
        uniq.setdefault(r["hash"], r)
    items = sorted(uniq.values(), key=lambda r: r["at"])
    if args.limit:
        items = items[:args.limit]
    print(f"待补推 {len(items)} 条（旧→新；已发过跳过 {len(done)} 条）", flush=True)

    ok_n = fail_n = 0
    for i, rec in enumerate(items, 1):
        title = rec["title"]
        link = rec["link"]
        card = None
        if rec.get("tmdb"):
            try:
                card = W.build_movie_card(settings, rec["tmdb"], title, rec["seed"])
            except Exception as exc:
                print(f"[warn] 卡片生成失败 {title}: {exc}", flush=True)
        text = f"🎬 {title}\n1️⃣ {link}"
        ok = W.qq_group_send_image(settings, [args.group], card, text)
        if ok:
            ok_n += 1
            done[rec["hash"]] = W.now_iso()
            bf["updated_at"] = W.now_iso()
            try:
                json.dump(bf, open(BACKFILL_STATE, "w", encoding="utf-8"), ensure_ascii=False)
            except Exception:
                pass
        else:
            fail_n += 1
        if i % 10 == 0 or i == len(items):
            print(f"进度 {i}/{len(items)} | 成功 {ok_n} 失败 {fail_n} | 最近: {title[:26]}", flush=True)
        time.sleep(1.8)
        if i % 25 == 0:
            time.sleep(15)
    print(f"完成：成功 {ok_n} 条，失败 {fail_n} 条，累计已补推 {len(done)} 条", flush=True)


if __name__ == "__main__":
    main()
