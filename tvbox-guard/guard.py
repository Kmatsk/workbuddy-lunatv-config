#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TVBox 过滤网关 (tvbox-guard)
- /            管理页面（状态 / 词库编辑 / 拦截测试）
- /api/tvbox   过滤后的 TVBox 订阅配置（分类剔除 + CMS 走代理）
- /cms/<key>   代理 CMS 源请求，过滤分类与视频列表
- /img?u=      封面图缓存代理（本地缓存 + 后台预热，机顶盒秒开）
- /api/status /api/config /api/test /health

配置文件: /app/config.json （页面保存后立即热加载，无需重启）
"""
import json, os, re, time, base64, gzip, copy, threading, hashlib, urllib.request, urllib.parse
import collections
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from concurrent.futures import ThreadPoolExecutor, as_completed

LUNA = os.environ.get("LUNA_BASE", "http://192.168.3.100:3030")
SELF = os.environ.get("SELF_BASE", "http://192.168.3.100:3032")
LISTEN_PORT = int(os.environ.get("GUARD_PORT", "3032"))
CONFIG_PATH = os.environ.get("GUARD_CONFIG", "/app/config.json")
ADMIN_VER = "v2.46"
START_TS = time.time()
try:
    SELF_HOST = (urllib.parse.urlsplit(SELF).hostname or "").strip()
except Exception:
    SELF_HOST = ""
try:
    LUNA_HOST = (urllib.parse.urlsplit(LUNA).hostname or "").strip()
except Exception:
    LUNA_HOST = ""
# 网关本身与同机 LunaTV 服务的请求都属于「服务流量」，不计入客户端设备
DEFAULT_IGNORE_DEVS = ["192.168.3.100", SELF_HOST, LUNA_HOST]
# 172.17.0.1：容器走桥接网络时，宿主机自己发起的请求会以 docker0 网关地址出现
LOCAL_HOSTS = {"127.0.0.1", "::1", "localhost", "172.17.0.1", SELF_HOST, LUNA_HOST}

DEFAULT_CATS = ["伦理","倫理","里番","成人","福利","情色","色情","写真","激情","三级",
                "av","女优","男优","18禁","限制级","r18","人妖","巨乳","自拍","偷拍",
                "凸凸","啪啪","做爱","援交","夜色","花边"]
DEFAULT_TITLES = ["伦理","倫理","里番","情色","色情","福利","成人","激情","三级","女优",
                  "男优","18禁","限制级","人妖","巨乳","凸凸","啪啪","做爱","援交"]
DEFAULT_PLACEHOLDER = r"^(分类|子类)\s*\d*$"

# 内置擦边词表：词库/订阅表可能没收录、但明显成人向的常见词。
# 策略（用户定）：拿不准的疑似/擦边/模糊一律拦截并记录，只有人工放行白名单里的才算放行。
# 命中这里 → strict_hit 判拦截；若用户认为误伤，把该词加入「人工放行词」白名单即可。
SUSPECT_WORDS = [
    "东京热", "东京不热", "无码", "有码", "破解码", "伦理片", "伦理电影",
    "三级片", "女优", "男优", "av女优", "国产av", "成人av", "色情", "情色", "春药",
    "迷奸", "轮奸", "强奸", "幼交", "福利姬", "露点", "全裸", "裸体",
    "做爱", "性交", "口交", "肛交", "援交", "成人小说", "成人漫画", "成人卡通",
    "成人论坛", "成人电影", "乱伦", "人妖", "jable", "足交", "颜射", "内射", "中出",
]

_f = {"cats": list(DEFAULT_CATS), "titles": list(DEFAULT_TITLES),
      "allow": set(),
      "placeholder": re.compile(DEFAULT_PLACEHOLDER), "mtime": 0.0,
      "disabled": set(), "order": [],
      "sync_min": 5, "backup": True, "keep": 5, "tvcache_min": 5,
      "src_limit": 0, "src_active": "", "tmdb_on": True,
      "fo_on": True, "fo_thresh": 3, "fo_list": [],
      "cats_on": True, "titles_on": True, "filter_on": True,
      # 严格模式：片名 / 分类名 / 影片标签(vod_class) 三处任一命中屏蔽词即剔除
      "strict": True,
      # 词库自动同步：两个实例共用一个分类/标题词库
      "word_sync_on": True, "word_sync_last": 0.0,
      # 未成年保护词库（GitHub 开源词库订阅）：独立于手工词库，自动更新
      "lex_on": True, "lex_auto": True, "lex_hours": 24, "lex_skip": True,
      "lex_ex": [], "lex_sources": set(),
      "search_all": True, "search_limit": 0, "search_merge": False, "pinyin_on": True, "pinyin_aliases": [],
      "agg_on": True, "agg_browse": 8, "agg_search": 0, "agg_tvbox": False, "agg_tvsub": False,
      # TVBOX 下发模式：all=全部普通源 / agg=只下发聚合源 / agg_n=聚合源+前 N 个普通源
      "tvbox_mode": "all", "tvbox_extra": 5,
      "agg_cat_off": set(), "agg_cat_order": [],
      # 分类树会随采集源更新重建：记录「见过的分类名」（只做统计，不隐藏新分类）
      "agg_cat_known": set(),
      "agg_home": "", "agg_page": 20, "agg_top_pg": 1, "agg_sub_pg": 1, "agg_sub_src": 12,
      "agg_fill": True, "agg_fill_max": 20,
      # 采集调度：定时/间隔预采集，采完即停；客户端触发采集可单独关
      "agg_auto_on": True, "agg_auto_sec": 3600, "agg_auto_at": "",
      "agg_auto_scope": "hot", "agg_auto_n": 12, "agg_auto_max": 40,
      "agg_auto_budget": 300, "agg_lazy": True,
      "sync_on": True, "img_on": True, "idle_min": 5, "ignore_dev": set(DEFAULT_IGNORE_DEVS),
      # 缓存容量与保留期：封面/TMDB/总容量都可调，配合每日自动清理防止占满磁盘
      "img_max_mb": 256, "img_keep_days": 30, "img_live_hours": 6, "tmdb_keep_days": 60,
      "cache_max_mb": 512, "cache_auto_clean": True,
      "sh_on": True, "sh_sec": 600, "sh_fail": 3, "sh_ok": 2, "sh_to": 10,
      "asort_on": True, "asort_mode": "avg", "asort_min": 2,
      "asort_scope": "all", "asort_fail_last": True,
      # 自定义源：每个端口独立，append 到从 LunaTV 同步的源里；type=cms(标准苹果CMS) / hongguo(红果短剧)
      "custom": []}
_stats = {"requests": 0, "blocked": 0, "bcat": 0, "btitle": 0, "thit": 0, "tmiss": 0, "lexHits": 0}
STAT_FIELDS = ("cat", "title", "hit", "miss")
STATS_KEEP_MONTHS = max(1, int(os.environ.get("STATS_KEEP_MONTHS", "1")))   # 月度明细只留最近 1 个月，到期自动覆盖
def stats_path():
    return os.path.join(CACHE_DIR, "stats.json")   # CACHE_DIR 是 NAS 上的挂载目录
_stats_p = {"since": 0.0, "months": {}, "dirty": False, "ts": 0.0, "lock": threading.Lock()}
_seen = {}   # 缓存条目 -> [分类已计, 标题已计, 时间]（重启不虚增）


def stats_month_key(t=None):
    return time.strftime("%Y-%m", time.localtime(t if t is not None else time.time()))


def month_rec(mk=None):
    """取本月记录（四个字段齐全），不存在则初始化"""
    mk = mk or stats_month_key()
    with _stats_p["lock"]:
        m = _stats_p["months"].setdefault(mk, {})
        for k in STAT_FIELDS:
            m[k] = int(m.get(k) or 0)
        return m


def stats_load():
    """读取磁盘上的长期统计（重启不丢）"""
    try:
        with open(stats_path(), encoding="utf-8") as f:
            d = json.load(f)
    except FileNotFoundError:
        _stats_p["since"] = time.time()
        return
    except Exception as e:
        print("[stats] load fail:", e, flush=True)
        _stats_p["since"] = time.time()
        return
    _stats["bcat"] = max(0, int(d.get("cat") or 0))
    _stats["btitle"] = max(0, int(d.get("title") or 0))
    _stats["thit"] = max(0, int(d.get("tmdbHit") or 0))
    _stats["tmiss"] = max(0, int(d.get("tmdbMiss") or 0))
    _stats["blocked"] = _stats["bcat"] + _stats["btitle"]
    _stats_p["since"] = float(d.get("since") or time.time())
    months = {}
    for k, v in (d.get("months") or {}).items():
        if isinstance(v, dict):
            months[k] = {f: max(0, int(v.get(f) or 0)) for f in STAT_FIELDS}
    _stats_p["months"] = months
    for k, v in (d.get("seen") or {}).items():
        if isinstance(v, list) and len(v) >= 2:
            try:
                _seen[k] = [int(v[0]), int(v[1]), float(v[2]) if len(v) > 2 else time.time()]
            except Exception:
                pass
    print("[stats] loaded cat=%d title=%d tmdb=%d/%d since=%s" %
          (_stats["bcat"], _stats["btitle"], _stats["thit"], _stats["tmiss"],
           time.strftime("%Y-%m-%d %H:%M", time.localtime(_stats_p["since"]))), flush=True)


def stats_save(force=False):
    """落盘：累计值 + 本月明细（更早的月份自动被覆盖）"""
    with _stats_p["lock"]:
        if not _stats_p["dirty"] and not force:
            return
        if not force and time.time() - float(_stats_p["ts"] or 0) < 20:
            return
        _stats_p["dirty"] = False
        _stats_p["ts"] = time.time()
        mk = stats_month_key()
        months = dict(_stats_p["months"])
        months.setdefault(mk, {f: 0 for f in STAT_FIELDS})
        keep = sorted(months)[-STATS_KEEP_MONTHS:]
        months = {k: {f: int((months[k] or {}).get(f) or 0) for f in STAT_FIELDS} for k in keep}
        _stats_p["months"] = months
        cutoff = time.time() - 7 * 86400
        seen = {k: v for k, v in _seen.items() if float(v[2] or 0) >= cutoff}
        if len(seen) > 400:
            seen = dict(sorted(seen.items(), key=lambda kv: -float(kv[1][2] or 0))[:400])
        data = {"since": _stats_p["since"], "cat": _stats["bcat"], "title": _stats["btitle"],
                "tmdbHit": _stats["thit"], "tmdbMiss": _stats["tmiss"],
                "updated": time.time(), "month": mk, "months": months, "seen": seen}
    try:
        tmp = stats_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(data, ensure_ascii=False, indent=1))
        os.replace(tmp, stats_path())
    except Exception as e:
        print("[stats] save fail:", e, flush=True)


def bump(kind, n=1):
    """kind: cat（分类拦截）/ title（标题拦截）/ hit（TMDB 命中）/ miss（TMDB 未收录）"""
    if n <= 0 or kind not in STAT_FIELDS:
        return
    with _stats_p["lock"]:
        if kind == "cat":
            _stats["bcat"] += n
            _stats["blocked"] += n
        elif kind == "title":
            _stats["btitle"] += n
            _stats["blocked"] += n
        elif kind == "hit":
            _stats["thit"] += n
        else:
            _stats["tmiss"] += n
        m = _stats_p["months"].setdefault(stats_month_key(), {})
        m[kind] = int(m.get(kind) or 0) + n
        _stats_p["dirty"] = True


def bump_key(key, kind, cur):
    """同一条缓存记录只累计一次：重启后重新预热不会把数字刷高"""
    try:
        cur = int(cur or 0)
    except Exception:
        return
    if cur <= 0 or not key:
        return
    idx = 0 if kind == "cat" else 1
    with _stats_p["lock"]:
        prev = _seen.get(key) or [0, 0, 0.0]
        if cur <= int(prev[idx] or 0):
            prev[2] = time.time()
            _seen[key] = prev
            return
        delta = cur - int(prev[idx] or 0)
        prev[idx] = cur
        prev[2] = time.time()
        _seen[key] = prev
    _stats_p["dirty"] = True
    bump(kind, delta)


def stats_reset():
    with _stats_p["lock"]:
        _stats["bcat"] = _stats["btitle"] = _stats["blocked"] = 0
        _stats["thit"] = _stats["tmiss"] = 0
        _stats["requests"] = 0
        _stats_p["since"] = time.time()
        _stats_p["months"] = {stats_month_key(): {f: 0 for f in STAT_FIELDS}}
        _seen.clear()
        _stats_p["dirty"] = True
    stats_save(True)
    print("[stats] reset", flush=True)
# ---------------- 搜索统计 ----------------
# 每个关键词记录「总次数 / 当日次数 / 命中屏蔽次数 / 最近搜索时间」
# 落盘 cache/searchstats.json，重启不清零，只保留次数最多的 500 个关键词
SEARCH_KEEP = 500
_search_stats = {}          # word -> {"n","dayn","day","blocked","first","last"}
_ss_lock = threading.Lock()
_ss_meta = {"dirty": False, "ts": 0.0}


def searchstats_path():
    return os.path.join(CACHE_DIR, "searchstats.json")


def searchstats_load():
    global _search_stats
    try:
        with open(searchstats_path(), "r", encoding="utf-8") as fp:
            d = json.load(fp)
        if isinstance(d, dict):
            _search_stats = {str(k)[:50]: v for k, v in d.items() if isinstance(v, dict)}
    except Exception:
        pass
    print("[searchstats] loaded %d words" % len(_search_stats), flush=True)


def searchstats_save(force=False):
    with _ss_lock:
        if not _ss_meta["dirty"] and not force:
            return
        if not force and time.time() - float(_ss_meta["ts"] or 0) < 15:
            return
        _ss_meta["dirty"] = False
        _ss_meta["ts"] = time.time()
        data = dict(sorted(_search_stats.items(),
                           key=lambda kv: -int((kv[1] or {}).get("n") or 0))[:SEARCH_KEEP])
    try:
        tmp = searchstats_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(data, ensure_ascii=False))
        os.replace(tmp, searchstats_path())
    except Exception as e:
        print("[searchstats] save fail:", e, flush=True)


def search_bump(word, blocked=False):
    w = (word or "").strip()[:50]
    if not w:
        return
    today = day_key(time.time())
    with _ss_lock:
        r = _search_stats.get(w)
        if r is None:
            r = _search_stats[w] = {"n": 0, "dayn": 0, "day": today, "blocked": 0,
                                    "first": time.time(), "last": 0.0}
        if r.get("day") != today:      # 跨天：当日计数归零
            r["day"], r["dayn"] = today, 0
        r["n"] = int(r.get("n") or 0) + 1
        r["dayn"] = int(r.get("dayn") or 0) + 1
        r["last"] = time.time()
        if blocked:
            r["blocked"] = int(r.get("blocked") or 0) + 1
        _ss_meta["dirty"] = True
        if len(_search_stats) > SEARCH_KEEP + 100:   # 只留次数最多的关键词
            for k in sorted(_search_stats,
                            key=lambda k: int((_search_stats[k] or {}).get("n") or 0)
                            )[:len(_search_stats) - SEARCH_KEEP]:
                _search_stats.pop(k, None)


def searchstats_snapshot():
    with _ss_lock:
        today = day_key(time.time())
        items = []
        for w, r in _search_stats.items():
            d = dict(r)
            d["word"] = w
            d["today"] = int(d.get("dayn") or 0) if d.get("day") == today else 0
            items.append(d)
        items.sort(key=lambda x: (-int(x.get("n") or 0), x["word"]))
        since = min([float(x.get("first") or 0) for x in items] or [0])
        return {"ok": True, "day": today,
                "words": len(items),
                "total": sum(int(x.get("n") or 0) for x in items),
                "today": sum(int(x.get("today") or 0) for x in items),
                "since": since, "items": items[:200]}


def searchstats_reset():
    with _ss_lock:
        _search_stats.clear()
        _ss_meta["dirty"] = True
    searchstats_save(True)
    print("[searchstats] reset", flush=True)


# ---------------- 在线设备统计 ----------------
# 每个设备记录「当日 / 本月 / 累计」请求次数与最后活跃时间；超过阈值没有数据流就不算在线
# 明细按「日」「月」两级汇总落盘 cache/devices.json：日保留 31 天、月保留 6 个月，到期自动覆盖
DEV_KEEP_DAYS = 31
DEV_KEEP_MONTHS = 6
_clients = {}
_clients_lock = threading.Lock()
_clients_meta = {"dirty": False, "ts": 0.0}
_hist = {"days": {}, "months": {}}


def dev_path():
    return os.path.join(CACHE_DIR, "devices.json")


def day_key(t=None):
    return time.strftime("%Y-%m-%d", time.localtime(t if t is not None else time.time()))


def month_key(t=None):
    return time.strftime("%Y-%m", time.localtime(t if t is not None else time.time()))


def _is_docker_gw(ip):
    """172.16/12 里的 x.x.x.1：docker 网桥网关，宿主机/容器自身流量的来源，不是客户端"""
    try:
        a, b, c, d = [int(x) for x in str(ip).split(".")]
    except Exception:
        return False
    return a == 172 and 16 <= b <= 31 and d == 1


def ignore_hosts():
    """网关自身 + NAS/LunaTV 服务的请求不算客户端设备"""
    return set(LOCAL_HOSTS) | {str(x) for x in (_f.get("ignore_dev") or set()) if str(x).strip()}


# ---------------- 设备 MAC ----------------
# 容器在 bridge 网络里，自己的 /proc/net/arp 只有网桥网关；
# compose 把宿主机 /proc/1/net/arp 挂到 /host/arp（只读），从这里读宿主机 ARP 表拿真实客户端 MAC。
ARP_FILES = [os.environ.get("GUARD_ARP", "/host/arp"), "/proc/net/arp"]
_mac = {"ts": 0.0, "map": {}}
_mac_lock = threading.Lock()


def arp_refresh(min_gap=15):
    """读取宿主机 ARP 表（15 秒内不重复读）；同一 IP 只取第一条有效 MAC"""
    now = time.time()
    with _mac_lock:
        if now - float(_mac["ts"] or 0) < min_gap:
            return _mac["map"]
        m = {}
        for fp in ARP_FILES:
            try:
                with open(fp, "r", encoding="utf-8", errors="replace") as f:
                    lines = f.read().splitlines()
            except Exception:
                continue
            for ln in lines[1:]:
                parts = ln.split()
                if len(parts) < 4:
                    continue
                ip, hw = parts[0], parts[3].lower()
                if hw in ("00:00:00:00:00:00", "incomplete") or hw.count(":") != 5:
                    continue
                m.setdefault(ip, hw)
            if m:
                break        # 宿主机 ARP 表优先，读到了就不再退回去看容器内的
        _mac["map"] = m
        _mac["ts"] = now
        return m


def mac_of(ip):
    """ip → MAC（读不到就返回空，界面上显示 —）"""
    if not ip:
        return ""
    try:
        return arp_refresh().get(str(ip), "")
    except Exception:
        return ""


def _hist_prune():
    """只保留最近 31 天与最近 6 个月，过期自动覆盖"""
    days = _hist["days"]
    for k in sorted(days)[:-DEV_KEEP_DAYS]:
        days.pop(k, None)
    months = _hist["months"]
    for k in sorted(months)[:-DEV_KEEP_MONTHS]:
        months.pop(k, None)


def devices_load():
    global _hist
    try:
        with open(dev_path(), encoding="utf-8") as f:
            d = json.load(f)
    except FileNotFoundError:
        return
    except Exception as e:
        print("[dev] load fail:", e, flush=True)
        return
    now = time.time()
    today, mon = day_key(now), month_key(now)
    with _clients_lock:
        for ip, r in (d.get("devices") or {}).items():
            if not isinstance(r, dict):
                continue
            if float(r.get("ts") or 0) < now - 3 * 86400:
                continue
            _clients[ip] = {"n": int(r.get("n") or 0), "first": float(r.get("first") or now),
                            "ts": float(r.get("ts") or 0), "ua": str(r.get("ua") or ""),
                            "path": str(r.get("path") or ""), "day": str(r.get("day") or ""),
                            "dayn": int(r.get("dayn") or 0),
                            "mac": str(r.get("mac") or ""),
                            "dayFirst": float(r.get("dayFirst") or 0)}
        h = d.get("hist") or {}
        if isinstance(h.get("days"), dict) or isinstance(h.get("months"), dict):
            _hist = {"days": {k: v for k, v in (h.get("days") or {}).items() if isinstance(v, dict)},
                     "months": {k: v for k, v in (h.get("months") or {}).items() if isinstance(v, dict)}}
        else:
            # 老版本只有设备计数：用当日/累计值补一份日与月的底账
            for ip, r in _clients.items():
                dn = int(r.get("dayn") or 0)
                if dn <= 0:
                    continue
                _hist["days"].setdefault(today, {"n": 0, "dev": {}})
                _hist["months"].setdefault(mon, {"n": 0, "dev": {}})
                _hist["days"][today]["n"] += dn
                _hist["months"][mon]["n"] += dn
                _hist["days"][today]["dev"][ip] = _hist["days"][today]["dev"].get(ip, 0) + dn
                _hist["months"][mon]["dev"][ip] = _hist["months"][mon]["dev"].get(ip, 0) + dn
    _hist_prune()
    print("[dev] loaded %d devices, %d days, %d months" %
          (len(_clients), len(_hist["days"]), len(_hist["months"])), flush=True)


def devices_save(force=False):
    with _clients_lock:
        if not _clients_meta["dirty"] and not force:
            return
        if not force and time.time() - float(_clients_meta["ts"] or 0) < 30:
            return
        _clients_meta["dirty"] = False
        _clients_meta["ts"] = time.time()
        snap = {k: dict(v) for k, v in _clients.items()}
        hist = {"days": copy.deepcopy(_hist["days"]), "months": copy.deepcopy(_hist["months"])}
    try:
        tmp = dev_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps({"updated": time.time(), "devices": snap, "hist": hist}, ensure_ascii=False))
        os.replace(tmp, dev_path())
    except Exception as e:
        print("[dev] save fail:", e, flush=True)


def devices_reset():
    """手动清零：清空设备列表与日/月历史（设备下次请求会重新接入统计）"""
    with _clients_lock:
        _clients.clear()
        _hist["days"].clear()
        _hist["months"].clear()
        _clients_meta["dirty"] = True
    devices_save(True)
    print("[devices] reset", flush=True)


def dev_touch(ip, ua, path):
    """一次数据流：更新设备当日/本月/累计次数、最后活跃时间，以及日/月汇总"""
    now = time.time()
    today, mon = day_key(now), month_key(now)
    with _clients_lock:
        rec = _clients.get(ip)
        if rec is None:
            rec = _clients[ip] = {"n": 0, "first": now, "ts": 0.0, "ua": ua, "path": path,
                                  "day": today, "dayn": 0, "dayFirst": now, "mac": mac_of(ip)}
        if not rec.get("mac"):
            rec["mac"] = mac_of(ip)
        if rec.get("day") != today:      # 跨天：今日计数归零，累计保留
            rec["day"], rec["dayn"], rec["dayFirst"] = today, 0, now
        rec["n"] = int(rec.get("n") or 0) + 1
        rec["dayn"] = int(rec.get("dayn") or 0) + 1
        rec["ts"] = now
        rec["ua"] = ua
        rec["path"] = path
        for bucket, k in ((_hist["days"], today), (_hist["months"], mon)):
            e = bucket.setdefault(k, {"n": 0, "dev": {}})
            e["n"] = int(e.get("n") or 0) + 1
            e["dev"][ip] = int((e["dev"].get(ip) or 0)) + 1
        _hist_prune()
        _clients_meta["dirty"] = True
        if len(_clients) > 80:           # 清掉 3 天没动静的设备
            for k in [k for k, v in _clients.items() if now - float(v.get("ts") or 0) > 3 * 86400]:
                _clients.pop(k, None)
    devices_save()


def devices_snapshot():
    """在线判定 + 当日/本月统计（空转超过 onlineIdleMinutes 即离线）"""
    now = time.time()
    idle = max(60, min(86400, int(_f.get("idle_min") or 5) * 60))
    today, mon = day_key(now), month_key(now)
    skip = ignore_hosts()
    def _sk(ip):
        return ip in skip or _is_docker_gw(ip)
    with _clients_lock:
        items = [(k, dict(v)) for k, v in _clients.items()]
        hday = copy.deepcopy(_hist["days"].get(today) or {"n": 0, "dev": {}})
        hmon = copy.deepcopy(_hist["months"].get(mon) or {"n": 0, "dev": {}})
        trend = []
        for k, v in sorted(_hist["days"].items())[-7:]:
            dev = {i: c for i, c in ((v or {}).get("dev") or {}).items() if not _sk(i)}
            trend.append((k, sum(int(c or 0) for c in dev.values()), len(dev)))
    out = []
    fd = flow_snapshot().get("devices") or {}
    for ip, r in items:
        if _sk(ip):
            continue
        ago = now - float(r.get("ts") or 0)
        if ago > 86400:
            continue          # 超过 24 小时没动静才移出列表；跨天不清空，避免凌晨设备集体消失
        is_today = r.get("day") == today
        fb = fd.get(ip) or {}
        out.append({"ip": ip, "mac": r.get("mac") or mac_of(ip),
                    "online": ago <= idle, "ago": round(ago, 1),
                    "n": int((hday.get("dev") or {}).get(ip) or (r.get("dayn") or 0 if is_today else 0)),
                    "month": int((hmon.get("dev") or {}).get(ip) or 0),
                    "total": int(r.get("n") or 0),
                    "nowB": float(fb.get("now") or 0),
                    "dayB": int(fb.get("day") or 0),
                    "monthB": int(fb.get("month") or 0),
                    "totalB": int(fb.get("total") or 0),
                    "path": r.get("path") or "", "ua": r.get("ua") or "",
                    "seenAt": float(r.get("dayFirst") or 0)})
    out.sort(key=lambda x: (not x["online"], -x["n"]))
    return {"idleMin": idle // 60, "idleSec": idle, "day": today, "month": mon,
            "online": sum(1 for x in out if x["online"]), "today": len(out),
            "monthDevices": len([k for k in (hmon.get("dev") or {}) if not _sk(k)]),
            "dayRequests": sum(int(c or 0) for i, c in (hday.get("dev") or {}).items() if not _sk(i)),
            "monthRequests": sum(int(c or 0) for i, c in (hmon.get("dev") or {}).items() if not _sk(i)),
            "devices": out[:30],
            "trend": [{"day": d, "n": n, "devices": c} for d, n, c in trend],
            "serverTime": now}


# ---------------- 流量统计 ----------------
# 只计量「网关 → 机顶盒」方向的响应字节（订阅配置 / 分类列表 / 详情 / 封面），
# 管理页自身与探测流量不计入，避免刷管理页把数字刷高。
# 日 / 月 / 累计落盘 cache/traffic.json，重启不清零；实时速率用内存滚动窗口，不落盘。
FLOW_KEEP = 120        # 全局速率窗口（秒）：120 秒足够算「实时」与「近 1 分钟平均」
FLOW_DEV_KEEP = 30     # 单设备速率窗口（秒）
_flow = {"total": 0, "day": "", "dayB": 0, "month": "", "monthB": 0,
         "since": time.time(), "dev": {}, "win": []}
_flow_lock = threading.Lock()
_flow_meta = {"dirty": False, "ts": 0.0}


def flow_path():
    return os.path.join(CACHE_DIR, "traffic.json")


def _flow_roll(tk, mk):
    """跨天 / 跨月归零（调用方持锁）"""
    if _flow["day"] != tk:
        _flow["day"], _flow["dayB"] = tk, 0
    if _flow["month"] != mk:
        _flow["month"], _flow["monthB"] = mk, 0


def flow_load():
    try:
        with open(flow_path(), encoding="utf-8") as f:
            d = json.load(f)
    except FileNotFoundError:
        return
    except Exception as e:
        print("[flow] load fail:", e, flush=True)
        return
    now = time.time()
    with _flow_lock:
        _flow["total"] = int(d.get("total") or 0)
        _flow["day"] = str(d.get("day") or day_key(now))
        _flow["dayB"] = int(d.get("dayB") or 0)
        _flow["month"] = str(d.get("month") or month_key(now))
        _flow["monthB"] = int(d.get("monthB") or 0)
        _flow["since"] = float(d.get("since") or now)
        for ip, r in (d.get("dev") or {}).items():
            if not isinstance(r, dict):
                continue
            _flow["dev"][str(ip)] = {"t": int(r.get("t") or 0),
                                     "d": int(r.get("d") or 0),
                                     "day": str(r.get("day") or _flow["day"]),
                                     "m": int(r.get("m") or 0),
                                     "mon": str(r.get("mon") or _flow["month"]),
                                     "win": []}
        _flow_roll(day_key(now), month_key(now))
        total = _flow["total"]
        n = len(_flow["dev"])
    print("[flow] loaded %.1f MB / %d devices" % (total / 1048576.0, n), flush=True)


def flow_save(force=False):
    with _flow_lock:
        if not _flow_meta["dirty"] and not force:
            return
        if not force and time.time() - float(_flow_meta["ts"] or 0) < 30:
            return
        _flow_meta["dirty"] = False
        _flow_meta["ts"] = time.time()
        snap = {"updated": time.time(), "total": int(_flow["total"]),
                "day": _flow["day"], "dayB": int(_flow["dayB"]),
                "month": _flow["month"], "monthB": int(_flow["monthB"]),
                "since": float(_flow["since"]),
                "dev": {ip: {"t": int(r["t"]), "d": int(r["d"]), "day": r["day"],
                             "m": int(r["m"]), "mon": r["mon"]}
                        for ip, r in _flow["dev"].items()}}
    try:
        tmp = flow_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(snap, ensure_ascii=False))
        os.replace(tmp, flow_path())
    except Exception as e:
        print("[flow] save fail:", e, flush=True)


def flow_note(ip, nb):
    """记一笔出向字节；ip 为服务流量（自身/LunaTV/网桥）时只进总量、不进设备明细"""
    try:
        nb = int(nb or 0)
    except Exception:
        return
    if nb <= 0:
        return
    now = time.time()
    tk, mk = day_key(now), month_key(now)
    svc = (not ip) or ip in ignore_hosts() or _is_docker_gw(ip)
    if svc:      # 网关自身 / NAS LunaTV / 网桥：既不算设备，也不进总量，保证「总量 = 设备合计」
        return
    with _flow_lock:
        _flow_roll(tk, mk)
        _flow["total"] += nb
        _flow["dayB"] += nb
        _flow["monthB"] += nb
        w = _flow["win"]
        w.append((now, nb))
        if len(w) > 4096:
            del w[:len(w) - 4096]
        r = _flow["dev"].get(ip)
        if r is None:
            r = _flow["dev"][ip] = {"t": 0, "d": 0, "day": tk, "m": 0, "mon": mk, "win": []}
        if r["day"] != tk:
            r["day"], r["d"] = tk, 0
        if r["mon"] != mk:
            r["mon"], r["m"] = mk, 0
        r["t"] += nb
        r["d"] += nb
        r["m"] += nb
        rw = r["win"]
        rw.append((now, nb))
        if len(rw) > 512:
            del rw[:len(rw) - 512]
        _flow_meta["dirty"] = True
    flow_save()


def flow_reset():
    """清零流量统计（跟「清零统计」按钮一起用）"""
    now = time.time()
    with _flow_lock:
        _flow["total"] = 0
        _flow["day"], _flow["dayB"] = day_key(now), 0
        _flow["month"], _flow["monthB"] = month_key(now), 0
        _flow["since"] = now
        _flow["dev"].clear()
        _flow["win"] = []
        _flow_meta["dirty"] = True
    flow_save(True)
    print("[flow] reset", flush=True)


def flow_snapshot():
    """总量 + 实时速率 + 最近 1 分钟走势（30 根 2 秒柱）+ 每设备用量"""
    now = time.time()
    tk, mk = day_key(now), month_key(now)
    with _flow_lock:
        _flow_roll(tk, mk)
        w = _flow["win"]
        cut = now - FLOW_KEEP
        if w and w[0][0] < cut:
            del w[:next((i for i, x in enumerate(w) if x[0] >= cut), len(w))]
        r10 = sum(b for t, b in w if t >= now - 10) / 10.0
        r60 = sum(b for t, b in w if t >= now - 60) / 60.0
        spark = [0] * 30
        for t, b in w:
            i = 29 - int((now - t) // 2)
            if 0 <= i < 30:
                spark[i] += b
        dev = {}
        dc = now - FLOW_DEV_KEEP
        for ip, r in _flow["dev"].items():
            rw = r["win"]
            if rw and rw[0][0] < dc:
                del rw[:next((i for i, x in enumerate(rw) if x[0] >= dc), len(rw))]
            dev[ip] = {"now": round(sum(b for _, b in rw) / float(FLOW_DEV_KEEP), 1),
                       "day": int(r["d"]) if r["day"] == tk else 0,
                       "month": int(r["m"]) if r["mon"] == mk else 0,
                       "total": int(r["t"])}
        return {"ok": True, "port": LISTEN_PORT, "now": round(r10, 1), "avg": round(r60, 1),
                "day": int(_flow["dayB"]), "month": int(_flow["monthB"]),
                "total": int(_flow["total"]), "since": float(_flow["since"]),
                "dayKey": tk, "monthKey": mk, "spark": spark,
                "devices": dev, "serverTime": now}


def read_config_file():
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as fp:
            return json.load(fp)
    except Exception:
        return {"categories": list(DEFAULT_CATS), "titles": list(DEFAULT_TITLES),
                "placeholderPattern": DEFAULT_PLACEHOLDER,
                "disabledSources": [], "sourceOrder": [],
                "sourceSyncMinutes": 5, "backupOnSave": True, "backupKeep": 5,
                "tvboxRefreshMinutes": 5, "sourceLimit": 0, "activeSource": "",
                "backupSources": [], "autoFailover": True, "failoverThreshold": 3}


def _dedup_words(seq):
    """词表保序去重：防止一个输入框内重复多次录入同一个词。"""
    out, seen = [], set()
    for w in seq or ():
        s = str(w).strip()
        low = s.lower()
        if s and low not in seen:
            seen.add(low)
            out.append(s)
    return out


def apply_config(c):
    _f["cats"] = _dedup_words(str(w).lower() for w in (c.get("categories") or DEFAULT_CATS))
    _f["titles"] = _dedup_words(str(w).lower() for w in (c.get("titles") or DEFAULT_TITLES))
    _f["allow"] = {str(w).strip().lower() for w in (c.get("allowWords") or []) if str(w).strip()}
    _f["placeholder"] = re.compile(c.get("placeholderPattern") or DEFAULT_PLACEHOLDER)
    _f["disabled"] = {str(k) for k in (c.get("disabledSources") or []) if str(k).strip()}
    _f["order"] = [str(k) for k in (c.get("sourceOrder") or []) if str(k).strip()]
    # 自定义源功能已下线：始终为空，忽略配置中可能残留的 customSources
    _f["custom"] = []
    _f["sync_min"] = max(1, min(60, int(c.get("sourceSyncMinutes") or 5)))
    _f["backup"] = bool(c.get("backupOnSave", True))
    _f["keep"] = max(1, min(50, int(c.get("backupKeep") or 5)))
    _f["tvcache_min"] = max(1, min(120, int(c.get("tvboxRefreshMinutes") or 5)))
    _f["src_limit"] = max(0, min(50, int(c.get("sourceLimit") or 0)))
    _f["src_active"] = str(c.get("activeSource") or "").strip()
    _f["fo_on"] = bool(c.get("autoFailover", True))
    _f["fo_list"] = [str(k).strip() for k in (c.get("backupSources") or []) if str(k).strip()]
    try:
        _th = int(c.get("failoverThreshold") or 3)
    except Exception:
        _th = 3
    _f["fo_thresh"] = max(1, min(10, _th))
    _f["tmdb_on"] = bool(c.get("tmdbEnabled", True))
    _f["cats_on"] = bool(c.get("categoryFilterEnabled", True))
    _f["titles_on"] = bool(c.get("titleFilterEnabled", True))
    _f["filter_on"] = bool(c.get("filterEnabled", True))
    # 严格模式：片名 / 分类名 / 影片标签(vod_class) 任一命中屏蔽词就剔除
    _f["strict"] = bool(c.get("strictEnabled", True))
    # 词库自动同步（word_sync）：3032 / 3035 共用一个分类词库 + 标题词库，
    # 保存词库时自动推给另一个实例（见 save_config 尾部）
    _f["word_sync_on"] = bool(c.get("wordSyncEnabled", True))
    try:
        _f["word_sync_last"] = float(c.get("wordSyncLast") or 0)
    except Exception:
        _f["word_sync_last"] = 0.0
    # 未成年保护词库（GitHub 订阅）：参与三层过滤，自动更新、可单独关
    _f["lex_on"] = bool(c.get("lexiconEnabled", True))
    _f["lex_auto"] = bool(c.get("lexiconAutoUpdate", True))
    _f["lex_hours"] = max(1, min(168, int(c.get("lexiconIntervalHours") or 24)))
    _f["lex_skip"] = bool(c.get("lexiconSkipRisky", True))
    _f["lex_ex"] = [str(x).strip().lower() for x in (c.get("lexiconExclude") or []) if str(x).strip()]
    # 17 个 GitHub 词库各自开关：只收录启用的；缺省=全部启用（用户要绝无疏漏）
    _src_ids = {s["id"] for s in LEX_SOURCES}
    _f["lex_sources"] = set(str(x) for x in (c.get("lexSources") or [])) & _src_ids \
        if c.get("lexSources") is not None else set(_src_ids)
    # 分类词库与标题词库保持独立（用户定：两个输入框独立也行）。
    # 各自在 apply_config 读入时已去重（保序），防止单框内重复多次录入。
    _f["cats_all"] = list(_f["cats"])
    # 3035 全分类实例：屏蔽总开关/分类/标题改由配置文件手动控制
    # （默认按 config-open.json，通常全关＝全部放行）。不再无条件强制关闭。
    # 注意：聚合树保留全部细分类的逻辑由 OPEN_MODE 独立控制，与此处开关无关。
    _f["search_all"] = bool(c.get("searchAllSources", True))
    _f["search_limit"] = max(0, min(50, int(c.get("searchLimit") or 0)))
    # 搜索结果合并：False=每个来源单独一条（能看到更新集数最全的源），True=同剧合并成一条多线路
    # 用户实际反馈聚合后只显示某一个源的集数（29/30），更新31集的源被合并逻辑挤掉，故默认不合并
    _f["search_merge"] = bool(c.get("searchMerge", False))
    # 拼音搜索：总开关 + 用户自定义别名（{alias,word,note}）
    _f["pinyin_on"] = bool(c.get("pinyinSearchOn", True))
    _aliases = []
    for a in (c.get("pinyinAliases") or []):
        if isinstance(a, dict):
            al = str(a.get("alias") or "").strip().lower()
            wd = str(a.get("word") or "").strip()
            if al and wd:
                _aliases.append({"alias": al, "word": wd, "note": str(a.get("note") or "").strip()})
    _f["pinyin_aliases"] = _aliases
    try:
        _py_idx["ts"] = 0.0; _py_idx["data"] = {}; _py_idx["pool"] = {}   # 配置变更：拼音索引立即失效重建
    except Exception:
        pass
    _f["agg_on"] = bool(c.get("aggEnabled", True))
    _f["agg_browse"] = max(1, min(20, int(c.get("aggBrowseSources") or 8)))
    _f["agg_search"] = max(0, min(50, int(c.get("aggSearchSources") or 0)))
    _f["agg_tvbox"] = bool(c.get("aggInTvbox", False))
    _tm = str(c.get("tvboxMode") or "all").strip().lower()
    _f["tvbox_mode"] = _tm if _tm in ("all", "agg", "agg_n") else "all"
    _f["tvbox_extra"] = max(1, min(50, int(c.get("tvboxExtraSources") or 5)))
    _f["agg_tvsub"] = bool(c.get("aggTvSubs", False))
    _f["agg_cat_off"] = {str(x).strip() for x in (c.get("aggCatOff") or []) if str(x).strip()}
    _f["agg_cat_order"] = [str(x).strip() for x in (c.get("aggCatOrder") or []) if str(x).strip()]
    _f["agg_cat_known"] = {str(x).strip() for x in (c.get("aggCatKnown") or []) if str(x).strip()}
    _f["agg_home"] = str(c.get("aggHomeCat") or "").strip()
    _f["agg_page"] = max(10, min(60, int(c.get("aggPageSize") or 20)))
    _f["agg_top_pg"] = max(1, min(5, int(c.get("aggTopPages") or 1)))
    _f["agg_sub_pg"] = max(1, min(5, int(c.get("aggSubPages") or 1)))
    _f["agg_sub_src"] = max(1, min(20, int(c.get("aggSubSources") or 12)))
    # 优质线路（同剧多源合并 + 换源排序）
    _f["line_merge"] = bool(c.get("lineMergeEnabled", True))
    _f["line_max"] = max(2, min(40, int(c.get("lineMax") or 20)))
    _lm = str(c.get("lineRankMode") or "direct").strip().lower()
    _f["line_rank"] = _lm if _lm in ("direct", "speed", "source") else "direct"
    _f["line_probe_on"] = bool(c.get("lineProbeEnabled", True))
    _f["line_dedupe"] = bool(c.get("lineDedupeEnabled", True))   # 相同线路/重复源筛查
    # 空白源补位：名额内的源没采到数据就跳过，用后面的源补足「有效源数量」
    _f["agg_fill"] = bool(c.get("aggFillEnabled", True))
    _f["agg_fill_max"] = max(1, min(40, int(c.get("aggFillMax") or 20)))
    # 采集调度：自动预采集（到点跑一轮，采完就停，不在后台常驻循环抓取）
    _f["agg_auto_on"] = bool(c.get("aggAutoCollectEnabled", True))
    _f["agg_auto_sec"] = max(300, min(86400, int(c.get("aggAutoInterval") or 3600)))
    _at = str(c.get("aggAutoAt") or "").strip()
    m = re.match(r"^(\d{1,2})\s*[:：]\s*(\d{1,2})$", _at) if _at else None
    _f["agg_auto_at"] = ("%02d:%02d" % (max(0, min(23, int(m.group(1)))), max(0, min(59, int(m.group(2)))))) if m else ""
    _sc = str(c.get("aggAutoScope") or "hot").strip().lower()
    _f["agg_auto_scope"] = _sc if _sc in ("top", "hot", "all") else "hot"
    _f["agg_auto_n"] = max(1, min(80, int(c.get("aggAutoHotCount") or 12)))
    _f["agg_auto_max"] = max(1, min(400, int(c.get("aggAutoMaxCats") or 40)))
    _f["agg_auto_budget"] = max(60, min(3600, int(c.get("aggAutoBudget") or 300)))
    # 客户端触发采集：关掉后分类页只用已有缓存（过期也不回源），完全没人访问就不产生流量
    _f["agg_lazy"] = bool(c.get("aggLazyCollectEnabled", True))
    _f["sync_on"] = bool(c.get("sourceSyncEnabled", True))
    _f["img_on"] = bool(c.get("imageCacheEnabled", True))
    # 缓存容量与保留期（防止封面/TMDB 越攒越大、老文件长期占盘）
    _f["img_max_mb"] = max(32, min(4096, int(c.get("imageCacheMaxMB") or 256)))
    _f["img_keep_days"] = max(1, min(365, int(c.get("imageCacheKeepDays") or 30)))
    # 连载剧封面刷新间隔（小时）：源地址不变但海报上的「更新至N集」会变，单独用短周期重抓
    _f["img_live_hours"] = max(1, min(72, int(c.get("imageCacheLiveHours") or 6)))
    _f["tmdb_keep_days"] = max(1, min(365, int(c.get("tmdbCacheKeepDays") or 60)))
    _f["cache_max_mb"] = max(64, min(8192, int(c.get("cacheMaxMB") or 512)))
    _f["cache_auto_clean"] = bool(c.get("cacheAutoCleanEnabled", True))
    try:
        _iv = int(c["onlineIdleMinutes"])
    except Exception:
        _iv = 5
    _f["idle_min"] = max(1, min(1440, _iv))
    ig = c.get("ignoreDevices")
    if ig is None:
        ig = DEFAULT_IGNORE_DEVS
    _f["ignore_dev"] = {str(x).strip() for x in ig if str(x).strip()}
    # 源健康检测：失败到阈值自动停用，恢复后按间隔自动启用
    _f["sh_on"] = bool(c.get("sourceHealthEnabled", True))
    _f["sh_sec"] = max(60, min(86400, int(c.get("sourceHealthInterval") or 600)))
    _f["sh_fail"] = max(1, min(20, int(c.get("sourceHealthFail") or 3)))
    _f["sh_ok"] = max(1, min(10, int(c.get("sourceHealthRecover") or 2)))
    _f["sh_to"] = max(3, min(60, int(c.get("sourceHealthTimeout") or 10)))
    # 按响应时间自动排序：延时小的源排最前（影响下发顺序 + 聚合采集顺序）
    _f["asort_on"] = bool(c.get("sourceAutoSortEnabled", True))
    _f["asort_mode"] = "recent" if str(c.get("sourceAutoSortMode") or "avg") == "recent" else "avg"
    _f["asort_min"] = max(1, min(20, int(c.get("sourceAutoSortMinProbes") or 2)))
    _f["asort_scope"] = str(c.get("sourceAutoSortScope") or "all")
    if _f["asort_scope"] not in ("all", "deliver", "agg"):
        _f["asort_scope"] = "all"
    _f["asort_fail_last"] = bool(c.get("sourceAutoSortFailLast", True))


def reload_config(force=False):
    try:
        mt = os.path.getmtime(CONFIG_PATH)
    except OSError:
        return
    if not force and mt == _f["mtime"]:
        return
    try:
        apply_config(read_config_file())
        _f["mtime"] = mt
        print("[config] loaded cats=%d titles=%d" % (len(_f["cats"]), len(_f["titles"])), flush=True)
        # 词库/源开关变更后，旧缓存可能含未过滤内容，直接清空
        try:
            with _cms_lock:
                _cms_cache.clear()
        except Exception:
            pass
    except Exception as e:
        print("[config] load failed:", e, flush=True)


def save_config(c):
    old = read_config_file()
    if _f["backup"]:
        make_backup()

    def pick(key, default):
        return c[key] if key in c else old.get(key, default)

    data = {
        "_说明": "分类黑名单匹配分类名；标题黑名单额外过滤视频标题；修改保存后自动生效，无需重启容器",
        "categories": _dedup_words(pick("categories", list(DEFAULT_CATS)) or []),
        "titles": _dedup_words(pick("titles", list(DEFAULT_TITLES)) or []),
        "placeholderPattern": c.get("placeholderPattern") or DEFAULT_PLACEHOLDER,
        "customSources": [x for x in (pick("customSources", []) or []) if isinstance(x, dict)],
        "disabledSources": [str(k).strip() for k in pick("disabledSources", []) or [] if str(k).strip()],
        "sourceOrder": [str(k).strip() for k in pick("sourceOrder", []) or [] if str(k).strip()],
        "sourceSyncMinutes": max(1, min(60, int(pick("sourceSyncMinutes", 5) or 5))),
        "backupOnSave": bool(pick("backupOnSave", True)),
        "backupKeep": max(1, min(50, int(pick("backupKeep", 5) or 5))),
        "tvboxRefreshMinutes": max(1, min(120, int(pick("tvboxRefreshMinutes", 5) or 5))),
        "sourceLimit": max(0, min(50, int(pick("sourceLimit", 0) or 0))),
        "activeSource": str(pick("activeSource", "") or "").strip(),
        "autoFailover": bool(pick("autoFailover", True)),
        "failoverThreshold": max(1, min(10, int(pick("failoverThreshold", 3) or 3))),
        "backupSources": [str(k).strip() for k in pick("backupSources", []) or [] if str(k).strip()],
        "tmdbEnabled": bool(pick("tmdbEnabled", True)),
        # 3035 全分类实例：过滤开关改为可手动保存（默认仍按 config-open.json，通常全关）
        "categoryFilterEnabled": bool(pick("categoryFilterEnabled", True)),
        "titleFilterEnabled": bool(pick("titleFilterEnabled", True)),
        "filterEnabled": bool(pick("filterEnabled", True)),
        "strictEnabled": bool(pick("strictEnabled", True)),
        "wordSyncEnabled": bool(pick("wordSyncEnabled", True)),
        "wordSyncLast": float(pick("wordSyncLast", 0) or 0),
        # 未成年保护词库：开关 / 自动更新 / 检查间隔 / 易误伤词跳过 / 自定义排除
        "lexiconEnabled": bool(pick("lexiconEnabled", True)),
        "lexiconAutoUpdate": bool(pick("lexiconAutoUpdate", True)),
        "lexiconIntervalHours": max(1, min(168, int(pick("lexiconIntervalHours", 24) or 24))),
        "lexiconSkipRisky": bool(pick("lexiconSkipRisky", True)),
        "lexiconExclude": [str(x).strip() for x in (pick("lexiconExclude", []) or []) if str(x).strip()],
        "lexSources": [str(x).strip() for x in (pick("lexSources", []) or []) if str(x).strip()],
        "allowWords": [str(x).strip() for x in (pick("allowWords", []) or []) if str(x).strip()],
        "searchAllSources": bool(pick("searchAllSources", True)),
        "searchMerge": bool(pick("searchMerge", False)),
        "searchLimit": max(0, min(50, int(pick("searchLimit", 0) or 0))),
        "pinyinSearchOn": bool(pick("pinyinSearchOn", True)),
        "pinyinAliases": [x for x in (pick("pinyinAliases", []) or []) if isinstance(x, dict)],
        "aggEnabled": bool(pick("aggEnabled", True)),
        "aggBrowseSources": max(1, min(20, int(pick("aggBrowseSources", 8) or 8))),
        "aggSearchSources": max(0, min(50, int(pick("aggSearchSources", 0) or 0))),
        "aggInTvbox": bool(pick("aggInTvbox", False)),
        "tvboxMode": (str(pick("tvboxMode", "all") or "all").strip().lower()
                      if str(pick("tvboxMode", "all") or "all").strip().lower() in ("all", "agg", "agg_n")
                      else "all"),
        "tvboxExtraSources": max(1, min(50, int(pick("tvboxExtraSources", 5) or 5))),
        "aggTvSubs": bool(pick("aggTvSubs", False)),
        "aggCatOff": [str(x).strip() for x in pick("aggCatOff", []) or [] if str(x).strip()],
        "aggCatOrder": [str(x).strip() for x in pick("aggCatOrder", []) or [] if str(x).strip()],
        "aggCatKnown": [str(x).strip() for x in pick("aggCatKnown", []) or [] if str(x).strip()],
        "aggHomeCat": str(pick("aggHomeCat", "") or "").strip(),
        "aggPageSize": max(10, min(60, int(pick("aggPageSize", 20) or 20))),
        "aggTopPages": max(1, min(5, int(pick("aggTopPages", 1) or 1))),
        "aggSubPages": max(1, min(5, int(pick("aggSubPages", 1) or 1))),
        "aggSubSources": max(1, min(20, int(pick("aggSubSources", 12) or 12))),
        "aggFillEnabled": bool(pick("aggFillEnabled", True)),
        "aggFillMax": max(1, min(40, int(pick("aggFillMax", 20) or 20))),
        "lineMergeEnabled": bool(pick("lineMergeEnabled", True)),
        "lineMax": max(2, min(40, int(pick("lineMax", 20) or 20))),
        "lineRankMode": str(pick("lineRankMode", "direct") or "direct"),
        "lineProbeEnabled": bool(pick("lineProbeEnabled", True)),
        "lineDedupeEnabled": bool(pick("lineDedupeEnabled", True)),
        "aggAutoCollectEnabled": bool(pick("aggAutoCollectEnabled", True)),
        "aggAutoInterval": max(300, min(86400, int(pick("aggAutoInterval", 3600) or 3600))),
        "aggAutoAt": str(pick("aggAutoAt", "") or "").strip()[:5],
        "aggAutoScope": str(pick("aggAutoScope", "hot") or "hot"),
        "aggAutoHotCount": max(1, min(80, int(pick("aggAutoHotCount", 12) or 12))),
        "aggAutoMaxCats": max(1, min(400, int(pick("aggAutoMaxCats", 40) or 40))),
        "aggAutoBudget": max(60, min(3600, int(pick("aggAutoBudget", 300) or 300))),
        "aggLazyCollectEnabled": bool(pick("aggLazyCollectEnabled", True)),
        "sourceSyncEnabled": bool(pick("sourceSyncEnabled", True)),
        "imageCacheEnabled": bool(pick("imageCacheEnabled", True)),
        "imageCacheMaxMB": max(32, min(4096, int(pick("imageCacheMaxMB", 256) or 256))),
        "imageCacheKeepDays": max(1, min(365, int(pick("imageCacheKeepDays", 30) or 30))),
        "imageCacheLiveHours": max(1, min(72, int(pick("imageCacheLiveHours", 6) or 6))),
        "tmdbCacheKeepDays": max(1, min(365, int(pick("tmdbCacheKeepDays", 60) or 60))),
        "cacheMaxMB": max(64, min(8192, int(pick("cacheMaxMB", 512) or 512))),
        "cacheAutoCleanEnabled": bool(pick("cacheAutoCleanEnabled", True)),
        "onlineIdleMinutes": max(1, min(1440, int(pick("onlineIdleMinutes", 5)))),
        "ignoreDevices": list(dict.fromkeys([str(x).strip() for x in pick("ignoreDevices", DEFAULT_IGNORE_DEVS) or [] if str(x).strip()])),
        "sourceHealthEnabled": bool(pick("sourceHealthEnabled", True)),
        "sourceHealthInterval": max(60, min(86400, int(pick("sourceHealthInterval", 600) or 600))),
        "sourceHealthFail": max(1, min(20, int(pick("sourceHealthFail", 3) or 3))),
        "sourceHealthRecover": max(1, min(10, int(pick("sourceHealthRecover", 2) or 2))),
        "sourceHealthTimeout": max(3, min(60, int(pick("sourceHealthTimeout", 10) or 10))),
        "sourceAutoSortEnabled": bool(pick("sourceAutoSortEnabled", True)),
        "sourceAutoSortMode": "recent" if str(pick("sourceAutoSortMode", "avg")) == "recent" else "avg",
        "sourceAutoSortMinProbes": max(1, min(20, int(pick("sourceAutoSortMinProbes", 2) or 2))),
        "sourceAutoSortScope": str(pick("sourceAutoSortScope", "all") or "all"),
        "sourceAutoSortFailLast": bool(pick("sourceAutoSortFailLast", True)),
    }
    # 记录改动前的屏蔽状态：分类树需要按新规则重建（见下方）
    _prev_flt = (bool(_f.get("filter_on", True)), bool(_f.get("cats_on", True)),
                 list(_f.get("cats_all") or _f.get("cats") or []))
    # 单文件 bind mount 不支持 rename，直接截断写入
    with open(CONFIG_PATH, "w", encoding="utf-8") as fp:
        json.dump(data, fp, ensure_ascii=False, indent=2)
        fp.flush()
    apply_config(data)
    _f["mtime"] = os.path.getmtime(CONFIG_PATH)
    # 用户手动改了主源/下发数量/启停/顺序 → 放弃自动切换状态，回到配置主源
    if any(k in c for k in ("activeSource", "sourceLimit", "disabledSources", "sourceOrder")):
        fo_reset(silent=True)
    # 开关变化会影响封面改写与屏蔽结果，旧缓存一并丢弃（含聚合源分类页合并缓存）
    try:
        with _cms_lock:
            _cms_cache.clear()
        with _search_lock:
            _search_cache.clear()
        with _agg["lock"]:
            _agg["pool"].clear()
    except Exception:
        pass
    # 屏蔽开关 / 分类词库变了：分类树还是按旧规则建的（3035 打开屏蔽后仍保留全量细分类），
    # 必须后台重建一次才真正生效，否则用户会以为「开了也没过滤」。
    _now_flt = (bool(_f.get("filter_on", True)), bool(_f.get("cats_on", True)),
                list(_f.get("cats_all") or _f.get("cats") or []))
    if _prev_flt != _now_flt:
        try:
            threading.Thread(target=agg_build, kwargs={"force": True}, daemon=True).start()
            print("[agg] 屏蔽规则变化，后台重建分类树", flush=True)
        except Exception as e:
            print("[agg] 重建分类树失败: %s" % str(e)[:60], flush=True)
    # 停用名单变了：立刻把停用源从聚合采集源（分类映射 + 分类树）里摘掉
    if "disabledSources" in c:
        try:
            agg_src_prune()
        except Exception as e:
            print("[agg] 停用源刷新失败: %s" % str(e)[:60], flush=True)
    # 词库变了：自动同步给同容器的另一个实例（_wsync=1 是对方推过来的，收到后不再回推）
    if not c.get("_wsync") and _f.get("word_sync_on", True):
        try:
            _oc = [str(x).strip().lower() for x in (old.get("categories") or [])]
            _ot = [str(x).strip().lower() for x in (old.get("titles") or [])]
            _nc = [str(x).strip().lower() for x in (data.get("categories") or [])]
            _nt = [str(x).strip().lower() for x in (data.get("titles") or [])]
            if (_oc != _nc or _ot != _nt) and ("categories" in c or "titles" in c):
                threading.Thread(target=ws_push, kwargs={"force": True}, daemon=True).start()
        except Exception as e:
            print("[wordsync] 自动同步失败: %s" % str(e)[:60], flush=True)


def bad_cat(s):
    if not _f.get("filter_on", True):    # 屏蔽总开关关闭：全部放行
        return False
    if not s:
        return True
    s = str(s).strip()
    if not s or _f["placeholder"].match(s):
        return True
    if not _f.get("cats_on", True):      # 开关关闭：分类原样放行
        return False
    low = s.lower()
    return any(w in low for w in _cat_words())


def _cat_words():
    """生效分类词库：用户词库 + 自动补词（cats_all 由 apply_config 合成）。
    配置还没加载时退回用户词库，避免判定函数拿不到词。"""
    w = _f.get("cats_all")
    if w is None:
        w = _f.get("cats") or []
    return w


def _word_in(low, wl):
    """单个词是否命中文本（low 已小写）。
    纯 ASCII 短词（av / r18）按词边界匹配，避免 av 命中 have、brave 这类英文单词。"""
    if not wl:
        return False
    if all(ord(ch) < 128 for ch in wl) and len(wl) <= 3:
        return bool(re.search(r"(?<![a-z0-9])" + re.escape(wl) + r"(?![a-z0-9])", low))
    return wl in low


def _words_hit(text, words):
    """文本是否命中给定词表（短英文按词边界，中文按子串）"""
    low = str(text or "").lower()
    if not low:
        return False
    for w in words or ():
        wl = str(w or "").strip().lower()
        if wl and _word_in(low, wl):
            return True
    return False


def bad_cat_item(s):
    """列表/搜索里的条目：type_name 缺失或占位符时不判命中（只有明确命中词库才过滤）"""
    if not _f.get("filter_on", True) or not _f.get("cats_on", True):
        return False
    s = str(s or "").strip()
    if not s or _f["placeholder"].match(s):
        return False
    if not allowed(s) and suspect_hit(s):     # 内置擦边词：拿不准就拦，人工放行白名单例外
        return True
    if _words_hit(s, _cat_words()):
        return True
    return _lex_on("cat") and lex_hit(s)


def _lex_on(kind=None):
    """未成年保护词库是否参与该类过滤：跟随屏蔽总开关 + 对应层开关（分类 / 标题详情）"""
    if not _f.get("lex_on", True) or not _f.get("filter_on", True):
        return False
    if kind == "cat":
        return bool(_f.get("cats_on", True))
    if kind in ("title", "detail"):
        return bool(_f.get("titles_on", True))
    return True


def bad_title(s):
    if not _f.get("filter_on", True):    # 屏蔽总开关关闭：全部放行
        return False
    if not s:
        return False
    if not _f.get("titles_on", True):    # 开关关闭：标题不做二次过滤
        return False
    low = str(s).lower()
    if not allowed(s) and suspect_hit(s):     # 内置擦边词：拿不准就拦，人工放行白名单例外
        return True
    if _words_hit(low, _f["titles"]):         # 标题词库独立（分类词库另属一层）
        return True
    return _lex_on("title") and lex_hit(s)


# 详情页参与屏蔽的字段：简介、一句话简介、演员、导演、编剧、地区、语言、备注、标签、分类
BAD_DETAIL_FIELDS = ("vod_content", "vod_blurb", "vod_actor", "vod_director",
                     "vod_writer", "vod_area", "vod_lang", "vod_remarks",
                     "vod_tag", "vod_class")


_dw_cache = {"key": None, "words": []}


def _detail_words():
    """详情长文本用的词：标题词库 + 分类词库里的中文词。
    纯 ASCII 短词（av / r18）在英文长句里会误伤（have、brave），详情不参与。"""
    key = (tuple(_f.get("titles") or []), tuple(_cat_words()))
    if _dw_cache["key"] == key:
        return _dw_cache["words"]
    out, seen = [], set()
    for w in list(key[0]) + list(key[1]):
        w = str(w or "").strip()
        lw = w.lower()
        if not lw or lw in seen:
            continue
        if all(ord(ch) < 128 for ch in w) and len(w) <= 3:
            continue
        seen.add(lw)
        out.append(lw)
    _dw_cache["key"] = key
    _dw_cache["words"] = out
    return out


def _word_hit(text, words=None):
    """文本是否命中屏蔽词库。
    纯 ASCII 短词（av / r18）按词边界匹配，避免 av 命中 have、brave 这类英文单词。
    words=None 表示按「本端词库」判定，此时未成年保护词库也一起参与（搜索词 / 自检同规则）。"""
    low = str(text or "").lower()
    if not low:
        return False
    if words is None and _lex_on() and lex_hit(text):
        return True
    return _words_hit(low, words if words is not None else (list(_cat_words()) + list(_f["titles"])))


# 预处理擦边词表（词边界/子串规则同 _words_hit）
_SUSPECT_LOW = [w.lower() for w in SUSPECT_WORDS]

def suspect_hit(text):
    """内置擦边词表命中：词库可能没收录、但明显成人向的词。"""
    return _words_hit(text, _SUSPECT_LOW)


def blocked_word_hit(text):
    """搜索历史里曾被拦截过的词（blocked>0）：拿不准的，默认不再放行。"""
    low = str(text or "").strip().lower()
    if not low:
        return False
    try:
        with _ss_lock:
            r = _search_stats.get(low)
        return bool(r and int(r.get("blocked") or 0) > 0)
    except Exception:
        return False


def allowed(text):
    """人工放行白名单：命中即放行（用户确认无害的词）。支持整词与子串包含。"""
    low = str(text or "").strip().lower()
    if not low:
        return False
    for w in _f.get("allow") or ():
        wl = str(w).strip().lower()
        if wl and (wl == low or wl in low):
            return True
    return False


def strict_hit(text):
    """严格判定（用户定规则）：词库命中 OR 擦边词命中 OR 被拦历史词 → 拦截并记录；
    唯一例外是人工放行白名单。用于联想等需要「拿不准就拦」的场景。"""
    if not str(text or "").strip():
        return False
    if allowed(text):
        return False
    return _word_hit(text) or suspect_hit(text) or blocked_word_hit(text)


def bad_video(v, deep=False):
    """分类 / 标题 / 详情，只要有一项命中就屏蔽。
    deep=True 用于详情接口与详情兜底：简介、演员、导演、地区、备注等长文本一起查。"""
    if not isinstance(v, dict):
        return False
    if bad_cat_item(v.get("type_name") or ""):
        return True
    if bad_title(v.get("vod_name") or ""):
        return True
    if bad_cat_item(v.get("vod_class") or ""):     # 有的源把分类塞在 vod_class
        return True
    if not deep:
        return False
    if not (_f.get("filter_on", True) and _f.get("titles_on", True)):
        return False
    blob = " ".join(str(v.get(k) or "") for k in BAD_DETAIL_FIELDS)
    if not blob.strip():
        return False
    if _lex_on("detail") and lex_hit(blob):
        return True
    low = blob.lower()
    return any(w in low for w in _detail_words())


_cookie = {"v": None}


def get_cookie():
    if _cookie["v"]:
        return _cookie["v"]
    req = urllib.request.Request(
        LUNA + "/api/login",
        data=json.dumps({"username": os.environ.get("LUNA_USER", ""),
                         "password": os.environ.get("LUNA_PASS", "")}).encode(),
        headers={"Content-Type": "application/json"})
    resp = urllib.request.urlopen(req, timeout=15)
    _cookie["v"] = resp.headers.get("Set-Cookie", "").split(";")[0].strip()
    return _cookie["v"]


_sources = {"data": None, "ts": 0.0}


def self_api(u):
    """该 api 是不是网关自己的聚合采集源（LunaTV 里加了聚合源时，不能再去聚合它自己）"""
    u = str(u or "")
    if not u:
        return False
    if "/agg" in u or "provide/vod" in u:
        try:
            host = (urllib.parse.urlsplit(u).hostname or "").strip()
        except Exception:
            host = ""
        if host in LOCAL_HOSTS or host == SELF_HOST:
            return True
    return False


def sources_cached(force=False):
    ttl = max(1, int(_f.get("sync_min") or 5)) * 60
    # 源同步开关关闭：只用手上的列表，不再去 LunaTV 读源（手动「立即同步」仍然可用）
    if not force and _sources["data"] is not None and not _f.get("sync_on", True):
        base = _sources["data"]
    else:
        if force or _sources["data"] is None or time.time() - _sources["ts"] > ttl:
            try:
                req = urllib.request.Request(LUNA + "/api/admin/config", headers={"Cookie": get_cookie()})
                cfg = json.loads(urllib.request.urlopen(req, timeout=20).read().decode())
                m = {s["key"]: {"api": s["api"], "name": s.get("name") or s["key"],
                                "disabled": bool(s.get("disabled"))}
                     for s in (cfg["Config"].get("SourceConfig") or [])
                     if s.get("api") and not self_api(s.get("api"))}
                if m:
                    _sources["data"], _sources["ts"] = m, time.time()
            except Exception as e:
                print("[warn] fetch sources failed:", e, flush=True)
        base = _sources["data"]
    m = dict(base or {})
    # 逐源方案：viaCollect=true 并入采集源表（进聚合 / 受屏蔽 / 参与合并测速 / 自动采集）；
    # 其余不并入，由 TVBOX 单独下发独立站点，走 /custom/<id>? 端点。
    for x in _f.get("custom") or []:
        if not x.get("viaCollect", False):
            continue
        k = x["id"]
        m[k] = {"api": SELF + "/custom/" + urllib.parse.quote(k, safe="") + "?",
                "name": x["name"], "disabled": not x.get("enabled", True),
                "custom": x.get("type") or "cms"}
    return m


# ---------------- 自定义源（标准 CMS / 红果短剧）适配 ----------------
# 自定义源的 api 指向网关自己的 /custom/<id>? 端点；这里把 query(ac=...) 转成上游数据，
# 统一输出苹果CMS 格式，供搜索/分类/详情/TVBOX 下发全部复用现有链路。
_CUSTOM_PLAY_CACHE = {}       # (seriesId, number) -> (ts, m3u8绝对地址) 红果播放地址缓存(15分钟)
_CUSTOM_PLAY_TTL = 300   # 红果 HLS session 会过期，别缓存太久；过期时 /hgplay 会自动换新
_CUSTOM_ID_PREFIX = "cus_"


def _custom_id(api):
    """按 api 生成稳定短 id（自定义源未指定 id 时用）"""
    import hashlib as _hl
    return _CUSTOM_ID_PREFIX + _hl.md5(str(api).encode()).hexdigest()[:10]


def _custom_find(cid):
    for x in (_f.get("custom") or []):
        if x["id"] == cid:
            return x
    return None


# ---------- Emby（1906 红果点播目录）适配 ----------
# 1906 是标准 Emby，播放走 stream.mp4，首字节 <1s（无 1905 自有接口的 30 秒转码）。
# 但只有「已加入点播目录」的剧可见（1905 页选剧加入，上限 200 部）。
# 网关做一层苹果CMS转换：TVBOX 用普通 type=1 站点即可，账号密码在自定义源里可改。
_EMBY_TOKEN = {}          # source id -> (ts, access_token)
_EMBY_TOKEN_TTL = 1800


def _emby_base(x):
    return str(x.get("api") or "").rstrip("/")


def _emby_login(x, timeout=15, force=False):
    """用配置的账号密码登录 Emby 拿 token；密码变更后可强制刷新"""
    sid = x["id"]
    hit = _EMBY_TOKEN.get(sid)
    if hit and not force and time.time() - hit[0] < _EMBY_TOKEN_TTL:
        return hit[1]
    user = str(x.get("username") or "hongguo").strip() or "hongguo"
    pw = str(x.get("password") or "").strip()
    # DeviceId 必须带端口：3032/3035 是同账号登录，相同 DeviceId 会互踢 session 导致 401
    device_id = "guard-%s-%s" % (LISTEN_PORT, sid)
    auth = ('MediaBrowser Client="TVBox", Device="Guard", DeviceId="%s", Version="1.0"'
            % device_id)
    data = json.dumps({"Username": user, "Pw": pw}).encode()
    req = urllib.request.Request(_emby_base(x) + "/emby/Users/AuthenticateByName", data=data,
                                 headers={"Content-Type": "application/json",
                                          "X-Emby-Authorization": auth}, method="POST")
    for attempt in range(2):
        try:
            d = json.load(urllib.request.urlopen(req, timeout=timeout))
            tok = str(d.get("AccessToken") or "")
            if tok:
                _EMBY_TOKEN[sid] = (time.time(), tok)
                return tok
        except Exception as e:
            if attempt == 0:
                # 密码可能刚改过：清缓存重试一次
                _EMBY_TOKEN.pop(sid, None)
            else:
                print("[emby] login fail: %s" % str(e)[:80], flush=True)
    return ""


def _emby_api(x, path, timeout=20):
    base = _emby_base(x)
    tok = _emby_login(x, timeout=timeout)
    if not tok:
        return {}
    url = base + path + ("&" if "?" in path else "?") + "api_key=" + urllib.parse.quote(tok, safe="")
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "TVBox/1.0"})
        return json.load(urllib.request.urlopen(req, timeout=timeout))
    except Exception as e:
        print("[emby] api %s fail: %s" % (path[:50], str(e)[:70]), flush=True)
        return {}


def _emby_stream(x, episode_id):
    """分集播放地址：带 api_key 的 1906 stream.mp4，TVBOX 直接点播不占网关带宽"""
    tok = _emby_login(x)
    if not tok or not episode_id:
        return ""
    return (_emby_base(x) + "/emby/Videos/" + urllib.parse.quote(str(episode_id), safe="")
            + "/stream.mp4?Static=true&MediaSourceId=" + urllib.parse.quote(str(episode_id), safe="")
            + "&api_key=" + urllib.parse.quote(tok, safe=""))


def _emby_to_cms_show(x, it, cid=""):
    """Emby Series -> 苹果CMS 条目（vod_id 用 Emby 的 media id）"""
    eid = str(it.get("Id") or "")
    pics = (it.get("ImageTags") or {})
    pic = (_emby_base(x) + "/emby/Items/" + urllib.parse.quote(eid, safe="")
           + "/Images/Primary") if pics.get("Primary") else ""
    return {"vod_id": eid, "vod_name": str(it.get("Name") or ""),
            "vod_pic": pic, "vod_remarks": str(it.get("ProductionYear") or "") or "红果点播",
            "vod_year": str(it.get("ProductionYear") or ""),
            "vod_content": str(it.get("Overview") or ""),
            "vod_play_from": "红果Emby",
            "vod_play_url": "点播$" + _emby_stream(x, eid)}


def _emby_handle(x, qs, timeout=30):
    """把 query 转成苹果CMS dict：class / videolist(t&pg / ids / wd)"""
    ac = (qs.get("ac") or ["videolist"])[0]
    pg = max(1, int((qs.get("pg") or ["1"])[0] or 1))
    if ac in ("class", "list"):
        # Emby 点播目录当作一个大分类；细分类用已加入的剧本身（TVBOX 点进去就是列表）
        return {"code": 1, "msg": "ok",
                "class": [{"type_id": "hongguo", "type_pid": 0,
                           "type_name": "红果点播目录", "type_en": "hongguo"}],
                "list": [], "total": 0}

    wd = (qs.get("wd") or [""])[0].strip()
    ids = (qs.get("ids") or qs.get("id") or [""])[0].strip()
    items = []
    if ids:
        # 详情：展开剧集。ids 可能是剧 Series id，也可能是分集 Episode id
        series_id = ids.split(",")[0].strip()
        eps = _emby_api(x, "/emby/Shows/" + urllib.parse.quote(series_id, safe="")
                        + "/Episodes?Fields=Name&Limit=500", timeout=timeout)
        elist = eps.get("Items") or []
        if not elist:
            # 已经是分集 id：直接查它自己
            one = _emby_api(x, "/emby/Items/" + urllib.parse.quote(series_id, safe=""), timeout=timeout)
            elist = [one] if one.get("Id") else []
        out = []
        for e in elist:
            nm = str(e.get("Name") or "第1集")
            out.append({"vod_id": series_id, "vod_name": nm,
                        "vod_play_from": "红果Emby",
                        "vod_play_url": nm + "$" + _emby_stream(x, e.get("Id"))})
        lst = out
        return {"code": 1, "msg": "ok", "class": [], "list": lst, "total": len(lst),
                "page": 1, "pagecount": 1, "limit": len(lst)}
    if wd:
        d = _emby_api(x, "/emby/Items?Recursive=true&SearchTerm="
                      + urllib.parse.quote(wd) + "&Limit=60&Fields=Name,Overview,ImageTags,ProductionYear",
                      timeout=timeout)
        items = d.get("Items") or []
    else:
        # 列出点播目录里的剧
        d = _emby_api(x, "/emby/Items?Recursive=true&IncludeItemTypes=Series&StartIndex="
                      + str((pg - 1) * 20) + "&Limit=20&Fields=Name,Overview,ImageTags,ProductionYear",
                      timeout=timeout)
        items = d.get("Items") or []
    lst = [_emby_to_cms_show(x, v, x["id"]) for v in items if isinstance(v, dict)]
    return {"code": 1, "msg": "ok", "class": [], "list": lst, "total": len(lst),
            "page": pg, "pagecount": 1, "limit": len(lst)}


def _hg_api(base, path, data=None, timeout=30):
    """调红果自有 API。base 形如 http://192.168.3.100:1905/hongguo/"""
    url = base.rstrip("/") + path
    for attempt in range(3):
        try:
            if data is None:
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            else:
                req = urllib.request.Request(url, data=json.dumps(data).encode(),
                                             headers={"User-Agent": "Mozilla/5.0",
                                                      "Content-Type": "application/json"})
            return json.loads(urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", "ignore"))
        except Exception as e:
            code = int(getattr(e, "code", 0) or 0)
            if code == 429 and attempt < 2:      # 红果限流：退避再试，别直接把解析失败甩给 TVBOX
                time.sleep(2 + attempt * 3)
                continue
            print("[custom] hg api %s fail: %s" % (path, str(e)[:80]), flush=True)
            return {}
    return {}


def _hg_cover(base, url):
    """红果封面改成走网关 /img 缓存（带签名参数，保留原样也可播，这里只做绝对化兜底）"""
    s = str(url or "")
    if s.startswith("//"):
        return "https:" + s
    return s


def _hg_play_url(x, series_id, number, force=False):
    """红果某集 m3u8 绝对地址，带缓存（冷启动 20 秒，必须缓存复用）"""
    base = x["api"]
    ck = (x["id"], str(series_id), int(number))
    now = time.time()
    hit = _CUSTOM_PLAY_CACHE.get(ck)
    if hit and not force and now - hit[0] < _CUSTOM_PLAY_TTL:
        return hit[1]
    _t0 = time.time()
    d = _hg_api(base, "/api/play", {"seriesId": str(series_id), "number": int(number),
                                    "clientId": "gw-" + hashlib.md5((str(series_id) + str(number)).encode()).hexdigest()[:12]},
                timeout=90)
    print("[hgplay] fetch %s n=%s cost %.1fs media=%s" %
          (str(series_id)[:12], number, time.time() - _t0, str(d.get("media") or "")[:40]), flush=True)
    media = str(d.get("media") or "")
    if not media:
        # 上游限流/忙时先拿上次地址兜底（/hgplay 会检测 404/410 再换新 session）
        return (hit[1] if hit else "")
    url = media if media.startswith("http") else (base.rstrip("/") + "/" + media.lstrip("/"))
    if len(_CUSTOM_PLAY_CACHE) > 500:
        _CUSTOM_PLAY_CACHE.clear()
    _CUSTOM_PLAY_CACHE[ck] = (now, url)
    return url


def _hg_m3u8_abs(url, text):
    """把 m3u8 里的相对 URI 改成绝对地址。

    红果返回的 playlist 里是 init.mp4 / part-00000.m4s 这种相对路径。
    TVBOX 老播放器跟随 302 后常沿用原始 /hgplay 地址作 base 去拼分片，
    结果请求到网关 404 → 表现为「解析失败」。网关直接代理 playlist 并
    绝对化分片，分片本身仍由盒子直连红果 CDN，不占网关带宽。
    """
    out = []
    for line in str(text or "").splitlines():
        s = line.strip()
        if not s:
            out.append(line)
            continue
        if s.startswith("#"):
            # #EXT-X-MAP:URI="init.mp4" / #EXT-X-KEY:URI="..." / stream inf
            s = re.sub(r'(URI=")([^"]+)(")',
                       lambda m: m.group(1) + urllib.parse.urljoin(url, m.group(2)) + m.group(3), s)
            out.append(s)
        else:
            out.append(urllib.parse.urljoin(url, s))
    return "\n".join(out) + "\n"


def _hg_to_cms(x, base, cid=""):
    """红果单部剧 → 苹果CMS 条目。播放地址走网关 /hgplay 按需代理(302)，避免详情时逐集冷启动"""
    sid = str(x.get("id") or "")
    tags = x.get("tags") or []
    # 带 .m3u8 后缀：部分老 TVBOX 按扩展名判断播放类型，且线路排序会识别为直链
    proxy = "%s/hgplay.m3u8?cid=%s&sid=%s&n=" % (SELF, urllib.parse.quote(cid, safe=""),
                                                 urllib.parse.quote(sid, safe=""))
    segs = []
    if isinstance(x.get("episodes"), list):
        for ep in x["episodes"][:500]:
            n = int(ep.get("number") or 0)
            if n >= 1:
                segs.append("第%d集$%s%d" % (n, proxy, n))
    total = int(x.get("total") or len(segs) or 1)
    if not segs:
        segs = ["第1集$%s1" % proxy]
    return {
        "vod_id": sid,
        "vod_name": str(x.get("title") or "未命名"),
        "vod_pic": _hg_cover(base, x.get("cover")),
        "vod_content": str(x.get("intro") or ""),
        "type_name": "红果短剧",
        "vod_year": "2026",
        "vod_score": str(x.get("score") or ""),
        "vod_remarks": str(x.get("subtitle") or (("·".join(tags[:2])) if tags else "短剧")),
        "vod_play_from": "红果",
        "vod_play_url": "#".join(segs),
        "vod_total": total,
    }


def _hg_cat_id(title):
    """分类名 → 稳定数字 type_id（红果用字符串 id，CMS 要求数字，用 hash 映射）"""
    return str(int(hashlib.md5(("hg|" + str(title)).encode()).hexdigest()[:7], 16) % 900000 + 100000)


def _custom_handle(x, query, timeout=30):
    """把 query(ac=class / ac=videolist&t=&pg= / &ids= / &wd=) 转成苹果CMS dict"""
    typ = x.get("type") or "cms"
    qs = urllib.parse.parse_qs(query)
    if typ == "emby":
        return _emby_handle(x, qs, timeout)
    if typ != "hongguo":
        return None                      # 标准 CMS 源由 cms_build 直接请求，不在此处理
    base = x["api"]
    ac = (qs.get("ac") or ["videolist"])[0]
    if ac in ("class", "list"):
        groups = _hg_ensure_cats(base, timeout, force=True)
        cls = []
        for g in groups:
            for it in (g.get("items") or []):
                nm = str(it.get("title") or "")
                if not nm:
                    continue
                cls.append({"type_id": _hg_cat_id(str(it.get("id") or nm)),
                            "type_pid": 0, "type_name": nm,
                            "type_en": "hg%s" % str(it.get("id") or "")})
        return {"code": 1, "msg": "ok", "class": cls, "list": [], "total": 0}

    wd = (qs.get("wd") or [""])[0].strip()
    ids = (qs.get("ids") or qs.get("id") or [""])[0].strip()
    pg = max(1, int((qs.get("pg") or ["1"])[0] or 1))
    items = []
    if wd:
        d = _hg_api(base, "/api/search?q=" + urllib.parse.quote(wd), timeout=timeout)
        items = d.get("items") or []
    elif ids:
        sid = ids.split(",")[0].strip()
        d = _hg_api(base, "/api/series/" + urllib.parse.quote(sid, safe=""), timeout=timeout)
        items = [d] if d.get("id") else []
        # 打开详情就后台预热第1集：红果首次转码约 30 秒，TVBOX 播放器常 15 秒就超时。
        # 只热第1集，避免搜索/列表页批量请求把红果打到 429。
        if items:
            ck = (x["id"], sid, 1)
            hit = _CUSTOM_PLAY_CACHE.get(ck)
            if not hit or time.time() - hit[0] >= _CUSTOM_PLAY_TTL:
                threading.Thread(target=_hg_play_url, args=(x, sid, 1), daemon=True).start()
    else:
        t = (qs.get("t") or qs.get("class") or [""])[0].strip()
        if t:
            # TVBOX 常把下发的分类名直接当 t/class 回传，先确保名字映射已加载
            _hg_ensure_cats(base, timeout)
        cat = _HG_CAT_MAP.get(t) or _HG_NAME_CAT.get(t) or "0"
        d = _hg_api(base, "/api/catalog/page?category=%s&page=%d" % (urllib.parse.quote(cat, safe=""), pg),
                    timeout=timeout)
        items = d.get("items") or []
    lst = [_hg_to_cms(v, base, x["id"]) for v in items if isinstance(v, dict)]
    return {"code": 1, "msg": "ok", "class": [], "list": lst, "total": len(lst),
            "page": pg, "pagecount": 1, "limit": len(lst)}


_HG_CAT_MAP = {}      # 数字 type_id → 红果 category id
_HG_NAME_CAT = {}     # 分类名 / type_en → 红果 category id（TVBOX 回传分类名时用）
_HG_GROUPS = []
_HG_CAT_TS = 0


def _hg_ensure_cats(base, timeout=30, force=False):
    """加载红果分类映射。TVBOX 常把下发的「分类名」原样当 t/class 参数回传，
    只认哈希 tid 会查不到而落回 category=0（表现为只有推荐没有分类）。"""
    global _HG_CAT_TS, _HG_GROUPS
    now = time.time()
    if not force and _HG_CAT_MAP and now - _HG_CAT_TS < 300:
        return _HG_GROUPS
    d = _hg_api(base, "/api/catalog/categories", timeout=timeout)
    groups = d.get("groups") or []
    if groups:
        for g in groups:
            for it in (g.get("items") or []):
                iid = str(it.get("id") or "")
                nm = str(it.get("title") or "").strip()
                if not iid or not nm:
                    continue
                _HG_CAT_MAP[_hg_cat_id(iid)] = iid
                _HG_NAME_CAT[nm] = iid
                _HG_NAME_CAT["hg" + iid] = iid
        _HG_GROUPS = groups
        _HG_CAT_TS = now
    return _HG_GROUPS


def _custom_json(x, query, timeout=30):
    """标准 CMS 自定义源：直接请求它的 api?query；返回 dict"""
    url = x["api"] + ("?" + query if query else "")
    req = urllib.request.Request(url, headers={"User-Agent": "TVBox/1.0.0"})
    raw = urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", "ignore")
    return json.loads(raw)


def custom_fetch(cid, query, timeout=30):
    """自定义源统一取数入口：标准 CMS 走 _custom_json，红果走 _custom_handle"""
    x = _custom_find(cid)
    if not x:
        return {"code": 0, "msg": "source not found", "class": [], "list": [], "total": 0}
    r = _custom_handle(x, query, timeout)
    if r is not None:
        return r
    try:
        return _custom_json(x, query, timeout)
    except Exception as e:
        return {"code": 0, "msg": str(e)[:60], "class": [], "list": [], "total": 0}


def src_off(k):
    """源关闭 = 网关里手动停用 / 健康检测自动停用 / LunaTV 里已停用（任一即不下发、不参与聚合）"""
    return (k in _f["disabled"] or k in _sh["auto"]
            or bool((sources_cached().get(k) or {}).get("disabled")))


def src_on(k):
    """源可用：不在任何一份停用名单里（搜索源 / 聚合采集源统一用它过滤）"""
    return not src_off(k)


ADMIN_PATH = os.environ.get("GUARD_ADMIN", "/app/admin.html")
LOGO_PATH = os.environ.get("GUARD_LOGO", "/app/logo/logo.png")
BACKUP_DIR = os.environ.get("GUARD_BACKUP", "/app/backups")
CACHE_DIR = os.environ.get("GUARD_CACHE", "/app/cache")
CACHE_FILE = os.path.join(CACHE_DIR, "tvbox-config.json")

# ---------------- 源健康检测（自动停用 / 自动恢复） ----------------
# 每隔 sh_sec 秒并发探一次每个源的 ac=class：
#   连续失败达 sh_fail 次 → 自动停用（效果等同片源列表里关闭，不下发、不参与聚合搜索）
#   已停用的源仍继续被探测，连续成功 sh_ok 次 → 自动恢复启用
SH_FILE = os.path.join(CACHE_DIR, "srchealth.json")
SH_HIST = 20           # 每源保留最近 20 次探测结果，用于算成功率
SH_WORKERS = 4         # 并发探测数（别太高，源站会限流导致误判）
SH_REFIRE = 1.5        # 首次失败后隔多久再探一次，两次都失败才计数
SH_BOOT_DELAY = 40     # 启动后等聚合建树跑完再开始首轮探测
SH_QUICK_SEC = 300     # 探测失败的源：5 分钟后单独复检，别等下一轮（全量间隔可能是小时级）
SH_RECOVER_SEC = 1800  # 已自动停用的源：30 分钟复检一轮，尽快恢复，不用等全量
_sh = {"items": {}, "auto": set(), "log": [], "next": 0.0, "ts": 0.0,
       "quick": {}, "rec_ts": 0.0,
       "running": False, "dirty": False, "lock": threading.Lock()}


def sh_conf():
    return {"on": bool(_f.get("sh_on", True)),
            "sec": max(60, min(86400, int(_f.get("sh_sec") or 600))),
            "fail": max(1, min(20, int(_f.get("sh_fail") or 3))),
            "ok": max(1, min(10, int(_f.get("sh_ok") or 2))),
            "to": max(3, min(60, int(_f.get("sh_to") or 10)))}


def sh_load():
    """恢复自动停用状态与历史，重启容器后机顶盒不会突然多回一堆挂掉的源"""
    try:
        with open(SH_FILE, "r", encoding="utf-8") as fp:
            d = json.load(fp)
        items = d.get("items") or {}
        with _sh["lock"]:
            _sh["items"] = {str(k): v for k, v in items.items() if isinstance(v, dict)}
            _sh["auto"] = {str(k) for k in (d.get("auto") or [])}
            _sh["log"] = [x for x in (d.get("log") or []) if isinstance(x, dict)][-20:]
            _sh["ts"] = float(d.get("ts") or 0)
        if _sh["auto"]:
            print("[srchealth] 恢复自动停用 %d 个源: %s" % (len(_sh["auto"]), ",".join(sorted(_sh["auto"]))), flush=True)
    except Exception:
        pass


def sh_save(force=False):
    if not force and not _sh.get("dirty"):
        return
    with _sh["lock"]:
        data = {"ts": time.time(), "auto": sorted(_sh["auto"]),
                "items": {k: v for k, v in _sh["items"].items()}, "log": _sh["log"][-20:]}
        _sh["dirty"] = False
    tmp = SH_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as fp:
            json.dump(data, fp, ensure_ascii=False)
        os.replace(tmp, SH_FILE)
    except Exception as e:
        print("[srchealth] save fail:", e, flush=True)


def sh_item(key):
    it = _sh["items"].get(key)
    if not it:
        it = {"ok": None, "fail": 0, "pass": 0, "ms": 0, "msh": [], "ts": 0.0,
              "ok_ts": 0.0, "hist": [], "err": "", "auto": 0.0, "auto_ts": 0.0,
              "probe_ts": 0.0, "fails": 0, "total": 0}
        _sh["items"][key] = it
    return it


def sh_log(text, key="", kind=""):
    _sh["log"].append({"ts": time.time(), "key": key, "kind": kind, "text": text})
    _sh["log"] = _sh["log"][-20:]
    _sh["dirty"] = True


def sh_score(k):
    """源综合分：越小越靠前（延迟低、成功率高的排前面，打开快、少卡顿）。
    样本不足返回 None（先保持手动顺序）；失败源由 sh_sort_key 单独沉底。"""
    it = _sh["items"].get(k) or {}
    hist = [int(x) for x in (it.get("hist") or []) if x in (0, 1)]
    msh = [int(x) for x in (it.get("msh") or []) if x]
    last = int(it.get("ms") or 0)
    need = max(1, int(_f.get("asort_min") or 2))
    if len(msh) < need and len(hist) < need:
        return None
    avg = int(sum(msh) / len(msh)) if msh else last
    if str(_f.get("asort_mode") or "avg") == "recent":
        base = int(avg * 0.3 + (last or avg) * 0.7)    # 偏重最近一次，但不至于一次抖动就跳水
    else:
        base = int(avg * 0.7 + (last or avg) * 0.3)
    rate = (float(sum(hist)) / len(hist)) if hist else 1.0
    fail = int(it.get("fail") or 0)
    return base + int((1.0 - rate) * 3000) + fail * 1500


def sh_sort_key(k):
    """自动排序键：打开快、延迟低、成功率高的源排最前

    第 0 档：有探测数据 → 按综合分升序（延迟 + 成功率 + 连续失败惩罚）
    第 1 档：还没测过（没数据）→ 保持用户手动顺序，排在已测源之后
    第 2 档：最近一次探测失败 → 排最末（可在设置里关掉）
    """
    it = _sh["items"].get(k) or {}
    if it.get("ts") and not it.get("ok") and _f.get("asort_fail_last", True):
        return (2, 0)
    sc = sh_score(k)
    return (0, sc) if sc is not None else (1, 0)


def sh_drop_cache():
    """启停变化后清掉聚合池与 CMS 缓存，机顶盒下次请求立即用新源列表"""
    try:
        with _agg["lock"]:
            _agg["pool"].clear()
    except Exception:
        pass
    try:
        with _cms_lock:
            _cms_cache.clear()
    except Exception:
        pass
    # 搜索结果同样带来源前缀，缓存里的旧结果也要丢掉，并把停用源从聚合映射里摘掉
    try:
        with _search_lock:
            _search_cache.clear()
    except Exception:
        pass
    try:
        agg_src_prune()
    except Exception as e:
        print("[agg] 源启停刷新失败: %s" % str(e)[:60], flush=True)


def sh_probe(key, timeout=None):
    """探测单个源：拉一次 ac=class 并计时，返回 (ok, ms, detail)"""
    meta = sources_cached().get(key)
    if not meta:
        return False, 0, "源不存在"
    to = timeout or sh_conf()["to"]
    t0 = time.time()
    try:
        d = _upstream_json(meta, "ac=class", to)
        cls = (d.get("class") or []) if isinstance(d, dict) else []
        lst = (d.get("list") or []) if isinstance(d, dict) else []
        ok = bool(cls or lst)
        detail = ("分类 %d 个" % len(cls)) if cls else ("列表 %d 条" % len(lst) if lst else "返回空数据")
    except Exception as e:
        ok, detail = False, str(e)[:70]
        # 有些源站对 TVBox/1.0.0 这个 UA 直接 403 或限速超时，换浏览器 UA 再试一次，
        # 避免把本来正常的源判死（连接被拒/域名解析这类换 UA 也没用，直接跳过）
        if not meta.get("custom") and re.search(r"(40[13]|Forbidden|timed?\s?out|限流)", detail, re.I):
            try:
                url2 = meta["api"] + ("&" if "?" in meta["api"] else "?") + "ac=class"
                req2 = urllib.request.Request(url2, headers={
                    "User-Agent": LINE_UA,
                    "Accept": "application/json,text/plain,*/*"})
                raw2 = urllib.request.urlopen(req2, timeout=to).read().decode("utf-8", "ignore")
                d2 = json.loads(raw2)
                cls2 = (d2.get("class") or []) if isinstance(d2, dict) else []
                lst2 = (d2.get("list") or []) if isinstance(d2, dict) else []
                if cls2 or lst2:
                    ok = True
                    detail = ("分类 %d 个（浏览器UA）" % len(cls2)) if cls2 else ("列表 %d 条（浏览器UA）" % len(lst2))
            except Exception as e2:
                detail = str(e2)[:70] or detail
    return ok, int((time.time() - t0) * 1000), detail


# ---------------- 播放线路测速（管理页挑选优质线路用） ----------------
LINE_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
           "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")


def _line_probe_one(url, timeout=8):
    """探测单条播放线路：跟随 302、只读前 32KB 判断可达。返回 dict。
    用浏览器 UA —— 实测多数源站对 TVBox/1.0.0 的播放页响应明显降速。"""
    url = str(url or "").strip()
    res = {"url": url, "ok": False, "ms": 0, "status": 0, "final": "", "err": "", "kind": ""}
    if not url.lower().startswith(("http://", "https://")):
        res["err"] = "非 http 地址"
        return res
    # 红果按需代理线路：真要探测就得等上游 30+ 秒冷启动，会把详情接口拖住，
    # 还误判成不可用沉底。这类地址由 /hgplay 自己兜底，这里直接按可用直链记。
    if "/hgplay" in url:
        res.update({"ok": True, "kind": "m3u8", "ms": 1, "status": 200, "final": url})
        return res
    t0 = time.time()
    r = None
    try:
        import ssl as _ssl
        ctx = _ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = _ssl.CERT_NONE
        req = urllib.request.Request(url, headers={
            "User-Agent": LINE_UA, "Accept": "*/*", "Range": "bytes=0-32767"})
        r = urllib.request.urlopen(req, timeout=timeout, context=ctx)
        data = r.read(32768)
        res["status"] = getattr(r, "status", 0) or 0
        res["final"] = r.geturl()
        res["ok"] = bool(data)
        # 判断返回类型：m3u8/视频直链（TVBox 可直接播） vs HTML 播放页（需二次解析，老盒易失败）
        ct = str(r.headers.get("Content-Type") or "").lower()
        head = data[:512].lstrip()
        if b"#extm3u" in data[:256].lower() or "mpegurl" in ct or ".m3u8" in res["final"].lower():
            res["kind"] = "m3u8"
        elif head.startswith((b"<html", b"<!doctype", b"<!DOCTYPE")) or "text/html" in ct:
            res["kind"] = "page"       # 播放页，需要 JS 二次解析
        elif ct.startswith(("video/", "application/octet-stream")):
            res["kind"] = "video"
        else:
            res["kind"] = "other"
        if not data:
            res["err"] = "空响应"
    except Exception as e:
        res["err"] = str(e)[:80]
    finally:
        if r is not None:
            try:
                r.close()
            except Exception:
                pass
        res["ms"] = int((time.time() - t0) * 1000)
    return res


def line_probe_batch(urls, timeout=8, workers=6):
    """并发探测多条线路，保持输入顺序。限 20 条，避免拖垮服务。"""
    urls = [u for u in (urls or []) if isinstance(u, str)][:20]
    if not urls:
        return {"ok": True, "total": 0, "alive": 0, "results": []}
    with ThreadPoolExecutor(max_workers=min(workers, len(urls))) as ex:
        results = list(ex.map(lambda u: _line_probe_one(u, timeout), urls))
    alive = sum(1 for r in results if r["ok"])
    return {"ok": True, "total": len(results), "alive": alive, "results": results}


# ---------------- 同剧多线路合并：跨源合并 + 直链优先/测速排序 ----------------
# 苹果CMS 播放字段：vod_play_from="线路A$$$线路B"，vod_play_url="第1集$urlA#...$$$第1集$urlB..."
# 多个采集源的同一部剧合并成一条 item，线路用 $$$ 拼接，TVBox/LunaTV 点开即可切换。
_MERGE_TAG = "@M|"          # 复合 id 内部前缀，整体再做 base64url → 对外仍是合法 id（无逗号）

# 线路探测结果缓存：url -> (ts, kind, ok, ms)。搜索时静态排序，详情时查缓存+补探测。
_line_cache = {}
_LINE_CACHE_TTL = 1800


def _agg_id_pack_multi(ids):
    """多条 packed id → 一个对外合法的 base64url id（整体无逗号，LunaTV 正则可过）"""
    raw = _MERGE_TAG + ",".join(str(x) for x in ids if x)
    return base64.urlsafe_b64encode(raw.encode("utf-8")).decode("ascii").rstrip("=")


def _agg_id_unpack_multi(s):
    """解开复合 id → packed id 列表；普通 id 返回 None"""
    s = str(s or "")
    try:
        raw = base64.urlsafe_b64decode(s + "=" * (-len(s) % 4)).decode("utf-8", "ignore")
    except Exception:
        return None
    if not raw.startswith(_MERGE_TAG):
        return None
    return [x for x in raw[len(_MERGE_TAG):].split(",") if x]


def _play_split(v):
    """苹果CMS 播放字段 → [{name, block, first, kind}]，按 $$$ 分组"""
    froms = str((v or {}).get("vod_play_from") or "").split("$$$")
    blocks = str((v or {}).get("vod_play_url") or "").split("$$$")
    out = []
    for i, block in enumerate(blocks):
        if not block.strip():
            continue
        name = froms[i].strip() if i < len(froms) and froms[i].strip() else ("线路%d" % (i + 1))
        first = block.split("#")[0]
        j = first.rfind("$")
        url = (first[j + 1:] if j >= 0 else first).strip()
        out.append({"name": name, "block": block, "first": url, "kind": ""})
    return out


def _play_join(lines):
    return ("$$$".join(x["name"] for x in lines),
            "$$$".join(x["block"] for x in lines))


# ---- 重复源 / 相同线路筛查 ----
# 最近一次合并的去重统计，供 /agg 返回给后台展示（管理页单用户操作，并发串台不影响功能）
_LAST_DEDUPE = {"on": True, "dupLines": 0, "dupUrl": 0, "dupSrc": 0,
                "dupSrcNames": [], "rawLines": 0, "keptLines": 0}


def _url_norm(u):
    """播放URL归一化指纹：去协议/查询/片段、忽略首尾斜杠与大小写。用于判定「相同线路」"""
    s = str(u or "").strip().lower()
    s = re.sub(r"^[a-z][a-z0-9+.-]*://", "", s)   # 去协议
    s = s.split("#")[0].split("?")[0]             # 去 query / fragment
    return s.strip("/")


def _api_norm(a):
    """采集源 api 归一化：仅忽略大小写与首尾斜杠，保留 query（同 CMS 不同参数视为不同源）"""
    return str(a or "").strip().lower().rstrip("/")


def _dedup_sources(srcs):
    """从源配置里找出重复配置的源（api 完全相同）：返回 {重复key: 规范key}"""
    seen, dup = {}, {}
    for k, info in srcs.items():
        a = _api_norm((info or {}).get("api"))
        if not a:
            continue
        if a in seen:
            dup[k] = seen[a]
        else:
            seen[a] = k
    return dup


def _kind_static(url):
    """零成本静态判线路类型：m3u8/video 直链 vs 需二次解析的播放页"""
    u = str(url or "").lower()
    if ".m3u8" in u or "mpegurl" in u:
        return "m3u8"
    if re.search(r"\.(mp4|flv|ts|mkv|webm)(\?|$)", u):
        return "video"
    if "/play/" in u or "/detail/" in u or "/share/" in u or re.search(r"play\.[\w-]+\.", u):
        return "page"
    return "other"


def _probe_cached(urls, timeout=4):
    """查缓存 → 缺的并发探测 → 写缓存。返回 {url:{kind,ok,ms}}"""
    now = time.time()
    need, out = [], {}
    for u in urls:
        hit = _line_cache.get(u)
        if hit and now - hit[0] < _LINE_CACHE_TTL:
            out[u] = {"kind": hit[1], "ok": hit[2], "ms": hit[3]}
        else:
            need.append(u)
    need = need[:20]
    if need:
        try:
            with ThreadPoolExecutor(max_workers=min(8, len(need))) as ex:
                rs = list(ex.map(lambda u: _line_probe_one(u, timeout), need))
            for u, r in zip(need, rs):
                kind = r.get("kind") or _kind_static(u)
                ok = bool(r.get("ok"))
                ms = int(r.get("ms") or 0)
                out[u] = {"kind": kind, "ok": ok, "ms": ms}
                _line_cache[u] = (now, kind, ok, ms)
        except Exception as e:
            print("[merge] probe fail: %s" % str(e)[:60], flush=True)
    return out


def _lines_rank(lines, probe=None):
    """线路排序：可用优先 → 按后台策略（直链优先 / 纯测速 / 源顺序）"""
    probe = probe or {}
    direct = lambda k: k in ("m3u8", "video")
    mode = str(_f.get("line_rank") or "direct")

    def key(x):
        p = probe.get(x["first"]) or {}
        kind = p.get("kind") or x.get("kind") or _kind_static(x["first"])
        x["kind"] = kind
        ok = 0 if (p.get("ok") is False) else 1      # 未探测的按可用对待，不误杀
        ms = int(p.get("ms") or 0) or 99999
        if mode == "speed":                          # 纯测速：不看直链，只按响应时间
            return (-ok, ms)
        if mode == "source":                         # 源顺序：保持上游原样，不重排
            return (0, x.get("_order", 0))
        return (-ok, 0 if direct(kind) else 1, ms)   # direct（默认）：直链优先再按测速

    lines.sort(key=key)
    return lines


def _merge_items(items, do_probe=False):
    """同名剧合并成一条：线路跨源拼接 + 相同线路/重复源筛查 + 按策略排序"""
    global _LAST_DEDUPE
    stat = {"on": bool(_f.get("line_dedupe", True)), "dupLines": 0, "dupUrl": 0,
            "dupSrc": 0, "dupSrcNames": [], "rawLines": 0, "keptLines": 0}
    if not items:
        _LAST_DEDUPE = stat
        return items
    # 合并开关关掉 → 完全回到旧行为（每个源一条独立 item，不拼线路）
    if not _f.get("line_merge", True):
        _LAST_DEDUPE = stat
        return items
    srcs = sources_cached()
    dup_src = _dedup_sources(srcs) if stat["on"] else {}
    dup_src_names = []
    cap = max(2, int(_f.get("line_max") or 20))       # 后台可调：最多线路数
    probe_on = do_probe and bool(_f.get("line_probe_on", True))

    groups, order = {}, []
    for v in items:
        k = item_src(v)
        if k in dup_src:                              # 重复配置的源：跳过，只留规范源那份
            continue
        nm = re.sub(r"\s+", "", str(v.get("vod_name") or "")) or str(v.get("vod_id"))
        if nm not in groups:
            groups[nm] = []
            order.append(nm)
        groups[nm].append(v)
    stat["dupSrc"] = len(dup_src)
    stat["dupSrcNames"] = [((srcs.get(k) or {}).get("name") or k) for k in dup_src][:10]

    out = []
    for nm in order:
        arr = groups[nm]
        base = dict(arr[0])
        lines = []
        for vi, v in enumerate(arr):
            if not isinstance(v, dict):
                continue
            k = item_src(v)
            sname = (srcs.get(k) or {}).get("name") or k or "源"
            for ln in _play_split(v):
                ln = dict(ln)
                ln["_order"] = vi * 100 + len(lines) % 100   # 源顺序策略用
                ln["_src"] = k
                if len(arr) > 1 and ln["name"]:
                    ln["name"] = "%s·%s" % (sname, ln["name"])
                lines.append(ln)
        stat["rawLines"] += len(lines)
        if not lines:
            out.append(arr[0])
            continue
        probe = _probe_cached([x["first"] for x in lines]) if probe_on else {}
        lines = _lines_rank(lines, probe)             # 先排序（可用 + 直链优先），再去重保留最优
        if stat["on"]:
            seen, uniq = set(), []
            for ln in lines:
                key = _url_norm(ln["first"])
                if key and key in seen:               # 相同线路：已按最优排序，保留第一条
                    stat["dupLines"] += 1
                    stat["dupUrl"] += 1
                    continue
                if key:
                    seen.add(key)
                uniq.append(ln)
            lines = uniq
        stat["keptLines"] += len(lines)
        lines = lines[:cap]                           # 去重后截断到线路上限
        base["vod_play_from"], base["vod_play_url"] = _play_join(lines)
        if len(arr) > 1:
            base["vod_id"] = _agg_id_pack_multi([v.get("vod_id") for v in arr])
        out.append(base)
    _LAST_DEDUPE = stat
    return out


def sh_note(key, ok, ms=0, detail="", probe=True, persist=True):
    """记一次探测结果，按阈值自动停用 / 自动恢复"""
    c = sh_conf()
    now = time.time()
    dropped = recovered = ""
    with _sh["lock"]:
        it = sh_item(key)
        if probe:
            it["probe_ts"] = now
        it["ts"] = now
        it["ok"] = bool(ok)
        it["ms"] = int(ms or 0)
        it["err"] = "" if ok else str(detail or "失败")[:70]
        it["total"] = int(it.get("total") or 0) + 1
        it["hist"] = (it.get("hist") or [])[-(SH_HIST - 1):]
        it["hist"].append(1 if ok else 0)
        if ok:
            it["fail"] = 0
            it["ok_ts"] = now
            it["pass"] = int(it.get("pass") or 0) + 1
            if ms:
                msh = (it.get("msh") or [])[-9:]
                msh.append(int(ms))
                it["msh"] = msh
            if key in _sh["auto"] and it["pass"] >= c["ok"]:
                _sh["auto"].discard(key)
                it["auto"] = 0.0
                it["pass"] = 0
                recovered = key
        else:
            it["pass"] = 0
            it["fail"] = int(it.get("fail") or 0) + 1
            it["fails"] = int(it.get("fails") or 0) + 1
            manual_off = key in _f["disabled"] or bool((sources_cached().get(key) or {}).get("disabled"))
            if not manual_off and key not in _sh["auto"] and it["fail"] >= c["fail"]:
                _sh["auto"].add(key)
                it["auto"] = now
                it["auto_ts"] = now
                dropped = key
        if recovered:
            sh_log("恢复启用 · 连续 %d 次探测正常" % c["ok"], recovered, "on")
        if dropped:
            sh_log("自动停用 · 连续 %d 次探测失败（%s）" % (it["fail"], it["err"]), dropped, "off")
        # 快检队列：本轮失败的源 5 分钟后再单独复检，让「连续失败」尽快凑够，
        # 源真的挂了不用等到下一轮全量（全量间隔可能是小时级）；手动关掉的不催
        q = _sh.setdefault("quick", {})
        if ok or key in _sh["auto"] or key in _f["disabled"] or \
                bool((sources_cached().get(key) or {}).get("disabled")):
            q.pop(key, None)
        else:
            q[key] = now + SH_QUICK_SEC
            if len(q) > 200:
                q.clear()
        _sh["dirty"] = True
    if dropped:
        print("[srchealth] 自动停用 %s：连续 %d 次失败" % (dropped, c["fail"]), flush=True)
        sh_drop_cache()
    if recovered:
        print("[srchealth] 自动恢复 %s" % recovered, flush=True)
        sh_drop_cache()
    if persist:
        sh_save()
    return {"dropped": dropped, "recovered": recovered}


def sh_probe_retry(key):
    """探测一次；失败就隔 1.5 秒再来一次。两次都失败才算真失败，
    避免源站限流 / 偶发抖动把正常源判死（并发探测时最容易误判）"""
    ok, ms, detail = sh_probe(key)
    if ok:
        return ok, ms, detail
    time.sleep(SH_REFIRE)
    ok2, ms2, detail2 = sh_probe(key)
    if ok2:
        return True, ms2, detail2
    return False, ms2 or ms, detail2 or detail


def sh_prune_keys(srcs=None):
    """源列表里已经删掉的 key（换源留下的幽灵）从检测记录 / 自动停用 / 快检队列里清掉，
    否则「自动停用 N 个」越统计越多，恢复探测也会去探已经不存在的源"""
    srcs = srcs if isinstance(srcs, dict) else sources_cached()
    if not srcs:
        return 0
    n = 0
    with _sh["lock"]:
        for k in [k for k in _sh["items"] if k not in srcs]:
            _sh["items"].pop(k, None)
            n += 1
        for k in [k for k in _sh["auto"] if k not in srcs]:
            _sh["auto"].discard(k)
            n += 1
        q = _sh.setdefault("quick", {})
        for k in [k for k in q if k not in srcs]:
            q.pop(k, None)
        if n:
            _sh["dirty"] = True
    if n:
        print("[srchealth] 清理 %d 条已删除源的记录" % n, flush=True)
    return n


def sh_probe_all(keys=None, auto=False):
    """并发探测全部源（含已自动停用的源，否则永远恢复不回来）"""
    if _sh.get("running"):
        return {"ok": True, "skipped": True}
    srcs = sources_cached()
    try:
        sh_prune_keys(srcs)
    except Exception as e:
        print("[srchealth] prune fail: %s" % str(e)[:50], flush=True)
    if keys:
        targets = [k for k in keys if k in srcs]
    else:
        targets = [k for k in ordered_source_keys()]
        targets += [k for k in _sh["auto"] if k in srcs and k not in targets]
    if not targets:
        return {"ok": True, "probed": 0, "alive": 0, "dead": 0}
    _sh["running"] = True
    t0 = time.time()
    alive = dead = 0
    try:
        with ThreadPoolExecutor(max_workers=min(SH_WORKERS, len(targets))) as ex:
            futs = {ex.submit(sh_probe_retry, k): k for k in targets}
            for fu in as_completed(futs):
                k = futs[fu]
                try:
                    ok, ms, detail = fu.result()
                except Exception as e:
                    ok, ms, detail = False, 0, str(e)[:70]
                r = sh_note(k, ok, ms, detail, probe=True, persist=False)
                if ok:
                    alive += 1
                else:
                    dead += 1
                if r.get("dropped") or r.get("recovered"):
                    print("[srchealth] %s %s" % (k, "已恢复" if r.get("recovered") else "已停用"), flush=True)
    finally:
        _sh["running"] = False
        _sh["ts"] = time.time()
        _sh["dirty"] = True
        if not auto:
            sh_save(True)
        else:
            sh_save()
    if not keys:      # 快检/恢复只探几个源，不刷全量日志
        print("[srchealth] 探测完成 %d 源 · 正常 %d / 异常 %d · %.1fs"
              % (len(targets), alive, dead, time.time() - t0), flush=True)
    return {"ok": True, "probed": len(targets), "alive": alive, "dead": dead,
            "sec": round(time.time() - t0, 1)}


def sh_tick():
    """由 warm_loop 每 15 秒调一次：
    ①快检：本轮失败的源 5 分钟后单独复检（不动全量节奏）
    ②已自动停用的源 30 分钟复检一轮，尽快恢复
    ③其余按配置的全量间隔"""
    c = sh_conf()
    if not c["on"] or _sh.get("running"):
        return
    now = time.time()
    with _sh["lock"]:
        q = _sh.setdefault("quick", {})
        due = [k for k, ts in list(q.items()) if float(ts or 0) <= now]
        for k in due:
            q.pop(k, None)
    if due:
        threading.Thread(target=sh_probe_all, kwargs={"keys": due}, daemon=True).start()
        return
    if _sh["auto"] and now - float(_sh.get("rec_ts") or 0) >= SH_RECOVER_SEC:
        _sh["rec_ts"] = now
        threading.Thread(target=sh_probe_all,
                         kwargs={"keys": sorted(_sh["auto"])}, daemon=True).start()
        return
    if now < float(_sh.get("next") or 0):
        return
    _sh["next"] = now + c["sec"]
    _sh["rec_ts"] = now
    threading.Thread(target=sh_probe_all, daemon=True).start()


def sh_auto_keys():
    return sorted(_sh["auto"])


def sh_snapshot():
    """给「源检测」页的完整快照"""
    c = sh_conf()
    srcs = sources_cached()
    order = {k: i for i, k in enumerate(_f["order"])}
    keys = list(srcs.keys())
    keys.sort(key=lambda k: order.get(k, len(order) + 100))
    eff = {k: i + 1 for i, k in enumerate(ordered_source_keys("deliver"))}   # 实际下发排位
    now = time.time()
    items = []
    for k in keys:
        it = _sh["items"].get(k) or {}
        hist = it.get("hist") or []
        msh = it.get("msh") or []
        auto_ts = float(it.get("auto") or 0)
        manual = k in _f["disabled"]
        luna_off = bool((srcs.get(k) or {}).get("disabled"))
        if auto_ts:
            state = "auto_off"
        elif manual:
            state = "manual_off"
        elif luna_off:
            state = "luna_off"
        elif not hist:
            state = "unknown"
        elif it.get("ok"):
            state = "ok"
        else:
            state = "bad"
        items.append({
            "key": k, "name": (srcs.get(k) or {}).get("name") or k, "state": state,
            "alive": bool(it.get("ok")), "ms": int(it.get("ms") or 0),
            "avgMs": int(sum(msh) / len(msh)) if msh else 0,
            "rate": int(round(100.0 * sum(hist) / len(hist))) if hist else None,
            "fail": int(it.get("fail") or 0), "pass": int(it.get("pass") or 0),
            "fails": int(it.get("fails") or 0), "total": int(it.get("total") or 0),
            "lastTs": float(it.get("ts") or 0), "okTs": float(it.get("ok_ts") or 0),
            "autoTs": auto_ts, "err": str(it.get("err") or ""),
            "hist": hist[-12:],
            "pos": int(eff.get(k) or 0),       # 自动排序后的实际顺序（0 = 未参与下发）
            "sortMs": int(sum(msh) / len(msh)) if msh else int(it.get("ms") or 0),
            "score": sh_score(k),
        })
    # 排序：与「片源列表」完全同一套综合分（延迟 + 成功率 + 失败惩罚），
    # 能用的按分从优到劣排前面，没测过的居中，失败/停用一律沉底
    rank = {"ok": 0, "unknown": 1, "bad": 2, "manual_off": 3, "luna_off": 3, "auto_off": 4}

    def _ord(x):
        sc = x.get("score")
        return (rank.get(x["state"], 5),
                (sc if sc is not None else 99999) if x["state"] == "ok" else 0,
                x["key"])
    items.sort(key=_ord)
    total = len(items)
    ok_n = len([x for x in items if x["state"] == "ok"])
    bad_n = len([x for x in items if x["state"] == "bad"])
    auto_n = len([x for x in items if x["state"] == "auto_off"])
    rates = [x["rate"] for x in items if x["rate"] is not None]
    mss = [x["avgMs"] for x in items if x["avgMs"]]
    return {"ok": True, "items": items, "total": total, "alive": ok_n, "bad": bad_n,
            "autoOff": auto_n, "autoKeys": sorted(_sh["auto"]),
            "offline": len([x for x in items if x["state"] in ("auto_off", "manual_off", "luna_off")]),
            "rate": int(round(sum(rates) / len(rates))) if rates else None,
            "avgMs": int(sum(mss) / len(mss)) if mss else 0,
            "conf": {"on": c["on"], "sec": c["sec"], "fail": c["fail"], "ok": c["ok"], "to": c["to"]},
            "asort": {"on": bool(_f.get("asort_on")), "mode": str(_f.get("asort_mode") or "avg"),
                      "min": int(_f.get("asort_min") or 2), "scope": str(_f.get("asort_scope") or "all"),
                      "failLast": bool(_f.get("asort_fail_last", True))},
            "running": bool(_sh.get("running")),
            "lastTs": float(_sh.get("ts") or 0), "nextTs": float(_sh.get("next") or 0),
            "nextIn": max(0, int(float(_sh.get("next") or 0) - now)),
            "log": list(_sh["log"])[-12:][::-1],
            "failover": {"active": fo_active(), "primary": fo_primary(),
                         "conf": fo_conf_primary(), "since": float(_fo.get("since") or 0),
                         "switches": int(_fo.get("switches") or 0)}}


def sh_set_enabled(key, on):
    """手动启用/停用（启用时同时清掉自动停用标记）"""
    if not key or key not in sources_cached():
        return {"ok": False, "error": "源不存在"}
    keys = set(_f["disabled"])
    if on:
        keys.discard(key)
        with _sh["lock"]:
            was_auto = key in _sh["auto"]
            _sh["auto"].discard(key)
            it = sh_item(key)
            it["auto"] = 0.0
            it["fail"] = 0
            it["pass"] = 0
            if was_auto:
                sh_log("手动恢复启用", key, "on")
            _sh["dirty"] = True
    else:
        keys.add(key)
        with _sh["lock"]:
            it = sh_item(key)
            it["auto"] = 0.0
            _sh["auto"].discard(key)
            sh_log("手动停用", key, "off")
            _sh["dirty"] = True
    save_config({"disabledSources": sorted(keys)})
    sh_save(True)
    sh_drop_cache()
    return {"ok": True, "key": key, "enabled": bool(on),
            "off": bool(src_off(key)), "state": _src_state(key)}


def _src_state(key):
    srcs = sources_cached()
    if key in _sh["auto"]:
        return "auto_off"
    if key in _f["disabled"]:
        return "manual_off"
    if (srcs.get(key) or {}).get("disabled"):
        return "luna_off"
    return "on"

_admin = {"html": None, "mtime": 0.0}


def render_admin():
    try:
        mt = os.path.getmtime(ADMIN_PATH)
        if _admin["html"] is None or mt != _admin["mtime"]:
            with open(ADMIN_PATH, "r", encoding="utf-8") as fp:
                _admin["html"] = fp.read().replace("__SUB__", SELF + "/api/tvbox")
            _admin["mtime"] = mt
        return _admin["html"]
    except Exception as e:
        return "<h1>管理页面缺失</h1><p>%s</p>" % e


def logo_updated():
    try:
        return int(os.path.getmtime(LOGO_PATH))
    except OSError:
        return 0


def make_backup():
    if not os.path.exists(CONFIG_PATH):
        return
    try:
        os.makedirs(BACKUP_DIR, exist_ok=True)
        name = time.strftime("config-%Y%m%d-%H%M%S.json")
        with open(CONFIG_PATH, "r", encoding="utf-8") as src:
            content = src.read()
        with open(os.path.join(BACKUP_DIR, name), "w", encoding="utf-8") as dst:
            dst.write(content)
        keep = max(1, int(_f.get("keep") or 5))
        files = sorted(f for f in os.listdir(BACKUP_DIR) if f.startswith("config-"))
        for f in files[:-keep]:
            os.remove(os.path.join(BACKUP_DIR, f))
    except Exception as e:
        print("[backup] failed:", e, flush=True)


_luna = {"cfg": None, "ts": 0.0, "dur": 0.0, "err": None, "building": False,
         "hash": None, "changed": True}
_luna_lock = threading.Lock()
_cms_cache = {}          # (key, query) -> (ts, body, ctype)
CMS_BUDGET = max(4, int(os.environ.get("CMS_BUDGET_MB", "48"))) * 1024 * 1024
_cms_lock = threading.Lock()
CMS_TTL = 240            # 内容列表缓存秒数
CMS_TTL_CLASS = 600      # 分类列表缓存秒数（几乎不变）


def save_cfg_disk(cfg):
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        tmp = CACHE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fp:
            json.dump(cfg, fp, ensure_ascii=False)
        os.replace(tmp, CACHE_FILE)
    except Exception as e:
        print("[cache] save failed:", e, flush=True)


def load_cfg_disk():
    """启动时加载上次的配置，避免冷启动等 LunaTV 构建"""
    try:
        with open(CACHE_FILE, "r", encoding="utf-8") as fp:
            cfg = json.load(fp)
        if isinstance(cfg, dict) and cfg.get("sites"):
            _luna["cfg"] = cfg
            _luna["ts"] = os.path.getmtime(CACHE_FILE)
            print("[cache] disk config loaded, sites=%d" % len(cfg["sites"]), flush=True)
            return True
    except Exception:
        pass
    return False


def fetch_luna_cfg():
    """拉取并缓存 LunaTV 原生 TVBox 配置（慢操作，只在后台/首次执行）"""
    t0 = time.time()
    try:
        raw = urllib.request.urlopen(LUNA + "/api/tvbox", timeout=90).read().decode("utf-8", "ignore")
        cfg = json.loads(raw)
        h = hashlib.sha1(json.dumps(cfg, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        _luna["changed"] = (h != _luna.get("hash"))    # 内容真变了才算变化， ts 每次拉取都会更新
        _luna["hash"] = h
        _luna["cfg"] = cfg
        _luna["ts"] = time.time()
        _luna["dur"] = time.time() - t0
        _luna["err"] = None
        save_cfg_disk(cfg)
        print("[tvbox] refreshed in %.2fs, sites=%d" % (_luna["dur"], len(cfg.get("sites") or [])), flush=True)
        return cfg
    except Exception as e:
        _luna["err"] = str(e)
        print("[tvbox] refresh failed:", e, flush=True)
        return None
    finally:
        _luna["building"] = False


def refresh_async():
    """后台刷新，避免阻塞机顶盒请求"""
    if _luna["building"]:
        return
    if not _luna_lock.acquire(blocking=False):
        return
    try:
        if _luna["building"]:
            return
        _luna["building"] = True
        threading.Thread(target=fetch_luna_cfg, daemon=True).start()
    finally:
        _luna_lock.release()


def luna_cfg():
    """取配置：有缓存立刻返回，过期则触发后台刷新；无缓存才同步等一次"""
    ttl = max(60, int(_f.get("tvcache_min") or 5) * 60)
    age = time.time() - _luna["ts"] if _luna["ts"] else 1e9
    if _luna["cfg"] is not None:
        if _f.get("sync_on", True) and age > ttl:
            refresh_async()
        return _luna["cfg"]
    with _luna_lock:
        if _luna["cfg"] is None:
            fetch_luna_cfg()
    return _luna["cfg"]


_pf = {"done": False, "ts": 0.0}
_warm_full = {"done": False}
TMDB_WARM_MAX = int(os.environ.get("TMDB_WARM_MAX", "400"))


def prefetch_cms():
    """后台预热各源分类列表，机顶盒进入站点时直接命中缓存"""
    _pf["ts"] = time.time()
    try:
        srcs = sources_cached()
        keys = ordered_source_keys("deliver")   # 自动排序开启时优先热快的源
        act0 = fo_active() or _f.get("src_active") or ""
        if act0:
            keys = [k for k in keys if k == act0] or keys[:1]
        elif int(_f.get("src_limit") or 0) > 0:
            keys = keys[: int(_f["src_limit"])]
        if not keys:
            return

        tasks = []
        for k in keys:
            tasks.append((k, "?ac=list"))
            tasks.append((k, "?ac=videolist&pg=1"))

        def one(t):
            k, q = t
            try:
                urllib.request.urlopen(SELF + "/cms/" + k + q, timeout=60).read()
            except Exception:
                pass

        workers = min(8, max(3, (len(keys) + 1) // 2))
        with ThreadPoolExecutor(max_workers=workers) as ex:
            list(ex.map(one, tasks))
        print("[cms] prefetched %d sources / %d tasks (workers=%d)" % (len(keys), len(tasks), workers), flush=True)
        _pf["done"] = True
        # 分类内容探测（后台，静默剔除点开空的分类）
        for k in keys:
            if cat_probe_stale(k):
                threading.Thread(target=probe_cats, args=(k,), daemon=True).start()
        # 封面预热 + 缓存体积控制（首次启动全量预热，此后只热前几个分类）
        # 首次只热首页 + 前 8 个分类、最多 20 个源；其余封面由 /img 按需抓（避免开机狂抓几百张图）
        warm_images(keys if _warm_full["done"] else keys[:20],
                    ncat=(6 if _warm_full["done"] else 8))
        _warm_full["done"] = True
        img_cleanup()
    except Exception as e:
        print("[cms] prefetch failed:", e, flush=True)


CAT_PROBE = os.path.join(CACHE_DIR, "cat-probe.json")
CAT_PROBE_TTL = 6 * 3600
JUNK = re.compile(r"(请勿删除|請勿刪除|同步图片|同步圖片|占位|测试片|test\s*only)", re.I)
_cat_probe = {"data": {}, "running": set()}
_cat_probe_lock = threading.Lock()


CLASS_MAP = os.path.join(CACHE_DIR, "class-map.json")
_cls_map = {}
_cls_lock = threading.Lock()


def cls_map_load():
    try:
        with open(CLASS_MAP, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            for k, v in d.items():
                if isinstance(v, dict):
                    _cls_map[k] = v
        print("[classmap] loaded %d sources" % len(_cls_map), flush=True)
    except FileNotFoundError:
        pass
    except Exception as e:
        print("[classmap] load fail:", e, flush=True)


def cls_map_save():
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        tmp = CLASS_MAP + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_cls_map, f, ensure_ascii=False)
        os.replace(tmp, CLASS_MAP)
    except Exception as e:
        print("[classmap] save fail:", e, flush=True)


def cls_map_learn(key, classes):
    """记住 分类名 -> type_id，TAI 这类源偶尔只返回几个分类时用来补"""
    with _cls_lock:
        m = _cls_map.setdefault(key, {})
        changed = False
        for c in classes:
            if not isinstance(c, dict):
                continue
            nm = str(c.get("type_name") or "").strip()
            tid = c.get("type_id")
            if nm and tid is not None and str(m.get(nm)) != str(tid):
                m[nm] = tid
                changed = True
        if changed:
            cls_map_save()
        return dict(m)


def cls_map_fill(key, classes):
    """上游分类列表明显缩水时，用历史映射补齐顺序与 id"""
    have = {str(c.get("type_name") or "").strip() for c in classes if isinstance(c, dict)}
    with _cls_lock:
        m = dict(_cls_map.get(key) or {})
    if len(m) < 8 or len(classes) >= len(m) * 0.7:
        return classes
    out = list(classes)
    for nm, tid in m.items():
        if nm and nm not in have:
            out.append({"type_id": tid, "type_name": nm})
    if len(out) > len(classes):
        print("[classmap] %s degraded %d -> %d" % (key, len(classes), len(out)), flush=True)
    return out


def cat_probe_load():
    try:
        with open(CAT_PROBE, "r", encoding="utf-8") as fp:
            d = json.load(fp)
        for k, v in (d.get("data") or {}).items():
            _cat_probe["data"][k] = v
        print("[probe] loaded %d source probes" % len(_cat_probe["data"]), flush=True)
    except Exception:
        pass


def cat_probe_save():
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        tmp = CAT_PROBE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fp:
            json.dump({"data": _cat_probe["data"]}, fp, ensure_ascii=False)
        os.replace(tmp, CAT_PROBE)
    except Exception as e:
        print("[warn] save cat probe:", e, flush=True)


def cat_probe_stale(key):
    d = _cat_probe["data"].get(key)
    return not d or time.time() - float(d.get("ts") or 0) > CAT_PROBE_TTL


def cat_empty_set(key):
    """返回该源内容为空的分类名集合（探测失败/样本不足时返回空集合，不裁剪）"""
    d = _cat_probe["data"].get(key)
    if not d or time.time() - float(d.get("ts") or 0) > CAT_PROBE_TTL:
        return set()
    totals = d.get("totals") or {}
    usable = d.get("usable") or {}
    known = [v for v in totals.values() if v is not None]
    if len(known) < max(3, int(len(totals) * 0.8)):
        return set()
    if len([n for n, v in totals.items() if v]) < min(5, max(2, len(totals) // 2)):
        return set()
    empty = set(n for n, v in totals.items() if v is not None and v <= 3)
    # 首页全是占位/垃圾条目的分类一并剔除（如「电影」只有 3 条“同步图片专用”）
    for n, u in usable.items():
        if u == 0 and totals.get(n):
            empty.add(n)
    return empty


def probe_cats(key):
    """后台探测某源各分类的实际内容量，用于剔除机顶盒上点开空空如也的分类"""
    with _cat_probe_lock:
        if key in _cat_probe["running"]:
            return
        _cat_probe["running"].add(key)
    try:
        meta = sources_cached().get(key)
        if not meta:
            return
        api = meta["api"]

        def up(q):
            u = api + ("&" if "?" in api else "?") + q
            req = urllib.request.Request(u, headers={"User-Agent": "TVBox/1.0.0"})
            return json.loads(urllib.request.urlopen(req, timeout=25).read().decode("utf-8", "ignore"))

        d = up("ac=list")
        pairs = [(str(c.get("type_id")), c.get("type_name")) for c in (d.get("class") or [])
                 if c.get("type_id") is not None and c.get("type_name")]
        if not pairs:
            return

        def one(p):
            tid, name = p
            try:
                r = up("ac=videolist&t=" + urllib.parse.quote(tid) + "&pg=1")
                t = r.get("total")
                lst = r.get("list") or []
                n = len(lst)
                try:
                    t = int(t)
                except Exception:
                    t = n
                good = 0
                for v in lst:
                    nm = v.get("vod_name") or ""
                    if bad_cat(v.get("type_name") or "") or bad_title(nm) or JUNK.search(nm or ""):
                        continue
                    good += 1
                return name, (t, good)
            except Exception:
                return name, (None, None)

        totals, usable = {}, {}
        with ThreadPoolExecutor(max_workers=5) as ex:
            for name, (tot, good) in ex.map(one, pairs):
                totals[name] = tot
                if good is not None:
                    usable[name] = good
        _cat_probe["data"][key] = {"ts": time.time(), "totals": totals, "usable": usable}
        cat_probe_save()
        empt = sorted(n for n, v in totals.items() if v == 0 or (usable.get(n) == 0 and v))
        print("[probe] %s %d cats, empty=%d %s" % (key, len(totals), len(empt), ",".join(empt[:8])), flush=True)
    except Exception as e:
        print("[probe] %s failed: %s" % (key, e), flush=True)
    finally:
        with _cat_probe_lock:
            _cat_probe["running"].discard(key)


def warm_loop():
    """后台定时预热，保证缓存始终是热的"""
    time.sleep(1)
    while True:
        try:
            sync_on = bool(_f.get("sync_on", True))
            if _luna["cfg"] is None or (sync_on and time.time() - _luna["ts"] > max(60, int(_f.get("tvcache_min") or 5) * 60) * 0.9):
                before = _luna.get("hash")
                fetch_luna_cfg()
                # 只有配置内容真的变了才重新预热全部源（原来每次刷新都预热，上游流量翻好几倍）
                if _luna.get("changed") and _luna.get("hash") != before \
                        and time.time() - float(_pf.get("ts") or 0) > 1200:
                    prefetch_cms()
            elif not _pf["done"]:
                prefetch_cms()
            stats_save()
            devices_save()
            searchstats_save()
            fo_probe()
            fo_save()
            sh_tick()
            sh_save()
        except Exception as e:
            print("[warm] error:", e, flush=True)
        time.sleep(15)


# ---------------- 封面图缓存代理 ----------------
IMG_DIR = os.path.join(CACHE_DIR, "img")
IMG_TTL_DEF = 30 * 86400
IMG_BUDGET_DEF = int(float(os.environ.get("IMG_BUDGET_MB", "256")) * 1048576)


def img_ttl():
    """封面保留天数（可在「本地缓存」里改，1 ~ 365 天）"""
    return max(1, min(365, int(_f.get("img_keep_days") or 30))) * 86400


def img_live_ttl():
    """连载剧封面刷新间隔：海报上带「更新至N集」，源地址不变但图会换，
    这类条目不用 20/30 天的大 TTL，按小时级重抓（可在「本地缓存」里改，1 ~ 72 小时）"""
    return max(1, min(72, int(_f.get("img_live_hours") or 6))) * 3600


LIVE_RE = re.compile(r"(更新至|更新到|更至|连载中?|更新中|第\s*\d+\s*[集话期])")
DONE_RE = re.compile(r"(完结|已完|大结局|全\s*\d+\s*[集话期]|全集)")


def item_live(v):
    """这条是不是「还在更新」的剧：封面图会随集数变，需要短周期刷新"""
    if not isinstance(v, dict):
        return False
    rem = str(v.get("vod_remarks") or "")
    nm = str(v.get("vod_name") or "")
    if DONE_RE.search(rem) or DONE_RE.search(nm):
        return False
    if LIVE_RE.search(rem):
        return True
    return bool(re.search(r"(更新至|更新到|更至)", nm))


def img_budget():
    """封面缓存容量上限（可在「本地缓存」里改，32MB ~ 4GB）"""
    # 没配过就用环境变量 / 默认 256MB，兼容老部署
    mb = int(_f.get("img_max_mb") or 0)
    return (max(32, min(4096, mb)) * 1048576) if mb else IMG_BUDGET_DEF

CT_BY_EXT = {".webp": "image/webp", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
             ".png": "image/png", ".gif": "image/gif", ".avif": "image/avif"}
_img_locks = {}
_img_locks_guard = threading.Lock()
_img_stats = {"ts": 0.0, "n": 0, "b": 0}
_img_fail = {}           # url -> (连续失败次数, 禁止重试到的时间戳)
_img_fail_lock = threading.Lock()
IMG_FAIL_BASE = 600      # 首败冷却 10 分钟，连败翻倍，最长 1 小时；防止挂掉的封面被反复重抓浪费流量


def img_fail_skip(url):
    with _img_fail_lock:
        _f, until = _img_fail.get(url, (0, 0.0))
    return time.time() < until


def img_fail_note(url, ok=False):
    with _img_fail_lock:
        if ok:
            _img_fail.pop(url, None)
            return
        f = int(_img_fail.get(url, (0, 0.0))[0]) + 1
        _img_fail[url] = (f, time.time() + min(3600, IMG_FAIL_BASE * f))
        if len(_img_fail) > 3000:
            _img_fail.clear()


def _img_key(url):
    return hashlib.sha1(url.encode("utf-8")).hexdigest()[:24]


def _img_guess_ct(url):
    path = urllib.parse.urlparse(url).path.lower()
    for ext, ct in CT_BY_EXT.items():
        if path.endswith(ext):
            return ct
    return "image/jpeg"


def img_cached(url, ttl=None):
    fp = os.path.join(IMG_DIR, _img_key(url))
    try:
        st = os.stat(fp)
        if st.st_size > 512 and time.time() - st.st_mtime < (ttl or img_ttl()):
            return fp, st.st_size
    except OSError:
        pass
    return None, 0


def ensure_img(url, ttl=None):
    """确保本地有这张图，返回 (路径, content-type)；失败返回 (None, None)"""
    if img_fail_skip(url):          # 刚失败过的不再立刻重试，避免反复打上游
        return None, None
    fp, _ = img_cached(url, ttl)
    if fp:
        return fp, _img_guess_ct(url)
    with _img_locks_guard:
        lock = _img_locks.get(url)
        if lock is None:
            lock = _img_locks[url] = threading.Lock()
    with lock:
        fp, _ = img_cached(url, ttl)
        if fp:
            return fp, _img_guess_ct(url)
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                              "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
                "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8"})
            r = urllib.request.urlopen(req, timeout=20)
            data = r.read()
            if len(data) < 512:
                raise ValueError("too small (%d)" % len(data))
            ct = (r.headers.get("Content-Type") or "").split(";")[0].strip()
            if not ct.startswith("image/"):
                ct = _img_guess_ct(url)
            os.makedirs(IMG_DIR, exist_ok=True)
            dest = os.path.join(IMG_DIR, _img_key(url))
            tmp = dest + ".tmp"
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, dest)
            img_fail_note(url, ok=True)
            return dest, ct
        except Exception as e:
            img_fail_note(url)
            print("[img] fail %-40s %s" % (str(e)[:40], url[-50:]), flush=True)
            return None, None
        finally:
            with _img_locks_guard:
                _img_locks.pop(url, None)


def _sniff_ct(b):
    if b[:4] == b"RIFF" and b[8:12] == b"WEBP":
        return "image/webp"
    if b[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if b[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if b[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    if b[4:12] == b"ftypavif":
        return "image/avif"
    return None


def img_stats():
    if time.time() - float(_img_stats["ts"] or 0) < 30:
        return _img_stats
    n = b = 0
    try:
        with os.scandir(IMG_DIR) as it:
            for e in it:
                try:
                    if e.is_file():
                        n += 1
                        b += e.stat().st_size
                except OSError:
                    pass
    except FileNotFoundError:
        pass
    except Exception:
        pass
    _img_stats.update(ts=time.time(), n=n, b=b)
    return _img_stats


def img_cleanup():
    """按「保留天数 + 容量上限」清理封面缓存，返回 (删除数, 释放字节)"""
    budget = img_budget()
    ttl = img_ttl()
    now = time.time()
    n = freed = 0
    try:
        files = []
        total = 0
        expired = []
        with os.scandir(IMG_DIR) as it:
            for e in it:
                try:
                    st = e.stat()
                except OSError:
                    continue
                if now - st.st_mtime > ttl:
                    expired.append(e.path)        # 超过保留期的老图直接删，不占名额
                    continue
                files.append((st.st_mtime, st.st_size, e.path))
                total += st.st_size
    except FileNotFoundError:
        return 0, 0
    except Exception as e:
        print("[img] cleanup scan error:", e, flush=True)
        return 0, 0
    for fp in expired:
        try:
            sz = os.path.getsize(fp)
            os.remove(fp)
            n += 1
            freed += sz
        except OSError:
            pass
    if total > budget:
        files.sort()                              # 最旧的先删，直到降到上限的 80%
        for mt, sz, fp in files:
            if total <= budget * 0.8:
                break
            try:
                os.remove(fp)
                total -= sz
                n += 1
                freed += sz
            except OSError:
                pass
        print("[img] trimmed to %.1fMB（上限 %dMB）" % (total / 1048576.0, budget // 1048576), flush=True)
    else:
        print("[img] cache %d files / %.1fMB（上限 %dMB · 保留 %d 天）"
              % (len(files), total / 1048576.0, budget // 1048576, ttl // 86400), flush=True)
    if n:
        _img_stats.update(ts=0.0)                 # 让统计下次重算
    return n, freed


# ---------------- TMDB 封面兜底 ----------------
TMDB_TOKEN = os.environ.get("TMDB_TOKEN") or ""
TMDB_LANG = os.environ.get("TMDB_LANG", "zh-CN")
TMDB_FILE = os.path.join(CACHE_DIR, "tmdb.json")
TMDB_TTL_DEF = 60 * 86400
TMDB_MISS_TTL = 12 * 3600


def tmdb_ttl():
    """TMDB 结果保留天数（可在「本地缓存」里改，1 ~ 365 天）"""
    return max(1, min(365, int(_f.get("tmdb_keep_days") or 60))) * 86400
TMDB_IMG = "https://image.tmdb.org/t/p/w500"
_tmdb = {"map": {}, "lock": threading.Lock(), "dirty": False, "ts": 0.0, "err": 0}
_tmdb_gate = {"t": 0.0, "lock": threading.Lock()}


def _clean_name(name):
    """把「狂飙(2023)更新至39集」这类名字洗成可搜索的片名"""
    s = str(name or "").strip()
    if not s:
        return ""
    s = re.sub(r"[\(\[【][^\)\]】]{0,40}[\)\]】]", " ", s)
    s = re.sub(r"(更新至|更新到|更至|全)\s*\d+\s*[集话期]?", " ", s)
    s = re.sub(r"\b(4K|1080P?|720P|2160P|HD|BD|WEB-?DL|TC|TS|DVD|HDR)\b", " ", s, flags=re.I)
    s = re.sub(r"(国语|粤语|英语|中字|双语|高清|超清|完整版|未删减|抢先版|电影版|电视剧|动漫版|合集|大结局)\s*$", " ", s)
    s = re.sub(r"(?<=[^\d\s])\s*(19|20)\d{2}\s*$", " ", s)   # 片名后粘连的年份
    s = re.sub(r"[·•:：\-_\s]+", " ", s).strip()
    return s[:40]


def _tmdb_peer_files():
    """同容器里另一实例的 tmdb.json（3032 cache/ ↔ 3035 cache-open/）。
    两端口用的是同一批采集源，海报查询结果没必要各查一遍 → 读写时互通有无。"""
    out = []
    try:
        base = os.path.dirname(os.path.abspath(CACHE_DIR).rstrip("/"))
        for n in os.listdir(base):
            p = os.path.join(base, n, "tmdb.json")
            if os.path.abspath(p) != os.path.abspath(TMDB_FILE) and os.path.isfile(p):
                out.append(p)
    except Exception:
        return out
    return out


def _tmdb_merge_file(path):
    """把另一实例的记录并进来：同 key 取 ts 更新的那条，返回新增/更新条数"""
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except Exception:
        return 0
    if not isinstance(d, dict):
        return 0
    n = 0
    max_age = max(tmdb_ttl(), TMDB_MISS_TTL)
    now = time.time()
    with _tmdb["lock"]:
        for k, v in d.items():
            if not isinstance(v, dict):
                continue
            if now - float(v.get("ts") or 0) > max_age:   # 对方也过期的记录不再搬过来
                continue
            cur = _tmdb["map"].get(k)
            if not isinstance(cur, dict) or float(v.get("ts") or 0) > float(cur.get("ts") or 0):
                _tmdb["map"][k] = v
                n += 1
        if n:
            _tmdb["dirty"] = True
    return n


def tmdb_load():
    try:
        with open(TMDB_FILE, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            _tmdb["map"] = {k: v for k, v in d.items() if isinstance(v, dict)}
            print("[tmdb] loaded %d entries" % len(_tmdb["map"]), flush=True)
    except FileNotFoundError:
        pass
    except Exception as e:
        print("[tmdb] load fail:", e, flush=True)
    try:
        add = sum(_tmdb_merge_file(p) for p in _tmdb_peer_files())
        if add:
            print("[tmdb] merged %d entries from peer instance" % add, flush=True)
    except Exception as e:
        print("[tmdb] merge peer fail:", e, flush=True)


def tmdb_save(force=False):
    with _tmdb["lock"]:
        if not _tmdb["dirty"]:
            return
        if not force and time.time() - float(_tmdb["ts"] or 0) < 20:
            return
    # 写盘前先并入另一实例的新结果，两边文件自然趋于一致
    try:
        for p in _tmdb_peer_files():
            _tmdb_merge_file(p)
    except Exception:
        pass
    with _tmdb["lock"]:
        _tmdb["dirty"] = False
        _tmdb["ts"] = time.time()
        data = dict(_tmdb["map"])
    try:
        tmp = TMDB_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(data, ensure_ascii=False))
        os.replace(tmp, TMDB_FILE)
    except Exception as e:
        print("[tmdb] save fail:", e, flush=True)


def tmdb_prune():
    """删掉超过保留期的 TMDB 记录，防止 tmdb.json 只涨不消"""
    ttl = tmdb_ttl()
    now = time.time()
    with _tmdb["lock"]:
        old = [k for k, v in _tmdb["map"].items()
               if not isinstance(v, dict) or now - float(v.get("ts") or 0) > ttl]
        for k in old:
            _tmdb["map"].pop(k, None)
        if old:
            _tmdb["dirty"] = True
    if old:
        tmdb_save(True)
        print("[tmdb] pruned %d expired entries" % len(old), flush=True)
    return len(old)


def _tmdb_api(path, **kw):
    q = urllib.parse.urlencode(kw)
    req = urllib.request.Request("https://api.themoviedb.org/3" + path + "?" + q,
                                 headers={"Authorization": "Bearer " + TMDB_TOKEN,
                                          "Accept": "application/json"})
    return json.loads(urllib.request.urlopen(req, timeout=6).read().decode("utf-8", "ignore"))


def _tmdb_key(name, year="", skey=""):
    """TMDB 记录键：清洗片名 + 年份 + 来源 key。
    3032/3035 用的是同一批采集源，但不同源对「同名不同片」的标注（年份、副标题）常有差异，
    键里带上来源 key 后各源各存各的海报，不会再互相串图。"""
    nm = _clean_name(name)
    if not nm:
        return ""
    k = nm + ("@" + str(year)[:4] if year else "")
    skey = re.sub(r"[^0-9A-Za-z_\-]", "", str(skey or ""))[:32]
    return (k + "#" + skey) if skey else k


def _tmdb_hit_cached(name, year="", skey=""):
    key = _tmdb_key(name, year, skey)
    if not key:
        return True
    with _tmdb["lock"]:
        e = _tmdb["map"].get(key)
    if not isinstance(e, dict):
        return False
    ttl = tmdb_ttl() if e.get("p") else TMDB_MISS_TTL
    return time.time() - float(e.get("ts") or 0) < ttl


def tmdb_poster(name, year="", skey=""):
    """按片名查 TMDB 海报，返回完整图片地址；查不到返回空串（结果落盘，失败短缓存）"""
    if not TMDB_TOKEN or not _f.get("tmdb_on", True):
        return ""
    nm = _clean_name(name)
    if not nm:
        return ""
    if not year:                                   # 名字里带的年份当线索
        m = re.search(r"(19|20)\d{2}", str(name))
        if m and re.search(r"[^\d\s]", str(name)):
            year = m.group(0)
    key = _tmdb_key(nm, year, skey)
    now = time.time()
    cached = None
    with _tmdb["lock"]:
        e = _tmdb["map"].get(key)
        if isinstance(e, dict):
            ttl = tmdb_ttl() if e.get("p") else TMDB_MISS_TTL
            if now - float(e.get("ts") or 0) < ttl:
                cached = e.get("p") or ""
    if cached is not None:
        bump("hit" if cached else "miss")
        return (TMDB_IMG + cached) if cached else ""
    if now < float(_tmdb.get("down_until") or 0):
        return ""
    # 温柔限速：TMDB 50 req/s，这里最密 25 req/s
    with _tmdb_gate["lock"]:
        wait = _tmdb_gate["t"] - time.time()
        if wait > 0:
            time.sleep(min(wait, 0.5))
        _tmdb_gate["t"] = time.time() + 0.04
    try:
        d = _tmdb_api("/search/multi", query=nm, language=TMDB_LANG, include_adult="false")
    except Exception as e:
        _tmdb["err"] += 1
        _tmdb["down_until"] = time.time() + 300   # 熔断 5 分钟，避免每张图都卡超时
        print("[tmdb] search fail %-20s %s" % (nm, str(e)[:40]), flush=True)
        return ""
    cands = []
    for x in (d.get("results") or []):
        if not x.get("poster_path"):
            continue
        t = x.get("title") or x.get("name") or ""
        ot = x.get("original_title") or x.get("original_name") or ""
        score = 0.0
        if t == nm or ot == nm:
            score += 100
        elif nm and (nm in t or t in nm):
            score += 30
        if year:
            yy = str(x.get("release_date") or x.get("first_air_date") or "")[:4]
            if yy == str(year)[:4]:
                score += 25
            elif yy and abs(int(yy) - int(str(year)[:4] or 0)) <= 1:
                score += 10
        try:
            score += min(int(x.get("vote_count") or 0), 8000) / 8000.0 * 12
        except Exception:
            pass
        try:
            score += min(float(x.get("popularity") or 0), 200) / 200.0 * 3
        except Exception:
            pass
        cands.append((score, x.get("poster_path"), t))
    best = max(cands, key=lambda z: z[0]) if cands else None
    p = best[1] if best else ""
    with _tmdb["lock"]:
        _tmdb["map"][key] = {"p": p, "ts": now, "t": (best[2] if best else "")}
        _tmdb["dirty"] = True
    bump("hit" if p else "miss")
    tmdb_save()
    print("[tmdb] %-22s -> %s" % (nm, (p or "未收录")), flush=True)
    return TMDB_IMG + p if p else ""


def img_clear():
    """手动清空封面缓存（测试用，清完下次访问会重新拉）"""
    n = freed = 0
    try:
        with os.scandir(IMG_DIR) as it:
            for e in it:
                try:
                    if e.is_file():
                        sz = e.stat().st_size
                        os.remove(e.path)
                        n += 1
                        freed += sz
                except OSError:
                    pass
    except FileNotFoundError:
        pass
    except Exception as e:
        print("[img] clear fail:", e, flush=True)
    _img_stats.update(ts=0.0, n=0, b=0)
    print("[img] cleared %d files / %.1fMB" % (n, freed / 1048576.0), flush=True)
    return n, freed


def proxify_pic(u, name="", year="", skey="", live=False):
    if not _f.get("tmdb_on", True):
        name = ""
    extra = ""
    if skey:                                   # 来源 key：TMDB 结果按源隔离，防同名串图
        extra += "&s=" + urllib.parse.quote(str(skey)[:32], safe="")
    if live:                                   # 连载剧：海报带「更新至N集」，按小时级刷新
        extra += "&live=1"
    if name:
        extra += "&n=" + urllib.parse.quote(str(name)[:60], safe="")
        if year:
            extra += "&y=" + urllib.parse.quote(str(year)[:4], safe="")
    if not _f.get("img_on", True):
        # 封面缓存关闭：源图原样交给机顶盒，网关不中转、不落盘
        if isinstance(u, str) and u.strip():
            return u
        return SELF + "/img?u=" + extra if extra else ""
    if not isinstance(u, str) or not u or u.startswith(SELF):
        return u if u else (SELF + "/img?u=" + extra if extra else "")
    if not (u.startswith("http://") or u.startswith("https://")):
        return SELF + "/img?u=" + extra if extra else u
    try:
        host = urllib.parse.urlsplit(u).netloc
    except Exception:
        return SELF + "/img?u=" + extra if extra else ""
    if not host or ".." in host or host.startswith(".") or host.endswith(":") or "#err" in u:
        return SELF + "/img?u=" + extra if extra else ""
    return SELF + "/img?u=" + urllib.parse.quote(u, safe="") + extra


def abs_pic(u, base=""):
    """把源站返回的相对封面路径补成完整地址（如 zzoc 的 upload/vod/xxx.jpg）"""
    if not isinstance(u, str):
        return u
    u = u.strip()
    if not u or u.startswith(SELF):
        return u
    if u.startswith("//"):
        return "https:" + u
    if u.startswith("http://") or u.startswith("https://"):
        return u
    if not base:
        return u
    try:
        p = urllib.parse.urlsplit(base if "//" in base else "http://" + base)
        origin = (p.scheme or "https") + "://" + p.netloc
    except Exception:
        return u
    if not p.netloc or "." not in p.netloc:
        return u
    return origin + (u if u.startswith("/") else "/" + u)


def proxify_item(v, base="", skey=""):
    name = v.get("vod_name") or ""
    year = v.get("vod_year") or ""
    live = item_live(v)
    for k in ("vod_pic", "vod_pic_thumb", "vod_pic_slide", "vod_pic_screenshot"):
        val = v.get(k)
        if not val or not isinstance(val, str):
            continue
        parts = [proxify_pic(abs_pic(x, base), name, year, skey, live) for x in val.split("$$")]
        v[k] = "$$".join([p for p in parts if p])
    if not v.get("vod_pic") and name and _f.get("tmdb_on", True):
        v["vod_pic"] = proxify_pic("", name, year, skey, live)


def _pics_from_payload(raw):
    """返回 [(原图地址, 片名, 年份, 是否连载)]，地址可能为空（交给 TMDB 兜底）"""
    out = []
    try:
        d = json.loads(raw)
    except Exception:
        return out
    for v in (d.get("list") or []):
        if not isinstance(v, dict):
            continue
        name = v.get("vod_name") or ""
        pic = v.get("vod_pic") or ""
        live = item_live(v) or ("live=1" in str(pic))
        if isinstance(pic, str) and pic.startswith(SELF):
            try:
                qs = urllib.parse.parse_qs(urllib.parse.urlsplit(pic).query)
                pic = (qs.get("u") or [""])[0]
            except Exception:
                pic = ""
        if not (isinstance(pic, str) and pic.startswith("http")):
            pic = ""
        if pic or name:
            out.append((pic, name, str(v.get("vod_year") or ""), live))
    return out


def warm_images(keys, ncat=6):
    """把首页与各分类页的封面先抓到本地，机顶盒打开时直接命中"""
    if not _f.get("img_on", True):     # 封面缓存关闭：不再预热
        return
    for k in keys:
        try:
            pages = ["?ac=videolist&pg=1"]
            try:
                cls = json.loads(urllib.request.urlopen(SELF + "/cms/" + k + "?ac=list", timeout=30).read())
                pages += ["?ac=videolist&t=" + urllib.parse.quote(str(c.get("type_id"))) + "&pg=1"
                          for c in (cls.get("class") or [])[:ncat] if c.get("type_id") is not None]
            except Exception:
                pass

            def getp(q):
                try:
                    return _pics_from_payload(urllib.request.urlopen(SELF + "/cms/" + k + q, timeout=60).read())
                except Exception:
                    return []

            with ThreadPoolExecutor(max_workers=4) as ex:
                lists = list(ex.map(getp, pages))
            items, seen = [], set()
            for sub in lists:
                for u, n, y, lv in sub:
                    kk = u or ("\x00" + str(n))
                    if kk in seen:
                        continue
                    seen.add(kk)
                    items.append((u, n, y, lv))
            if not items:
                continue

            def need(t):
                u, n, y, lv = t
                if u:
                    return not img_cached(u, img_live_ttl() if lv else None)[0]
                return bool(n) and not _tmdb_hit_cached(n, y, k)

            todo = [t for t in items if need(t)]
            tmdb_only = [t for t in todo if not t[0]][:TMDB_WARM_MAX] if _f.get("tmdb_on", True) else []
            if _f.get("tmdb_on", True):
                todo = [t for t in todo if t[0]] + tmdb_only
            else:
                todo = [t for t in todo if t[0]]

            def warm_one(t):
                u, n, y, lv = t
                q = "u=" + urllib.parse.quote(u, safe="")
                q += "&s=" + urllib.parse.quote(str(k)[:32], safe="")
                if lv:
                    q += "&live=1"
                if n:
                    q += "&n=" + urllib.parse.quote(str(n)[:60], safe="")
                if y:
                    q += "&y=" + urllib.parse.quote(str(y)[:4], safe="")
                try:
                    urllib.request.urlopen(SELF + "/img?" + q, timeout=40).read()
                except Exception:
                    pass

            if todo:
                with ThreadPoolExecutor(max_workers=8) as ex:
                    list(ex.map(warm_one, todo))
            try:
                tmdb_save(True)
            except Exception:
                pass
            print("[img] %s pages=%d covers=%d fetched=%d (tmdb %d)" %
                  (k, len(pages), len(items), len(todo), len(tmdb_only)), flush=True)
        except Exception as e:
            print("[img] warm %s failed: %s" % (k, e), flush=True)


SEP = "~"                       # 聚合结果里的来源标记（内部格式）：<key>~<上游 id>
SEP_OLD2 = "__"                 # 过渡分隔符：曾短暂上线，解析时仍兼容


def id_split(s):
    """拆出来源前缀（明文格式）：<key>~<vid> 或 <key>__<vid> -> (key, vid)"""
    s = str(s or "")
    for sep in (SEP, SEP_OLD2):
        if sep in s:
            k, vid = s.split(sep, 1)
            return k, vid
    return "", s


def _agg_id_pack(k, vid):
    """对外 id：整体 Base64url 编码成 [A-Za-z0-9_-]。
    LunaTV /api/detail 用正则校验 id（只认字母数字下划线连字符），域名里的点、~ 都过不了，必须编码。"""
    raw = str(k) + SEP + str(vid)
    return base64.urlsafe_b64encode(raw.encode("utf-8")).decode("ascii").rstrip("=")


def _agg_id_unpack(s):
    """对外 id -> (key, vid)。兼容 b64 编码、旧版明文 <key>~<id>、过渡 <key>__<id>"""
    s = str(s or "")
    if SEP in s or SEP_OLD2 in s:       # 明文旧格式（含域名点或 ~ / __）
        return id_split(s)
    if "." in s:                        # 带点的直接按整体 id 处理
        return "", s
    try:
        raw = base64.urlsafe_b64decode(s + "=" * (-len(s) % 4)).decode("utf-8", "ignore")
        if SEP in raw or SEP_OLD2 in raw:
            return id_split(raw)
    except Exception:
        pass
    return "", s
_search_cache = {}             # query -> (ts, payload)
_search_lock = threading.Lock()
SEARCH_TTL = 150
SEARCH_MAX_PER_NAME = 12       # 搜索时同名最多保留几个来源：用户搜一部剧就是想看多个播放线路，
                               # 原值2会把同剧的十几条线路砍到只剩2条，体感"片源少"。提到12兼顾多线路与不过度刷屏


def query_key(query):
    """去掉 _ 时间戳等易变参数，得到稳定的缓存键"""
    parts = []
    for kv in str(query or "").split("&"):
        if not kv:
            continue
        k = kv.split("=", 1)[0]
        if k in ("_", "extend", "quick"):
            continue
        parts.append(kv)
    parts.sort()
    return "&".join(parts)


def ordered_source_keys(scope="all"):
    """已启用源，按配置顺序；开了「按响应时间自动排序」时，快的排最前

    scope: deliver = 下发机顶盒的顺序；agg = 聚合采集源的取源顺序；all = 两者
    自动排序只在网关内部生效，不会改写用户手动拖出来的 sourceOrder
    """
    srcs = sources_cached()
    keys = [k for k in srcs if not src_off(k)]
    order = {k: i for i, k in enumerate(_f["order"])}
    keys.sort(key=lambda k: order.get(k, len(order) + 100))
    sc = str(_f.get("asort_scope") or "all")
    if _f.get("asort_on") and (sc == "all" or sc == scope):
        keys.sort(key=sh_sort_key)      # 稳定排序：同档位内保留手动顺序
    return keys


def pick_delivered(keys):
    """实际下发给机顶盒的源（与 handle_tvbox 一致）"""
    act = _f.get("src_active") or ""
    lim = int(_f.get("src_limit") or 0)
    ovr = fo_active()          # 主源异常时自动顶上的备源
    if ovr:
        rest = [k for k in keys if k != ovr]
        if act:
            return [ovr]
        if lim > 0:
            return ([ovr] + rest)[:lim]
        return [ovr] + rest
    if act:
        one = [k for k in keys if k == act]
        return one or keys[:1]
    if lim > 0:
        return keys[:lim]
    return list(keys)


def tvbox_mode_eff():
    """当前生效的 TVBOX 下发模式：聚合源被关闭时 agg / agg_n 自动回退 all"""
    mode = str(_f.get("tvbox_mode") or "all")
    if mode not in ("all", "agg", "agg_n"):
        mode = "all"
    if mode in ("agg", "agg_n") and not _f.get("agg_on", True):
        return "all"
    return mode


def tvbox_delivered_keys(keys=None):
    """按 TVBOX 下发模式算出最终下发的普通源（与 handle_tvbox 保持一致）"""
    base = pick_delivered(list(keys) if keys is not None else ordered_source_keys("deliver"))
    mode = tvbox_mode_eff()
    if mode == "agg":
        return []
    if mode == "agg_n":
        return base[:int(_f.get("tvbox_extra") or 5)]
    return base


def tvbox_preview():
    """管理页预览：订阅里最终会出现哪些站点（不真的去 LunaTV 拉配置）"""
    srcs = sources_cached()
    mode = tvbox_mode_eff()
    pending = False
    if mode in ("agg", "agg_n") and not _agg["cats"]:
        # 聚合分类树还没建好：与 handle_tvbox 一致，本次先按普通源下发
        pending = True
        if mode == "agg":
            mode = "all"
    keys = pick_delivered(ordered_source_keys("deliver"))
    if mode == "agg":
        keys = []
    elif mode == "agg_n":
        keys = keys[:int(_f.get("tvbox_extra") or 5)]
    sites = [{"key": k, "name": (srcs.get(k) or {}).get("name") or k,
              "api": SELF + "/cms/" + k} for k in keys]
    agg_on = bool(_f.get("agg_on", True))
    agg_used = agg_on and not pending and (mode in ("agg", "agg_n") or bool(_f.get("agg_tvbox")))
    if agg_used:
        sites.insert(0, {"key": "__agg__", "name": "🧩 聚合源", "api": SELF + "/agg"})
    return {"ok": True, "port": LISTEN_PORT, "mode": str(_f.get("tvbox_mode") or "all"),
            "modeEff": mode, "pending": pending,
            "extra": int(_f.get("tvbox_extra") or 5),
            "aggOn": agg_on, "aggUsed": agg_used, "inTvbox": bool(_f.get("agg_tvbox")),
            "count": len(sites), "sites": sites,
            "sub": SELF + "/api/tvbox", "admin": SELF + "/"}


def sibling_ports():
    """同一个容器里并行跑的其它实例端口（默认 3032 / 3035）"""
    host = urllib.parse.urlparse(SELF).hostname or "127.0.0.1"
    raw = os.environ.get("GUARD_PORTS") or "3032,3035"
    out = []
    for x in raw.split(","):
        x = x.strip()
        if not x.isdigit():
            continue
        p = int(x)
        if p == LISTEN_PORT:
            continue
        out.append({"port": p, "url": "http://%s:%d/" % (host, p),
                    "name": "全分类实例" if p == 3035 else "屏蔽过滤实例"})
    return out


def instance_info():
    return {"ok": True, "port": LISTEN_PORT, "version": ADMIN_VER,
            "open": bool(OPEN_MODE),
            "name": "全分类实例" if OPEN_MODE else "屏蔽过滤实例",
            "desc": ("不屏蔽任何分类与标题，聚合源保留全部大分类与细分类" if OPEN_MODE
                     else "分类 / 标题屏蔽生效，聚合源按屏蔽词过滤"),
            "config": CONFIG_PATH, "cache": CACHE_DIR,
            "base": SELF, "admin": SELF + "/", "api": SELF + "/api",
            "sub": SELF + "/api/tvbox", "agg": SELF + "/agg",
            "tvboxMode": str(_f.get("tvbox_mode") or "all"), "tvboxModeEff": tvbox_mode_eff(),
            "tvboxExtra": int(_f.get("tvbox_extra") or 5),
            "aggOn": bool(_f.get("agg_on", True)), "inTvbox": bool(_f.get("agg_tvbox")),
            "filterOn": bool(_f.get("filter_on", True)),
            "sources": len(sources_cached()),
            "sourcesEnabled": len([k for k in sources_cached() if not src_off(k)]),
            "delivered": len(tvbox_delivered_keys()),
            "siblings": sibling_ports()}


API_INDEX = [
    ("GET", "/api/instance", "实例信息：端口 / 模式 / 配置与缓存路径 / 订阅与聚合地址 / 同容器其它实例"),
    ("GET", "/api/status", "运行状态、源数量、拦截统计、设备与流量"),
    ("GET", "/api/health", "存活检查（/health 为简版）"),
    ("GET", "/api/settings", "读取更新设置"),
    ("POST", "/api/settings", "保存更新设置（同步间隔 / 备份 / 缓存容量 / 在线判定等）"),
    ("GET", "/api/config", "读取屏蔽词、片源开关、TVBOX 下发模式"),
    ("POST", "/api/config", "保存配置（词库 / disabledSources / sourceOrder / sourceLimit / tvboxMode / tvboxExtraSources）"),
    ("GET", "/api/sources", "片源列表：启用状态、下发顺序、响应时间"),
    ("GET", "/api/tvbox", "机顶盒订阅配置（App 直接拉；同一份 JSON）"),
    ("GET", "/api/tvbox/preview", "预览订阅里最终出现的站点（模式 / 数量 / 聚合源）"),
    ("POST", "/api/tvbox/mode", "只改 TVBOX 下发模式：{mode: all|agg|agg_n, extraSources: N, aggInTvbox: bool}"),
    ("GET", "/api/devices", "在线设备与每台设备的实时 / 今日 / 本月 / 累计流量"),
    ("GET", "/api/cache", "缓存清单（各项大小、上限、保留天数）"),
    ("POST", "/api/cache/clear", "清某一项缓存 {target} 或多项 {targets: []}"),
    ("POST", "/api/cache/clean", "立即执行一次过期清理"),
    ("POST", "/api/traffic/reset", "清零流量（今日 / 本月 / 累计 + 各设备）"),
    ("POST", "/api/stats/reset", "清零拦截统计与 TMDB 计数"),
    ("POST", "/api/devices/reset", "清零设备列表与请求次数"),
    ("GET", "/api/agg", "聚合采集源状态"),
    ("GET", "/api/agg/collect", "采集调度状态"),
    ("POST", "/api/agg/collect", "采集调度操作 {action: run|clear|save|...}"),
    ("GET", "/api/search_stats", "搜索关键词统计"),
    ("POST", "/api/line/probe", "播放线路测速 {urls:[...]}：并发探测可用性/耗时/跳转，用于挑选优质线路"),
    ("GET", "/api/wordsync", "屏蔽词自动同步状态：开关、自动补进的词、忽略名单、扫描日志"),
    ("POST", "/api/wordsync", "屏蔽词自动同步操作 {action: on|off|scan|del|clear|restore|promote}"),
    ("GET", "/api/lex", "未成年保护词库状态：版本(内容 sha) / 生效词数 / 更新时间 / 下次检查 / 各来源"),
    ("POST", "/api/lex", "未成年保护词库操作 {action: on|off|auto|hours|skip|exclude|update}"),
    ("GET", "/agg", "聚合采集源（苹果 CMS 标准接口，LunaTV / 飞牛影视 / TVBox 当普通源用）"),
    ("GET", "/cms/<key>", "单个片源的过滤中转（机顶盒实际请求的就是这个）"),
]


def api_index():
    host = urllib.parse.urlparse(SELF).hostname or "127.0.0.1"
    return {"ok": True, "port": LISTEN_PORT, "base": "http://%s:%d" % (host, LISTEN_PORT),
            "name": "全分类实例" if OPEN_MODE else "屏蔽过滤实例",
            "note": "每个端口一套独立接口，只读写本端口的 config / cache，互不影响",
            "endpoints": [{"method": m, "path": p, "desc": d} for m, p, d in API_INDEX]}


def search_primary():
    """负责聚合的主源：下发列表里的第一个（与订阅顺序一致）"""
    keys = ordered_source_keys()
    if not keys:
        return ""
    delivered = pick_delivered(keys)
    return delivered[0] if delivered else keys[0]


def search_extras(base_key=None):
    """可参与聚合的「额外源」：除主源以外的全部启用源（已下发的也算）"""
    keys = ordered_source_keys()
    primary = base_key or search_primary()
    return [k for k in keys if k != primary]


# ---------------- 备源 / 主源自动切换 ----------------
# 主源连续失败到阈值就把备源顶到第一位；备源也挂就按备源顺序继续往下切；原主源恢复后自动切回
FO_FILE = os.path.join(CACHE_DIR, "failover.json")
FO_COOL = 600        # 失败计数窗口：超过 10 分钟重新计数
FO_PROBE_SEC = 180   # 挂在备源上时，每隔 3 分钟探测一次原主源
_fo = {"active": "", "fail": {}, "log": [], "since": 0.0, "switches": 0,
       "probe_ts": 0.0, "probe_ok": 0, "dirty": False, "lock": threading.Lock()}


def fo_load():
    try:
        with open(FO_FILE, "r", encoding="utf-8") as fp:
            d = json.load(fp)
        _fo["active"] = str(d.get("active") or "")
        _fo["since"] = float(d.get("since") or 0)
        _fo["switches"] = int(d.get("switches") or 0)
        _fo["log"] = [x for x in (d.get("log") or []) if isinstance(x, dict)][-20:]
        if _fo["active"]:
            print("[failover] 恢复上次自动切换状态: %s" % _fo["active"], flush=True)
    except Exception:
        pass


def fo_save(force=False):
    if not force and not _fo.get("dirty"):
        return
    tmp = FO_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as fp:
            json.dump({"active": _fo["active"], "since": _fo["since"],
                       "switches": _fo["switches"], "log": _fo["log"][-20:]},
                      fp, ensure_ascii=False)
        os.replace(tmp, FO_FILE)
        _fo["dirty"] = False
    except Exception as e:
        print("[failover] save fail:", e, flush=True)


def fo_conf_primary():
    """配置里的主源：activeSource 优先，否则是片源顺序里的第一个启用源"""
    keys = ordered_source_keys()
    if not keys:
        return ""
    act = _f.get("src_active") or ""
    if act:
        one = [k for k in keys if k == act]
        return one[0] if one else keys[0]
    return keys[0]


def fo_active():
    """自动切换后真正生效的主源（空 = 用配置主源）"""
    act = _fo.get("active") or ""
    if not act:
        return ""
    if act not in sources_cached() or src_off(act):
        return ""
    return act


def fo_primary():
    return fo_active() or fo_conf_primary()


def fo_thresh():
    return max(1, min(10, int(_f.get("fo_thresh") or 3)))


def fo_backups():
    """备源顺序：用户指定的优先；没指定就自动用其它启用源（按片源顺序）"""
    cand = [k for k in (_f.get("fo_list") or []) if k in sources_cached() and not src_off(k)]
    if not cand:
        cand = ordered_source_keys()
    seen, out = set(), []
    for k in cand:
        if k not in seen:
            seen.add(k)
            out.append(k)
    return out


def fo_candidates():
    """当前主源之后可切的目标：按备源顺序，跳过熔断中/屡次失败的"""
    cur = fo_primary()
    th = fo_thresh()
    now = time.time()
    out = []
    for k in fo_backups():
        if k == cur:
            continue
        r = _fo["fail"].get(k) or {}
        if int(r.get("n") or 0) >= th and now - float(r.get("ts") or 0) < FO_COOL:
            continue
        if src_cooling(k):
            continue
        out.append(k)
    return out


def fo_reset(silent=False):
    """回到配置里的主源"""
    with _fo["lock"]:
        was = _fo.get("active") or ""
        _fo["active"] = ""
        _fo["since"] = 0.0
        _fo["fail"] = {}
        _fo["probe_ok"] = 0
        _fo["dirty"] = True
        if was and not silent:
            _fo["log"].append({"ts": time.time(), "from": was,
                               "to": fo_conf_primary(), "why": "手动切回配置主源"})
            _fo["log"] = _fo["log"][-20:]
    if was:
        print("[failover] 切回配置主源", flush=True)
        fo_save(True)


def fo_switch(why="上游连续失败"):
    """把备源顶上来；没有可用备源时保持原样并记录"""
    cur = fo_primary()
    cands = fo_candidates()
    conf = fo_conf_primary()
    if not cands:
        with _fo["lock"]:
            _fo["log"].append({"ts": time.time(), "from": cur, "to": "", "why": why + " · 无可用备源"})
            _fo["log"] = _fo["log"][-20:]
            _fo["dirty"] = True
        print("[failover] %s 无可用备源" % (cur or "-"), flush=True)
        fo_save(True)
        return ""
    nxt = cands[0]
    with _fo["lock"]:
        _fo["active"] = "" if nxt == conf else nxt
        _fo["since"] = time.time()
        _fo["switches"] = int(_fo.get("switches") or 0) + 1
        _fo["probe_ok"] = 0
        _fo["log"].append({"ts": time.time(), "from": cur, "to": nxt, "why": why})
        _fo["log"] = _fo["log"][-20:]
        _fo["dirty"] = True
    print("[failover] 主源切换 %s -> %s (%s)" % (cur or "-", nxt, why), flush=True)
    fo_save(True)
    return nxt


def fo_note(key, ok, reason=""):
    """上报一次上游结果：只有当前主源的失败累计，达到阈值就切备源"""
    if not _f.get("fo_on", True) or not key:
        return
    key = str(key)
    if key != fo_primary():
        if ok:
            _fo["fail"].pop(key, None)
        return
    if ok:
        if _fo["fail"].pop(key, None) is not None:
            _fo["dirty"] = True
        return
    now = time.time()
    with _fo["lock"]:
        r = _fo["fail"].get(key) or {"n": 0, "ts": now}
        if now - float(r.get("ts") or 0) > FO_COOL:
            r = {"n": 0, "ts": now}
        r["n"] = int(r.get("n") or 0) + 1
        r["ts"] = now
        r["why"] = str(reason or "")[:60]
        _fo["fail"][key] = r
        cnt = r["n"]
        _fo["dirty"] = True
    if cnt >= fo_thresh():
        fo_switch(reason or "上游连续失败")


def fo_probe(force=False):
    """挂在备源上时定期探测原主源，连续 2 次正常就切回"""
    if not _f.get("fo_on", True) or not fo_active():
        return None
    now = time.time()
    if not force and now - float(_fo.get("probe_ts") or 0) < FO_PROBE_SEC:
        return None
    _fo["probe_ts"] = now
    key = fo_conf_primary()
    meta = sources_cached().get(key)
    if not meta:
        return None
    try:
        d = _upstream_json(meta, "ac=class", 8)
        ok = isinstance(d, dict) and bool(d.get("class") or d.get("list"))
    except Exception as e:
        ok = False
        print("[failover] 原主源 %s 仍不可用: %s" % (key, str(e)[:50]), flush=True)
    with _fo["lock"]:
        _fo["probe_ok"] = (int(_fo.get("probe_ok") or 0) + 1) if ok else 0
        cnt = _fo["probe_ok"]
        if cnt >= 2:
            _fo["log"].append({"ts": time.time(), "from": fo_active(),
                               "to": key, "why": "原主源已恢复 · 自动切回"})
            _fo["log"] = _fo["log"][-20:]
            _fo["active"] = ""
            _fo["since"] = 0.0
            _fo["fail"] = {}
            _fo["probe_ok"] = 0
            _fo["dirty"] = True
    if cnt >= 2:
        print("[failover] 原主源恢复，切回 %s" % key, flush=True)
        fo_save(True)
    return ok


# 搜索失败熔断：连续失败 2 次的源临时退出聚合，避免每次冷搜都白等 10 秒，到期自动恢复
_src_fail = {}
_src_fail_lock = threading.Lock()
SRC_FAIL_COOL = 180


def src_fail_note(key, ok):
    with _src_fail_lock:
        if ok:
            _src_fail.pop(key, None)
            return
        r = _src_fail.get(key) or {}
        _src_fail[key] = {"n": int(r.get("n") or 0) + 1, "ts": time.time()}


def src_cooling(key):
    with _src_fail_lock:
        r = _src_fail.get(key)
    return bool(r) and int(r.get("n") or 0) >= 2 and time.time() - float(r.get("ts") or 0) < SRC_FAIL_COOL


def _src_usable(key):
    """这条源现在能不能取数：没停用，且不在失败冷却期。
    聚合分类页 / 详情 / 搜索共用它，源一停用或连续报错就立刻从结果里消失，
    避免机顶盒里留着「点开打不开」的条目。"""
    return bool(key) and src_on(key) and not src_cooling(key)


def search_targets(base_key):
    """聚合搜索要打哪些上游：主源 + 额外源（数量受 searchLimit 限制）

    「额外源」指除主源之外的启用源，与是否已下发无关：
    机顶盒每个站点都会各自搜索，聚合只是让主源这一路的结果更全。
    """
    if not ordered_source_keys():
        return [base_key]
    if base_key != search_primary():   # 只有主源负责聚合，其它站点各搜各的，避免 N×N
        return [base_key]
    if not _f.get("search_all", True):
        return [base_key]
    # 某些源没有该片源（甚至挂掉）时不占用「额外源数量」的额度，
    # 由 merge_search 只并入前 N 个真正有结果的额外源；失败熔断中的源直接跳过
    extras = [k for k in search_extras(base_key) if not src_cooling(k)]
    lim = int(_f.get("search_limit") or 0)
    cand = extras if lim <= 0 else extras[:max(8, lim * 3)]
    return [base_key] + cand


def _search_breadth():
    """当前设置下主源这一路最多覆盖几个源（1 + 额外源数量）"""
    if not _f.get("search_all", True):
        return 1
    n = len(search_extras())
    lim = int(_f.get("search_limit") or 0)
    return 1 + (min(lim, n) if lim > 0 else n)


def _upstream_json(meta, query, timeout=20):
    if meta.get("custom"):
        return custom_fetch(meta["api"].split("/custom/", 1)[1].rstrip("?").split("?", 1)[0], query, timeout)
    url = meta["api"] + ("?" + query if query else "")
    req = urllib.request.Request(url, headers={"User-Agent": "TVBox/1.0.0"})
    raw = urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", "ignore")
    return json.loads(raw)


PY_DATA_B64 = (
    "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"
)

# ---------------- 拼音搜索（TVBOX 遥控器输入拼音缩写）----------------
# 场景：用户在 TVBOX 上输 "DX" 想搜"多喜一家人"、"SMN" 想搜"赛马娘"。
# 运行时零依赖：内嵌 GB2312 常用字→全拼表（zlib+base64），不装 pypinyin。
import zlib as _zlib

_py_map = None
def _pinyin_map():
    global _py_map
    if _py_map is None:
        m = {}
        try:
            raw = _zlib.decompress(base64.b64decode("".join(PY_DATA_B64))).decode("utf-8")
            for seg in raw.split("|"):
                if len(seg) >= 2:
                    m[seg[0]] = seg[1:]
        except Exception as e:
            print("[pinyin] load fail:", e, flush=True)
        _py_map = m
    return _py_map

def _word_pinyin(word):
    """返回 (首字母串, 全拼串)；表外汉字/符号忽略"""
    mp = _pinyin_map()
    ini, full = [], []
    for ch in str(word or ""):
        if "\u4e00" <= ch <= "\u9fff":
            py = mp.get(ch)
            if py:
                ini.append(py[0]); full.append(py)
        elif ch.isascii() and ch.isalpha():
            ini.append(ch.lower()); full.append(ch.lower())
        elif ch.isascii() and ch.isdigit():
            ini.append(ch); full.append(ch)
    return "".join(ini), "".join(full)

_py_idx = {"ts": 0.0, "data": {}, "pool": {}}   # data=回退词库(种子+历史)  pool=聚合池真实片名
_PY_IDX_TTL = 300
# 内置种子词库：两端口共享的常见剧名（来自用户实际搜索历史）。
# 缺它时某端口若没采到对应分类、历史也没搜过，拼音就展开不了（如 3035 的 SMN→赛马娘）。
_PY_SEED = ["多喜一家人", "多喜", "墨然", "斗罗", "赛马娘",
            "明明是配角却被王子宠幸了", "小羊肖恩3怪兽来袭"]

def pinyin_index():
    """构建两层拼音索引（5 分钟刷新）：
       - pool：聚合采集池里真实存在的片名（优先用，结果一定在聚合源内容里）
       - data：回退词库=内置种子 + 搜索历史中文词（pool 里没有时才用）
    返回 (pool_idx, fb_idx)。
    """
    now = time.time()
    if _py_idx["pool"] and now - _py_idx["ts"] < _PY_IDX_TTL:
        return _py_idx["pool"], _py_idx["data"]

    def build(words):
        idx = {}
        for w in words:
            ini, full = _word_pinyin(w)
            for k in (ini, full):
                k = k.lower()
                if len(k) >= 2:
                    idx.setdefault(k, set()).add(w)
        return idx

    # 回退词库：内置种子 + 搜索历史中文词
    fb_words = set(_PY_SEED)
    for w in list(_search_stats.keys()):
        if re.search(r"[\u4e00-\u9fff]", str(w)):
            fb_words.add(str(w).strip())
    fb_idx = build(fb_words)

    # 聚合池真实片名：只收采集缓存里确实存在的片名
    pool_words = set()
    try:
        with _agg["lock"]:
            pools = list(_agg["pool"].values())
        for ts, out in pools:
            if not isinstance(out, dict):
                continue
            for v in (out.get("list") or []):
                nm = str((v or {}).get("vod_name") or "").strip()
                if nm and re.search(r"[\u4e00-\u9fff]", nm):
                    pool_words.add(nm)
    except Exception:
        pass
    pool_idx = build(pool_words)

    # 用户自定义别名：alias(拼音/任意缩写) → word(中文片名)，最高优先级，进 pool_idx
    for a in (_f.get("pinyin_aliases") or []):
        al = str(a.get("alias") or "").strip().lower()
        wd = str(a.get("word") or "").strip()
        if al and wd:
            pool_idx.setdefault(al, set()).add(wd)

    _py_idx["pool"] = pool_idx
    _py_idx["data"] = fb_idx
    _py_idx["ts"] = now
    return pool_idx, fb_idx

def expand_pinyin_query(query):
    """纯字母搜索词用拼音匹配中文片名，命中则替换 wd；返回 (新query, 命中词或None)"""
    if not _f.get("pinyin_on", True):
        return query, None                      # 拼音搜索总开关关闭
    try:
        qs = urllib.parse.parse_qs(query, keep_blank_values=True)
    except Exception:
        return query, None
    wds = qs.get("wd") or qs.get("key") or []
    if not wds:
        return query, None
    wd = (wds[0] or "").strip()
    # 纯字母(可带数字)才当拼音；含中文/符号的原样搜
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9]{1,23}", wd):
        return query, None
    q = re.sub(r"[^a-z0-9]", "", wd.lower())
    if len(q) < 2:
        return query, None
    def rank(w):
        s = int((_search_stats.get(w) or {}).get("n") or 0) * 10
        ini, full = _word_pinyin(w)
        if full.lower() == q: s += 50                       # 全拼精确
        elif ini.lower() == q: s += 30                      # 首字母精确
        elif ini.startswith(q) and len(ini) > len(q): s += 40  # 前缀命中且片名更完整→优先完整片名
        s += min(len(w), 12)
        return -s

    def pick(idx):
        """精确命中 + 前缀命中一起纳入打分，取最高分那部。"""
        cands = set()
        for k, ws in idx.items():
            if k == q or k.startswith(q):
                cands |= ws
            if len(cands) > 400:
                break
        return sorted(cands, key=rank)[0] if cands else None

    pool_idx, fb_idx = pinyin_index()
    # 先采后搜：聚合池真实片名优先（结果一定在聚合源内容里），池里没有再回退种子/历史词
    best = pick(pool_idx) or pick(fb_idx)
    if not best:
        return query, None
    for key in ("wd", "key"):
        if key in qs:
            qs[key] = [best]
    newq = urllib.parse.urlencode(qs, doseq=True)
    if newq != query:
        print("[pinyin] %s -> %s" % (wd, best), flush=True)
    return newq, best


def _episode_count(v):
    """从 play_url 估算集数（取最长一条线路的 # 段数），用于搜索结果标注。"""
    try:
        blocks = str((v or {}).get("vod_play_url") or "").split("$$$")
        best = 0
        for b in blocks:
            n = len([seg for seg in b.split("#") if seg.strip()])
            if n > best:
                best = n
        return best
    except Exception:
        return 0


def _annotate_search_items(items, srcs):
    """搜索不合并：每个来源单独一条，卡片备注显示「源名 + 集数」。

    实测 FongMi/TV 的 Vod 模型里没有 vod_sub 字段（只认 vod_remarks），所以集数必须并进
    vod_remarks 才看得见；只有聚合站点时左上角角标固定是站点名（客户端行为），
    因此源名也只能写在备注里 —— 合成「🎬茅台资源 31集」一行。
    vod_name 保持原样，避免影响标题过滤与片名排序。
    """
    out = []
    for v in items:
        v = dict(v)
        k = item_src(v)
        sname = (srcs.get(k) or {}).get("name") or k or "源"
        ep = _episode_count(v)
        v["vod_remarks"] = ("%s %d集" % (sname, ep)) if ep else sname  # 卡片备注：源名+集数
        v["vod_sub"] = ("更新至%d集" % ep) if ep else ""                 # 兼容认 vod_sub 的皮肤
        out.append(v)
    return out


def merge_search(base_key, query, targets=None, limit=None, min_targets=2, cap=80,
                 timeout=10, workers=None, deadline=None):
    """主源 + 其它源并行搜索，合并成一个列表（id 带来源前缀，详情可回溯）

    targets/limit 不传时按「搜索范围」设置走；聚合采集源会显式传入自己的源组合。
    """
    # 拼音缩写搜索：DX→多喜一家人、SMN→赛马娘、duoxi→多喜一家人
    try:
        query, _py_hit = expand_pinyin_query(query)
    except Exception:
        _py_hit = None
    targets = list(targets) if targets is not None else search_targets(base_key)
    # 停用源不进入搜索范围（手动停用 / 自动停用 / LunaTV 停用都算）
    targets = [k for k in targets if src_on(k)]
    srcs = sources_cached()
    if not targets or len(targets) < min_targets:
        return None
    # 搜索词：上游多把关键词拆词做模糊匹配（搜"多喜一家人"返回"我家的熊孩子"等一堆不相关剧）。
    # 这里要求片名含完整搜索词、或搜索词含完整片名（片名≥2字），否则判定不相关直接剔除。
    try:
        _wd = re.sub(r"\s+", "", urllib.parse.parse_qs(str(query or "")).get("wd", [""])[0]).lower()
    except Exception:
        _wd = ""
    def _relevant(v):
        if not _wd:
            return True                      # 无搜索词（分类浏览）不过滤
        nm = re.sub(r"\s+", "", str(v.get("vod_name") or "")).lower()
        if not nm:
            return True                      # 没片名的别误杀，交给上层
        return (_wd in nm) or (len(nm) >= 2 and nm in _wd)
    t0 = time.time()

    def one(k):
        meta = srcs.get(k)
        if not meta:
            return k, None
        try:
            d = _upstream_json(meta, query, timeout)
            src_fail_note(k, isinstance(d, dict))
            fo_note(k, isinstance(d, dict), "搜索无有效返回")
            return k, d
        except Exception as e:
            src_fail_note(k, False)
            fo_note(k, False, "搜索超时/失败")
            print("[search] %s fail: %s" % (k, str(e)[:60]), flush=True)
            return k, None

    nw = workers or min(6, max(2, len(targets)))
    ex = ThreadPoolExecutor(max_workers=min(len(targets), nw))
    order = {k: i for i, k in enumerate(targets)}
    parts = []
    try:
        futs = [ex.submit(one, k) for k in targets]
        if deadline:
            # 聚合源有硬性等待上限：到点先返回已经拿到的结果，慢源让它在后台自己跑完
            try:
                for fu in as_completed(futs, timeout=deadline):
                    parts.append(fu.result())
            except Exception:
                pass
        else:
            parts = [fu.result() for fu in as_completed(futs)]
    finally:
        ex.shutdown(wait=False)
    parts.sort(key=lambda x: order.get(x[0], 999))
    items, seen, hit = [], {}, 0
    lim = int(_f.get("search_limit") or 0) if limit is None else int(limit)     # 0 = 不限
    extra_used, used = 0, []
    for k, d in parts:
        if not isinstance(d, dict):
            continue
        if src_off(k):          # 停用源（含缓存里残留的）不并入搜索结果
            continue
        added = 0
        for v in (d.get("list") or []):
            if not isinstance(v, dict):
                continue
            if bad_cat_item(v.get("type_name") or ""):
                bump("cat", 1)
                continue
            # 搜索结果同样走三层：分类 / 标题 / 简介演员等详情字段，任一命中即剔除
            if bad_video(v, deep=True):
                bump("title", 1)
                continue
            if not _relevant(v):             # 片名与搜索词无关（上游拆词模糊匹配）→ 不显示
                continue
            nm = re.sub(r"\s+", "", str(v.get("vod_name") or "")) or str(v.get("vod_id"))
            if seen.get(nm, 0) >= SEARCH_MAX_PER_NAME:
                continue
            if len(items) >= cap:      # 结果太多反而难翻，够用就行
                break
            seen[nm] = seen.get(nm, 0) + 1
            v["vod_id"] = _agg_id_pack(k, v.get("vod_id"))
            proxify_item(v, (srcs.get(k) or {}).get("api") or "", k)
            items.append(v)
            hit += 1
            added += 1
        if k != base_key and added:
            extra_used += 1
            used.append(k)
        # 额度按「真正有结果的额外源」算：前 N 个有结果的源并进来，后面即使是活的也不再并入
        if lim > 0 and extra_used >= lim:
            break
    # 搜索结果排序：标题与搜索词完全相等 > 以搜索词开头/包含 > 其它。
    # 不相关片已在收集时剔除，这里只负责把最精确的排在前面。
    if _wd:
        def _rank(v):
            nm = re.sub(r"\s+", "", str(v.get("vod_name") or "")).lower()
            if nm == _wd:
                return 0
            if nm.startswith(_wd):
                return 1
            if _wd in nm:
                return 2
            return 3
        items.sort(key=_rank)      # 稳定排序：同档内保留原来的源优先级顺序
    # 搜索结果合并开关：
    #   True  = 同剧多源合并成一条（vod_play_from/url 用 $$$ 拼接全线路），静态按直链优先排序；
    #   False = 每个来源单独一条（默认）。用户实测聚合后只显示某一个源的集数（29/30），
    #           更新到 31 集的源被合并/线路截断挤掉；单独成条才能看到最全的那个源。
    # 搜索阶段不逐条测速（会拖慢 30+ 源并发），真正的测速排序在详情接口做。
    if _f.get("search_merge", False):
        items = _merge_items(items, do_probe=False)
    else:
        items = _annotate_search_items(items, srcs)
    out = {"code": 1, "msg": "data list", "page": 1, "pagecount": 1,
           "limit": len(items), "total": len(items), "list": items,
           "dedupe": dict(_LAST_DEDUPE)}
    print("[search] %s -> %d sources, %d items (merged), %.2fs (extra used: %s)"
          % ("+".join(targets), len(targets), len(items), time.time() - t0,
             "+".join(used) if used else "-"), flush=True)
    return out


def merge_detail(query, ids_raw, timeout=25):
    """详情请求里带来源前缀时，按来源拆开分别取，再合并回一个列表

    同剧多源现在合并成一条：vod_play_from/url 用 $$$ 拼接全部线路，
    按 直链优先+测速 排序，TVBox 点开即可切换，最优线路排第一。
    """
    srcs = sources_cached()
    qs = urllib.parse.parse_qs(query)
    ac = (qs.get("ac") or ["detail"])[0] or "detail"
    # 展开复合 id（搜索结果合并后的多条源）
    tokens = []
    for tok in str(ids_raw).split(","):
        tok = tok.strip()
        if not tok:
            continue
        multi = _agg_id_unpack_multi(tok)
        tokens.extend(multi if multi else [tok])
    groups, order = {}, []
    for token in tokens:
        k, vid = _agg_id_unpack(token)
        if not k:
            continue
        if not _src_usable(k):          # 停用源 / 连续报错冷却中：不再提供详情，免得点开转圈
            continue
        groups.setdefault(k, []).append(vid)
        order.append(k)

    def one(k):
        meta = srcs.get(k)
        if not meta:
            return k, None
        ids = ",".join(groups[k])
        q = "ac=" + urllib.parse.quote(ac) + "&ids=" + urllib.parse.quote(ids, safe=",")
        try:
            return k, _upstream_json(meta, q, timeout)
        except Exception as e:
            print("[detail] %s fail: %s" % (k, str(e)[:60]), flush=True)
            return k, None

    with ThreadPoolExecutor(max_workers=min(6, max(2, len(groups)))) as ex:
        parts = list(ex.map(one, list(groups.keys())))
    items = []
    for k, d in parts:
        if not isinstance(d, dict):
            continue
        for v in (d.get("list") or []):
            if not isinstance(v, dict):
                continue
            if bad_cat_item(v.get("type_name") or ""):
                bump("cat", 1)
                continue
            # 详情接口：分类 / 标题 / 简介 / 演员 / 导演 / 地区 / 备注，任一命中即剔除
            if bad_video(v, deep=True):
                bump("title", 1)
                continue
            v["vod_id"] = _agg_id_pack(k, v.get("vod_id"))
            proxify_item(v, (srcs.get(k) or {}).get("api") or "", k)
            items.append(v)
    # 同剧多源合并成一条，线路按 直链优先+测速 排序（详情是真正播放入口，值得探测）
    items = _merge_items(items, do_probe=True)
    print("[detail] %d groups -> %d items (merged)" % (len(groups), len(items)), flush=True)
    return {"code": 1, "msg": "data list", "page": 1, "pagecount": 1,
            "limit": len(items), "total": len(items), "list": items,
            "dedupe": dict(_LAST_DEDUPE)}


# ---------------- 自建聚合采集源（一个 CMS 接口聚合全部源） ----------------
# LunaTV / TVBox 把 http://NAS:3032/agg 当成一个普通苹果 CMS 源即可：
# 搜索走全部源、详情按 id 前缀回溯上游、分类浏览按「电影/电视剧/动漫…」跨源合并。
AGG_FILE = os.path.join(CACHE_DIR, "aggcats.json")
AGG_POOL_TTL = 600          # 分类页合并结果缓存
AGG_SUB_SRC_MAX = 12        # 每个细分类最多挂多少个源（按源顺序取前 N）
AGG_CAT_TTL = 1800          # 分类树缓存
AGG_CAP_PER_NAME = 12       # 分类页同名收集多个源（上限），随后合并成一条：一部剧只显示一条但含全部线路
AGG_SCHEMA = 2              # 2 = 两级分类（大分类 + 细分类）+ 条件筛选
_agg = {"cats": [], "ids": {}, "map": {}, "top": set(), "ts": 0.0,
        "pool": {}, "empty": {}, "lock": threading.Lock()}


def _agg_norm(s):
    """分类名归一：去掉图标、空格与标点，让各站的「电影」「🎬电影」能对上"""
    s = str(s or "")
    s = re.sub(r"[\U0001F000-\U0001FAFF\u2190-\u2BFF\u2600-\u27BF\uFE0F\u200d]", "", s)
    s = re.sub(r"[\s\-_/|·,，、。()（）\[\]【】]+", "", s)
    return (s or str(s or "")).strip().lower()


def item_src(v):
    """条目来源 key：聚合/搜索结果里的 vod_id（b64 编码或旧版明文前缀）
    复合 id（同剧多源合并）取第一个来源做停启用判断——源全停才下架。"""
    vid = (v or {}).get("vod_id")
    multi = _agg_id_unpack_multi(vid)
    if multi:
        k, _ = _agg_id_unpack(multi[0])
        return k
    k, _ = _agg_id_unpack(vid)
    return k


def agg_map_on(tid):
    """某个分类下仍然启用的源映射（停用源一律不参与采集）"""
    return {k: v for k, v in (_agg["map"].get(str(tid)) or {}).items() if src_on(k)}


def agg_src_prune(rebuild=True):
    """源启停后立刻生效：把停用源从分类映射、分类树与结果缓存里摘掉，并后台重建树"""
    dropped = 0
    dead = set()                         # 源全停用 → 分类直接下架
    for _tid, mp in list(_agg["map"].items()):
        if not isinstance(mp, dict):
            continue
        before = len(mp)
        for k in list(mp.keys()):
            if not src_on(k):
                mp.pop(k, None)
                dropped += 1
        if before and not mp:            # 该分类的源全停用了：映射整条删掉
            _agg["map"].pop(_tid, None)
            dead.add(_tid)
    with _agg["lock"]:
        _agg["pool"].clear()
        if dead:
            _agg["cats"] = [c for c in _agg["cats"] if str(c.get("type_id")) not in dead]
            _agg["top"] = {str(c["type_id"]) for c in _agg["cats"] if not c.get("type_pid")}
    if dropped:
        print("[agg] 源启停：从分类映射摘除 %d 处，分类缓存立即失效" % dropped, flush=True)
        agg_ids_save()
        if rebuild:
            threading.Thread(target=_agg_rebuild_later, daemon=True).start()
    return dropped


def _agg_rebuild_later(delay=6):
    """等一会儿（避开当前的机顶盒请求）再重建分类树，把停用源彻底清出去"""
    try:
        time.sleep(delay)
        agg_build(force=True)
    except Exception as e:
        print("[agg] 后台重建失败: %s" % str(e)[:60], flush=True)



def agg_ids_load():
    try:
        with open(AGG_FILE, encoding="utf-8") as fp:
            d = json.load(fp)
        _agg["ids"] = {str(k): int(v) for k, v in (d.get("ids") or {}).items()}
        _agg["cats"] = [c for c in (d.get("cats") or []) if isinstance(c, dict)]
        _agg["map"] = {str(k): v for k, v in (d.get("map") or {}).items() if isinstance(v, dict)}
        _agg["ts"] = float(d.get("ts") or 0)
        _agg["top"] = {str(c["type_id"]) for c in _agg["cats"]
                       if c.get("type_id") is not None and not c.get("type_pid")}
        if int(d.get("v") or 0) != AGG_SCHEMA:
            _agg["ts"] = 0          # 结构升级过，下次请求自动重建
        print("[agg] 分类缓存载入 %d 类" % len(_agg["cats"]), flush=True)
    except Exception:
        pass


def agg_ids_save():
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        tmp = AGG_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fp:
            json.dump({"v": AGG_SCHEMA, "ids": _agg["ids"], "cats": _agg["cats"],
                       "map": _agg["map"], "ts": _agg["ts"]}, fp, ensure_ascii=False)
        os.replace(tmp, AGG_FILE)
    except Exception as e:
        print("[agg] 分类缓存保存失败:", e, flush=True)


def _agg_tid(name):
    """同一个分类名永远拿到同一个 type_id，客户端收藏/分类不会错位"""
    ids = _agg["ids"]
    if name in ids:
        return ids[name]
    used = set(ids.values())
    tid = 1000 + (int(hashlib.md5(name.encode("utf-8")).hexdigest()[:6], 16) % 8000)
    while tid in used:
        tid = 1000 + ((tid - 1000 + 13) % 8000)
    ids[name] = tid
    return tid


def agg_browse_keys():
    keys = ordered_source_keys("agg")
    if not keys:
        return []
    prim = fo_primary() or search_primary()
    keys = ([prim] if prim in keys else []) + [k for k in keys if k != prim]
    return keys[:max(1, int(_f.get("agg_browse") or 8))]


def agg_search_keys():
    keys = ordered_source_keys("agg")
    if not keys:
        return []
    prim = fo_primary() or search_primary()
    keys = ([prim] if prim in keys else []) + [k for k in keys if k != prim]
    lim = int(_f.get("agg_search") or 0)
    keys = keys if lim <= 0 else keys[:1 + lim]
    # 连续失败冷却中的源不参与，避免每次都等它超时（主源除外）
    return [k for i, k in enumerate(keys) if i == 0 or not src_cooling(k)]


AGG_ORDER = ["电影", "电视剧", "综艺", "动漫", "纪录片", "短剧", "体育"]
# 一级分类：只有这些名字算「大分类」入口
AGG_ALIAS = {
    "电影": ["电影", "电影片", "影片", "电影频道", "高清电影", "4K电影", "邵氏电影", "预告片", "影视解说"],
    "电视剧": ["电视剧", "连续剧", "剧集", "电视连续剧"],
    "综艺": ["综艺", "综艺片", "娱乐", "综艺节目", "演唱会"],
    "动漫": ["动漫", "动画", "动画片", "动漫片", "二次元"],
    "纪录片": ["纪录片", "记录片", "记录"],
    "短剧": ["短剧", "微短剧", "爽文短剧", "竖屏短剧", "AI短剧", "AI漫剧", "短剧大全"],
    "体育": ["体育", "体育赛事", "赛事"],
}
AGG_GROUP_OF = {alias: g for g, names in AGG_ALIAS.items() for alias in map(_agg_norm, names)}
# 二级分类：多数站用 type_pid 挂在父类下；少数站（百度云/红牛）是扁平结构，按名字归组
AGG_SUB_ALIAS = {
    "电影": ["动作片", "喜剧片", "爱情片", "科幻片", "恐怖片", "剧情片", "战争片", "惊悚片",
             "悬疑片", "犯罪片", "古装片", "历史片", "冒险片", "奇幻片", "武侠片", "枪战片",
             "灾难片", "伦理片", "家庭片", "同性片", "歌舞片", "西部片", "喜剧", "动作", "科幻"],
    "电视剧": ["国产剧", "大陆剧", "内地剧", "香港剧", "港澳剧", "港剧", "台湾剧", "台剧",
              "韩国剧", "韩剧", "日剧", "日本剧", "欧美剧", "海外剧", "美剧", "英剧", "泰剧",
              "其他剧", "其它剧", "港台剧"],
    "综艺": ["大陆综艺", "国内综艺", "港台综艺", "日韩综艺", "欧美综艺", "韩国综艺",
             "日本综艺", "台湾综艺", "香港综艺"],
    "动漫": ["国产动漫", "日韩动漫", "欧美动漫", "港台动漫", "海外动漫", "有声动漫",
             "日本动漫", "韩国动漫", "国漫", "动漫电影", "动画电影", "漫剧"],
    "短剧": ["反转爽剧", "古装仙侠", "脑洞悬疑", "现代都市", "女频恋爱", "年代穿越",
             "都市脑洞", "战神赘婿", "逆袭", "AI漫剧"],
    "体育": ["篮球", "足球", "斯诺克", "台球", "网球", "其他赛事", "NBA", "CBA", "英超", "西甲"],
}
AGG_SUB_OF = {alias: g for g, names in AGG_SUB_ALIAS.items() for alias in map(_agg_norm, names)}
# 同一个细分类在各站叫法不一，统一成一个名字
SUB_CANON = {
    "韩国剧": "韩剧", "韩国电视剧": "韩剧",
    "香港剧": "港剧", "港澳剧": "港剧", "香港电视剧": "港剧",
    "台湾剧": "台剧", "台湾电视剧": "台剧",
    "大陆剧": "国产剧", "内地剧": "国产剧", "国产电视剧": "国产剧",
    "日本剧": "日剧", "海外剧": "欧美剧", "美剧": "欧美剧", "英剧": "欧美剧", "美国剧": "欧美剧",
    "泰国剧": "泰剧", "记录片": "纪录片",
    "喜剧": "喜剧片", "动作": "动作片", "科幻": "科幻片", "家庭篇": "家庭片",
    "动漫电影": "动画电影",
    # 短剧的细分类各站叫法不一：带「短剧」前缀的、爽文类统一收进来
    "爽文短剧": "反转爽剧", "短剧年代穿越": "年代穿越", "短剧古装仙侠": "古装仙侠",
    "短剧反转爽剧": "反转爽剧", "短剧女频恋爱": "女频恋爱", "短剧成长逆袭": "成长逆袭",
    "短剧脑洞悬疑": "脑洞悬疑", "短剧现代都市": "现代都市",
    # 同义/近义细分类合并，避免一个分类出现三四条
    "马泰剧": "泰剧", "港台剧": "港剧", "中国动漫": "国产动漫",
    "反转爽文": "反转爽剧", "穿越年代": "年代穿越", "重生民国": "年代穿越",
    "言情总裁": "女频恋爱", "女恋总裁": "女频恋爱", "现代言情": "女频恋爱",
    "闪婚离婚": "女频恋爱",
}
AGG_SUB_BAD = {"全部", "更多", "最新", "热门", "推荐", "其它", "其他", "未知", "无",
               "专题", "排行", "全部影片", "全部视频", "未分类", "默认"}

# ---- 细分类归属校验：修正「同一部剧因各源标注不一致而出现在多个互斥细分类」----
# 各上游源对同一部剧的产地/类型标注常常互相矛盾（如同一部剧 A 源标内地、B 源标台湾），
# 聚合时按各源原始 tid 采集，就会让这部剧同时出现在「国产剧」和「台湾剧」等互斥分类里。
# 校验规则：用影片自带 vod_class 判断——只有「明确标注了互斥类别、且完全不含本类关键词」
# 时才剔除；标签为空或不含任何可判定关键词的一律保留，宁可漏纠也不误伤。
# 地区词：命中不同地区的标签视为互斥（一部剧通常只有一个产地）
_SUB_REGION = {
    "大陆": ("国产", "内地", "大陆", "中国大陆", "国产剧", "内地剧", "大陆剧"),
    "香港": ("香港", "港剧", "中国香港", "香港剧"),
    "台湾": ("台湾", "台剧", "中国台湾", "台湾剧"),
    "韩国": ("韩国", "韩剧", "韩国剧"),
    "日本": ("日本", "日剧", "日本剧", "日韩"),
    "欧美": ("欧美", "美国", "英国", "法国", "欧洲", "美剧", "英剧", "欧美剧"),
    "泰国": ("泰国", "泰剧"),
}
# 细分类名 -> 它代表的地区 key（None 表示非地区类，不做地区校验）
_SUB_REGION_OF = {
    "国产剧": "大陆", "内地剧": "大陆", "大陆剧": "大陆",
    "香港剧": "香港", "港剧": "香港", "港澳剧": "香港",
    "台湾剧": "台湾", "台剧": "台湾",
    "韩剧": "韩国", "韩国剧": "韩国",
    "日剧": "日本", "日本剧": "日本",
    "欧美剧": "欧美", "美剧": "欧美", "英剧": "欧美", "海外剧": "欧美",
    "泰剧": "泰国",
    "大陆综艺": "大陆", "国内综艺": "大陆",
    "港台综艺": "香港", "香港综艺": "香港", "台湾综艺": "台湾",
    "日韩综艺": "日本", "韩国综艺": "韩国", "日本综艺": "日本",
    "欧美综艺": "欧美",
    "国产动漫": "大陆", "中国动漫": "大陆",
    "日韩动漫": "日本", "日本动漫": "日本", "韩国动漫": "韩国",
    "欧美动漫": "欧美", "海外动漫": "欧美",
    "港台动漫": "香港", "香港动漫": "香港", "台湾动漫": "台湾",
}


def _agg_sub_belongs(v, sub_name):
    """影片是否「看起来属于」这个细分类。仅做保守纠偏，证据不足一律放行。
    sub_name: 聚合细分类名（如 国产剧/台湾剧）。返回 True=保留, False=剔除。"""
    want = _SUB_REGION_OF.get(str(sub_name or "").strip())
    if not want:
        return True                      # 非地区类（动作片/喜剧片等）不做地区校验
    vc = str((v or {}).get("vod_class") or "")
    if not vc:
        return True                      # 无标签：无从判断，放行
    low = vc.lower()
    # 本类关键词命中任一 → 认定属于本类，直接保留
    for w in _SUB_REGION[want]:
        if w.lower() in low:
            return True
    # 本类关键词没命中，但明确命中了「别的地区」→ 判定错分，剔除
    for other, words in _SUB_REGION.items():
        if other == want:
            continue
        for w in words:
            if w.lower() in low:
                return False
    return True                          # 标签里没有任何地区词（纯类型标签）→ 放行


# 大分类类型互斥：某源的子类挂错（如「电影」下混入剧集/动漫）时剔除。
# 同样只在「标签明确属于另一个互斥大类、且完全不含本类关键词」时剔除。
_SUB_KIND_OF = {
    "电影": "电影", "电视剧": "剧", "综艺": "综艺", "动漫": "动漫",
    "纪录片": "纪录片", "短剧": "短剧", "体育": "体育",
}
_SUB_KIND_WORDS = {
    "电影": ("电影", "影片", "剧场版"),
    "剧": ("电视剧", "国产剧", "韩剧", "日剧", "美剧", "欧美剧", "港剧", "台剧", "连续剧", "剧集"),
    "综艺": ("综艺", "真人秀", "脱口秀", "选秀"),
    "动漫": ("动漫", "动画", "动画片", "漫剧", "二次元"),
    "纪录片": ("纪录片", "记录片"),
    "短剧": ("短剧", "微短剧", "爽剧"),
    "体育": ("体育", "赛事", "篮球", "足球", "nba", "cba", "斯诺克", "网球"),
}


def _agg_top_belongs(v, top_name):
    """大分类归属校验：仅当影片标签明确指向另一个互斥大类时才剔除。
    电影 与 剧/综艺/动漫/纪录片/短剧/体育 互斥；动漫电影同时属于电影+动漫，特殊放行。"""
    kind = _SUB_KIND_OF.get(str(top_name or "").strip())
    if not kind:
        return True
    vc = str((v or {}).get("vod_class") or "")
    if not vc:
        return True
    low = vc.lower()
    # 本类关键词命中 → 保留
    for w in _SUB_KIND_WORDS.get(kind, ()):
        if w.lower() in low:
            return True
    # 动漫电影：既是电影也是动漫，两边都放行，避免误伤
    if ("动漫" in low or "动画" in low) and kind == "动漫":
        return True
    # 明确命中其他互斥大类的关键词 → 剔除
    for k, words in _SUB_KIND_WORDS.items():
        if k == kind:
            continue
        for w in words:
            if w.lower() in low:
                return False
    return True
# 条件筛选
AGG_AREAS = ["大陆", "香港", "台湾", "美国", "韩国", "日本", "泰国", "英国", "法国", "印度"]
AGG_LANGS = ["国语", "粤语", "英语", "韩语", "日语", "泰语"]
AGG_YEARS = [str(y) for y in range(time.localtime().tm_year, time.localtime().tm_year - 11, -1)]


def _agg_root_group(c, byid):
    """向上找最近的可归组祖先（最多 3 层），找不到返回 None"""
    pid = str(c.get("type_pid") or 0)
    depth = 0
    while pid and pid not in ("0", "", "-1", "None", "none") and depth < 3:
        p = byid.get(pid)
        if not p:
            return None
        g = AGG_GROUP_OF.get(_agg_norm(p.get("type_name")))
        if g:
            return g
        pid = str(p.get("type_pid") or 0)
        depth += 1
    return None


AGG_SUB_ADULT = ("伦理", "里番", "黄漫", "无码", "有码", "中字", "中文字幕", "激情", "情色", "色情",
                 "成人", "三级", "自拍", "偷拍", "探花", "传媒", "主播", "人妻", "熟女", "少妇",
                 "乱伦", "调教", "换脸", "吃瓜", "黑料", "写真", "套图", "福利", "约炮", "裸",
                 "AV", "SM", "TS", "VR", "写真", "视频区", "理论片", "擦边", "重口", "巨乳",
                 "丝袜", "美腿", "学生", "萝莉", "同人动漫", "剧情故事")

# 全分类实例（GUARD_OPEN=1，3035 那套）：屏蔽全部关闭，聚合树保留全部细分类
# （含成人/福利类，按原站归属挂在电影/动漫/电视剧下，不单独建「成人」大分类）
OPEN_MODE = str(os.environ.get("GUARD_OPEN", "") or os.environ.get("GUARD_ADULT", "")).strip().lower() \
    in ("1", "true", "yes", "on")
ADULT_MODE = OPEN_MODE      # 兼容旧变量名


def _agg_is_adult(name):
    """分类名是否属于成人类（只看名字里有没有成人关键词）"""
    up = str(name or "").upper()
    return any(w.upper() in up for w in AGG_SUB_ADULT)


def _agg_filtering():
    """本实例当前是否真的在做屏蔽：总开关 + 分类屏蔽都开。
    不再用 OPEN_MODE 写死——3035 打开屏蔽后要与 3032 同规则生效。"""
    return bool(_f.get("filter_on", True)) and bool(_f.get("cats_on", True))


# 细分类名前缀（「动漫-黄漫」这类），全分类实例里剥掉，避免分类栏出现重复前缀
AGG_NAME_PREFIX = re.compile(r"^(动漫|电影|电视剧|短剧|综艺|纪录片|动作|喜剧)\s*[-·_/|]\s*(.+)$")


def _agg_sub_ok(name, grp):
    nm = str(name or "")
    if not nm or nm in AGG_SUB_BAD:
        return False
    if _agg_norm(nm) == _agg_norm(grp):
        return False
    if _agg_norm(nm) in AGG_GROUP_OF:
        return False
    # 全分类实例（3035）只在「没开屏蔽」时放宽长度；一旦打开屏蔽就按过滤实例收紧
    _lim = 14 if (OPEN_MODE and not _agg_filtering()) else 8
    if len(nm) < 2 or len(nm) > _lim:
        return False
    if re.fullmatch(r"[\d\-\s\.]+", nm):
        return False
    # 成人/灌水类细分类不进分类栏；是否剔除跟随本实例的屏蔽开关，
    # 不再由 OPEN_MODE 写死（3035 打开「分类屏蔽」后同样剔除）
    up = nm.upper()
    if _agg_filtering() and any(w.upper() in up for w in AGG_SUB_ADULT):
        return False
    return True


# ---------------- 未成年保护词库（GitHub 开源词库 + 自动更新） ----------------
# 3032 / 3035 主要给未成年在手机、电脑、电视上看，手工词库难免有漏。
# 这里订阅 GitHub 开源词库 konsheng/Sensitive-lexicon 的「全部」词表文件。
# 用户定规则（2026-12-09）：绝不让 TVBOX 有任何疏漏 —— 仓库 Vocabulary/ 下 17 个词库
# 全部拉进来参与过滤（原先只取色情/色情类型/暴恐/涉枪涉爆四类）。宁可多拦，误伤靠
# 「人工放行词」白名单兜底。编译成一份只读词表参与「分类 / 标题 / 详情」三层过滤：
#   · 词表存 cache 目录（lex/words.json + lex/meta.json），不写进 config.json：
#     既能整体重下，也不会污染手工词库（word_sync 只搬 categories/titles）
#   · 后台线程按间隔抽查，上游内容 sha 变了才重建词表并刷新分类树/缓存
#   · 管理页能看到版本（内容 sha 前 10 位）、生效词数、更新时间、下次检查、各来源状态
LEX_DIR = os.path.join(CACHE_DIR, "lex")
LEX_WORDS_FILE = os.path.join(LEX_DIR, "words.json")
LEX_META_FILE = os.path.join(LEX_DIR, "meta.json")
LEX_REPO = "konsheng/Sensitive-lexicon"
LEX_BRANCH = "main"
LEX_TIMEOUT = 12
LEX_BOOT_DELAY = 45           # 启动先让聚合建树，稍后再检查词库
# 全部 17 个词库文件（用户要求：绝不让 TVBOX 有任何疏漏）
LEX_SOURCES = [
    {"id": "porn", "name": "色情词库", "file": "色情词库.txt"},
    {"id": "ptype", "name": "色情类型", "file": "色情类型.txt"},
    {"id": "viol", "name": "暴恐词库", "file": "暴恐词库.txt"},
    {"id": "gun", "name": "涉枪涉爆", "file": "涉枪涉爆.txt"},
    {"id": "covid", "name": "COVID-19", "file": "COVID-19词库.txt"},
    {"id": "gfw", "name": "GFW补充", "file": "GFW补充词库.txt", "scope": "site"},
    {"id": "other", "name": "其他词库", "file": "其他词库.txt"},
    {"id": "reaction", "name": "反动词库", "file": "反动词库.txt"},
    {"id": "ad", "name": "广告类型", "file": "广告类型.txt"},
    {"id": "political", "name": "政治类型", "file": "政治类型.txt"},
    {"id": "thought", "name": "新思想启蒙", "file": "新思想启蒙.txt"},
    {"id": "people", "name": "民生词库", "file": "民生词库.txt"},
    {"id": "netease", "name": "网易前端过滤", "file": "网易前端过滤敏感词库.txt", "scope": "site"},
    {"id": "supp", "name": "补充词库", "file": "补充词库.txt"},
    {"id": "corrupt", "name": "贪腐词库", "file": "贪腐词库.txt"},
    {"id": "tencent", "name": "零时-Tencent", "file": "零时-Tencent.txt", "scope": "site"},
    {"id": "url", "name": "非法网址", "file": "非法网址.txt", "scope": "site"},
]
# 容易误伤正常影视剧的词：默认不参与标题 / 详情匹配（分类名匹配仍用全量词表）
LEX_SKIP = {"按摩", "偷拍", "自拍", "写真", "丝袜", "大波"}
# scope=site 的泛化大字库：只参与站点名/网址深过滤，不参与剧名、分类、搜索词匹配
LEX_SITE_IDS = {x["id"] for x in LEX_SOURCES if x.get("scope") == "site"}


def _lex_site_words(src_words):
    """从 srcWords 映射里挑出泛化大字库的词（小写）"""
    return {str(w).strip().lower()
            for sid in LEX_SITE_IDS
            for w in ((src_words or {}).get(sid) or [])
            if str(w).strip()}
# /agg 请求日志（排查 TVBOX 实际发的请求用）：最近 60 条，/api/reqlog 查看
_reqlog = collections.deque(maxlen=60)


def _req_note(path, ua=""):
    try:
        _reqlog.append({"t": time.time(), "p": str(path)[:200], "ua": str(ua)[:40]})
    except Exception:
        pass

_lex = {"raw": [], "words": [], "re": None, "re_cat": None, "re_title": None, "skipped": 0,
        "meta": {}, "running": False, "log": [], "lock": threading.Lock()}


def lex_log(text):
    with _lex["lock"]:
        _lex["log"] = (_lex["log"] + [{"t": time.time(), "text": str(text)[:180]}])[-20:]
    print("[lex] %s" % text, flush=True)


def lex_urls(fn):
    """上游地址：官方 raw 优先，其次几个常用加速镜像（国内直连 raw 经常断）"""
    q = urllib.parse.quote(fn)
    raw = "https://raw.githubusercontent.com/%s/%s/Vocabulary/%s" % (LEX_REPO, LEX_BRANCH, q)
    out = [raw]
    for m in ("https://ghfast.top/", "https://gh-proxy.com/", "https://ghproxy.net/"):
        out.append(m + raw)
    out.append("https://cdn.jsdelivr.net/gh/%s@%s/Vocabulary/%s" % (LEX_REPO, LEX_BRANCH, q))
    out.append("https://raw.gitmirror.com/%s/%s/Vocabulary/%s" % (LEX_REPO, LEX_BRANCH, q))
    return out


def lex_fetch(fn):
    """取一个词库文件：多个镜像并发抢占，谁先返回有效内容就用谁。

    以前是逐个镜像串行试，国内直连 raw 常常卡满 25s 才失败，
    6 个镜像 × 13 个文件会把一次全量更新拖到半小时（用户 NAS 弱、还要顾电视端）。
    并发抢占用总耗时≈最慢成功的那个镜像，实测全量 17 类 20~40s。
    """
    urls = lex_urls(fn)

    def one(u):
        req = urllib.request.Request(u, headers={
            "User-Agent": "tvbox-guard/%s" % ADMIN_VER, "Accept-Encoding": "identity"})
        with urllib.request.urlopen(req, timeout=LEX_TIMEOUT) as r:
            b = r.read()
        if len(b) < 64:
            raise IOError("内容太短(%d)" % len(b))
        t = b.decode("utf-8", "ignore")
        if "<html" in t[:300].lower():
            raise IOError("返回的是网页，不是词库")
        return t

    last = None
    ex = ThreadPoolExecutor(max_workers=len(urls))
    futs = [ex.submit(one, u) for u in urls]
    try:
        for fu in as_completed(futs, timeout=LEX_TIMEOUT + 3):
            try:
                return fu.result()
            except Exception as e:
                last = e
    except Exception as e:
        last = last or e
    finally:
        ex.shutdown(wait=False)
    raise IOError(str(last)[:80] if last else "没有可用地址")


class _Hit:
    """兼容 re.Match 的最小对象，供 finditer 调用方 .group(0) 使用。"""
    __slots__ = ("_w",)
    def __init__(self, w):
        self._w = w
    def group(self, n=0):
        return self._w


class WordMatcher:
    """大规模词表的高效匹配器：Aho-Corasick 自动机（纯 Python，零依赖）。

    不用单个大正则（5万词会编译超时/内存爆炸），也不逐长度切片（长文本 O(n·桶数) 太慢）。
    AC 自动机建树 ~3s/内存~50MB（后台一次），匹配 O(文本长)：实测单次 0.37ms，电视端无感。
      - 中文/长词：AC 多模式匹配（子串）
      - 纯 ASCII ≤3 词：单独按 [a-z0-9] 词边界匹配，避免 av 命中 have/brave
    """
    __slots__ = ("goto", "fail", "out", "ascii_short", "n", "endmap")
    def __init__(self, words):
        goto = [{}]
        fail = [0]
        out = [False]
        endmap = {}                              # 终止节点 -> 该节点结尾的词列表
        ascii_short = []
        for w in words:
            lw = str(w or "").strip().lower()
            if not lw or len(lw) < 2:
                continue
            if lw.isascii() and len(lw) <= 3:
                ascii_short.append(lw)          # 短英文走词边界，不进 AC
                continue
            nd = 0
            for ch in lw:
                nx = goto[nd].get(ch)
                if nx is None:
                    nx = len(goto)
                    goto[nd][ch] = nx
                    goto.append({}); fail.append(0); out.append(False)
                nd = nx
            out[nd] = True
            endmap.setdefault(nd, []).append(lw)
        # BFS 构建 fail 指针 + 输出继承
        q = collections.deque()
        for _ch, nd in goto[0].items():
            fail[nd] = 0
            q.append(nd)
        while q:
            r = q.popleft()
            for ch, u in goto[r].items():
                f = fail[r]
                while f and ch not in goto[f]:
                    f = fail[f]
                nx = goto[f].get(ch)
                fail[u] = nx if (nx is not None and nx != u) else 0
                if out[fail[u]]:
                    out[u] = True
                q.append(u)
        self.goto, self.fail, self.out = goto, fail, out
        self.ascii_short = ascii_short
        self.endmap = endmap
        self.n = sum(len(v) for v in endmap.values()) + len(ascii_short)  # 词数（展示用）

    def search(self, text):
        s = str(text or "").lower()
        if not s:
            return False
        goto, fail, out = self.goto, self.fail, self.out
        nd = 0
        for ch in s:
            while nd and ch not in goto[nd]:
                nd = fail[nd]
            nx = goto[nd].get(ch)
            nd = nx if nx is not None else 0
            if out[nd]:
                return True
        if self.ascii_short:
            for w in self.ascii_short:
                if re.search(r"(?<![a-z0-9])" + re.escape(w) + r"(?![a-z0-9])", s):
                    return True
        return False

    def finditer(self, text, limit=8):
        """返回命中词列表（包装成有 group(0) 的对象），去重，最多 limit 个。"""
        s = str(text or "").lower()
        if not s:
            return []
        goto, fail, out = self.goto, self.fail, self.out
        out_words, seen = [], set()
        nd = 0
        for i, ch in enumerate(s):
            while nd and ch not in goto[nd]:
                nd = fail[nd]
            nx = goto[nd].get(ch)
            nd = nx if nx is not None else 0
            if out[nd]:
                # 回溯找出该终点覆盖的所有命中词（走输出链）
                f = nd
                while f:
                    for w in self._words_at(f):
                        if w not in seen:
                            seen.add(w); out_words.append(_Hit(w))
                            if len(out_words) >= limit:
                                return out_words
                    f = fail[f]
        for w in self.ascii_short:
            if w not in seen and re.search(r"(?<![a-z0-9])" + re.escape(w) + r"(?![a-z0-9])", s):
                seen.add(w); out_words.append(_Hit(w))
                if len(out_words) >= limit:
                    break
        return out_words

    def _words_at(self, node):
        """该节点结尾的词：AC 树里一个终止节点可能对应多个词。"""
        return self.endmap.get(node, ())


def lex_compile(raw, site_words=None):
    """把原始词表编译成 WordMatcher（AC 自动机），规避大正则编译超时。

    site_words = 泛化大字库的词，只进 re（站点/网址级），不进 re_cat / re_title。
    """
    ws, seen = [], set()
    for w in raw:
        lw = str(w or "").strip().lower()
        if not lw or len(lw) < 2 or lw in seen:
            continue
        seen.add(lw)
        ws.append(lw)
    skip = set(LEX_SKIP) if _f.get("lex_skip", True) else set()
    skip |= {str(x).strip().lower() for x in (_f.get("lex_ex") or []) if str(x).strip()}

    site_words = site_words or set()
    with _lex["lock"]:
        _lex["raw"] = ws
        _lex["words"] = [w for w in ws if w not in skip]
        _lex["re"] = WordMatcher(ws)                                  # 全量：站点名/网址深过滤
        # 泛化大字库（网易/零时/GFW/非法网址）含"计划""第二""一个"这类通用词，
        # 拿它匹配剧名会把正常片子成片误杀（实测 9.8%），只留作站点/网址级过滤。
        _lex["re_cat"] = WordMatcher([w for w in ws if w not in site_words])       # 分类名
        _lex["re_title"] = WordMatcher([w for w in ws if w not in skip
                                        and w not in site_words])                  # 剧名/详情/搜索词
        _lex["skipped"] = len(ws) - len(_lex["words"])
        _lex["siteWords"] = len(site_words & set(ws))
    return len(_lex["words"])


def lex_hit(text, kind=None):
    """文本是否命中未成年保护词库；kind='cat' 用全量词表，其它用「跳过易误伤词」的词表"""
    s = str(text or "")
    if not s:
        return False
    rx = (_lex.get("re_cat") or _lex.get("re")) if kind == "cat" \
        else (_lex.get("re_title") or _lex.get("re"))
    if rx is None:
        return False
    try:
        if rx.search(s):
            _stats["lexHits"] = int(_stats.get("lexHits") or 0) + 1
            return True
    except Exception:
        return False
    return False


def lex_words_hit(text, limit=8):
    """命中的词（管理页「拦截测试」展示用），最多 limit 个"""
    rx = _lex.get("re_title")
    s = str(text or "")
    if rx is None or not s:
        return []
    out = []
    try:
        for m in rx.finditer(s):
            w = m.group(0)
            if w.lower() not in [x.lower() for x in out]:
                out.append(w)
                if len(out) >= limit:
                    break
    except Exception:
        return out
    return out


def _atomic_json(path, data):
    tmp = path + ".tmp"
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as fp:
            json.dump(data, fp, ensure_ascii=False)
        os.replace(tmp, path)
        return True
    except Exception as e:
        print("[lex] 写入 %s 失败: %s" % (path, str(e)[:80]), flush=True)
        try:
            os.remove(tmp)
        except Exception:
            pass
        return False


def lex_state_load():
    """本地词库状态：meta.json + words.json（含各来源词，单源失败时沿用上次的）"""
    st = {}
    try:
        with open(LEX_META_FILE, encoding="utf-8") as fp:
            d = json.load(fp)
        if isinstance(d, dict):
            st.update(d)
    except Exception:
        pass
    try:
        with open(LEX_WORDS_FILE, encoding="utf-8") as fp:
            d = json.load(fp)
        if isinstance(d, dict):
            st["srcWords"] = d.get("srcWords") or {}
            st.setdefault("ver", d.get("ver") or "")
            st.setdefault("updated", d.get("updated") or 0)
    except Exception:
        pass
    return st


def lex_state_save(meta):
    m = dict(meta or {})
    sw = m.pop("srcWords", {}) or {}
    words = []
    for vs in sw.values():
        words.extend([str(x).strip() for x in (vs or []) if str(x).strip()])
    _atomic_json(LEX_WORDS_FILE, {"ver": m.get("ver") or "", "updated": m.get("updated") or 0,
                                  "words": words, "srcWords": sw})
    _atomic_json(LEX_META_FILE, m)


def _lex_caches_clear():
    """词表变了：分类页 / 搜索 / 聚合内存池都按旧规则生成过，全部丢弃并后台重建分类树"""
    try:
        with _cms_lock:
            _cms_cache.clear()
        with _search_lock:
            _search_cache.clear()
        with _agg["lock"]:
            _agg["pool"].clear()
    except Exception:
        pass
    try:
        threading.Thread(target=agg_build, kwargs={"force": True}, daemon=True).start()
    except Exception as e:
        print("[lex] 重建分类树失败: %s" % str(e)[:60], flush=True)


def lex_load():
    """启动时载入本地词表（没有就等首次自动更新）"""
    st = lex_state_load()
    _lex["meta"] = st
    raw = [w for vs in (st.get("srcWords") or {}).values() for w in (vs or [])]
    if not raw:
        try:
            with open(LEX_WORDS_FILE, encoding="utf-8") as fp:
                d = json.load(fp)
            raw = d.get("words") if isinstance(d, dict) else []
        except Exception:
            raw = []
    n = lex_compile(raw or [], _lex_site_words(st.get("srcWords")))
    if n:
        print("[lex] 载入词库 %d 词 · 版本 %s · 更新 %s" % (
            n, st.get("ver") or "-",
            time.strftime("%m-%d %H:%M", time.localtime(float(st.get("updated") or 0)))
            if st.get("updated") else "-"), flush=True)
    else:
        print("[lex] 还没有本地词库，等首次自动更新", flush=True)
    return n


def _lex_scan_verify(words, src):
    """收录前扫描验证（用户定：先扫描一遍，没问题再收录）。

    返回 None=通过；否则返回不通过原因（该来源本轮不收录、沿用上次的缓存词）。
    只做轻量结构校验，不做语义判断：
      - 行数过少（<3）：多半是错误页/空响应
      - 单行含网页/JSON 残留：说明下到的不是纯词表
      - 全是超长行（>300 字）或重复率 >98%：明显异常
    """
    try:
        n = len(words)
        if n < 3:
            return "行数过少(%d)" % n
        sample = "\n".join(words[:5]).lower()
        if "<html" in sample or "<!doctype" in sample or sample.lstrip().startswith("{"):
            return "疑似网页/JSON 非词表"
        long_lines = sum(1 for w in words if len(w) > 300)
        if long_lines > n * 0.5:
            return "超长行占比过高"
        uniq = len(set(words))
        if uniq < n * 0.02:            # 重复率 >98%
            return "重复率过高(uniq=%d/%d)" % (uniq, n)
        return None
    except Exception as e:
        return "扫描异常:%s" % str(e)[:40]


def lex_update(force=False, why="auto"):
    """检查并更新词库：下载启用的来源 → 扫描验证 → 编译 → 落盘 → 必要时刷新缓存"""
    with _lex["lock"]:
        if _lex.get("running"):
            return {"ok": False, "error": "正在更新词库，请稍候"}
        _lex["running"] = True
    t0 = time.time()
    try:
        old = lex_state_load()
        old_src = {x.get("id"): x for x in (old.get("sources") or []) if isinstance(x, dict)}
        prev = {}
        for k, v in (old.get("srcWords") or {}).items():
            prev[k] = [str(x).strip() for x in (v or []) if str(x).strip()]
        srcs, raw, changed, fails = [], [], [], []
        site_words = set()          # 泛化大字库的词：只用于站点/网址过滤
        enabled = _f.get("lex_sources") or set()
        for s in LEX_SOURCES:
            # 独立开关：未启用的词库不下载、不收录（沿用缓存也不加载，完全不参与过滤）
            if s["id"] not in enabled:
                srcs.append({"id": s["id"], "name": s["name"], "file": s["file"],
                             "ok": False, "count": 0, "bytes": 0, "sha": "",
                             "disabled": True})
                prev.pop(s["id"], None)
                continue
            it = {"id": s["id"], "name": s["name"], "file": s["file"],
                  "ok": False, "count": 0, "bytes": 0, "sha": ""}
            try:
                txt = lex_fetch(s["file"])
                ws = [x.strip() for x in txt.replace("\r", "").split("\n") if x.strip()]
                # 收录前扫描验证：行数异常/网页残留/重复率过高 → 不收录，沿用缓存
                bad = _lex_scan_verify(ws, s)
                if bad:
                    raise IOError("扫描未通过：" + bad)
                body = txt.encode("utf-8", "ignore")
                sha = hashlib.sha1(body).hexdigest()[:10]
                it.update({"ok": True, "count": len(ws), "bytes": len(body), "sha": sha,
                           "scan": "ok"})
                prev[s["id"]] = ws
                raw.extend(ws)
                if s.get("scope") == "site":
                    site_words.update(str(x).strip().lower() for x in ws)
                if (old_src.get(s["id"]) or {}).get("sha") != sha:
                    changed.append(s["name"])
            except Exception as e:
                it["error"] = str(e)[:80]
                it["count"] = len(prev.get(s["id"]) or [])
                it["sha"] = (old_src.get(s["id"]) or {}).get("sha") or ""
                it["cached"] = True
                raw.extend(prev.get(s["id"]) or [])
                if s.get("scope") == "site":
                    site_words.update(str(x).strip().lower()
                                      for x in (prev.get(s["id"]) or []))
                fails.append(s["name"])
                lex_log("%s 更新失败：%s（沿用上次的词）" % (s["name"], it["error"]))
            srcs.append(it)
            if it.get("ok") and it.get("scan") == "ok":
                lex_log("%s 收录 %d 词%s" % (s["name"], it["count"],
                                             "（仅站点级）" if s.get("scope") == "site" else ""))
        if not raw:
            lex_log("检查失败：四个来源都没取到内容")
            return {"ok": False, "error": "所有来源都取不到内容（网络或镜像不可用）",
                    "sources": srcs}
        n = lex_compile(raw, site_words)
        ver = hashlib.sha1("\n".join(sorted({str(x).lower() for x in raw})).encode()).hexdigest()[:10]
        now = time.time()
        meta = {"ver": ver, "count": n,
                "updated": now if (changed or not old.get("updated")) else float(old.get("updated") or now),
                "checked": now, "sources": srcs, "failed": fails, "srcWords": prev,
                "bytes": sum(int(x.get("bytes") or 0) for x in srcs)}
        lex_state_save(meta)
        _lex["meta"] = lex_state_load()
        lex_log("%s检查完成 · 版本 %s · %d 词%s%s" % (
            "手动" if why == "manual" else "自动", ver, n,
            (" · 更新：" + "、".join(changed)) if changed else " · 上游无变化",
            (" · 失败：" + "、".join(fails)) if fails else ""))
        if changed:
            _lex_caches_clear()
        return {"ok": True, "ver": ver, "count": n, "changed": changed, "failed": fails,
                "sources": srcs, "sec": round(time.time() - t0, 1)}
    except Exception as e:
        lex_log("更新异常：%s" % str(e)[:100])
        return {"ok": False, "error": str(e)[:120]}
    finally:
        with _lex["lock"]:
            _lex["running"] = False


def lex_due():
    h = max(1, min(168, int(_f.get("lex_hours") or 24)))
    last = float((_lex.get("meta") or {}).get("checked") or 0)
    return (not last) or (time.time() - last >= h * 3600)


def lex_status():
    m = _lex.get("meta") or {}
    h = max(1, min(168, int(_f.get("lex_hours") or 24)))
    upd, chk = float(m.get("updated") or 0), float(m.get("checked") or 0)
    src_by_id = {x.get("id"): x for x in (m.get("sources") or []) if isinstance(x, dict)}
    enabled = _f.get("lex_sources") or set()
    srcs = []
    for s in LEX_SOURCES:                      # 始终列全 17 类，含未启用
        x = src_by_id.get(s["id"]) or {}
        srcs.append({"id": s["id"], "name": s["name"], "file": s["file"],
                     "ok": bool(x.get("ok")), "disabled": s["id"] not in enabled,
                     "count": int(x.get("count") or 0), "bytes": int(x.get("bytes") or 0),
                     "sha": x.get("sha") or "", "error": x.get("error") or "",
                     "cached": bool(x.get("cached")), "scan": x.get("scan") or "",
                     "scope": s.get("scope") or "name"})
    return {"ok": True,
            "on": bool(_f.get("lex_on", True)), "auto": bool(_f.get("lex_auto", True)),
            "hours": h, "skipRisky": bool(_f.get("lex_skip", True)),
            "exclude": list(_f.get("lex_ex") or []),
            "allowWords": sorted(_f.get("allow") or []),
            "lexSources": sorted(enabled),
            "repo": "%s/%s" % (LEX_REPO, "%s/Vocabulary/" % LEX_BRANCH),
            "ver": m.get("ver") or "", "count": int(m.get("count") or 0),
            "effective": len(_lex.get("words") or []), "skipped": int(_lex.get("skipped") or 0),
            "siteWords": int(_lex.get("siteWords") or 0),
            "siteOnly": sorted(LEX_SITE_IDS),
            "raw": len(_lex.get("raw") or []),
            "updated": upd, "checked": chk,
            "nextIn": max(0, int(chk + h * 3600 - time.time())) if chk else 0,
            "running": bool(_lex.get("running")),
            "hits": int(_stats.get("lexHits") or 0),
            "bytes": int(m.get("bytes") or 0),
            "sources": srcs,
            "log": list(_lex.get("log") or [])[-10:]}


def lex_rebuild():
    """只按当前「跳过/排除」设置重新编译本地词表（不联网）"""
    st = lex_state_load()
    raw = [w for vs in (st.get("srcWords") or {}).values() for w in (vs or [])]
    if not raw:
        try:
            with open(LEX_WORDS_FILE, encoding="utf-8") as fp:
                d = json.load(fp)
            raw = d.get("words") if isinstance(d, dict) else []
        except Exception:
            raw = []
    n = lex_compile(raw or [], _lex_site_words(st.get("srcWords")))
    _lex_caches_clear()
    return n


def lex_action(body):
    b = body or {}
    act = str(b.get("action") or "status").strip().lower()
    out = {"ok": True}
    if act in ("on", "off"):
        save_config({"lexiconEnabled": act == "on"})
        lex_log("未成年保护词库已%s" % ("启用" if act == "on" else "关闭"))
    elif act == "auto":
        save_config({"lexiconAutoUpdate": bool(b.get("on", True))})
        lex_log("自动更新已%s" % ("开启" if b.get("on", True) else "关闭"))
    elif act == "hours":
        save_config({"lexiconIntervalHours": b.get("hours")})
        lex_log("检查间隔改为 %d 小时" % int(_f.get("lex_hours") or 24))
    elif act == "skip":
        save_config({"lexiconSkipRisky": bool(b.get("on", True))})
        n = lex_rebuild()
        lex_log("易误伤词%s，生效 %d 词" % ("已跳过" if b.get("on", True) else "已参与匹配", n))
    elif act == "exclude":
        save_config({"lexiconExclude": b.get("words") or []})
        n = lex_rebuild()
        lex_log("自定义排除已保存，生效 %d 词" % n)
    elif act == "sources":
        # 17 个词库独立开关：传 ids=启用来源 id 列表；保存后后台静默重新下载编译
        ids = [str(x) for x in (b.get("ids") or [])]
        save_config({"lexSources": ids})
        lex_log("词库来源已设为 %d 类，后台静默重新收录中…" % len(ids))
        threading.Thread(target=lex_update, kwargs={"force": True, "why": "manual"}, daemon=True).start()
    elif act == "allow":
        # 人工放行白名单：命中疑似/擦边词时只有这里的词才放行
        save_config({"allowWords": b.get("words") or []})
        lex_log("人工放行词已保存（%d 个）" % len(b.get("words") or []))
    elif act in ("update", "check"):
        out = lex_update(force=True, why="manual")
    st = lex_status()
    st.update({k: v for k, v in out.items() if k in ("changed", "failed", "sec", "error")})
    if "ok" in out:
        st["ok"] = out["ok"]
    return st


def lex_loop():
    """后台线程：按间隔检查上游；关掉「自动更新」只是不查，词表照旧生效"""
    time.sleep(LEX_BOOT_DELAY)
    while True:
        try:
            if _f.get("lex_auto", True) and lex_due():
                r = lex_update(why="auto")
                if not r.get("ok"):
                    print("[lex] 自动检查未成功: %s" % str(r.get("error"))[:80], flush=True)
        except Exception as e:
            print("[lex] loop error:", e, flush=True)
        time.sleep(300)


# ---------------- 屏蔽词自动同步（word_sync）：两个实例共用一个词库 ----------------
# 3032 与 3035 抓的是同一批采集源，词库不该各维护一份：
#   · 任一端在管理页保存词库 → 自动把「分类词库 + 标题词库」推给同容器的另一个实例
#     （推送带 _wsync 标记，对方收到后不再回推，不会来回死循环）
#   · 也能手动「立即同步」（推）或「从对方拉取」（并集合并）
#   · 状态里直接对比两端词库，能看出谁多了哪些词
WS_TIMEOUT = 8
_ws = {"running": False, "log": [], "lock": threading.Lock()}


def ws_log(text):
    with _ws["lock"]:
        _ws["log"] = (_ws["log"] + [{"t": time.time(), "text": str(text)[:180]}])[-30:]
    print("[wordsync] %s" % text, flush=True)


def ws_peers():
    return [x for x in sibling_ports() if x.get("url")]


def ws_words():
    """本端词库（原始大小写，便于回写）"""
    return {"categories": [str(x).strip() for x in (_f.get("cats") or []) if str(x).strip()],
            "titles": [str(x).strip() for x in (_f.get("titles") or []) if str(x).strip()]}


def _ws_peer_cfg(p):
    url = p["url"].rstrip("/") + "/api/config"
    with urllib.request.urlopen(url, timeout=WS_TIMEOUT) as r:
        d = json.loads(r.read().decode("utf-8", "ignore"))
    return d.get("config") if isinstance(d.get("config"), dict) else d


def ws_status():
    mine = ws_words()
    mcs = {x.lower() for x in mine["categories"]}
    mts = {x.lower() for x in mine["titles"]}
    peers = []
    for p in ws_peers():
        it = {"port": p["port"], "name": p.get("name"), "url": p.get("url"),
              "ok": False, "cats": 0, "titles": 0,
              "catOnlyPeer": [], "catOnlyMe": [], "titleOnlyPeer": [], "titleOnlyMe": []}
        try:
            c = _ws_peer_cfg(p)
            pc = [str(x).strip() for x in (c.get("categories") or []) if str(x).strip()]
            pt = [str(x).strip() for x in (c.get("titles") or []) if str(x).strip()]
            it.update({"ok": True, "cats": len(pc), "titles": len(pt),
                       "catOnlyPeer": sorted({x.lower() for x in pc} - mcs)[:40],
                       "catOnlyMe": sorted(mcs - {x.lower() for x in pc})[:40],
                       "titleOnlyPeer": sorted({x.lower() for x in pt} - mts)[:40],
                       "titleOnlyMe": sorted(mts - {x.lower() for x in pt})[:40]})
        except Exception as e:
            it["error"] = str(e)[:80]
        peers.append(it)
    return {"ok": True, "on": bool(_f.get("word_sync_on", True)),
            "last": float(_f.get("word_sync_last") or 0),
            "cats": len(mine["categories"]), "titles": len(mine["titles"]),
            "running": bool(_ws.get("running")), "peers": peers,
            "log": list(_ws.get("log") or [])[-12:]}


def ws_push(force=False):
    """把本端词库推给同容器的其它实例；force=True 时忽略「自动同步」开关（手动点按钮用）"""
    if not force and not _f.get("word_sync_on", True):
        return {"ok": False, "error": "自动同步已关闭"}
    if _ws.get("running"):
        return {"ok": True, "skipped": True}
    mine = ws_words()
    if not mine["categories"] and not mine["titles"]:
        return {"ok": False, "error": "本端词库为空，已拒绝覆盖对方"}
    _ws["running"] = True
    done, fail = [], []
    try:
        raw = json.dumps({"categories": mine["categories"], "titles": mine["titles"],
                          "_wsync": 1}, ensure_ascii=False).encode()
        for p in ws_peers():
            try:
                req = urllib.request.Request(p["url"].rstrip("/") + "/api/config", data=raw,
                                             headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=WS_TIMEOUT) as r:
                    json.loads(r.read().decode("utf-8", "ignore"))
                done.append(p["port"])
            except Exception as e:
                fail.append(p["port"])
                ws_log("推送 :%d 失败 %s" % (p["port"], str(e)[:60]))
        if done:
            save_config({"wordSyncLast": time.time()})
            ws_log("词库已同步到 %s（分类 %d · 标题 %d）"
                   % ("、".join(":%d" % x for x in done), len(mine["categories"]), len(mine["titles"])))
        return {"ok": bool(done), "pushed": done, "failed": fail}
    finally:
        _ws["running"] = False


def ws_pull():
    """从对方实例拉词库（并集合并，本端已有的词不动），合并后再推回去让两端一致"""
    mine = ws_words()
    seen_c = {x.lower() for x in mine["categories"]}
    seen_t = {x.lower() for x in mine["titles"]}
    addc = addt = 0
    ok = False
    for p in ws_peers():
        try:
            c = _ws_peer_cfg(p)
        except Exception as e:
            ws_log("读取 :%d 失败 %s" % (p["port"], str(e)[:60]))
            continue
        ok = True
        for w in (c.get("categories") or []):
            w = str(w).strip()
            if w and w.lower() not in seen_c:
                mine["categories"].append(w)
                seen_c.add(w.lower())
                addc += 1
        for w in (c.get("titles") or []):
            w = str(w).strip()
            if w and w.lower() not in seen_t:
                mine["titles"].append(w)
                seen_t.add(w.lower())
                addt += 1
        break
    if not ok:
        return {"ok": False, "error": "对方实例读取失败"}
    if addc or addt:
        save_config({"categories": mine["categories"], "titles": mine["titles"], "_wsync": 1})
        ws_log("从对方拉取：新增分类 %d · 标题 %d，已合并并回推" % (addc, addt))
        ws_push(force=True)
    else:
        ws_log("从对方拉取：两端词库已一致，无需合并")
    return {"ok": True, "addedCats": addc, "addedTitles": addt}


def ws_action(body):
    act = str((body or {}).get("action") or "status").strip().lower()
    if act in ("on", "off"):
        save_config({"wordSyncEnabled": act == "on"})
        return ws_status()
    if act == "push":
        ws_push(force=True)
        return ws_status()
    if act == "pull":
        ws_pull()
        return ws_status()
    return ws_status()


def agg_build(force=False):
    """并行读各源的 ac=class，按 type_pid 合并成「大分类 + 细分类」两级树"""
    if not _f.get("agg_on", True):
        return
    if not force and _agg["cats"] and time.time() - _agg["ts"] < agg_cat_ttl():
        return
    # 客户端触发采集关闭：分类树只在完全没有时建一次，过期也用旧的（不在浏览时打几十个源）
    if not force and _agg["cats"] and not _f.get("agg_lazy", True):
        return
    # 大分类浏览仍按「分类浏览源数量」控制；细分类的源映射扫全部启用源，
    # 否则前几个源恰好没内容的细分类（如海外动漫/斯诺克）会变成空分类
    keys = ordered_source_keys("agg") or agg_browse_keys()
    bset = set(agg_browse_keys())
    srcs = sources_cached()
    if not keys:
        return

    def one(k):
        meta = srcs.get(k)
        if not meta:
            return k, []
        try:
            out, _ = cms_build(k, "ac=class", meta, True, 8)
            d = json.loads(out.decode("utf-8", "ignore"))
            return k, (d.get("class") or [])
        except Exception as e:
            print("[agg] class %s fail: %s" % (k, str(e)[:50]), flush=True)
            return k, []

    with ThreadPoolExecutor(max_workers=min(16, len(keys))) as ex:
        parts = list(ex.map(one, keys))
    ok_src = sum(1 for _k, _cls in parts if _cls)

    groups = {}     # 大分类名 -> {源 key: 该站顶层 tid}
    subs = {}       # (大分类名, 归一细类名) -> {"cnt": {原名: 次数}, "src": {源: tid}}
    custom_tops = {}   # 手动源 key -> 独立大分类名（每个手动源单独成一类）
    custom_subs = {}   # (源 key, 原分类名) -> {"cnt": {原名: 次数}, "src": {源: tid}}
    for k, cls in parts:
        rows = [c for c in cls if isinstance(c, dict) and c.get("type_id") is not None]
        if not rows:
            continue
        byid = {str(c["type_id"]): c for c in rows}
        # 顺手把父子关系写进 cls_children 的缓存，分类页取子分类时不用再打一次 ac=class
        with _cls_pid_lock:
            _cls_pid[k] = {str(c["type_id"]): str(c.get("type_pid") or 0) for c in rows}
        # 手动源（自定义源）：不并入标准大分类，自己单独做一个大分类；
        #  它的每个分类作为该大分类下的细分类，照样能被显隐/拖动排序控制。
        if (srcs.get(k) or {}).get("custom"):
            cname = str((srcs.get(k) or {}).get("name") or k).strip() or k
            custom_tops[k] = cname
            for c in rows:
                raw = str(c.get("type_name") or "").strip()
                if not raw or raw in AGG_SUB_BAD:
                    continue
                tid = str(c["type_id"])
                it = custom_subs.setdefault((k, raw), {"cnt": {}, "src": {}})
                it["cnt"][raw] = it["cnt"].get(raw, 0) + 1
                it["src"].setdefault(k, tid)
            continue
        for c in rows:
            raw = str(c.get("type_name") or "").strip()
            if OPEN_MODE:
                m0 = AGG_NAME_PREFIX.match(raw)
                if m0:
                    raw = m0.group(2).strip()
            nm = _agg_norm(raw)
            if not nm:
                continue
            tid = str(c["type_id"])
            g0 = AGG_GROUP_OF.get(nm)
            grp = _agg_root_group(c, byid)
            if g0 and not grp:          # 顶层大分类：只收浏览源，控制首页加载量
                if k in bset:
                    groups.setdefault(g0, {}).setdefault(k, tid)
                continue
            grp = grp or AGG_SUB_OF.get(nm)   # 扁平结构的老站按名字归组
            if not grp:
                continue
            canon = SUB_CANON.get(nm, nm)
            # 名字本身属于另一个大分类时归回自己的组（如「爽文短剧」有的站挂在电视剧下）
            home = AGG_SUB_OF.get(canon)
            if home:
                grp = home
            if not _agg_sub_ok(canon, grp):
                continue
            it = subs.setdefault((grp, canon), {"cnt": {}, "src": {}})
            it["cnt"][raw] = it["cnt"].get(raw, 0) + 1
            it["src"].setdefault(k, tid)
    if not groups and not subs:
        return

    cats, amap = [], {}
    for g in AGG_ORDER:
        rank = [_agg_norm(x) for x in AGG_SUB_ALIAS.get(g, [])]
        items = sorted([(k2, v) for k2, v in subs.items() if k2[0] == g],
                       key=lambda x: (-len(x[1]["src"]),
                                      rank.index(x[0][1]) if x[0][1] in rank else 99))
        if g not in groups and not items:
            continue
        gid = _agg_tid(g)
        cats.append({"type_id": gid, "type_pid": 0, "type_name": g})
        if groups.get(g):
            amap[str(gid)] = dict(groups[g])
        for (gg, cn), it in items[:(30 if OPEN_MODE else 20)]:
            name = max(it["cnt"], key=it["cnt"].get) if it["cnt"] else cn
            sid = _agg_tid(g + "|" + cn)
            cats.append({"type_id": sid, "type_pid": gid, "type_name": name})
            # 细分类源映射存前 20 个（实际抓取数按后台「细分类源数量」再截）
            amap[str(sid)] = dict(list(it["src"].items())[:20])
        if str(gid) not in amap and items:      # 该站只有细分类、没有父入口时兜底
            amap[str(gid)] = dict(list(items[0][1]["src"].items())[:20])
    # 手动源单独的大分类：每个源一个大类（名字=源名），它自己的分类作为细分类
    for k, cname in custom_tops.items():
        gid = _agg_tid("CUSTOM|" + cname)
        cats.append({"type_id": gid, "type_pid": 0, "type_name": cname})
        # 大类映射用一个不在红果 category 映射里的哨兵 tid → _custom_handle 返回该源全部内容
        amap[str(gid)] = {k: "__all__"}
        mine = []
        for (sk, raw), it in custom_subs.items():
            if sk == k:
                mine.append((raw, it))
        for raw, it in mine[:60]:
            sid = _agg_tid("CUSTOM|" + cname + "|" + raw)
            cats.append({"type_id": sid, "type_pid": gid, "type_name": raw})
            # 细分类映射：红果按 type_id 查 _HG_CAT_MAP 拿真实 category；这里存分类原始 id
            amap[str(sid)] = {k: str(next(iter(it["src"].values())))}
    # ---- 结果质量保护（v2.33）----
    # 容器出网偶发全线超时（v2rayA 节点失效 / IPv6 抖动）时，各源 ac=class 全返回空，
    # 若直接覆盖，好分类树会被打空、聚合池被连带清空，之后每轮预采集持续 0/0 空跑。
    # 采集源本来就直连国内、不走代理，网络恢复后自愈即可，不能让一次抖动把数据打没。
    old_cats = list(_agg.get("cats") or [])
    if old_cats:
        old_top = {str(c["type_id"]) for c in old_cats
                   if c.get("type_id") is not None and not c.get("type_pid")}
        new_top = {str(c["type_id"]) for c in cats
                   if c.get("type_id") is not None and not c.get("type_pid")}
        if (not cats or len(new_top) * 2 < len(old_top)
                or len(cats) * 2 < len(old_cats)):
            _agg["ts"] = time.time() - agg_cat_ttl() + 120   # 2 分钟后允许重试重建
            print("[agg] 分类树重建结果异常：新 %d/旧 %d 个分类，大分类 %d/%d，成功源 %d/%d"
                  " → 沿用旧树与已有聚合池，2 分钟后重试"
                  % (len(cats), len(old_cats), len(new_top), len(old_top),
                     ok_src, len(keys)), flush=True)
            return
    _agg["cats"] = cats
    _agg["map"] = amap
    _agg["top"] = {str(c["type_id"]) for c in cats if not c.get("type_pid")}
    _agg["ts"] = time.time()
    with _agg["lock"]:      # 分类 id 稳定，旧缓存能留就留，避免每次重建后首访变慢
        _agg["pool"] = {k: v for k, v in _agg["pool"].items() if k.split("|")[0] in amap}
        _agg["empty"] = {}                       # 重建后重新验证哪些细分类是空的
    agg_ids_save()
    print("[agg] 分类树就绪: %d 个（大分类 %d / 细分类 %d）/ 来自 %d 个源"
          % (len(cats), len(_agg["top"]), len(cats) - len(_agg["top"]), len(keys)), flush=True)
    agg_new_cat_guard()


def agg_new_cat_guard():
    """分类树更新后，把新出现的分类记录进「已见名单」。

    用户 2026-11-30 明确：**新出现的大分类和细分类都不隐藏**。
      · 新大分类：直接显示（和普通分类一样，可在分类管理里手动关）
      · 新细分类：跟随它的大分类——大分类开着就显示，大分类关着就跟着关；
        不给细分类单独写隐藏名单，免得大分类重新打开后细分类还是关着
    这里只负责记住名字（用于统计和排查），不再改动显隐。"""
    try:
        cats = [c for c in (_agg.get("cats") or []) if str(c.get("type_name") or "").strip()]
    except Exception:
        return
    if not cats:
        return
    names = {str(c.get("type_name") or "").strip() for c in cats}
    known = {str(x).strip() for x in (_f.get("agg_cat_known") or set()) if str(x).strip()}
    if not known:      # 首次启用：把现有分类记为已见
        try:
            save_config({"aggCatKnown": sorted(names)})
            print("[agg] 首次记录 %d 个分类为已见" % len(names), flush=True)
        except Exception as e:
            print("[agg] 记录分类名单失败: %s" % str(e)[:60], flush=True)
        return
    fresh = sorted(names - known)
    if not fresh:
        return
    try:
        save_config({"aggCatKnown": sorted(known | names)})
        print("[agg] 分类树新增 %d 个：%s（按默认显示 / 跟随大分类）"
              % (len(fresh), "、".join(fresh[:8])), flush=True)
    except Exception as e:
        print("[agg] 记录新分类失败: %s" % str(e)[:60], flush=True)


def agg_resolve_tid(v):
    """TVBox 有时把分类名（中文）直接当 type_id 发过来，统一换成我们的数字 id"""
    v = str(v or "").strip()
    if not v:
        return ""
    if v.isdigit():
        return v
    # 兼容「电影-动作片」「电影/动作片」这类带前缀的写法
    for sep2 in ("-", "·", "/", "_", "|"):
        if sep2 in v:
            tail = v.split(sep2)[-1].strip()
            if tail:
                v = tail
            break
    nm = _agg_norm(v)
    for c in _agg["cats"]:
        if _agg_norm(c.get("type_name")) == nm:
            return str(c["type_id"])
    return v


def agg_filters():
    """分类页顶部的筛选条：类型（细分类）+ 地区 + 年份 + 排序"""
    vis = agg_cats_visible()
    out = {}
    for c in vis:
        if c.get("type_pid"):
            continue
        tid = str(c["type_id"])
        subs = [x for x in vis if str(x.get("type_pid") or "") == tid]
        f = []
        if subs:
            f.append({"key": "class", "name": "类型",
                      "value": [{"n": "全部", "v": ""}] +
                               [{"n": x["type_name"], "v": str(x["type_id"])} for x in subs]})
        f.append({"key": "area", "name": "地区",
                  "value": [{"n": "全部", "v": ""}] + [{"n": a, "v": a} for a in AGG_AREAS]})
        f.append({"key": "year", "name": "年份",
                  "value": [{"n": "全部", "v": ""}] + [{"n": y, "v": y} for y in AGG_YEARS] +
                           [{"n": "更早", "v": "更早"}]})
        f.append({"key": "by", "name": "排序",
                  "value": [{"n": "最新", "v": "time"}, {"n": "最热", "v": "hits"},
                            {"n": "评分", "v": "score"}]})
        out[tid] = f
        out[str(c["type_name"])] = f      # 有的 App 直接把分类名当 type_id，两套 key 都认
    return out


def agg_cats_visible():
    """按后台「分类管理」的排序和显隐开关处理后的分类表（关大分类连子类一起藏）"""
    idx = {nm: i for i, nm in enumerate(_f.get("agg_cat_order") or [])}
    cats = sorted(_agg["cats"], key=lambda c: idx.get(c["type_name"], 9999)) if idx else list(_agg["cats"])
    # 屏蔽开启时，命中分类黑名单的（伦理片/里番动漫…）直接不进分类栏，免得点开全空
    if _f.get("filter_on", True) and _f.get("cats_on", True):
        cats = [c for c in cats if not bad_cat(c["type_name"])]
    # 实测为空的细分类 6 小时内不再出现在分类栏（重建分类后重新验证）
    emp = _agg.get("empty") or {}
    if emp:
        cats = [c for c in cats
                if not (c.get("type_pid") and emp.get(str(c["type_id"]))
                        and time.time() - emp[str(c["type_id"])] < 21600)]
    off = _f.get("agg_cat_off") or set()
    if not off:
        return cats
    top_off = {str(c["type_id"]) for c in cats
               if not c.get("type_pid") and c["type_name"] in off}
    return [c for c in cats
            if c["type_name"] not in off and str(c.get("type_pid") or "") not in top_off]


def agg_tvbox_cats():
    """机顶盒分类栏：默认只列 7 个大分类；勾了「细分类也放进去」再把细分类铺开"""
    vis = agg_cats_visible()
    tops = [c for c in vis if not c.get("type_pid")]
    names = [c["type_name"] for c in tops]
    if not _f.get("agg_tvsub"):
        return names
    used = set(names)
    by_id = {str(c["type_id"]): c for c in tops}
    for c in vis:
        if not c.get("type_pid"):
            continue
        nm = c["type_name"]
        if nm in used:
            p = by_id.get(str(c.get("type_pid")))
            nm = ((p.get("type_name") if p else "") + "-" + nm)
        used.add(nm)
        names.append(nm)
    return names


def _agg_num(v):
    try:
        return float(re.sub(r"[^\d\.]", "", str(v or "0")) or 0)
    except Exception:
        return 0.0


def _agg_match(v, flt):
    """条件筛选的本地兜底：上游不认 area/year/lang 时按字段自己筛"""
    if not flt:
        return True
    a = str(v.get("vod_area") or "")
    w = flt.get("area")
    if w and a and w not in a:
        return False
    y = str(v.get("vod_year") or "")
    w = flt.get("year")
    if w and y:
        yy = y[:4]
        if w in ("更早", "older"):
            if yy.isdigit() and int(yy) >= 2015:
                return False
        elif w not in y:
            return False
    lg = str(v.get("vod_lang") or "")
    w = flt.get("lang")
    if w and lg and w not in lg:
        return False
    return True


def agg_flt_query(flt):
    """筛选条件拼成上游 query；各站支持不一，认不出的交给本地兜底"""
    pairs = []
    for k in ("area", "year", "lang"):
        v = (flt or {}).get(k)
        if v and v not in ("更早", "older"):
            pairs.append("%s=%s" % (k, urllib.parse.quote(str(v))))
    return "&".join(pairs)


def agg_pool_ttl():
    """分类页缓存有效期。
    自动采集只是「后台预热」，不该决定前端数据新鲜度——原来跟 3 小时采集间隔绑定，
    剧更新后要等 3 小时才显示。现在：按需采集开启 = 固定 10 分钟，过期后第一个访问
    的人触发回源，剧集/更新集数最多 10 分钟就能看到；只有关掉按需采集（纯靠预采集）
    时才退回跟采集间隔走。"""
    if _f.get("agg_lazy", True):
        return AGG_POOL_TTL
    if _f.get("agg_auto_on"):
        return max(AGG_POOL_TTL, min(86400, int(_f.get("agg_auto_sec") or 3600) + 300))
    return 86400


def agg_cat_ttl():
    """分类树缓存有效期：同理，别让浏览时又去挨个源拉 ac=class"""
    t = AGG_CAT_TTL
    if _f.get("agg_auto_on"):
        t = max(t, min(86400, int(_f.get("agg_auto_sec") or 3600) + 300))
    return t


def agg_cat_pool(tid, flt=None, force=False):
    """某个分类下的跨源合并结果（第一页各源合并，本地过滤 + 排序 + 分页）"""
    tid = str(tid)
    flt = {k: v for k, v in (flt or {}).items() if v}
    if flt.get("by") == "time":
        flt.pop("by", None)          # 默认就是最新，和没选排序共用缓存
    fq = agg_flt_query(flt)
    ckey = tid + "|" + "&".join("%s=%s" % (k, flt[k]) for k in sorted(flt))
    lazy = bool(_f.get("agg_lazy", True)) or force     # 预采集走 force，无视按需开关
    with _agg["lock"]:
        hit = _agg["pool"].get(ckey)
    # 客户端触发采集关掉时：缓存过期也继续用（宁可旧一点，也不在浏览时回源）
    if hit and (time.time() - hit[0] < agg_pool_ttl() or not lazy):
        # 缓存里可能还有刚被停用 / 连续报错的源，出池前再按来源过一遍
        cool = {k for k in {item_src(v) for v in hit[1]} if not _src_usable(k)}
        live = [v for v in hit[1] if item_src(v) not in cool]
        if not live and not flt and tid not in _agg.get("top", set()):
            with _agg["lock"]:
                _agg["empty"].setdefault(tid, time.time())
        return live
    if not lazy:
        # 没有缓存又关了按需采集：直接返回空，由「立即采集一次 / 定时预采集」来填
        return []
    srcs = sources_cached()
    tids = (_agg["map"].get(tid) or {})
    if not tids:
        return []
    is_top = tid in _agg.get("top", set())
    # 当前分类名（细分类归属校验用）；大分类取它自己的名字
    sub_name = next((c.get("type_name") for c in _agg["cats"]
                     if str(c.get("type_id")) == tid), "")
    # 拉取数量可在后台调：源数量 × 每源页数（大分类/细分类分开设置）
    if is_top:
        max_src = max(1, int(_f.get("agg_browse") or 8))
        pages = max(1, min(5, int(_f.get("agg_top_pg") or 1)))
    else:
        max_src = max(1, int(_f.get("agg_sub_src") or 12))
        pages = max(1, min(5, int(_f.get("agg_sub_pg") or 1)))
    # 先剔掉停用源再按数量截断，避免停用源白占名额（否则分类会莫名变少）
    tids = {k: v for k, v in tids.items() if src_on(k) and k in srcs}
    if not tids:
        if not is_top and not flt:
            with _agg["lock"]:
                _agg["empty"].setdefault(tid, time.time())   # 源全停用了：分类栏先下架
        return []
    # 取源顺序跟「片源顺序 / 自动排序」一致：自动排序开启时优先打响应快的源
    aord = {k: i for i, k in enumerate(ordered_source_keys("agg"))}
    tids = dict(sorted(tids.items(), key=lambda kv: aord.get(kv[0], 9999)))
    # 空白源补位：名额内的源没采到数据时跳过它，用后面的源补足「有效数量」；
    # 关闭补位 = 严格只取前 N 个源，采不到就少几条
    fill_on = bool(_f.get("agg_fill", True))
    fill_cap = int(_f.get("agg_fill_max") or 20)
    fill_cap = max_src if not fill_on else max(max_src, min(40, fill_cap))

    def src_tasks(k, lt):
        """单个源要打的页（大分类：父类 + 前两个子类并行，整棵子树太慢）"""
        meta = srcs.get(k)
        if not meta or src_off(k):
            return []
        if not is_top:
            return [(k, lt, pg2) for pg2 in range(1, pages + 1)]
        try:
            kids = cls_children(k, meta, lt)
        except Exception:
            kids = []
        return [(k, t, pg2) for t in (kids[:2] if kids else [lt]) for pg2 in range(1, pages + 1)]

    def fetch(k, t, q):
        meta = srcs.get(k) or {}
        try:
            out, _ = cms_build(k, q, meta, True, 6)
            d = json.loads(out.decode("utf-8", "ignore"))
            return [v for v in (d.get("list") or []) if isinstance(v, dict)]
        except Exception as e:
            print("[agg] cat %s/%s fail: %s" % (k, t, str(e)[:40]), flush=True)
            return []

    def one(item):
        k, t, pg2 = item
        base = "ac=videolist&t=%s&pg=%d" % (t, pg2)
        rows = fetch(k, t, base + ("&" + fq if fq else ""))
        if fq:
            keep = [v for v in rows if _agg_match(v, flt)]
            if len(keep) < 3:          # 上游不认筛选参数：回退到原始页自己筛
                seen0 = {str(v.get("vod_id")) for v in keep}
                for v in fetch(k, t, base):
                    if str(v.get("vod_id")) not in seen0 and _agg_match(v, flt):
                        keep.append(v)
            rows = keep
        for v in rows:
            v["vod_id"] = _agg_id_pack(k, v.get("vod_id"))
        return rows

    # 按「有效源数量」取数：一轮取够 max_src 个有数据的源就停；空白源自动由后面的源补位
    items, good = [], set()
    order_keys = list(tids.keys())[:fill_cap]
    pos = 0
    while pos < len(order_keys) and len(good) < max_src:
        need = max_src - len(good)
        size = need if fill_on else max_src
        wave = order_keys[pos: pos + size]
        pos += len(wave)
        if not wave:
            break
        tasks = []
        for k in wave:
            tasks.extend(src_tasks(k, tids[k]))
        if not tasks:
            continue
        with ThreadPoolExecutor(max_workers=min(16, max(1, len(tasks)))) as ex:
            for (k, _t, _p), part in zip(tasks, ex.map(one, tasks)):
                if part:
                    good.add(k)
                    items.extend(part)
        if not fill_on:
            break
    seen, named, fixed, blocked = {}, [], 0, 0
    for v in items:
        if not isinstance(v, dict):
            continue
        if not _src_usable(item_src(v)):   # 抓取途中源被停用 / 进入失败冷却：结果同样丢弃
            continue
        # 内容屏蔽：分类 / 标题 / 简介 / 演员 / 导演 / 地区 / 备注任一命中即剔除
        if bad_video(v, deep=True):
            blocked += 1
            continue
        # 归属校验：某源把片标成别的产地/类型时，从本类剔除它的这条线路。
        # 只在明确互斥时剔除（证据不足一律保留，宁可漏纠不误伤）。
        if ((not is_top and not _agg_sub_belongs(v, sub_name)) or
                (is_top and not _agg_top_belongs(v, sub_name))):
            fixed += 1
            continue
        nm = re.sub(r"\s+", "", str(v.get("vod_name") or "")) or str(v.get("vod_id"))
        if seen.get(nm, 0) >= AGG_CAP_PER_NAME:
            continue
        seen[nm] = seen.get(nm, 0) + 1
        named.append(v)
    # 同剧多源合并成一条：细分类里一部剧只显示一条，vod_id 为复合 id，
    # 点开详情能切换全部线路且直链优先。静态排序（分类页不逐条测速，详情接口才测）。
    out = _merge_items(named, do_probe=False)
    by = (flt or {}).get("by") or "time"
    if by == "hits":
        out.sort(key=lambda v: _agg_num(v.get("vod_hits")), reverse=True)
    elif by == "score":
        out.sort(key=lambda v: _agg_num(v.get("vod_score")), reverse=True)
    else:
        out.sort(key=lambda v: str(v.get("vod_time") or ""), reverse=True)
    with _agg["lock"]:
        if len(_agg["pool"]) > 24:
            _agg["pool"].clear()
        _agg["pool"][ckey] = (time.time(), out)
    print("[agg] 分类 %s%s 有效 %d 个源（试 %d）→ %d 条（归属纠偏剔除 %d / 屏蔽剔除 %d）"
          % (tid, (" 「%s」" % " ".join("%s=%s" % (k, v) for k, v in flt.items())) if flt else "",
             len(good), pos, len(out), fixed, blocked), flush=True)
    # 细分类实测为空（映射到的源都没内容）时记下来，分类栏自动下架，别让用户点开空壳
    if not out and not is_top and not flt:
        with _agg["lock"]:
            _agg["empty"][tid] = time.time()
    return out


def agg_list_page(tid=None, pg=1, flt=None):
    agg_build()
    vis = agg_cats_visible()
    if tid is None:
        # 无 t 的请求（推荐页/首页）：返回后台设置的「推荐分类」，没设就用第一个大分类
        home = str(_f.get("agg_home") or "").strip()
        tid = ""
        if home:
            for c in vis:
                if not c.get("type_pid") and c["type_name"] == home:
                    tid = str(c["type_id"])
                    break
        if not tid and vis:
            tid = str(vis[0]["type_id"])
    pool = agg_cat_pool(tid, flt)
    pg = max(1, int(pg or 1))
    size = max(10, min(60, int(_f.get("agg_page") or 20)))
    total = len(pool)
    page = pool[(pg - 1) * size: pg * size]
    return {"code": 1, "msg": "数据列表", "page": pg,
            "pagecount": max(1, (total + size - 1) // size), "limit": str(size),
            "total": total, "class": vis, "list": page,
            "dedupe": dict(_LAST_DEDUPE)}


def _search_paginate(out, pg):
    """把完整搜索结果按 pg 本地分页：翻页命中缓存即可，不重复并发打源。"""
    lst = out.get("list") or []
    size = max(10, min(60, int(_f.get("agg_page") or 20)))
    total = len(lst)
    pagecount = max(1, (total + size - 1) // size)
    try:
        pg = int(pg or 1)
    except Exception:
        pg = 1
    pg = min(max(1, pg), pagecount)
    d = dict(out)
    d.update({"page": pg, "pagecount": pagecount, "limit": str(size),
              "total": total, "list": lst[(pg - 1) * size: pg * size]})
    return d


def agg_search_page(query):
    keys = agg_search_keys()
    if not keys:
        return {"code": 0, "msg": "没有可用源，请到「源检测」页检查", "page": 1, "pagecount": 1,
                "limit": "20", "total": 0, "list": []}
    lim = int(_f.get("agg_search") or 0)
    # 超时放宽：原来 timeout=4/deadline=4.5 太激进，56 个源并发时（尤其撞上后台预采集占带宽）
    # 绝大多数源来不及响应就被丢弃，用户搜一部剧常常只回来 1~2 条，误以为"片源少"。
    # 实测放宽到 8/9 秒后能拿到约 30 个源的结果，与单源测试 /api/agg/test 的 8 秒超时一致。
    # workers 16：并发过高(32)同时打 56 个源会触发大量 SSL 握手超时，反而拿到的源更少；
    # 降到 16 配合 8 秒超时，实测返回源数更稳定。
    out = merge_search(keys[0], query, targets=keys, limit=lim,
                       min_targets=1, cap=300, timeout=8, workers=16, deadline=9)
    if out is None:
        return {"code": 0, "msg": "搜索失败，请稍后重试", "page": 1, "pagecount": 1,
                "limit": "20", "total": 0, "list": []}
    # 分页交给 handle_agg 按 pg 本地切片（缓存整份结果，翻页不再重复打源）
    # 空结果给机顶盒一个明确 msg，避免只显示空白页让人以为坏了
    if not out.get("list"):
        out["msg"] = "没有搜到相关影片，换个关键词试试"
    return out


# 搜索页联想（TVBox quickSearch / 苹果CMS ac=site_suggest）：
# 早期每个采集源都是苹果CMS接口、原生支持联想，切到自建聚合源后 api 指向 /agg，
# 而 /agg 过去把所有 ac 都当搜索返回影片列表(vod_name)，App 读不到联想词(name) → 右侧建议空白。
# 这里补一个轻量联想接口：词库=聚合池真实片名 + 搜索历史 + 内置种子，按关键词包含匹配，
# 全程本地内存、不打源、毫秒级；命中屏蔽词的剧名不给，避免未成年人保护被联想绕过。
_SUGGEST_MAX = 10

def agg_suggest(wd, limit=None):
    """搜索页右侧「相关剧名」联想：返回 list[].name，供 TVBox quickSearch 直接点选搜索。

    两种输入都支持：
      - 拼音/首字母（DX→多喜一家人、XYX→小羊肖恩3怪兽来袭）：复用 pinyin_index 的两层索引；
      - 中文片段：片名/历史词子串匹配。
    词库=聚合池真实片名 + 搜索历史 + 内置种子；全程本地内存、不打源、毫秒级。
    """
    wd = str(wd or "").strip()
    if not wd:
        return {"code": 1, "list": []}
    limit = max(1, min(20, int(limit or _SUGGEST_MAX)))
    low = wd.lower()
    names = []
    seen = set()

    def add(nm, score):
        nm = str(nm or "").strip()
        if not nm or nm in seen:
            return
        seen.add(nm)
        names.append((nm, score))

    is_py = bool(re.fullmatch(r"[A-Za-z][A-Za-z0-9]{0,23}", wd))
    if is_py and _f.get("pinyin_on", True):
        # 拼音/首字母联想：精确 > 前缀；pool 优先于回退词库
        q = re.sub(r"[^a-z0-9]", "", low)
        pool_idx, fb_idx = pinyin_index()
        for idx, base in ((pool_idx, 100), (fb_idx, 60)):
            exact, prefix = [], []
            for k, ws in idx.items():
                if k == q:
                    exact.extend(ws)
                elif k.startswith(q):
                    prefix.extend(ws)
            for nm in exact:
                add(nm, base + 20)
            for nm in prefix:
                add(nm, base)
    else:
        # 中文片段联想
        try:
            with _agg["lock"]:
                pools = list(_agg["pool"].values())
            for _ts, out in pools:
                if not isinstance(out, dict):
                    continue
                for v in (out.get("list") or []):
                    nm = str((v or {}).get("vod_name") or "").strip()
                    if nm and low in nm.lower():
                        add(nm, 100)
        except Exception:
            pass
        try:
            for w, st in _search_stats.items():
                nm = str(w or "").strip()
                if nm and low in nm.lower():
                    add(nm, 50 + min(20, int((st or {}).get("n") or 0)))
        except Exception:
            pass

    # 内置种子兜底（拼音命中用 _word_pinyin，中文命中用子串）
    for nm in _PY_SEED:
        ini, full = _word_pinyin(nm)
        if (is_py and (low == ini.lower() or ini.lower().startswith(low)
                       or low == full.lower() or full.lower().startswith(low))) \
                or (not is_py and low in nm.lower()):
            add(nm, 30)

    # 严格过滤（用户定规则）：词库/擦边词/被拦历史词一律拦截并记录，只有人工放行白名单例外
    kept = [(nm, sc) for nm, sc in names if not strict_hit(nm)]
    kept.sort(key=lambda x: (-x[1], len(x[0])))
    # 兼容两种解析：苹果CMS 采集源的 ac=suggest 返回的是 list[].vod_name（实测猫眼/光速都这样），
    # 少数皮肤读 list[].name。两个键一起给，否则电视端右侧建议仍然空白。
    out = [{"id": str(i + 1), "vod_id": str(i + 1), "name": nm, "vod_name": nm}
           for i, (nm, _sc) in enumerate(kept[:limit])]
    return {"code": 1, "msg": "data list", "page": 1, "pagecount": 1,
            "limit": str(limit), "total": len(out), "list": out}


def agg_detail_page(ids_raw, ac="videolist"):
    try:
        out = merge_detail("ac=%s&ids=%s" % (ac, ids_raw), ids_raw, timeout=8)
    except Exception as e:
        print("[agg] detail fail:", e, flush=True)
        out = {"code": 0, "msg": "详情获取失败", "list": [], "total": 0}
    # 详情兜底过滤：客户端直接拿 id 请求时也不放行被屏蔽的片子
    try:
        lst = out.get("list") or []
        kept = [v for v in lst if isinstance(v, dict)
                and not bad_video(v, deep=True)]
        if len(kept) != len(lst):
            out["list"] = kept
            out["total"] = len(kept)
            if not kept:
                out["msg"] = "无数据"
    except Exception:
        pass
    # 整条 id 都指向已停用 / 冷却中的源：给个明确提示，别让机顶盒一直转圈
    if not (out.get("list") or []):
        try:
            ks = [k for k in (_agg_id_unpack(t.strip())[0]
                              for t in str(ids_raw).split(",") if t.strip()) if k]
            if ks and not any(_src_usable(k) for k in ks):
                out["msg"] = "该资源来自已停用源，请返回重新搜索"
        except Exception:
            pass
    return out


def agg_empty(msg="无数据"):
    return {"code": 0, "msg": msg, "page": 1, "pagecount": 1, "limit": "20",
            "total": 0, "list": []}


# ---------------- 采集调度：定时预采集，采完即停 ----------------
# 之前的模式是「客户端一浏览就回源 + 缓存 10 分钟」，机器一多就变成不停重复抓取。
# 这里改成两段式：①到点跑一轮预算好的预采集，跑完立刻退出线程（不常驻、不循环）；
# ②客户端浏览只在「按需采集」打开时才回源，关掉就只读已有缓存。
ACQ_FILE = os.path.join(CACHE_DIR, "aggcollect.json")
ACQ_LOG = 20
ACQ_WORKERS = 2            # 预采集并发（压低，避免整轮把宽带打满）
ACQ_BOOT_DELAY = 90        # 启动后等分类树建好再开始首轮预采集
_acq = {"running": False, "started": 0.0, "finished": 0.0, "next": 0.0,
        "stop": False, "cur": "", "done": 0, "total": 0, "cats": 0, "items": 0,
        "failed": 0, "abort": "", "trigger": "", "last": {}, "log": [],
        "cat_ts": {}, "dirty": False, "lock": threading.Lock()}


def acq_load():
    try:
        with open(ACQ_FILE, "r", encoding="utf-8") as fp:
            d = json.load(fp)
        with _acq["lock"]:
            _acq["last"] = d.get("last") or {}
            _acq["log"] = [x for x in (d.get("log") or []) if isinstance(x, dict)][-ACQ_LOG:]
            _acq["next"] = float(d.get("next") or 0)
            _acq["cat_ts"] = {str(k): float(v or 0)
                              for k, v in (d.get("catTs") or {}).items()}
    except Exception:
        pass


def acq_save(force=False):
    if not force and not _acq.get("dirty"):
        return
    with _acq["lock"]:
        data = {"ts": time.time(), "next": _acq["next"],
                "last": _acq["last"], "log": _acq["log"][-ACQ_LOG:],
                "catTs": dict(_acq.get("cat_ts") or {})}
        _acq["dirty"] = False
    tmp = ACQ_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as fp:
            json.dump(data, fp, ensure_ascii=False)
        os.replace(tmp, ACQ_FILE)
    except Exception as e:
        print("[aggcollect] save fail:", e, flush=True)


def acq_log(text, kind="", **kw):
    it = {"ts": time.time(), "kind": kind, "text": text}
    it.update(kw)
    with _acq["lock"]:
        _acq["log"].append(it)
        _acq["log"] = _acq["log"][-ACQ_LOG:]
        _acq["dirty"] = True


def acq_next_time(at="", sec=3600, base=None):
    """下次采集时间：填了 HH:MM 按每天这个点，否则按间隔（秒）"""
    now = time.time() if base is None else float(base)
    at = str(at or "").strip()
    if at:
        try:
            hh, mm = [int(x) for x in re.split(r"[:：]", at)[:2]]
        except Exception:
            return now + max(60, int(sec))
        lt = time.localtime(now)
        t = time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday,
                         max(0, min(23, hh)), max(0, min(59, mm)), 0, 0, 0, -1))
        if t <= now + 30:
            t += 86400
        return t
    return now + max(60, int(sec))


def agg_collect_cats():
    """预采集用的分类表：跟分类栏一样按排序/显隐/屏蔽过滤，但**保留空分类**
    （空分类正是要预采集去填的，用 agg_cats_visible 会把它们排除掉，永远填不上）"""
    cats = list(_agg["cats"])
    idx = {nm: i for i, nm in enumerate(_f.get("agg_cat_order") or [])}
    if idx:
        cats.sort(key=lambda c: idx.get(c["type_name"], 9999))
    if _f.get("filter_on", True) and _f.get("cats_on", True):
        cats = [c for c in cats if not bad_cat(c["type_name"])]
    off = _f.get("agg_cat_off") or set()
    if off:
        top_off = {str(c["type_id"]) for c in cats
                   if not c.get("type_pid") and c["type_name"] in off}
        cats = [c for c in cats
                if c["type_name"] not in off and str(c.get("type_pid") or "") not in top_off]
    return cats


def acq_targets(scope=None, hot=None, maxn=None):
    """本轮预采集哪些分类：top=只大分类 / hot=大分类+前 N 个细分类 / all=全部细分类"""
    scope = str(scope or _f.get("agg_auto_scope") or "hot").lower()
    hot = int(_f.get("agg_auto_n") if hot is None else hot)
    maxn = int(_f.get("agg_auto_max") if maxn is None else maxn)
    try:
        vis = agg_collect_cats()
    except Exception as e:
        print("[aggcollect] 分类表读取失败: %s" % str(e)[:80], flush=True)
        vis = []
    tops = [c for c in vis if not c.get("type_pid")]
    subs = [c for c in vis if c.get("type_pid")]
    ct = _acq.get("cat_ts") or {}
    if scope == "top":
        picked = tops
    elif scope == "all":
        picked = tops + subs
    else:
        # 热分类里优先挑「最久没采」的细分类，源多的优先当次级条件
        subs.sort(key=lambda c: (float(ct.get(str(c.get("type_id"))) or 0),
                                 -len(agg_map_on(c.get("type_id")))))
        picked = tops + subs[:max(0, hot)]
    # 轮转：上次采得越久越先采。预算不够被截断时，下一轮自然从后面接着采，
    # 不会再出现「每次只采前 N 个、后面永远轮不到」的饿死
    picked.sort(key=lambda c: (float(ct.get(str(c.get("type_id"))) or 0),
                               -len(agg_map_on(c.get("type_id")))))
    return [{"tid": str(c.get("type_id")), "name": str(c.get("type_name") or ""),
             "pid": str(c.get("type_pid") or "")} for c in picked][:max(1, maxn)]


def acq_snapshot():
    c = {"on": bool(_f.get("agg_auto_on")), "sec": int(_f.get("agg_auto_sec") or 3600),
         "at": str(_f.get("agg_auto_at") or ""), "scope": str(_f.get("agg_auto_scope") or "hot"),
         "hot": int(_f.get("agg_auto_n") or 12), "max": int(_f.get("agg_auto_max") or 80),
         "budget": int(_f.get("agg_auto_budget") or 600),
         "lazy": bool(_f.get("agg_lazy", True)), "ttl": int(agg_pool_ttl())}
    now = time.time()
    with _acq["lock"]:
        snap = {"running": _acq["running"], "cur": _acq["cur"], "done": _acq["done"],
                "total": _acq["total"], "cats": _acq["cats"], "items": _acq["items"],
                "failed": _acq["failed"], "abort": _acq["abort"],
                "trigger": _acq["trigger"],
                "startedTs": _acq["started"], "finishedTs": _acq["finished"],
                "last": dict(_acq["last"] or {}), "log": list(_acq["log"] or [])[-ACQ_LOG:],
                "nextTs": float(_acq["next"] or 0)}
    if snap["running"]:
        snap["elapsed"] = int(max(0, now - (snap["startedTs"] or now)))
        snap["nextIn"] = 0
    else:
        snap["elapsed"] = 0
        snap["nextIn"] = max(0, int(snap["nextTs"] - now)) if snap["nextTs"] else 0
    return {"conf": c, **snap,
            "poolSize": len(_agg.get("pool") or {}),
            "catsTotal": len(agg_collect_cats()),
            "preview": [x["name"] for x in acq_targets()],
            "tops": [c["type_name"] for c in agg_collect_cats() if not c.get("type_pid")]}


def acq_run(trigger="manual", scope=None, hot=None, maxn=None, budget=None):
    """跑一轮预采集（线程体）。跑完把 running 置回 False，不再循环"""
    # 分类树还没建好（刚启动）就先等一下，否则会按残缺的树去采
    for _ in range(20):
        if _agg.get("cats"):
            break
        time.sleep(2)
    tgt = acq_targets(scope, hot, maxn)
    if not tgt:
        # 分类树被网络抖动打空时：不写 last/log 污染历史，也不等满 3 小时，
        # 5 分钟后重试；树真的空了顺手触发一次重建，网络恢复即可自愈。
        print("[aggcollect] 本轮无可用分类（分类树空/正在重建），跳过并 5 分钟后重试", flush=True)
        with _acq["lock"]:
            _acq["running"] = False
            _acq["finished"] = time.time()
            _acq["next"] = time.time() + 300
            _acq["dirty"] = True
        if not (_agg.get("cats") or []):
            try:
                threading.Thread(target=agg_build, kwargs={"force": True}, daemon=True).start()
                print("[aggcollect] 分类树为空，已触发后台重建", flush=True)
            except Exception as e:
                print("[aggcollect] 触发重建失败: %s" % str(e)[:60], flush=True)
        acq_save(True)
        return
    budget = int(_f.get("agg_auto_budget") if budget is None else budget)
    st = time.time()
    with _acq["lock"]:
        _acq.update({"running": True, "started": st, "finished": 0.0, "stop": False,
                     "cur": "", "done": 0, "total": len(tgt), "cats": 0, "items": 0,
                     "failed": 0, "abort": "", "trigger": trigger})
    print("[aggcollect] 开始%s预采集：%d 个分类，预算 %ds"
          % ("自动" if trigger == "auto" else "手动", len(tgt), budget), flush=True)
    ok = empty = 0
    got = 0

    def one(it):
        tid = it["tid"]
        # 强制重抓：清掉基础页缓存与「空分类」标记，让本轮结果覆盖旧数据
        with _agg["lock"]:
            _agg["pool"].pop(tid + "|", None)
            _agg["empty"].pop(tid, None)
        try:
            rows = agg_cat_pool(tid, None, force=True)
            with _acq["lock"]:
                cs = _acq.setdefault("cat_ts", {})
                cs[tid] = time.time()
                if len(cs) > 600:
                    for k in sorted(cs, key=lambda x: cs[x])[:len(cs) - 600]:
                        cs.pop(k, None)
                _acq["dirty"] = True
            return int(len(rows or []))
        except Exception as e:
            print("[aggcollect] %s fail: %s" % (tid, str(e)[:50]), flush=True)
            return -1

    idx = 0
    try:
        while idx < len(tgt):
            if _acq.get("stop"):
                with _acq["lock"]:
                    _acq["abort"] = "手动停止"
                break
            if time.time() - st > budget:
                with _acq["lock"]:
                    _acq["abort"] = "超出本轮时间预算"
                break
            wave = tgt[idx: idx + ACQ_WORKERS]
            idx += len(wave)
            with ThreadPoolExecutor(max_workers=max(1, len(wave))) as ex:
                for it, n in zip(wave, ex.map(one, wave)):
                    with _acq["lock"]:
                        _acq["cur"] = it["name"]
                        _acq["done"] = min(_acq["total"], _acq["done"] + 1)
                    if n > 0:
                        ok += 1
                        got += n
                    elif n == 0:
                        empty += 1
                    with _acq["lock"]:
                        _acq["cats"] = ok + empty
                        _acq["items"] = got
                        _acq["failed"] = empty
            acq_save()
    except Exception as e:
        with _acq["lock"]:
            _acq["abort"] = "异常：%s" % str(e)[:40]
        print("[aggcollect] error:", e, flush=True)
    finally:
        fin = time.time()
        dur = int(fin - st)
        with _acq["lock"]:
            _acq["running"] = False
            _acq["finished"] = fin
            _acq["cur"] = ""
            _acq["cats"] = ok + empty
            _acq["items"] = got
            _acq["failed"] = empty
            last = {"startedTs": st, "finishedTs": fin, "duration": dur,
                    "total": len(tgt), "cats": ok, "empty": empty, "items": got,
                    "abort": _acq["abort"], "trigger": trigger,
                    "scope": str(scope or _f.get("agg_auto_scope") or "hot")}
            _acq["last"] = last
            _acq["next"] = acq_next_time(_f.get("agg_auto_at"), int(_f.get("agg_auto_sec") or 3600), fin)
            _acq["dirty"] = True
        txt = "%s预采集完成：%d/%d 个分类有数据（空 %d 个），共 %d 条，用时 %ds%s" % (
            "自动" if trigger == "auto" else "手动", ok, len(tgt), empty, got, dur,
            "，提前结束：" + last["abort"] if last["abort"] else "")
        print("[aggcollect] " + txt, flush=True)
        acq_log(txt, kind="done", **{k: last[k] for k in ("duration", "items", "cats", "empty", "total")})
        acq_save(True)


def acq_start(trigger="manual", scope=None, hot=None, maxn=None, budget=None):
    with _acq["lock"]:
        if _acq["running"]:
            return {"ok": False, "msg": "上一轮采集还在跑"}
    threading.Thread(target=acq_run,
                     kwargs={"trigger": trigger, "scope": scope, "hot": hot,
                             "maxn": maxn, "budget": budget}, daemon=True).start()
    return {"ok": True}


def acq_stop():
    with _acq["lock"]:
        if not _acq["running"]:
            return {"ok": False, "msg": "当前没有正在跑的采集"}
        _acq["stop"] = True
    return {"ok": True}


def acq_loop():
    """采集调度专用线程：跟 CMS/图片预热分开，预热再慢也不会拖住定时采集"""
    time.sleep(ACQ_BOOT_DELAY)
    while True:
        try:
            agg_tick()
            acq_save()
        except Exception as e:
            print("[aggcollect] tick error:", e, flush=True)
        time.sleep(15)


def agg_tick():
    """warm_loop 每 15 秒调一次：到点起一轮，跑完就等下一次（不常驻抓取）"""
    if not _f.get("agg_auto_on") or _acq.get("running"):
        return
    if not _f.get("agg_on", True):
        return
    now = time.time()
    if now < float(_acq.get("next") or 0):
        return
    with _acq["lock"]:
        _acq["next"] = acq_next_time(_f.get("agg_auto_at"), int(_f.get("agg_auto_sec") or 3600), now)
        _acq["dirty"] = True
    acq_start(trigger="auto")


def cms_store(ck, out, ctype, cacheable=True):
    if not cacheable:
        return
    with _cms_lock:
        _cms_cache[ck] = (time.time(), out, ctype)
        total = sum(len(v[1]) for v in _cms_cache.values())
        while total > CMS_BUDGET and len(_cms_cache) > 1:
            old = min(_cms_cache, key=lambda x: _cms_cache[x][0])
            total -= len(_cms_cache.pop(old)[1])
        while len(_cms_cache) > 400 and len(_cms_cache) > 1:
            old = min(_cms_cache, key=lambda x: _cms_cache[x][0])
            _cms_cache.pop(old, None)


_cls_pid = {}                  # key -> {type_id: type_pid}（父分类判定用）
_cls_pid_lock = threading.Lock()


def cls_children(key, meta, tid):
    """返回分类 tid 的子分类 id 列表（依据 ac=class 里的 type_pid），无子分类返回 []"""
    try:
        tid = int(tid)
    except Exception:
        return []
    with _cls_pid_lock:
        m = _cls_pid.get(key)
    if m is None:
        try:
            out, _ct = cms_build(key, "ac=class", meta, True)
            d = json.loads(out.decode("utf-8", "ignore"))
            m = {str(c.get("type_id")): str(c.get("type_pid") or 0)
                 for c in (d.get("class") or []) if isinstance(c, dict) and c.get("type_id") is not None}
        except Exception:
            m = {}
        with _cls_pid_lock:
            _cls_pid[key] = m
    try:
        kids = [int(k) for k, v in m.items() if str(v) == str(tid) and int(k) != tid]
    except Exception:
        kids = []
    return sorted(kids)


def cms_build_parent(key, meta, query, tid, pg, kids, timeout=15):
    """父分类（如魔都「连续剧」「电影」）上游本身无内容、内容挂在子分类：
    并行取各子分类同页码，按更新时间合并成一页；结果照常写缓存，后台静默刷新同样走这条路"""
    pg = max(1, int(pg or 1))

    def one(kid):
        try:
            cq = re.sub(r"(^|&)t=\d+", r"\1t=%d" % kid, query)
            out, _ = cms_build(key, cq, meta, True, timeout)
            d = json.loads(out.decode("utf-8", "ignore"))
            return int(d.get("total") or 0) or len(d.get("list") or []), (d.get("list") or [])
        except Exception:
            return 0, []

    total, items = 0, []
    with ThreadPoolExecutor(max_workers=min(8, len(kids))) as ex:
        for t_n, lst in ex.map(one, kids[:16]):
            total += t_n
            items.extend(lst)
    items.sort(key=lambda v: (str(v.get("vod_time") or ""), str(v.get("vod_id") or "")), reverse=True)
    out = {"code": 1, "msg": "list", "page": pg,
           "pagecount": max(1, (total + 19) // 20), "limit": "20",
           "total": total, "list": items[:20]}
    body = json.dumps(out, ensure_ascii=False).encode()
    cms_store((key, query), body, "application/json; charset=utf-8", True)
    print("[parent] %s t=%d 合并 %d 个子分类 → %d 条 (total %d)" % (key, tid, len(kids), len(items[:20]), total), flush=True)
    return body, "application/json; charset=utf-8"


def cms_build(key, query, meta, cacheable=True, timeout=15):
    """请求上游 CMS，过滤分类/条目，改写封面地址，并写入缓存"""
    ck = (key, query)
    # 父分类（type_pid 指向它、自身无内容）→ 直接合并子分类，不去请求上游这个空分类
    tm = re.search(r"(?:^|&)t=(\d+)(?:&|$)", query)
    if tm and "ac=videolist" in query:
        _kids = cls_children(key, meta, int(tm.group(1)))
        if _kids:
            _pg = re.search(r"(?:^|&)pg=(\d+)(?:&|$)", query)
            return cms_build_parent(key, meta, query, int(tm.group(1)),
                                    int(_pg.group(1)) if _pg else 1, _kids, timeout)
    t0 = time.time()
    if meta.get("custom"):
        # 自定义源：网关内直接转换（标准CMS取上游 / 红果转苹果CMS），不再发 HTTP 给自己
        try:
            data = custom_fetch(meta["api"].split("/custom/", 1)[1].rstrip("?").split("?", 1)[0], query, timeout)
        except Exception as e:
            fo_note(key, False, str(e)[:50] or "自定义源取数失败")
            raise
    else:
        url = meta["api"] + ("?" + query if query else "")
        req = urllib.request.Request(url, headers={"User-Agent": "TVBox/1.0.0"})
        try:
            raw = urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", "ignore")
        except Exception as e:
            fo_note(key, False, str(e)[:50] or "上游请求失败")
            raise
        _stats["slow"] = _stats.get("slow", 0) + (1 if time.time() - t0 > 3 else 0)
        try:
            data = json.loads(raw)
        except Exception:
            fo_note(key, False, "上游返回非 JSON")
            out = raw.encode()
            cms_store(ck, out, "text/plain; charset=utf-8", cacheable)
            return out, "text/plain; charset=utf-8"
    fo_note(key, True)
    if isinstance(data, dict):
        if isinstance(data.get("class"), list):
            if cacheable and data["class"]:
                cls_map_learn(key, data["class"])
                data["class"] = cls_map_fill(key, data["class"])
            b = len(data["class"])
            data["class"] = [c for c in data["class"] if isinstance(c, dict)
                             and not bad_cat(c.get("type_name") or c.get("name"))]
            if cacheable:
                bump_key(ck[0] + "|" + ck[1] + "|class", "cat", b - len(data["class"]))
            else:
                bump("cat", b - len(data["class"]))
        if isinstance(data.get("list"), list):
            b = len(data["list"])
            kept = [v for v in data["list"]
                    if not isinstance(v, dict) or not bad_cat_item(v.get("type_name") or "")]
            kept2 = [v for v in kept
                     if not isinstance(v, dict) or not bad_video(v, deep=True)]
            if cacheable:
                bump_key(ck[0] + "|" + ck[1] + "|list", "cat", b - len(kept))
                bump_key(ck[0] + "|" + ck[1] + "|list", "title", len(kept) - len(kept2))
            else:
                bump("cat", b - len(kept))
                bump("title", len(kept) - len(kept2))
            data["list"] = kept2
            for v in data["list"]:
                if isinstance(v, dict):
                    proxify_item(v, meta.get("api") or "", key)
    out = json.dumps(data, ensure_ascii=False).encode()
    cms_store(ck, out, "application/json; charset=utf-8", cacheable)
    return out, "application/json; charset=utf-8"


_bg = {"running": set()}
_bg_lock = threading.Lock()


def cms_refresh_async(key, query, meta, ck):
    with _bg_lock:
        if ck in _bg["running"]:
            return
        _bg["running"].add(ck)
    try:
        cms_build(key, query, meta, True)
    except Exception:
        pass
    finally:
        with _bg_lock:
            _bg["running"].discard(ck)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        enc = None
        if len(body) > 1024 and "gzip" in (self.headers.get("Accept-Encoding") or "").lower():
            body = gzip.compress(body, 6)
            enc = "gzip"
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        if enc:
            self.send_header("Content-Encoding", enc)
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)
        self._sent = len(body)      # 实际出向字节（gzip 后），供流量统计计量

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj, ensure_ascii=False).encode())

    def do_GET(self):
        t0 = time.time()
        reload_config()
        _stats["requests"] += 1
        p = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(p.query)
        try:
            # 单管理页：/api/peer/<port>/xxx 转发给同容器的另一个实例
            if p.path.startswith("/api/peer/"):
                return self._peer_proxy(p, None)
            if p.path in ("/", "/index.html"):
                # 同一个地址两边用：浏览器打开 = 后台页面；TVBox 类 App 拉配置 = 直接给 JSON。
                # 判定顺序：① 机顶盒特征 UA 一律给配置；② 明确要 text/html 的才是浏览器；
                # ③ 其它一律给配置 —— 有些机顶盒的 UA 既不是 okhttp 也不是 dalvik（Lavf/ExoPlayer/厂商定制），
                # 以前会被当成浏览器返回 140KB 的管理页，机顶盒解析失败，表现为「获取不到配置」。
                ua0 = (self.headers.get("User-Agent") or "").lower()
                acc = (self.headers.get("Accept") or "").lower()
                box_ua = any(k in ua0 for k in (
                    "okhttp", "dalvik", "tvbox", "fongmi", "_movie", "/movie",
                    "exoplayer", "lavf", "kodi", "vlc", "gohttp"))
                is_browser = ua0.startswith("mozilla") and ("text/html" in acc) and not box_ua
                if is_browser:
                    return self._send(200, render_admin().encode("utf-8"), "text/html; charset=utf-8")
                print("[gate] %s UA分派→配置 ua=%s accept=%s"
                      % ((self.client_address or ("?", 0))[0], ua0[:40] or "-", acc[:24] or "-"), flush=True)
                return self.handle_tvbox()
            if p.path == "/logo.png":
                return self.handle_logo()
            if p.path == "/img":
                return self.handle_img(qs)
            if p.path in ("/api", "/api/"):
                return self._json(api_index())
            if p.path == "/api/reqlog":
                return self._json({"ok": True, "list": list(_reqlog)})
            if p.path == "/api/instance":
                return self._json(instance_info())
            if p.path == "/api/tvbox/preview":
                return self._json(tvbox_preview())
            if p.path == "/api/settings":
                return self._json({"ok": True,
                                   "sourceSyncMinutes": _f.get("sync_min", 5),
                                   "backupOnSave": bool(_f.get("backup")),
                                   "backupKeep": _f.get("keep", 5),
                                   "tvboxMode": str(_f.get("tvbox_mode") or "all"),
                                   "tvboxExtraSources": int(_f.get("tvbox_extra") or 5),
                                   "aggInTvbox": bool(_f.get("agg_tvbox")),
                                   "tmdbEnabled": bool(_f.get("tmdb_on", True)),
                                   "filterEnabled": bool(_f.get("filter_on", True)),
                                   "categoryFilterEnabled": bool(_f.get("cats_on", True)),
                                   "titleFilterEnabled": bool(_f.get("titles_on", True)),
                                   "tmdbHit": _stats["thit"], "tmdbMiss": _stats["tmiss"],
                                   "sourceSyncEnabled": bool(_f.get("sync_on", True)),
                                   "imageCacheEnabled": bool(_f.get("img_on", True)),
                                   "imgEntries": img_stats()["n"],
                                   "imgMB": round(img_stats()["b"] / 1048576.0, 1),
                                   "imageCacheMaxMB": int(_f.get("img_max_mb") or 256),
                                   "imageCacheKeepDays": int(_f.get("img_keep_days") or 30),
                                   "imageCacheLiveHours": int(_f.get("img_live_hours") or 6),
                                   "tmdbCacheKeepDays": int(_f.get("tmdb_keep_days") or 60),
                                   "cacheMaxMB": int(_f.get("cache_max_mb") or 512),
                                   "cacheAutoCleanEnabled": bool(_f.get("cache_auto_clean", True)),
                                   "tvboxRefreshMinutes": _f.get("tvcache_min", 5),
                                   "tvboxCacheAgo": (time.time() - _luna["ts"]) if _luna["ts"] else None,
                                   "tvboxBuildSec": round(_luna["dur"], 2),
                                   "logoUpdated": logo_updated(),
                                   "onlineIdleMinutes": int(_f.get("idle_min") or 5),
                                   "ignoreDevices": sorted(_f.get("ignore_dev") or []),
                                   "lastSyncAgo": (time.time() - _sources["ts"]) if _sources["ts"] else None})
            if p.path == "/api/devices":
                return self._json({"ok": True, **devices_snapshot()})
            if p.path == "/api/cache":
                items = cache_items()
                return self._json({"ok": True, "dir": CACHE_DIR, "items": items,
                                   "total": sum(int(x["bytes"]) for x in items),
                                   "maxMB": int(_f.get("cache_max_mb") or 512),
                                   "imgMaxMB": int(_f.get("img_max_mb") or 256),
                                   "imgKeepDays": int(_f.get("img_keep_days") or 30),
                                   "imgLiveHours": int(_f.get("img_live_hours") or 6),
                                   "tmdbKeepDays": int(_f.get("tmdb_keep_days") or 60),
                                   "autoClean": bool(_f.get("cache_auto_clean", True)),
                                   "hk": dict(CACHE_HK)})
            if p.path == "/api/search_stats":
                return self._json(searchstats_snapshot())
            if p.path == "/api/tmdb_test":
                t0 = time.time()
                if not TMDB_TOKEN:
                    return self._json({"ok": False, "ms": 0, "error": "未配置 TMDB 令牌"})
                try:
                    _tmdb_api("/search/multi", query="test", language=TMDB_LANG)
                    return self._json({"ok": True, "ms": round((time.time() - t0) * 1000),
                                       "enabled": bool(_f.get("tmdb_on", True))})
                except Exception as e:
                    return self._json({"ok": False, "ms": round((time.time() - t0) * 1000),
                                       "error": str(e)[:80]})
            if p.path == "/health":
                return self._json({"ok": True, "cats": len(_f["cats"]), "titles": len(_f["titles"]),
                                   "lex": len(_lex.get("words") or []),
                                   "sources": len(sources_cached())})
            if p.path == "/api/status":
                mm = month_rec()
                return self._json({"ok": True, "uptime": time.time() - START_TS,
                                   "port": LISTEN_PORT, "version": ADMIN_VER,
                                   "instance": "全分类实例" if OPEN_MODE else "屏蔽过滤实例",
                                   "tvboxMode": str(_f.get("tvbox_mode") or "all"),
                                   "tvboxModeEff": tvbox_mode_eff(),
                                   "tvboxExtra": int(_f.get("tvbox_extra") or 5),
                                   "cats": len(_f["cats"]), "titles": len(_f["titles"]),
                                   "sources": len(sources_cached()),
                                   "sourcesEnabled": len([k for k in sources_cached() if not src_off(k)]),
                                   "blocked": _stats["blocked"], "requests": _stats["requests"],
                                   "blockedCat": _stats["bcat"], "blockedTitle": _stats["btitle"],
                                   "lexHits": int(_stats.get("lexHits") or 0),
                                   "lexOn": bool(_f.get("lex_on", True)),
                                   "lexVer": str((_lex.get("meta") or {}).get("ver") or ""),
                                   "lexCount": len(_lex.get("words") or []),
                                   "lexUpdated": float((_lex.get("meta") or {}).get("updated") or 0),
                                   "statsSince": _stats_p["since"], "statsMonth": stats_month_key(),
                                   "monthCat": mm["cat"], "monthTitle": mm["title"],
                                   "monthHit": mm["hit"], "monthMiss": mm["miss"],
                                   "statsMonths": sorted(_stats_p["months"]),
                                   "logoUpdated": logo_updated(),
                                   "lastSyncAgo": (time.time() - _sources["ts"]) if _sources["ts"] else None,
                                   "tvboxCacheAgo": (time.time() - _luna["ts"]) if _luna["ts"] else None,
                                   "tvboxBuildSec": round(_luna["dur"], 2),
                                   "slowCms": _stats.get("slow", 0),
                                   "cmsEntries": len(_cms_cache),
                                   "cmsMB": round(sum(len(v[1]) for v in _cms_cache.values()) / 1048576, 1),
                                   "imgEntries": img_stats()["n"],
                                   "imgMB": round(img_stats()["b"] / 1048576.0, 1),
                                   "filterOn": bool(_f.get("filter_on", True)),
                                   "adultMode": bool(ADULT_MODE),
                                   "tmdbOn": bool(_f.get("tmdb_on", True)),
                                   "catsOn": bool(_f.get("cats_on", True)),
                                   "titlesOn": bool(_f.get("titles_on", True)),
                                   "syncOn": bool(_f.get("sync_on", True)),
                                   "imgOn": bool(_f.get("img_on", True)),
                                   "tmdbHit": _stats["thit"], "tmdbMiss": _stats["tmiss"],
                                   "tmdbErr": _tmdb["err"], "tmdbN": len(_tmdb["map"]),
                                   "idleMin": int(_f.get("idle_min") or 5),
                                   "devices": devices_snapshot(),
                                   "traffic": flow_snapshot()})
            if p.path == "/api/customsrc":
                # 手动源单独下发，不再算采集源：inUse 表示是否已在 TVBOX 订阅里启用
                items = [{**x, "inUse": bool(x.get("enabled", True)), "api": x["api"]}
                         for x in (_f.get("custom") or [])]
                return self._json({"ok": True, "items": items,
                                   "self": SELF,
                                   "catalog": sorted(x["id"] for x in (_f.get("custom") or [])
                                                     if x.get("enabled", True))})
            if p.path == "/api/config":
                c = read_config_file()
                return self._json({"categories": c.get("categories") or list(DEFAULT_CATS),
                                   "titles": c.get("titles") or list(DEFAULT_TITLES),
                                   "disabledSources": c.get("disabledSources") or [],
                                   "sourceOrder": c.get("sourceOrder") or [],
                                   "sourceLimit": c.get("sourceLimit", 0) or 0,
                                   "activeSource": c.get("activeSource", "") or "",
                                   "tvboxMode": str(_f.get("tvbox_mode") or "all"),
                                   "tvboxExtraSources": int(_f.get("tvbox_extra") or 5),
                                   "aggInTvbox": bool(_f.get("agg_tvbox")),
                                   "autoFailover": bool(_f.get("fo_on", True)),
                                   "failoverThreshold": fo_thresh(),
                                   "backupSources": list(_f.get("fo_list") or []),
                                   "filterEnabled": bool(_f.get("filter_on", True)),
                                   "categoryFilterEnabled": bool(_f.get("cats_on", True)),
                                   "titleFilterEnabled": bool(_f.get("titles_on", True)),
                                   "tmdbEnabled": bool(_f.get("tmdb_on", True)),
                                   "searchAllSources": bool(_f.get("search_all", True)),
                                   "searchMerge": bool(_f.get("search_merge", False)),
                                   "searchLimit": int(_f.get("search_limit") or 0),
                                   "pinyinSearchOn": bool(_f.get("pinyin_on", True)),
                                   "pinyinAliases": list(_f.get("pinyin_aliases") or []),
                                   "sourceHealthEnabled": bool(_f.get("sh_on", True)),
                                   "sourceHealthInterval": int(_f.get("sh_sec") or 600),
                                   "sourceHealthFail": int(_f.get("sh_fail") or 3),
                                   "sourceHealthRecover": int(_f.get("sh_ok") or 2),
                                   "sourceHealthTimeout": int(_f.get("sh_to") or 10),
                                   "lineMergeEnabled": bool(_f.get("line_merge", True)),
                                   "lineMax": int(_f.get("line_max") or 20),
                                   "lineRankMode": str(_f.get("line_rank") or "direct"),
                                   "lineProbeEnabled": bool(_f.get("line_probe_on", True)),
                                   "lineDedupeEnabled": bool(_f.get("line_dedupe", True))})
            if p.path == "/api/sources":
                order = {k: i for i, k in enumerate(_f["order"])}
                eff = {k: i for i, k in enumerate(ordered_source_keys("deliver"))}
                items = [{"key": k, "name": v["name"], "disabled": src_off(k),
                          "autoOff": k in _sh["auto"],
                          "manualOff": k in _f["disabled"],
                          "lunaOff": bool(v.get("disabled")),
                          "avgMs": (lambda m: int(sum(m) / len(m)) if m else 0)(
                              [int(x) for x in ((_sh["items"].get(k) or {}).get("msh") or []) if x]),
                          "lastMs": int((_sh["items"].get(k) or {}).get("ms") or 0),
                          "pos": eff.get(k, len(eff)) + 1 if k in eff else 0}
                         for k, v in sources_cached().items()]
                asort_on = bool(_f.get("asort_on")) and str(_f.get("asort_scope") or "all") in ("all", "deliver")
                if asort_on:      # 自动排序开启：列表顺序 = 实际下发顺序（停用源没有排位，自然落到最后）
                    items.sort(key=lambda x: (eff.get(x["key"], 9999), order.get(x["key"], 9999)))
                else:             # 手动排序：停用的源沉底，别夹在能用的源中间
                    items.sort(key=lambda x: (1 if x["disabled"] else 0,
                                              order.get(x["key"], len(order) + 100)))
                keys = [x["key"] for x in items if not x["disabled"]]
                delivered = pick_delivered(keys)
                return self._json({"ok": True, "sources": items,
                                   "total": len(items), "enabled": len(keys),
                                   "delivered": len(delivered),
                                   "searchAllSources": bool(_f.get("search_all", True)),
                                   "searchLimit": int(_f.get("search_limit") or 0),
                                   "searchPrimary": fo_primary(),
                                   "primary": fo_primary(),
                                   "configuredPrimary": fo_conf_primary(),
                                   "failoverActive": bool(fo_active()),
                                   "failoverSince": _fo.get("since") or 0,
                                   "failoverSwitches": int(_fo.get("switches") or 0),
                                   "failoverLog": list(_fo.get("log") or [])[-8:][::-1],
                                   "failoverFail": {k: dict(v) for k, v in (_fo.get("fail") or {}).items()},
                                   "autoFailover": bool(_f.get("fo_on", True)),
                                   "failoverThreshold": fo_thresh(),
                                   "backupSources": list(_f.get("fo_list") or []),
                                   "backupChain": fo_backups(),
                                   "searchExtraTotal": len(search_extras()),
                                   "searchSources": _search_breadth(),
                                   "asort": {"on": bool(_f.get("asort_on")),
                                             "mode": str(_f.get("asort_mode") or "avg"),
                                             "min": int(_f.get("asort_min") or 2),
                                             "scope": str(_f.get("asort_scope") or "all"),
                                             "failLast": bool(_f.get("asort_fail_last", True))}})
            if p.path == "/api/probe":
                return self.handle_probe((qs.get("text") or [""])[0])
            if p.path == "/api/test":
                return self.handle_test((qs.get("q") or [""])[0])
            if p.path == "/api/tvbox":
                return self.handle_tvbox()
            if p.path in ("/agg", "/agg/", "/agg/api.php/provide/vod", "/api.php/provide/vod"):
                return self.handle_agg(qs)
            if p.path == "/api/agg":
                agg_build()
                with _agg["lock"]:
                    pool_n = len(_agg["pool"])
                return self._json({"ok": True, "enabled": bool(_f.get("agg_on", True)),
                                   "url": SELF + "/agg",
                                   "browseSources": int(_f.get("agg_browse") or 8),
                                   "searchSources": int(_f.get("agg_search") or 0),
                                   "inTvbox": bool(_f.get("agg_tvbox")),
                                   "tvSubs": bool(_f.get("agg_tvsub")),
                                   "homeCat": str(_f.get("agg_home") or ""),
                                   "pageSize": int(_f.get("agg_page") or 20),
                                   "topPages": int(_f.get("agg_top_pg") or 1),
                                   "subPages": int(_f.get("agg_sub_pg") or 1),
                                   "subSources": int(_f.get("agg_sub_src") or 12),
                                   "fillOn": bool(_f.get("agg_fill", True)),
                                   "fillMax": int(_f.get("agg_fill_max") or 20),
                                   "autoOn": bool(_f.get("agg_auto_on")),
                                   "autoSec": int(_f.get("agg_auto_sec") or 3600),
                                   "autoAt": str(_f.get("agg_auto_at") or ""),
                                   "autoScope": str(_f.get("agg_auto_scope") or "hot"),
                                   "autoHot": int(_f.get("agg_auto_n") or 12),
                                   "autoMax": int(_f.get("agg_auto_max") or 80),
                                   "autoBudget": int(_f.get("agg_auto_budget") or 600),
                                   "lazyOn": bool(_f.get("agg_lazy", True)),
                                   "cats": _agg["cats"],
                                   "catCount": len(_agg["cats"]),
                                   "topCount": len(_agg["top"]),
                                   "subCount": len(_agg["cats"]) - len(_agg["top"]),
                                   "sourceCount": len(set(k for v in _agg["map"].values() for k in v if src_on(k))),
                                   "poolCount": pool_n,
                                   "builtAgo": (time.time() - _agg["ts"]) if _agg["ts"] else None})
            if p.path == "/api/agg/cats":
                agg_build()
                off = _f.get("agg_cat_off") or set()
                idx = {nm: i for i, nm in enumerate(_f.get("agg_cat_order") or [])}
                cats = sorted(_agg["cats"], key=lambda c: idx.get(c["type_name"], 9999)) \
                    if idx else list(_agg["cats"])
                groups = []
                for c in cats:
                    if c.get("type_pid"):
                        continue
                    subs = [x for x in cats if str(x.get("type_pid") or "") == str(c["type_id"])]
                    groups.append({"name": c["type_name"], "tid": str(c["type_id"]),
                                   "on": c["type_name"] not in off,
                                   "srcN": len(agg_map_on(str(c["type_id"]))),
                                   # 已隐藏的细分类即使当前没有可用源也照旧列出，否则它会在下次保存时被
                                   # 页面「看不见 = 没有勾选」而丢掉隐藏状态，分类树一更新就又冒出来
                                   "subs": [{"name": x["type_name"], "tid": str(x["type_id"]),
                                             "on": x["type_name"] not in off,
                                             "srcN": len(agg_map_on(str(x["type_id"])))}
                                            for x in subs
                                            if agg_map_on(str(x["type_id"])) or x["type_name"] in off]})
                return self._json({"ok": True, "groups": groups,
                                   "order": list(_f.get("agg_cat_order") or []),
                                   "off": sorted(off),
                                   "known": len(_f.get("agg_cat_known") or set())})
            if p.path == "/api/agg/test":
                return self.handle_agg_test((qs.get("q") or [""])[0])
            if p.path == "/api/agg/collect":
                return self._json({"ok": True, **acq_snapshot()})
            if p.path in ("/api/srcstat", "/api/src/health"):
                return self._json(sh_snapshot())
            if p.path == "/api/wordsync":
                return self._json(ws_status())
            if p.path == "/api/lex":
                return self._json(lex_status())
            if p.path in ("/hgplay", "/hgplay.m3u8"):
                return self.handle_hgplay(qs)
            if p.path.startswith("/custom/"):
                cid = urllib.parse.unquote(p.path[len("/custom/"):])
                out = custom_fetch(cid, p.query, timeout=30)
                body = json.dumps(out, ensure_ascii=False).encode()
                return self._send(200, body, "application/json; charset=utf-8")
            if p.path.startswith("/cms/"):
                return self.handle_cms(p)
            self._json({"error": "not found"}, 404)
        except Exception as e:
            try:
                self._json({"error": str(e)}, 502)
            except Exception:
                pass
        finally:
            self.log_access(p, time.time() - t0)

    def log_access(self, p, dur):
        ua0 = (self.headers.get("User-Agent") or "")
        # 机顶盒 App 直接拉 http://NAS:3032（" / "）也算一次数据流：配置 JSON 有时几十 KB
        cfg_fetch = p.path in ("/", "/index.html") and any(
            k in ua0.lower() for k in ("okhttp", "dalvik", "tvbox", "fongmi", "_movie", "/movie"))
        tracked = cfg_fetch or p.path == "/api/tvbox" or p.path.startswith("/cms/") or p.path == "/img"
        if not tracked:
            return
        ua = ua0[:30]
        ip = (self.client_address or ("?", 0))[0]
        # 端口隔离：只计量本实例端口进来的请求（3032 的账本只记 3032，3035 的只记 3035）
        try:
            if int((self.server.server_address or (None, LISTEN_PORT))[1]) != LISTEN_PORT:
                return
        except Exception:
            pass
        flow_note(ip, getattr(self, "_sent", 0))     # 流量：总量全记，服务流量不进设备明细
        if ip not in ignore_hosts() and not _is_docker_gw(ip):   # 网关自身 / NAS LunaTV / 网桥网关不算设备
            dev_touch(ip, ua, p.path)
        if p.path == "/img":       # 封面请求只算活跃，不进控制台日志（太吵）
            return
        print("[req] %s %s%s %.0fms ua=%s" % (ip, p.path, ("?" + p.query) if p.query else "", dur * 1000, ua), flush=True)

    def do_POST(self):
        reload_config()
        p = urllib.parse.urlparse(self.path)
        try:
            n = int(self.headers.get("Content-Length") or 0)
            rawb = self.rfile.read(n) if n else b""
            if p.path.startswith("/api/peer/"):
                return self._peer_proxy(p, rawb)
            raw = rawb.decode("utf-8") if rawb else "{}"
            body = json.loads(raw or "{}")
            if p.path == "/api/config":
                save_config(body)
                return self._json({"ok": True, "cats": len(_f["cats"]), "titles": len(_f["titles"])})
            if p.path == "/api/wordsync":
                # 屏蔽词自动同步：{action: status|on|off|scan|del|clear|restore|promote|promoteone, w?}
                return self._json(ws_action(body))
            if p.path == "/api/lex":
                # 未成年保护词库：{action: status|on|off|auto|hours|skip|exclude|update, hours?, on?, words?}
                return self._json(lex_action(body))
            if p.path == "/api/customsrc":
                # 整表覆盖：前端传 {items:[{id,name,api,type,enabled,order}...]}
                items = body.get("items") if isinstance(body.get("items"), list) else None
                if items is None:
                    return self._json({"ok": False, "error": "items required"}, 400)
                clean = []
                seen = set()
                for x in items:
                    if not isinstance(x, dict):
                        continue
                    api = str(x.get("api") or "").strip()
                    if not api:
                        continue
                    cid = str(x.get("id") or "").strip() or _custom_id(api)
                    if cid in seen:
                        continue
                    seen.add(cid)
                    typ = str(x.get("type") or "cms").strip().lower()
                    clean.append({"id": cid,
                                  "name": str(x.get("name") or "").strip() or "自定义源",
                                  "api": api,
                                  "type": typ if typ in ("cms", "hongguo", "emby") else "cms",
                                  "username": str(x.get("username") or "").strip(),
                                  "password": str(x.get("password") or "").strip(),
                    "enabled": bool(x.get("enabled", True)),
                    "viaCollect": bool(x.get("viaCollect", False)),
                    "order": int(x.get("order") or 0)})
                save_config({"customSources": clean})
                # 源表变了，清掉 CMS/聚合缓存与分类树，避免旧数据残留
                with _cms_lock:
                    _cms_cache.clear()
                with _agg["lock"]:
                    _agg["pool"].clear()
                    _agg["cats"] = []
                    _agg["map"] = {}
                # 立即重建分类树：手动源各自成大类 + 细分类，随后自动采集/分类浏览直接可用
                try:
                    agg_build(force=True)
                except Exception as _e:
                    print("[custom] rebuild cats failed: %s" % str(_e)[:80], flush=True)
                agg_src_prune(rebuild=False)
                return self._json({"ok": True, "items": clean, "count": len(clean),
                                   "cats": len(_agg.get("cats") or [])})
            if p.path == "/api/tvbox/mode":
                m = str(body.get("mode") or _f.get("tvbox_mode") or "all").strip().lower()
                if m not in ("all", "agg", "agg_n"):
                    return self._json({"ok": False, "error": "mode 只能是 all / agg / agg_n"}, 400)
                patch = {"tvboxMode": m}
                if "extraSources" in body:
                    patch["tvboxExtraSources"] = body.get("extraSources")
                if "aggInTvbox" in body:
                    patch["aggInTvbox"] = bool(body.get("aggInTvbox"))
                save_config(patch)
                return self._json(tvbox_preview())
            if p.path == "/api/settings":
                save_config(body)
                return self._json({"ok": True, "sourceSyncMinutes": _f["sync_min"],
                                   "backupOnSave": _f["backup"], "backupKeep": _f["keep"],
                                   "tmdbEnabled": bool(_f.get("tmdb_on", True)),
                                   "sourceSyncEnabled": bool(_f.get("sync_on", True)),
                                   "imageCacheEnabled": bool(_f.get("img_on", True)),
                                   "onlineIdleMinutes": int(_f.get("idle_min") or 5),
                                   "ignoreDevices": sorted(_f.get("ignore_dev") or []),
                                   "imageCacheMaxMB": int(_f.get("img_max_mb") or 256),
                                   "imageCacheKeepDays": int(_f.get("img_keep_days") or 30),
                                   "imageCacheLiveHours": int(_f.get("img_live_hours") or 6),
                                   "tmdbCacheKeepDays": int(_f.get("tmdb_keep_days") or 60),
                                   "cacheMaxMB": int(_f.get("cache_max_mb") or 512),
                                   "cacheAutoCleanEnabled": bool(_f.get("cache_auto_clean", True)),
                                   "tvboxRefreshMinutes": _f.get("tvcache_min", 5)})
            if p.path == "/api/img/clear":
                n, freed = img_clear()
                return self._json({"ok": True, "files": n, "mb": round(freed / 1048576.0, 1)})
            if p.path == "/api/cache/clear":
                tgt = body.get("target") or body.get("key") or ""
                if not tgt and isinstance(body.get("targets"), list):
                    ok_all, msgs = True, []
                    for t in body["targets"]:
                        o, m = cache_clear(t)
                        ok_all = ok_all and o
                        msgs.append(m)
                    return self._json({"ok": ok_all, "msg": "；".join(msgs),
                                       "items": cache_items()})
                ok, msg = cache_clear(tgt)
                return self._json({"ok": ok, "msg": msg, "items": cache_items()})
            if p.path == "/api/cache/clean":
                hk = cache_housekeep(force=True)
                items = cache_items()
                return self._json({"ok": True, "msg": (hk or {}).get("msg") or "",
                                   "hk": hk or {}, "items": items,
                                   "total": sum(int(x["bytes"]) for x in items)})
            if p.path == "/api/stats/reset":
                stats_reset()
                return self._json({"ok": True, "blockedCat": 0, "blockedTitle": 0,
                                   "tmdbHit": 0, "tmdbMiss": 0,
                                   "statsSince": _stats_p["since"], "statsMonth": stats_month_key()})
            if p.path == "/api/traffic/reset":
                flow_reset()
                return self._json({"ok": True, **flow_snapshot()})
            if p.path == "/api/devices/reset":
                devices_reset()
                return self._json({"ok": True, **devices_snapshot()})
            if p.path == "/api/failover/reset":
                fo_reset()
                return self._json({"ok": True, "primary": fo_primary(),
                                   "failoverActive": bool(fo_active())})
            if p.path == "/api/failover/probe":
                k = fo_primary()
                meta = sources_cached().get(k) or {}
                ok, ms, msg = False, 0, "源不存在"
                if meta:
                    t0 = time.time()
                    try:
                        d = _upstream_json(meta, "ac=class", 10)
                        ok = isinstance(d, dict) and bool(d.get("class") or d.get("list"))
                        msg = ("分类 %d 个" % len(d.get("class") or [])) if ok else "返回空分类"
                    except Exception as e:
                        msg = str(e)[:60]
                    ms = int((time.time() - t0) * 1000)
                    fo_note(k, ok, msg)
                # 当前在备源上时，顺手探一下原主源；恢复了就立刻切回去（手动检测不受冷却限制）
                back = ""
                if fo_active():
                    k2 = fo_conf_primary()
                    m2 = sources_cached().get(k2) or {}
                    if m2:
                        try:
                            d2 = _upstream_json(m2, "ac=class", 10)
                            if isinstance(d2, dict) and (d2.get("class") or d2.get("list")):
                                back = k2
                        except Exception:
                            back = ""
                    if back:
                        fo_reset()
                return self._json({"ok": True, "source": k, "alive": ok, "ms": ms,
                                   "detail": msg, "primary": fo_primary(),
                                   "switchedBack": back,
                                   "failoverActive": bool(fo_active())})
            if p.path == "/api/search_stats/reset":
                searchstats_reset()
                return self._json({"ok": True, **searchstats_snapshot()})
            if p.path == "/api/line/probe":
                r = line_probe_batch(body.get("urls") or [])
                return self._json(r)
            if p.path == "/api/sync":
                m = sources_cached(force=True)
                return self._json({"ok": bool(m), "sources": len(m)})
            if p.path == "/api/agg":
                save_config(body)
                return self._json({"ok": True, "enabled": bool(_f.get("agg_on", True)),
                                   "browseSources": int(_f.get("agg_browse") or 8),
                                   "searchSources": int(_f.get("agg_search") or 0),
                                   "inTvbox": bool(_f.get("agg_tvbox")),
                                   "tvSubs": bool(_f.get("agg_tvsub")),
                                   "homeCat": str(_f.get("agg_home") or ""),
                                   "pageSize": int(_f.get("agg_page") or 20),
                                   "topPages": int(_f.get("agg_top_pg") or 1),
                                   "subPages": int(_f.get("agg_sub_pg") or 1),
                                   "subSources": int(_f.get("agg_sub_src") or 12),
                                   "lineMergeEnabled": bool(_f.get("line_merge", True)),
                                   "lineMax": int(_f.get("line_max") or 20),
                                   "lineRankMode": str(_f.get("line_rank") or "direct"),
                                   "lineProbeEnabled": bool(_f.get("line_probe_on", True)),
                                   "lineDedupeEnabled": bool(_f.get("line_dedupe", True))})
            if p.path == "/api/agg/rebuild":
                with _agg["lock"]:
                    _agg["pool"].clear()
                _agg["ts"] = 0
                threading.Thread(target=agg_build, kwargs={"force": True}, daemon=True).start()
                return self._json({"ok": True})
            if p.path == "/api/agg/cats":
                # 分类树会随采集源变化重建：页面只能控制「它渲染出来的那些分类」，
                # 暂时不在树里的分类（源刚停用 / 树正在重建）不能因为一次保存就丢掉隐藏状态，
                # 否则分类树一更新它们又变回显示 → 机顶盒分类栏里「关掉的分类又回来了」。
                names = {str(x).strip() for x in (body.get("aggCatOrder") or []) if str(x).strip()}
                if "aggCatOff" in body:
                    new_off = {str(x).strip() for x in (body.get("aggCatOff") or []) if str(x).strip()}
                    keep = {n for n in (_f.get("agg_cat_off") or set()) if n not in names}
                    body = dict(body)
                    body["aggCatOff"] = sorted(new_off | keep)
                save_config(body)
                return self._json({"ok": True,
                                   "off": sorted(_f.get("agg_cat_off") or set()),
                                   "order": list(_f.get("agg_cat_order") or [])})
            if p.path == "/api/agg/collect":
                act = str(body.get("action") or "save")
                if act == "save":
                    up = {}
                    if "on" in body:
                        up["aggAutoCollectEnabled"] = bool(body.get("on"))
                    if "sec" in body:
                        up["aggAutoInterval"] = max(300, min(86400, int(body.get("sec") or 3600)))
                    if "at" in body:
                        up["aggAutoAt"] = str(body.get("at") or "").strip()
                    if "scope" in body:
                        up["aggAutoScope"] = str(body.get("scope") or "hot")
                    if "hot" in body:
                        up["aggAutoHotCount"] = max(1, min(80, int(body.get("hot") or 12)))
                    if "max" in body:
                        up["aggAutoMaxCats"] = max(1, min(400, int(body.get("max") or 80)))
                    if "budget" in body:
                        up["aggAutoBudget"] = max(60, min(3600, int(body.get("budget") or 600)))
                    if "lazy" in body:
                        up["aggLazyCollectEnabled"] = bool(body.get("lazy"))
                    save_config(up)
                    with _acq["lock"]:
                        _acq["next"] = acq_next_time(_f.get("agg_auto_at"), int(_f.get("agg_auto_sec") or 3600)) \
                            if _f.get("agg_auto_on") else 0
                        _acq["dirty"] = True
                    acq_save(True)
                    return self._json({"ok": True, **acq_snapshot()})
                if act == "start":
                    kw = {"scope": str(body.get("scope") or _f.get("agg_auto_scope") or "hot")}
                    if body.get("hot") is not None:
                        kw["hot"] = int(body.get("hot"))
                    if body.get("max") is not None:
                        kw["maxn"] = int(body.get("max"))
                    if body.get("budget") is not None:
                        kw["budget"] = int(body.get("budget"))
                    r = acq_start("manual", **kw)
                    return self._json({**acq_snapshot(), "ok": bool(r.get("ok")),
                                       "msg": r.get("msg") or ""})
                if act == "stop":
                    r = acq_stop()
                    return self._json({**acq_snapshot(), "ok": bool(r.get("ok")),
                                       "msg": r.get("msg") or ""})
                if act == "clear":
                    # 清零采集记录：日志、上次结果、本轮计数一起归零；不动采集计划（next）与已缓存内容
                    if _acq.get("running"):
                        return self._json({"ok": False, "msg": "正在采集，先点「停止」再清零",
                                           **acq_snapshot()})
                    with _acq["lock"]:
                        _acq["log"] = []
                        _acq["last"] = {}
                        _acq.update({"cur": "", "done": 0, "total": 0, "cats": 0,
                                     "items": 0, "failed": 0, "abort": "",
                                     "trigger": "", "started": 0.0, "finished": 0.0,
                                     "dirty": True})
                    acq_save(True)
                    return self._json({"ok": True, **acq_snapshot()})
            if p.path in ("/api/srcstat", "/api/src/health"):
                act = str(body.get("action") or "save")
                if act == "save":
                    # 只写请求里带了的字段，缺的沿用配置文件里的现有值
                    conf_up = {}
                    if "on" in body:
                        conf_up["sourceHealthEnabled"] = bool(body.get("on"))
                    if "sec" in body:
                        conf_up["sourceHealthInterval"] = max(60, min(86400, int(body.get("sec") or 600)))
                    if "fail" in body:
                        conf_up["sourceHealthFail"] = max(1, min(20, int(body.get("fail") or 3)))
                    if "ok" in body:
                        conf_up["sourceHealthRecover"] = max(1, min(10, int(body.get("ok") or 2)))
                    if "timeout" in body:
                        conf_up["sourceHealthTimeout"] = max(3, min(60, int(body.get("timeout") or 10)))
                    # 排序设置（片源列表 / 源检测页共用这套字段）
                    if "asortOn" in body:
                        conf_up["sourceAutoSortEnabled"] = bool(body.get("asortOn"))
                    if "asortMode" in body:
                        conf_up["sourceAutoSortMode"] = "recent" if str(body.get("asortMode")) == "recent" else "avg"
                    if "asortMin" in body:
                        conf_up["sourceAutoSortMinProbes"] = max(1, min(20, int(body.get("asortMin") or 2)))
                    if "asortScope" in body:
                        conf_up["sourceAutoSortScope"] = str(body.get("asortScope") or "all")
                    if "asortFailLast" in body:
                        conf_up["sourceAutoSortFailLast"] = bool(body.get("asortFailLast"))
                    if not conf_up:
                        return self._json({"ok": True, "conf": sh_conf()})
                    save_config(conf_up)
                    c = sh_conf()
                    if c["on"] and not _sh.get("next"):
                        _sh["next"] = time.time() + 5
                    return self._json({"ok": True, "conf": c,
                                       "asort": {"on": bool(_f.get("asort_on")),
                                                 "mode": str(_f.get("asort_mode") or "avg"),
                                                 "min": int(_f.get("asort_min") or 2),
                                                 "scope": str(_f.get("asort_scope") or "all"),
                                                 "failLast": bool(_f.get("asort_fail_last", True))},
                                       "nextIn": max(0, int(float(_sh.get("next") or 0) - time.time()))})
                if act == "probe":
                    if _sh.get("running"):
                        return self._json({"ok": True, "running": True, "skipped": True})
                    keys = [str(k) for k in (body.get("keys") or []) if str(k).strip()] or None
                    _sh["next"] = time.time() + sh_conf()["sec"]
                    threading.Thread(target=sh_probe_all, kwargs={"keys": keys}, daemon=True).start()
                    return self._json({"ok": True, "running": True})
                if act == "probe_one":
                    k = str(body.get("key") or "")
                    ok, ms, detail = sh_probe_retry(k)
                    r = sh_note(k, ok, ms, detail, probe=True, persist=True)
                    return self._json({"ok": True, "key": k, "alive": ok, "ms": ms,
                                       "detail": detail, "state": _src_state(k),
                                       "dropped": r.get("dropped") or "",
                                       "recovered": r.get("recovered") or ""})
                if act in ("on", "off"):
                    return self._json(sh_set_enabled(str(body.get("key") or ""), act == "on"))
                if act == "clear":
                    with _sh["lock"]:
                        _sh["auto"].clear()
                        for it in _sh["items"].values():
                            it["auto"] = 0.0
                        sh_log("全部自动停用标记已清除")
                        _sh["dirty"] = True
                    sh_save(True)
                    sh_drop_cache()
                    return self._json({"ok": True, "autoKeys": []})
                return self._json({"ok": False, "error": "未知操作"}, 400)
            if p.path == "/api/logo":
                return self.handle_logo_upload(body)
            self._json({"error": "not found"}, 404)
        except Exception as e:
            self._json({"ok": False, "error": str(e)}, 400)

    def handle_logo(self):
        if os.path.exists(LOGO_PATH):
            with open(LOGO_PATH, "rb") as fp:
                data = fp.read()
            ctype = "image/png"
            if data[:3] == b"\xff\xd8\xff":
                ctype = "image/jpeg"
            elif data[:4] == b"RIFF":
                ctype = "image/webp"
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            return self.wfile.write(data)
        try:
            data = urllib.request.urlopen(LUNA + "/logo.png", timeout=10).read()
            return self._send(200, data, "image/png")
        except Exception:
            return self._json({"error": "no logo"}, 404)

    def handle_logo_upload(self, body):
        if body.get("reset"):
            try:
                if os.path.exists(LOGO_PATH):
                    os.remove(LOGO_PATH)
            except Exception as e:
                return self._json({"ok": False, "error": str(e)}, 400)
            _admin["mtime"] = 0.0
            return self._json({"ok": True, "updated": 0})
        d = body.get("data") or ""
        if "," in d:
            d = d.split(",", 1)[1]
        try:
            raw = base64.b64decode(d)
        except Exception:
            return self._json({"ok": False, "error": "base64 解析失败"}, 400)
        if len(raw) < 64:
            return self._json({"ok": False, "error": "图片过小或为空"}, 400)
        if len(raw) > 2 * 1024 * 1024:
            return self._json({"ok": False, "error": "图片超过 2MB"}, 400)
        if not (raw[:8] == b"\x89PNG\r\n\x1a\n" or raw[:3] == b"\xff\xd8\xff" or raw[:4] == b"RIFF"):
            return self._json({"ok": False, "error": "仅支持 PNG / JPG / WebP"}, 400)
        try:
            os.makedirs(os.path.dirname(LOGO_PATH), exist_ok=True)
            with open(LOGO_PATH, "wb") as fp:
                fp.write(raw)
        except Exception as e:
            return self._json({"ok": False, "error": str(e)}, 400)
        return self._json({"ok": True, "updated": logo_updated()})

    def handle_probe(self, text):
        """词库自检：判断一段文字会不会被拦、命中哪一层、命中哪些词（纯本地，不打上游）"""
        t = str(text or "")[:4000]
        if not t.strip():
            return self._json({"ok": False, "error": "text empty"})
        on = bool(_f.get("filter_on", True))
        cat_hit = bool(bad_cat_item(t))
        title_hit = bool(bad_title(t))
        deep_hit = bool(bad_video({"vod_content": t}, deep=True))
        low = t.lower()
        words, seen = [], set()
        for w in list(_f.get("cats") or []) + list(_f.get("titles") or []):
            wl = str(w or "").strip()
            if not wl:
                continue
            wll = wl.lower()
            if wll in seen:
                continue
            if all(ord(ch) < 128 for ch in wll) and len(wll) <= 3:
                hit = bool(re.search(r"(?<![a-z0-9])" + re.escape(wll) + r"(?![a-z0-9])", low))
            else:
                hit = wll in low
            if hit:
                seen.add(wll)
                words.append(wl)
        # 未成年保护词库命中的词也列出来，方便确认是「词库补的」还是「手工词库」
        lex_words = []
        if _lex_on():
            for w in lex_words_hit(t, 12):
                lex_words.append(w)
                if w.lower() not in seen:
                    seen.add(w.lower())
                    words.append(w)
        layer = "分类" if cat_hit else ("标题" if title_hit else ("详情" if deep_hit else ""))
        return self._json({"ok": True, "filterOn": on,
                           "catOn": bool(_f.get("cats_on", True)),
                           "titleOn": bool(_f.get("titles_on", True)),
                           "lexOn": bool(_f.get("lex_on", True)),
                           "hit": bool(cat_hit or title_hit or deep_hit),
                           "layer": layer, "words": words[:40], "lexWords": lex_words})

    def handle_test(self, q):
        if not q:
            return self._json({"ok": False, "error": "empty query"})
        srcs = sources_cached()
        wq = urllib.parse.quote(q)

        def one(item):
            key, meta = item
            try:
                url = meta["api"] + "?ac=videolist&wd=" + wq
                req = urllib.request.Request(url, headers={"User-Agent": "TVBox/1.0.0"})
                d = json.loads(urllib.request.urlopen(req, timeout=15).read().decode("utf-8", "ignore"))
                lst = d.get("list") or []
                kept = [v for v in lst
                        if not bad_video(v, deep=True)]
                return {"name": meta["name"], "raw": len(lst), "kept": len(kept)}
            except Exception:
                return {"name": meta["name"], "raw": 0, "kept": 0}

        active = [(k, v) for k, v in srcs.items() if not src_off(k)]
        with ThreadPoolExecutor(max_workers=6) as ex:
            results = list(ex.map(one, active))
        word_blocked = _word_hit(q)
        self._json({"ok": True, "wordBlocked": word_blocked, "results": results})

    def handle_tvbox(self):
        base = luna_cfg()
        if base is None:
            return self._json({"error": "upstream unavailable", "detail": _luna["err"]}, 502)
        cfg = copy.deepcopy(base)
        srcmap = sources_cached()
        # 别把网关自己的聚合源（LunaTV 里那条 /agg）当普通站下发，否则 3035 会看到一个带屏蔽的 3032
        sites = [x for x in (cfg.get("sites") or [])
                 if not src_off(x.get("key") or "") and not self_api(x.get("api") or "")]
        # 下发顺序：手动顺序或「按响应时间自动排序」（自动排序开启时快的排前面）
        order = {k: i for i, k in enumerate(ordered_source_keys("deliver"))}
        sites.sort(key=lambda x: order.get(x.get("key") or "", len(order) + 100))
        # 单源/限量模式：只下发指定数量的源，机顶盒启动只加载这些
        act = _f.get("src_active") or ""
        limit = int(_f.get("src_limit") or 0)
        ovr = fo_active()      # 自动切换后的生效主源，排到第一位
        if act:
            picked = [x for x in sites if (x.get("key") or "") == (ovr or act)]
            sites = picked or sites[:1]
        elif ovr:
            first = [x for x in sites if (x.get("key") or "") == ovr]
            rest = [x for x in sites if (x.get("key") or "") != ovr]
            sites = ([first[0]] + rest) if first else sites
            if limit > 0:
                sites = sites[:limit]
        elif limit > 0:
            sites = sites[:limit]
        # TVBOX 下发模式（本端口独立配置）：
        #   all    = 全部普通源（默认，沿用上面的单源/限量规则）
        #   agg    = 只下发聚合源，普通源一个都不给，App 启动最快
        #   agg_n  = 聚合源 + 按当前顺序取前 N 个普通源
        mode = str(_f.get("tvbox_mode") or "all")
        extra = int(_f.get("tvbox_extra") or 5)
        agg_ok = bool(_f.get("agg_on", True))
        mode_fallback = False
        if mode in ("agg", "agg_n") and not agg_ok:
            # 聚合源被关掉还选「只要聚合」会下发空配置，自动回退到全部普通源，别让机顶盒没法用
            mode, mode_fallback = "all", True
        if mode in ("agg", "agg_n") and not _agg["cats"]:
            # 聚合分类树还没建好：先触发构建，本次请求按普通源下发，别让 App 拿到空壳
            threading.Thread(target=agg_build, daemon=True).start()
            if mode == "agg":
                mode = "all"
            mode_fallback = True
        if mode == "agg":
            sites = []
        elif mode == "agg_n":
            sites = sites[:extra]
        cfg["sites"] = sites
        # 自建聚合采集源下发到机顶盒：agg / agg_n 模式强制带；all 模式看「下发到机顶盒」开关
        if (mode in ("agg", "agg_n") or _f.get("agg_tvbox")) and agg_ok:
            if not _agg["cats"]:
                threading.Thread(target=agg_build, daemon=True).start()
            elif _agg["cats"]:
                tpl = dict(sites[0]) if sites else {"type": 1, "playerType": "", "ext": ""}
                agg = dict(tpl)
                agg.update({"key": "__agg__", "name": "🧩 聚合源", "type": 1,
                            "api": SELF + "/agg", "searchable": 1, "quickSearch": 1,
                            "filterable": 1, "changeable": 0, "hide": 0,
                            "categories": agg_tvbox_cats(),
                            "filters": agg_filters()})
                cfg["sites"] = [agg] + cfg["sites"]
        # 下发站点全是普通 CMS 源（type=1）时，删掉 CatVodSpider 的 JAR 字段：
        # 它的地址指向 ghproxy.vip，在国内盒子上经常整段 30s 超时（实测 .126 一直转圈没内容），
        # 只有 type=3（走 jar 的站点）才需要它。
        def _need_jar(_x):
            try:
                return int(_x.get("type") or 1) == 3
            except Exception:
                return False
        if not any(_need_jar(x) for x in (cfg.get("sites") or [])):
            for _k in ("spider", "spider_url", "spider_md5", "spider_ip_access_warning"):
                cfg.pop(_k, None)
        cfg["wallpaper"] = SELF + "/logo.png?t=" + str(logo_updated() or int(time.time()))
        # 搜索建议桥（NAS 443）的域名解析写进订阅：TVBOX 的 OkDns 会按 "hostname=ip" 覆盖解析，
        # 这样即使盒子系统 hosts 被 OTA/刷机清掉、或 App 重装，建议区仍然指向本机。
        try:
            _ip = (self.headers.get("Host") or urllib.parse.urlparse(SELF).netloc or "").split(":")[0]
            if re.match(r"^\d{1,3}(\.\d{1,3}){3}$", _ip or ""):
                _hs = [x for x in (cfg.get("hosts") or []) if isinstance(x, str)]
                for _d in ("suggest.video.iqiyi.com", "api.web.360kan.com"):
                    if not any(x.split("=")[0].strip() == _d for x in _hs):
                        _hs.append(_d + "=" + _ip)
                cfg["hosts"] = _hs
        except Exception:
            pass
        for s in sites:
            cats0 = s.get("categories") or []
            # 屏蔽总开关或分类屏蔽关闭时，分类原样下发（连空分类裁剪也跳过）
            trim = bool(_f.get("filter_on", True)) and bool(_f.get("cats_on", True))
            empt = cat_empty_set(s.get("key") or "") if trim else set()
            kept = [c for c in cats0 if str(c).strip() and not bad_cat(c)]
            bump_key("tvbox|" + str(s.get("key") or ""), "cat", len(cats0) - len(kept))
            s["categories"] = [c for c in kept if c not in empt]
            if s.get("key") in srcmap:
                s["api"] = SELF + "/cms/" + s["key"]
        self._send(200, json.dumps(cfg, ensure_ascii=False).encode())

    def handle_img(self, qs):
        url = (qs.get("u") or [""])[0].strip()
        name = (qs.get("n") or [""])[0].strip()
        year = (qs.get("y") or [""])[0].strip()
        skey = (qs.get("s") or [""])[0].strip()
        live = (qs.get("live") or [""])[0].lower() in ("1", "true", "yes")
        ttl = img_live_ttl() if live else None   # 连载剧封面：按小时级刷新，源地址不变也能换掉旧集数
        ok = url.startswith("http://") or url.startswith("https://")
        if not _f.get("img_on", True):
            # 封面缓存关闭：不下载不落盘，直接 302 回源；无原图时才问一次 TMDB
            tgt = url if ok else ""
            if not tgt and name and _f.get("tmdb_on", True):
                tgt = tmdb_poster(name, year, skey)
            if tgt:
                self.send_response(302)
                self.send_header("Location", tgt)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            return self._json({"error": "no image"}, 404)
        fp = ct = None
        if ok:
            fp, _sz = img_cached(url, ttl)
            if fp:
                ct = _img_guess_ct(url)
            else:
                fp, ct = ensure_img(url, ttl)
        if not fp and name and _f.get("tmdb_on", True):
            turl = tmdb_poster(name, year, skey)
            if turl:
                fp, _sz = img_cached(turl)
                ct = _img_guess_ct(turl) if fp else None
                if not fp:
                    fp, ct = ensure_img(turl)
        if not fp:
            if ok:
                self.send_response(302)
                self.send_header("Location", url)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            return self._json({"error": "no image"}, 404)
        try:
            with open(fp, "rb") as f:
                data = f.read()
        except OSError:
            return self._json({"error": "read fail"}, 404)
        ct = _sniff_ct(data[:16]) or ct or "image/jpeg"
        self.send_response(200)
        self.send_header("Content-Type", ct or "image/jpeg")
        self.send_header("Content-Length", str(len(data)))
        # 连载剧封面会变：客户端只给 30 分钟缓存，避免机顶盒自己把旧「更新至N集」长期缓存
        self.send_header("Cache-Control",
                         "public, max-age=1800, must-revalidate" if live
                         else "public, max-age=604800, immutable")
        self.end_headers()
        try:
            self.wfile.write(data)
            self._sent = len(data)
        except Exception:
            pass

    def _peer_proxy(self, p, body=None):
        """单管理页的跨实例转发：/api/peer/<port>/api/xxx → http://127.0.0.1:<port>/api/xxx

        只放行同容器的兄弟端口（3032/3035），外面拿它当不了任意代理；
        两个实例接口完全一致，所以前端只要把请求前缀换掉就能管另一边。
        """
        m = re.match(r"^/api/peer/(\d{2,5})(/.*)?$", p.path)
        if not m:
            return self._json({"ok": False, "error": "bad peer path"}, 400)
        port = int(m.group(1))
        if port not in {x["port"] for x in sibling_ports()}:
            return self._json({"ok": False, "error": "peer 不在允许范围"}, 403)
        rest = m.group(2) or "/"
        url = "http://127.0.0.1:%d%s" % (port, rest) + (("?" + p.query) if p.query else "")
        try:
            req = urllib.request.Request(
                url, data=body, method=("POST" if body is not None else "GET"))
            req.add_header("User-Agent", self.headers.get("User-Agent") or "tvbox-guard")
            req.add_header("Accept-Encoding", "identity")
            if body is not None:
                req.add_header("Content-Type",
                               self.headers.get("Content-Type") or "application/json")
            with urllib.request.urlopen(req, timeout=180) as r:
                data = r.read()
                ct = r.headers.get("Content-Type") or "application/json; charset=utf-8"
            return self._send(200, data, ct)
        except Exception as e:
            return self._json({"ok": False, "error": "对端 %d 不可达：%s" % (port, str(e)[:80])}, 502)

    def handle_agg(self, qs):
        """自建聚合采集源：标准苹果 CMS 接口，LunaTV / TVBox 直接当普通源用"""
        _req_note(self.path, self.headers.get("User-Agent") or "")
        if not _f.get("agg_on", True):
            return self._json(agg_empty("聚合采集源已关闭"))
        ac = (qs.get("ac") or [""])[0].strip().lower()
        wd = (qs.get("wd") or qs.get("key") or [""])[0].strip()
        ids = (qs.get("ids") or qs.get("id") or [""])[0].strip()
        try:
            pg = int((qs.get("pg") or ["1"])[0] or 1)
        except Exception:
            pg = 1
        # 详情：id 形如 <源key>__<上游id>（旧版 ~），或复合 id（同剧多源合并后），回到对应源取
        if ids and (_agg_id_unpack(ids.split(",")[0])[0]
                    or _agg_id_unpack_multi(ids.split(",")[0])):
            out = agg_detail_page(ids, ac or "videolist")
            return self._send(200, json.dumps(out, ensure_ascii=False).encode())
        # 搜索页联想（TVBox quickSearch）：ac=site_suggest/suggest 时返回「相关剧名」name 列表。
        # 必须放在下面 wd 搜索分支之前，否则会被当成普通搜索返回影片列表，App 读不到 name。
        if wd and ac in ("site_suggest", "suggest"):
            sug = agg_suggest(wd)
            return self._send(200, json.dumps(sug, ensure_ascii=False).encode())
        # 搜索：全部（或指定数量）启用源并行搜，合并去重
        if wd:
            wd_hit = _f.get("filter_on", True) and strict_hit(wd)
            search_bump(wd, blocked=wd_hit)
            if wd_hit:
                bump("title")
                print("[agg] 关键词命中屏蔽词(严格): %s" % wd[:20], flush=True)
                return self._json(agg_empty("blocked"))
            ck = ("__agg__", query_key("wd=" + wd))
            with _search_lock:
                hit = _search_cache.get(ck)
            if hit and time.time() - hit[0] < SEARCH_TTL:
                # 缓存的是整份结果 body：按客户端 pg 本地分页，翻页不再并发打源
                try:
                    cached = json.loads(hit[1])
                    return self._send(200, json.dumps(
                        _search_paginate(cached, pg), ensure_ascii=False).encode())
                except Exception:
                    pass
            out = agg_search_page("ac=videolist&wd=" + urllib.parse.quote(wd))
            body = json.dumps(out, ensure_ascii=False).encode()
            with _search_lock:
                if len(_search_cache) > 200:
                    _search_cache.clear()
                _search_cache[ck] = (time.time(), body)
            return self._send(200, json.dumps(
                _search_paginate(out, pg), ensure_ascii=False).encode())
        # 分类表：TVBox 拉分类栏用（按「分类管理」的显隐与排序输出）
        if ac in ("list", "class"):
            agg_build()
            vis = agg_cats_visible()
            return self._json({"code": 1, "msg": "数据列表", "page": 1, "pagecount": 1,
                               "limit": "20", "total": len(vis),
                               "class": vis, "list": []})
        # 分类浏览：t=<我们的 type_id>，跨源合并后本地分页；细分类与筛选条都走这里
        agg_build()
        tid = agg_resolve_tid((qs.get("t") or qs.get("type") or qs.get("type_id") or [""])[0])
        cls_flt = (qs.get("class") or qs.get("cate") or [""])[0]
        if str(cls_flt).strip():       # TVBox 筛选条里的「类型」= 细分类（id 或名字都认）
            ctid = agg_resolve_tid(cls_flt)
            if ctid and ctid.isdigit():
                tid = ctid
        flt = {}
        for k in ("area", "year", "lang", "by"):
            v = (qs.get(k) or [""])[0].strip()
            if v:
                flt[k] = v
        out = agg_list_page(tid or None, pg, flt)
        return self._send(200, json.dumps(out, ensure_ascii=False).encode())

    def handle_agg_test(self, q):
        if not q:
            return self._json({"ok": False, "error": "empty query"})
        keys = agg_search_keys()
        srcs = sources_cached()
        wq = urllib.parse.quote(q)

        def one(k):
            meta = srcs.get(k) or {}
            try:
                d = _upstream_json(meta, "ac=videolist&wd=" + wq, 8)
                lst = d.get("list") or []
                kept = [v for v in lst if not bad_video(v, deep=True)]
                return {"key": k, "name": meta.get("name") or k,
                        "raw": len(lst), "kept": len(kept)}
            except Exception:
                return {"key": k, "name": meta.get("name") or k, "raw": 0, "kept": 0, "error": True}

        with ThreadPoolExecutor(max_workers=min(8, max(1, len(keys)))) as ex:
            rows = list(ex.map(one, keys))
        rows.sort(key=lambda x: -x["kept"])
        return self._json({"ok": True, "sources": len(keys),
                           "hit": sum(1 for r in rows if r["kept"]),
                           "items": sum(r["kept"] for r in rows), "results": rows})

    def handle_hgplay(self, qs):
        """红果点播：代理 m3u8 并把相对分片绝对化，兼容 TVBOX 老播放器。

        旧版直接 302 到红果 CDN；但红果 playlist 里是相对分片，很多 TVBOX
        跟随 302 后仍用 /hgplay 原地址作 base，分片请求打回网关 404 → 解析失败。
        现在由网关吐出改写后的 playlist，分片仍由盒子直连 CDN。
        """
        cid = (qs.get("cid") or [""])[0]
        sid = (qs.get("sid") or [""])[0]
        try:
            n = int((qs.get("n") or ["1"])[0] or 1)
        except Exception:
            n = 1
        x = _custom_find(cid)
        if not x or not sid:
            return self._json({"error": "bad hgplay params"}, 400)
        url = _hg_play_url(x, sid, n)
        if not url:
            return self._json({"error": "no play url (upstream busy)"}, 502)
        if ".m3u8" in url.lower() or "mpegurl" in url.lower():
            refreshed = False
            for attempt in range(4):
                try:
                    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                    with urllib.request.urlopen(req, timeout=15) as r:
                        raw = r.read(262144).decode("utf-8", "ignore")
                    if not raw.lstrip().startswith("#EXTM3U"):
                        raise ValueError("not m3u8")
                    body = _hg_m3u8_abs(url, raw).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/vnd.apple.mpegurl")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    self.wfile.write(body)
                    self._sent = len(body)      # 计入出向流量
                    return
                except Exception as e:
                    code = int(getattr(e, "code", 0) or 0)
                    if code in (404, 410) and not refreshed:
                        # 红果 HLS session 过期：换新 session 再试（首次冷启动约 30 秒）
                        print("[hgplay] session expired, refresh %s" % str(url)[-40:], flush=True)
                        url = _hg_play_url(x, sid, n, force=True) or url
                        refreshed = True
                        continue
                    if code == 503 and attempt < 3:
                        # 刚生成完还没就绪，稍等再读
                        time.sleep(1.5)
                        continue
                    print("[hgplay] proxy m3u8 fail, fallback 302: %s" % str(e)[:80], flush=True)
                    break
        # 非 m3u8（如 mp4 直链）或代理失败：沿用 302，保证不比旧版更差
        self.send_response(302)
        self.send_header("Location", url)
        self.send_header("Content-Length", "0")
        self.send_header("Connection", "close")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.close_connection = True

    def handle_cms(self, p):
        key = p.path[len("/cms/"):].strip("/")
        meta = sources_cached().get(key)
        if not meta:
            return self._json({"error": "unknown source key"}, 404)
        if src_off(key):
            return self._json({"code": 0, "msg": "source disabled", "class": [], "list": [], "total": 0})
        query = p.query or ""
        qs0 = urllib.parse.parse_qs(query)
        # 机顶盒搜索只带 wd / quick（没有 ac），上游会返回精简字段、连封面都不给；
        # 统一补成 ac=videolist，拿回 vod_pic 等完整字段，搜索结果才有封面
        if (qs0.get("wd") or [""])[0] and not (qs0.get("ac") or [""])[0]:
            query = (query + "&ac=videolist") if query else "ac=videolist"
            qs0 = urllib.parse.parse_qs(query, keep_blank_values=True)
        # 详情：结果可能来自多个源（id 带 <key>__ 前缀，旧版 ~；或同剧合并的复合 id），拆开分别取
        ids0 = (qs0.get("ids") or qs0.get("id") or [""])[0]
        if ids0 and (_agg_id_unpack(ids0.split(",")[0])[0]
                     or _agg_id_unpack_multi(ids0.split(",")[0])):
            try:
                out = merge_detail(query, ids0)
            except Exception as e:
                print("[detail] merge fail:", e, flush=True)
                out = {"code": 0, "msg": "detail error", "list": [], "total": 0}
            return self._send(200, json.dumps(out, ensure_ascii=False).encode())
        # 搜索：主源聚合其它未下发源
        if (qs0.get("wd") or [""])[0]:
            # 屏蔽开关开启时，搜索词本身命中黑名单 → 整个搜索直接返回空。
            # 部分源是模糊匹配，搜屏蔽词会返回一堆不含屏蔽词的擦边内容，逐条过滤拦不住
            wd0 = (qs0.get("wd") or [""])[0]
            wd_hit = _f.get("filter_on", True) and strict_hit(wd0)
            search_bump(wd0, blocked=wd_hit)   # 搜索统计：含缓存命中与被拦截的搜索
            if wd_hit:
                bump("title")
                print("[search] 关键词命中屏蔽词(严格): %s" % wd0[:20], flush=True)
                return self._send(200, json.dumps(
                    {"code": 0, "msg": "blocked", "class": [], "list": [], "total": 0},
                    ensure_ascii=False).encode())
            # 缓存键必须带站点：否则 A 站聚合出来的结果会被 B 站直接拿去用
            ck_s = ("__search__", key, query_key(query))
            with _search_lock:
                hit = _search_cache.get(ck_s)
            if hit and time.time() - hit[0] < SEARCH_TTL:
                return self._send(200, hit[1])
            try:
                out = merge_search(key, query)
            except Exception as e:
                print("[search] merge fail:", e, flush=True)
                out = None
            if out is not None:
                body = json.dumps(out, ensure_ascii=False).encode()
                with _search_lock:
                    if len(_search_cache) > 200:
                        _search_cache.clear()
                    _search_cache[ck_s] = (time.time(), body)
                return self._send(200, body)
        # 除搜索（带 wd）外全部可缓存：分类列表、首页/分类列表、详情
        cacheable = "ac=" in query and "wd=" not in query
        ck = (key, query)
        ttl = CMS_TTL_CLASS if "ac=list" in query else CMS_TTL
        if cacheable:
            with _cms_lock:
                hit = _cms_cache.get(ck)
            if hit:
                age = time.time() - hit[0]
                if age < ttl:
                    with _cms_lock:
                        _cms_cache[ck] = (time.time(), hit[1], hit[2])
                    return self._send(200, hit[1], hit[2])
                if age < 3600:
                    # 已过期先返回旧数据（秒开），后台静默刷新
                    threading.Thread(target=cms_refresh_async, args=(key, query, meta, ck),
                                     daemon=True).start()
                    return self._send(200, hit[1], hit[2])
        try:
            out, ctype = cms_build(key, query, meta, cacheable)
        except Exception as e:
            # 上游挂了但有旧数据时兜底返回旧数据
            with _cms_lock:
                hit = _cms_cache.get(ck)
            if hit:
                return self._send(200, hit[1], hit[2])
            return self._json({"code": 0, "msg": "upstream error", "class": [], "list": [], "total": 0}, 200)
        self._send(200, out, ctype)


# ---------------- 本地缓存管理（手动清理各类缓存） ----------------
# 只动「可以重建的缓存」：配置、统计、设备、流量、采集计划都不在这里，
# 它们各自有专门的清零按钮，避免用户清缓存时误删配置。
CACHE_DEFS = [
    ("tmdb", "TMDB 海报查询结果", "按「片名 + 年份 + 来源」缓存的海报地址，命中过就不再请求 TMDB，同名不同片不会互相串图；两端口共用同一批源，结果会自动互通。清完下次补图会重新查询 TMDB（已下载到 NAS 的封面图不受影响）"),
    ("img", "封面图片缓存", "网关抓到 NAS 的封面原图。清完下次浏览会重新下载，只影响加载速度，不影响内容"),
    ("cfg", "订阅配置缓存", "从 LunaTV 拉到的 TVBox 订阅配置。清完下次请求会重新构建，构建期间机顶盒仍可用旧数据等待"),
    ("agg", "聚合分类树 / 分类页", "自建聚合源的分类树与合并后的分类页内容。清完会自动重建，重建期间新分类可能暂时为空"),
    ("cat", "分类探测 / 分类映射", "各源分类探测结果与「分类名 → type_id」映射。清完下次访问重新探测，能让源站改过分类的条目对上"),
    ("sh", "源检测历史", "各源的成功率、响应时间与探测日志。清完重新累计；自动停用状态保留，不会因此把挂掉的源放回订阅"),
    ("fo", "主备源切换记录", "备源切换状态、失败计数与切换日志。清完回到配置里的主源"),
    ("acq", "预采集记录", "上一轮预采集的结果与日志。采集计划（下次采集时间）与已缓存分类页不受影响"),
]


def _cst(p):
    """文件大小 + 最后修改时间，读不到就返回 0"""
    try:
        st = os.stat(p)
        return int(st.st_size), float(st.st_mtime)
    except Exception:
        return 0, 0.0


def _cdir(p):
    n = b = 0
    try:
        with os.scandir(p) as it:
            for e in it:
                try:
                    if e.is_file():
                        n += 1
                        b += e.stat().st_size
                except OSError:
                    pass
    except Exception:
        pass
    return n, b


def _crm(*paths):
    for p in paths:
        try:
            os.remove(p)
        except FileNotFoundError:
            pass
        except Exception as e:
            print("[cache] remove %s fail: %s" % (p, str(e)[:40]), flush=True)


def cache_items():
    """缓存清单：条目数 / 占用字节 / 最后写入时间，给「缓存管理」卡用"""
    out = []
    for key, name, desc in CACHE_DEFS:
        n, b, mt = 0, 0, 0.0
        try:
            if key == "tmdb":
                b, mt = _cst(TMDB_FILE)
                with _tmdb["lock"]:
                    n = len(_tmdb["map"])
            elif key == "img":
                n, b = _cdir(IMG_DIR)
                mt = _cst(IMG_DIR)[1]
            elif key == "cfg":
                b, mt = _cst(CACHE_FILE)
                n = len((_luna.get("cfg") or {}).get("sites") or [])
            elif key == "agg":
                b, mt = _cst(AGG_FILE)
                n = len(_agg.get("cats") or [])
            elif key == "cat":
                b1, m1 = _cst(CAT_PROBE)
                b2, m2 = _cst(CLASS_MAP)
                b, mt = b1 + b2, max(m1, m2)
                with _cat_probe_lock:
                    n = len(_cat_probe.get("data") or {})
                with _cls_lock:
                    n += len(_cls_map)
            elif key == "sh":
                b, mt = _cst(SH_FILE)
                n = len(_sh.get("items") or {})
            elif key == "fo":
                b, mt = _cst(FO_FILE)
                n = len(_fo.get("log") or [])
            elif key == "acq":
                b, mt = _cst(ACQ_FILE)
                n = len(_acq.get("log") or [])
        except Exception as e:
            print("[cache] stat %s fail: %s" % (key, str(e)[:40]), flush=True)
        out.append({"key": key, "name": name, "desc": desc,
                    "entries": int(n), "bytes": int(b), "mtime": float(mt)})
    return out


def cache_clear(key):
    """清一个缓存，返回 (ok, msg)；key = all 清全部可重建缓存"""
    key = str(key or "").strip().lower()
    if key in ("", "all"):
        msgs = []
        ok_all = True
        for k, _n, _d in CACHE_DEFS:
            try:
                ok, m = cache_clear(k)
                ok_all = ok_all and ok
                msgs.append(m)
            except Exception as e:
                msgs.append("%s 失败 %s" % (k, str(e)[:30]))
                ok_all = False
        return ok_all, "；".join(msgs)

    if key == "tmdb":
        with _tmdb["lock"]:
            n = len(_tmdb["map"])
            _tmdb["map"] = {}
            _tmdb["dirty"] = False
            _tmdb["ts"] = 0.0
        _tmdb["err"] = 0
        _tmdb["down_until"] = 0.0            # 顺手解除失败熔断，清完能立刻重试
        _crm(TMDB_FILE, TMDB_FILE + ".tmp")
        print("[cache] tmdb cleared %d" % n, flush=True)
        return True, "TMDB %d 条" % n

    if key == "img":
        n, freed = img_clear()
        return True, "封面 %d 张/%.1fMB" % (n, freed / 1048576.0)

    if key == "cfg":
        with _luna_lock:
            n = len((_luna.get("cfg") or {}).get("sites") or [])
            _luna["cfg"] = None
            _luna["ts"] = 0.0
            _luna["err"] = None
        _crm(CACHE_FILE, CACHE_FILE + ".tmp")
        try:
            refresh_async()
        except Exception:
            pass
        print("[cache] tvbox cfg cleared", flush=True)
        return True, "订阅配置 %d 站点" % n

    if key == "agg":
        with _agg["lock"]:
            n = len(_agg.get("cats") or [])
            _agg["cats"] = []
            _agg["ids"] = {}
            _agg["map"] = {}
            _agg["top"] = set()
            _agg["pool"].clear()
            _agg["empty"].clear()
            _agg["ts"] = 0.0
        _crm(AGG_FILE, AGG_FILE + ".tmp")
        try:
            threading.Thread(target=agg_build, kwargs={"force": True}, daemon=True).start()
        except Exception:
            pass
        print("[cache] agg tree cleared %d cats" % n, flush=True)
        return True, "聚合分类 %d 类（重建中）" % n

    if key == "cat":
        with _cat_probe_lock:
            n = len(_cat_probe.get("data") or {})
            _cat_probe["data"] = {}
        with _cls_lock:
            n2 = len(_cls_map)
            _cls_map.clear()
        _crm(CAT_PROBE, CAT_PROBE + ".tmp", CLASS_MAP, CLASS_MAP + ".tmp")
        try:
            sh_drop_cache()          # 分类信息变了，列表与聚合池的旧结果一起丢掉
        except Exception:
            pass
        print("[cache] cat probe/map cleared %d/%d" % (n, n2), flush=True)
        return True, "分类探测 %d 源 / 映射 %d 源" % (n, n2)

    if key == "sh":
        with _sh["lock"]:
            n = len(_sh.get("items") or {})
            for it in (_sh.get("items") or {}).values():
                if not isinstance(it, dict):
                    continue
                auto, auto_ts = it.get("auto"), it.get("auto_ts")
                it.clear()
                it.update({"ok": None, "fail": 0, "pass": 0, "ms": 0, "msh": [], "ts": 0.0,
                           "ok_ts": 0.0, "hist": [], "err": "", "probe_ts": 0.0,
                           "fails": 0, "total": 0,
                           "auto": auto or 0, "auto_ts": auto_ts or 0.0})
            _sh["log"] = []
            _sh["dirty"] = True
        sh_save(True)
        print("[cache] srchealth history cleared %d" % n, flush=True)
        return True, "检测历史 %d 源" % n

    if key == "fo":
        with _fo["lock"]:
            n = len(_fo.get("log") or [])
            _fo["log"] = []
            _fo["fail"] = {}
            _fo["switches"] = 0
            _fo["active"] = ""
            _fo["since"] = 0.0
            _fo["probe_ok"] = 0
            _fo["dirty"] = True
        fo_save(True)
        print("[cache] failover log cleared %d" % n, flush=True)
        return True, "切换记录 %d 条" % n

    if key == "acq":
        if _acq.get("running"):
            return False, "正在采集，先点「停止」再清"
        with _acq["lock"]:
            n = len(_acq.get("log") or [])
            _acq["log"] = []
            _acq["last"] = {}
            _acq.update({"cur": "", "done": 0, "total": 0, "cats": 0,
                         "items": 0, "failed": 0, "abort": "",
                         "trigger": "", "started": 0.0, "finished": 0.0,
                         "dirty": True})
        acq_save(True)
        return True, "采集记录 %d 条" % n

    return False, "未知缓存项"


# 每日巡检：按保留天数 + 容量上限自动清理，防止缓存越攒越大把 NAS 磁盘占满
CACHE_HK = {"last": 0.0, "ts": 0.0, "freed": 0, "msg": "", "runs": 0}
CACHE_HK_GAP = 24 * 3600


def cache_total():
    return sum(int(x.get("bytes") or 0) for x in cache_items())


def cache_housekeep(force=False):
    """清理过期与超量缓存；返回本次记录（未到点且非强制时返回 None）"""
    now = time.time()
    if not force and now - float(CACHE_HK.get("last") or 0) < CACHE_HK_GAP:
        return None
    CACHE_HK["last"] = now
    freed, notes = 0, []
    try:
        n, b = img_cleanup()
        if n:
            freed += b
            notes.append("封面 %d 张/%.1fMB" % (n, b / 1048576.0))
    except Exception as e:
        print("[cache] housekeep img fail:", e, flush=True)
    try:
        k = tmdb_prune()
        if k:
            notes.append("TMDB %d 条" % k)
    except Exception as e:
        print("[cache] housekeep tmdb fail:", e, flush=True)
    # 总容量上限：超了就按「最后写入时间最旧」整项清理，只动可重建缓存
    limit = max(64, min(8192, int(_f.get("cache_max_mb") or 512))) * 1048576
    try:
        items = cache_items()
        total = sum(int(x["bytes"]) for x in items)
        if total > limit:
            cand = sorted([x for x in items if int(x["bytes"]) > 0 and x["key"] != "cfg"],
                          key=lambda x: x["mtime"] or 0)
            for x in cand:
                if total <= limit * 0.9:
                    break
                ok, msg = cache_clear(x["key"])
                print("[cache] housekeep over-limit clear %s -> %s" % (x["key"], msg), flush=True)
                notes.append("超量清 " + x["name"])
                total = cache_total()
    except Exception as e:
        print("[cache] housekeep limit fail:", e, flush=True)
    CACHE_HK["ts"] = time.time()
    CACHE_HK["freed"] = int(freed)
    CACHE_HK["msg"] = "；".join(notes) or "无需清理"
    CACHE_HK["runs"] = int(CACHE_HK.get("runs") or 0) + 1
    if notes:
        print("[cache] housekeep:", CACHE_HK["msg"], flush=True)
    return dict(CACHE_HK)


def cache_loop():
    """独立线程：每天巡检一次（开关在「本地缓存」里，默认开）"""
    time.sleep(150)
    while True:
        try:
            if _f.get("cache_auto_clean", True):
                cache_housekeep()
        except Exception as e:
            print("[cache] loop error:", e, flush=True)
        time.sleep(1800)


if __name__ == "__main__":
    reload_config(force=True)
    load_cfg_disk()
    cat_probe_load()
    cls_map_load()
    tmdb_load()
    stats_load()
    devices_load()
    flow_load()
    searchstats_load()
    fo_load()
    sh_load()
    acq_load()
    agg_ids_load()
    lex_load()          # 未成年保护词库（没下过就先空着，后台线程会去拉）
    # 载入的分类映射里可能留着上次已被停用的源，先摘掉（不重建树，重建交给下面的后台线程）
    try:
        agg_src_prune(rebuild=False)
    except Exception as e:
        print("[agg] 启动清理停用源失败: %s" % str(e)[:60], flush=True)
    img_cleanup()
    if sh_conf()["on"]:
        _sh["next"] = time.time() + SH_BOOT_DELAY     # 启动先让聚合建树，之后再全量探测
    # 重启后内存缓存是空的，别傻等上一轮存的 next：先跑一轮把常用分类热起来
    if _f.get("agg_auto_on") and (float(_acq.get("next") or 0) <= time.time() or not _agg.get("pool")):
        _acq["next"] = time.time() + ACQ_BOOT_DELAY   # 等分类树建好再开始首轮预采集
    threading.Thread(target=warm_loop, daemon=True).start()
    threading.Thread(target=acq_loop, daemon=True).start()
    threading.Thread(target=cache_loop, daemon=True).start()   # 每天按容量/保留期自动清理
    threading.Thread(target=lex_loop, daemon=True).start()     # 未成年保护词库：按间隔检查 GitHub 更新
    # 启动后重建一次分类树：顺带把各源父子关系灌进缓存，分类页首次访问不用现拉 ac=class
    threading.Thread(target=agg_build, kwargs={"force": True}, daemon=True).start()
    print("tvbox-guard listening on 0.0.0.0:%d" % LISTEN_PORT, flush=True)
    ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), Handler).serve_forever()
