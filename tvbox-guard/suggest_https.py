#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TVBOX 搜索建议桥（NAS 常驻，监听 443）

背景（2026-12-09 实测 FongMi 源码 + 电视端 ADB）：
  TVBOX 搜索页右侧"建议"不走采集源，而是直连两个外部接口：
    - 输入有字：https://suggest.video.iqiyi.com/?if=mobile&key=<拼音>  （爱奇艺联想）
    - 输入为空：https://api.web.360kan.com/v1/rank?cat=1                （360 热搜）
  盒子到这两个域名的 HTTPS 握手失败，导致建议区永远是旧缓存的热搜。

做法：盒子 hosts 把这两个域名指向 NAS，本服务用自签证书接管 443
（TVBOX 的 OkHttp 是 trustAll，不校验证书），把请求转成"聚合源"的
拼音联想/热门片名，于是输入 DX 右侧就会出现「多喜一家人」。

只读聚合池，不写任何配置；所有返回都经过 guard 的 strict_hit 过滤。
"""
import json
import os
import ssl
import sys
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = "http://127.0.0.1:3032"
# 按机顶盒 IP 分流：.127 = 儿童版(3032)，.126 = 家长版(3035)，其它默认 3032
PORT_MAP = {"192.168.3.127": 3032, "192.168.3.126": 3035}
DEFAULT_PORT = 3032
CERT = "/vol1/1000/docker/tvbox-guard/suggest.pem"
KEY = "/vol1/1000/docker/tvbox-guard/suggest.key"
PORT = int(os.environ.get("SUGGEST_PORT", "443"))
LIMIT = 12


def fetch_json(url, timeout=10):
    req = urllib.request.Request(url, headers={
        "User-Agent": "tvbox-guard-suggest/1.0", "Accept-Encoding": "identity"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "ignore"))


def base_of(client_ip):
    """按请求来源 IP 选实例：孩子的盒子看儿童版池，家长那台看家长版池"""
    return "http://127.0.0.1:%d" % PORT_MAP.get(client_ip or "", DEFAULT_PORT)


def suggest_items(word, base=BASE):
    """关键词（可能是拼音/首字母/中文）→ 聚合池里的片名列表"""
    word = (word or "").strip()
    if not word:
        return []
    out, seen = [], set()
    try:
        d = fetch_json(base + "/agg?ac=suggest&wd=" + urllib.parse.quote(word))
        for it in (d.get("list") or []):
            nm = (it.get("vod_name") or it.get("name") or "").strip()
            if nm and nm not in seen:
                seen.add(nm)
                out.append({"name": nm})
            if len(out) >= LIMIT:
                break
    except Exception as e:
        print("[suggest] 联想失败 %s: %s" % (word, e), flush=True)
    return out


def hot_items(base=BASE):
    """首页热门 → 360热搜格式（标题 + 一句副标题 + 封面）"""
    out, seen = [], set()
    try:
        d = fetch_json(base + "/agg")
        for v in (d.get("list") or []):
            nm = (v.get("vod_name") or "").strip()
            if not nm or nm in seen:
                continue
            seen.add(nm)
            out.append({"title": nm, "comment": (v.get("vod_remarks") or "").strip(),
                        "upinfo": (v.get("vod_class") or "").strip(),
                        "cover": v.get("vod_pic") or "", "url": "", "cat": 4, "pv": ""})
            if len(out) >= 20:
                break
    except Exception as e:
        print("[suggest] 热门失败: %s" % e, flush=True)
    return out


def iqiyi_body(word, base=BASE):
    return {"code": "A00000", "data": [
        {"aid": 0, "name": it["name"], "picture_url": "", "cid": 2, "cname": "",
         "year": "", "region": "", "normalize_query": it["name"], "final_score": 100,
         "is_album_log": True}
        for it in suggest_items(word, base)]}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        host = (self.headers.get("Host") or "").split(":")[0].lower()
        ip = (self.client_address or ("",))[0]
        base = base_of(ip)
        # 每次请求留一行（排查"建议区没变"是没请求到、还是请求了没数据）
        print("[suggest] %s %s %s%s" % (ip, host or "-", base,
                                        self.path[:100]), flush=True)
        try:
            if "360kan" in host:
                body = {"data": hot_items(base)}
            else:
                body = iqiyi_body((q.get("key") or [""])[0], base)
        except Exception as e:
            print("[suggest] 处理异常 %s: %s" % (self.path[:120], e), flush=True)
            body = {"code": "A00000", "data": []} if "360kan" not in host else {"data": []}
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            self.wfile.write(raw)
        except Exception:
            pass

    def log_message(self, fmt, *args):
        pass


def main():
    if not (os.path.exists(CERT) and os.path.exists(KEY)):
        print("缺少证书 %s / %s" % (CERT, KEY), flush=True)
        sys.exit(2)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(CERT, KEY)
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    print("suggest bridge listening :%d -> %s" % (PORT, BASE), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
