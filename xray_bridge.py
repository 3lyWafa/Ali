#!/usr/bin/env python3
"""
Finds a working VLESS/Trojan node for Carrefour UAE by testing directly with
Playwright Chromium (so Akamai/gRPC bottlenecks are caught), exposes a local
HTTP proxy (http://127.0.0.1:10809), and runs carrefour_deals_hunter.py.
"""
import json
import os
import subprocess
import sys
import time
from urllib.parse import parse_qs, unquote, urlparse

from playwright.sync_api import sync_playwright

HTTP_PORT = 10809
TEST_URL = "https://www.carrefouruae.com/mafuae/en/"


def parse_uri(uri: str) -> dict | None:
    uri = uri.strip()
    if not (uri.startswith("vless://") or uri.startswith("trojan://")):
        return None
    u = urlparse(uri)
    qs = {k: v[0] for k, v in parse_qs(u.query).items()}
    scheme = u.scheme
    user_id = unquote(u.username or "")
    host = u.hostname
    port = u.port or 443
    if not host or not user_id:
        return None

    net = qs.get("type", "tcp")
    if net == "raw":
        net = "tcp"
    security = qs.get("security", "none")
    sni = qs.get("sni") or qs.get("host") or host
    fp = qs.get("fp", "chrome")
    if fp == "unsafe":
        fp = "chrome"

    stream: dict = {"network": net, "security": security}

    if security == "tls":
        alpn = [a.strip() for a in qs.get("alpn", "").split(",") if a.strip()]
        tls_cfg: dict = {"serverName": sni, "fingerprint": fp, "allowInsecure": True}
        if alpn:
            tls_cfg["alpn"] = alpn
        stream["tlsSettings"] = tls_cfg
    elif security == "reality":
        pbk = qs.get("pbk", "")
        if not pbk:
            return None
        stream["realitySettings"] = {
            "serverName": sni,
            "fingerprint": fp,
            "publicKey": pbk,
            "shortId": qs.get("sid", ""),
            "spiderX": qs.get("spx", "/"),
        }

    if net == "ws":
        ws_host = qs.get("host") or sni
        path = unquote(qs.get("path", "/"))
        stream["wsSettings"] = {"path": path, "headers": {"Host": ws_host}}
    elif net == "grpc":
        stream["grpcSettings"] = {
            "serviceName": unquote(qs.get("serviceName", "")),
            "multiMode": qs.get("mode") == "multi",
        }
    elif net in ("xhttp", "splithttp"):
        stream["network"] = "xhttp"
        stream["xhttpSettings"] = {
            "path": unquote(qs.get("path", "/")),
            "host": qs.get("host") or sni,
            "mode": qs.get("mode", "auto"),
        }

    if scheme == "vless":
        user_obj: dict = {"id": user_id, "encryption": qs.get("encryption", "none")}
        if qs.get("flow") and net == "tcp":
            user_obj["flow"] = qs["flow"]
        outbound = {
            "protocol": "vless",
            "settings": {"vnext": [{"address": host, "port": port, "users": [user_obj]}]},
            "streamSettings": stream,
        }
    else:
        outbound = {
            "protocol": "trojan",
            "settings": {"servers": [{"address": host, "port": port, "password": user_id}]},
            "streamSettings": stream,
        }

    label = unquote(u.fragment or f"{host}:{port}")
    return {"label": label, "outbound": outbound}


def build_xray_config(outbound: dict) -> dict:
    return {
        "log": {"loglevel": "error"},
        "inbounds": [
            {
                "listen": "127.0.0.1",
                "port": HTTP_PORT,
                "protocol": "http",
                "settings": {"allowTransparent": False},
            }
        ],
        "outbounds": [outbound, {"protocol": "freedom", "tag": "direct"}],
    }


def main() -> int:
    raw_links = os.environ.get("XRAY_LINKS", "")
    lines = [l.strip() for l in raw_links.splitlines() if l.strip()]
    parsed = [p for l in lines if (p := parse_uri(l)) is not None]
    if not parsed:
        print("No valid VLESS/Trojan links found in XRAY_LINKS.", file=sys.stderr)
        return 1

    # Prioritize TCP/Reality nodes over gRPC/xhttp because Chromium opens many parallel sockets
    def node_rank(item: dict) -> tuple[int, int, int]:
        lbl = item["label"].lower()
        net = item["outbound"]["streamSettings"].get("network", "")
        sec = item["outbound"]["streamSettings"].get("security", "")
        geo_rank = 0 if ("emirates" in lbl or "🇦🇪" in lbl or "saudi" in lbl or "🇸🇦" in lbl) else 1
        net_rank = 0 if net == "tcp" else (1 if net == "ws" else 2)
        sec_rank = 0 if sec == "reality" else 1
        return (geo_rank, net_rank, sec_rank)

    parsed.sort(key=node_rank)

    proxy_url = f"http://127.0.0.1:{HTTP_PORT}"
    active_proc = None

    with sync_playwright() as pw:
        browser = pw.chromium.launch(
            headless=True,
            args=[
                "--disable-blink-features=AutomationControlled",
                "--disable-http2",
                "--disable-quic",
            ],
            proxy={"server": proxy_url},
        )
        try:
            context = browser.new_context(
                user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
                viewport={"width": 1366, "height": 768},
                locale="en-AE",
                timezone_id="Asia/Dubai",
            )
            page = context.new_page()
            page.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")

            for idx, node in enumerate(parsed, 1):
                cfg_path = "/tmp/xray_active.json"
                with open(cfg_path, "w", encoding="utf-8") as f:
                    json.dump(build_xray_config(node["outbound"]), f)

                proc = subprocess.Popen(
                    ["xray", "run", "-c", cfg_path],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                time.sleep(1.2)
                try:
                    resp = page.goto(TEST_URL, timeout=12_000, wait_until="commit")
                    status = resp.status if resp else 0
                    title = (page.title() or "").lower()
                    if 200 <= status < 400 and "access denied" not in title:
                        print(f"[OK] Browser connected via node #{idx}: {node['label']} (HTTP {status})", flush=True)
                        active_proc = proc
                        break
                    print(f"[SKIP] Node #{idx} ({node['label']}) browser got HTTP {status} / title={title!r}", flush=True)
                except Exception as e:
                    err = str(e).splitlines()[0][:90]
                    print(f"[SKIP] Node #{idx} ({node['label']}) browser failed: {err}", flush=True)

                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except Exception:
                    proc.kill()
        finally:
            browser.close()

    if active_proc is None:
        print("None of the Xray nodes worked with Playwright Chromium.", file=sys.stderr)
        return 1

    try:
        env = os.environ.copy()
        env["PROXY_URL"] = proxy_url
        cmd = [sys.executable, "carrefour_deals_hunter.py"] + sys.argv[1:]
        res = subprocess.run(cmd, env=env)
        return res.returncode
    finally:
        active_proc.terminate()
        try:
            active_proc.wait(timeout=3)
        except Exception:
            active_proc.kill()


if __name__ == "__main__":
    sys.exit(main())
