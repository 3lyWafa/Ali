#!/usr/bin/env python3
"""
DeserTracker UAE Deals Hunter
=============================
Monitors https://www.desertracker.com/ and sends every new deal to Telegram.
Tracks deals in SQLite (`desertracker_deals.db`) so no product is sent more
than once unless its price changes.

Usage:
    python desertracker_hunter.py
    python desertracker_hunter.py --dry-run
    python desertracker_hunter.py --debug
"""
from __future__ import annotations

import argparse
import hashlib
import html
import logging
import os
import random
import re
import sqlite3
import sys
import time
from dataclasses import dataclass
from urllib.parse import urljoin, urlparse

import requests
from playwright.sync_api import TimeoutError as PWTimeout
from playwright.sync_api import sync_playwright

log = logging.getLogger("desertracker-hunter")

BASE_URL = "https://www.desertracker.com/"


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Config:
    telegram_token: str
    telegram_chat_id: str
    target_url: str = BASE_URL
    db_path: str = "desertracker_deals.db"
    notify_on_price_increase: bool = True   # True = أي تغيير في السعر (هبوط أو ارتفاع)
    seed_on_first_run: bool = False         # True = حفظ العروض الحالية بصمت في أول تشغيل فقط
    max_scrolls: int = 15
    page_retries: int = 2
    headless: bool = True
    user_agent: str = ""
    dry_run: bool = False
    debug: bool = False

    @classmethod
    def from_env(cls, dry_run: bool = False, debug: bool = False) -> "Config":
        def req(name: str, *fallbacks: str) -> str:
            for key in (name, *fallbacks):
                val = os.environ.get(key, "").strip()
                if val:
                    return val
            raise SystemExit(f"Missing required environment variable: {name}")

        def num(name: str, default, cast=int):
            raw = os.environ.get(name)
            if raw is None or not raw.strip():
                return default
            try:
                return cast(raw)
            except ValueError:
                raise SystemExit(f"Invalid value for {name}: {raw!r}")

        def flag(name: str, default: bool = False) -> bool:
            raw = os.environ.get(name)
            if raw is None or not raw.strip():
                return default
            return raw.strip().lower() in ("1", "true", "yes", "on")

        dry = dry_run or flag("DRY_RUN", False)
        dbg = debug or flag("DEBUG_MODE", False)

        chat_id = (
            os.environ.get("TELEGRAM_CHAT_ID_DESERTRACKER", "").strip()
            or os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        )
        if not dry and not chat_id:
            raise SystemExit(
                "Missing required environment variable: TELEGRAM_CHAT_ID_DESERTRACKER or TELEGRAM_CHAT_ID"
            )

        token = (
            (os.environ.get("TELEGRAM_TOKEN") or os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
            if dry
            else req("TELEGRAM_TOKEN", "TELEGRAM_BOT_TOKEN")
        )

        return cls(
            telegram_token=token,
            telegram_chat_id=chat_id,
            target_url=os.environ.get("DESERTRACKER_URL", BASE_URL).strip() or BASE_URL,
            db_path=os.environ.get("DESERTRACKER_DB_PATH") or os.environ.get("DB_PATH") or "desertracker_deals.db",
            notify_on_price_increase=flag("NOTIFY_ON_PRICE_INCREASE", True),
            seed_on_first_run=flag("SEED_ON_FIRST_RUN", False),
            max_scrolls=num("MAX_SCROLLS", 15, int),
            page_retries=num("PAGE_RETRIES", 2, int),
            headless=os.environ.get("HEADLESS", "1").lower() not in ("0", "false", "no"),
            user_agent=os.environ.get("USER_AGENT", "").strip(),
            dry_run=dry,
            debug=dbg,
        )


@dataclass
class Deal:
    key: str
    title: str
    store: str
    price: float
    low_price: float | None = None
    high_price: float | None = None
    badge: str = ""
    url: str = BASE_URL
    image: str = ""


# --------------------------------------------------------------------------- #
# SQLite Store (`desertracker_deals.db`)
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS products (
    key TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    store TEXT,
    url TEXT,
    image TEXT,
    current_price REAL NOT NULL,
    low_price REAL,
    high_price REAL,
    badge TEXT,
    first_seen REAL NOT NULL,
    last_seen REAL NOT NULL,
    last_alert_ts REAL,
    last_alert_price REAL
);
CREATE TABLE IF NOT EXISTS prices (
    key TEXT NOT NULL,
    ts REAL NOT NULL,
    price REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dt_prices_key_ts ON prices(key, ts);
"""


class Store:
    def __init__(self, path: str, read_only: bool = False):
        self.read_only = read_only
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self.db.commit()

    def commit(self) -> None:
        if not self.read_only:
            self.db.commit()

    def close(self) -> None:
        self.db.close()

    def is_empty(self) -> bool:
        row = self.db.execute("SELECT COUNT(*) AS cnt FROM products").fetchone()
        return int(row["cnt"]) == 0

    def get(self, key: str):
        return self.db.execute("SELECT * FROM products WHERE key=?", (key,)).fetchone()

    def record_seen(self, d: Deal, now: float) -> None:
        if self.read_only:
            return
        self.db.execute(
            """
            INSERT INTO products(
                key, title, store, url, image, current_price,
                low_price, high_price, badge, first_seen, last_seen
            )
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                title=excluded.title,
                store=excluded.store,
                url=excluded.url,
                image=COALESCE(NULLIF(excluded.image, ''), products.image),
                current_price=excluded.current_price,
                low_price=excluded.low_price,
                high_price=excluded.high_price,
                badge=excluded.badge,
                last_seen=excluded.last_seen
            """,
            (
                d.key, d.title, d.store, d.url, d.image, d.price,
                d.low_price, d.high_price, d.badge, now, now,
            ),
        )
        last = self.db.execute(
            "SELECT ts, price FROM prices WHERE key=? ORDER BY ts DESC LIMIT 1",
            (d.key,),
        ).fetchone()
        if last is None or abs(float(last["price"]) - d.price) >= 0.01:
            self.db.execute("INSERT INTO prices(key, ts, price) VALUES(?, ?, ?)", (d.key, now, d.price))

    def mark_alerted(self, key: str, price: float, now: float) -> None:
        if self.read_only:
            return
        self.db.execute(
            "UPDATE products SET last_alert_ts=?, last_alert_price=? WHERE key=?",
            (now, price, key),
        )

    def prune(self, now: float, days: int = 180) -> None:
        if self.read_only:
            return
        cutoff = now - days * 86400
        self.db.execute("DELETE FROM prices WHERE ts < ?", (cutoff,))
        self.db.execute("DELETE FROM products WHERE last_seen < ?", (cutoff,))
        self.db.commit()


# --------------------------------------------------------------------------- #
# Parsing & Scraping Helpers
# --------------------------------------------------------------------------- #
def parse_price(val: str | float | int | None) -> float | None:
    if val is None or val == "":
        return None
    if isinstance(val, (int, float)):
        return round(float(val), 2) if val > 0 else None
    cleaned = re.sub(r"[^\d.]", "", str(val))
    try:
        out = round(float(cleaned), 2)
        return out if out > 0 else None
    except ValueError:
        return None


def make_product_key(url: str, store: str, title: str) -> str:
    if url:
        parsed = urlparse(url)
        clean_path = f"{parsed.netloc}{parsed.path}".strip("/").lower()
        if parsed.path and parsed.path not in ("/", "/deals", "/uae"):
            return hashlib.sha256(clean_path.encode("utf-8")).hexdigest()[:20]
    base = f"{(store or '').strip().lower()}|{(title or '').strip().lower()}"
    return hashlib.sha256(base.encode("utf-8")).hexdigest()[:20]


def default_ua(ver: str) -> str:
    return (
        f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        f"AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{ver.split('.')[0]}.0.0.0 Safari/537.36"
    )


JS_EXTRACT_DEALS = r"""
() => {
    const results = [];
    const seen = new Set();

    const candidates = Array.from(
        document.querySelectorAll('a, article, div[class*="card"], div[class*="deal"], li, div')
    );

    for (const el of candidates) {
        const text = (el.innerText || '').trim();
        if (!text || text.length < 20 || text.length > 650) continue;

        // استبعاد بانرات الكوبونات (مثل بانر كاش باك نون)
        if (/cashback|copy the code|exclusive discount/i.test(text)) continue;

        const priceMatch = text.match(/([\d,]+(?:\.\d{1,2})?)\s*AED/i);
        if (!priceMatch) continue;

        const img = el.querySelector('img');
        if (!img) continue;

        const allPrices = text.match(/[\d,]+(?:\.\d{1,2})?\s*AED/gi) || [];
        if (allPrices.length > 2) continue;

        const lines = text
            .split('\n')
            .map(l => l.trim())
            .filter(Boolean);

        const priceLineIdx = lines.findIndex(l => /[\d,]+(?:\.\d{1,2})?\s*AED/i.test(l));
        if (priceLineIdx === -1) continue;

        const headerLines = lines.slice(0, priceLineIdx).filter(
            l => !/^(all deals|90-day lows|like new|filters|biggest drop)$/i.test(l)
        );
        if (headerLines.length === 0) continue;

        let store = '';
        let title = '';
        if (headerLines.length === 1) {
            title = headerLines[0];
        } else {
            store = headerLines[0];
            title = headerLines.slice(1).join(' ');
        }

        if (!title || title.length < 4) continue;

        const lowMatch = text.match(/Low\s*([\d,]+(?:\.\d{1,2})?)/i);
        const highMatch = text.match(/High\s*([\d,]+(?:\.\d{1,2})?)/i);
        const badgeLine = lines.find(
            l => /lowest|drop|off|save|deal/i.test(l) && !/AED/i.test(l)
        ) || '';

        const anchor = el.tagName.toLowerCase() === 'a'
            ? el
            : (el.querySelector('a[href]') || el.closest('a[href]'));
        const href = anchor ? anchor.getAttribute('href') : '';
        const imgSrc = img.currentSrc || img.getAttribute('src') || img.getAttribute('data-src') || '';

        const dedupeKey = `${title.toLowerCase()}|${priceMatch[1]}`;
        if (seen.has(dedupeKey)) continue;
        seen.add(dedupeKey);

        results.push({
            store,
            title,
            price_str: priceMatch[1],
            low_str: lowMatch ? lowMatch[1] : null,
            high_str: highMatch ? highMatch[1] : null,
            badge: badgeLine,
            href,
            img_src: imgSrc
        });
    }

    return results;
}
"""


def scrape_desertracker(cfg: Config) -> list[Deal]:
    raw_items: list[dict] = []
    api_urls_found: list[str] = []

    with sync_playwright() as pw:
        browser = pw.chromium.launch(
            headless=cfg.headless,
            args=[
                "--disable-blink-features=AutomationControlled",
                "--no-sandbox",
                "--disable-dev-shm-usage",
            ],
        )
        try:
            context = browser.new_context(
                user_agent=cfg.user_agent or default_ua(browser.version),
                viewport={"width": 1366, "height": 900},
                locale="en-AE",
                timezone_id="Asia/Dubai",
            )
            context.route(
                "**/*",
                lambda r: r.abort() if r.request.resource_type in ("font", "media") else r.continue_(),
            )
            page = context.new_page()
            page.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")

            if cfg.debug:
                def on_response(resp):
                    ct = resp.headers.get("content-type", "")
                    if "application/json" in ct or "/api/" in resp.url:
                        api_urls_found.append(f"[{resp.status}] {resp.url}")
                page.on("response", on_response)

            for attempt in range(1, cfg.page_retries + 1):
                try:
                    log.info(f"Scanning {cfg.target_url} (attempt {attempt})")
                    resp = page.goto(cfg.target_url, timeout=45_000, wait_until="domcontentloaded")
                    status_code = resp.status if resp else "N/A"
                    log.info(f"HTTP Status: {status_code} | URL: {page.url}")

                    try:
                        page.wait_for_function(
                            "() => document.body && /\\d+\\s*AED/i.test(document.body.innerText)",
                            timeout=30_000,
                        )
                    except PWTimeout:
                        log.warning("AED prices did not appear within 30s.")

                    page.wait_for_timeout(1500)

                    # التمرير التدريجي لتحميل كل العروض
                    last_height = 0
                    for _ in range(cfg.max_scrolls):
                        load_more = page.locator(
                            "button:has-text('Load more'), button:has-text('Show more'), button:has-text('View more')"
                        )
                        if load_more.count() > 0 and load_more.first.is_visible():
                            try:
                                load_more.first.click(timeout=2500)
                                page.wait_for_timeout(1500)
                            except Exception:
                                pass

                        page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                        page.wait_for_timeout(random.randint(1000, 1500))
                        new_height = page.evaluate("document.body.scrollHeight")
                        if new_height == last_height:
                            break
                        last_height = new_height

                    raw_items = page.evaluate(JS_EXTRACT_DEALS)
                    if raw_items:
                        break
                    log.warning("0 items extracted on this attempt.")
                except Exception as e:
                    log.warning(f"Attempt {attempt} failed: {e}")
                    if attempt < cfg.page_retries:
                        time.sleep(random.uniform(2, 4))

            if cfg.debug and not raw_items:
                log.info(f"DEBUG Page Title: {page.title()}")
                preview = page.evaluate("() => (document.body?.innerText || '').slice(0, 600)")
                log.info(f"DEBUG Body Preview:\n{preview}")
                try:
                    os.makedirs("debug", exist_ok=True)
                    page.screenshot(path=f"debug/desertracker_{int(time.time())}.png")
                except Exception:
                    pass
        finally:
            browser.close()

    if cfg.debug and api_urls_found:
        log.info("Detected JSON/API endpoints:")
        for u in sorted(set(api_urls_found)):
            log.info(f"  -> {u}")

    deals: list[Deal] = []
    seen_keys: set[str] = set()
    for item in raw_items:
        price = parse_price(item.get("price_str"))
        if price is None:
            continue

        title = (item.get("title") or "").strip()
        store = (item.get("store") or "").strip()
        full_url = urljoin(cfg.target_url, item["href"]) if item.get("href") else cfg.target_url
        full_img = urljoin(cfg.target_url, item["img_src"]) if item.get("img_src") else ""
        if full_img and not full_img.startswith("http"):
            full_img = ""

        key = make_product_key(full_url, store, title)
        if key in seen_keys:
            continue
        seen_keys.add(key)

        deals.append(
            Deal(
                key=key,
                title=title[:180],
                store=store[:80],
                price=price,
                low_price=parse_price(item.get("low_str")),
                high_price=parse_price(item.get("high_str")),
                badge=(item.get("badge") or "").strip()[:120],
                url=full_url,
                image=full_img,
            )
        )

    log.info(f"Extracted {len(deals)} unique deals from DeserTracker.")
    return deals


# --------------------------------------------------------------------------- #
# Telegram Formatting & Sender (Matched to Amazon Hunter)
# --------------------------------------------------------------------------- #
def format_deal_message(d: Deal, status: str, old_price: float | None = None) -> str:
    esc = html.escape

    if status == "NEW":
        header = "🔥 <b>عرض جديد على DeserTracker</b>"
        price_lines = [f"💰 السعر الحالي: <b>AED {d.price:,.2f}</b>"]
    else:
        prev = old_price if old_price is not None else d.price
        diff = round(d.price - prev, 2)
        pct = round((abs(diff) / prev) * 100, 1) if prev > 0 else 0.0
        if diff < 0:
            header = f"📉🔥 <b>انخفاض سعر على DeserTracker (-{pct:g}%)</b>"
            delta_line = f"🔻 نزل بمقدار: <b>AED {abs(diff):,.2f}</b>"
        else:
            header = f"📈 <b>تغيير في السعر على DeserTracker (+{pct:g}%)</b>"
            delta_line = f"🔺 ارتفع بمقدار: <b>AED {abs(diff):,.2f}</b>"
        price_lines = [
            f"💵 السعر السابق: <s>AED {prev:,.2f}</s>",
            f"💰 السعر الجديد: <b>AED {d.price:,.2f}</b>",
            delta_line,
        ]

    lines = [
        header,
        "",
        f"🏪 المتجر/القسم: <b>{esc(d.store or 'UAE Store')}</b>",
        f"📦 <b>{esc(d.title)}</b>",
        *price_lines,
    ]

    if d.low_price is not None and d.high_price is not None:
        lines.append(f"📊 النطاق السعري: Low AED {d.low_price:,.2f} — High AED {d.high_price:,.2f}")
    if d.badge:
        lines.append(f"✨ <i>{esc(d.badge)}</i>")

    lines += ["", f'🛒 <a href="{esc(d.url, quote=True)}">اضغط هنا لفتح العرض</a>']
    return "\n".join(lines)


class Telegram:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.s = requests.Session()
        self.base = f"https://api.telegram.org/bot{cfg.telegram_token}"

    def _post(self, method: str, data: dict) -> bool:
        for attempt in range(1, 4):
            try:
                r = self.s.post(f"{self.base}/{method}", data=data, timeout=20)
                if r.status_code == 429:
                    retry_after = min(int(r.json().get("parameters", {}).get("retry_after", 5)), 60)
                    log.warning(f"Telegram 429 rate limit; sleeping {retry_after}s")
                    time.sleep(retry_after)
                    continue
                if r.ok:
                    return True
                log.warning(f"Telegram {method} failed: HTTP {r.status_code} {r.text[:160]}")
                return False
            except requests.RequestException as e:
                log.warning(f"Telegram {method} network error: {type(e).__name__}")
                time.sleep(2 * attempt)
        return False

    def send_text(self, text: str, disable_preview: bool = False) -> bool:
        if self.cfg.dry_run:
            print("---- [dry-run] ----\n" + text + "\n")
            return True
        return self._post(
            "sendMessage",
            {
                "chat_id": self.cfg.telegram_chat_id,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": "true" if disable_preview else "false",
            },
        )

    def send_deal(self, d: Deal, status: str, old_price: float | None = None) -> bool:
        text = format_deal_message(d, status=status, old_price=old_price)
        if self.cfg.dry_run:
            return self.send_text(text)
        if d.image and len(text) <= 1000:
            if self._post(
                "sendPhoto",
                {
                    "chat_id": self.cfg.telegram_chat_id,
                    "photo": d.image,
                    "caption": text,
                    "parse_mode": "HTML",
                },
            ):
                return True
        return self.send_text(text)


# --------------------------------------------------------------------------- #
# Main Orchestrator
# --------------------------------------------------------------------------- #
def run(cfg: Config) -> int:
    store = Store(cfg.db_path, read_only=cfg.dry_run)
    tg = Telegram(cfg)
    now = time.time()

    try:
        store.prune(now, days=180)
        first_run_seed = cfg.seed_on_first_run and store.is_empty()
        if first_run_seed:
            log.info("SEED_ON_FIRST_RUN=true on empty DB: recording current deals without sending alerts.")

        deals = scrape_desertracker(cfg)
        if not deals:
            log.warning("No deals scraped this run.")
            return 0

        sent_new = 0
        sent_changed = 0
        skipped_same = 0
        failed_send = 0

        for d in deals:
            prev = store.get(d.key)
            store.record_seen(d, now)

            # 1) منتج جديد أو لم يُرسَل من قبل
            if prev is None or prev["last_alert_price"] is None:
                if first_run_seed:
                    store.mark_alerted(d.key, d.price, now)
                    store.commit()
                    continue

                if tg.send_deal(d, status="NEW"):
                    store.mark_alerted(d.key, d.price, now)
                    store.commit()
                    sent_new += 1
                    time.sleep(1.1)
                else:
                    failed_send += 1
                continue

            # 2) منتج أُرسل من قبل: لا يُرسل إلا إذا تغيّر سعره عن آخر سعر تم إرساله
            last_alert_price = float(prev["last_alert_price"])
            if abs(d.price - last_alert_price) >= 0.01:
                should_notify = (d.price < last_alert_price) or cfg.notify_on_price_increase
                if should_notify and not first_run_seed:
                    if tg.send_deal(d, status="PRICE_CHANGED", old_price=last_alert_price):
                        store.mark_alerted(d.key, d.price, now)
                        store.commit()
                        sent_changed += 1
                        time.sleep(1.1)
                    else:
                        failed_send += 1
                else:
                    # السعر ارتفع و NOTIFY_ON_PRICE_INCREASE=false -> نحدّث السعر المرجعي بصمت
                    store.mark_alerted(d.key, d.price, now)
                    store.commit()
            else:
                skipped_same += 1

        store.commit()
        log.info(
            f"Done | new sent: {sent_new} | price-changed sent: {sent_changed} | "
            f"skipped (same price): {skipped_same} | failed send: {failed_send}"
        )
        return 0
    finally:
        store.commit()
        store.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="DeserTracker UAE Deals Hunter")
    ap.add_argument("--dry-run", action="store_true", help="print messages without sending or writing DB")
    ap.add_argument("--debug", action="store_true", help="log detected API endpoints and save screenshot on empty scrape")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return run(Config.from_env(dry_run=args.dry_run, debug=args.debug))


if __name__ == "__main__":
    sys.exit(main())
