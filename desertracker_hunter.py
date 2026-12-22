#!/usr/bin/env python3
"""
DeserTracker UAE Deals Hunter (Full Product-Page Enrichment Edition)
====================================================================
Monitors https://www.desertracker.com/ using SeleniumBase UC Mode,
crawls all pages / load-more batches, tracks deals in SQLite
(`desertracker_deals.db`), opens the product detail page ONLY for new
or price-changed deals to extract full details (store, stock, Like New
offer, other-platform price comparisons, direct Buy link), and sends
rich Telegram alerts.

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
from dataclasses import dataclass, field
from urllib.parse import urljoin, urlparse

import requests
from seleniumbase import SB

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
    notify_on_price_increase: bool = True
    seed_on_first_run: bool = False
    enrich_details: bool = True       # فتح صفحة المنتج لجمع كل التفاصيل قبل الإرسال
    max_scrolls: int = 15
    max_pages: int = 20
    max_alerts_per_run: int = 0       # 0 = بدون حد (إرسال كل العروض الجديدة)
    page_retries: int = 2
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
            enrich_details=flag("ENRICH_DETAILS", True),
            max_scrolls=num("MAX_SCROLLS", 15, int),
            max_pages=num("MAX_PAGES", 20, int),
            max_alerts_per_run=num("MAX_ALERTS_PER_RUN", 0, int),
            page_retries=num("PAGE_RETRIES", 2, int),
            dry_run=dry,
            debug=dbg,
        )


@dataclass
class PlatformOffer:
    store: str
    price: float
    checked: str = ""
    url: str = ""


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
    # حقول إضافية من صفحة المنتج الداخلية
    tracked_by: str = ""
    price_checked: str = ""
    stock_status: str = ""          # "in_stock" | "out_of_stock" | ""
    like_new_price: float | None = None
    like_new_note: str = ""
    like_new_url: str = ""
    other_platforms: list[PlatformOffer] = field(default_factory=list)
    compare_url: str = ""
    buy_url: str = ""
    buy_label: str = ""
    enriched: bool = False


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
    last_alert_price REAL,
    buy_url TEXT,
    like_new_price REAL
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
        self._migrate()
        self.db.commit()

    def _migrate(self) -> None:
        cols = {row["name"] for row in self.db.execute("PRAGMA table_info(products)").fetchall()}
        if "buy_url" not in cols:
            self.db.execute("ALTER TABLE products ADD COLUMN buy_url TEXT")
        if "like_new_price" not in cols:
            self.db.execute("ALTER TABLE products ADD COLUMN like_new_price REAL")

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
                low_price, high_price, badge, first_seen, last_seen,
                buy_url, like_new_price
            )
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                title=excluded.title,
                store=COALESCE(NULLIF(excluded.store, ''), products.store),
                url=excluded.url,
                image=COALESCE(NULLIF(excluded.image, ''), products.image),
                current_price=excluded.current_price,
                low_price=COALESCE(excluded.low_price, products.low_price),
                high_price=COALESCE(excluded.high_price, products.high_price),
                badge=COALESCE(NULLIF(excluded.badge, ''), products.badge),
                last_seen=excluded.last_seen,
                buy_url=COALESCE(NULLIF(excluded.buy_url, ''), products.buy_url),
                like_new_price=COALESCE(excluded.like_new_price, products.like_new_price)
            """,
            (
                d.key, d.title, d.store, d.url, d.image, d.price,
                d.low_price, d.high_price, d.badge, now, now,
                d.buy_url, d.like_new_price,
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


def is_product_detail_url(url: str, base_url: str) -> bool:
    if not url:
        return False
    p = urlparse(url)
    b = urlparse(base_url)
    if p.netloc.lower() != b.netloc.lower():
        return False
    path = (p.path or "").strip("/")
    return bool(path) and path.lower() not in ("deals", "uae")


JS_EXTRACT_DEALS = r"""
const results = [];
const seen = new Set();

const candidates = Array.from(
    document.querySelectorAll('a, article, div[class*="card"], div[class*="deal"], li, div')
).reverse();

for (const el of candidates) {
    const text = (el.innerText || '').trim();
    if (!text || text.length < 20 || text.length > 750) continue;

    if (/cashback|copy the code|exclusive discount/i.test(text)) continue;

    const priceMatch = text.match(/([\d,]+(?:\.\d{1,2})?)\s*AED/i);
    if (!priceMatch) continue;

    const imgs = el.querySelectorAll('img');
    if (imgs.length === 0 || imgs.length > 4) continue;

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
    const img = imgs[0];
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
"""

JS_EXTRACT_PRODUCT_DETAILS = r"""
const bodyText = (document.body?.innerText || '').trim();
const h1 = document.querySelector('h1');
const title = h1 ? (h1.innerText || '').trim() : '';

// الصورة الرئيسية للمنتج
let image = '';
const imgs = Array.from(document.querySelectorAll('main img, article img, img'));
for (const img of imgs) {
    const src = img.currentSrc || img.getAttribute('src') || img.getAttribute('data-src') || '';
    if (!src || src.startsWith('data:')) continue;
    if (/logo|icon|favicon|badge|avatar/i.test(src)) continue;
    const rect = img.getBoundingClientRect();
    if (rect.width >= 80 && rect.height >= 80) {
        image = src;
        break;
    }
}

// زر الشراء المباشر (Buy on amazon.ae / noon.com / ...)
let buy_url = '';
let buy_label = '';
const allLinks = Array.from(document.querySelectorAll('a[href]'));
for (const a of allLinks) {
    const txt = (a.innerText || '').trim().replace(/\s+/g, ' ');
    if (/^buy\s+on\s+/i.test(txt)) {
        buy_label = txt;
        buy_url = a.getAttribute('href') || '';
        break;
    }
}

// اسم المتجر الفعلي (من زر الشراء أو من أعلى الصفحة أو من About this product)
let store = '';
if (buy_label) {
    store = buy_label.replace(/^buy\s+on\s+/i, '').trim();
}
if (!store) {
    const mOn = bodyText.match(/costs\s+[\d,.]+\s*AED\s+on\s+([^\s.,]+(?:\.[^\s.,]+)*)/i);
    if (mOn) store = mOn[1].trim();
}
if (!store) {
    const mTop = bodyText.match(/([a-z0-9.-]+\.(?:ae|com))\s*\n?\s*(?:\||Tracked\s+by)/i);
    if (mTop) store = mTop[1].trim();
}

// عدد المتابعين وتوقيت آخر فحص
const trackedMatch = bodyText.match(/Tracked\s+by\s+(\d+\s+(?:people|person|users?))/i);
const tracked_by = trackedMatch ? trackedMatch[1].trim() : '';

const checkedMatch = bodyText.match(/Price\s+checked\s+([^\n]+)/i);
const price_checked = checkedMatch ? checkedMatch[1].trim() : '';

// حالة التوفر (About this product)
let stock_status = '';
if (/and\s+is\s+in\s+stock|\bin\s+stock\b/i.test(bodyText)) {
    stock_status = 'in_stock';
} else if (/out\s+of\s+stock|currently\s+unavailable/i.test(bodyText)) {
    stock_status = 'out_of_stock';
}

// عرض Like New / Amazon Resale
let like_new_price = null;
let like_new_note = '';
let like_new_url = '';
const likeNewMatch = bodyText.match(/Like\s+new\s*:\s*([\d,]+(?:\.\d{1,2})?)\s*AED([^\n]*)/i);
if (likeNewMatch) {
    like_new_price = likeNewMatch[1];
    like_new_note = (likeNewMatch[2] || '').replace(/^[,\s-]+/, '').trim();
}
for (const a of allLinks) {
    const txt = (a.innerText || '').trim().replace(/\s+/g, ' ');
    if (/like[- ]?new\s+offer/i.test(txt)) {
        like_new_url = a.getAttribute('href') || '';
        break;
    }
}

// قسم مقارنة الأسعار على المنصات الأخرى (Also available on other platforms)
const other_platforms = [];
let compare_url = '';
for (const a of allLinks) {
    const txt = (a.innerText || '').trim().replace(/\s+/g, ' ');
    if (/^compare\s+all\b/i.test(txt)) {
        compare_url = a.getAttribute('href') || '';
        break;
    }
}

const headingEl = Array.from(document.querySelectorAll('h1, h2, h3, h4, div, p')).find(el => {
    const t = (el.innerText || '').trim();
    return /^Also\s+available\s+on\s+other\s+platforms$/i.test(t);
});

if (headingEl) {
    let section = headingEl.parentElement;
    for (let depth = 0; depth < 4 && section; depth++) {
        const st = section.innerText || '';
        if (/[\d,]+(?:\.\d{1,2})?\s*AED/i.test(st)) break;
        section = section.parentElement;
    }

    if (section) {
        const seenRows = new Set();
        const rows = Array.from(section.querySelectorAll('a, li, div')).reverse();
        for (const r of rows) {
            const rt = (r.innerText || '').trim();
            if (!rt || rt.length < 10 || rt.length > 260) continue;
            if (/Also\s+available\s+on\s+other\s+platforms/i.test(rt)) continue;

            const prices = rt.match(/([\d,]+(?:\.\d{1,2})?)\s*AED/gi) || [];
            if (prices.length !== 1) continue;

            // تخطي الصف الذي يشير للصفحة الحالية نفسها
            if (/\bThis\s+page\b/i.test(rt)) continue;

            const pm = rt.match(/([\d,]+(?:\.\d{1,2})?)\s*AED/i);
            if (!pm) continue;

            const rLines = rt.split('\n').map(x => x.trim()).filter(Boolean);
            const pStore = rLines.find(
                l => !/AED/i.test(l) && !/^Checked\b/i.test(l) && !/^This\s+page$/i.test(l) && l.length <= 50
            ) || '';
            if (!pStore) continue;

            const pChecked = rLines.find(l => /^Checked\b/i.test(l)) || '';
            const rAnchor = r.tagName.toLowerCase() === 'a'
                ? r
                : (r.querySelector('a[href]') || r.closest('a[href]'));
            const rHref = rAnchor ? (rAnchor.getAttribute('href') || '') : '';

            const rKey = `${pStore.toLowerCase()}|${pm[1]}`;
            if (seenRows.has(rKey)) continue;
            seenRows.add(rKey);

            other_platforms.push({
                store: pStore,
                price_str: pm[1],
                checked: pChecked,
                href: rHref
            });
        }
    }
}

return {
    title,
    image,
    store,
    tracked_by,
    price_checked,
    stock_status,
    like_new_price,
    like_new_note,
    like_new_url,
    other_platforms,
    compare_url,
    buy_url,
    buy_label
};
"""

JS_CLICK_LOAD_MORE = r"""
const btns = Array.from(document.querySelectorAll('button, a[role="button"], a'));
const target = btns.find(b => {
    if (b.offsetParent === null || b.disabled) return false;
    const txt = (b.innerText || '').trim().replace(/\s+/g, ' ');
    if (!txt || txt.length > 45) return false;
    return /(load\s+more|show\s+more|view\s+more|see\s+more|more\s+deals)/i.test(txt);
});
if (target) {
    target.scrollIntoView({ behavior: 'instant', block: 'center' });
    target.click();
    return (target.innerText || '').trim();
}
return '';
"""

JS_CLICK_NEXT_PAGE = r"""
const isDisabled = el => (
    el.disabled ||
    el.getAttribute('aria-disabled') === 'true' ||
    /\bdisabled\b/i.test(el.className || '')
);
const isVisible = el => el && el.offsetParent !== null && !isDisabled(el);

let target = document.querySelector('a[rel="next"], button[rel="next"], a[aria-label*="next" i], button[aria-label*="next" i]');
if (!isVisible(target)) {
    const candidates = Array.from(document.querySelectorAll('a, button'));
    target = candidates.find(el => {
        if (!isVisible(el)) return false;
        const txt = (el.innerText || '').trim().replace(/\s+/g, ' ');
        return /^(next|next\s+page|›|»|→|>)$/i.test(txt);
    });
}
if (target && isVisible(target)) {
    target.scrollIntoView({ behavior: 'instant', block: 'center' });
    target.click();
    return (target.innerText || target.getAttribute('aria-label') || 'next').trim();
}
return '';
"""

JS_PAGE_DIAGNOSTICS = r"""
const bodyText = document.body?.innerText || '';
const aedCount = (bodyText.match(/[\d,]+(?:\.\d{1,2})?\s*AED/gi) || []).length;
const buttons = Array.from(document.querySelectorAll('button, nav a, [class*="pag"] a, [class*="pag"] button'))
    .filter(el => el.offsetParent !== null)
    .map(el => (el.innerText || el.getAttribute('aria-label') || '').trim().replace(/\s+/g, ' '))
    .filter(t => t && t.length <= 40);
return {
    aedCount,
    uniqueButtons: Array.from(new Set(buttons)).slice(0, 25),
    scrollHeight: document.body?.scrollHeight || 0
};
"""


def is_cloudflare_page(title: str, body: str) -> bool:
    t = (title or "").lower()
    b = (body or "").lower()
    return (
        "just a moment" in t
        or "attention required" in t
        or "performing security verification" in b
        or "verify you are human" in b
        or ("cloudflare" in b and "ray id" in b)
    )


def has_deals_loaded(sb) -> bool:
    try:
        return bool(
            sb.execute_script(
                "return Boolean(document.body && /\\d[\\d.,]*\\s*AED/i.test(document.body.innerText || ''));"
            )
        )
    except Exception:
        return False


def wait_past_cloudflare(sb, rounds: int = 6) -> bool:
    for wait_round in range(rounds):
        if has_deals_loaded(sb):
            return True
        title = sb.get_title() or ""
        body = sb.execute_script("return (document.body?.innerText || '').slice(0, 500);") or ""
        if is_cloudflare_page(title, body):
            log.info(f"Cloudflare challenge detected (round {wait_round + 1}/{rounds}); attempting bypass...")
            try:
                sb.uc_gui_click_captcha()
            except Exception as ce:
                log.warning(f"uc_gui_click_captcha note: {ce}")
            sb.sleep(5)
        else:
            sb.sleep(2.5)
    return has_deals_loaded(sb)


def scrape_listing_in_session(sb, cfg: Config) -> list[Deal]:
    all_raw_items: list[dict] = []

    for attempt in range(1, cfg.page_retries + 1):
        try:
            log.info(f"Scanning {cfg.target_url} with UC Mode (attempt {attempt})")
            sb.uc_open_with_reconnect(cfg.target_url, reconnect_time=6)
            sb.sleep(3)

            if not wait_past_cloudflare(sb, rounds=6):
                title = sb.get_title() or ""
                log.warning(f"Deals did not load on attempt {attempt} | Title: {title!r}")
                continue

            log.info("Deals loaded successfully (AED prices detected).")

            if cfg.debug:
                diag = sb.execute_script(JS_PAGE_DIAGNOSTICS) or {}
                log.info(
                    f"DEBUG Page 1 | AED mentions: {diag.get('aedCount')} | "
                    f"scrollHeight: {diag.get('scrollHeight')} | "
                    f"buttons/nav: {diag.get('uniqueButtons')}"
                )

            prev_sig = None
            for page_num in range(1, cfg.max_pages + 1):
                last_height = 0
                for _ in range(cfg.max_scrolls):
                    sb.execute_script("window.scrollTo(0, document.body.scrollHeight);")
                    sb.sleep(random.uniform(1.0, 1.5))

                    clicked_more = sb.execute_script(JS_CLICK_LOAD_MORE) or ""
                    if clicked_more:
                        log.info(f"Page {page_num}: clicked '{clicked_more}'")
                        sb.sleep(random.uniform(1.8, 2.5))
                        last_height = sb.execute_script("return document.body.scrollHeight;") or 0
                        continue

                    new_height = sb.execute_script("return document.body.scrollHeight;") or 0
                    if new_height == last_height:
                        break
                    last_height = new_height

                page_items = sb.execute_script(JS_EXTRACT_DEALS) or []
                sig = tuple((it.get("title", ""), it.get("price_str", "")) for it in page_items[:3])
                if page_num > 1 and sig == prev_sig:
                    log.info(f"Page {page_num} content unchanged; stopping pagination.")
                    break
                prev_sig = sig

                all_raw_items.extend(page_items)
                log.info(f"Page {page_num}: extracted {len(page_items)} cards (cumulative raw: {len(all_raw_items)})")

                if page_num < cfg.max_pages:
                    next_clicked = sb.execute_script(JS_CLICK_NEXT_PAGE) or ""
                    if not next_clicked:
                        break
                    log.info(f"Page {page_num}: clicked pagination '{next_clicked}' -> page {page_num + 1}")
                    sb.sleep(random.uniform(2.2, 3.2))

            if all_raw_items:
                break
            log.warning("0 items extracted on this attempt.")
        except Exception as e:
            log.warning(f"Attempt {attempt} failed: {e}")
            if attempt < cfg.page_retries:
                time.sleep(random.uniform(3, 5))

    deals: list[Deal] = []
    seen_keys: set[str] = set()
    for item in all_raw_items:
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

    log.info(f"Extracted {len(deals)} unique deals from DeserTracker listing.")
    return deals


def enrich_deal_details(sb, d: Deal, cfg: Config) -> None:
    if not is_product_detail_url(d.url, cfg.target_url):
        return

    try:
        sb.open(d.url)
        sb.sleep(random.uniform(1.6, 2.4))

        if not has_deals_loaded(sb):
            title = sb.get_title() or ""
            body = sb.execute_script("return (document.body?.innerText || '').slice(0, 400);") or ""
            if is_cloudflare_page(title, body):
                sb.uc_open_with_reconnect(d.url, reconnect_time=5)
                wait_past_cloudflare(sb, rounds=4)

        info = sb.execute_script(JS_EXTRACT_PRODUCT_DETAILS) or {}
        if not info:
            return

        if info.get("title"):
            d.title = info["title"].strip()[:180]
        if info.get("image") and info["image"].startswith("http"):
            d.image = info["image"].strip()
        if info.get("store"):
            d.store = info["store"].strip()[:80]

        d.tracked_by = (info.get("tracked_by") or "").strip()
        d.price_checked = (info.get("price_checked") or "").strip()
        d.stock_status = (info.get("stock_status") or "").strip()

        ln_price = parse_price(info.get("like_new_price"))
        if ln_price:
            d.like_new_price = ln_price
            d.like_new_note = (info.get("like_new_note") or "").strip()[:80]
            if info.get("like_new_url"):
                d.like_new_url = urljoin(d.url, info["like_new_url"])

        if info.get("buy_url"):
            d.buy_url = urljoin(d.url, info["buy_url"])
        d.buy_label = (info.get("buy_label") or "").strip()[:60]

        if info.get("compare_url"):
            d.compare_url = urljoin(d.url, info["compare_url"])

        raw_others = info.get("other_platforms") or []
        parsed_others: list[PlatformOffer] = []
        seen_op: set[tuple[str, float]] = set()
        for op in raw_others:
            op_price = parse_price(op.get("price_str"))
            op_store = (op.get("store") or "").strip()
            if not op_price or not op_store:
                continue
            sig = (op_store.lower(), op_price)
            if sig in seen_op:
                continue
            seen_op.add(sig)
            op_url = urljoin(d.url, op["href"]) if op.get("href") else ""
            parsed_others.append(
                PlatformOffer(
                    store=op_store[:50],
                    price=op_price,
                    checked=(op.get("checked") or "").strip()[:50],
                    url=op_url,
                )
            )
        parsed_others.sort(key=lambda x: x.price)
        d.other_platforms = parsed_others[:4]
        d.enriched = True

        log.info(
            f"  Enriched: {d.title[:45]} | store={d.store} | "
            f"like_new={d.like_new_price} | others={len(d.other_platforms)} | buy_url={'yes' if d.buy_url else 'no'}"
        )
    except Exception as e:
        log.warning(f"Failed to enrich {d.url}: {e}")


# --------------------------------------------------------------------------- #
# Telegram Formatting & Sender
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

    store_line = f"🏪 المتجر: <b>{esc(d.store or 'UAE Store')}</b>"
    if d.tracked_by:
        store_line += f"  |  👥 يتابعه {esc(d.tracked_by)}"

    lines = [
        header,
        "",
        store_line,
        f"📦 <b>{esc(d.title)}</b>",
        *price_lines,
    ]

    if d.low_price is not None and d.high_price is not None:
        lines.append(f"📊 النطاق السعري: Low AED {d.low_price:,.2f} — High AED {d.high_price:,.2f}")
    if d.badge:
        lines.append(f"✨ <i>{esc(d.badge)}</i>")

    meta_parts = []
    if d.stock_status == "in_stock":
        meta_parts.append("✅ متوفر في المخزون")
    elif d.stock_status == "out_of_stock":
        meta_parts.append("⚠️ غير متوفر حالياً")
    if d.price_checked:
        meta_parts.append(f"🕒 {esc(d.price_checked)}")
    if meta_parts:
        lines.append("  |  ".join(meta_parts))

    # عرض Like New / Amazon Resale إن وُجد
    if d.like_new_price is not None:
        ln_line = f"♻️ <b>Like New:</b> AED {d.like_new_price:,.2f}"
        if d.like_new_note:
            ln_line += f" ({esc(d.like_new_note)})"
        if d.like_new_url:
            ln_line += f' — <a href="{esc(d.like_new_url, quote=True)}">فتح عرض Like New</a>'
        lines.append(ln_line)

    # مقارنة الأسعار على المنصات الأخرى
    if d.other_platforms:
        lines.append("")
        lines.append("🔎 <b>مقارنة على منصات أخرى:</b>")
        for op in d.other_platforms:
            store_txt = (
                f'<a href="{esc(op.url, quote=True)}">{esc(op.store)}</a>'
                if op.url
                else esc(op.store)
            )
            diff_note = ""
            if op.price < d.price - 0.01:
                save_amt = round(d.price - op.price, 2)
                diff_note = f" <b>(أرخص بـ AED {save_amt:,.2f} 🔥)</b>"
            lines.append(f"• {store_txt}: <b>AED {op.price:,.2f}</b>{diff_note}")

    # الروابط السفلية (الشراء المباشر + صفحة التتبع)
    link_parts = []
    if d.buy_url:
        btn_txt = esc(d.buy_label) if d.buy_label else f"الشراء من {esc(d.store or 'المتجر')}"
        link_parts.append(f'🛒 <a href="{esc(d.buy_url, quote=True)}">{btn_txt}</a>')
    link_parts.append(f'📈 <a href="{esc(d.url, quote=True)}">صفحة التتبع</a>')

    lines += ["", "  |  ".join(link_parts)]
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
        # حد تعليق الصورة في تليجرام 1024 حرفاً
        if d.image and len(text) <= 1020:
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
    use_xvfb = sys.platform.startswith("linux")

    try:
        store.prune(now, days=180)
        first_run_seed = cfg.seed_on_first_run and store.is_empty()
        if first_run_seed:
            log.info("SEED_ON_FIRST_RUN=true on empty DB: recording current deals without sending alerts.")

        sent_new = 0
        sent_changed = 0
        skipped_same = 0
        failed_send = 0
        sent_total = 0

        with SB(uc=True, test=True, xvfb=use_xvfb, headless=False) as sb:
            deals = scrape_listing_in_session(sb, cfg)
            if not deals:
                log.warning("No deals scraped this run.")
                return 0

            # تحديد العروض التي تحتاج إرسالاً (جديدة أو تغيّر سعرها)
            pending: list[tuple[Deal, str, float | None]] = []
            for d in deals:
                prev = store.get(d.key)
                store.record_seen(d, now)

                if prev is None or prev["last_alert_price"] is None:
                    if first_run_seed:
                        store.mark_alerted(d.key, d.price, now)
                        continue
                    pending.append((d, "NEW", None))
                    continue

                last_alert_price = float(prev["last_alert_price"])
                if abs(d.price - last_alert_price) >= 0.01:
                    should_notify = (d.price < last_alert_price) or cfg.notify_on_price_increase
                    if should_notify and not first_run_seed:
                        pending.append((d, "PRICE_CHANGED", last_alert_price))
                    else:
                        store.mark_alerted(d.key, d.price, now)
                else:
                    skipped_same += 1

            store.commit()
            log.info(f"Pending alerts to enrich & send: {len(pending)} (skipped same price: {skipped_same})")

            # فتح صفحة كل عرض مستحق للإرسال فقط لجلب التفاصيل الكاملة ثم إرساله فوراً
            for d, status, old_price in pending:
                if cfg.max_alerts_per_run > 0 and sent_total >= cfg.max_alerts_per_run:
                    break

                if cfg.enrich_details:
                    enrich_deal_details(sb, d, cfg)
                    store.record_seen(d, now)

                if tg.send_deal(d, status=status, old_price=old_price):
                    store.mark_alerted(d.key, d.price, now)
                    store.commit()
                    sent_total += 1
                    if status == "NEW":
                        sent_new += 1
                    else:
                        sent_changed += 1
                    time.sleep(1.1)
                else:
                    failed_send += 1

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
    ap.add_argument("--debug", action="store_true", help="log extra page diagnostics")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return run(Config.from_env(dry_run=args.dry_run, debug=args.debug))


if __name__ == "__main__":
    sys.exit(main())
