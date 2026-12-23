#!/usr/bin/env python3
"""
DeserTracker UAE Smart Deal Hunter (UC Mode + CDP IIFE-Safe Enrichment + Full Details)
======================================================================================
- Fixes `SyntaxError: Illegal return statement` in SeleniumBase CDP Mode by wrapping all
  JS payloads in `JSON.stringify((() => { ... })())`.
- Scans Homepage + `/prices` (configurable via `SCAN_PRICES_PAGE`) so results aren't
  capped at the 8 homepage cards.
- Enriches every new / price-changed deal from its `/p/...` product page:
  cross-store UAE prices, promo codes, resale/savings metrics, price history stats,
  product notes, high-res image, and outbound merchant link.
- Auto-migrates existing URLs/prices from any prior table in `desertracker_deals.db`
  so already-sent items are not duplicated.

Usage:
    python desertracker_hunter.py
    python desertracker_hunter.py --dry-run
    python desertracker_hunter.py --force-url "https://www.desertracker.com/p/..."
"""
from __future__ import annotations

import argparse
import html
import json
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

BASE_URL = "https://www.desertracker.com"


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Config:
    telegram_token: str
    telegram_chat_id: str
    target_url: str = f"{BASE_URL}/"
    scan_prices_page: bool = True
    notify_on_price_increase: bool = True
    seed_on_first_run: bool = False
    max_scrolls: int = 15
    max_pages: int = 3
    min_change_aed: float = 1.0
    max_alerts_per_run: int = 25
    enrich_details: bool = True
    use_xvfb: bool = True
    debug_mode: bool = False
    db_path: str = "desertracker_deals.db"
    page_retries: int = 2
    dry_run: bool = False
    force_url: str = ""

    @classmethod
    def from_env(cls, dry_run: bool = False, force_url: str = "") -> "Config":
        def req(name: str) -> str:
            val = os.environ.get(name, "").strip()
            if not val:
                raise SystemExit(f"Missing required environment variable: {name}")
            return val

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
        default_xvfb = sys.platform.startswith("linux")
        return cls(
            telegram_token=os.environ.get("TELEGRAM_TOKEN", "") if dry else req("TELEGRAM_TOKEN"),
            telegram_chat_id=os.environ.get("TELEGRAM_CHAT_ID", "") if dry else req("TELEGRAM_CHAT_ID"),
            target_url=os.environ.get("TARGET_URL", "").strip() or f"{BASE_URL}/",
            scan_prices_page=flag("SCAN_PRICES_PAGE", True),
            notify_on_price_increase=flag("NOTIFY_ON_PRICE_INCREASE", True),
            seed_on_first_run=flag("SEED_ON_FIRST_RUN", False),
            max_scrolls=num("MAX_SCROLLS", 15, int),
            max_pages=num("MAX_PAGES", 3, int),
            min_change_aed=num("MIN_CHANGE_AED", 1.0, float),
            max_alerts_per_run=num("MAX_ALERTS_PER_RUN", 25, int),
            enrich_details=flag("ENRICH_DETAILS", True),
            use_xvfb=flag("USE_XVFB", default_xvfb),
            debug_mode=flag("DEBUG_MODE", False),
            db_path=os.environ.get("DB_PATH", "").strip() or "desertracker_deals.db",
            page_retries=num("PAGE_RETRIES", 2, int),
            dry_run=dry,
            force_url=force_url.strip(),
        )


@dataclass
class StoreOffer:
    store: str
    price: float
    url: str = ""
    note: str = ""


@dataclass
class Deal:
    key: str
    url: str
    title: str
    price: float | None
    old_price: float | None = None
    discount_pct: float | None = None
    store: str = ""
    image: str = ""
    badge: str = ""
    # Enriched fields from /p/... product page
    buy_url: str = ""
    store_offers: list[StoreOffer] = field(default_factory=list)
    promo_codes: list[str] = field(default_factory=list)
    resale_lines: list[str] = field(default_factory=list)
    price_stats: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    enriched: bool = False
    # DB comparison state
    alert_kind: str = ""           # "new" | "drop" | "increase" | "forced"
    prev_price: float | None = None
    min_price: float | None = None
    max_price: float | None = None


# --------------------------------------------------------------------------- #
# Parsing Helpers
# --------------------------------------------------------------------------- #
_AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩٫٬", "0123456789.,")
_CTRL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f\u200e\u200f\u202a-\u202e\ufeff\xa0]")
_NUM_RE = re.compile(r"\d[\d,]*(?:\.\d+)?")
_TEXT_PRICE_RE = re.compile(
    r"(?:AED|Dhs?\.?|د\.إ\.?|درهم)[ \t]*(?P<a>\d[\d,]*(?:\.\d+)?)"
    r"|(?P<b>\d[\d,]*(?:\.\d+)?)[ \t]*(?:AED|Dhs?\b|درهم)",
    re.I,
)
_PCT_RE = re.compile(r"(?:[-−–]\s*(\d{1,2})\s*%|(\d{1,2})\s*%\s*(?:off|save|cheaper|خصم))", re.I)
_PROMO_CODE_RE = re.compile(r"\b[A-Z0-9]{4,14}\b")

_KNOWN_STORES = (
    "Amazon.ae", "Amazon", "Noon", "Carrefour", "Sharaf DG", "Jumbo", "Virgin Megastore",
    "Emax", "Lulu", "LuLu", "Namshi", "SHEIN", "iHerb", "Microless", "Geekay", "FirstCry",
    "Mumzworld", "Eyewa", "Sephora", "Max Fashion", "H&M", "6thStreet", "Ounass",
    "Sun & Sand Sports", "Nike", "Adidas", "Apple", "Samsung", "Dyson", "IKEA",
    "Bath & Body Works", "Centrepoint", "Home Centre", "Home Box", "Trendyol",
)


def clean_text(s: str | None) -> str:
    return re.sub(r"\s+", " ", _CTRL_RE.sub(" ", s or "")).strip()


def canonical_product_url(href: str | None) -> str:
    if not href:
        return ""
    full = href if href.startswith("http") else urljoin(BASE_URL, href)
    p = urlparse(full)
    if "desertracker.com" not in p.netloc.lower():
        return ""
    path = p.path.rstrip("/")
    if not path.startswith("/p/"):
        return ""
    return f"{BASE_URL}{path}"


def deal_key(url: str) -> str:
    p = urlparse(url)
    return p.path.rstrip("/").lower() or url.split("?")[0].rstrip("/").lower()


def parse_price(s: str | float | int | None) -> float | None:
    if s is None or s == "":
        return None
    if isinstance(s, (int, float)):
        return float(s) if s > 0 else None
    cleaned = _CTRL_RE.sub(" ", str(s)).translate(_AR_DIGITS)
    m = _NUM_RE.search(cleaned)
    if not m:
        return None
    raw_num = m.group()
    if "," in raw_num and "." not in raw_num:
        parts = raw_num.split(",")
        if len(parts) >= 2 and 1 <= len(parts[-1]) <= 2:
            raw_num = "".join(parts[:-1]) + "." + parts[-1]
        else:
            raw_num = raw_num.replace(",", "")
    else:
        raw_num = raw_num.replace(",", "")
    try:
        val = float(raw_num)
        return val if val > 0 else None
    except ValueError:
        return None


def extract_prices_in_line(line: str) -> list[float]:
    out: list[float] = []
    cleaned = _CTRL_RE.sub(" ", line or "").translate(_AR_DIGITS)
    for m in _TEXT_PRICE_RE.finditer(cleaned):
        val = parse_price(m.group("a") or m.group("b"))
        if val:
            out.append(val)
    return out


def detect_store_in_text(text: str) -> str:
    low = (text or "").lower()
    for st in _KNOWN_STORES:
        if st.lower() in low:
            return st
    return ""


# --------------------------------------------------------------------------- #
# SQLite Store (with Automatic Legacy Table Migration)
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS dt_deals (
    key TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    title TEXT,
    store TEXT,
    last_price REAL,
    min_price REAL,
    max_price REAL,
    old_price REAL,
    first_seen REAL,
    last_seen REAL,
    last_alert_ts REAL,
    last_alert_price REAL,
    enriched_ok INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS dt_prices (
    key TEXT NOT NULL,
    ts REAL NOT NULL,
    price REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dt_prices_key_ts ON dt_prices(key, ts);
CREATE TABLE IF NOT EXISTS dt_meta (
    k TEXT PRIMARY KEY,
    v TEXT
);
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

    def count_deals(self) -> int:
        row = self.db.execute("SELECT COUNT(*) AS c FROM dt_deals").fetchone()
        return int(row["c"]) if row else 0

    def get(self, key: str):
        return self.db.execute("SELECT * FROM dt_deals WHERE key=?", (key,)).fetchone()

    def meta_get(self, k: str) -> str | None:
        row = self.db.execute("SELECT v FROM dt_meta WHERE k=?", (k,)).fetchone()
        return row["v"] if row else None

    def meta_set(self, k: str, v) -> None:
        if self.read_only:
            return
        self.db.execute(
            "INSERT INTO dt_meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (k, str(v)),
        )

    def migrate_existing_tables(self, now: float) -> int:
        """One-time import from any pre-existing table in desertracker_deals.db to prevent duplicate alerts."""
        if self.meta_get("legacy_migrated") == "1":
            return 0
        tables = [
            r["name"]
            for r in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            if r["name"] not in ("dt_deals", "dt_prices", "dt_meta", "sqlite_sequence")
        ]
        imported = 0
        for tbl in tables:
            try:
                cols = {r["name"] for r in self.db.execute(f'PRAGMA table_info("{tbl}")').fetchall()}
                url_col = next((c for c in ("url", "product_url", "link", "href", "key", "slug") if c in cols), None)
                price_col = next((c for c in ("last_price", "price", "current_price", "last_alert_price") if c in cols), None)
                title_col = next((c for c in ("title", "name") if c in cols), None)
                if not url_col or not price_col:
                    continue
                sel_title = f'"{title_col}"' if title_col else "''"
                rows = self.db.execute(f'SELECT "{url_col}" AS u, "{price_col}" AS p, {sel_title} AS t FROM "{tbl}"').fetchall()
                for r in rows:
                    raw_u = str(r["u"] or "").strip()
                    p_val = parse_price(r["p"])
                    if not raw_u:
                        continue
                    url = canonical_product_url(raw_u) or (f"{BASE_URL}{raw_u}" if raw_u.startswith("/p/") else raw_u)
                    k = deal_key(url)
                    if not self.read_only:
                        cur = self.db.execute(
                            """INSERT OR IGNORE INTO dt_deals
                               (key, url, title, last_price, min_price, max_price, first_seen, last_seen, last_alert_ts, last_alert_price)
                               VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                            (k, url, clean_text(str(r["t"] or ""))[:180], p_val, p_val, p_val, now, now, now, p_val),
                        )
                        if cur.rowcount > 0:
                            imported += 1
            except Exception as e:
                log.debug(f"Skipped legacy table {tbl}: {e}")
        if not self.read_only:
            self.meta_set("legacy_migrated", "1")
            self.db.commit()
        if imported:
            log.info(f"Migrated {imported} existing deal records from legacy table(s) in DB.")
        return imported

    def upsert_deal(self, d: Deal, now: float, alerted: bool = False) -> None:
        if self.read_only:
            return
        prev = self.get(d.key)
        p = d.price
        if prev is None:
            min_p = p
            max_p = p
            alert_ts = now if alerted else None
            alert_p = p if alerted else None
            self.db.execute(
                """INSERT INTO dt_deals
                   (key, url, title, store, last_price, min_price, max_price, old_price,
                    first_seen, last_seen, last_alert_ts, last_alert_price, enriched_ok)
                   VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (d.key, d.url, d.title, d.store, p, min_p, max_p, d.old_price,
                 now, now, alert_ts, alert_p, 1 if d.enriched else 0),
            )
        else:
            prev_min = prev["min_price"]
            prev_max = prev["max_price"]
            min_p = min(prev_min, p) if (prev_min is not None and p is not None) else (p if p is not None else prev_min)
            max_p = max(prev_max, p) if (prev_max is not None and p is not None) else (p if p is not None else prev_max)
            alert_ts = now if alerted else prev["last_alert_ts"]
            alert_p = p if (alerted and p is not None) else prev["last_alert_price"]
            self.db.execute(
                """UPDATE dt_deals SET
                     url=?, title=COALESCE(NULLIF(?, ''), title), store=COALESCE(NULLIF(?, ''), store),
                     last_price=COALESCE(?, last_price), min_price=?, max_price=?,
                     old_price=COALESCE(?, old_price), last_seen=?,
                     last_alert_ts=?, last_alert_price=?,
                     enriched_ok=CASE WHEN ?=1 THEN 1 ELSE enriched_ok END
                   WHERE key=?""",
                (d.url, d.title, d.store, p, min_p, max_p, d.old_price, now,
                 alert_ts, alert_p, 1 if d.enriched else 0, d.key),
            )

        if p is not None:
            last = self.db.execute(
                "SELECT ts, price FROM dt_prices WHERE key=? ORDER BY ts DESC LIMIT 1", (d.key,)
            ).fetchone()
            if last is None or abs(float(last["price"]) - p) > 0.01 or (now - float(last["ts"])) >= 3600:
                self.db.execute("INSERT INTO dt_prices(key, ts, price) VALUES(?, ?, ?)", (d.key, now, p))


# --------------------------------------------------------------------------- #
# CDP / WebDriver Safe JavaScript Bridge (Fixes `Illegal return statement`!)
# --------------------------------------------------------------------------- #
def eval_js(sb, js_body: str, default=None):
    """Wrap any JS body containing `return` inside an IIFE + JSON.stringify so it works
    identically in SeleniumBase CDP Mode (`sb.cdp.evaluate`) and regular WebDriver."""
    wrapped = f"JSON.stringify((() => {{\n{js_body}\n}})())"
    try:
        if getattr(sb, "cdp", None) is not None:
            raw = sb.cdp.evaluate(wrapped)
        else:
            raw = sb.execute_script(f"return {wrapped};")
        if raw is None or raw == "" or raw == "undefined":
            return default
        if isinstance(raw, str):
            return json.loads(raw)
        return raw
    except Exception as e:
        raise RuntimeError(str(e)) from e


def open_url(sb, url: str, first_load: bool = False) -> None:
    if first_load:
        try:
            sb.activate_cdp_mode(url)
            return
        except Exception as e:
            log.warning(f"CDP activation fallback to UC open: {e}")
            sb.uc_open_with_reconnect(url, 4)
            return

    if getattr(sb, "cdp", None) is not None:
        sb.cdp.open(url)
    else:
        sb.open(url)


def smart_sleep(sb, sec: float) -> None:
    if getattr(sb, "cdp", None) is not None:
        sb.cdp.sleep(sec)
    else:
        sb.sleep(sec)


def wait_for_aed_content(sb, timeout_s: float = 20.0) -> bool:
    deadline = time.time() + timeout_s
    tried_captcha = False
    while time.time() < deadline:
        info = eval_js(
            sb,
            r"""
            const title = (document.title || '').toLowerCase();
            const txt = (document.body && document.body.innerText) ? document.body.innerText : '';
            const aedCount = (txt.match(/\bAED\b/gi) || []).length;
            const cf = /just a moment|attention required|checking your browser|cloudflare/i.test(title + ' ' + txt.slice(0, 500));
            return { aedCount, cf, len: txt.length, title };
            """,
            default={},
        ) or {}
        if info.get("aedCount", 0) >= 1 and not info.get("cf"):
            return True
        if info.get("cf") and not tried_captcha:
            tried_captcha = True
            log.info("Cloudflare challenge detected; attempting UC captcha click...")
            try:
                if getattr(sb, "cdp", None) is not None:
                    sb.cdp.gui_click_captcha()
                else:
                    sb.uc_gui_click_captcha()
            except Exception as e:
                log.debug(f"Captcha click note: {e}")
        smart_sleep(sb, 1.5)
    return False


# --------------------------------------------------------------------------- #
# JS Payloads (Always Executed via `eval_js` IIFE Wrapper)
# --------------------------------------------------------------------------- #
JS_DEBUG_PAGE_STATS = r"""
const txt = (document.body && document.body.innerText) ? document.body.innerText : '';
const aedMentions = (txt.match(/\bAED\b/gi) || []).length;
const buttons = [];
const seen = new Set();
document.querySelectorAll('a, button').forEach(el => {
  const t = (el.innerText || el.textContent || '').replace(/\s+/g, ' ').trim();
  if (t.length >= 2 && t.length <= 40 && !seen.has(t)) {
    seen.add(t);
    buttons.push(t);
  }
});
return {
  url: location.href,
  aedMentions,
  scrollHeight: document.body ? document.body.scrollHeight : 0,
  buttons: buttons.slice(0, 25),
};
"""

JS_EXTRACT_CARDS = r"""
const out = [];
const seen = new Set();
const links = Array.from(document.querySelectorAll('a[href*="/p/"]'));

for (const a of links) {
  const href = a.getAttribute('href') || '';
  if (!href || !href.includes('/p/')) continue;
  const normPath = href.split('?')[0].split('#')[0].replace(/\/+$/, '');
  if (seen.has(normPath)) continue;

  // Walk up to find the nearest card wrapper containing a price + image without swallowing the whole grid
  let card = a;
  let bestCard = a;
  for (let i = 0; i < 6 && card && card.parentElement; i++) {
    const p = card.parentElement;
    if (!p || p.tagName === 'BODY' || p.tagName === 'MAIN') break;
    const pLinks = new Set(Array.from(p.querySelectorAll('a[href*="/p/"]')).map(x => (x.getAttribute('href') || '').split('?')[0]));
    if (pLinks.size > 1) break;
    const txt = (p.innerText || '');
    if (/\bAED\b/i.test(txt)) {
      bestCard = p;
    }
    card = p;
  }

  const text = (bestCard.innerText || a.innerText || '').trim();
  if (!text || text.length < 6) continue;

  const img = bestCard.querySelector('img') || a.querySelector('img');
  const heading = bestCard.querySelector('h1, h2, h3, h4, [class*="title"], [class*="name"]');
  const delEl = bestCard.querySelector('del, s, [class*="line-through"], [class*="old"], [class*="was"]');

  seen.add(normPath);
  out.push({
    href,
    title: heading ? (heading.innerText || heading.textContent || '').trim() : '',
    img_alt: img ? (img.getAttribute('alt') || '').trim() : '',
    image: img ? (img.currentSrc || img.getAttribute('src') || '') : '',
    old_text: delEl ? (delEl.innerText || delEl.textContent || '').trim() : '',
    text: text.slice(0, 1200),
  });
}
return out;
"""

JS_CLICK_LOAD_MORE = r"""
const candidates = Array.from(document.querySelectorAll('button, a'));
for (const el of candidates) {
  const txt = (el.innerText || el.textContent || '').replace(/\s+/g, ' ').trim().toLowerCase();
  if (!txt) continue;
  if (/^(load more|show more|view more|more deals|next|next page|عرض المزيد)$/.test(txt)) {
    const rect = el.getBoundingClientRect();
    if (rect.width > 0 && rect.height > 0 && !el.disabled) {
      el.scrollIntoView({ block: 'center' });
      el.click();
      return { clicked: true, label: txt, href: el.getAttribute('href') || '' };
    }
  }
}
return { clicked: false };
"""

JS_ENRICH_PRODUCT = r"""
const txtClean = s => (s || '').replace(/[\u200e\u200f\u202a-\u202e\ufeff\xa0]/g, ' ').replace(/\s+/g, ' ').trim();

// 1. Title & main image
const h1 = document.querySelector('h1');
const title = h1 ? txtClean(h1.innerText || h1.textContent) : '';
const ogImg = document.querySelector('meta[property="og:image"]')?.getAttribute('content') || '';
let mainImg = ogImg;
if (!mainImg) {
  const imgs = Array.from(document.querySelectorAll('main img, article img, img'));
  const big = imgs.find(im => (im.naturalWidth || im.width || 0) >= 160 && !(im.src || '').includes('logo'));
  mainImg = big ? (big.currentSrc || big.src || '') : '';
}

// 2. Full visible page lines for structured parsing
const mainRoot = document.querySelector('main') || document.body;
const rawText = (mainRoot ? mainRoot.innerText : '') || '';
const lines = rawText.split(/\n+/).map(txtClean).filter(Boolean);

// 3. Strikethrough / old price
const oldEl = mainRoot ? mainRoot.querySelector('del, s, [class*="line-through"], [class*="was"]') : null;
const oldText = oldEl ? txtClean(oldEl.innerText || oldEl.textContent) : '';

// 4. Cross-store offers & outbound merchant links
const offers = [];
const seenOffer = new Set();
const merchantLinks = Array.from(document.querySelectorAll('a[href]')).filter(a => {
  const h = a.getAttribute('href') || '';
  if (!h || h.startsWith('#') || h.startsWith('javascript:')) return false;
  if (h.startsWith('/p/') || h.startsWith('/coupons') || h.startsWith('/prices')) return false;
  const isOut = /^https?:\/\//i.test(h) && !h.includes('desertracker.com');
  const isGo = /^\/(?:go|out|r|redirect|visit|click)\//i.test(h);
  return isOut || isGo;
});

let primaryBuyUrl = '';
for (const a of merchantLinks) {
  const href = a.href || a.getAttribute('href') || '';
  if (!href) continue;
  if (!primaryBuyUrl && !/chromewebstore|google\.com\/chrome|twitter|x\.com|instagram|facebook|tiktok|t\.me|telegram/i.test(href)) {
    primaryBuyUrl = href;
  }
  let row = a;
  for (let i = 0; i < 4 && row && row.parentElement; i++) {
    const p = row.parentElement;
    const t = txtClean(p.innerText || '');
    if (/\bAED\b/i.test(t) && t.length <= 240) {
      row = p;
      break;
    }
    row = p;
  }
  const rowText = txtClean(row.innerText || a.innerText || '');
  if (/\bAED\b/i.test(rowText) && rowText.length <= 260) {
    const key = rowText.slice(0, 90);
    if (!seenOffer.has(key)) {
      seenOffer.add(key);
      offers.push({ text: rowText, href });
    }
  }
}

// Also scan table rows / list items that show store comparisons even without direct outbound <a>
document.querySelectorAll('table tr, [class*="store"], [class*="offer"], [class*="compare"], li').forEach(el => {
  const t = txtClean(el.innerText || '');
  if (t.length >= 8 && t.length <= 180 && /\bAED\b/i.test(t)) {
    const key = t.slice(0, 90);
    if (!seenOffer.has(key)) {
      seenOffer.add(key);
      const a = el.querySelector('a[href]');
      const href = a ? (a.href || a.getAttribute('href') || '') : '';
      offers.push({ text: t, href });
    }
  }
});

// 5. Promo / coupon codes near copy buttons or code chips
const promoCandidates = [];
document.querySelectorAll('code, [class*="coupon"], [class*="promo"], [class*="code"], button').forEach(el => {
  const t = txtClean(el.innerText || el.textContent || '');
  if (t.length >= 4 && t.length <= 80 && /(?:code|coupon|copy|copied|off|خصم|كوبون)/i.test(t)) {
    promoCandidates.push(t);
  }
});

// 6. Product description / notes paragraphs
const noteParagraphs = [];
const seenNote = new Set();
document.querySelectorAll('main p, article p, [class*="note"] p, [class*="note"], [class*="summary"], [class*="desc"]').forEach(el => {
  const t = txtClean(el.innerText || el.textContent || '');
  if (t.length >= 25 && t.length <= 280 && !seenNote.has(t)) {
    if (!/add to chrome|sign in|cookie|privacy policy|terms of service|all rights reserved/i.test(t)) {
      seenNote.add(t);
      noteParagraphs.push(t);
    }
  }
});

return {
  title,
  image: mainImg,
  old_text: oldText,
  buy_url: primaryBuyUrl,
  lines: lines.slice(0, 140),
  offers: offers.slice(0, 20),
  promo_candidates: promoCandidates.slice(0, 15),
  note_paragraphs: noteParagraphs.slice(0, 6),
};
"""


# --------------------------------------------------------------------------- #
# Parsing Scraped Cards & Enriched Product Details
# --------------------------------------------------------------------------- #
def parse_listing_card(raw: dict) -> Deal | None:
    url = canonical_product_url(raw.get("href"))
    if not url:
        return None

    raw_text = raw.get("text") or ""
    lines = [clean_text(ln) for ln in raw_text.splitlines() if clean_text(ln)]

    title = clean_text(raw.get("title")) or clean_text(raw.get("img_alt"))
    if len(title) < 6:
        for ln in lines:
            if len(ln) >= 10 and not _TEXT_PRICE_RE.search(ln) and not re.match(r"^(?:[-−]?\d+%|new|hot|deal|save)\b", ln, re.I):
                title = ln
                break
    if len(title) < 4:
        return None
    title = title[:170]

    # Collect AED prices line by line (never crossing newlines)
    prices: list[float] = []
    for ln in lines:
        if re.search(r"\b(?:save|resale|profit|cheaper|lowest|avg|average|high)\b", ln, re.I):
            continue
        prices.extend(extract_prices_in_line(ln))
    if not prices:
        for ln in lines:
            prices.extend(extract_prices_in_line(ln))

    price = prices[0] if prices else None
    old_price = parse_price(raw.get("old_text"))
    if old_price is None and price and len(prices) >= 2:
        higher = [p for p in prices[1:] if p > price * 1.03]
        if higher:
            old_price = max(higher)
    if old_price and price and old_price <= price:
        old_price = None

    discount_pct = None
    if price and old_price and old_price > price:
        discount_pct = round((1 - price / old_price) * 100, 1)
    else:
        m = _PCT_RE.search(raw_text.translate(_AR_DIGITS))
        if m:
            val = next((g for g in m.groups() if g), None)
            if val:
                discount_pct = float(val)

    store = detect_store_in_text(raw_text)
    image = raw.get("image") or ""
    if image and not image.startswith("http"):
        image = urljoin(BASE_URL, image)

    return Deal(
        key=deal_key(url),
        url=url,
        title=title,
        price=price,
        old_price=old_price,
        discount_pct=discount_pct,
        store=store,
        image=image if image.startswith("http") else "",
    )


def apply_enrichment(d: Deal, data: dict) -> None:
    if not isinstance(data, dict):
        return

    real_title = clean_text(data.get("title"))
    if len(real_title) >= 6:
        d.title = real_title[:180]

    img = (data.get("image") or "").strip()
    if img.startswith("http"):
        d.image = img

    buy_url = (data.get("buy_url") or "").strip()
    if buy_url.startswith("http"):
        d.buy_url = buy_url

    lines = [clean_text(x) for x in (data.get("lines") or []) if clean_text(x)]

    # 1. Cross-store offers
    offers_by_store: dict[str, StoreOffer] = {}
    for row in data.get("offers") or []:
        t = clean_text(row.get("text"))
        st = detect_store_in_text(t)
        if not st:
            continue
        ps = extract_prices_in_line(t)
        if not ps:
            continue
        p_val = min(ps)
        href = (row.get("href") or "").strip()
        if href and "desertracker.com" in href.lower():
            href = ""
        prev_off = offers_by_store.get(st)
        if prev_off is None or p_val < prev_off.price:
            offers_by_store[st] = StoreOffer(store=st, price=p_val, url=href)

    # Fallback: pair adjacent store-name line + AED price line
    for i, ln in enumerate(lines):
        st = detect_store_in_text(ln)
        if not st or len(ln) > 70 or st in offers_by_store:
            continue
        ps = extract_prices_in_line(ln)
        if not ps and i + 1 < len(lines):
            ps = extract_prices_in_line(lines[i + 1])
        if ps:
            offers_by_store[st] = StoreOffer(store=st, price=min(ps))

    d.store_offers = sorted(offers_by_store.values(), key=lambda o: o.price)[:8]
    if d.store_offers:
        cheapest = d.store_offers[0]
        if d.price is None or cheapest.price < d.price * 0.99:
            d.price = cheapest.price
        if not d.store:
            d.store = cheapest.store

    # 2. Old price refinement
    old_p = parse_price(data.get("old_text"))
    if old_p and d.price and old_p > d.price:
        d.old_price = old_p
        d.discount_pct = round((1 - d.price / old_p) * 100, 1)

    # 3. Promo / coupon codes (e.g. DTRK10)
    codes: list[str] = []
    seen_codes: set[str] = set()
    noise_words = {"AED", "COPIED", "COPY", "CODE", "COUPON", "PROMO", "SHOP", "FREE", "SALE", "DEAL", "SAVE", "OFF", "HTTPS", "HTTP", "HTML", "CHROME"}
    for cand in list(data.get("promo_candidates") or []) + [ln for ln in lines if re.search(r"code|coupon|copied|promo|خصم|كوبون", ln, re.I)]:
        for m in _PROMO_CODE_RE.finditer(cand):
            token = m.group(0)
            if token in noise_words or token.isdigit() or token in seen_codes:
                continue
            if re.search(r"[A-Z]", token) and (re.search(r"\d", token) or len(token) >= 5):
                seen_codes.add(token)
                codes.append(token)
    d.promo_codes = codes[:4]

    # 4. Resale / savings lines & historical price stats
    resale_lines: list[str] = []
    stats_lines: list[str] = []
    for ln in lines:
        if len(ln) < 6 or len(ln) > 140:
            continue
        if re.search(r"\b(?:resale|resell|profit|save\s+aed|savings|cheaper\s+by|below\s+market)\b", ln, re.I):
            if ln not in resale_lines:
                resale_lines.append(ln)
        elif re.search(r"\b(?:all[- ]time\s+low|lowest|average|avg\s*price|highest|typical|retail\s*price)\b", ln, re.I) and re.search(r"\d", ln):
            if ln not in stats_lines:
                stats_lines.append(ln)
    d.resale_lines = resale_lines[:3]
    d.price_stats = stats_lines[:3]

    # 5. Clean notes
    notes: list[str] = []
    for p in data.get("note_paragraphs") or []:
        c = clean_text(p)
        if c and c != d.title and c not in notes:
            notes.append(c[:220])
    d.notes = notes[:2]
    d.enriched = True


# --------------------------------------------------------------------------- #
# Scraping Workflow (Homepage + /prices + Product Enrichment)
# --------------------------------------------------------------------------- #
def scan_listing_url(sb, url: str, cfg: Config, first_load: bool) -> list[Deal]:
    deals: dict[str, Deal] = {}
    for attempt in range(1, cfg.page_retries + 1):
        try:
            log.info(f"Scanning {url} with UC Mode (attempt {attempt})")
            open_url(sb, url, first_load=(first_load and attempt == 1))
            if not wait_for_aed_content(sb, timeout_s=22.0):
                raise RuntimeError("Timed out waiting for AED prices to load")
            log.info("Deals loaded successfully (AED prices detected).")

            if cfg.debug_mode:
                dbg = eval_js(sb, JS_DEBUG_PAGE_STATS, default={}) or {}
                log.info(
                    f"DEBUG Page | url={dbg.get('url')} | AED mentions: {dbg.get('aedMentions')} | "
                    f"scrollHeight: {dbg.get('scrollHeight')} | buttons/nav: {dbg.get('buttons')}"
                )

            stale_scrolls = 0
            for scroll_idx in range(1, cfg.max_scrolls + 1):
                raw_cards = eval_js(sb, JS_EXTRACT_CARDS, default=[]) or []
                added = 0
                for raw in raw_cards:
                    d = parse_listing_card(raw)
                    if d is None:
                        continue
                    prev = deals.get(d.key)
                    if prev is None:
                        deals[d.key] = d
                        added += 1
                    elif prev.price is None and d.price is not None:
                        deals[d.key] = d

                if scroll_idx == 1:
                    log.info(f"Page 1: extracted {len(raw_cards)} cards (cumulative unique: {len(deals)})")

                if added == 0:
                    stale_scrolls += 1
                    click_res = eval_js(sb, JS_CLICK_LOAD_MORE, default={}) or {}
                    if click_res.get("clicked"):
                        log.info(f"Clicked pagination/load-more button: {click_res.get('label')}")
                        smart_sleep(sb, 2.5)
                        stale_scrolls = 0
                        continue
                else:
                    stale_scrolls = 0

                if stale_scrolls >= 3:
                    break

                eval_js(sb, "window.scrollBy(0, 1400); return true;")
                smart_sleep(sb, random.uniform(0.9, 1.4))

            return list(deals.values())
        except Exception as e:
            log.warning(f"Scan attempt {attempt} failed for {url}: {e}")
            if attempt < cfg.page_retries:
                smart_sleep(sb, 3.0 * attempt)
    return list(deals.values())


def enrich_deal_page(sb, d: Deal) -> bool:
    try:
        open_url(sb, d.url, first_load=False)
        wait_for_aed_content(sb, timeout_s=15.0)
        smart_sleep(sb, 1.0)
        data = eval_js(sb, JS_ENRICH_PRODUCT, default=None)
        if not data:
            return False
        apply_enrichment(d, data)
        log.info(
            f"Enriched {d.key} -> offers={len(d.store_offers)}, codes={len(d.promo_codes)}, "
            f"resale={len(d.resale_lines)}, notes={len(d.notes)}"
        )
        return True
    except Exception as e:
        log.warning(f"Failed to enrich {d.url}: {e}")
        return False


# --------------------------------------------------------------------------- #
# Telegram Formatting & Delivery
# --------------------------------------------------------------------------- #
def format_deal_message(d: Deal) -> str:
    esc = html.escape
    if d.alert_kind == "drop":
        header = "📉🔥 <b>تخفيض جديد على DeserTracker!</b>"
    elif d.alert_kind == "increase":
        header = "📈 <b>تحديث سعر (ارتفع) — DeserTracker</b>"
    elif d.alert_kind == "forced":
        header = "🔎 <b>تفاصيل العرض الكاملة — DeserTracker</b>"
    else:
        header = "🆕🔥 <b>عرض جديد على DeserTracker UAE</b>"

    lines = [header, "", f"📦 <b>{esc(d.title)}</b>"]

    if d.price is not None:
        if d.old_price and d.old_price > d.price:
            saved = round(d.old_price - d.price, 2)
            pct = d.discount_pct or round((saved / d.old_price) * 100, 1)
            lines.append(f"💵 السعر قبل: <s>AED {d.old_price:,.2f}</s>")
            lines.append(f"💰 السعر الحالي: <b>AED {d.price:,.2f}</b>")
            lines.append(f"💸 التوفير: <b>{pct:g}%</b> (AED {saved:,.2f})")
        else:
            lines.append(f"💰 السعر الحالي: <b>AED {d.price:,.2f}</b>")
            if d.discount_pct:
                lines.append(f"🏷️ الخصم: <b>{d.discount_pct:g}%</b>")
    if d.store:
        lines.append(f"🏪 أرخص متجر: <b>{esc(d.store)}</b>")

    if d.prev_price is not None and d.price is not None and abs(d.price - d.prev_price) >= 0.01:
        diff = d.price - d.prev_price
        pct_c = abs(diff) / d.prev_price * 100.0
        if diff < 0:
            lines.append(f"📊 مقارنة بآخر رصد: كان AED {d.prev_price:,.2f} ← <b>نزل AED {abs(diff):,.2f} (-{pct_c:.1f}%)</b>")
        else:
            lines.append(f"📊 مقارنة بآخر رصد: كان AED {d.prev_price:,.2f} ← زاد AED {diff:,.2f} (+{pct_c:.1f}%)")
    if d.min_price is not None and d.price is not None and d.price < d.min_price * 0.995:
        lines.append("🏆 <b>أقل سعر متسجل للمنتج في القاعدة!</b>")

    if len(d.store_offers) >= 2:
        lines.append("")
        lines.append("⚖️ <b>مقارنة الأسعار بين المتاجر:</b>")
        for off in d.store_offers[:5]:
            diff_txt = ""
            if d.price and off.price > d.price * 1.01:
                diff_txt = f" (+AED {off.price - d.price:,.2f})"
            if off.url:
                lines.append(f'• <a href="{esc(off.url, quote=True)}">{esc(off.store)}</a>: <b>AED {off.price:,.2f}</b>{diff_txt}')
            else:
                lines.append(f"• {esc(off.store)}: <b>AED {off.price:,.2f}</b>{diff_txt}")

    if d.promo_codes:
        codes_html = " | ".join(f"<code>{esc(c)}</code>" for c in d.promo_codes)
        lines.append(f"🎟️ أكواد خصم متاحة: {codes_html}")

    if d.resale_lines:
        lines.append("💎 " + esc(" | ".join(d.resale_lines[:2])[:180]))

    if d.price_stats:
        lines.append("📌 " + esc(" | ".join(d.price_stats[:2])[:180]))

    if d.notes:
        lines.append(f"📝 {esc(d.notes[0][:200])}")

    links_row = [f'🔎 <a href="{esc(d.url, quote=True)}">صفحة المقارنة على DeserTracker</a>']
    if d.buy_url:
        links_row.append(f'🛒 <a href="{esc(d.buy_url, quote=True)}">الذهاب للمتجر مباشرة</a>')
    lines += ["", "  |  ".join(links_row)]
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
                    wait = int(r.json().get("parameters", {}).get("retry_after", 5))
                    time.sleep(min(wait, 60))
                    continue
                if r.ok:
                    return True
                log.warning(f"Telegram {method} failed: HTTP {r.status_code} {r.text[:180]}")
                return False
            except requests.RequestException as e:
                log.warning(f"Telegram {method} network error: {type(e).__name__}")
                time.sleep(2 * attempt)
        return False

    def send_deal(self, d: Deal) -> bool:
        text = format_deal_message(d)
        if self.cfg.dry_run:
            print("---- [dry-run] ----\n" + text + "\n")
            return True
        if d.image and len(text) <= 1000:
            if self._post(
                "sendPhoto",
                {"chat_id": self.cfg.telegram_chat_id, "photo": d.image, "caption": text, "parse_mode": "HTML"},
            ):
                return True
        return self._post(
            "sendMessage",
            {
                "chat_id": self.cfg.telegram_chat_id,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": "false",
            },
        )


# --------------------------------------------------------------------------- #
# Main Orchestrator
# --------------------------------------------------------------------------- #
def classify_deal(d: Deal, prev, cfg: Config) -> str:
    """Return 'new' | 'drop' | 'increase' | '' (skip)."""
    if prev is None:
        return "new"
    prev_p = prev["last_price"]
    if d.price is None or prev_p is None:
        return ""
    diff = d.price - float(prev_p)
    if abs(diff) < cfg.min_change_aed:
        return ""
    if diff < 0:
        return "drop"
    if diff > 0 and cfg.notify_on_price_increase:
        return "increase"
    return ""


def run(cfg: Config) -> int:
    store = Store(cfg.db_path, read_only=cfg.dry_run)
    tg = Telegram(cfg)
    now = time.time()

    try:
        store.migrate_existing_tables(now)
        is_empty_db = store.count_deals() == 0

        # Single-URL manual re-enrich / re-send mode
        if cfg.force_url:
            clean_u = canonical_product_url(cfg.force_url) or cfg.force_url
            d = Deal(key=deal_key(clean_u), url=clean_u, title=clean_u, price=None, alert_kind="forced")
            with SB(uc=True, test=True, xvfb=cfg.use_xvfb) as sb:
                open_url(sb, clean_u, first_load=True)
                wait_for_aed_content(sb, timeout_s=18.0)
                smart_sleep(sb, 1.0)
                data = eval_js(sb, JS_ENRICH_PRODUCT, default=None)
                if data:
                    apply_enrichment(d, data)
            if tg.send_deal(d):
                store.upsert_deal(d, time.time(), alerted=True)
                store.commit()
                log.info(f"Force-enriched and sent: {d.title}")
                return 0
            return 1

        urls_to_scan = [cfg.target_url]
        if cfg.scan_prices_page:
            prices_url = f"{BASE_URL}/prices"
            if prices_url.rstrip("/") != cfg.target_url.rstrip("/"):
                urls_to_scan.append(prices_url)

        all_deals_map: dict[str, Deal] = {}
        pending: list[Deal] = []
        skipped_same = 0

        with SB(uc=True, test=True, xvfb=cfg.use_xvfb) as sb:
            for idx, scan_url in enumerate(urls_to_scan):
                found = scan_listing_url(sb, scan_url, cfg, first_load=(idx == 0))
                for d in found:
                    if d.key not in all_deals_map:
                        all_deals_map[d.key] = d
                    elif all_deals_map[d.key].price is None and d.price is not None:
                        all_deals_map[d.key] = d
                if idx + 1 < len(urls_to_scan):
                    smart_sleep(sb, random.uniform(1.2, 2.2))

            unique_deals = list(all_deals_map.values())
            log.info(f"Extracted {len(unique_deals)} unique deals from DeserTracker listing.")

            if is_empty_db and cfg.seed_on_first_run:
                for d in unique_deals:
                    store.upsert_deal(d, time.time(), alerted=False)
                store.commit()
                log.info(f"Seeded {len(unique_deals)} deals on first run (SEED_ON_FIRST_RUN=true). No alerts sent.")
                return 0

            for d in unique_deals:
                prev = store.get(d.key)
                kind = classify_deal(d, prev, cfg)
                if kind:
                    d.alert_kind = kind
                    if prev is not None:
                        d.prev_price = prev["last_price"]
                        d.min_price = prev["min_price"]
                        d.max_price = prev["max_price"]
                    pending.append(d)
                else:
                    skipped_same += 1
                    store.upsert_deal(d, time.time(), alerted=False)
            store.commit()

            log.info(f"Pending alerts to enrich & send: {len(pending)} (skipped same price: {skipped_same})")

            to_process = pending[: cfg.max_alerts_per_run]
            if cfg.enrich_details and to_process:
                for d in to_process:
                    enrich_deal_page(sb, d)
                    smart_sleep(sb, random.uniform(0.8, 1.5))

        new_sent = 0
        changed_sent = 0
        failed_send = 0
        for d in to_process:
            if tg.send_deal(d):
                if d.alert_kind == "new":
                    new_sent += 1
                else:
                    changed_sent += 1
                store.upsert_deal(d, time.time(), alerted=True)
                store.commit()
                time.sleep(0.9)
            else:
                failed_send += 1

        log.info(
            f"Done | new sent: {new_sent} | price-changed sent: {changed_sent} | "
            f"skipped (same price): {skipped_same} | failed send: {failed_send}"
        )
        return 0
    finally:
        store.commit()
        store.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="DeserTracker UAE Smart Deal Hunter")
    ap.add_argument("--dry-run", action="store_true", help="print Telegram messages without sending or writing DB")
    ap.add_argument("--force-url", default="", help="enrich and send one specific DeserTracker /p/... URL")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = Config.from_env(dry_run=args.dry_run, force_url=args.force_url)
    return run(cfg)


if __name__ == "__main__":
    sys.exit(main())
