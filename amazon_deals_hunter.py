#!/usr/bin/env python3
"""
Amazon.ae Smart Deal Hunter + Seller/Coupon Enricher + Watchlist Tracker
========================================================================
Pipeline:
1. Scrape expanded Amazon.ae targets (Deals, Warehouse, Bestsellers, Movers & Shakers) with pagination.
2. Scrape personal public Amazon.ae Wishlist (WATCHLIST_URL) and alert immediately on any price/stock change.
3. Track price history in SQLite (instant drop vs. last price, 30d median, 365d median & all-time low).
4. Enrich top filtered candidates directly from /dp/ASIN to get:
   - Real Seller Name & Shipped-By info
   - Star Rating & Review Count
   - Hidden Vouchers / Coupons
5. Gemini scores candidates on a calibrated 1-10 scale using full context.
6. Two-tier Telegram alerts:
   - Hot Deals (score >= HOT_AI_SCORE): Individual photo alerts immediately.
   - Good Deals (MIN_AI_SCORE <= score < HOT_AI_SCORE): Clean Digest summary (or individual if SEND_DIGEST=0).

Usage:
    python amazon_deals_hunter.py
    python amazon_deals_hunter.py --dry-run
    python amazon_deals_hunter.py --debug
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
import statistics
import sys
import time
from dataclasses import dataclass
from urllib.parse import urljoin, urlparse

import requests
from google import genai
from google.genai import types
from playwright.sync_api import TimeoutError as PWTimeout
from playwright.sync_api import sync_playwright
from pydantic import BaseModel

log = logging.getLogger("deal-hunter")

BASE_URL = "https://www.amazon.ae"


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Config:
    gemini_api_key: str
    telegram_token: str
    telegram_chat_id: str
    watchlist_url: str = ""
    gemini_model: str = "gemini-3.5-flash-lite"
    amazon_only: bool = False         # require Amazon as seller (checked accurately after enrichment)
    min_discount: float = 10.0        # explicit discount % needed to become a candidate
    instant_drop_pct: float = 7.0     # drop vs. last recorded price (works immediately after 1 sample)
    hist_drop_pct: float = 10.0       # drop vs. 30d/365d median needed to become a candidate
    direct_drop_pct: float = 12.0     # safety net: real DB drop % always included even if AI skips it
    hist_min_samples: int = 3         # minimum samples before 30d/365d median is trusted
    hist_year_days: int = 365
    redrop_pct: float = 5.0           # re-review if price fell this much since last review
    review_ttl_days: int = 2          # re-review rejected items after this many days
    alert_cooldown_days: int = 7      # allow re-alerting a previously alerted item after N days
    min_ai_score: int = 5             # minimum score to show (5-6 go to Digest, 7+ go as Hot Alerts)
    hot_ai_score: int = 7             # threshold for immediate individual photo alerts
    send_digest: bool = True          # group 5-6 deals in one clean digest message
    enrich_details: bool = True       # visit /dp/ASIN for top candidates to get seller, rating, coupon
    max_enrich_items: int = 35        # cap product pages visited per run (speed + anti-block)
    max_per_page: int = 120
    max_ai_items: int = 150
    ai_batch_size: int = 40
    max_alerts_per_run: int = 12      # max individual hot photo alerts per run
    max_digest_items: int = 25        # max good deals inside the digest per run
    page_retries: int = 2
    headless: bool = True
    db_path: str = "deals.db"
    legacy_json: str = "sent_deals.json"
    affiliate_tag: str = ""
    user_agent: str = ""
    dry_run: bool = False

    @classmethod
    def from_env(cls, dry_run: bool = False) -> "Config":
        def req(name: str) -> str:
            value = os.environ.get(name, "").strip()
            if not value:
                raise SystemExit(f"Missing required environment variable: {name}")
            return value

        def num(name: str, default, cast=float):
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
        return cls(
            gemini_api_key=req("GEMINI_API_KEY"),
            telegram_token=os.environ.get("TELEGRAM_TOKEN", "") if dry else req("TELEGRAM_TOKEN"),
            telegram_chat_id=os.environ.get("TELEGRAM_CHAT_ID", "") if dry else req("TELEGRAM_CHAT_ID"),
            watchlist_url=os.environ.get("WATCHLIST_URL", "").strip(),
            gemini_model=os.environ.get("GEMINI_MODEL") or "gemini-3.5-flash-lite",
            amazon_only=flag("AMAZON_ONLY", False),
            min_discount=num("MIN_DISCOUNT", 10.0),
            instant_drop_pct=num("INSTANT_DROP_PCT", 7.0),
            hist_drop_pct=num("HIST_DROP_PCT", 10.0),
            direct_drop_pct=num("DIRECT_DROP_PCT", 12.0),
            hist_min_samples=num("HIST_MIN_SAMPLES", 3, int),
            hist_year_days=num("HIST_YEAR_DAYS", 365, int),
            redrop_pct=num("REDROP_PCT", 5.0),
            review_ttl_days=num("REVIEW_TTL_DAYS", 2, int),
            alert_cooldown_days=num("ALERT_COOLDOWN_DAYS", 7, int),
            min_ai_score=num("MIN_AI_SCORE", 5, int),
            hot_ai_score=num("HOT_AI_SCORE", 7, int),
            send_digest=flag("SEND_DIGEST", True),
            enrich_details=flag("ENRICH_DETAILS", True),
            max_enrich_items=num("MAX_ENRICH_ITEMS", 35, int),
            max_per_page=num("MAX_PER_PAGE", 120, int),
            max_ai_items=num("MAX_AI_ITEMS", 150, int),
            ai_batch_size=num("AI_BATCH_SIZE", 40, int),
            max_alerts_per_run=num("MAX_ALERTS_PER_RUN", 12, int),
            max_digest_items=num("MAX_DIGEST_ITEMS", 25, int),
            page_retries=num("PAGE_RETRIES", 2, int),
            headless=os.environ.get("HEADLESS", "1").lower() not in ("0", "false", "no"),
            db_path=os.environ.get("DB_PATH") or "deals.db",
            legacy_json=os.environ.get("LEGACY_HISTORY_FILE") or "sent_deals.json",
            affiliate_tag=os.environ.get("AFFILIATE_TAG", "").strip(),
            user_agent=os.environ.get("USER_AGENT", "").strip(),
            dry_run=dry,
        )


@dataclass(frozen=True)
class Target:
    name: str
    url: str
    kind: str         # deals | warehouse | bestsellers | movers | watchlist
    max_pages: int = 1


TARGETS = [
    Target("عروض اليوم (Deals)", f"{BASE_URL}/gp/goldbox", "deals", max_pages=1),
    Target("ويرهاوس — الأعلى تقييماً", f"{BASE_URL}/s?i=warehouse-deals&s=review-rank", "warehouse", max_pages=2),
    Target("ويرهاوس — وصل حديثاً", f"{BASE_URL}/s?i=warehouse-deals&s=date-desc-rank", "warehouse", max_pages=2),
    Target("الأكثر مبيعاً — إلكترونيات", f"{BASE_URL}/gp/bestsellers/electronics", "bestsellers", max_pages=2),
    Target("الأكثر مبيعاً — كمبيوتر", f"{BASE_URL}/gp/bestsellers/computers", "bestsellers", max_pages=2),
    Target("الأكثر مبيعاً — سوبرماركت", f"{BASE_URL}/gp/bestsellers/grocery", "bestsellers", max_pages=2),
    Target("قفزات المبيعات — إلكترونيات", f"{BASE_URL}/gp/movers-and-shakers/electronics", "movers", max_pages=1),
    Target("قفزات المبيعات — المنزل والمطبخ", f"{BASE_URL}/gp/movers-and-shakers/kitchen", "movers", max_pages=1),
]


@dataclass
class Deal:
    key: str
    source: str
    kind: str
    url: str
    title: str
    price: float | None
    old_price: float | None = None
    discount_pct: float | None = None
    condition: str = ""
    image: str = ""
    seller_name: str = ""
    shipped_by: str = ""
    sold_by_amazon: bool | None = None
    rating: float | None = None
    reviews_count: int | None = None
    coupon: str = ""
    last_price: float | None = None
    instant_drop_pct: float | None = None
    hist_median: float | None = None
    hist_drop_pct: float | None = None
    year_median: float | None = None
    year_drop_pct: float | None = None
    year_min: float | None = None
    is_all_time_low: bool = False
    id: int = -1


@dataclass
class WatchItem:
    key: str
    url: str
    title: str
    price: float | None
    old_price: float | None = None
    image: str = ""


class Verdict(BaseModel):
    id: int
    score: int
    reason: str


class ScrapeError(Exception):
    pass


# --------------------------------------------------------------------------- #
# Parsing helpers
# --------------------------------------------------------------------------- #
ASIN_RE = re.compile(r"/(?:dp|gp/product|gp/aw/d)/([A-Z0-9]{10})(?:[/?#]|$)")
ASIN_ONLY_RE = re.compile(r"[A-Z0-9]{10}")
_AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩٫٬", "0123456789.,")
_NUM_RE = re.compile(r"\d[\d,]*(?:\.\d+)?")
_TEXT_PRICE_RE = re.compile(
    r"(?:AED|Dhs?\.?|د\.إ\.?|درهم)\s*(?P<a>\d[\d,]*(?:\.\d+)?)"
    r"|(?P<b>\d[\d,]*(?:\.\d+)?)\s*(?:AED|Dhs?\b|درهم)",
    re.I,
)
_BADGE_RE = re.compile(r"(?:[-−–]\s*(\d{1,2})\s*%)|(?:(\d{1,2})\s*%\s*off)", re.I)
_NOISE_TITLE_RE = re.compile(
    r"^\s*(?:\d{1,2}\s*%\s*off|ends\s+in|deal\s+of\s+the\s+day|lightning\s+deal|limited\s+time\s+deal)\b",
    re.I,
)
_COND_RE = re.compile(
    r"(Used\s*[-–]\s*(?:Like New|Very Good|Good|Acceptable)|Open[- ]box|Renewed|Refurbished|Pre-?owned)",
    re.I,
)
_CTRL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")

_AMAZON_SELLER_RE = re.compile(r"\bamazon\b|أمازون|امازون", re.I)
_SOLD_BY_AMAZON_CARD_RE = re.compile(
    r"(?:sold\s+by\s+amazon(?:\.ae)?|dispatched\s+from\s+and\s+sold\s+by\s+amazon(?:\.ae)?|"
    r"ships\s+from\s+and\s+sold\s+by\s+amazon(?:\.ae)?|يُباع\s+بواسطة\s+أمازون|يباع\s+بواسطة\s+أمازون)",
    re.I,
)
_OTHER_SELLER_CARD_RE = re.compile(
    r"(?:sold\s+by\s+(?!amazon\b)[a-z0-9][a-z0-9 .,&'-]{1,40}|يُباع\s+بواسطة\s+(?!أمازون)[^\n]{2,40})",
    re.I,
)


def clean_text(s: str | None) -> str:
    s = _CTRL_RE.sub(" ", s or "")
    return re.sub(r"\s+", " ", s).strip()


def is_amazon_seller_name(name: str) -> bool:
    return bool(_AMAZON_SELLER_RE.search(name or ""))


def detect_seller_from_card(text: str, target_kind: str) -> tuple[str, bool | None]:
    if target_kind == "warehouse":
        return "Amazon Warehouse", True
    t = text or ""
    if _SOLD_BY_AMAZON_CARD_RE.search(t):
        return "Amazon.ae", True
    if _OTHER_SELLER_CARD_RE.search(t):
        return "", False
    return "", None


def parse_price(s: str | None) -> float | None:
    if not s:
        return None
    m = _NUM_RE.search(s.translate(_AR_DIGITS))
    if not m:
        return None
    try:
        value = float(m.group().replace(",", ""))
    except ValueError:
        return None
    return value if value > 0 else None


def parse_rating(s: str | None) -> float | None:
    if not s:
        return None
    m = _NUM_RE.search(s.translate(_AR_DIGITS))
    if not m:
        return None
    try:
        val = float(m.group().replace(",", ""))
        return val if 0 < val <= 5.0 else None
    except ValueError:
        return None


def parse_int(s: str | None) -> int | None:
    if not s:
        return None
    m = _NUM_RE.search(s.translate(_AR_DIGITS))
    if not m:
        return None
    try:
        val = int(float(m.group().replace(",", "")))
        return val if val >= 0 else None
    except ValueError:
        return None


def prices_in_text(text: str) -> list[float]:
    out = []
    for m in _TEXT_PRICE_RE.finditer((text or "").translate(_AR_DIGITS)):
        value = parse_price(m.group("a") or m.group("b"))
        if value:
            out.append(value)
    return out


def first_meaningful_line(text: str | None) -> str:
    for line in (text or "").splitlines():
        line = clean_text(line)
        if (
            len(line) >= 12
            and not re.match(r"^(AED|Dhs?|درهم|[-−–]?\d)", line, re.I)
            and not _NOISE_TITLE_RE.match(line)
            and "sponsored" not in line.lower()
        ):
            return line
    return ""


def deal_key(url: str) -> str:
    m = ASIN_RE.search(url)
    if m:
        return m.group(1)
    return url.split("?")[0].split("#")[0].rstrip("/")


def canonical_url(href: str, asin: str) -> str:
    if asin:
        return f"{BASE_URL}/dp/{asin}"
    if not href:
        return ""
    full = href if href.startswith("http") else urljoin(BASE_URL, href)
    host = urlparse(full).netloc.lower()
    if not (host == "amazon.ae" or host.endswith(".amazon.ae")):
        return ""
    return full.split("?")[0].split("#")[0]


def clean_coupon(raw: str) -> str:
    c = clean_text(raw)
    c = re.sub(r"\b(Terms|Shop items|الشروط)\b.*$", "", c, flags=re.I).strip()
    return c[:90]


def parse_card(raw: dict, target: Target) -> Deal | None:
    href = raw.get("href") or ""
    asin = (raw.get("asin") or "").strip().upper()
    if not ASIN_ONLY_RE.fullmatch(asin):
        m = ASIN_RE.search(href)
        asin = m.group(1) if m else ""
    url = canonical_url(href, asin)
    if not url:
        return None

    raw_text = raw.get("text") or ""
    text = clean_text(raw_text)
    cand_title = clean_text(raw.get("title"))
    if target.kind == "deals" and (len(cand_title) < 8 or _NOISE_TITLE_RE.match(cand_title)):
        title = first_meaningful_line(raw_text) or clean_text(raw.get("img_alt")) or cand_title
    else:
        title = cand_title if len(cand_title) >= 5 else first_meaningful_line(raw_text)
    if len(title) < 5:
        return None
    title = title[:160]

    price = parse_price(raw.get("price"))
    old_price = parse_price(raw.get("old_price"))
    if price is None:
        nums = prices_in_text(text)
        if nums:
            price = nums[0]
            higher = [n for n in nums[1:] if n > price * 1.05]
            if old_price is None and higher:
                old_price = max(higher)

    discount = None
    if price and old_price and old_price > price:
        discount = round((1 - price / old_price) * 100, 1)
    else:
        m = _BADGE_RE.search(text)
        if m:
            discount = float(m.group(1) or m.group(2))
    if discount is not None and not (1 <= discount <= 95):
        discount = None

    cond = _COND_RE.search(text)
    image = raw.get("image") or ""
    seller_name, sold_by_amz = detect_seller_from_card(raw_text, target.kind)
    return Deal(
        key=deal_key(url),
        source=target.name,
        kind=target.kind,
        url=url,
        title=title,
        price=price,
        old_price=old_price if (old_price and price and old_price > price) else None,
        discount_pct=discount,
        condition=clean_text(cond.group(1)) if cond else "",
        image=image if image.startswith("http") else "",
        seller_name=seller_name,
        sold_by_amazon=sold_by_amz,
        rating=parse_rating(raw.get("rating")),
        reviews_count=parse_int(raw.get("reviews")),
        coupon=clean_coupon(raw.get("coupon") or ""),
    )


def parse_watch_card(raw: dict) -> WatchItem | None:
    href = raw.get("href") or ""
    asin = (raw.get("asin") or "").strip().upper()
    if not ASIN_ONLY_RE.fullmatch(asin):
        m = ASIN_RE.search(href)
        asin = m.group(1) if m else ""
    url = canonical_url(href, asin)
    if not url:
        return None

    raw_text = raw.get("text") or ""
    text = clean_text(raw_text)
    title = clean_text(raw.get("title"))
    if len(title) < 3:
        title = first_meaningful_line(raw_text)
    if len(title) < 3:
        return None
    title = title[:160]

    price = parse_price(raw.get("price"))
    if price is None:
        dp_raw = (raw.get("data_price") or "").strip()
        if dp_raw and "inf" not in dp_raw.lower():
            try:
                val = float(dp_raw.replace(",", ""))
                if val > 0:
                    price = val
            except ValueError:
                pass
    if price is None:
        low_text = text.lower()
        if "unavailable" not in low_text and "غير متوفر" not in text:
            nums = prices_in_text(text)
            if nums:
                price = nums[0]

    old_price = parse_price(raw.get("old_price"))
    if not (old_price and price and old_price > price):
        old_price = None

    image = raw.get("image") or ""
    return WatchItem(
        key=deal_key(url),
        url=url,
        title=title,
        price=price,
        old_price=old_price,
        image=image if image.startswith("http") else "",
    )


# --------------------------------------------------------------------------- #
# Persistence: SQLite (backward-compatible with existing deals.db)
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS products (
    key TEXT PRIMARY KEY, title TEXT, source TEXT, url TEXT,
    first_seen REAL, last_seen REAL,
    last_review_ts REAL, last_review_price REAL,
    last_alert_ts REAL, last_alert_price REAL
);
CREATE TABLE IF NOT EXISTS prices (key TEXT NOT NULL, ts REAL NOT NULL, price REAL NOT NULL);
CREATE INDEX IF NOT EXISTS idx_prices_key_ts ON prices(key, ts);
CREATE TABLE IF NOT EXISTS watchlist (
    key TEXT PRIMARY KEY,
    title TEXT,
    url TEXT,
    last_price REAL,
    min_price REAL,
    max_price REAL,
    in_stock INTEGER,
    last_seen REAL
);
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
"""


class Store:
    def __init__(self, path: str):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self._ensure_columns()
        self.db.commit()

    def _ensure_columns(self) -> None:
        cols = {r["name"] for r in self.db.execute("PRAGMA table_info(products)").fetchall()}
        if "seller_name" not in cols:
            self.db.execute("ALTER TABLE products ADD COLUMN seller_name TEXT")

    def commit(self) -> None:
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def get(self, key: str):
        return self.db.execute("SELECT * FROM products WHERE key=?", (key,)).fetchone()

    def watch_get(self, key: str):
        return self.db.execute("SELECT * FROM watchlist WHERE key=?", (key,)).fetchone()

    def watch_upsert(
        self,
        key: str,
        title: str,
        url: str,
        last_price: float | None,
        min_price: float | None,
        max_price: float | None,
        in_stock: int,
        now: float,
    ) -> None:
        self.db.execute(
            """INSERT INTO watchlist(key,title,url,last_price,min_price,max_price,in_stock,last_seen)
               VALUES(?,?,?,?,?,?,?,?)
               ON CONFLICT(key) DO UPDATE SET
                 title=excluded.title,
                 url=excluded.url,
                 last_price=excluded.last_price,
                 min_price=excluded.min_price,
                 max_price=excluded.max_price,
                 in_stock=excluded.in_stock,
                 last_seen=excluded.last_seen""",
            (key, title, url, last_price, min_price, max_price, in_stock, now),
        )

    def last_recorded_price(self, key: str) -> float | None:
        row = self.db.execute(
            "SELECT price FROM prices WHERE key=? ORDER BY ts DESC LIMIT 1", (key,)
        ).fetchone()
        return float(row["price"]) if row else None

    def price_stats(self, key: str, now: float, days: int = 30) -> tuple[float | None, float | None, int]:
        rows = self.db.execute(
            "SELECT price FROM prices WHERE key=? AND ts>=?", (key, now - days * 86400)
        ).fetchall()
        if not rows:
            return None, None, 0
        values = [r["price"] for r in rows]
        return statistics.median(values), min(values), len(values)

    def record_price(self, d: Deal, now: float) -> None:
        self.db.execute(
            """INSERT INTO products(key,title,source,url,first_seen,last_seen,seller_name)
               VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(key) DO UPDATE SET
                 title=excluded.title,
                 source=excluded.source,
                 url=excluded.url,
                 last_seen=excluded.last_seen,
                 seller_name=COALESCE(NULLIF(excluded.seller_name, ''), products.seller_name)""",
            (d.key, d.title, d.source, d.url, now, now, d.seller_name),
        )
        if d.price is None:
            return
        last = self.db.execute(
            "SELECT ts, price FROM prices WHERE key=? ORDER BY ts DESC LIMIT 1", (d.key,)
        ).fetchone()
        if last is None or abs(last["price"] - d.price) > 0.005 or now - last["ts"] >= 1800:
            self.db.execute("INSERT INTO prices(key,ts,price) VALUES(?,?,?)", (d.key, now, d.price))

    def mark_reviewed(self, key: str, price: float | None, now: float) -> None:
        self.db.execute(
            "UPDATE products SET last_review_ts=?, last_review_price=? WHERE key=?", (now, price, key)
        )

    def mark_alerted(self, key: str, price: float | None, now: float) -> None:
        self.db.execute(
            """UPDATE products SET last_review_ts=?, last_review_price=?,
               last_alert_ts=?, last_alert_price=? WHERE key=?""",
            (now, price, now, price, key),
        )

    def prune(self, now: float, price_days: int = 365, product_days: int = 365) -> None:
        self.db.execute("DELETE FROM prices WHERE ts<?", (now - price_days * 86400,))
        self.db.execute("DELETE FROM products WHERE last_seen<?", (now - product_days * 86400,))
        self.db.commit()

    def meta_get(self, k: str) -> str | None:
        row = self.db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        return row["v"] if row else None

    def meta_set(self, k: str, v) -> None:
        self.db.execute(
            "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v))
        )

    def migrate_legacy(self, path: str, now: float) -> int:
        if self.meta_get("legacy_migrated") or not os.path.exists(path):
            return 0
        try:
            with open(path, "r", encoding="utf-8") as f:
                urls = json.load(f)
        except (OSError, ValueError) as e:
            log.warning("Could not read legacy history %s: %s", path, e)
            return 0
        count = 0
        for url in urls if isinstance(urls, list) else []:
            if not isinstance(url, str):
                continue
            self.db.execute(
                """INSERT OR IGNORE INTO products
                   (key,url,first_seen,last_seen,last_review_ts,last_alert_ts)
                   VALUES(?,?,?,?,?,?)""",
                (deal_key(url), url, now, now, now, now),
            )
            count += 1
        self.meta_set("legacy_migrated", "1")
        self.db.commit()
        log.info("Imported %d URLs from legacy history", count)
        return count


# --------------------------------------------------------------------------- #
# Candidate selection & ranking
# --------------------------------------------------------------------------- #
def is_candidate(d: Deal, cfg: Config) -> bool:
    """Numeric pre-filter: catches explicit deals, coupons, warehouse, and real price drops."""
    if d.price is None:
        return False
    if cfg.amazon_only and d.kind != "warehouse" and d.sold_by_amazon is False:
        return False
    if d.kind == "warehouse":
        return True
    if d.coupon:
        return True
    if (d.discount_pct or 0) >= cfg.min_discount:
        return True
    if (d.instant_drop_pct or 0) >= cfg.instant_drop_pct:
        return True
    if (d.hist_drop_pct or 0) >= cfg.hist_drop_pct:
        return True
    if (d.year_drop_pct or 0) >= cfg.hist_drop_pct:
        return True
    if d.is_all_time_low:
        return True
    return False


def should_review(prev, d: Deal, now: float, cfg: Config) -> bool:
    """Smart re-review logic: catches bounce-and-drop deals without spamming."""
    if prev is None or prev["last_review_ts"] is None:
        return True

    last_price = prev["last_review_price"]
    if d.price and last_price and d.price <= last_price * (1 - cfg.redrop_pct / 100):
        return True  # dropped further since last review

    # Price bounced up and dropped again (>= instant_drop_pct) after at least 24h from last alert
    last_alert_ts = prev["last_alert_ts"] or 0
    if (d.instant_drop_pct or 0) >= cfg.instant_drop_pct and (now - last_alert_ts) >= 86400:
        return True

    # Rejected items get another look after review_ttl_days
    if prev["last_alert_ts"] is None and (now - prev["last_review_ts"]) / 86400 >= cfg.review_ttl_days:
        return True

    # Previously alerted items can re-alert after alert_cooldown_days if still a great price
    if prev["last_alert_ts"] is not None:
        days_since_alert = (now - prev["last_alert_ts"]) / 86400
        if days_since_alert >= cfg.alert_cooldown_days:
            if prev["last_alert_price"] is None or (d.price and d.price <= prev["last_alert_price"] * 1.02):
                return True

    return False


def candidate_priority(d: Deal) -> float:
    """Prioritize real measured price drops and all-time lows above unverified badges."""
    score = max(
        (d.instant_drop_pct or 0) * 1.6,
        (d.hist_drop_pct or 0) * 1.5,
        (d.year_drop_pct or 0) * 1.4,
        (d.discount_pct or 0) * 1.0,
    )
    if d.is_all_time_low:
        score += 18
    if d.coupon:
        score += 12
    if d.kind == "warehouse":
        score += 10
    if d.kind == "movers":
        score += 8
    return score


# --------------------------------------------------------------------------- #
# Scraping + Product Detail Enrichment (Seller, Rating, Coupons)
# --------------------------------------------------------------------------- #
CARD_SELECTOR = (
    '[data-testid="product-card"], '
    '[data-testid="deal-card"], '
    'div[data-deal-id], '
    '[data-component-type="s-search-result"], '
    'div[data-asin]:not([data-asin=""]), '
    ".zg-grid-general-faceout"
)

WATCHLIST_SELECTOR = 'li[data-itemid], div[data-itemid], .g-item-sortable'

JS_EXTRACT = """
els => els.map(e => {
  const a = e.querySelector('a[data-testid="product-card-link"], a[href*="/dp/"], a[href*="/deal/"], a[href*="/gp/product/"]');
  const priceEl = e.querySelector('.a-price:not(.a-text-price) .a-offscreen');
  const oldEl = e.querySelector('.a-price.a-text-price .a-offscreen, .a-text-price .a-offscreen');
  const img = e.querySelector('img');
  const titleEl = e.querySelector('h2, [class*="title"], [class*="Title"], .p13n-sc-truncate-desktop-type2');
  const ratingEl = e.querySelector('.a-icon-star-small .a-icon-alt, .a-icon-star .a-icon-alt');
  const reviewsEl = e.querySelector('a[href*="#customerReviews"] span, span.s-underline-text');
  const couponEl = e.querySelector('.s-coupon-unclipped, .s-coupon-highlight-color');
  return {
    asin: e.getAttribute('data-asin') || '',
    href: a ? a.getAttribute('href') : null,
    title: titleEl ? titleEl.innerText : (img ? (img.alt || '') : ''),
    img_alt: img ? (img.alt || '') : '',
    price: priceEl ? priceEl.textContent : '',
    old_price: oldEl ? oldEl.textContent : '',
    rating: ratingEl ? ratingEl.textContent : '',
    reviews: reviewsEl ? reviewsEl.textContent : '',
    coupon: couponEl ? couponEl.innerText : '',
    text: (e.innerText || '').slice(0, 1000),
    image: img ? (img.currentSrc || img.src || '') : ''
  };
})
"""

JS_EXTRACT_WATCHLIST = """
els => els.map(e => {
  const a = e.querySelector('a[id^="itemName_"], h2 a[href*="/dp/"], a[href*="/dp/"], a[href*="/gp/product/"]');
  const priceEl = e.querySelector('span[id^="itemPrice_"] .a-offscreen, .a-price:not(.a-text-price) .a-offscreen');
  const oldEl = e.querySelector('.a-price.a-text-price .a-offscreen, .a-text-price .a-offscreen');
  const img = e.querySelector('img');
  const params = e.getAttribute('data-reposition-action-params') || '';
  const m = params.match(/ASIN:([A-Z0-9]{10})/i);
  return {
    item_id: e.getAttribute('data-itemid') || '',
    asin: (m ? m[1] : '') || e.getAttribute('data-asin') || '',
    href: a ? a.getAttribute('href') : null,
    title: a ? (a.getAttribute('title') || a.innerText || '') : (img ? (img.alt || '') : ''),
    data_price: e.getAttribute('data-price') || '',
    price: priceEl ? priceEl.textContent : '',
    old_price: oldEl ? oldEl.textContent : '',
    text: (e.innerText || '').slice(0, 600),
    image: img ? (img.currentSrc || img.src || '') : ''
  };
})
"""

JS_EXTRACT_PRODUCT_DETAILS = """
() => {
  const txt = sel => {
    const el = document.querySelector(sel);
    return el ? (el.innerText || el.textContent || '').trim() : '';
  };

  let seller =
    txt('[offer-display-feature-name="desktop-merchant-info"] .offer-display-feature-text-message') ||
    txt('#merchantInfoFeature_feature_div .offer-display-feature-text-message') ||
    txt('#sellerProfileTriggerId');

  let shippedBy =
    txt('[offer-display-feature-name="desktop-fulfiller-info"] .offer-display-feature-text-message') ||
    txt('#fulfillerInfoFeature_feature_div .offer-display-feature-text-message');

  if (!seller || !shippedBy) {
    document.querySelectorAll('#tabular-buybox tr').forEach(row => {
      const cells = row.querySelectorAll('td');
      if (cells.length >= 2) {
        const label = (cells[0].innerText || '').toLowerCase();
        const val = (cells[1].innerText || '').trim();
        if (!seller && (label.includes('sold by') ||
