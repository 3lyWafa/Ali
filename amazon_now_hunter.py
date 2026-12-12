#!/usr/bin/env python3
"""
Amazon.ae NOW (/tez/) Smart Deal Hunter — v2.1 (JSON Network Sniffer + SPA Extractor)
=====================================================================================
Pipeline:
1. Loads location/session cookies (AMAZON_COOKIES_JSON) so /tez/ shows local UAE dark-store stock & prices.
2. Scrapes Amazon Now /tez/ pages via BOTH:
  - Network JSON interception (captures raw API product payloads directly)
  - SPA-aware DOM extraction + visual strikethrough detection
3. Tracks price history in SQLite (deals_now.db): instant drop, 30d/365d median & all-time low.
4. Enriches top candidates from /dp/ASIN for exact #productTitle, ratings & hidden coupons.
5. Gemini scores deals for UAE quick-commerce, fresh produce & grocery value (AED).
6. Two-tier Telegram alerts (distinct ⚡ Amazon Now branding, strictly no repeats unless price drops further).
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
from playwright.sync_api import sync_playwright
from pydantic import BaseModel

log = logging.getLogger("now-hunter")

BASE_URL = "https://www.amazon.ae"


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Config:
    gemini_api_key: str
    telegram_token: str
    telegram_chat_id: str
    gemini_model: str = "gemini-2.5-flash-lite"
    now_urls_raw: str = ""
    cookies_json: str = ""
    mobile_mode: bool = True          # /tez/ is a mobile-first SPA; keep True by default
    min_discount: float = 10.0
    instant_drop_pct: float = 8.0
    hist_drop_pct: float = 10.0
    direct_drop_pct: float = 15.0
    min_price_aed: float = 4.0
    hist_min_samples: int = 3
    hist_year_days: int = 365
    redrop_pct: float = 5.0           # Alerted deals ONLY repeat if price drops >= this % below last alerted price
    review_ttl_days: int = 2
    min_ai_score: int = 5
    hot_ai_score: int = 7
    send_digest: bool = True
    enrich_details: bool = True
    max_enrich_items: int = 35
    max_items_per_target: int = 350   # 0 = scroll until the very end
    max_ai_items: int = 140
    ai_batch_size: int = 40
    max_alerts_per_run: int = 10
    max_digest_items: int = 25
    page_retries: int = 2
    headless: bool = True
    db_path: str = "deals_now.db"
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
            gemini_model=os.environ.get("GEMINI_MODEL") or "gemini-2.5-flash-lite",
            now_urls_raw=os.environ.get("NOW_URLS", "").strip(),
            cookies_json=os.environ.get("AMAZON_COOKIES_JSON", "").strip(),
            mobile_mode=flag("NOW_MOBILE", True),
            min_discount=num("NOW_MIN_DISCOUNT", 10.0),
            instant_drop_pct=num("NOW_INSTANT_DROP_PCT", 8.0),
            hist_drop_pct=num("NOW_HIST_DROP_PCT", 10.0),
            direct_drop_pct=num("NOW_DIRECT_DROP_PCT", 15.0),
            min_price_aed=num("NOW_MIN_PRICE_AED", 4.0),
            hist_min_samples=num("HIST_MIN_SAMPLES", 3, int),
            hist_year_days=num("HIST_YEAR_DAYS", 365, int),
            redrop_pct=num("REDROP_PCT", 5.0),
            review_ttl_days=num("REVIEW_TTL_DAYS", 2, int),
            min_ai_score=num("NOW_MIN_AI_SCORE", 5, int),
            hot_ai_score=num("NOW_HOT_AI_SCORE", 7, int),
            send_digest=flag("NOW_SEND_DIGEST", True),
            enrich_details=flag("NOW_ENRICH_DETAILS", True),
            max_enrich_items=num("NOW_MAX_ENRICH_ITEMS", 35, int),
            max_items_per_target=num("NOW_MAX_ITEMS", 350, int),
            max_ai_items=num("MAX_AI_ITEMS", 140, int),
            ai_batch_size=num("AI_BATCH_SIZE", 40, int),
            max_alerts_per_run=num("NOW_MAX_ALERTS", 10, int),
            max_digest_items=num("NOW_MAX_DIGEST", 25, int),
            page_retries=num("PAGE_RETRIES", 2, int),
            headless=os.environ.get("HEADLESS", "1").lower() not in ("0", "false", "no"),
            db_path=os.environ.get("NOW_DB_PATH") or "deals_now.db",
            affiliate_tag=os.environ.get("AFFILIATE_TAG", "").strip(),
            user_agent=os.environ.get("USER_AGENT", "").strip(),
            dry_run=dry,
        )


@dataclass(frozen=True)
class Target:
    name: str
    url: str
    kind: str = "collection"   # deals | collection
    max_pages: int = 1
    is_infinite: bool = True


DEFAULT_TARGETS = [
    Target(
        "أمازون ناو — أهم العروض (Top Deals)",
        f"{BASE_URL}/tez/browse/explore/category?qcbrand=sAuWWBROaG&nodeId=214675931031&ref=AE_Tez_SF_GLASSNAV_TOPDEALS",
        kind="deals",
        max_pages=1,
        is_infinite=True,
    ),
    Target(
        "أمازون ناو — الفواكه والخضروات",
        f"{BASE_URL}/tez/browse/explore/collection?qcbrand=sAuWWBROaG&nodeId=221510521031&title=Fruits+and+Vegetables&ref=AE_Tez_SF_GLASSNAV_FNV",
        kind="collection",
        max_pages=1,
        is_infinite=True,
    ),
]


def build_targets(cfg: Config) -> list[Target]:
    if not cfg.now_urls_raw:
        return DEFAULT_TARGETS
    targets: list[Target] = []
    entries = re.split(r"[\n;]+", cfg.now_urls_raw)
    for idx, raw in enumerate(entries, 1):
        entry = raw.strip()
        if not entry:
            continue
        if "|" in entry:
            name, url = [p.strip() for p in entry.split("|", 1)]
        else:
            name, url = f"أمازون ناو — قسم {idx}", entry
        if not url.startswith("http"):
            continue
        is_search = ("/s?" in url or "/s/" in url) and "/tez/" not in url
        kind = "deals" if ("deal" in url.lower() or "عرض" in name or "عروض" in name) else "collection"
        targets.append(
            Target(
                name=name or f"أمازون ناو — قسم {idx}",
                url=url,
                kind=kind,
                max_pages=3 if is_search else 1,
                is_infinite=not is_search,
            )
        )
    return targets or DEFAULT_TARGETS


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
    image: str = ""
    seller_name: str = "Amazon Now"
    rating: float | None = None
    reviews_count: int | None = None
    coupon: str = ""
    unit_info: str = ""
    last_price: float | None = None
    instant_drop_pct: float | None = None
    hist_median: float | None = None
    hist_drop_pct: float | None = None
    year_median: float | None = None
    year_drop_pct: float | None = None
    year_min: float | None = None
    is_all_time_low: bool = False
    id: int = -1


class Verdict(BaseModel):
    id: int
    score: int
    reason: str


class ScrapeError(Exception):
    pass


# --------------------------------------------------------------------------- #
# Parsing helpers
# --------------------------------------------------------------------------- #
ASIN_RE = re.compile(
    r"(?:/(?:dp|gp/product|gp/aw/d|alm/product|tez/product)/|[?&]asin=)([A-Z0-9]{10})(?:[/?#&]|$)",
    re.I,
)
ASIN_ONLY_RE = re.compile(r"^[A-Z0-9]{10}$")
_AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩٫٬", "0123456789.,")
_NUM_RE = re.compile(r"\d[\d,]*(?:\.\d+)?")
_TEXT_PRICE_RE = re.compile(
    r"(?:AED|Dhs?\.?|د\.إ\.?|درهم)\s*(?P<a>\d[\d,]*(?:\.\d+)?)"
    r"|(?P<b>\d[\d,]*(?:\.\d+)?)\s*(?:AED|Dhs?\b|درهم)",
    re.I,
)
_BADGE_RE = re.compile(
    r"(?:[-−–]\s*(\d{1,2})\s*%)|(?:(\d{1,2})\s*%\s*off)|(?:(?:save|خصم|وفر)\s*(\d{1,2})\s*%)",
    re.I,
)
_NOISE_TITLE_RE = re.compile(
    r"^\s*(?:"
    r"deal\s*price|list\s*price|typical\s*price|was\s*:|rrp\s*:|price\s*:|"
    r"cyber\s*monday|black\s*friday|white\s*friday|prime\s*(?:day|big\s*deal|exclusive)|"
    r"ramadan\s*sale|eid\s*sale|11\.11|12\.12|"
    r"\d{1,2}\s*%\s*off|up\s+to\s+\d{1,2}\s*%|save\s+\d|"
    r"ends\s+in|deal\s+of\s+the\s+day|lightning\s+deal|limited[\s-]+time\s+deal|top\s+deal|big\s+deal|"
    r"add\s+to\s+cart|add\s+to\s+basket|add\b|buy\s+now|delivery\s+in|arrives\s+in|in\s+\d+\s+mins?|"
    r"sponsored|best\s*seller|amazon['’]s\s*choice|overall\s*pick|amazon\s+now|"
    r"سعر\s+العرض|عرض\s+محدود|عرض\s+لفترة|خصم\s+\d|وفر\s+\d|ينتهي\s+خلال|أضف\s+إلى\s+العربة|أضف|التوصيل\s+خلال|"
    r"(?:AED|Dhs?\.?|درهم|د\.إ\.?)\s*\d|"
    r"[-−–]?\d[\d,\.]*\s*(?:%|AED|Dhs?|درهم)?"
    r")\b",
    re.I,
)
_ONLY_PRICE_LINE_RE = re.compile(
    r"^(?:[\W_]|AED|Dhs?|درهم|د\.إ|\d|deal|price|was|list|typical|save|off|%|خصم|سعر|mins?|min|add)+$",
    re.I,
)
_UNIT_PRICE_RE = re.compile(r"\((?:AED\vert{}Dhs?\.?\vert{}درهم)[^)]{2,30}/[^)]{1,20}\)", re.I)
_CTRL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


def clean_text(s: str | None) -> str:
    s = _CTRL_RE.sub(" ", str(s or ""))
    return re.sub(r"\s+", " ", s).strip()


def is_noise_title(s: str | None) -> bool:
    t = clean_text(s)
    if len(t) < 5:
        return True
    low = t.lower()
    if low in ("amazon", "amazon.ae", "amazon now", "now", "deal", "deals", "sponsored", "product image", "add"):
        return True
    if _NOISE_TITLE_RE.match(t):
        return True
    if _ONLY_PRICE_LINE_RE.match(t):
        return True
    if any(k in low for k in ("deal price", "cyber monday", "white friday", "black friday", "add to cart")):
        if len(t) < 40:
            return True
    return False


def parse_price(val) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return float(val) if val > 0 else None
    if isinstance(val, dict):
        for k in ("amount", "value", "price", "numericValue", "displayString", "formattedPrice", "text"):
            if k in val:
                p = parse_price(val[k])
                if p:
                    return p
        return None
    m = _NUM_RE.search(str(val).translate(_AR_DIGITS))
    if not m:
        return None
    try:
        value = float(m.group().replace(",", ""))
    except ValueError:
        return None
    return value if value > 0 else None


def parse_rating(val) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return float(val) if 0 < val <= 5.0 else None
    m = _NUM_RE.search(str(val).translate(_AR_DIGITS))
    if not m:
        return None
    try:
        v = float(m.group().replace(",", ""))
        return v if 0 < v <= 5.0 else None
    except ValueError:
        return None


def parse_int(val) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return int(val) if val >= 0 else None
    m = _NUM_RE.search(str(val).translate(_AR_DIGITS))
    if not m:
        return None
    try:
        v = int(float(m.group().replace(",", "")))
        return v if v >= 0 else None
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
        if len(line) >= 8 and not is_noise_title(line) and "sponsored" not in line.lower():
            return line
    return ""


def deal_key(url: str) -> str:
    m = ASIN_RE.search(url)
    if m:
        return m.group(1).upper()
    return url.split("?")[0].split("#")[0].rstrip("/")


def canonical_url(href: str, asin: str) -> str:
    if asin:
        return f"{BASE_URL}/dp/{asin.upper()}"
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


def pick_best_title(raw: dict) -> str:
    raw_text = raw.get("text") or ""
    candidates = [
        raw.get("title_full"),
        raw.get("link_title"),
        raw.get("img_alt"),
        raw.get("title"),
        first_meaningful_line(raw_text),
    ]
    for cand in candidates:
        c = clean_text(cand)
        if not is_noise_title(c):
            return c[:160]
    return ""


def parse_card(raw: dict, target: Target) -> Deal | None:
    href = raw.get("href") or ""
    asin = (raw.get("asin") or "").strip().upper()
    if not ASIN_ONLY_RE.fullmatch(asin):
        m = ASIN_RE.search(href)
        asin = m.group(1).upper() if m else ""
    url = canonical_url(href, asin)
    if not url:
        return None

    title = pick_best_title(raw)
    if not title:
        return None

    raw_text = raw.get("text") or ""
    text = clean_text(raw_text)

    price = parse_price(raw.get("price"))
    old_price = parse_price(raw.get("old_price"))
    if price is None:
        nums = prices_in_text(text)
        if nums:
            if old_price and len(nums) > 1:
                lower = [n for n in nums if n < old_price]
                price = lower[0] if lower else nums[0]
            else:
                price = nums[0]
            higher = [n for n in nums if price and n > price * 1.03]
            if old_price is None and higher:
                old_price = max(higher)

    if old_price and price and old_price <= price:
        old_price = None

    discount = parse_price(raw.get("discount_pct"))
    if price and old_price and old_price > price:
        discount = round((1 - price / old_price) * 100, 1)
    elif discount is None:
        m = _BADGE_RE.search(text)
        if m:
            discount = float(m.group(1) or m.group(2) or m.group(3))
    if discount is not None and not (1 <= discount <= 95):
        discount = None

    unit_m = _UNIT_PRICE_RE.search(text)
    image = raw.get("image") or ""
    return Deal(
        key=deal_key(url),
        source=target.name,
        kind=target.kind,
        url=url,
        title=title,
        price=price,
        old_price=old_price,
        discount_pct=discount,
        image=image if image.startswith("http") else "",
        seller_name="Amazon Now",
        rating=parse_rating(raw.get("rating")),
        reviews_count=parse_int(raw.get("reviews")),
        coupon=clean_coupon(raw.get("coupon") or ""),
        unit_info=clean_text(unit_m.group(0)) if unit_m else "",
    )


# --------------------------------------------------------------------------- #
# Network JSON Sniffer (extracts /tez/ products directly from API responses)
# --------------------------------------------------------------------------- #
def _first_str(d: dict, keys: tuple[str, ...]) -> str:
    for k in keys:
        v = d.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
        if isinstance(v, dict):
            for sk in ("displayString", "text", "value", "label", "url", "src"):
                sv = v.get(sk)
                if isinstance(sv, str) and sv.strip():
                    return sv.strip()
    return ""


def _first_price(d: dict, keys: tuple[str, ...]) -> float | None:
    for k in keys:
        if k in d:
            p = parse_price(d[k])
            if p:
                return p
    return None


def extract_products_from_json(obj, out: dict[str, dict], depth: int = 0) -> None:
    """Recursively walk /tez/ JSON responses to find product items with ASIN + price/title."""
    if depth > 22 or obj is None:
        return
    if isinstance(obj, list):
        for item in obj:
            extract_products_from_json(item, out, depth + 1)
        return
    if not isinstance(obj, dict):
        return

    asin = ""
    for ak in ("asin", "ASIN", "productAsin", "itemAsin", "asinId"):
        val = obj.get(ak)
        if isinstance(val, str) and ASIN_ONLY_RE.fullmatch(val.strip().upper()):
            asin = val.strip().upper()
            break

    if asin:
        title = _first_str(obj, ("title", "productTitle", "name", "displayTitle", "itemTitle", "shortTitle"))
        price = _first_price(
            obj,
            ("buyingPrice", "dealPrice", "salePrice", "price", "priceToPay", "currentPrice", "offerPrice"),
        )
        old_price = _first_price(
            obj,
            ("basis
