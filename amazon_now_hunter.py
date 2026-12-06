#!/usr/bin/env python3
"""
Amazon.ae NOW (/tez/) Smart Deal Hunter
=======================================
Dedicated price-drop & deal hunter for Amazon Now (Tez quick-commerce on Amazon.ae).

Pipeline:
1. Optionally loads location/session cookies (AMAZON_COOKIES_JSON) so /tez/ shows local dark-store stock & prices.
2. Scrapes Amazon Now /tez/ category & collection pages using SPA-aware extraction + visual strikethrough detection.
3. Tracks price history in a dedicated SQLite DB (deals_now.db): instant drop, 30d median, 365d median & all-time low.
4. Enriches top candidates from /dp/ASIN to guarantee exact #productTitle, ratings & hidden coupons.
5. Gemini scores deals specifically for UAE quick-commerce, fresh produce & grocery value (AED).
6. Two-tier Telegram alerts (distinct ⚡ Amazon Now branding, strictly no repeats unless price drops further).

Usage:
    python amazon_now_hunter.py
    python amazon_now_hunter.py --dry-run
    python amazon_now_hunter.py --debug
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
    gemini_model: str = "gemini-3.5-flash-lite"
    now_urls_raw: str = ""            # Optional override/extra URLs: "Label|URL" separated by newlines or ';'
    cookies_json: str = ""            # Optional exported cookies JSON (pins delivery location for /tez/)
    min_discount: float = 10.0        # explicit discount % needed to become a candidate
    instant_drop_pct: float = 8.0     # drop vs. last recorded price (works immediately after 1 sample)
    hist_drop_pct: float = 10.0       # drop vs. 30d/365d median
    direct_drop_pct: float = 15.0     # safety net: real DB drop % always included even if AI skips it
    min_price_aed: float = 4.0        # low enough to catch real Fruits & Vegetables / daily essentials deals
    hist_min_samples: int = 3
    hist_year_days: int = 365
    redrop_pct: float = 5.0           # alerted deals ONLY repeat if price drops >= this % below last alerted price
    review_ttl_days: int = 2          # re-review rejected (never alerted) items after N days
    min_ai_score: int = 5             # 5-6 go to Digest, 7+ go as Hot Alerts
    hot_ai_score: int = 7
    send_digest: bool = True
    enrich_details: bool = True       # visit /dp/ASIN for top candidates to get exact title, rating & coupons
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
            gemini_model=os.environ.get("GEMINI_MODEL") or "gemini-3.5-flash-lite",
            now_urls_raw=os.environ.get("NOW_URLS", "").strip(),
            cookies_json=os.environ.get("AMAZON_COOKIES_JSON", "").strip(),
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


# Real Amazon.ae Now (/tez/) targets — can also be overridden/expanded via NOW_URLS env var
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
    """Parse custom NOW_URLS env var (supports 'Name|URL' or plain URL, separated by newline or ';')."""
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
ASIN_ONLY_RE = re.compile(r"[A-Z0-9]{10}")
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
    s = _CTRL_RE.sub(" ", s or "")
    return re.sub(r"\s+", " ", s).strip()


def is_noise_title(s: str | None) -> bool:
    t = clean_text(s)
    if len(t) < 5:
        return True
    low = t.lower()
    if low in ("amazon", "amazon.ae", "amazon now", "deal", "deals", "sponsored", "product image", "add"):
        return True
    if _NOISE_TITLE_RE.match(t):
        return True
    if _ONLY_PRICE_LINE_RE.match(t):
        return True
    if any(k in low for k in ("deal price", "cyber monday", "white friday", "black friday", "add to cart")):
        if len(t) < 40:
            return True
    return False


def parse_price(s: str
