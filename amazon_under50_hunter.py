#!/usr/bin/env python3
"""
Amazon.ae Under-50 AED Hunter (الرفايع واللقطات الاقتصادية أقل من 50 درهم)
==========================================================================
Fast, Gemini-free scraper built for everyday essentials & bargains <= 50 AED:
- Always-on hubs: Amazon Bazaar, Amazon Outlet, Coupons, Today's Deals.
- Rotating 14 practical tracks with Amazon's `low-price`/`high-price=50` filter
  (alternating between review-rank and newest arrivals).
- Standalone SQLite DB (`deals_under50.db`) to track price drops & prevent duplicates.
- Comma-decimal price parsing fix + DB outlier guard + bank/installment promo separation.
- Sends individual photo alerts for standout hot steals (<=50 AED) and groups the rest
  into clean Telegram digest messages (zero 429/503 AI delays).

Usage:
    python amazon_under50_hunter.py
    python amazon_under50_hunter.py --dry-run
    python amazon_under50_hunter.py --debug
"""
from __future__ import annotations

import argparse
import html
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
from playwright.sync_api import TimeoutError as PWTimeout
from playwright.sync_api import sync_playwright

log = logging.getLogger("under50-hunter")

BASE_URL = "https://www.amazon.ae"


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Config:
    telegram_token: str
    telegram_chat_id: str
    max_price_aed: float = 50.0
    min_price_aed: float = 4.0
    min_discount: float = 0.0            # 0 = send anything under 50 AED (even unbadged)
    min_rating: float = 0.0              # e.g. 3.8 to filter low-rated items
    skip_junk: bool = True               # Skip phone cases, screen protectors, stickers, etc.
    amazon_only: bool = False
    hot_discount_pct: float = 40.0       # Individual photo alert threshold
    hot_brand_max_aed: float = 30.0      # Branded item <= 30 AED gets individual photo alert
    hot_db_drop_pct: float = 30.0        # Real DB drop % that promotes item to photo alert
    max_hot_alerts: int = 6              # Max individual photo alerts per run
    max_per_run: int = 30                # Total new items sent per run (hot + digest)
    digest_chunk_size: int = 12
    enrich_hot: bool = True              # Verify hot items on /dp/ASIN before sending
    max_enrich: int = 12
    tracks_per_run: int = 4              # Rotating practical departments per run
    max_per_page: int = 70
    max_hub_items: int = 160
    redrop_pct: float = 5.0              # Re-alert only if price drops >=5% below last alerted price
    realert_days: int = 0                # 0 = never repeat at same price
    max_plunge_ratio: float = 5.5        # Outlier guard against corrupted historical DB rows
    page_retries: int = 2
    headless: bool = True
    db_path: str = "deals_under50.db"
    affiliate_tag: str = ""
    user_agent: str = ""
    dry_run: bool = False

    @classmethod
    def from_env(cls, dry_run: bool = False) -> "Config":
        def req(name: str) -> str:
            val = os.environ.get(name, "").strip()
            if not val:
                raise SystemExit(f"Missing required environment variable: {name}")
            return val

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
        chat_id = (
            os.environ.get("TELEGRAM_CHAT_ID_UNDER50", "").strip()
            or os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        )
        if not dry and not chat_id:
            raise SystemExit("Missing required environment variable: TELEGRAM_CHAT_ID_UNDER50 or TELEGRAM_CHAT_ID")

        return cls(
            telegram_token=os.environ.get("TELEGRAM_TOKEN", "") if dry else req("TELEGRAM_TOKEN"),
            telegram_chat_id=chat_id,
            max_price_aed=num("UNDER50_MAX_PRICE", 50.0),
            min_price_aed=num("UNDER50_MIN_PRICE", 4.0),
            min_discount=num("UNDER50_MIN_DISCOUNT", 0.0),
            min_rating=num("UNDER50_MIN_RATING", 0.0),
            skip_junk=flag("UNDER50_SKIP_JUNK", True),
            amazon_only=flag("UNDER50_AMAZON_ONLY", False),
            hot_discount_pct=num("UNDER50_HOT_DISCOUNT", 40.0),
            hot_brand_max_aed=num("UNDER50_HOT_BRAND_MAX", 30.0),
            hot_db_drop_pct=num("UNDER50_HOT_DB_DROP", 30.0),
            max_hot_alerts=num("UNDER50_MAX_HOT", 6, int),
            max_per_run=num("UNDER50_MAX_PER_RUN", 30, int),
            digest_chunk_size=num("UNDER50_DIGEST_CHUNK", 12, int),
            enrich_hot=flag("UNDER50_ENRICH_HOT", True),
            max_enrich=num("UNDER50_MAX_ENRICH", 12, int),
            tracks_per_run=num("UNDER50_TRACKS_PER_RUN", 4, int),
            max_per_page=num("UNDER50_MAX_PER_PAGE", 70, int),
            max_hub_items=num("UNDER50_MAX_HUB_ITEMS", 160, int),
            redrop_pct=num("REDROP_PCT", 5.0),
            realert_days=num("UNDER50_REALERT_DAYS", 0, int),
            max_plunge_ratio=num("MAX_PLUNGE_RATIO", 5.5),
            page_retries=num("PAGE_RETRIES", 2, int),
            headless=os.environ.get("HEADLESS", "1").lower() not in ("0", "false", "no"),
            db_path=os.environ.get("UNDER50_DB_PATH") or "deals_under50.db",
            affiliate_tag=os.environ.get("AFFILIATE_TAG", "").strip(),
            user_agent=os.environ.get("USER_AGENT", "").strip(),
            dry_run=dry,
        )


@dataclass(frozen=True)
class Target:
    name: str
    url: str
    kind: str         # bazaar | outlet | coupons | deals | dept
    category: str
    max_pages: int = 1


def build_dept_pool(cfg: Config) -> list[tuple[str, str, str, str]]:
    """(display_name, search_index, query_or_empty, category)."""
    return [
        ("المطبخ ومنظماته", "kitchen", "kitchen+organizer+gadgets", "kitchen"),
        ("تنظيم وتخزين البيت", "kitchen", "home+storage+organizer", "home"),
        ("المنظفات والمنزل", "hpc", "detergent+cleaning", "cleaning"),
        ("الشاور جيل والعناية", "beauty", "shower+gel+body+wash", "beauty"),
        ("شواحن وكابلات وإكسسوارات", "electronics", "usb+c+cable+charger", "tech"),
        ("إكسسوارات الكمبيوتر والمكتب", "computers", "mouse+pad+hub+stand", "tech"),
        ("العدد والأدوات المنزلية", "tools", "tool+screwdriver+tape", "tools"),
        ("مستلزمات السيارات", "automotive", "car+cleaning+holder+organizer", "auto"),
        ("القهوة والسناكس والبقالة", "grocery", "coffee+snacks", "grocery"),
        ("القرطاسية والمكتبية", "office-products", "pens+notebook+organizer", "office"),
        ("الألعاب وهدايا الأطفال", "toys", "toys+games", "toys"),
        ("مستلزمات الحيوانات الأليفة", "pets", "cat+dog+treats+toys", "pets"),
        ("الإضاءة ومصابيح LED", "lighting", "led+bulb+night+light", "lighting"),
        ("الحديقة والبلكونة", "garden", "garden+planter", "garden"),
    ]


def build_targets(cfg: Config, store: "Store") -> list[Target]:
    hi = int(cfg.max_price_aed)
    lo = max(1, int(cfg.min_price_aed))

    targets = [
        Target("أمازون بازار (Bazaar)", f"{BASE_URL}/bazaar", "bazaar", "bazaar", max_pages=1),
        Target("الأوتلت (Outlet)", f"{BASE_URL}/outlet", "outlet", "outlet", max_pages=1),
        Target("الكوبونات (Coupons)", f"{BASE_URL}/deals?language=ar&_encoding=UTF8&bubble-id=deals-collection-coupons", "coupons", "coupons", max_pages=1),
        Target("عروض اليوم (Deals)", f"{BASE_URL}/deals", "deals", "deals", max_pages=1),
    ]

    pool = build_dept_pool(cfg)
    n_pick = max(1, min(cfg.tracks_per_run, len(pool)))
    try:
        cursor = int(store.meta_get("u50_cursor") or 0)
    except ValueError:
        cursor = 0

    sorts = ("review-rank", "date-desc-rank", "featured")
    picked: list[str] = []
    for i in range(n_pick):
        idx = (cursor + i) % len(pool)
        cycle = (cursor + i) // len(pool)
        sort_by = sorts[cycle % len(sorts)]
        name, dept, kw, cat = pool[idx]
        sort_lbl = "الأعلى تقييماً" if sort_by == "review-rank" else ("الأحدث" if sort_by == "date-desc-rank" else "المميز")
        url = f"{BASE_URL}/s?i={dept}&k={kw}&low-price={lo}&high-price={hi}&s={sort_by}"
        targets.append(Target(f"{name} ({sort_lbl})", url, "dept", cat, max_pages=1))
        picked.append(f"{name} [{sort_by}]")

    store.meta_set("u50_cursor", cursor + n_pick)
    log.info(f"Under-{hi} AED slice ({n_pick}/{len(pool)}): " + " | ".join(picked))
    return targets


@dataclass
class Deal:
    key: str
    source: str
    kind: str
    category: str
    url: str
    title: str
    price: float | None
    old_price: float | None = None
    discount_pct: float | None = None
    image: str = ""
    seller_name: str = ""
    shipped_by: str = ""
    sold_by_amazon: bool | None = None
    in_stock: bool | None = None
    rating: float | None = None
    reviews_count: int | None = None
    coupon: str = ""
    coupon_savings_aed: float | None = None
    effective_price: float | None = None
    price_before: float | None = None
    savings_aed: float | None = None
    savings_pct: float | None = None
    bank_promo: str = ""
    has_variant_spread: bool = False
    last_price: float | None = None
    last_price_ts: float | None = None
    instant_drop_pct: float | None = None
    hist_median: float | None = None
    hist_drop_pct: float | None = None
    db_samples: int = 0
    is_all_time_low: bool = False
    enriched: bool = False
    hot_reason: str = ""


class ScrapeError(Exception):
    pass


# --------------------------------------------------------------------------- #
# Parsing & Filtering Helpers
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
_PRICE_NOISE_LINE_RE = re.compile(
    r"save|coupon|voucher|\boff\b|cash\s*back|/\s*mo\b|per\s+month|monthly|bank|"
    r"وفر|توفير|خصم|قسيمة|كوبون|بنك|شهري|قسط|أقساط",
    re.I,
)
_BADGE_RE = re.compile(
    r"(?:[-−–]\s*(\d{1,2})\s*%)"
    r"|(?:(\d{1,2})\s*%\s*(?:off|خصم|توفير))"
    r"|(?:(?:save|خصم|وفر|توفير)\s*(\d{1,2})\s*%)",
    re.I,
)
_CTRL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f\u200e\u200f\u202a-\u202e\ufeff\xa0]")

_JUNK_RE = re.compile(
    r"\b(?:screen\s*protector|tempered\s*glass|phone\s*case|back\s*cover|bumper\s*case|silicone\s*case|"
    r"flip\s*case|wallet\s*case|lens\s*protector|watch\s*strap|watch\s*band|sticker|wall\s*decal|"
    r"keychain|lanyard|dust\s*plug|shoelace|insole|ear\s*tips|phone\s*charm|pop\s*socket|nail\s*sticker|"
    r"temporary\s*tattoo|false\s*eyelash|cable\s*protector|sim\s*ejector)\b|"
    r"(?:واقي\s*شاشة|سكرين\s*بروتكتور|حامي\s*شاشة|جراب|كفر\s*موبايل|غطاء\s*خلفي|حافظة\s*هاتف|"
    r"سوار\s*ساعة|ملصق|ميدالية|رباط\s*حذاء|رموش\s*صناعية)",
    re.I,
)

_TOP_BRANDS_RE = re.compile(
    r"\b(?:"
    r"anker|ugreen|baseus|belkin|spigen|sandisk|kingston|lexar|logitech|tp-?link|"
    r"philips|braun|oral-?b|bosch|tefal|stanley|black\+?decker|oxo|joseph\s*joseph|pyrex|contigo|thermos|"
    r"persil|ariel|tide|finish\s*(?:quantum|powerball|all\s*in\s*1|dishwasher)|fairy|dettol|downy|"
    r"dove|nivea|old\s*spice|pantene|garnier|neutrogena|cetaphil|cerave|bioderma|loreal|l'or[eé]al|gillette|"
    r"lavazza|illy|kimbo|starbucks|davidoff|nescafe|lindt|ferrero|lego|casio|3m\s+(?:scotch|command|nexcare)"
    r")\b|"
    r"(?<![\u0600-\u06ff])(?:أنكر|يوجرين|سانديسك|لوجيتك|فيليبس|براون|تيفال|بوش|"
    r"برسيل|أريال|فينيش|فيري|ديتول|دوف|نيفيا|سيرافي|لافازا|إيلي|ليجو|كاسيو)(?![\u0600-\u06ff])",
    re.I,
)

_BANK_PROMO_RE = re.compile(
    r"\b(?:bank|amazon\s*card|credit\s*card|debit\s*card|mastercard|visa|amex|ila|adcb|enbd|"
    r"emirates\s*nbd|emirates\s*islamic|eib|fab|mashreq|dib|hsbc|cbd|rakbank|adib|tabby|tamara|"
    r"installment|instalment|emi|monthly|per\s*month|cash\s*back)\b|"
    r"(?:بنك|بطاقة\s*أمازون|بطاق(?:ة|ات)\s*(?:ال)?(?:ائتمان|خصم|بنكية|مصرفية)|ماستركارد|فيزا|"
    r"تابي|تمارا|تقسيط|أقساط|قسط|شهري|كاش\s*باك|استرداد\s*نقدي)",
    re.I,
)
_COUPON_IN_TEXT_RE = re.compile(
    r"(?:(?:you\s+pay|price\s+after\s+(?:voucher|coupon))\s*:?\s*(?:AED|Dhs?\.?)\s*\d[\d,]*(?:\.\d+)?"
    r"|(?:apply|save|extra|clip)\s+(?:an?\s+)?(?:AED|Dhs?\.?)?\s*\d[\d,]*(?:\.\d+)?\s*(?:%|AED|Dhs?)?\s*(?:off\s+)?(?:with\s+)?(?:voucher|coupon)"
    r"|(?:تطبيق|وفر|توفير|خصم)\s+(?:قسيمة|كوبون)\s*(?:خصم|بقيمة|توفير)?\s*(?:AED|د\.إ\.?|درهم)?\s*\d[\d,]*(?:\.\d+)?\s*(?:%|د\.إ\.?|درهم|AED)?"
    r"|(?:قسيمة|كوبون)\s*(?:خصم|بقيمة|توفير)?\s*(?:AED|د\.إ\.?|درهم)?\s*\d[\d,]*(?:\.\d+)?\s*(?:%|د\.إ\.?|درهم|AED)?)",
    re.I,
)
_COUPON_PAY_RE = re.compile(
    r"(?:you\s+pay|price\s+after\s+(?:voucher|coupon)|أنت\s+تدفع|السعر\s+بعد\s+(?:القسيمة|الكوبون))"
    r"[^0-9]{0,14}(?:AED|Dhs?\.?|د\.إ\.?|درهم)?\s*(\d[\d,]*(?:\.\d+)?)",
    re.I,
)
_COUPON_PCT_RE = re.compile(r"(\d{1,2}(?:\.\d+)?)\s*%")
_COUPON_SAVE_AED_RE = re.compile(
    r"(?:save|off|discount|extra|apply|clip|voucher|coupon|وفر|توفير|خصم|تطبيق|قسيمة|كوبون)"
    r"[^0-9]{0,25}(?:(?:AED|Dhs?\.?|د\.إ\.?|درهم)\s*(?P<a>\d[\d,]*(?:\.\d+)?)"
    r"|(?P<b>\d[\d,]*(?:\.\d+)?)\s*(?:AED|Dhs?\b|د\.إ\.?|درهم))"
    r"|(?P<c>\d[\d,]*(?:\.\d+)?)\s*(?:AED|Dhs?\b|د\.إ\.?|درهم)\s*(?:off|discount|voucher|coupon|خصم|توفير)",
    re.I,
)
_MULTI_BUY_RE = re.compile(r"\b(?:on\s+[2-9]|buy\s+[2-9]|when\s+you\s+buy\s+[2-9]|subscribe)\b|عند\s+شراء\s+[2-9٢-٩]|اشتراك", re.I)
_NOISE_TITLE_RE = re.compile(
    r"^\s*(?:deal\s*price|list\s*price|typical\s*price|was\s*:|\d{1,2}\s*%\s*off|limited[\s-]+time\s+deal|"
    r"sponsored|best\s*seller|amazon['’]s\s*choice|سعر\s+العرض|عرض\s+محدود|خصم\s+\d|مُموَّل|ممول|(?:AED|درهم)\s*\d)\b"
    r"|^\s*[-−–]?\d[\d,\.]*\s*(?:%\s*(?:off|خصم)?|AED|Dhs?|درهم|د\.إ\.?)?\s*$",
    re.I,
)
_AMAZON_SELLER_RE = re.compile(r"\bamazon\b|أمازون|امازون", re.I)
_SOLD_BY_AMAZON_CARD_RE = re.compile(r"sold\s+by\s+amazon|يُباع\s+بواسطة\s+أمازون|يباع\s+بواسطة\s+أمازون", re.I)
_OTHER_SELLER_CARD_RE = re.compile(r"sold\s+by\s+(?!amazon\b)[a-z0-9]|يُباع\s+بواسطة\s+(?!أمازون)", re.I)


def clean_text(s: str | None) -> str:
    return re.sub(r"\s+", " ", _CTRL_RE.sub(" ", s or "")).strip()


def format_time_ago(ts: float | None, now: float) -> str:
    if not ts or ts <= 0:
        return ""
    mins = max(1, int((now - ts) // 60))
    if mins < 60:
        return f"منذ {mins} دقيقة"
    hours = mins // 60
    if hours < 24:
        return "منذ ساعة" if hours == 1 else ("منذ ساعتين" if hours == 2 else f"منذ {hours} ساعات")
    days = hours // 24
    return "منذ يوم" if days == 1 else ("منذ يومين" if days == 2 else f"منذ {days} أيام")


def is_noise_title(s: str | None) -> bool:
    t = clean_text(s)
    if len(t) < 6 or _NOISE_TITLE_RE.match(t):
        return True
    return t.lower() in ("amazon", "amazon.ae", "deal", "deals", "sponsored", "product image")


def has_reputable_brand(title: str) -> bool:
    return bool(_TOP_BRANDS_RE.search(title or ""))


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


def parse_rating(s: str | None) -> float | None:
    val = parse_price(s)
    return val if (val is not None and 0 < val <= 5.0) else None


def parse_int(s: str | None) -> int | None:
    if not s:
        return None
    m = _NUM_RE.search(_CTRL_RE.sub(" ", s).translate(_AR_DIGITS))
    if not m:
        return None
    try:
        val = int(float(m.group().replace(",", "")))
        return val if val >= 0 else None
    except ValueError:
        return None


def prices_in_text(text: str) -> list[float]:
    out = []
    cleaned = _CTRL_RE.sub(" ", text or "").translate(_AR_DIGITS)
    for m in _TEXT_PRICE_RE.finditer(cleaned):
        val = parse_price(m.group("a") or m.group("b"))
        if val:
            out.append(val)
    return out


def deal_key(url: str) -> str:
    m = ASIN_RE.search(url)
    return m.group(1) if m else url.split("?")[0].split("#")[0].rstrip("/")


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
    c = re.sub(r"\b(Terms|Shop items|الشروط|تسوق المنتجات|تفاصيل)\b.*$", "", c, flags=re.I).strip()
    return c[:120]


def extract_coupon_from_text(text: str) -> str:
    for line in (text or "").splitlines():
        c = clean_text(line).translate(_AR_DIGITS)
        if not c or _BANK_PROMO_RE.search(c):
            continue
        m = _COUPON_IN_TEXT_RE.search(c)
        if m:
            cand = clean_coupon(m.group(0))
            if not _BANK_PROMO_RE.search(cand):
                return cand
    return ""


def parse_coupon_savings(coupon_text: str, base_price: float | None) -> float | None:
    if not coupon_text or not base_price or base_price <= 0:
        return None
    norm = clean_text(coupon_text).translate(_AR_DIGITS)
    if _BANK_PROMO_RE.search(norm) or _MULTI_BUY_RE.search(norm):
        return None

    pay_m = _COUPON_PAY_RE.search(norm)
    if pay_m:
        pay_p = parse_price(pay_m.group(1))
        if pay_p and 0 < pay_p < base_price:
            saving = round(base_price - pay_p, 2)
            if 1.0 <= (saving / base_price) * 100.0 <= 60.0:
                return saving
        return None

    pm = _COUPON_PCT_RE.search(norm)
    if pm:
        pct = float(pm.group(1))
        if 1.0 <= pct <= 60.0:
            return round(base_price * (pct / 100.0), 2)

    am = _COUPON_SAVE_AED_RE.search(norm)
    if am:
        amt = parse_price(am.group("a") or am.group("b") or am.group("c"))
        if amt and 0 < amt <= base_price * 0.60:
            return round(amt, 2)
    return None


def recompute_savings(d: Deal) -> None:
    if d.coupon and _BANK_PROMO_RE.search(d.coupon):
        if not d.bank_promo:
            d.bank_promo = d.coupon
        d.coupon = ""

    d.coupon_savings_aed = None
    d.effective_price = d.price
    d.price_before = None
    d.savings_aed = None
    d.savings_pct = d.discount_pct

    if d.price is None:
        return

    c_save = parse_coupon_savings(d.coupon, d.price)
    if c_save and 0 < c_save < d.price:
        d.coupon_savings_aed = c_save
        d.effective_price = round(d.price - c_save, 2)
    elif d.coupon and _COUPON_PAY_RE.search(d.coupon.translate(_AR_DIGITS)):
        d.coupon = ""

    final_p = d.effective_price if d.effective_price is not None else d.price
    before = None
    if d.old_price and d.old_price > final_p:
        before = d.old_price
    elif d.last_price and d.last_price > final_p:
        before = d.last_price
    elif d.coupon_savings_aed and d.price > final_p:
        before = d.price

    if before and before > final_p:
        d.price_before = round(before, 2)
        d.savings_aed = round(before - final_p, 2)
        d.savings_pct = round((d.savings_aed / before) * 100, 1)


def apply_snapshot_stats(d: Deal, snap: dict, cfg: Config, now: float) -> None:
    d.last_price = None
    d.last_price_ts = None
    d.instant_drop_pct = None
    d.hist_median = None
    d.hist_drop_pct = None
    d.db_samples = 0
    d.is_all_time_low = False

    rows_yr = snap.get("rows_yr") or []
    if d.price is not None and d.price > 0 and rows_yr:
        ceiling = d.price * cfg.max_plunge_ratio
        sane_rows = [(ts, p) for (ts, p) in rows_yr if p <= ceiling]
        if sane_rows:
            last_ts, last_p = sane_rows[0]
            d.last_price = last_p
            d.last_price_ts = last_ts
            vyr = [p for (_, p) in sane_rows]
            v30 = [p for (ts, p) in sane_rows if ts >= now - 30 * 86400]
            d.db_samples = len(vyr)

            if last_p > d.price:
                d.instant_drop_pct = round((1 - d.price / last_p) * 100, 1)
            if len(v30) >= 2:
                med30 = statistics.median(v30)
                d.hist_median = med30
                if med30 > d.price:
                    d.hist_drop_pct = round((1 - d.price / med30) * 100, 1)
            if len(vyr) >= 2 and d.price < min(vyr) * 0.995:
                d.is_all_time_low = True

    recompute_savings(d)


def parse_card(raw: dict, target: Target) -> Deal | None:
    href = raw.get("href") or ""
    asin = (raw.get("asin") or "").strip().upper()
    if not ASIN_ONLY_RE.fullmatch(asin):
        m = ASIN_RE.search(href)
        asin = m.group(1) if m else ""
    url = canonical_url(href, asin)
    if not url:
        return None

    title = ""
    for cand in (raw.get("title_full"), raw.get("link_title"), raw.get("img_alt"), raw.get("title")):
        c = clean_text(cand)
        if not is_noise_title(c):
            title = c[:150]
            break
    if not title:
        return None

    raw_text = raw.get("text") or ""
    text = clean_text(raw_text)
    price = parse_price(raw.get("price"))
    old_price = parse_price(raw.get("old_price"))
    range_high = parse_price(raw.get("range_high"))

    if price is None:
        price_text = "\n".join(ln for ln in raw_text.splitlines() if not _PRICE_NOISE_LINE_RE.search(ln))
        nums = prices_in_text(price_text)
        if nums:
            price = nums[0]
            higher = [n for n in nums[1:] if n > price * 1.05]
            if old_price is None and higher:
                old_price = max(higher)

    discount = None
    if price and old_price and old_price > price:
        discount = round((1 - price / old_price) * 100, 1)
    else:
        m = _BADGE_RE.search(text.translate(_AR_DIGITS))
        if m:
            val = next((g for g in m.groups() if g), None)
            if val:
                discount = float(val)
    if discount is not None and not (1 <= discount <= 95):
        discount = None

    raw_c = clean_coupon(raw.get("coupon") or "")
    coupon, bank_promo = "", ""
    if raw_c:
        if _BANK_PROMO_RE.search(raw_c):
            bank_promo = raw_c
        else:
            coupon = raw_c
    if not coupon:
        coupon = extract_coupon_from_text(raw_text)

    seller_name = "Amazon.ae" if _SOLD_BY_AMAZON_CARD_RE.search(raw_text) else ""
    sold_by_amz = True if _SOLD_BY_AMAZON_CARD_RE.search(raw_text) else (False if _OTHER_SELLER_CARD_RE.search(raw_text) else None)

    d = Deal(
        key=deal_key(url),
        source=target.name,
        kind=target.kind,
        category=target.category,
        url=url,
        title=title,
        price=price,
        old_price=old_price if (old_price and price and old_price > price) else None,
        discount_pct=discount,
        image=(raw.get("image") or "") if (raw.get("image") or "").startswith("http") else "",
        seller_name=seller_name,
        sold_by_amazon=sold_by_amz,
        rating=parse_rating(raw.get("rating")),
        reviews_count=parse_int(raw.get("reviews")),
        coupon=coupon,
        bank_promo=bank_promo,
        has_variant_spread=bool(price and range_high and range_high > price * 1.25),
    )
    recompute_savings(d)
    return d


# --------------------------------------------------------------------------- #
# SQLite Store (`deals_under50.db`)
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS products (
    key TEXT PRIMARY KEY,
    title TEXT,
    source TEXT,
    url TEXT,
    seller_name TEXT,
    first_seen REAL,
    last_seen REAL,
    last_alert_ts REAL,
    last_alert_price REAL
);
CREATE TABLE IF NOT EXISTS prices (key TEXT NOT NULL, ts REAL NOT NULL, price REAL NOT NULL);
CREATE INDEX IF NOT EXISTS idx_u50_prices_key_ts ON prices(key, ts);
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
"""


class Store:
    def __init__(self, path: str, read_only: bool = False):
        self.read_only = read_only
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self.db.commit()

    def commit(self) -> None:
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def get(self, key: str):
        return self.db.execute("SELECT * FROM products WHERE key=?", (key,)).fetchone()

    def snapshot_stats(self, key: str, now: float) -> dict:
        rows = self.db.execute(
            "SELECT ts, price FROM prices WHERE key=? AND ts>=? ORDER BY ts DESC",
            (key, now - 365 * 86400),
        ).fetchall()
        return {"rows_yr": [(float(r["ts"]), float(r["price"])) for r in rows if r["price"] and r["price"] > 0]}

    def record_price(self, d: Deal, now: float) -> None:
        if self.read_only:
            return
        self.db.execute(
            """INSERT INTO products(key,title,source,url,seller_name,first_seen,last_seen)
               VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(key) DO UPDATE SET
                 title=excluded.title,
                 source=excluded.source,
                 url=excluded.url,
                 last_seen=excluded.last_seen,
                 seller_name=COALESCE(NULLIF(excluded.seller_name, ''), products.seller_name)""",
            (d.key, d.title, d.source, d.url, d.seller_name, now, now),
        )
        if d.price is None:
            return
        last = self.db.execute("SELECT ts, price FROM prices WHERE key=? ORDER BY ts DESC LIMIT 1", (d.key,)).fetchone()
        if last is None or abs(last["price"] - d.price) > 0.005 or now - last["ts"] >= 1800:
            self.db.execute("INSERT INTO prices(key,ts,price) VALUES(?,?,?)", (d.key, now, d.price))

    def mark_alerted(self, key: str, price: float | None, now: float) -> None:
        if self.read_only:
            return
        self.db.execute(
            "UPDATE products SET last_alert_ts=?, last_alert_price=? WHERE key=?",
            (now, price, key),
        )

    def prune(self, now: float, days: int = 180) -> None:
        if self.read_only:
            return
        self.db.execute("DELETE FROM prices WHERE ts<?", (now - days * 86400,))
        self.db.execute("DELETE FROM products WHERE last_seen<?", (now - days * 86400,))
        self.db.commit()

    def meta_get(self, k: str) -> str | None:
        row = self.db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        return row["v"] if row else None

    def meta_set(self, k: str, v) -> None:
        if self.read_only:
            return
        self.db.execute("INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))


# --------------------------------------------------------------------------- #
# Eligibility, Hot Promotion & Fair-Share Selection
# --------------------------------------------------------------------------- #
def is_under50_match(d: Deal, cfg: Config) -> bool:
    if d.price is None or d.in_stock is False:
        return False
    final_p = d.effective_price if d.effective_price is not None else d.price
    if not (cfg.min_price_aed <= final_p <= cfg.max_price_aed):
        return False
    if cfg.skip_junk and _JUNK_RE.search(d.title):
        return False
    if cfg.amazon_only and d.sold_by_amazon is False:
        return False
    if cfg.min_rating > 0 and d.rating is not None and d.rating < cfg.min_rating:
        return False
    if cfg.min_discount > 0 and (d.savings_pct or d.discount_pct or 0.0) < cfg.min_discount:
        return False
    return True


def should_send(prev, d: Deal, now: float, cfg: Config) -> bool:
    if prev is None or prev["last_alert_ts"] is None or prev["last_alert_price"] is None:
        return True
    final_p = d.effective_price if d.effective_price is not None else d.price
    if final_p and final_p <= float(prev["last_alert_price"]) * (1 - cfg.redrop_pct / 100.0):
        return True
    if cfg.realert_days > 0 and (now - float(prev["last_alert_ts"])) / 86400 >= cfg.realert_days:
        return True
    return False


def hot_reason(d: Deal, cfg: Config) -> str:
    final_p = d.effective_price if d.effective_price is not None else (d.price or 0.0)
    pct = d.savings_pct or d.discount_pct or 0.0
    if (d.instant_drop_pct or 0) >= cfg.hot_db_drop_pct and d.db_samples >= 2:
        return f"نزل {d.instant_drop_pct:g}% عن آخر رصد"
    if (d.hist_drop_pct or 0) >= cfg.hot_db_drop_pct and d.db_samples >= 2:
        return f"أقل بـ {d.hist_drop_pct:g}% من متوسط السعر"
    if pct >= cfg.hot_discount_pct:
        return f"خصم قوي {pct:g}%"
    if has_reputable_brand(d.title) and final_p <= cfg.hot_brand_max_aed:
        return f"براند معروف بسعر AED {final_p:,.2f}"
    if d.coupon_savings_aed and d.coupon_savings_aed >= 5.0:
        return f"كوبون خصم AED {d.coupon_savings_aed:,.2f}"
    return ""


def priority_score(d: Deal) -> float:
    final_p = d.effective_price if d.effective_price is not None else (d.price or 50.0)
    score = (d.savings_pct or d.discount_pct or 0.0) * 1.4
    score += max(0.0, (50.0 - final_p) * 0.5)
    if d.hot_reason:
        score += 40.0
    if has_reputable_brand(d.title):
        score += 30.0
    if d.coupon_savings_aed:
        score += 18.0
    if d.is_all_time_low:
        score += 20.0
    if (d.rating or 0) >= 4.3:
        score += 10.0
    if d.sold_by_amazon is True:
        score += 8.0
    return score


def pick_diverse(items: list[Deal], limit: int) -> list[Deal]:
    if not items or limit <= 0:
        return []
    buckets: dict[str, list[Deal]] = {}
    for it in items:
        buckets.setdefault(it.category, []).append(it)
    out: list[Deal] = []
    keys = list(buckets.keys())
    while len(out) < limit and keys:
        nxt = []
        for k in keys:
            if len(out) >= limit:
                break
            b = buckets[k]
            if b:
                out.append(b.pop(0))
                if b:
                    nxt.append(k)
        keys = nxt
    return out


# --------------------------------------------------------------------------- #
# Scraping & Optional /dp/ASIN Verification for Hot Picks
# --------------------------------------------------------------------------- #
CARD_SELECTOR = (
    '[data-testid="product-card"], '
    '[data-testid="deal-card"], '
    'div[data-deal-id], '
    '[data-component-type="s-search-result"], '
    '.octopus-pc-item, '
    'div[data-asin]:not([data-asin=""])'
)

JS_EXTRACT = r"""
els => els.map(e => {
  const h2 = e.querySelector('h2');
  const h2Link = h2 ? (h2.querySelector('a') || h2.closest('a')) : null;
  const a = h2Link || e.querySelector('a[data-testid="product-card-link"], a[href*="/dp/"], a[href*="/gp/product/"]');
  const rangeEls = Array.from(e.querySelectorAll('.a-price-range .a-price .a-offscreen'));
  const priceEl = rangeEls[0] || e.querySelector('.a-price:not(.a-text-price) .a-offscreen');
  const rangeHighEl = rangeEls.length >= 2 ? rangeEls[rangeEls.length - 1] : null;
  const oldEl = e.querySelector('.a-price.a-text-price .a-offscreen, .a-text-price .a-offscreen');
  const img = e.querySelector('img');
  const fullTitleEl =
    e.querySelector('[data-testid="product-card-link"] .a-truncate-full') ||
    e.querySelector('.a-truncate-full') ||
    e.querySelector('h2 a span') ||
    e.querySelector('a h2 span') ||
    e.querySelector('h2 span') ||
    e.querySelector('h2');
  const ratingEl = e.querySelector('.a-icon-star-small .a-icon-alt, .a-icon-star .a-icon-alt');
  const reviewsEl = e.querySelector('a[href*="#customerReviews"] span, span.s-underline-text');
  const couponEl = e.querySelector('.s-coupon-unclipped, .s-coupon-highlight-color, span.couponLabelText, label[id^="couponText"]');
  const isSponsored = Boolean(
    e.classList.contains('AdHolder') ||
    e.querySelector('.puis-sponsored-label-text, [data-component-type="sp-sponsored-result"]')
  );
  return {
    asin: e.getAttribute('data-asin') || '',
    href: a ? a.getAttribute('href') : null,
    title_full: fullTitleEl ? (fullTitleEl.textContent || fullTitleEl.innerText || '') : '',
    link_title: a ? (a.getAttribute('title') || a.getAttribute('aria-label') || '') : '',
    img_alt: img ? (img.getAttribute('alt') || '') : '',
    price: priceEl ? priceEl.textContent : '',
    range_high: rangeHighEl ? rangeHighEl.textContent : '',
    old_price: oldEl ? oldEl.textContent : '',
    rating: ratingEl ? ratingEl.textContent : '',
    reviews: reviewsEl ? reviewsEl.textContent : '',
    coupon: couponEl ? (couponEl.innerText || couponEl.textContent || '') : '',
    is_sponsored: isSponsored,
    text: (e.innerText || '').slice(0, 800),
    image: img ? (img.currentSrc || img.src || '') : ''
  };
})
"""

JS_EXTRACT_DETAILS = r"""
() => {
  const txt = sel => {
    const el = document.querySelector(sel);
    return el ? (el.innerText || el.textContent || '').trim() : '';
  };
  const title = txt('#productTitle');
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
        const l = (cells[0].innerText || '').toLowerCase();
        const v = (cells[1].innerText || '').trim();
        if (!seller && (l.includes('sold by') || l.includes('يباع') || l.includes('يُباع'))) seller = v;
        if (!shippedBy && (l.includes('ships from') || l.includes('شحن'))) shippedBy = v;
      }
    });
  }
  const avail = txt('#availability') || txt('#outOfStock');
  const outOfStock = /currently unavailable|temporarily out of stock|غير متوفر|نفد المخزون/i.test(avail);
  const rEl = document.querySelector('#acrPopover');
  const ratingText = rEl ? (rEl.getAttribute('title') || rEl.innerText || '') : txt('span[data-hook="rating-out-of-text"]');
  const reviewsText = txt('#acrCustomerReviewText');
  let coupon = '';
  for (const sel of ['label[id^="couponText"]', '#couponBadgeRegularVpc', 'span.couponLabelText', '#vpcButton']) {
    const c = txt(sel);
    if (c && c.length >= 3) { coupon = c.slice(0, 140); break; }
  }
  const price =
    txt('#corePriceDisplay_desktop_feature_div .priceToPay .a-offscreen') ||
    txt('#corePrice_feature_div .priceToPay .a-offscreen') ||
    txt('#corePriceDisplay_desktop_feature_div .a-price:not(.a-text-price) .a-offscreen') ||
    txt('#price_inside_buybox');
  const oldPrice =
    txt('#corePriceDisplay_desktop_feature_div .basisPrice .a-offscreen') ||
    txt('#corePrice_feature_div .a-price.a-text-price .a-offscreen');
  return { title, seller, shippedBy, outOfStock, ratingText, reviewsText, coupon, price, oldPrice };
}
"""

BLOCK_TITLES = ("robot check", "captcha", "something went wrong", "access denied", "عذرا", "عذراً")


def default_ua(ver: str) -> str:
    return f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{ver.split('.')[0]}.0.0.0 Safari/537.36"


def is_blocked(page) -> bool:
    try:
        if any(t in (page.title() or "").lower() for t in BLOCK_TITLES):
            return True
        return page.locator('form[action*="validateCaptcha"], input#captchacharacters').count() > 0
    except Exception:
        return False


def fetch_target(page, target: Target, cfg: Config, debug: bool = False) -> list[dict] | None:
    is_inf = target.kind in ("bazaar", "outlet", "coupons", "deals")
    want = cfg.max_hub_items if is_inf else cfg.max_per_page
    rounds = 28 if is_inf else 7
    collected: dict[str, dict] = {}

    for attempt in range(1, cfg.page_retries + 1):
        try:
            log.info(f"Scanning {target.name} (attempt {attempt})")
            resp = page.goto(target.url, timeout=35_000, wait_until="domcontentloaded")
            if resp and resp.status >= 400:
                raise ScrapeError(f"HTTP {resp.status}")
            if is_blocked(page):
                raise ScrapeError("captcha/block")
            try:
                page.wait_for_selector(CARD_SELECTOR, timeout=15_000)
            except PWTimeout:
                raise ScrapeError("no product cards appeared")

            stale = 0
            for r_idx in range(rounds):
                batch = page.locator(CARD_SELECTOR).evaluate_all(JS_EXTRACT)
                added = 0
                for row in batch:
                    if not is_inf and row.get("is_sponsored"):
                        continue
                    k = (row.get("asin") or "").strip() or (row.get("href") or "").split("?")[0]
                    if not k:
                        continue
                    prev = collected.get(k)
                    if prev is None:
                        collected[k] = row
                        added += 1
                    elif (not prev.get("price") and row.get("price")) or (not prev.get("title_full") and row.get("title_full")):
                        collected[k] = row
                if len(collected) >= want + 10:
                    break
                stale = stale + 1 if added == 0 else 0
                if is_inf and added == 0:
                    try:
                        more_btn = page.locator('button:has-text("View more"), button:has-text("عرض المزيد")').first
                        if more_btn.count() > 0 and more_btn.is_visible():
                            more_btn.click(timeout=2500)
                            page.wait_for_timeout(1200)
                            stale = 0
                            continue
                    except Exception:
                        pass
                if r_idx > 0 and stale >= (3 if is_inf else 2):
                    break
                page.mouse.wheel(0, 1200 if is_inf else 1800)
                page.wait_for_timeout(random.randint(550, 900) if is_inf else random.randint(350, 600))

            log.info(f"  -> {target.name}: {len(collected)} cards collected")
            return list(collected.values())
        except Exception as e:
            log.warning(f"{target.name} failed: {e}")
            if debug:
                try:
                    os.makedirs("debug", exist_ok=True)
                    stem = f"debug/u50_{int(time.time())}_{re.sub(r'\\W+', '_', target.category)[:25]}"
                    page.screenshot(path=f"{stem}.png")
                except Exception:
                    pass
            if attempt < cfg.page_retries:
                time.sleep(random.uniform(2, 4))
    return list(collected.values()) if collected else None


def enrich_single(page, d: Deal, snap: dict | None, cfg: Config, now: float) -> str:
    try:
        resp = page.goto(d.url, timeout=20_000, wait_until="domcontentloaded")
        if resp and resp.status >= 400:
            return "skipped"
        if is_blocked(page):
            return "blocked"
        info = page.evaluate(JS_EXTRACT_DETAILS)

        d.in_stock = not bool(info.get("outOfStock"))
        rt = clean_text(info.get("title"))
        if rt and not is_noise_title(rt):
            d.title = rt[:150]
        seller = clean_text(info.get("seller"))
        shipped = clean_text(info.get("shippedBy"))
        if seller:
            d.seller_name = seller[:70]
            d.sold_by_amazon = _AMAZON_SELLER_RE.search(seller) is not None
        if shipped:
            d.shipped_by = shipped[:50]

        r = parse_rating(info.get("ratingText"))
        rv = parse_int(info.get("reviewsText"))
        if r is not None:
            d.rating = r
        if rv is not None:
            d.reviews_count = rv

        p_new = parse_price(info.get("price"))
        p_old = parse_price(info.get("oldPrice"))
        if rt or p_new:
            d.coupon = ""
            rc = clean_coupon(info.get("coupon") or "")
            if rc and not _BANK_PROMO_RE.search(rc):
                d.coupon = rc
        if p_new and p_new > 0:
            d.price = p_new
        if p_old and d.price and p_old > d.price:
            d.old_price = p_old
            d.discount_pct = round((1 - d.price / p_old) * 100, 1)
        elif d.old_price and d.price and d.old_price <= d.price:
            d.old_price = None
            d.discount_pct = None

        if snap:
            apply_snapshot_stats(d, snap, cfg, now)
        else:
            recompute_savings(d)
        d.enriched = True
        return "ok"
    except Exception:
        return "skipped"


# --------------------------------------------------------------------------- #
# Telegram Formatting & Sender
# --------------------------------------------------------------------------- #
CATEGORY_ICONS = {
    "bazaar": "🛍️",
    "outlet": "🏷️",
    "coupons": "🎟️",
    "deals": "🔥",
    "kitchen": "🍳",
    "home": "🏠",
    "cleaning": "🧼",
    "beauty": "🧴",
    "tech": "🔌",
    "tools": "🔧",
    "auto": "🚗",
    "grocery": "☕",
    "office": "✏️",
    "toys": "🧸",
    "pets": "🐾",
    "lighting": "💡",
    "garden": "🌿",
}


def with_affiliate(url: str, tag: str) -> str:
    if not tag:
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}tag={tag}"


def format_hot_message(d: Deal, cfg: Config, now: float) -> str:
    esc = html.escape
    icon = CATEGORY_ICONS.get(d.category, "🪙")
    final_p = d.effective_price if d.effective_price is not None else (d.price or 0.0)
    lines = [
        f"🪙🔥 <b>لقطة تحت {cfg.max_price_aed:g} درهم</b> — {icon} {esc(d.source.split('(')[0].strip())}",
        "",
        f"📦 <b>{esc(d.title)}</b>",
    ]
    if d.price_before and d.price_before > final_p:
        lbl = "السعر بعد الكوبون" if d.coupon_savings_aed else "السعر الحالي"
        lines.append(f"💵 قبل: <s>AED {d.price_before:,.2f}</s>")
        lines.append(f"💰 {lbl}: <b>AED {final_p:,.2f}</b>")
        if d.savings_aed and d.savings_pct:
            lines.append(f"💸 التوفير: <b>{d.savings_pct:g}%</b> (AED {d.savings_aed:,.2f})")
    else:
        lines.append(f"💰 السعر الحالي: <b>AED {final_p:,.2f}</b>")
        if d.discount_pct:
            lines.append(f"🏷️ خصم ظاهر: {d.discount_pct:g}%")

    if d.coupon:
        c_txt = f"🎟️ كوبون أمازون: {esc(d.coupon)}"
        if d.coupon_savings_aed:
            c_txt += f" (يوفّر AED {d.coupon_savings_aed:,.2f})"
        lines.append(c_txt)

    if d.last_price and d.price and d.price < d.last_price:
        ago = format_time_ago(d.last_price_ts, now)
        lines.append(f"📊 مقارنة بآخر رصد ({ago}): كان AED {d.last_price:,.2f} ← <b>نزل {d.instant_drop_pct or 0:g}%</b>")
    if d.is_all_time_low:
        lines.append("🏆 <b>أقل سعر مسجل في قاعدة الرفايع!</b>")

    if d.seller_name:
        ship = f" (الشحن: {esc(d.shipped_by)})" if (d.shipped_by and d.shipped_by.lower() != d.seller_name.lower()) else ""
        lines.append(f"🏪 البائع: <b>{esc(d.seller_name)}</b>{ship}")
    if d.rating:
        rev = f" ({d.reviews_count:,} تقييم)" if d.reviews_count else ""
        lines.append(f"⭐ التقييم: {d.rating:.1f}/5{rev}")
    if d.hot_reason:
        lines.append(f"✨ {esc(d.hot_reason)}")

    link = with_affiliate(d.url, cfg.affiliate_tag)
    lines += ["", f'🛒 <a href="{esc(link, quote=True)}">اضغط هنا للشراء من أمازون</a>']
    return "\n".join(lines)


def format_digest_chunks(items: list[Deal], cfg: Config, max_len: int = 3700) -> list[tuple[str, list[Deal]]]:
    esc = html.escape
    chunks: list[tuple[str, list[Deal]]] = []
    header = f"🪙📋 <b>رفايع ولقطات أمازون الإمارات تحت {cfg.max_price_aed:g} درهم ({len(items)} منتج)</b>\n"
    current = header
    batch: list[Deal] = []

    for idx, d in enumerate(items, 1):
        link = with_affiliate(d.url, cfg.affiliate_tag)
        final_p = d.effective_price if d.effective_price is not None else (d.price or 0.0)
        icon = CATEGORY_ICONS.get(d.category, "🔹")
        sec = esc(d.source.split("(")[0].strip())

        if d.price_before and d.price_before > final_p:
            p_line = f"💰 <b>AED {final_p:,.2f}</b> (<s>AED {d.price_before:,.2f}</s> | -{d.savings_pct or 0:g}%)"
        else:
            p_line = f"💰 <b>AED {final_p:,.2f}</b>"
            if d.discount_pct:
                p_line += f" (-{d.discount_pct:g}%)"

        extras = []
        if d.coupon_savings_aed:
            extras.append(f"🎟️ كوبون AED {d.coupon_savings_aed:,.2f}")
        elif d.coupon:
            extras.append(f"🎟️ {esc(d.coupon[:30])}")
        if d.rating:
            extras.append(f"⭐ {d.rating:.1f}")
        if d.sold_by_amazon is True:
            extras.append("أمازون")
        if d.is_all_time_low:
            extras.append("🏆 أقل سعر")

        entry = (
            f"\n{idx}. {icon} <b>[{sec}]</b> <a href=\"{esc(link, quote=True)}\">{esc(d.title[:95])}</a>\n"
            f"   {p_line}" + (f" | {' • '.join(extras)}" if extras else "") + "\n"
        )
        if (len(current) + len(entry) > max_len or len(batch) >= cfg.digest_chunk_size) and batch:
            chunks.append((current.strip(), batch))
            current = f"🪙📋 <b>تابع رفايع تحت {cfg.max_price_aed:g} درهم:</b>\n" + entry
            batch = [d]
        else:
            current += entry
            batch.append(d)

    if batch:
        chunks.append((current.strip(), batch))
    return chunks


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
                    time.sleep(min(int(r.json().get("parameters", {}).get("retry_after", 5)), 60))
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

    def send_hot(self, d: Deal, now: float) -> bool:
        text = format_hot_message(d, self.cfg, now)
        if self.cfg.dry_run:
            return self.send_text(text)
        if d.image and len(text) <= 1000:
            if self._post("sendPhoto", {"chat_id": self.cfg.telegram_chat_id, "photo": d.image, "caption": text, "parse_mode": "HTML"}):
                return True
        return self.send_text(text)


# --------------------------------------------------------------------------- #
# Main Orchestrator
# --------------------------------------------------------------------------- #
def run(cfg: Config, debug: bool = False) -> int:
    store = Store(cfg.db_path, read_only=cfg.dry_run)
    tg = Telegram(cfg)
    start_now = time.time()
    failed: list[str] = []
    all_deals: list[Deal] = []
    matches: list[Deal] = []
    snapshots: dict[str, dict] = {}
    drops: dict[str, int] = {}

    try:
        store.prune(start_now, days=180)
        targets = build_targets(cfg, store)
        blocked_enrich = False

        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=cfg.headless, args=["--disable-blink-features=AutomationControlled"])
            try:
                context = browser.new_context(
                    user_agent=cfg.user_agent or default_ua(browser.version),
                    viewport={"width": 1366, "height": 768},
                    locale="en-AE",
                    timezone_id="Asia/Dubai",
                )
                context.route("**/*", lambda r: r.abort() if r.request.resource_type in ("font", "media") else r.continue_())
                page = context.new_page()
                page.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")

                detail_page = context.new_page()
                detail_page.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
                detail_page.route("**/*", lambda r: r.abort() if r.request.resource_type in ("image", "font", "media", "stylesheet") else r.continue_())

                try:
                    page.goto(BASE_URL, timeout=25_000, wait_until="domcontentloaded")
                    page.wait_for_timeout(1200)
                except Exception:
                    pass

                seen: set[str] = set()
                for idx, target in enumerate(targets):
                    if idx:
                        time.sleep(random.uniform(0.8, 1.6))
                    rows = fetch_target(page, target, cfg, debug=debug)
                    if rows is None:
                        failed.append(target.name)
                        continue
                    sec_now = time.time()
                    for raw in rows:
                        d = parse_card(raw, target)
                        if d is None or d.key in seen:
                            continue
                        seen.add(d.key)
                        all_deals.append(d)

                        prev = store.get(d.key)
                        snap = store.snapshot_stats(d.key, sec_now)
                        snapshots[d.key] = snap
                        apply_snapshot_stats(d, snap, cfg, sec_now)
                        store.record_price(d, sec_now)

                        if not is_under50_match(d, cfg):
                            key_r = "over_max" if (d.price is not None and (d.effective_price or d.price) > cfg.max_price_aed) else "filtered"
                            drops[key_r] = drops.get(key_r, 0) + 1
                            continue
                        if not should_send(prev, d, sec_now, cfg):
                            drops["already_sent"] = drops.get("already_sent", 0) + 1
                            continue

                        d.hot_reason = hot_reason(d, cfg)
                        matches.append(d)
                    store.commit()

                # Promote standout hot items and verify them on /dp/ASIN before sending individual photo alerts
                matches.sort(key=priority_score, reverse=True)
                hot_candidates = [d for d in matches if d.hot_reason]
                hot_pick = pick_diverse(hot_candidates, cfg.max_enrich if cfg.enrich_hot else cfg.max_hot_alerts)

                verified_hot: list[Deal] = []
                if cfg.enrich_hot and hot_pick:
                    for d in hot_pick:
                        if len(verified_hot) >= cfg.max_hot_alerts or blocked_enrich:
                            break
                        st = enrich_single(detail_page, d, snapshots.get(d.key), cfg, time.time())
                        if st == "blocked":
                            log.warning("Captcha hit during hot verification; stopping enrichment.")
                            blocked_enrich = True
                            break
                        if st == "ok":
                            store.record_price(d, time.time())
                            if is_under50_match(d, cfg):
                                d.hot_reason = hot_reason(d, cfg)
                                verified_hot.append(d)
                        time.sleep(random.uniform(0.45, 0.85))
                    store.commit()
                else:
                    verified_hot = hot_pick[: cfg.max_hot_alerts]

                detail_page.close()
            finally:
                browser.close()

        if not all_deals and failed:
            log.error(f"All pages failed (blocked?): {failed}")
            return 2

        log.info(f"Scan complete -> seen: {len(all_deals)} | new under-{cfg.max_price_aed:g} AED: {len(matches)} | drops: {drops}")

        now = time.time()
        sent_hot = 0
        sent_keys: set[str] = set()
        for d in verified_hot:
            if sent_hot >= cfg.max_hot_alerts or sent_hot >= cfg.max_per_run:
                break
            if tg.send_hot(d, now):
                sent_hot += 1
                sent_keys.add(d.key)
                store.mark_alerted(d.key, d.effective_price or d.price, now)
                store.commit()
            time.sleep(0.9)

        rem_budget = max(0, cfg.max_per_run - sent_hot)
        digest_pool = [d for d in matches if d.key not in sent_keys and (not d.enriched or is_under50_match(d, cfg))]
        digest_batch = pick_diverse(digest_pool, rem_budget)

        sent_digest = 0
        if digest_batch:
            chunks = format_digest_chunks(digest_batch, cfg)
            for text, batch in chunks:
                if tg.send_text(text, disable_preview=True):
                    sent_digest += len(batch)
                    for d in batch:
                        store.mark_alerted(d.key, d.effective_price or d.price, now)
                    store.commit()
                time.sleep(1.0)

        log.info(f"Done (Under {cfg.max_price_aed:g} AED): {sent_hot} hot photo alerts, {sent_digest} digest items sent.")
        return 0
    finally:
        store.commit()
        store.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Amazon.ae Under-50 AED Deal Hunter")
    ap.add_argument("--dry-run", action="store_true", help="print messages without sending or writing DB")
    ap.add_argument("--debug", action="store_true", help="save screenshot on scrape failure")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return run(Config.from_env(dry_run=args.dry_run), debug=args.debug)


if __name__ == "__main__":
    sys.exit(main())
