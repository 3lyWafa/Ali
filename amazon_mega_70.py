#!/usr/bin/env python3
"""
Amazon.ae Full-Site Mega-Discount & Glitch Sniper
=================================================
Synced with amazon_deals_hunter.py protections:
1. Same-line `[ \t]*` price regex + `_PRICE_NOISE_LINE_RE` + `.p13n-sc-price` selector
   (prevents review counts like 15,381 or 18,859 from ever being parsed as AED prices).
2. Review-count collision guard (`_looks_like_review_count`) + DB Outlier Guard
   (`MEGA_MAX_PLUNGE_RATIO=5.5`) + `--clean-outliers` CLI to purge corrupted DB rows.
3. Warehouse key separation (`:wh`) matching `amazon_deals_hunter.py` so used & new
   price histories never mix in `deals.db`, and `/dp/ASIN` never overwrites used prices.
4. Comma-decimal parsing fix, expanded sidebar discount discovery + `[SIDEBAR_DEBUG]`,
   and multi-model fallback chain (`MEGA_FALLBACK_MODELS`) for 503 resilience.

Usage:
    python amazon_mega_70.py
    python amazon_mega_70.py --clean-outliers
    python amazon_mega_70.py --dry-run
"""
from __future__ import annotations

import argparse
import glob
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

log = logging.getLogger("mega-70-sniper")

BASE_URL = "https://www.amazon.ae"
WAREHOUSE_KEY_SUFFIX = ":wh"


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Config:
    gemini_api_key: str
    telegram_token: str
    telegram_chat_id: str
    gemini_model: str = "gemini-3.5-flash-lite"
    fallback_models: tuple[str, ...] = ()
    market_check_model: str = ""
    live_market_check: bool = False
    min_discount_pct: float = 65.0
    min_db_plunge_pct: float = 55.0
    max_plunge_ratio: float = 5.5          # Ignore historical DB spikes > 5.5x current price
    max_instant_plunges: int = 3           # Never let plunges consume the whole alert budget
    min_price_aed: float = 20.0
    min_ai_score: int = 7
    hard_max_market_ratio: float = 0.65
    min_market_beat_pct: float = 20.0
    max_enrich_items: int = 80
    max_ai_items: int = 80
    ai_batch_size: int = 15
    max_market_checks: int = 12
    market_cache_hours: int = 24
    max_alerts_per_run: int = 10
    redrop_pct: float = 5.0
    review_ttl_hours: int = 24
    amazon_only: bool = False
    max_per_page: int = 70
    page_retries: int = 2
    headless: bool = True
    db_path: str = "deals.db"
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

        raw_fb = os.environ.get("MEGA_FALLBACK_MODELS") or os.environ.get("GEMINI_FALLBACK_MODELS") or ""
        fb_models = tuple(m.strip() for m in raw_fb.split(",") if m.strip())

        dry = dry_run or flag("DRY_RUN", False)
        return cls(
            gemini_api_key=req("GEMINI_API_KEY"),
            telegram_token=os.environ.get("TELEGRAM_TOKEN", "") if dry else req("TELEGRAM_TOKEN"),
            telegram_chat_id=os.environ.get("TELEGRAM_CHAT_ID", "") if dry else req("TELEGRAM_CHAT_ID"),
            gemini_model=os.environ.get("MEGA_GEMINI_MODEL") or os.environ.get("GEMINI_MODEL") or "gemini-3.5-flash-lite",
            fallback_models=fb_models,
            market_check_model=os.environ.get("MARKET_CHECK_MODEL", "").strip(),
            live_market_check=flag("MEGA_LIVE_MARKET_CHECK", False),
            min_discount_pct=num("MEGA_MIN_DISCOUNT", 65.0),
            min_db_plunge_pct=num("MEGA_MIN_DB_PLUNGE", 55.0),
            max_plunge_ratio=num("MEGA_MAX_PLUNGE_RATIO", 5.5),
            max_instant_plunges=num("MEGA_MAX_INSTANT_PLUNGES", 3, int),
            min_price_aed=num("MEGA_MIN_PRICE_AED", 20.0),
            min_ai_score=num("MEGA_MIN_AI_SCORE", 7, int),
            hard_max_market_ratio=num("MEGA_HARD_MARKET_RATIO", 0.65),
            min_market_beat_pct=num("MEGA_MIN_MARKET_BEAT_PCT", 20.0),
            max_enrich_items=num("MEGA_MAX_ENRICH", 80, int),
            max_ai_items=num("MEGA_MAX_AI_ITEMS", 80, int),
            ai_batch_size=num("MEGA_AI_BATCH_SIZE", 15, int),
            max_market_checks=num("MEGA_MAX_MARKET_CHECKS", 12, int),
            market_cache_hours=num("MARKET_CACHE_HOURS", 24, int),
            max_alerts_per_run=num("MEGA_MAX_ALERTS", 10, int),
            redrop_pct=num("REDROP_PCT", 5.0),
            review_ttl_hours=num("MEGA_REVIEW_TTL_HOURS", 24, int),
            amazon_only=flag("MEGA_AMAZON_ONLY", False),
            max_per_page=num("MEGA_MAX_PER_PAGE", 70, int),
            page_retries=num("PAGE_RETRIES", 2, int),
            headless=os.environ.get("HEADLESS", "1").lower() not in ("0", "false", "no"),
            db_path=os.environ.get("DB_PATH") or "deals.db",
            affiliate_tag=os.environ.get("AFFILIATE_TAG", "").strip(),
            user_agent=os.environ.get("USER_AGENT", "").strip(),
            dry_run=dry,
        )


@dataclass(frozen=True)
class Target:
    name: str
    url: str
    kind: str        # dept_search | deals | outlet | warehouse
    category: str
    max_pages: int = 1
    apply_discount_filter: bool = True


def build_full_site_targets() -> list[Target]:
    return [
        Target("عروض اليوم (Deals)", f"{BASE_URL}/deals", "deals", "deals", max_pages=1, apply_discount_filter=False),
        Target("أمازون أوتلت (Outlet)", f"{BASE_URL}/outlet", "outlet", "outlet", max_pages=1, apply_discount_filter=False),
        Target("أمازون ويرهاوس (مستعمل)", f"{BASE_URL}/s?i=warehouse-deals&low-price=80", "warehouse", "warehouse", max_pages=2, apply_discount_filter=True),
        Target("1. الإلكترونيات", f"{BASE_URL}/s?i=electronics&low-price=35", "dept_search", "tech", max_pages=2),
        Target("2. الكمبيوتر واللابتوب", f"{BASE_URL}/s?i=computers&low-price=35", "dept_search", "tech", max_pages=2),
        Target("3. الأجهزة المنزلية الكبيرة", f"{BASE_URL}/s?i=appliances&low-price=80", "dept_search", "appliances", max_pages=2),
        Target("4. المنزل والمطبخ", f"{BASE_URL}/s?i=kitchen&low-price=25", "dept_search", "home", max_pages=2),
        Target("5. السوبرماركت والقهوة", f"{BASE_URL}/s?i=grocery&low-price=15", "dept_search", "grocery", max_pages=1),
        Target("6. الصحة والمنزل والمنظفات", f"{BASE_URL}/s?i=hpc&low-price=20", "dept_search", "home", max_pages=1),
        Target("7. الجمال والعطور والعناية", f"{BASE_URL}/s?i=beauty&low-price=20", "dept_search", "beauty", max_pages=2),
        Target("8. الأزياء والأحذية والساعات", f"{BASE_URL}/s?i=fashion&low-price=25", "dept_search", "fashion", max_pages=2),
        Target("9. منتجات الأطفال والرضّع", f"{BASE_URL}/s?i=baby&low-price=25", "dept_search", "baby", max_pages=1),
        Target("10. الألعاب والليجو والدمى", f"{BASE_URL}/s?i=toys&low-price=25", "dept_search", "toys", max_pages=2),
        Target("11. ألعاب الفيديو", f"{BASE_URL}/s?i=videogames&low-price=30", "dept_search", "gaming", max_pages=2),
        Target("12. السيارات ومستلزماتها", f"{BASE_URL}/s?i=automotive&low-price=25", "dept_search", "auto", max_pages=1),
        Target("13. الرياضة والدراجات والتخييم", f"{BASE_URL}/s?i=sports&low-price=30", "dept_search", "sports", max_pages=2),
        Target("14. العدد وتحسين المنزل", f"{BASE_URL}/s?i=tools&low-price=25", "dept_search", "tools", max_pages=2),
        Target("15. الإضاءة والمصابيح الذكية", f"{BASE_URL}/s?i=lighting&low-price=25", "dept_search", "home", max_pages=1),
        Target("16. الحديقة والخارجية", f"{BASE_URL}/s?i=garden&low-price=25", "dept_search", "home", max_pages=1),
        Target("17. الكتب", f"{BASE_URL}/s?i=stripbooks&low-price=15", "dept_search", "books", max_pages=1),
        Target("18. المستلزمات المكتبية والقرطاسية", f"{BASE_URL}/s?i=office-products&low-price=20", "dept_search", "office", max_pages=1),
        Target("19. مستلزمات الحيوانات الأليفة", f"{BASE_URL}/s?i=pets&low-price=20", "dept_search", "pets", max_pages=1),
        Target("20. الفنون والحرف والخياطة", f"{BASE_URL}/s?i=arts-crafts&low-price=20", "dept_search", "arts", max_pages=1),
        Target("21. الآلات الموسيقية والصوتيات", f"{BASE_URL}/s?i=mi&low-price=35", "dept_search", "mi", max_pages=1),
        Target("22. الصناعي والعلمي", f"{BASE_URL}/s?i=industrial&low-price=30", "dept_search", "industrial", max_pages=1),
        Target("22. البرمجيات", f"{BASE_URL}/s?i=software&low-price=25", "dept_search", "tech", max_pages=1),
    ]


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
    condition: str = ""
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
    bank_label: str = ""
    bank_savings_aed: float | None = None
    bank_price_after: float | None = None
    bank_min_spend: float | None = None
    cheapest_variant: str = ""
    variant_price: float | None = None
    variant_url: str = ""
    variant_sibling_price: float | None = None
    variant_drop_pct: float | None = None
    market_store: str = ""
    market_price: float | None = None
    market_diff_aed: float | None = None
    market_diff_pct: float | None = None
    market_note: str = ""
    market_rejected: bool = False
    last_price: float | None = None
    last_price_ts: float | None = None
    instant_drop_pct: float | None = None
    hist_median: float | None = None
    hist_drop_pct: float | None = None
    year_median: float | None = None
    year_drop_pct: float | None = None
    year_min: float | None = None
    year_max: float | None = None
    db_samples: int = 0
    is_all_time_low: bool = False
    is_db_plunge: bool = False
    plunge_reason: str = ""
    skipped_outlier_price: float | None = None
    enriched: bool = False
    id: int = -1


class SkepticVerdict(BaseModel):
    id: int
    real_market_est_aed: float
    is_fake_was_price: bool
    score: int
    reason: str


class ScrapeError(Exception):
    pass


# --------------------------------------------------------------------------- #
# Parsing, Anti-Junk, Coupon & Bank Separation Helpers
# --------------------------------------------------------------------------- #
ASIN_RE = re.compile(r"/(?:dp|gp/product|gp/aw/d)/([A-Z0-9]{10})(?:[/?#]|$)")
ASIN_ONLY_RE = re.compile(r"[A-Z0-9]{10}")
_AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩٫٬", "0123456789.,")
_NUM_RE = re.compile(r"\d[\d,]*(?:\.\d+)?")

# Same-line spaces ONLY (`[ \t]*`) — never cross newlines and merge review counts with "AED"
_TEXT_PRICE_RE = re.compile(
    r"(?:AED|Dhs?\.?|د\.إ\.?|درهم)[ \t]*(?P<a>\d[\d,]*(?:\.\d+)?)"
    r"|(?P<b>\d[\d,]*(?:\.\d+)?)[ \t]*(?:AED|Dhs?\b|درهم)",
    re.I,
)
_PRICE_NOISE_LINE_RE = re.compile(
    r"save|coupon|voucher|\boff\b|cash\s*back|/\s*mo\b|per\s+month|monthly|bank|"
    r"out\s+of\s+5|stars?|ratings?|reviews?|"
    r"وفر|توفير|خصم|قسيمة|كوبون|بنك|شهري|قسط|أقساط|من\s*أصل\s*5|نجوم|تقييم",
    re.I,
)
_BADGE_RE = re.compile(
    r"(?:[-−–]\s*(\d{1,2})\s*%)"
    r"|(?:(\d{1,2})\s*%\s*(?:off|خصم|توفير))"
    r"|(?:(?:save|خصم|وفر|توفير)\s*(\d{1,2})\s*%)",
    re.I,
)
_CTRL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f\u200e\u200f\u202a-\u202e\ufeff\xa0]")

_JUNK_ITEM_RE = re.compile(
    r"\b(?:screen\s*protector|tempered\s*glass|phone\s*case|back\s*cover|bumper\s*case|silicone\s*case|"
    r"leather\s*case\s*for|protective\s*case\s*for|flip\s*case|wallet\s*case|lens\s*protector|"
    r"watch\s*strap|watch\s*band|replacement\s*band|sticker|wall\s*decal|keychain|lanyard|dust\s*plug|"
    r"shoelace|insole|ear\s*tips|replacement\s*ear\s*pads|stylus\s*tip|pencil\s*nib|cable\s*protector|"
    r"phone\s*charm|pop\s*socket|ring\s*holder|car\s*air\s*freshener|party\s*balloon|temporary\s*tattoo|"
    r"false\s*eyelash|nail\s*sticker|hair\s*clip|scrunchie|generic)\b|"
    r"(?:واقي\s*شاشة|سكرين\s*بروتكتور|حامي\s*شاشة|جراب|كفر\s*موبايل|غطاء\s*خلفي|حافظة\s*هاتف|"
    r"سوار\s*ساعة|ملصق|ميدالية|رباط\s*حذاء|وسائد\s*أذن\s*بديلة|بالونات|رموش\s*صناعية)",
    re.I,
)

# Priority sorting ONLY (never used to silently drop items)
_TOP_BRANDS_RE = re.compile(
    r"\b(?:"
    r"apple|iphone|ipad|airpods|macbook|samsung|galaxy|sony|playstation|nintendo|xbox|lg|tcl|hisense|xiaomi|huawei|honor|oneplus|google\s*pixel|nothing\s*(?:phone|ear)|kindle|"
    r"asus|lenovo|thinkpad|legion|msi|hp|dell|acer|gigabyte|razer|logitech|corsair|steelseries|hyperx|keychron|elgato|8bitdo|gamesir|"
    r"anker|ugreen|baseus|spigen|belkin|sharge|aukey|sandisk|western\s*digital|wd|crucial|kingston|seagate|lexar|tp-?link|netgear|"
    r"bose|jbl|sennheiser|marshall|beats|soundcore|shokz|garmin|casio|g-?shock|seiko|citizen|tissot|fossil|michael\s*kors|emporio\s*armani|"
    r"yamaha|roland|fender|shure|rode|focusrite|canon|nikon|fujifilm|gopro|dji|epson|brother|cricut|"
    r"dyson|philips|hue|de'?longhi|delonghi|nespresso|breville|sage\s*(?:the\s*)?(?:barista|bambino|oracle|appliances)|braun|oral-?b|bosch|tefal|ninja|kenwood|black\+?decker|karcher|makita|dewalt|stanley|"
    r"shark|roborock|dreame|ecovacs|tineco|instant\s*pot|nutribullet|pyrex|joseph\s*joseph|oxo|brabantia|zwilling|wmf|bialetti|weber|"
    r"persil|ariel|tide|finish\s*(?:quantum|powerball|all\s*in\s*1|dishwasher)|fairy|dettol|dove|nivea|cerave|la\s*roche-?posay|eucerin|bioderma|loreal|l'or[eé]al|gillette|pampers|"
    r"lavazza|illy|kimbo|segafredo|starbucks|davidoff|lindt|ferrero|lego|contigo|hydro\s*flask|yeti|thermos|"
    r"spartan|trinx|trek|giant\s*(?:bicycle|bike)|shimano|schwinn|wilson|yonex|brembo|denso|ngk|castrol|mobil\s*1|meguiar'?s|3m\s+(?:scotch|command|littmann|nexcare|filtrete)|70mai|viofo|"
    r"nike|adidas|puma|new\s*balance|skechers|asics|under\s*armour|timberland|crocs|clarks|dockers|birkenstock|vans|converse|reebok|"
    r"allbirds|hoka|salomon|brooks|on\s*running|merrell|columbia|north\s*face|patagonia|isdin|"
    r"tommy\s*hilfiger|calvin\s*klein|lacoste|levi'?s|jack\s*(?:&|and)\s*jones|hugo\s*boss|ralph\s*lauren|mango\s*(?:women|men|man|kids)|guess|aldo|carter'?s|chicco|graco|samsonite|american\s*tourister|"
    r"dior|chanel|versace|gucci|prada|burberry|givenchy|yves\s*saint\s*laurent|ysl|jo\s*malone|creed|lattafa|armaf|rasasi"
    r")\b|"
    r"(?<![\u0600-\u06ff])(?:أبل|آيفون|آيباد|سامسونج|سوني|بلايستيشن|نينتندو|إل\s*جي|شاومي|هواوي|لينوفو|أسوس|إتش\s*بي|ديل|كيندل|"
    r"أنكر|يوجرين|لوجيتك|سانديسك|فيليبس|ديلونجي|براون|تيفال|بوش|نينجا|دايسون|نايك|أديداس|بوما|سكيتشرز|كلاركس|دوكرز|جاك\s*(?:أند|اند|&)\s*جونز|لافازا|إيلي|سيرافي|ليفايز)(?![\u0600-\u06ff])",
    re.I,
)

_INSTALLMENT_OR_NOISE_PROMO_RE = re.compile(
    r"(?:/\s*(?:mo(?:nth)?|yr|year)|per\s+month|\bmonthly\b|installment|instalment|\bemi\b|"
    r"0%\s*interest|at\s+\d+%\s*interest|\bx\s*[2-9]\d*\b|for\s+\d+\s*months?|"
    r"cash\s*back|%\s*back\b|\bpoints\b|\brewards\b|"
    r"شهري(?:اً|ا)?|/\s*شهر|لكل\s*شهر|أقساط|اقساط|قسط|تقسيط|فائدة|استرداد\s*نقدي|كاش\s*باك)",
    re.I,
)

_BANK_PROMO_RE = re.compile(
    r"\b(?:bank|amazon\s*card|credit\s*card|debit\s*card|cardholder|mastercard|visa|amex|"
    r"ila\s*(?:bank|mastercard|card)?|adcb|enbd|emirates\s*nbd|emirates\s*islamic|eib|fab|first\s*abu\s*dhabi|mashreq|dib|"
    r"dubai\s*islamic|hsbc|cbd|rakbank|adib|sib|tabby|tamara|instant\s*bank|bank\s*discount)\b|"
    r"(?:بنك|بطاقة\s*أمازون|بطاق(?:ة|ات)\s*(?:ال)?(?:ائتمان(?:ية)?|خصم|مصرفية|بنكية|مسبقة\s*الدفع)|"
    r"ماستركارد|فيزا|ائتمان|الإمارات\s*الإسلامي|الإمارات\s*دبي|أبوظبي\s*التجاري|أبوظبي\s*الأول|المشرق|دبي\s*الإسلامي|تابي|تمارا|تقسيط)",
    re.I,
)

_BANK_NAME_PATTERNS: list[tuple[re.Pattern, str]] = [
    (re.compile(r"amazon\s*card|بطاقة\s*أمازون", re.I), "Amazon Card"),
    (re.compile(r"\bila\b\s*(?:mastercard|bank|card)?", re.I), "ila Mastercard"),
    (re.compile(r"emirates\s*islamic|\beib\b|الإمارات\s*الإسلامي", re.I), "الإمارات الإسلامي"),
    (re.compile(r"emirates\s*nbd|\benbd\b|الإمارات\s*دبي", re.I), "ENBD"),
    (re.compile(r"\badcb\b|أبوظبي\s*التجاري", re.I), "ADCB"),
    (re.compile(r"\bfab\b|first\s*abu\s*dhabi|أبوظبي\s*الأول", re.I), "FAB"),
    (re.compile(r"\badib\b|أبوظبي\s*الإسلامي", re.I), "ADIB"),
    (re.compile(r"mashreq|المشرق", re.I), "المشرق"),
    (re.compile(r"\bdib\b|dubai\s*islamic|دبي\s*الإسلامي", re.I), "DIB"),
    (re.compile(r"mastercard|ماستركارد", re.I), "Mastercard"),
    (re.compile(r"\bvisa\b|فيزا", re.I), "Visa"),
]

_BANK_CAP_RE = re.compile(
    r"(?:up\s*to|max(?:imum)?|capped\s*at|بحد\s*أقصى|حتى|لغاية)"
    r"[^0-9]{0,16}(?:AED|Dhs?\.?|د\.إ\.?|درهم)?\s*(\d[\d,]*(?:\.\d+)?)",
    re.I,
)
_BANK_MIN_SPEND_RE = re.compile(
    r"(?:min(?:imum)?\s*(?:order|purchase|spend)?|orders?\s*(?:over|above|of)|الحد\s*الأدنى|للطلبات\s*فوق)"
    r"[^0-9]{0,20}(?:AED|Dhs?\.?|د\.إ\.?|درهم)?\s*(\d[\d,]*(?:\.\d+)?)",
    re.I,
)
_BANK_CODE_RE = re.compile(
    r"(?:(?:use\s*)?code|promo\s*code|استخدم\s*الكود|كود)\s*:?\s*([A-Z0-9]{3,16})",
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
_COND_RE = re.compile(
    r"(Used\s*[-–]\s*(?:Like New|Very Good|Good|Acceptable)|Open[- ]box|Renewed|Refurbished|Pre-?owned|مستعمل\s*[-–]\s*[^\n]{3,25}|مجدد)",
    re.I,
)
_AMAZON_SELLER_RE = re.compile(r"\bamazon\b|أمازون|امازون", re.I)
_SOLD_BY_AMAZON_CARD_RE = re.compile(r"sold\s+by\s+amazon|يُباع\s+بواسطة\s+أمازون|يباع\s+بواسطة\s+أمازون", re.I)
_OTHER_SELLER_CARD_RE = re.compile(r"sold\s+by\s+(?!amazon\b)[a-z0-9]|يُباع\s+بواسطة\s+(?!أمازون)", re.I)


def clean_text(s: str | None) -> str:
    s = _CTRL_RE.sub(" ", s or "")
    return re.sub(r"\s+", " ", s).strip()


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


def is_junk_item(title: str) -> bool:
    return bool(_JUNK_ITEM_RE.search(title or ""))


def is_bank_promo(text: str | None) -> bool:
    return bool(text and _BANK_PROMO_RE.search(clean_text(text)))


def is_installment_or_cashback(text: str | None) -> bool:
    return bool(text and _INSTALLMENT_OR_NOISE_PROMO_RE.search(clean_text(text)))


def is_amazon_seller_name(name: str) -> bool:
    return bool(_AMAZON_SELLER_RE.search(name or ""))


def with_affiliate(url: str, tag: str) -> str:
    if not tag:
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}tag={tag}"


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
    if s is None or s == "":
        return None
    cleaned = _CTRL_RE.sub(" ", str(s)).translate(_AR_DIGITS)
    m = _NUM_RE.search(cleaned)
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


def parse_coupon_savings(coupon_text: str, base_price: float | None) -> float | None:
    if not coupon_text or not base_price or base_price <= 0:
        return None
    norm = clean_text(coupon_text).translate(_AR_DIGITS)
    if is_bank_promo(norm) or is_installment_or_cashback(norm) or _MULTI_BUY_RE.search(norm):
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


def parse_bank_promo(bank_text: str, base_price: float | None) -> tuple[str, float | None, float | None, float | None]:
    if not bank_text or not base_price or base_price <= 0:
        return "", None, None, None
    norm = clean_text(bank_text).translate(_AR_DIGITS)
    label = "بطاقة بنكية"
    for pat, name in _BANK_NAME_PATTERNS:
        if pat.search(norm):
            label = name
            break
    if is_installment_or_cashback(norm):
        return label, None, None, None

    cap_m = _BANK_CAP_RE.search(norm)
    min_m = _BANK_MIN_SPEND_RE.search(norm)
    cap = parse_price(cap_m.group(1)) if cap_m else None
    min_sp = parse_price(min_m.group(1)) if min_m else None
    stripped = _BANK_MIN_SPEND_RE.sub(" ", _BANK_CAP_RE.sub(" ", norm))

    savings = None
    pm = _COUPON_PCT_RE.search(stripped)
    if pm:
        pct = float(pm.group(1))
        if 1.0 <= pct <= 40.0:
            savings = round(base_price * (pct / 100.0), 2)
            if cap and savings > cap:
                savings = round(cap, 2)
    if savings is None:
        am = _COUPON_SAVE_AED_RE.search(stripped)
        if am:
            amt = parse_price(am.group("a") or am.group("b") or am.group("c"))
            if amt and 0 < amt <= base_price * 0.45:
                savings = round(amt, 2)
    if savings and 0 < savings < base_price:
        return label, savings, round(base_price - savings, 2), min_sp
    return label, None, None, min_sp


def recompute_savings(d: Deal) -> None:
    if d.coupon:
        if is_bank_promo(d.coupon):
            if not d.bank_promo:
                d.bank_promo = d.coupon
            d.coupon = ""
        elif is_installment_or_cashback(d.coupon):
            d.coupon = ""

    d.coupon_savings_aed = None
    d.effective_price = d.price
    d.price_before = None
    d.savings_aed = None
    d.savings_pct = d.discount_pct
    d.bank_label = ""
    d.bank_savings_aed = None
    d.bank_price_after = None
    d.bank_min_spend = None

    if d.price is None:
        return

    c_save = parse_coupon_savings(d.coupon, d.price)
    if c_save and c_save > 0 and d.price - c_save > 0:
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

    if d.bank_promo:
        lbl, b_save, b_after, b_min = parse_bank_promo(d.bank_promo, final_p)
        d.bank_label, d.bank_savings_aed, d.bank_price_after, d.bank_min_spend = lbl, b_save, b_after, b_min


def _looks_like_review_count(price_val: float, reviews_count: int | None) -> bool:
    if not reviews_count or reviews_count < 100:
        return False
    tol = max(25.0, reviews_count * 0.015)
    return abs(price_val - float(reviews_count)) <= tol


def apply_snapshot_stats(d: Deal, snap: dict, cfg: Config, now: float) -> None:
    d.last_price = None
    d.last_price_ts = None
    d.db_samples = 0
    d.year_min = None
    d.year_max = None
    d.instant_drop_pct = None
    d.hist_median = None
    d.hist_drop_pct = None
    d.year_median = None
    d.year_drop_pct = None
    d.is_all_time_low = False
    d.is_db_plunge = False
    d.plunge_reason = ""
    d.skipped_outlier_price = None

    rows_yr = snap.get("rows_yr") or []
    if d.price is not None and d.price > 0 and rows_yr:
        ceiling = d.price * cfg.max_plunge_ratio
        sane_rows = [
            (ts, p)
            for (ts, p) in rows_yr
            if 0 < p <= ceiling and not _looks_like_review_count(p, d.reviews_count)
        ]
        bad_prices = [
            p for (_, p) in rows_yr
            if p > ceiling or _looks_like_review_count(p, d.reviews_count)
        ]
        if bad_prices:
            d.skipped_outlier_price = max(bad_prices)

        if sane_rows:
            last_ts, last_p = sane_rows[0]
            d.last_price = last_p
            d.last_price_ts = last_ts

            vyr = [p for (_, p) in sane_rows]
            v30 = [p for (ts, p) in sane_rows if ts >= now - 30 * 86400]
            d.db_samples = len(vyr)
            d.year_min = min(vyr)
            d.year_max = max(vyr)
            d.year_median = statistics.median(vyr) if vyr else None
            d.hist_median = statistics.median(v30) if v30 else None

            if last_p > d.price:
                d.instant_drop_pct = round((1 - d.price / last_p) * 100, 1)
            if d.hist_median and len(v30) >= 2 and d.hist_median > d.price:
                d.hist_drop_pct = round((1 - d.price / d.hist_median) * 100, 1)
            if d.year_median and len(vyr) >= 2 and d.year_median > d.price:
                d.year_drop_pct = round((1 - d.price / d.year_median) * 100, 1)
            if d.year_min and len(vyr) >= 2 and d.price < d.year_min * 0.995:
                d.is_all_time_low = True

            corroborated = (len(vyr) >= 2) or (d.old_price is not None and d.old_price >= d.price * 1.4)
            if corroborated and d.price >= cfg.min_price_aed:
                if (d.instant_drop_pct or 0) >= cfg.min_db_plunge_pct and last_p >= 60:
                    d.is_db_plunge = True
                    d.plunge_reason = f"انهيار حقيقي {d.instant_drop_pct:g}% عن آخر رصد (كان AED {last_p:,.2f})"
                elif (d.hist_drop_pct or 0) >= cfg.min_db_plunge_pct and (d.hist_median or 0) >= 60:
                    d.is_db_plunge = True
                    d.plunge_reason = f"انهيار حقيقي {d.hist_drop_pct:g}% عن متوسط 30 يوم (AED {d.hist_median:,.2f})"
                elif (d.year_drop_pct or 0) >= cfg.min_db_plunge_pct and (d.year_median or 0) >= 60:
                    d.is_db_plunge = True
                    d.plunge_reason = f"انهيار حقيقي {d.year_drop_pct:g}% عن المتوسط السنوي (AED {d.year_median:,.2f})"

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
            title = c[:160]
            break
    if not title:
        return None

    raw_text = raw.get("text") or ""
    text = clean_text(raw_text)
    price = parse_price(raw.get("price"))
    old_price = parse_price(raw.get("old_price"))
    if price is None:
        price_text = "\n".join(
            ln for ln in raw_text.splitlines() if not _PRICE_NOISE_LINE_RE.search(ln)
        )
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
    if discount is not None and not (1 <= discount <= 98):
        discount = None

    raw_c = clean_coupon(raw.get("coupon") or "")
    coupon, bank_promo = "", ""
    if raw_c:
        if is_bank_promo(raw_c):
            if not is_installment_or_cashback(raw_c):
                bank_promo = raw_c
        elif not is_installment_or_cashback(raw_c):
            coupon = raw_c

    cond_m = _COND_RE.search(text)
    seller_name = "Amazon Warehouse" if target.kind == "warehouse" else ("Amazon.ae" if _SOLD_BY_AMAZON_CARD_RE.search(raw_text) else "")
    sold_by_amz = True if (target.kind == "warehouse" or _SOLD_BY_AMAZON_CARD_RE.search(raw_text)) else (False if _OTHER_SELLER_CARD_RE.search(raw_text) else None)

    key = deal_key(url)
    if target.kind == "warehouse":
        key = f"{key}{WAREHOUSE_KEY_SUFFIX}"

    d = Deal(
        key=key,
        source=target.name,
        kind=target.kind,
        category=target.category,
        url=url,
        title=title,
        price=price,
        old_price=old_price if (old_price and price and old_price > price) else None,
        discount_pct=discount,
        condition=clean_text(cond_m.group(1)) if cond_m else "",
        image=(raw.get("image") or "") if (raw.get("image") or "").startswith("http") else "",
        seller_name=seller_name,
        sold_by_amazon=sold_by_amz,
        rating=parse_rating(raw.get("rating")),
        reviews_count=parse_int(raw.get("reviews")),
        coupon=coupon,
        bank_promo=bank_promo,
    )
    recompute_savings(d)
    return d


# --------------------------------------------------------------------------- #
# SQLite Store (Compatible with existing deals.db + Outlier Cleaner)
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS products (
    key TEXT PRIMARY KEY, title TEXT, source TEXT, url TEXT,
    first_seen REAL, last_seen REAL,
    last_review_ts REAL, last_review_price REAL,
    last_alert_ts REAL, last_alert_price REAL,
    seller_name TEXT
);
CREATE TABLE IF NOT EXISTS prices (key TEXT NOT NULL, ts REAL NOT NULL, price REAL NOT NULL);
CREATE INDEX IF NOT EXISTS idx_prices_key_ts ON prices(key, ts);
CREATE TABLE IF NOT EXISTS market_cache (
    key TEXT PRIMARY KEY,
    ts REAL NOT NULL,
    store_name TEXT,
    market_price REAL,
    confidence TEXT,
    note TEXT
);
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
"""


class Store:
    def __init__(self, path: str, read_only: bool = False):
        self.read_only = read_only
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        cols = {r["name"] for r in self.db.execute("PRAGMA table_info(products)").fetchall()}
        if "seller_name" not in cols:
            self.db.execute("ALTER TABLE products ADD COLUMN seller_name TEXT")
        self.db.commit()

    def commit(self) -> None:
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def get(self, key: str):
        return self.db.execute("SELECT * FROM products WHERE key=?", (key,)).fetchone()

    def snapshot_stats(self, key: str, now: float) -> dict:
        rows_yr = self.db.execute(
            "SELECT ts, price FROM prices WHERE key=? AND ts>=? ORDER BY ts DESC",
            (key, now - 365 * 86400),
        ).fetchall()
        return {
            "rows_yr": [(float(r["ts"]), float(r["price"])) for r in rows_yr if r["price"] and r["price"] > 0],
        }

    def record_price(self, d: Deal, now: float) -> None:
        if self.read_only:
            return
        self.db.execute(
            """INSERT INTO products(key,title,source,url,first_seen,last_seen,seller_name)
               VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(key) DO UPDATE SET
                 title=excluded.title, source=excluded.source, url=excluded.url,
                 last_seen=excluded.last_seen,
                 seller_name=COALESCE(NULLIF(excluded.seller_name, ''), products.seller_name)""",
            (d.key, d.title, d.source, d.url, now, now, d.seller_name),
        )
        if d.price is None:
            return
        last = self.db.execute("SELECT ts, price FROM prices WHERE key=? ORDER BY ts DESC LIMIT 1", (d.key,)).fetchone()
        if last is None or abs(last["price"] - d.price) > 0.005 or now - last["ts"] >= 1800:
            self.db.execute("INSERT INTO prices(key,ts,price) VALUES(?,?,?)", (d.key, now, d.price))

    def mark_reviewed(self, key: str, price: float | None, now: float) -> None:
        if self.read_only:
            return
        self.db.execute("UPDATE products SET last_review_ts=?, last_review_price=? WHERE key=?", (now, price, key))

    def mark_alerted(self, key: str, price: float | None, now: float) -> None:
        if self.read_only:
            return
        self.db.execute(
            "UPDATE products SET last_review_ts=?, last_review_price=?, last_alert_ts=?, last_alert_price=? WHERE key=?",
            (now, price, now, price, key),
        )

    def market_cache_get(self, key: str, now: float, ttl_hours: int = 24):
        row = self.db.execute("SELECT * FROM market_cache WHERE key=?", (key,)).fetchone()
        return row if (row and (now - float(row["ts"])) <= ttl_hours * 3600) else None

    def market_cache_set(self, key: str, now: float, store_name: str, market_price: float | None, confidence: str, note: str) -> None:
        if self.read_only:
            return
        self.db.execute(
            """INSERT INTO market_cache(key,ts,store_name,market_price,confidence,note)
               VALUES(?,?,?,?,?,?)
               ON CONFLICT(key) DO UPDATE SET
                 ts=excluded.ts, store_name=excluded.store_name, market_price=excluded.market_price,
                 confidence=excluded.confidence, note=excluded.note""",
            (key, now, store_name, market_price, confidence, note),
        )

    def purge_corrupt_outliers(self, ratio_threshold: float = 8.0) -> int:
        if self.read_only:
            return 0
        keys = self.db.execute(
            "SELECT key, MIN(price) AS min_p, MAX(price) AS max_p, COUNT(*) AS cnt FROM prices WHERE price > 0 GROUP BY key HAVING cnt >= 2"
        ).fetchall()
        deleted = 0
        for row in keys:
            min_p = float(row["min_p"])
            max_p = float(row["max_p"])
            if min_p < 5.0 or max_p <= min_p * ratio_threshold:
                continue
            cutoff = min_p * ratio_threshold
            cur = self.db.execute("DELETE FROM prices WHERE key=? AND price > ?", (row["key"], cutoff))
            if cur.rowcount > 0:
                log.info(f"  [PURGED] {row['key']}: deleted {cur.rowcount} outlier rows > AED {cutoff:,.2f} (min=AED {min_p:,.2f}, max=AED {max_p:,.2f})")
                deleted += cur.rowcount
        self.db.commit()
        return deleted


# --------------------------------------------------------------------------- #
# Candidate Filter
# --------------------------------------------------------------------------- #
def reject_reason_mega(d: Deal, cfg: Config) -> str:
    if d.price is None:
        return "no_price"
    if d.price < cfg.min_price_aed:
        return "below_min_price"
    if d.in_stock is False:
        return "out_of_stock"
    if is_junk_item(d.title):
        return "junk"
    if "acceptable" in d.condition.lower():
        return "acceptable_cond"
    if cfg.amazon_only and d.kind != "warehouse" and d.sold_by_amazon is False:
        return "not_amazon_seller"
    if d.rating is not None and d.rating < 3.8 and (d.reviews_count or 0) >= 8:
        return "low_rating"
    if d.is_db_plunge:
        return ""
    if (d.variant_drop_pct or 0) >= 60.0:
        return ""
    if d.kind == "warehouse" and (d.savings_pct or d.discount_pct or 0) >= 50.0 and d.price >= 100:
        return ""
    eff_pct = d.savings_pct or d.discount_pct or 0.0
    if eff_pct < cfg.min_discount_pct:
        return f"disc_below_{cfg.min_discount_pct:g}"
    return ""


def should_review_mega(prev, d: Deal, now: float, cfg: Config) -> bool:
    if prev is None:
        return True
    curr_p = d.effective_price if d.effective_price is not None else d.price
    if prev["last_alert_ts"] is not None and prev["last_alert_price"] is not None:
        ap = prev["last_alert_price"]
        return bool(curr_p and curr_p <= ap * (1 - cfg.redrop_pct / 100))
    if prev["last_review_ts"] is not None:
        rp = prev["last_review_price"]
        if curr_p and rp and curr_p <= rp * (1 - cfg.redrop_pct / 100):
            return True
        if (now - prev["last_review_ts"]) / 3600 < cfg.review_ttl_hours:
            return False
    return True


def mega_priority(d: Deal) -> float:
    score = (d.savings_pct or d.discount_pct or 0.0) * 1.5
    if d.is_db_plunge:
        score += 400
    if has_reputable_brand(d.title):
        score += 60
    if d.sold_by_amazon is True:
        score += 40
    if (d.savings_aed or 0) >= 500:
        score += 50
    elif (d.savings_aed or 0) >= 200:
        score += 25
    if (d.rating or 0) >= 4.2 and (d.reviews_count or 0) >= 20:
        score += 30
    if d.is_all_time_low:
        score += 35
    return score


# --------------------------------------------------------------------------- #
# Hybrid UAE Market Verifier (Local DBs + Optional Live Search Grounding)
# --------------------------------------------------------------------------- #
_STOPWORDS = frozenset({"the", "and", "for", "with", "from", "new", "original", "uae", "black", "white", "men", "women"})


def _tokens(s: str) -> set[str]:
    return {t for t in re.findall(r"[a-z0-9\u0600-\u06ff]{2,}", clean_text(s).lower().translate(_AR_DIGITS)) if t not in _STOPWORDS}


def _extract_json_obj(text: str | None) -> dict | None:
    if not text:
        return None
    s = re.sub(r"```(?:json)?", "", text, flags=re.I).replace("```", "").strip()
    dec = json.JSONDecoder()
    for i, ch in enumerate(s):
        if ch == "{":
            try:
                obj, _ = dec.raw_decode(s[i:])
                if isinstance(obj, dict):
                    return obj
            except ValueError:
                continue
    return None


def load_local_competitors(exclude_db: str, now: float) -> list[dict]:
    excluded = {
        os.path.abspath(exclude_db),
        os.path.abspath("deals.db"),
        os.path.abspath("deals_now.db"),
        os.path.abspath("deals_eg.db"),
        os.path.abspath("deals_under50.db"),
    }
    entries: list[dict] = []
    cutoff = now - 14 * 86400
    for db_file in sorted(glob.glob("*.db")):
        abs_p = os.path.abspath(db_file)
        if abs_p in excluded:
            continue
        low = os.path.basename(db_file).lower()
        if "eg" in low or "amazon" in low:
            continue
        store_lbl = "نون الإمارات" if "noon" in low else ("كارفور الإمارات" if "carrefour" in low else os.path.basename(db_file))
        conn = None
        try:
            conn = sqlite3.connect(f"file:{abs_p}?mode=ro", uri=True, timeout=3)
            conn.row_factory = sqlite3.Row
            tables = {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "products" in tables and "prices" in tables:
                rows = conn.execute(
                    """SELECT p.title, pr.price FROM products p
                       JOIN (SELECT key, price, MAX(ts) FROM prices WHERE ts>=? GROUP BY key) pr ON pr.key=p.key
                       WHERE p.title IS NOT NULL AND pr.price > 0 LIMIT 4000""",
                    (cutoff,),
                ).fetchall()
                for r in rows:
                    t = clean_text(r["title"])
                    toks = _tokens(t)
                    if len(toks) >= 2:
                        entries.append({"store": store_lbl, "title": t[:130], "price": float(r["price"]), "tokens": toks})
        except Exception:
            pass
        finally:
            if conn:
                conn.close()
    if entries:
        log.info(f"Loaded {len(entries)} local competitor entries from sibling repo DBs.")
    return entries


class MarketVerifier:
    def __init__(self, cfg: Config, store: Store, local_index: list[dict], client):
        self.cfg = cfg
        self.store = store
        self.local_index = local_index
        self.client = client
        self.model = cfg.market_check_model or cfg.gemini_model
        self.live_calls = 0
        self.rejected_fake = 0
        self.disabled = not cfg.live_market_check

    def _apply(self, d: Deal, store_name: str, m_price: float, note: str) -> None:
        amz_p = d.effective_price if d.effective_price is not None else d.price
        if not amz_p or amz_p <= 0 or m_price <= 0:
            return
        if m_price < amz_p * 0.30 or m_price > amz_p * 8.0:
            return
        diff_aed = round(m_price - amz_p, 2)
        diff_pct = round((diff_aed / m_price) * 100, 1)
        d.market_store = store_name or "سوق الإمارات"
        d.market_price = round(m_price, 2)
        d.market_diff_aed = diff_aed
        d.market_diff_pct = diff_pct
        d.market_note = clean_text(note)[:90]
        if diff_pct < self.cfg.min_market_beat_pct:
            d.market_rejected = True
            self.rejected_fake += 1

    def verify(self, d: Deal, now: float) -> None:
        amz_p = d.effective_price if d.effective_price is not None else d.price
        if not amz_p:
            return
        cached = self.store.market_cache_get(d.key, now, ttl_hours=self.cfg.market_cache_hours)
        if cached is not None:
            if cached["confidence"] == "high" and cached["market_price"]:
                self._apply(d, cached["store_name"] or "", float(cached["market_price"]), cached["note"] or "")
            return
        if self.disabled or self.live_calls >= self.cfg.max_market_checks:
            return

        hints = []
        qt = _tokens(d.title)
        if self.local_index and len(qt) >= 2:
            scored = []
            for it in self.local_index:
                ov = len(qt & it["tokens"])
                if ov >= 3 and ov / min(len(qt), len(it["tokens"])) >= 0.45:
                    scored.append((ov, it))
            scored.sort(key=lambda x: -x[0])
            hints = [{"store": x[1]["store"], "title": x[1]["title"], "price_aed": x[1]["price"]} for x in scored[:3]]

        hint_txt = ("\nLocal UAE DB hints:\n" + json.dumps(hints, ensure_ascii=False)) if hints else ""
        prompt = f"""Find the REAL current UAE retail price in AED for this EXACT product on Noon UAE, Carrefour UAE, Sharaf DG, Jumbo, or brand UAE website.

Product: {d.title}
Amazon.ae Price: AED {amz_p:,.2f} (Was AED {d.price_before or d.old_price or 0:,.2f}){hint_txt}

STRICT RULES:
1. Match EXACT brand, model, storage/size, and pack count.
2. Return ONLY a real UAE retail price in AED.
3. If no confident exact match is found in UAE stores, set "found": false.

Respond ONLY with JSON:
{{"found": true/false, "store": "نون الإمارات"|"كارفور الإمارات"|"شرف دي جي"|"جامبو"|"لولو الإمارات"|"سوق الإمارات", "price_aed": 0.0, "confidence": "high"|"medium"|"low", "note": "ملاحظة عربية قصيرة"}}"""

        try:
            self.live_calls += 1
            resp = self.client.models.generate_content(
                model=self.model,
                contents=prompt,
                config=types.GenerateContentConfig(tools=[types.Tool(google_search=types.GoogleSearch())], temperature=0.1),
            )
            data = _extract_json_obj(getattr(resp, "text", None))
            if data and data.get("found") and str(data.get("confidence", "")).lower() == "high":
                mp = parse_price(data.get("price_aed"))
                st = clean_text(str(data.get("store") or "سوق الإمارات"))[:40]
                nt = clean_text(str(data.get("note") or ""))[:90]
                if mp and mp > 0:
                    self._apply(d, st, mp, nt)
                    self.store.market_cache_set(d.key, now, st, mp if d.market_price else None, "high" if d.market_price else "low", nt)
                else:
                    self.store.market_cache_set(d.key, now, "", None, "none", "")
            else:
                self.store.market_cache_set(d.key, now, "", None, "none", "")
            time.sleep(0.45)
        except Exception as e:
            err_short = str(e).splitlines()[0][:140]
            log.warning(f"Live market check skipped for {d.key}: {err_short}")
            if any(k in str(e).lower() for k in ("not supported", "quota", "429", "403", "invalid_argument")):
                log.warning("Disabling live Search Grounding for the rest of this run (quota/plan limit).")
                self.disabled = True


# --------------------------------------------------------------------------- #
# Scraping with Expanded Sidebar Discount Discovery + Diagnostic Logging
# --------------------------------------------------------------------------- #
CARD_SELECTOR = (
    '[data-testid="product-card"], '
    '[data-testid="deal-card"], '
    'div[data-deal-id], '
    '[data-component-type="s-search-result"], '
    '.octopus-pc-item, '
    'div[data-asin]:not([data-asin=""])'
)

JS_EXTRACT_DISCOUNT_LINKS = r"""
() => {
  const out = [];
  const seen = new Set();
  const sample = [];
  const containers = document.querySelectorAll('#s-refinements a, #leftNav a, aside a, div[data-csa-c-content-id*="refinement"] a, a[href*="pct-off"], a[href*="percentOff"], a[href*="p_n_pct"]');
  for (const a of containers) {
    const href = a.getAttribute('href') || '';
    if (!href || href.includes('/dp/') || href.includes('javascript:')) continue;
    const rawTxt = (a.innerText || a.textContent || a.getAttribute('aria-label') || '').replace(/\s+/g, ' ').trim();
    if (sample.length < 15 && rawTxt.length >= 2 && rawTxt.length <= 50) {
      sample.push(`${rawTxt} => ${href.slice(0, 75)}`);
    }
    const isPct = /pct-off|percentOff|p_n_pct/i.test(href)
      || /\d{1,2}\s*%\s*(?:off|or\s+more)/i.test(rawTxt)
      || /(?:خصم\s*\d{1,2}\s*%|%\s*أو\s*أكثر)/.test(rawTxt);
    if (!isPct) continue;
    const m = rawTxt.match(/(\d{1,2})\s*%/);
    const pct = m ? parseInt(m[1], 10) : 0;
    if (pct < 25 || pct > 95) continue;
    if (!seen.has(href)) {
      seen.add(href);
      out.push({ href, text: rawTxt.slice(0, 60), pct });
    }
  }
  return { links: out, sample, hasRefinements: Boolean(document.querySelector('#s-refinements, #leftNav')) };
}
"""

JS_EXTRACT = r"""
els => els.map(e => {
  const h2 = e.querySelector('h2');
  const h2Link = h2 ? (h2.querySelector('a') || h2.closest('a')) : null;
  const a = h2Link || e.querySelector('a[data-testid="product-card-link"], a[href*="/dp/"], a[href*="/gp/product/"]');
  const rangeEls = Array.from(e.querySelectorAll('.a-price-range .a-price .a-offscreen'));
  const priceEl =
    rangeEls[0] ||
    e.querySelector('.a-price:not(.a-text-price) .a-offscreen') ||
    e.querySelector('.p13n-sc-price, [class*="p13n-sc-price"]');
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
  const reviewsEl = e.querySelector('a[href*="#customerReviews"] span, span.s-underline-text, a[href*="/product-reviews/"] span.a-size-small');
  const couponEl = e.querySelector('.s-coupon-unclipped, .s-coupon-highlight-color, span.couponLabelText, label[id^="couponText"]');
  const isSponsored = Boolean(e.classList.contains('AdHolder') || e.querySelector('.puis-sponsored-label-text, [data-component-type="sp-sponsored-result"]'));
  return {
    asin: e.getAttribute('data-asin') || '',
    href: a ? a.getAttribute('href') : null,
    title_full: fullTitleEl ? (fullTitleEl.textContent || fullTitleEl.innerText || '') : '',
    link_title: a ? (a.getAttribute('title') || a.getAttribute('aria-label') || '') : '',
    img_alt: img ? (img.getAttribute('alt') || '') : '',
    price: priceEl ? priceEl.textContent : '',
    old_price: oldEl ? oldEl.textContent : '',
    rating: ratingEl ? ratingEl.textContent : '',
    reviews: reviewsEl ? reviewsEl.textContent : '',
    coupon: couponEl ? (couponEl.innerText || couponEl.textContent || '') : '',
    is_sponsored: isSponsored,
    text: (e.innerText || '').slice(0, 900),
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
  const bankRegex = /amazon\s*card|\bila\b|bank|card|mastercard|visa|adcb|enbd|emirates|fab|mashreq|dib|hsbc|tabby|tamara|بنك|بطاق|ماستركارد|فيزا/i;
  let bankPromo = '';
  for (const sel of ['#itembox-InstantBankDiscount', '#ibd_feature_div', '#sopp_feature_div', '#promoPriceBlockMessage_feature_div']) {
    const b = txt(sel);
    if (b && b.length >= 6 && bankRegex.test(b)) { bankPromo = b.slice(0, 200); break; }
  }
  const price =
    txt('#corePriceDisplay_desktop_feature_div .priceToPay .a-offscreen') ||
    txt('#corePrice_feature_div .priceToPay .a-offscreen') ||
    txt('#corePriceDisplay_desktop_feature_div .a-price:not(.a-text-price) .a-offscreen') ||
    txt('#price_inside_buybox');
  const oldPrice =
    txt('#corePriceDisplay_desktop_feature_div .basisPrice .a-offscreen') ||
    txt('#corePrice_feature_div .a-price.a-text-price .a-offscreen');

  const variants = [];
  const seenVar = new Set();
  const pRe = /(?:AED|Dhs?\.?|د\.إ\.?|درهم)[ \t]*(\d[\d,]*(?:\.\d+)?)|(\d[\d,]*(?:\.\d+)?)[ \t]*(?:AED|Dhs?\b|درهم)/i;
  document.querySelectorAll('#inline-twister-row-size_name li, #variation_size_name li, li[id^="size_name_"], .swatchAvailable, .swatchSelect').forEach(li => {
    const cls = (li.className || '').toLowerCase();
    if (cls.includes('unavailable') || li.getAttribute('aria-disabled') === 'true') return;
    const rawTxt = (li.innerText || '').trim();
    if (!rawTxt || /currently unavailable|out of stock|غير متوفر/i.test(rawTxt)) return;
    const pm = rawTxt.match(pRe);
    if (!pm) return;
    const pStr = pm[1] || pm[2];
    const lines = rawTxt.split(/\n+/).map(s => s.trim()).filter(Boolean);
    const label = (lines.find(l => !pRe.test(l)) || lines[0] || '').slice(0, 40);
    if (!label) return;
    const dpUrl = li.getAttribute('data-dp-url') || '';
    const urlM = dpUrl.match(/\/dp\/([A-Z0-9]{10})/i);
    const csa = li.getAttribute('data-csa-c-item-id') || li.getAttribute('data-defaultasin') || '';
    const vAsin = /^[A-Z0-9]{10}$/i.test(csa) ? csa.toUpperCase() : (urlM ? urlM[1].toUpperCase() : '');
    const k = `${label}|${pStr}`;
    if (!seenVar.has(k)) { seenVar.add(k); variants.push({ label, price: pStr, asin: vAsin }); }
  });
  return { title, seller, shippedBy, outOfStock, ratingText, reviewsText, coupon, bankPromo, price, oldPrice, variants };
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


def find_next_page(page, next_num: int) -> str | None:
    try:
        href = page.evaluate(
            r"""(n) => {
              const s = String(n);
              for (const a of document.querySelectorAll('.s-pagination-strip a.s-pagination-item')) {
                if (!a.classList.contains('s-pagination-disabled') && (a.textContent || '').trim() === s) return a.getAttribute('href');
              }
              const nxt = document.querySelector('a.s-pagination-next:not(.s-pagination-disabled)');
              return nxt ? nxt.getAttribute('href') : null;
            }""",
            next_num,
        )
        return urljoin(BASE_URL, href) if href else None
    except Exception:
        return None


def pick_best_discount_link(links: list[dict], target_kind: str) -> dict | None:
    if not links:
        return None
    links_sorted = sorted(links, key=lambda x: -int(x.get("pct") or 0))
    if target_kind == "warehouse":
        good = [x for x in links_sorted if int(x.get("pct") or 0) >= 50]
        return good[0] if good else links_sorted[0]
    preferred = [x for x in links_sorted if 50 <= int(x.get("pct") or 0) <= 90]
    return preferred[0] if preferred else links_sorted[0]


def fetch_target(page, target: Target, cfg: Config, debug_sidebar: bool = False) -> list[dict] | None:
    all_rows: dict[str, dict] = {}
    url = target.url
    is_inf = target.kind in ("deals", "outlet")
    applied_filter_label = ""

    if target.apply_discount_filter:
        try:
            resp = page.goto(url, timeout=35_000, wait_until="domcontentloaded")
            if resp and resp.status >= 400:
                log.warning(f"{target.name}: HTTP {resp.status}")
                return None
            if is_blocked(page):
                log.warning(f"{target.name}: blocked/captcha")
                return None
            try:
                page.wait_for_selector('#s-refinements, #leftNav, a[href*="pct-off"]', timeout=10_000)
            except PWTimeout:
                pass
            page.wait_for_timeout(800)
            info = page.evaluate(JS_EXTRACT_DISCOUNT_LINKS)
            disc_links = info.get("links") or []
            chosen = pick_best_discount_link(disc_links, target.kind)
            if chosen:
                url = urljoin(BASE_URL, chosen["href"])
                applied_filter_label = f"{chosen['text']} ({chosen['pct']}%)"
            else:
                log.info(f"  [NO_SIDEBAR_FILTER] {target.name} (has_sidebar={info.get('hasRefinements')}, links=0)")
                if debug_sidebar and info.get("sample"):
                    log.info(f"  [SIDEBAR_DEBUG] Sample links on {target.name}: {info['sample'][:12]}")
        except Exception as e:
            log.warning(f"{target.name} sidebar check failed: {e}")

    for pnum in range(1, target.max_pages + 1):
        ok = False
        for attempt in range(1, cfg.page_retries + 1):
            try:
                need_goto = (pnum > 1) or (not target.apply_discount_filter) or bool(applied_filter_label)
                if need_goto:
                    suffix = f" [filter: {applied_filter_label}]" if (pnum == 1 and applied_filter_label) else ""
                    log.info(f"Scanning {target.name} (p{pnum}/{target.max_pages}){suffix}")
                    resp = page.goto(url, timeout=35_000, wait_until="domcontentloaded")
                    if resp and resp.status >= 400:
                        raise ScrapeError(f"HTTP {resp.status}")
                    if is_blocked(page):
                        raise ScrapeError("captcha/block")
                else:
                    log.info(f"Scanning {target.name} (p1/{target.max_pages}) [unfiltered fallback]")

                try:
                    page.wait_for_selector(CARD_SELECTOR, timeout=14_000)
                except PWTimeout:
                    return list(all_rows.values())

                rounds = 35 if is_inf else 7
                stale = 0
                seen_page: dict[str, dict] = {}
                for r_idx in range(rounds):
                    batch = page.locator(CARD_SELECTOR).evaluate_all(JS_EXTRACT)
                    added = 0
                    for row in batch:
                        if not is_inf and row.get("is_sponsored"):
                            continue
                        k = (row.get("asin") or "").strip() or (row.get("href") or "").split("?")[0]
                        if k and k not in seen_page:
                            seen_page[k] = row
                            added += 1
                    if len(seen_page) >= (180 if is_inf else cfg.max_per_page):
                        break
                    stale = stale + 1 if added == 0 else 0
                    if r_idx > 0 and stale >= (4 if is_inf else 2):
                        break
                    page.mouse.wheel(0, 1200 if is_inf else 2000)
                    page.wait_for_timeout(random.randint(600, 950) if is_inf else random.randint(350, 550))

                for k, row in seen_page.items():
                    all_rows.setdefault(k, row)
                ok = True
                break
            except Exception as e:
                log.warning(f"{target.name} p{pnum} failed: {e}")
                if attempt < cfg.page_retries:
                    time.sleep(random.uniform(2, 4))
        if not ok:
            return list(all_rows.values()) if all_rows else None
        if pnum < target.max_pages:
            nxt = find_next_page(page, pnum + 1)
            if not nxt:
                break
            url = nxt
            time.sleep(random.uniform(0.8, 1.6))

    return list(all_rows.values())


def enrich_deal(page, d: Deal, snap: dict | None, cfg: Config, now: float) -> str:
    if d.enriched:
        return "ok"
    is_resale = d.kind == "warehouse"
    try:
        resp = page.goto(d.url, timeout=20_000, wait_until="domcontentloaded")
        if resp and resp.status >= 400:
            return "skipped"
        if is_blocked(page):
            return "blocked"
        info = page.evaluate(JS_EXTRACT_DETAILS)

        rt = clean_text(info.get("title"))
        if rt and not is_noise_title(rt):
            d.title = rt[:160]

        r = parse_rating(info.get("ratingText"))
        rv = parse_int(info.get("reviewsText"))
        if r is not None:
            d.rating = r
        if rv is not None:
            d.reviews_count = rv

        # Keep warehouse used price/seller/condition instead of overwriting with new buybox
        if is_resale:
            if snap:
                apply_snapshot_stats(d, snap, cfg, now)
            else:
                recompute_savings(d)
            d.enriched = True
            return "ok"

        d.in_stock = not bool(info.get("outOfStock"))
        seller = clean_text(info.get("seller"))
        shipped = clean_text(info.get("shippedBy"))
        if seller:
            d.seller_name = seller[:80]
            d.sold_by_amazon = is_amazon_seller_name(seller)
        if shipped:
            d.shipped_by = shipped[:60]

        p_new = parse_price(info.get("price"))
        p_old = parse_price(info.get("oldPrice"))
        if rt or p_new:
            d.coupon = ""
            rc = clean_coupon(info.get("coupon") or "")
            rb = clean_coupon(info.get("bankPromo") or "")
            if rc:
                if is_bank_promo(rc):
                    rb = rb or rc
                elif not is_installment_or_cashback(rc):
                    d.coupon = rc
            if rb and is_bank_promo(rb):
                d.bank_promo = rb

        if p_new and p_new > 0:
            d.price = p_new
        if p_old and d.price and p_old > d.price:
            d.old_price = p_old
            d.discount_pct = round((1 - d.price / p_old) * 100, 1)
        elif d.old_price and d.price and d.old_price <= d.price:
            d.old_price = None
            d.discount_pct = None

        # Record cheapest variant separately without polluting parent ASIN price/URL
        parsed_v = []
        for rv_item in info.get("variants") or []:
            vp = parse_price(rv_item.get("price"))
            vl = clean_text(rv_item.get("label"))
            va = (rv_item.get("asin") or "").strip().upper()
            if vp and vl:
                parsed_v.append({"label": vl, "price": vp, "asin": va if ASIN_ONLY_RE.fullmatch(va) else ""})
        if len(parsed_v) >= 2:
            ch = min(parsed_v, key=lambda x: x["price"])
            others = [v["price"] for v in parsed_v if v is not ch]
            med_o = round(statistics.median(others), 2)
            if med_o > ch["price"] * 1.25:
                d.cheapest_variant = ch["label"]
                d.variant_price = ch["price"]
                d.variant_sibling_price = med_o
                d.variant_drop_pct = round((1 - ch["price"] / med_o) * 100, 1)
                base_asin = d.key.split(":")[0]
                if ch["asin"] and ch["asin"] != base_asin:
                    d.variant_url = f"{BASE_URL}/dp/{ch['asin']}"

        if snap:
            apply_snapshot_stats(d, snap, cfg, now)
        else:
            recompute_savings(d)
        d.enriched = True
        return "ok"
    except Exception:
        return "skipped"


# --------------------------------------------------------------------------- #
# Skeptic AI Auditor with Model Fallback Chain + Smaller Batches
# --------------------------------------------------------------------------- #
def skeptic_ai_audit(client, cfg: Config, deals: list[Deal]) -> tuple[dict[int, SkepticVerdict], set[int]]:
    system_prompt = f"""You are a sharp, fair, skeptical UAE market reseller auditing heavily discounted Amazon.ae listings.
Return ONE verdict object for EVERY input item (never omit any id!).

For EACH item:
1. First estimate `real_market_est_aed`: the normal everyday UAE street/mall/Noon/Amazon.ae price (IGNORE `claimed_was_aed` if it looks inflated).
2. Set `is_fake_was_price = true` if `claimed_was_aed` is noticeably inflated above normal UAE prices (note: a genuine brand deal can STILL be a great buy even if `claimed_was_aed` is exaggerated!).
3. Score 1-10 strictly on how good `price_aed` (or `price_after_coupon_aed`) is compared to `real_market_est_aed`:
   - 9-10: Rare steal / pricing error / well-known global brand (e.g. Allbirds, Levi's, Sony, Dyson, Bosch, Nike) far below its real UAE price.
   - 8: Strong genuine steal (~35-65% below real UAE retail) on a real, desirable brand or verified DB plunge.
   - 7: Solid, genuinely cheap buy clearly beating real UAE retail (~35%+ cheaper) that a smart shopper would gladly buy.
   - 1-6: Ordinary retail price disguised as a massive discount, cheap unknown drop-shipped filler, or weird niche spare part.

Rules:
- Judge strictly on REAL Amazon price (`price_aed` / `price_after_coupon_aed`), NEVER bank promos.
- Write `reason` in crisp Arabic (max 110 chars) comparing real UAE market value vs current price."""

    model_chain = [cfg.gemini_model] + [m for m in cfg.fallback_models if m != cfg.gemini_model]
    for i, d in enumerate(deals):
        d.id = i
    approved: dict[int, SkepticVerdict] = {}
    reviewed_ids: set[int] = set()
    all_verdicts: list[tuple[Deal, SkepticVerdict, str]] = []
    batch_size = max(5, cfg.ai_batch_size)

    for start in range(0, len(deals), batch_size):
        batch = deals[start : start + batch_size]
        payload = json.dumps(
            [
                {
                    k: v
                    for k, v in {
                        "id": d.id,
                        "section": d.source,
                        "title": d.title[:140],
                        "price_aed": d.price,
                        "price_after_coupon_aed": d.effective_price if d.coupon_savings_aed else None,
                        "claimed_was_aed": d.price_before,
                        "claimed_discount_pct": d.savings_pct,
                        "seller": d.seller_name or None,
                        "sold_by_amazon": d.sold_by_amazon,
                        "rating": d.rating,
                        "reviews": d.reviews_count,
                        "db_last_price_aed": d.last_price,
                        "db_drop_pct": d.instant_drop_pct,
                        "db_30d_median_aed": d.hist_median,
                        "cheapest_variant": d.cheapest_variant or None,
                        "cheapest_variant_price_aed": d.variant_price if d.cheapest_variant else None,
                        "other_sizes_aed": d.variant_sibling_price,
                        "condition": d.condition or None,
                    }.items()
                    if v is not None
                }
                for d in batch
            ],
            ensure_ascii=False,
        )
        config = types.GenerateContentConfig(
            system_instruction=system_prompt,
            response_mime_type="application/json",
            response_schema=list[SkepticVerdict],
            temperature=0.2,
        )

        batch_done = False
        for model_name in model_chain:
            if batch_done:
                break
            for attempt in range(1, 3):
                try:
                    resp = client.models.generate_content(model=model_name, contents=payload, config=config)
                    parsed = getattr(resp, "parsed", None)
                    if parsed is None:
                        raw_text = getattr(resp, "text", None) or ""
                        if not raw_text.strip():
                            raise ValueError("empty response from Gemini")
                        parsed = [SkepticVerdict(**x) for x in json.loads(raw_text)]
                    valid_ids = {d.id for d in batch}
                    by_id = {d.id: d for d in batch}
                    for v in parsed:
                        if v.id not in valid_ids:
                            continue
                        reviewed_ids.add(v.id)
                        d = by_id[v.id]
                        fp = d.effective_price if d.effective_price is not None else (d.price or 0.0)
                        beats_real_est = (v.real_market_est_aed > 0 and fp <= v.real_market_est_aed * cfg.hard_max_market_ratio)

                        if v.score < cfg.min_ai_score:
                            status = "LOW_SCORE"
                        elif d.is_db_plunge:
                            status = "APPROVED_PLUNGE"
                            approved[v.id] = v
                        elif beats_real_est:
                            status = "APPROVED_INFLATED_WAS" if v.is_fake_was_price else "APPROVED"
                            approved[v.id] = v
                        elif v.is_fake_was_price:
                            status = "FAKE_WAS"
                        else:
                            status = "RATIO_REJECT"
                        all_verdicts.append((d, v, status))
                    if model_name != cfg.gemini_model:
                        log.info(f"Skeptic AI succeeded using fallback model: {model_name}")
                    batch_done = True
                    break
                except Exception as e:
                    err_s = str(e)
                    err_short = err_s.splitlines()[0][:140]
                    log.warning(f"Skeptic AI ({model_name}, attempt {attempt}/2) failed: {err_short}")
                    low_err = err_s.lower()
                    if any(k in low_err for k in ("404", "not found", "permission", "invalid_argument")):
                        break
                    if attempt < 2:
                        time.sleep(3.5 * attempt + random.uniform(0.5, 1.5))

    all_verdicts.sort(key=lambda x: (-x[1].score, x[2]))
    log.info(f"AI Audit breakdown ({len(all_verdicts)} verdicts / {len(reviewed_ids)} reviewed of {len(deals)} candidates):")
    for d, v, status in all_verdicts[:30]:
        fp = d.effective_price if d.effective_price is not None else (d.price or 0.0)
        log.info(
            f"  [{status}] {d.key} | {v.score}/10 | fake_was={v.is_fake_was_price} | "
            f"AED {fp:,.2f} (was {d.price_before or 0:,.2f}, est {v.real_market_est_aed:,.0f}) | "
            f"{d.title[:55]} | {v.reason}"
        )

    return approved, reviewed_ids


# --------------------------------------------------------------------------- #
# Telegram Formatting & Sender
# --------------------------------------------------------------------------- #
def format_mega_message(d: Deal, v: SkepticVerdict | None, cfg: Config, now: float) -> str:
    esc = html.escape
    final_p = d.effective_price if d.effective_price is not None else (d.price or 0.0)
    pct_show = d.savings_pct or d.discount_pct or d.instant_drop_pct or 0

    if d.is_db_plunge:
        header = f"🚨🚨 <b>انهيار سعري فوري (غلطة تسعير)</b>\n📍 {esc(d.source)}"
    else:
        header = f"💣🔥 <b>قناص الخصومات الضخمة ({pct_show:g}%)</b>\n📍 {esc(d.source)}"

    lines = [header, "", f"📦 <b>{esc(d.title)}</b>"]

    if d.price_before and final_p and d.price_before > final_p:
        lbl = "سعر أمازون بعد الكوبون" if d.coupon_savings_aed else "سعر أمازون الحالي"
        lines.append(f"💵 السعر قبل (المعلن): <s>AED {d.price_before:,.2f}</s>")
        lines.append(f"💰 {lbl}: <b>AED {final_p:,.2f}</b>")
        if d.savings_aed and d.savings_pct:
            lines.append(f"💸 التوفير المعلن: <b>{d.savings_pct:g}%</b> (AED {d.savings_aed:,.2f})")
    else:
        lines.append(f"💰 سعر أمازون الحالي: <b>AED {final_p:,.2f}</b>")

    if d.cheapest_variant and d.variant_sibling_price and d.variant_drop_pct:
        vp = d.variant_price if d.variant_price is not None else final_p
        v_line = (
            f"📏 المقاس الأرخص: <b>{esc(d.cheapest_variant)}</b> بسعر <b>AED {vp:,.2f}</b> "
            f"(أرخص بـ {d.variant_drop_pct:g}% من AED {d.variant_sibling_price:,.2f})"
        )
        if d.variant_url:
            v_link = with_affiliate(d.variant_url, cfg.affiliate_tag)
            v_line += f' — <a href="{esc(v_link, quote=True)}">رابط المقاس</a>'
        lines.append(v_line)

    if d.coupon:
        c_note = f"🎟️ كوبون أمازون: {esc(d.coupon)}"
        if d.coupon_savings_aed:
            c_note += f" (يوفّر AED {d.coupon_savings_aed:,.2f})"
        lines.append(c_note)

    if d.bank_promo:
        code_m = _BANK_CODE_RE.search(d.bank_promo)
        code_txt = f" | كود: <code>{esc(code_m.group(1))}</code>" if code_m else ""
        if d.bank_price_after and d.bank_savings_aed:
            lines.append(f"💳 لو متاح معك عرض <b>{esc(d.bank_label)}</b>: السعر هيكون <b>AED {d.bank_price_after:,.2f}</b>{code_txt}")

    if d.market_price and d.market_store and d.market_diff_aed and d.market_diff_pct:
        lines.append(
            f"⚖️ مقارنة بالسوق ({esc(d.market_store)}): AED {d.market_price:,.2f} ← "
            f"<b>أمازون أرخص بـ AED {d.market_diff_aed:,.2f} (-{d.market_diff_pct:g}%)</b> ✅"
        )
    elif v and v.real_market_est_aed > final_p:
        real_disc = round((1 - final_p / v.real_market_est_aed) * 100, 1)
        lines.append(f"🏷️ السعر السوقي الحقيقي التقديري: <b>~AED {v.real_market_est_aed:,.0f}</b> (توفير فعلي ~{real_disc:g}%)")

    if v and v.is_fake_was_price:
        lines.append("⚠️ ملاحظة: السعر المشطوب على أمازون مبالغ فيه — التقييم مبني على السعر السوقي الحقيقي.")

    if d.last_price and d.price and d.price < d.last_price:
        ago = format_time_ago(d.last_price_ts, now)
        lines.append(f"📊 مقارنة بآخر رصد ({ago}): كان AED {d.last_price:,.2f} ← <b>نزل {d.instant_drop_pct or 0:g}%</b>")
    if d.is_all_time_low:
        lines.append("🏆 <b>أقل سعر متسجل في قاعدتنا حتى الآن!</b>")

    if d.seller_name:
        ship = f" (الشحن: {esc(d.shipped_by)})" if (d.shipped_by and d.shipped_by.lower() != d.seller_name.lower()) else ""
        lines.append(f"🏪 البائع: <b>{esc(d.seller_name)}</b>{ship}")
    if d.rating:
        rev = f" ({d.reviews_count:,} تقييم)" if d.reviews_count else ""
        lines.append(f"⭐ التقييم: {d.rating:.1f}/5{rev}")
    if d.condition:
        lines.append(f"🔧 الحالة: {esc(d.condition)}")
    elif d.kind == "warehouse":
        lines.append("🔧 الحالة: مستعمل (اختر عرض Amazon Warehouse من خيارات الشراء)")

    if d.is_db_plunge and d.plunge_reason:
        lines.append(f"⚡ رصد فوري: <b>{esc(d.plunge_reason)}</b>")
    elif v:
        lines.append(f"🤖 ({v.score}/10): {esc(v.reason)}")

    link = with_affiliate(d.url, cfg.affiliate_tag)
    lines += ["", f'🛒 <a href="{esc(link, quote=True)}">⚡ الحق اللقطة فوراً على أمازون</a>']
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
                    time.sleep(min(int(r.json().get("parameters", {}).get("retry_after", 5)), 60))
                    continue
                if r.ok:
                    return True
                log.warning(f"Telegram {method} failed: HTTP {r.status_code} {r.text[:160]}")
                return False
            except requests.RequestException as e:
                log.warning(f"Telegram {method} network error (attempt {attempt}): {type(e).__name__}")
                time.sleep(2 * attempt)
        return False

    def send(self, d: Deal, v: SkepticVerdict | None, now: float) -> bool:
        text = format_mega_message(d, v, self.cfg, now)
        if self.cfg.dry_run:
            print("---- [dry-run] ----\n" + text + "\n")
            return True
        if d.image and len(text) <= 1000:
            if self._post("sendPhoto", {"chat_id": self.cfg.telegram_chat_id, "photo": d.image, "caption": text, "parse_mode": "HTML"}):
                return True
        return self._post("sendMessage", {"chat_id": self.cfg.telegram_chat_id, "text": text, "parse_mode": "HTML"})


# --------------------------------------------------------------------------- #
# Main Full-Site Orchestrator
# --------------------------------------------------------------------------- #
def run(cfg: Config, debug: bool = False) -> int:
    store = Store(cfg.db_path, read_only=cfg.dry_run)
    tg = Telegram(cfg)
    ai_client = genai.Client(api_key=cfg.gemini_api_key)
    start_now = time.time()
    local_comp = load_local_competitors(cfg.db_path, start_now)
    market_verifier = MarketVerifier(cfg, store, local_comp, ai_client)
    targets = build_full_site_targets()

    all_deals: list[Deal] = []
    candidates: list[Deal] = []
    snapshots: dict[str, dict] = {}
    handled_keys: set[str] = set()
    pre_drops: dict[str, int] = {}
    post_drops: dict[str, int] = {}
    outliers_ignored = 0
    sent_plunge = 0
    blocked_enrich = False

    try:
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
                    page.wait_for_timeout(1400)
                except Exception:
                    pass

                seen: set[str] = set()
                for idx, target in enumerate(targets):
                    if idx:
                        time.sleep(random.uniform(0.7, 1.3))
                    rows = fetch_target(page, target, cfg, debug_sidebar=(target.name == "1. الإلكترونيات"))
                    if not rows:
                        continue
                    sec_now = time.time()
                    dept_hits = 0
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
                        if d.skipped_outlier_price is not None:
                            outliers_ignored += 1
                            if outliers_ignored <= 15:
                                log.info(
                                    f"  [DB_OUTLIER_IGNORED] {d.key} | curr=AED {d.price or 0:,.2f} "
                                    f"vs bad_db=AED {d.skipped_outlier_price:,.2f} | {d.title[:50]}"
                                )
                        store.record_price(d, sec_now)

                        r_pre = reject_reason_mega(d, cfg)
                        if r_pre:
                            pre_drops[r_pre] = pre_drops.get(r_pre, 0) + 1
                            continue
                        if not should_review_mega(prev, d, sec_now, cfg):
                            pre_drops["db_locked"] = pre_drops.get("db_locked", 0) + 1
                            continue

                        dept_hits += 1
                        if d.is_db_plunge and sent_plunge < cfg.max_instant_plunges and not blocked_enrich:
                            st = enrich_deal(detail_page, d, snap, cfg, time.time())
                            if st == "blocked":
                                blocked_enrich = True
                            elif st == "ok" and d.is_db_plunge and not reject_reason_mega(d, cfg):
                                market_verifier.verify(d, time.time())
                                fp_show = d.effective_price if d.effective_price is not None else (d.price or 0.0)
                                if d.market_rejected:
                                    log.info(
                                        f"Market Shield KILLED plunge {d.key} "
                                        f"(Amazon AED {fp_show:.2f} vs {d.market_store} AED {d.market_price or 0:.2f})"
                                    )
                                    handled_keys.add(d.key)
                                    store.mark_reviewed(d.key, fp_show, time.time())
                                    store.commit()
                                    continue
                                if tg.send(d, None, time.time()):
                                    sent_plunge += 1
                                    handled_keys.add(d.key)
                                    log.info(
                                        f"INSTANT PLUNGE SENT -> {d.key} | AED {fp_show:,.2f} "
                                        f"(was {d.last_price or 0:,.2f}) | {d.title[:60]}"
                                    )
                                    store.mark_alerted(d.key, fp_show, time.time())
                                    store.commit()
                                    time.sleep(0.8)
                                    continue
                        candidates.append(d)
                    if dept_hits:
                        log.info(f"  -> {target.name}: {dept_hits} raw hits passed >={cfg.min_discount_pct:g}% / plunge filter")
                    store.commit()

                candidates = [d for d in candidates if d.key not in handled_keys]
                candidates.sort(key=mega_priority, reverse=True)
                to_enrich = candidates[: cfg.max_enrich_items]
                log.info(f"Pre-filter breakdown: {pre_drops} | db_outliers_ignored: {outliers_ignored}")
                log.info(f"Full-Site Scan complete -> total seen: {len(all_deals)} | candidates: {len(candidates)} (enriching {len(to_enrich)})")

                verified_pool: list[Deal] = []
                for d in to_enrich:
                    if not blocked_enrich:
                        st = enrich_deal(detail_page, d, snapshots.get(d.key), cfg, time.time())
                        if st == "blocked":
                            log.warning("Captcha hit during enrichment; stopping enrichment.")
                            blocked_enrich = True
                        else:
                            store.record_price(d, time.time())
                        time.sleep(random.uniform(0.45, 0.9))
                    r_post = reject_reason_mega(d, cfg)
                    if not r_post:
                        verified_pool.append(d)
                    else:
                        post_drops[r_post] = post_drops.get(r_post, 0) + 1
                        log.info(
                            f"  [ENRICH_DROP:{r_post}] {d.key} | AED {d.price or 0:,.2f} "
                            f"(was {d.old_price or 0:,.2f}, disc={d.discount_pct or 0:g}%) | {d.title[:55]}"
                        )
                store.commit()
                detail_page.close()
            finally:
                browser.close()

        now = time.time()
        if post_drops:
            log.info(f"Post-enrich drop summary: {post_drops}")

        verified_pool.sort(key=mega_priority, reverse=True)
        ai_pool = verified_pool[: cfg.max_ai_items]
        log.info(f"Post-enrichment genuine candidates for Skeptic AI: {len(ai_pool)} (of {len(verified_pool)})")
        if not ai_pool:
            log.info(f"Done: {sent_plunge} instant plunges, 0 verified mega deals sent.")
            return 0

        approved_map, reviewed_ids = skeptic_ai_audit(ai_client, cfg, ai_pool)
        approved = sorted(
            ((d, approved_map[d.id]) for d in ai_pool if d.id in approved_map),
            key=lambda dv: (-dv[1].score, -(dv[0].savings_pct or 0), -(dv[0].savings_aed or 0)),
        )
        approved_keys = {d.key for d, _ in approved}
        log.info(f"Skeptic AI approved {len(approved)} / {len(ai_pool)} (reviewed={len(reviewed_ids)}, min score {cfg.min_ai_score}/10)")

        sent_mega = 0
        rem_budget = max(0, cfg.max_alerts_per_run - sent_plunge)
        for d, v in approved:
            if sent_mega >= rem_budget:
                break
            market_verifier.verify(d, now)
            fp_show = d.effective_price if d.effective_price is not None else (d.price or 0.0)
            if d.market_rejected:
                log.info(
                    f"Market Shield KILLED deal {d.key} "
                    f"(Amazon AED {fp_show:.2f} vs {d.market_store} AED {d.market_price or 0:.2f})"
                )
                store.mark_reviewed(d.key, fp_show, now)
                continue
            if tg.send(d, v, now):
                sent_mega += 1
                handled_keys.add(d.key)
                log.info(f"MEGA DEAL SENT -> {d.key} | {v.score}/10 | AED {fp_show:,.2f} | {d.title[:60]}")
                store.mark_alerted(d.key, fp_show, now)
                store.commit()
            time.sleep(1.0)

        for d in ai_pool:
            if d.id in reviewed_ids and d.key not in handled_keys and (d.key not in approved_keys or d.market_rejected):
                store.mark_reviewed(d.key, d.effective_price or d.price, now)
        store.commit()

        log.info(f"Done: {sent_plunge} instant plunges, {sent_mega} verified mega deals sent | {market_verifier.rejected_fake} fake deals killed by Market Shield")
        return 0
    finally:
        store.commit()
        store.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Amazon.ae Full-Site Mega-Discount Sniper")
    ap.add_argument("--dry-run", action="store_true", help="print alerts without sending or writing DB")
    ap.add_argument("--debug", action="store_true")
    ap.add_argument("--clean-outliers", action="store_true", help="purge corrupted >8x price spikes from deals.db and exit")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.clean_outliers:
        db_path = os.environ.get("DB_PATH") or "deals.db"
        store = Store(db_path)
        removed = store.purge_corrupt_outliers(ratio_threshold=8.0)
        log.info(f"Outlier cleanup finished -> removed {removed} corrupted price rows from {db_path}.")
        store.close()
        return 0
    return run(Config.from_env(dry_run=args.dry_run), debug=args.debug)


if __name__ == "__main__":
    sys.exit(main())
