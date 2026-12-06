#!/usr/bin/env python3
"""
Amazon.ae Deal Hunter
=====================
Pipeline:
1. Scrape deal pages on Amazon.ae with Playwright (collects while scrolling for virtualized grids).
2. Keep our own price history in SQLite (detects real drops, not just "was" prices).
3. Numeric pre-filter in Python (discount % and drop vs. 30-day median).
4. Gemini reviews only the survivors (structured output, answers by id).
5. Telegram alerts (HTML-escaped, with photo when available).

Usage:
    python amazon_deal_hunter.py              # normal run
    python amazon_deal_hunter.py --dry-run    # print alerts instead of sending; review/alert state is not updated
    python amazon_deal_hunter.py --debug      # save screenshot + HTML of pages that fail into ./debug

Required env vars: GEMINI_API_KEY, TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
Optional env vars: see Config.from_env()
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
    gemini_model: str = "gemini-3.5-flash-lite"
    min_discount: float = 20.0       # explicit discount % needed to become a candidate
    hist_drop_pct: float = 20.0      # drop vs. own 30-day median needed to become a candidate
    hist_min_samples: int = 5        # minimum price samples before the history signal is trusted
    redrop_pct: float = 10.0         # re-review an item if price fell this much since last review
    review_ttl_days: int = 5         # re-review rejected items after this many days
    min_ai_score: int = 7            # minimum Gemini score (1-10) to alert
    max_per_page: int = 50
    max_ai_items: int = 120          # cap on items sent to Gemini per run
    ai_batch_size: int = 40
    max_alerts_per_run: int = 15
    page_retries: int = 2
    headless: bool = True
    db_path: str = "deals.db"
    legacy_json: str = "sent_deals.json"   # old history file, imported once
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

        dry = dry_run or os.environ.get("DRY_RUN", "").lower() in ("1", "true", "yes")
        return cls(
            gemini_api_key=req("GEMINI_API_KEY"),
            telegram_token=os.environ.get("TELEGRAM_TOKEN", "") if dry else req("TELEGRAM_TOKEN"),
            telegram_chat_id=os.environ.get("TELEGRAM_CHAT_ID", "") if dry else req("TELEGRAM_CHAT_ID"),
            gemini_model=os.environ.get("GEMINI_MODEL") or "gemini-3.5-flash-lite",
            min_discount=num("MIN_DISCOUNT", 20.0),
            hist_drop_pct=num("HIST_DROP_PCT", 20.0),
            hist_min_samples=num("HIST_MIN_SAMPLES", 5, int),
            redrop_pct=num("REDROP_PCT", 10.0),
            review_ttl_days=num("REVIEW_TTL_DAYS", 5, int),
            min_ai_score=num("MIN_AI_SCORE", 7, int),
            max_per_page=num("MAX_PER_PAGE", 50, int),
            max_ai_items=num("MAX_AI_ITEMS", 120, int),
            ai_batch_size=num("AI_BATCH_SIZE", 40, int),
            max_alerts_per_run=num("MAX_ALERTS_PER_RUN", 15, int),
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
    kind: str  # deals | warehouse | bestsellers


TARGETS = [
    Target("عروض اليوم (Deals)", f"{BASE_URL}/gp/goldbox", "deals"),
    Target("أمازون ويرهاوس (Warehouse)", f"{BASE_URL}/s?i=warehouse-deals&s=review-rank", "warehouse"),
    Target("الأكثر مبيعاً - إلكترونيات", f"{BASE_URL}/gp/bestsellers/electronics", "bestsellers"),
    Target("الأكثر مبيعاً - سوبرماركت", f"{BASE_URL}/gp/bestsellers/grocery", "bestsellers"),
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
    hist_median: float | None = None
    hist_drop_pct: float | None = None
    id: int = -1


class Verdict(BaseModel):
    id: int
    score: int
    reason: str


class ScrapeError(Exception):
    pass


# --------------------------------------------------------------------------- #
# Parsing helpers (pure functions, easy to test)
# --------------------------------------------------------------------------- #
ASIN_RE = re.compile(r"/(?:dp|gp/product|gp/aw/d)/([A-Z0-9]{10})(?:[/?#]|$)")
ASIN_ONLY_RE = re.compile(r"[A-Z0-9]{10}")
_AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩٫٬", "0123456789.,")
_NUM_RE = re.compile(r"\d[\d,]*(?:\.\d+)?")
_TEXT_PRICE_RE = re.compile(
    r"(?:AED|Dhs?\.?|د\.إ\.?)\s*(?P<a>\d[\d,]*(?:\.\d+)?)"
    r"|(?P<b>\d[\d,]*(?:\.\d+)?)\s*(?:AED|Dhs?\b)",
    re.I,
)
_BADGE_RE = re.compile(r"(?:[-−–]\s*(\d{1,2})\s*%)|(?:(\d{1,2})\s*%\s*off)", re.I)
_COND_RE = re.compile(
    r"(Used\s*[-–]\s*(?:Like New|Very Good|Good|Acceptable)|Open[- ]box|Renewed|Refurbished|Pre-?owned)",
    re.I,
)
_CTRL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


def clean_text(s: str | None) -> str:
    s = _CTRL_RE.sub(" ", s or "")
    return re.sub(r"\s+", " ", s).strip()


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
            and not re.match(r"^(AED|Dhs?|[-−–]?\d)", line, re.I)
            and "sponsored" not in line.lower()
        ):
            return line
    return ""


def deal_key(url: str) -> str:
    m = ASIN_RE.search(url)
    if m:
