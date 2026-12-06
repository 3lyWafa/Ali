#!/usr/bin/env python3
"""
Amazon.ae Deal Hunter
=====================
Pipeline:
1. Scrape deal pages on Amazon.ae with Playwright (one JS call per page).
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

Notes:
- Keep the SQLite file (DB_PATH) between runs, otherwise history and de-duplication are lost
    (on GitHub Actions use actions/cache or commit it; on a server just keep the file).
- Exit code 2 means every page failed (usually blocked / CAPTCHA).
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
