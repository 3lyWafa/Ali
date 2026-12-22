import html
import hashlib
import json
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timezone
from urllib.parse import urljoin, urlparse

import requests
from playwright.sync_api import sync_playwright

# =========================
# الإعدادات الأساسية
# =========================
TARGET_URL = os.getenv("DESERTRACKER_URL", "https://www.desertracker.com/")
DB_PATH = os.getenv("DB_PATH", "desertracker_deals.db")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

# True = إرسال تنبيه عند أي تغيير في السعر (هبوط أو ارتفاع)
# False = إرسال تنبيه عند الهبوط فقط
NOTIFY_ON_PRICE_INCREASE = os.getenv("NOTIFY_ON_PRICE_INCREASE", "true").lower() == "true"

# True = في أول تشغيل فقط (عندما تكون القاعدة فارغة) يتم حفظ العروض الحالية بصمت
# بدون إغراق تليجرام بـ 200+ رسالة دفعة واحدة، ثم إرسال كل جديد بعدها مباشرة
SEED_ON_FIRST_RUN = os.getenv("SEED_ON_FIRST_RUN", "false").lower() == "true"

# عدد مرات التمرير (Scroll) لتحميل المزيد من العروض في الصفحة
MAX_SCROLLS = int(os.getenv("MAX_SCROLLS", "12"))

# تفعيل وضع الفحص لطباعة روابط الـ API الخلفية إن وجدت
DEBUG_MODE = os.getenv("DEBUG_MODE", "false").lower() == "true"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("DeserTrackerHunter")


# =========================
# قاعدة البيانات SQLite
# =========================
def init_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS deals (
            product_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            store TEXT,
            current_price REAL NOT NULL,
            low_price REAL,
            high_price REAL,
            badge TEXT,
            url TEXT,
            image_url TEXT,
            first_seen TEXT NOT NULL,
            last_updated TEXT NOT NULL
        )
        """
    )
    conn.commit()
    return conn


def is_db_empty(conn: sqlite3.Connection) -> bool:
    cur = conn.execute("SELECT COUNT(*) AS cnt FROM deals")
    return cur.fetchone()["cnt"] == 0


def make_product_id(url: str, store: str, title: str) -> str:
    if url:
        parsed = urlparse(url)
        clean_path = f"{parsed.netloc}{parsed.path}".strip("/").lower()
        # استخدام الرابط كمعرّف إذا كان رابطاً خاصاً بالمنتج وليس الصفحة الرئيسية
        if parsed.path and parsed.path not in ("/", "/deals", "/uae"):
            return hashlib.sha256(clean_path.encode("utf-8")).hexdigest()[:20]

    base = f"{(store or '').strip().lower()}|{(title or '').strip().lower()}"
    return hashlib.sha256(base.encode("utf-8")).hexdigest()[:20]


# =========================
# إرسال رسائل تليجرام
# =========================
def send_telegram_alert(deal: dict, status: str, old_price: float | None = None) -> bool:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("بيانات تليجرام غير مضبوطة (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID).")
        return False

    title = html.escape(deal["title"])
    store = html.escape(deal["store"] or "UAE Store")
    badge = html.escape(deal["badge"] or "")
    price = deal["current_price"]
    low_p = deal.get("low_price")
    high_p = deal.get("high_price")
    url = deal.get("url") or TARGET_URL

    if status == "NEW":
        header = "🔥 <b>عرض جديد على DeserTracker</b>"
        price_line = f"💰 <b>السعر:</b> <code>{price:,.2f} AED</code>"
    else:
        diff = price - (old_price or price)
        pct = (abs(diff) / old_price * 100) if old_price else 0
        if diff < 0:
            header = f"📉 <b>انخفاض سعر إضافي (-{pct:.1f}%)</b>"
            arrow = f"🔻 نزل بمقدار <b>{abs(diff):,.2f} AED</b>"
        else:
            header = f"📈 <b>تغيير في السعر (+{pct:.1f}%)</b>"
            arrow = f"🔺 ارتفع بمقدار <b>{abs(diff):,.2f} AED</b>"
        price_line = (
            f"💰 <b>السعر الجديد:</b> <code>{price:,.2f} AED</code>\n"
            f"🏷️ <b>السعر السابق:</b> <s>{old_price:,.2f} AED</s>\n"
            f"{arrow}"
        )

    lines = [
        header,
        "",
        f"🏬 <b>المتجر/القسم:</b> {store}",
        f"📦 <b>المنتج:</b> {title}",
        price_line,
    ]

    if low_p is not None and high_p is not None:
        lines.append(f"📊 <b>النطاق السعري:</b> Low {low_p:,.2f} — High {high_p:,.2f} AED")
    if badge:
        lines.append(f"✨ <i>{badge}</i>")

    lines.append(f'\n🔗 <a href="{html.escape(url)}">فتح العرض مباشرة</a>')
    caption = "\n".join(lines)

    image_url = deal.get("image_url")
    for attempt in range(3):
        try:
            if image_url and image_url.startswith("http"):
                resp = requests.post(
                    f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendPhoto",
                    data={
                        "chat_id": TELEGRAM_CHAT_ID,
                        "photo": image_url,
                        "caption": caption,
                        "parse_mode": "HTML",
                    },
                    timeout=20,
                )
            else:
                resp = requests.post(
                    f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                    data={
                        "chat_id": TELEGRAM_CHAT_ID,
                        "text": caption,
                        "parse_mode": "HTML",
                        "disable_web_page_preview": False,
                    },
                    timeout=20,
                )

            if resp.status_code == 200:
                return True

            if resp.status_code == 429:
                retry_after = resp.json().get("parameters", {}).get("retry_after", 5)
                logger.warning(f"Telegram rate limit. Waiting {retry_after}s...")
                time.sleep(retry_after + 1)
                continue

            # لو فشل إرسال الصورة لأي سبب، أرسل كنص فقط
            if image_url:
                image_url = None
                continue

            logger.error(f"فشل إرسال تليجرام: {resp.status_code} - {resp.text}")
            return False

        except requests.RequestException as exc:
            logger.error(f"خطأ اتصال بتليجرام (محاولة {attempt + 1}): {exc}")
            time.sleep(3)

    return False


# =========================
# استخراج العروض من الصفحة
# =========================
JS_EXTRACT_DEALS = r"""
() => {
    const results = [];
    const seen = new Set();

    // نبحث عن البطاقات التي تحتوي على سعر بالدرهم وصورة منتج
    const candidates = Array.from(document.querySelectorAll('a, article, div[class*="card"], div[class*="deal"], li'));

    for (const el of candidates) {
        const text = (el.innerText || '').trim();
        if (!text || text.length < 20 || text.length > 700) continue;

        // استبعاد بانرات الكوبونات (مثل بانر نون)
        if (/cashback|copy the code|exclusive discount/i.test(text)) continue;

        // يجب أن يحتوي الكارت على سعر مثل 599.00 AED
        const priceMatch = text.match(/([\d,]+(?:\.\d{1,2})?)\s*AED/i);
        if (!priceMatch) continue;

        // يجب أن يحتوي الكارت على صورة منتج
        const img = el.querySelector('img');
        if (!img) continue;

        // تجنب العناصر الكبيرة التي تضم أكثر من كارت (وجود أكثر من 3 أسعار AED في نفس العنصر)
        const allPrices = text.match(/[\d,]+(?:\.\d{1,2})?\s*AED/gi) || [];
        if (allPrices.length > 2) continue;

        const lines = text
            .split('\n')
            .map(l => l.trim())
            .filter(Boolean);

        // تحديد سطر السعر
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
        const badgeLine = lines.find(l => /lowest|drop|off|save|deal/i.test(l) && !/AED/i.test(l)) || '';

        const anchor = el.tagName.toLowerCase() === 'a' ? el : el.querySelector('a[href]');
        const href = anchor ? anchor.getAttribute('href') : '';
        const imgSrc = img.getAttribute('src') || img.getAttribute('data-src') || '';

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


def parse_price(val: str | None) -> float | None:
    if not val:
        return None
    cleaned = re.sub(r"[^\d.]", "", str(val))
    try:
        return round(float(cleaned), 2)
    except ValueError:
        return None


def scrape_desertracker() -> list[dict]:
    deals = []
    api_urls_found = []

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        context = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
            viewport={"width": 1366, "height": 900},
            locale="en-AE",
        )
        page = context.new_page()

        if DEBUG_MODE:
            def on_response(response):
                ct = response.headers.get("content-type", "")
                if "application/json" in ct:
                    api_urls_found.append(response.url)
            page.on("response", on_response)

        logger.info(f"جاري فتح الموقع: {TARGET_URL}")
        page.goto(TARGET_URL, wait_until="networkidle", timeout=60000)
        page.wait_for_timeout(3000)

        # التمرير التدريجي لتحميل العروض الإضافية (Infinite Scroll أو Load More)
        last_height = 0
        for i in range(MAX_SCROLLS):
            # محاولة الضغط على زر "Load more" إن وجد
            load_more = page.locator("button:has-text('Load more'), button:has-text('Show more')")
            if load_more.count() > 0 and load_more.first.is_visible():
                try:
                    load_more.first.click()
                    page.wait_for_timeout(2000)
                except Exception:
                    pass

            page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            page.wait_for_timeout(1500)
            new_height = page.evaluate("document.body.scrollHeight")
            if new_height == last_height:
                break
            last_height = new_height

        raw_items = page.evaluate(JS_EXTRACT_DEALS)
        browser.close()

    if DEBUG_MODE and api_urls_found:
        logger.info("روابط JSON API التي تم رصدها:")
        for u in sorted(set(api_urls_found)):
            logger.info(f"  -> {u}")

    seen_ids = set()
    for item in raw_items:
        price = parse_price(item.get("price_str"))
        if price is None or price <= 0:
            continue

        full_url = urljoin(TARGET_URL, item["href"]) if item.get("href") else TARGET_URL
        full_img = urljoin(TARGET_URL, item["img_src"]) if item.get("img_src") else None

        product_id = make_product_id(full_url, item.get("store", ""), item.get("title", ""))
        if product_id in seen_ids:
            continue
        seen_ids.add(product_id)

        deals.append(
            {
                "product_id": product_id,
                "store": item.get("store", "").strip(),
                "title": item.get("title", "").strip(),
                "current_price": price,
                "low_price": parse_price(item.get("low_str")),
                "high_price": parse_price(item.get("high_str")),
                "badge": item.get("badge", "").strip(),
                "url": full_url,
                "image_url": full_img,
            }
        )

    logger.info(f"تم استخراج {len(deals)} عرض فريد من الصفحة.")
    return deals


# =========================
# المعالجة والمقارنة مع SQLite
# =========================
def process_deals():
    conn = init_db(DB_PATH)
    first_run_seed = SEED_ON_FIRST_RUN and is_db_empty(conn)
    if first_run_seed:
        logger.info("وضع التأسيس الأولي مفعل: سيتم حفظ العروض الحالية بدون إرسال تنبيهات.")

    deals = scrape_desertracker()
    now_iso = datetime.now(timezone.utc).isoformat()

    new_count = 0
    changed_count = 0
    skipped_count = 0

    for deal in deals:
        cur = conn.execute(
            "SELECT current_price FROM deals WHERE product_id = ?",
            (deal["product_id"],),
        )
        row = cur.fetchone()

        # 1) منتج جديد لم يُرسل من قبل
        if row is None:
            conn.execute(
                """
                INSERT INTO deals (
                    product_id, title, store, current_price, low_price,
                    high_price, badge, url, image_url, first_seen, last_updated
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    deal["product_id"],
                    deal["title"],
                    deal["store"],
                    deal["current_price"],
                    deal["low_price"],
                    deal["high_price"],
                    deal["badge"],
                    deal["url"],
                    deal["image_url"],
                    now_iso,
                    now_iso,
                ),
            )
            conn.commit()
            new_count += 1

            if not first_run_seed:
                send_telegram_alert(deal, status="NEW")
                time.sleep(1.5)  # لتفادي حدود تليجرام

        # 2) منتج موجود مسبقاً: نفحص هل تغيّر سعره أم لا
        else:
            old_price = float(row["current_price"])
            new_price = float(deal["current_price"])

            if abs(new_price - old_price) >= 0.01:
                conn.execute(
                    """
                    UPDATE deals
                    SET current_price = ?, low_price = ?, high_price = ?,
                        badge = ?, url = ?, image_url = ?, last_updated = ?
                    WHERE product_id = ?
                    """,
                    (
                        new_price,
                        deal["low_price"],
                        deal["high_price"],
                        deal["badge"],
                        deal["url"],
                        deal["image_url"],
                        now_iso,
                        deal["product_id"],
                    ),
                )
                conn.commit()
                changed_count += 1

                should_notify = (new_price < old_price) or NOTIFY_ON_PRICE_INCREASE
                if should_notify and not first_run_seed:
                    send_telegram_alert(deal, status="PRICE_CHANGED", old_price=old_price)
                    time.sleep(1.5)
            else:
                skipped_count += 1

    conn.close()
    logger.info(
        f"انتهى الفحص | جديد: {new_count} | تغيّر سعره: {changed_count} | مكرر (تم تجاهله): {skipped_count}"
    )


if __name__ == "__main__":
    process_deals()