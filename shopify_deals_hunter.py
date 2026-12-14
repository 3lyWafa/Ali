import html
import logging
import os
import sqlite3
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests

# ==================== الإعدادات ====================
DB_PATH = os.getenv("SHOPIFY_DB_PATH", "shopify_deals.db")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# شروط الهبوط الحقيقي عشان يبعت تنبيه
MIN_DROP_PERCENT = 10.0       # أقل نسبة هبوط عن أقل سعر تاريخي (%)
MIN_DROP_AED = 15.0           # أقل قيمة توفير بالدرهم
MIN_PRODUCT_PRICE = 20.0      # تجاهل المنتجات الرخيصة جداً (تحت 20 درهم)
MAX_PAGES_PER_STORE = 6       # كل صفحة فيها 250 منتج (6 صفحات = حتى 1500 منتج للمتجر)
MAX_ALERTS_PER_RUN = 25       # حد أقصى للتنبيهات في التشغيل الواحد لتجنب حظر تيليجرام
REQUEST_DELAY = 0.6           # تأخير خفيف بين الصفحات بالثواني

# قائمة المتاجر (تقدر تضيف collection محدد زي "sale" أو تسيبه None لسحب الكل)
STORES = [
    {"name": "Ecity UAE", "base_url": "https://ecityuae.ae", "collection": None},
    {"name": "incrediDeals", "base_url": "https://incredideals.ae", "collection": None},
    {"name": "iSTYLE UAE", "base_url": "https://istyle.ae", "collection": None},
    {"name": "Dreame UAE", "base_url": "https://ae.dreametech.com", "collection": None},
    {"name": "Jashanmal", "base_url": "https://www.jashanmal.com", "collection": None},
    {"name": "BeanBurds", "base_url": "https://beanburds.com", "collection": None},
    {"name": "RAW Coffee", "base_url": "https://rawcoffeecompany.com", "collection": None},
    {"name": "Nightjar Coffee", "base_url": "https://www.nightjar.coffee", "collection": None},
    {"name": "Homesmiths", "base_url": "https://www.homesmiths.ae", "collection": None},
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("shopify_tracker")


# ==================== قاعدة البيانات ====================
def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS variants (
            variant_key   TEXT PRIMARY KEY,
            product_id    TEXT NOT NULL,
            store_name    TEXT NOT NULL,
            title         TEXT NOT NULL,
            variant_title TEXT,
            url           TEXT NOT NULL,
            last_price    REAL NOT NULL,
            min_price     REAL NOT NULL,
            max_price     REAL NOT NULL,
            available     INTEGER NOT NULL,
            first_seen    TEXT NOT NULL,
            last_seen     TEXT NOT NULL,
            last_alerted  TEXT
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_store_product ON variants (store_name, product_id)"
    )
    conn.commit()


def to_float(value) -> float:
    try:
        return float(value) if value not in (None, "") else 0.0
    except (TypeError, ValueError):
        return 0.0


# ==================== تيليجرام ====================
def send_telegram_alert(deal: dict) -> bool:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        log.info(
            "[DRY-RUN] %s | %s | %.2f -> %.2f AED (-%.1f%%)",
            deal["store_name"],
            deal["title"],
            deal["old_min_price"],
            deal["new_price"],
            deal["drop_pct"],
        )
        return True

    title = html.escape(deal["title"])
    store = html.escape(deal["store_name"])
    variant = html.escape(deal["variant_title"])
    variant_line = f"\n🔹 <b>النسخة:</b> {variant}" if variant and variant != "Default Title" else ""

    compare_line = ""
    if deal["compare_at_price"] > deal["old_min_price"]:
        compare_line = f"\n🏷️ السعر المعلن بالمتجر قبل الخصم: <s>{deal['compare_at_price']:.2f} درهم</s>"

    caption = (
        f"📉 <b>هبوط حقيقي — أقل سعر تاريخي!</b>\n"
        f"🏪 <b>المتجر:</b> {store}\n\n"
        f"📦 <b>{title}</b>{variant_line}\n\n"
        f"💰 <b>السعر الآن:</b> <code>{deal['new_price']:.2f} درهم</code>\n"
        f"📊 <b>أقل سعر سابق مسجّل:</b> <s>{deal['old_min_price']:.2f} درهم</s>\n"
        f"🔥 <b>نسبة الهبوط الحقيقية:</b> {deal['drop_pct']:.0f}% (توفير {deal['drop_aed']:.2f} درهم)"
        f"{compare_line}\n\n"
        f"🔗 <a href=\"{deal['url']}\">افتح المنتج مباشرة</a>"
    )

    api_base = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"

    # محاولة الإرسال بالصورة أولاً
    if deal.get("image_url"):
        try:
            resp = requests.post(
                f"{api_base}/sendPhoto",
                data={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "photo": deal["image_url"],
                    "caption": caption,
                    "parse_mode": "HTML",
                },
                timeout=15,
            )
            if resp.status_code == 200:
                return True
        except requests.RequestException as exc:
            log.warning("sendPhoto failed, falling back to text: %s", exc)

    # بديل نصي في حال فشل الصورة
    try:
        resp = requests.post(
            f"{api_base}/sendMessage",
            data={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": caption,
                "parse_mode": "HTML",
                "disable_web_page_preview": False,
            },
            timeout=15,
        )
        if resp.status_code == 200:
            return True
        log.error("Telegram error %s: %s", resp.status_code, resp.text[:200])
    except requests.RequestException as exc:
        log.error("Telegram request exception: %s", exc)
    return False


# ==================== سحب المتاجر ====================
def fetch_store_products(session: requests.Session, store: dict) -> list[dict]:
    base_url = store["base_url"].rstrip("/")
    collection = store.get("collection")
    if collection:
        endpoint = f"{base_url}/collections/{collection}/products.json"
    else:
        endpoint = f"{base_url}/products.json"

    all_products = []
    for page in range(1, MAX_PAGES_PER_STORE + 1):
        try:
            resp = session.get(
                endpoint,
                params={"limit": 250, "page": page},
                headers=HEADERS,
                timeout=20,
            )
            if resp.status_code == 429:
                log.warning("%s -> 429 Rate Limited (page %d), sleeping 5s", store["name"], page)
                time.sleep(5)
                continue
            if resp.status_code != 200:
                log.warning("%s -> HTTP %s (skipping store)", store["name"], resp.status_code)
                break

            data = resp.json()
            products = data.get("products", [])
            if not products:
                break

            all_products.extend(products)
            if len(products) < 250:
                break

            time.sleep(REQUEST_DELAY)
        except (requests.RequestException, ValueError) as exc:
            log.warning("%s -> Error on page %d: %s", store["name"], page, exc)
            break

    return all_products


def process_store(conn: sqlite3.Connection, session: requests.Session, store: dict) -> list[dict]:
    products = fetch_store_products(session, store)
    if not products:
        log.info("⚪ %s: لم يتم سحب منتجات.", store["name"])
        return []

    now_iso = datetime.now(timezone.utc).isoformat()
    domain = urlparse(store["base_url"]).netloc
    base_url = store["base_url"].rstrip("/")

    new_items = 0
    updated_items = 0
    deals_by_product: dict[str, dict] = {}
    sample_logged = False

    cur = conn.cursor()

    for p in products:
        product_id = str(p.get("id", ""))
        title = (p.get("title") or "").strip()
        handle = (p.get("handle") or "").strip()
        if not product_id or not title or not handle:
            continue

        images = p.get("images") or []
        product_image = images[0].get("src") if images and isinstance(images[0], dict) else None

        for v in p.get("variants") or []:
            variant_id = str(v.get("id", ""))
            if not variant_id:
                continue

            price = to_float(v.get("price"))
            if price < MIN_PRODUCT_PRICE:
                continue

            if not sample_logged:
                log.info("   ↳ عينة سعر للتأكد من العملة: %s = %.2f", title[:40], price)
                sample_logged = True

            available = 1 if v.get("available") else 0
            compare_at = to_float(v.get("compare_at_price"))
            variant_title = (v.get("title") or "").strip()
            variant_key = f"{domain}:{variant_id}"
            product_url = f"{base_url}/products/{handle}?variant={variant_id}"

            featured_img = v.get("featured_image")
            image_url = (
                featured_img.get("src")
                if isinstance(featured_img, dict) and featured_img.get("src")
                else product_image
            )

            row = cur.execute(
                "SELECT last_price, min_price, max_price, last_alerted FROM variants WHERE variant_key = ?",
                (variant_key,),
            ).fetchone()

            if row is None:
                # أول مرة نشوف المنتج -> تسجيل Baseline بدون إرسال تنبيه
                cur.execute(
                    """
                    INSERT INTO variants (
                        variant_key, product_id, store_name, title, variant_title, url,
                        last_price, min_price, max_price, available, first_seen, last_seen, last_alerted
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                    """,
                    (
                        variant_key, product_id, store["name"], title, variant_title,
                        product_url, price, price, price, available, now_iso, now_iso,
                    ),
                )
                new_items += 1
                continue

            old_last, old_min, old_max, last_alerted = row
            new_min = min(old_min, price)
            new_max = max(old_max, price)
            updated_items += 1

            # التحقق من هبوط حقيقي عن أقل سعر تاريخي والمنتج متوفر فعلاً
            is_real_drop = False
            if available == 1 and price < old_min:
                drop_aed = old_min - price
                drop_pct = (drop_aed / old_min) * 100.0
                if drop_pct >= MIN_DROP_PERCENT and drop_aed >= MIN_DROP_AED:
                    is_real_drop = True
                    candidate = {
                        "variant_key": variant_key,
                        "store_name": store["name"],
                        "title": title,
                        "variant_title": variant_title,
                        "url": product_url,
                        "image_url": image_url,
                        "new_price": price,
                        "old_min_price": old_min,
                        "old_last_price": old_last,
                        "compare_at_price": compare_at,
                        "drop_aed": drop_aed,
                        "drop_pct": drop_pct,
                    }
                    # نحتفظ بأقوى خصم فقط لو أكتر من مقاس/لون لنفس المنتج نزلوا سوا
                    prev = deals_by_product.get(product_id)
                    if prev is None or candidate["drop_pct"] > prev["drop_pct"]:
                        deals_by_product[product_id] = candidate

            cur.execute(
                """
                UPDATE variants
                SET title = ?, variant_title = ?, url = ?, last_price = ?,
                    min_price = ?, max_price = ?, available = ?, last_seen = ?,
                    last_alerted = ?
                WHERE variant_key = ?
                """,
                (
                    title, variant_title, product_url, price,
                    new_min, new_max, available, now_iso,
                    now_iso if is_real_drop else last_alerted,
                    variant_key,
                ),
            )

    conn.commit()
    deals = list(deals_by_product.values())
    log.info(
        "✅ %s | منتجات: %d | جديد (Baseline): %d | محدّث: %d | هبوط حقيقي: %d",
        store["name"], len(products), new_items, updated_items, len(deals),
    )
    return deals


def main() -> None:
    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    session = requests.Session()
    all_deals: list[dict] = []

    try:
        for store in STORES:
            deals = process_store(conn, session, store)
            all_deals.extend(deals)
    finally:
        conn.close()
        session.close()

    # ترتيب الصفقات من الأعلى في نسبة الهبوط للأقل
    all_deals.sort(key=lambda d: (d["drop_pct"], d["drop_aed"]), reverse=True)

    sent = 0
    for deal in all_deals[:MAX_ALERTS_PER_RUN]:
        if send_telegram_alert(deal):
            sent += 1
        time.sleep(1.5)

    log.info("🏁 انتهى الفحص | إجمالي الهبوط الحقيقي: %d | تم إرسال: %d تنبيه", len(all_deals), sent)


if __name__ == "__main__":
    main()
