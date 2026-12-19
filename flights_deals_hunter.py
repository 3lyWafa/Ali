import os
import sqlite3
import time
from datetime import datetime, timezone
from typing import Optional
import requests

# ================= إعدادات الأسرار (من GitHub Secrets) =================
TRAVELPAYOUTS_TOKEN = os.getenv("TRAVELPAYOUTS_TOKEN", "").strip()
TRAVELPAYOUTS_MARKER = os.getenv("TRAVELPAYOUTS_MARKER", "").strip()  # اختياري لروابط العمولة
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
DB_PATH = os.getenv("FLIGHTS_DB_PATH", "flights_deals.db")

# ================= إعدادات البحث والعروض =================
CURRENCY = "aed"
ORIGINS = ["DXB", "SHJ", "AUH"]          # مطارات المغادرة
ONE_WAY = False                          # False = ذهاب وعودة | True = ذهاب فقط
DIRECT_ONLY = False                      # True = رحلات مباشرة فقط
MONTHS_AHEAD = 12                        # عدد الشهور المطلوب فحصها

# مدة الرحلة المسموحة (تطبق فقط لو ONE_WAY = False)
MIN_TRIP_DAYS = 3
MAX_TRIP_DAYS = 14

# وجهات محددة مع السعر المستهدف (بالعملة المختارة) للتنبيه الفوري
TARGET_PRICES = {
    "CAI": 850,   # القاهرة
    "IST": 900,   # إسطنبول
    "TBS": 650,   # تبليسي
    "GYD": 650,   # باكو
    "LON": 1600,  # لندن
    "BKK": 1500,  # بانكوك
}

# تفعيل البحث المفتوح ("لأي وجهة") لصيد اللقطات الرخيصة جداً في كل شهر
SCAN_ANYWHERE = True
ANYWHERE_STEAL_PRICE = 450               # تنبيه فوري لأي وجهة سعرها أقل من أو يساوي الرقم ده

# إعدادات الذكاء الإحصائي ومنع التكرار
MIN_HISTORY_DAYS = 3                     # أقل عدد أيام مسجلة قبل الاعتماد على المتوسط
DROP_THRESHOLD_PCT = 25.0                # نسبة النزول عن المتوسط لاعتبارها عرض حقيقي
REALERT_DROP_PCT = 10.0                  # لو العرض اتبعت قبل كده، يتبعت تاني فقط لو نزل 10% زيادة
MAX_ALERTS_PER_RUN = 10                  # حد أقصى للرسائل في التشغيل الواحد منعاً للإزعاج

API_URL = "https://api.travelpayouts.com/aviasales/v3/prices_for_dates"


# ================= إدارة قاعدة البيانات =================
def init_db(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS price_history (
            route TEXT NOT NULL,
            travel_month TEXT NOT NULL,
            record_date TEXT NOT NULL,
            price INTEGER NOT NULL,
            PRIMARY KEY (route, travel_month, record_date)
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sent_alerts (
            deal_key TEXT PRIMARY KEY,
            origin TEXT,
            destination TEXT,
            departure_date TEXT,
            return_date TEXT,
            price INTEGER NOT NULL,
            sent_at TEXT NOT NULL
        )
    """)
    conn.commit()


def record_daily_price(
    conn: sqlite3.Connection, route: str, travel_month: str, price: int
) -> None:
    """يحفظ أقل سعر تم رصده للمسار والشهر في تاريخ اليوم (نقطة واحدة يومياً لمتوسط دقيق)."""
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    conn.execute(
        """
        INSERT INTO price_history (route, travel_month, record_date, price)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(route, travel_month, record_date)
        DO UPDATE SET price = MIN(price, excluded.price)
        """,
        (route, travel_month, today, price),
    )


def get_historical_stats(
    conn: sqlite3.Connection, route: str, travel_month: str
) -> tuple[int, Optional[float]]:
    """يرجع عدد الأيام المسجلة ومتوسط السعر السابق (باستثناء اليوم)."""
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    cur = conn.execute(
        """
        SELECT COUNT(*), AVG(price)
        FROM price_history
        WHERE route = ? AND travel_month = ? AND record_date < ?
        """,
        (route, travel_month, today),
    )
    count, avg_price = cur.fetchone()
    return count or 0, avg_price


def should_send_alert(conn: sqlite3.Connection, deal_key: str, price: int) -> bool:
    cur = conn.execute(
        "SELECT price FROM sent_alerts WHERE deal_key = ?", (deal_key,)
    )
    row = cur.fetchone()
    if not row:
        return True
    last_price = row[0]
    return price <= last_price * (1 - REALERT_DROP_PCT / 100.0)


def mark_alert_sent(
    conn: sqlite3.Connection,
    deal_key: str,
    origin: str,
    destination: str,
    dep_date: str,
    ret_date: str,
    price: int,
) -> None:
    now_iso = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO sent_alerts (deal_key, origin, destination, departure_date, return_date, price, sent_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(deal_key)
        DO UPDATE SET price = excluded.price, sent_at = excluded.sent_at
        """,
        (deal_key, origin, destination, dep_date, ret_date, price, now_iso),
    )
    conn.commit()


# ================= جلب البيانات من Travelpayouts =================
def get_next_months(count: int) -> list[str]:
    now = datetime.now(timezone.utc)
    year, month = now.year, now.month
    months = []
    for _ in range(count):
        months.append(f"{year}-{month:02d}")
        month += 1
        if month > 12:
            month = 1
            year += 1
    return months


def fetch_flights(
    origin: str, travel_month: str, destination: Optional[str] = None
) -> list[dict]:
    params = {
        "origin": origin,
        "departure_at": travel_month,
        "currency": CURRENCY,
        "one_way": str(ONE_WAY).lower(),
        "direct": str(DIRECT_ONLY).lower(),
        "sorting": "price",
        "limit": 30 if destination is None else 5,
    }
    if destination:
        params["destination"] = destination
    else:
        params["unique"] = "true"

    headers = {"X-Access-Token": TRAVELPAYOUTS_TOKEN}
    try:
        resp = requests.get(API_URL, params=params, headers=headers, timeout=20)
        resp.raise_for_status()
        payload = resp.json()
        if payload.get("success"):
            return payload.get("data", [])
    except requests.RequestException as exc:
        print(f"[WARN] API error ({origin} -> {destination or 'ANY'} | {travel_month}): {exc}")
    return []


def is_valid_duration(dep_iso: str, ret_iso: str) -> bool:
    if ONE_WAY or not ret_iso:
        return True
    try:
        dep_dt = datetime.fromisoformat(dep_iso)
        ret_dt = datetime.fromisoformat(ret_iso)
        days = (ret_dt.date() - dep_dt.date()).days
        return MIN_TRIP_DAYS <= days <= MAX_TRIP_DAYS
    except ValueError:
        return True


# ================= إرسال إشعار تيليجرام =================
def send_telegram_alert(flight: dict, reason: str) -> bool:
    origin = flight["origin"]
    dest = flight["destination"]
    price = flight["price"]
    airline = flight.get("airline", "غير محدد")
    transfers = flight.get("transfers", 0)
    dep_date = flight.get("departure_at", "")[:10]
    ret_date = flight.get("return_at", "")[:10]

    stops_text = "مباشرة (Direct) ✈️" if transfers == 0 else f"ترانزيت ({transfers})"
    trip_text = f"📅 الذهاب: <b>{dep_date}</b>"
    if not ONE_WAY and ret_date:
        trip_text += f"\n📅 العودة: <b>{ret_date}</b>"

    raw_link = flight.get("link", "")
    booking_url = f"https://www.aviasales.com{raw_link}" if raw_link.startswith("/") else "https://www.aviasales.com"
    if TRAVELPAYOUTS_MARKER:
        sep = "&" if "?" in booking_url else "?"
        booking_url = f"{booking_url}{sep}marker={TRAVELPAYOUTS_MARKER}"

    message = (
        f"🔥 <b>عرض طيران ممتاز!</b>\n\n"
        f"🛫 المسار: <b>{origin} ➔ {dest}</b>\n"
        f"💰 السعر: <b>{price} {CURRENCY.upper()}</b>\n"
        f"📌 السبب: {reason}\n"
        f"{trip_text}\n"
        f"🏢 شركة الطيران: <code>{airline}</code> | {stops_text}\n\n"
        f"🔗 <a href=\"{booking_url}\">فحص السعر والحجز الآن</a>"
    )

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        resp = requests.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": message,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=15,
        )
        resp.raise_for_status()
        return True
    except requests.RequestException as exc:
        print(f"[ERROR] Telegram send failed: {exc}")
        return False


# ================= المنطق الرئيسي =================
def evaluate_flight(conn: sqlite3.Connection, flight: dict, travel_month: str) -> Optional[str]:
    origin = flight.get("origin")
    dest = flight.get("destination")
    price = flight.get("price")
    dep_iso = flight.get("departure_at", "")
    ret_iso = flight.get("return_at", "")

    if not (origin and dest and price):
        return None
    if not is_valid_duration(dep_iso, ret_iso):
        return None

    route = f"{origin}-{dest}"
    history_days, avg_price = get_historical_stats(conn, route, travel_month)
    record_daily_price(conn, route, travel_month, int(price))

    reasons = []
    # 1. فحص السعر المستهدف للوجهات المحددة
    target = TARGET_PRICES.get(dest)
    if target and price <= target:
        reasons.append(f"أقل من السعر المستهدف ({target} {CURRENCY.upper()})")

    # 2. فحص اللقطة المفتوحة لأي وجهة
    elif SCAN_ANYWHERE and price <= ANYWHERE_STEAL_PRICE:
        reasons.append(f"لقطة تحت {ANYWHERE_STEAL_PRICE} {CURRENCY.upper()}")

    # 3. فحص النزول الإحصائي عن متوسط نفس المسار والشهر
    if history_days >= MIN_HISTORY_DAYS and avg_price and avg_price > 0:
        drop_pct = ((avg_price - price) / avg_price) * 100.0
        if drop_pct >= DROP_THRESHOLD_PCT:
            reasons.append(f"أقل بـ {drop_pct:.0f}% من المتوسط ({avg_price:.0f} {CURRENCY.upper()})")

    return " + ".join(reasons) if reasons else None


def main() -> None:
    if not TRAVELPAYOUTS_TOKEN or not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise SystemExit("❌ تأكد من إضافة TRAVELPAYOUTS_TOKEN و TELEGRAM_BOT_TOKEN و TELEGRAM_CHAT_ID.")

    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    months = get_next_months(MONTHS_AHEAD)
    alerts_sent = 0
    seen_in_run = set()

    for origin in ORIGINS:
        for month in months:
            candidates = []

            # فحص الوجهات المحددة في قائمة المراقبة
            for dest in TARGET_PRICES.keys():
                candidates.extend(fetch_flights(origin, month, destination=dest))
                time.sleep(0.35)

            # فحص أرخص الوجهات المفتوحة لنفس الشهر
            if SCAN_ANYWHERE:
                candidates.extend(fetch_flights(origin, month, destination=None))
                time.sleep(0.35)

            # ترتيب حسب السعر الأرخص أولاً
            candidates.sort(key=lambda x: x.get("price", 999999))

            for flight in candidates:
                dep_date = flight.get("departure_at", "")[:10]
                ret_date = flight.get("return_at", "")[:10]
                deal_key = f"{flight.get('origin')}-{flight.get('destination')}-{dep_date}-{ret_date}"

                if deal_key in seen_in_run:
                    continue
                seen_in_run.add(deal_key)

                reason = evaluate_flight(conn, flight, month)
                if not reason:
                    continue

                if alerts_sent >= MAX_ALERTS_PER_RUN:
                    continue

                if should_send_alert(conn, deal_key, int(flight["price"])):
                    if send_telegram_alert(flight, reason):
                        mark_alert_sent(
                            conn,
                            deal_key,
                            flight["origin"],
                            flight["destination"],
                            dep_date,
                            ret_date,
                            int(flight["price"]),
                        )
                        alerts_sent += 1
                        time.sleep(1.0)

        conn.commit()

    conn.close()
    print(f"✅ انتهى الفحص بنجاح. عدد التنبيهات المرسلة: {alerts_sent}")


if __name__ == "__main__":
    main()
