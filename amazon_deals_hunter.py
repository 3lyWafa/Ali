import os
import json
import time
import requests
from playwright.sync_api import sync_playwright
from google import genai
from google.genai import types

GEMINI_API_KEY = os.environ["GEMINI_API_KEY"]
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
TELEGRAM_CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]

MIN_DISCOUNT = 30
HISTORY_FILE = "sent_deals.json"

TARGET_PAGES = [
    {"source": "عروض اليوم (Deals)", "url": "https://www.amazon.ae/gp/goldbox"},
    {"source": "أمازون ويرهاوس (Warehouse)", "url": "https://www.amazon.ae/s?i=warehouse-deals&s=review-rank"},
    {"source": "الأكثر مبيعاً - إلكترونيات", "url": "https://www.amazon.ae/gp/bestsellers/electronics"},
    {"source": "الأكثر مبيعاً - سوبرماركت", "url": "https://www.amazon.ae/gp/bestsellers/grocery"}
]

client = genai.Client(api_key=GEMINI_API_KEY)

def load_sent_deals():
    if os.path.exists(HISTORY_FILE):
        with open(HISTORY_FILE, "r", encoding="utf-8") as f:
            return set(json.load(f))
    return set()

def save_sent_deals(sent_set):
    with open(HISTORY_FILE, "w", encoding="utf-8") as f:
        json.dump(list(sent_set), f, ensure_ascii=False, indent=2)

def scrape_all_pages(max_per_page=50):
    deals = []
    seen_urls = set()

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=True,
            args=["--disable-blink-features=AutomationControlled"]
        )
        context = browser.new_context(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            viewport={"width": 1366, "height": 768},
            locale="en-AE",
            timezone_id="Asia/Dubai"
        )
        page = context.new_page()
        page.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")

        # فتح الصفحة الرئيسية أولاً للحصول على كوكيز طبيعية
        try:
            page.goto("https://www.amazon.ae", timeout=30000, wait_until="domcontentloaded")
            page.wait_for_timeout(3000)
        except Exception:
            pass

        for target in TARGET_PAGES:
            print(f"جاري فحص: {target['source']}...")
            try:
                page.goto(target["url"], timeout=45000, wait_until="domcontentloaded")
                page.wait_for_timeout(5000)

                print(f"   عنوان الصفحة: {page.title()}")

                # تمرير أعمق لتحميل حتى 50 منتج
                for _ in range(4):
                    page.mouse.wheel(0, 1800)
                    page.wait_for_timeout(1500)

                # البحث عن المنتجات في العروض و Warehouse و Bestsellers
                cards = page.locator('[data-testid="product-card"], div[data-asin]:not([data-asin=""]), .zg-grid-general-faceout').all()
                print(f"   تم العثور على {len(cards)} منتج.")

                count = 0
                for card in cards:
                    if count >= max_per_page:
                        break
                    try:
                        link_el = card.locator('a[href*="/dp/"], a[href*="/deal/"]').first
                        href = link_el.get_attribute("href") if link_el.count() > 0 else None
                        if not href:
                            continue

                        url = href if href.startswith("http") else f"https://www.amazon.ae{href}"
                        clean_url = url.split("?")[0]

                        if clean_url in seen_urls:
                            continue

                        raw_text = card.inner_text().strip()
                        if raw_text and len(raw_text) > 15:
                            seen_urls.add(clean_url)
                            deals.append({
                                "source": target["source"],
                                "url": clean_url,
                                "details": raw_text.replace("\n", " | ")[:300]
                            })
                            count += 1
                    except Exception:
                        continue
            except Exception as e:
                print(f"[خطأ في {target['source']}]: {e}")

        browser.close()

    return deals

def filter_best_deals_with_ai(deals):
    if not deals:
        return []

    prompt = (
        f"أنت خبير صيد عروض (Deal Hunter) محترف على أمازون الإمارات (Amazon.ae).\n"
        f"اختر اللقطات الحقيقية فقط من كافة الأقسام بدون استثناء:\n"
        f"1. خصم حقيقي كبير ({MIN_DISCOUNT}% فأكثر) أو سعر ممتاز جداً مقارنة بقيمة المنتج.\n"
        f"2. منتج ذو قيمة من علامة تجارية معروفة (تجاهل الكابلات الرخيصة، الجرابات، أو المنتجات المجهولة).\n"
        f"3. لمنتجات Warehouse اختر فقط العروض القوية ووضّح في السبب أنها من Warehouse.\n"
        f"4. إذا لم تجد لقطات حقيقية، أرجع [].\n"
        f'أرجع JSON فقط بهذا الشكل: [{{"source": "المصدر", "title": "الاسم", "price_info": "السعر والخصم", "reason": "السبب في سطر", "url": "الرابط"}}]\n'
        f"البيانات:\n{json.dumps(deals, ensure_ascii=False)}"
    )

    try:
        response = client.models.generate_content(
            model="gemini-3.5-flash-lite",
            contents=prompt,
            config=types.GenerateContentConfig(response_mime_type="application/json")
        )
        return json.loads(response.text)
    except Exception as e:
        print(f"[خطأ Gemini]: {e}")
        return []

def send_telegram_alert(message):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    requests.post(url, data={"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML"}, timeout=10)

def run_hunter():
    sent_deals = load_sent_deals()
    raw_deals = scrape_all_pages(max_per_page=50)
    new_deals = [d for d in raw_deals if d["url"] not in sent_deals]

    print(f"إجمالي المنتجات الجديدة للتحليل: {len(new_deals)}")
    if not new_deals:
        print("لا توجد عروض جديدة حالياً.")
        return

    best_deals = filter_best_deals_with_ai(new_deals)
    if not best_deals:
        print("لا توجد لقطات حقيقية هذه المرة.")
        return

    print(f"🎯 تم اصطياد {len(best_deals)} لقطة!")
    for deal in best_deals:
        msg = (
            f"🎯 <b>لقطة جديدة — {deal.get('source', 'Amazon.ae')}</b>\n\n"
            f"📦 <b>المنتج:</b> {deal.get('title')}\n"
            f"💰 <b>السعر والخصم:</b> {deal.get('price_info')}\n"
            f"🤖 <b>لماذا لقطة؟</b> {deal.get('reason')}\n\n"
            f"🛒 <a href='{deal.get('url')}'>اضغط هنا للشراء</a>"
        )
        send_telegram_alert(msg)
        sent_deals.add(deal.get("url"))
        time.sleep(1)

    save_sent_deals(sent_deals)
    print("✅ تم الإرسال وتحديث السجل.")

if __name__ == "__main__":
    run_hunter()
