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

USER_INTERESTS = "إلكترونيات، سماعات، لابتوبات، أدوات قهوة وإسبريسو، أجهزة منزلية ذكية، مستلزمات سيارات، ساعات، كتب"
MIN_DISCOUNT = 30
HISTORY_FILE = "sent_deals.json"

client = genai.Client(api_key=GEMINI_API_KEY)

def load_sent_deals():
    if os.path.exists(HISTORY_FILE):
        with open(HISTORY_FILE, "r", encoding="utf-8") as f:
            return set(json.load(f))
    return set()

def save_sent_deals(sent_set):
    with open(HISTORY_FILE, "w", encoding="utf-8") as f:
        json.dump(list(sent_set), f, ensure_ascii=False, indent=2)

def scrape_todays_deals(max_deals=35):
    deals = []
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        context = browser.new_context(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
            locale="en-AE"
        )
        page = context.new_page()
        try:
            page.goto("https://www.amazon.ae/deals", timeout=45000, wait_until="domcontentloaded")
            page.wait_for_timeout(4000)
            for _ in range(3):
                page.mouse.wheel(0, 1500)
                page.wait_for_timeout(1500)

            cards = page.locator('[data-testid="product-card"]').all()
            for card in cards[:max_deals]:
                try:
                    link_el = card.locator('a[href*="/dp/"], a[href*="/deal/"]').first
                    href = link_el.get_attribute("href") if link_el.count() > 0 else None
                    if not href:
                        continue
                    url = href if href.startswith("http") else f"https://www.amazon.ae{href}"
                    clean_url = url.split("?")[0]
                    raw_text = card.inner_text().strip()
                    if raw_text:
                        deals.append({"url": clean_url, "details": raw_text.replace("\n", " | ")})
                except Exception:
                    continue
        except Exception as e:
            print(f"[خطأ المسح]: {e}")
        finally:
            browser.close()
    return deals

def filter_best_deals_with_ai(deals):
    if not deals:
        return []
    prompt = f"""
    أنت خبير صيد عروض (Deal Hunter) محترف على أمازون الإمارات (Amazon.ae).
    فلتر هذه العروض واختر "اللقطات الحقيقية" فقط:
    1. نسبة خصم حقيقية ({MIN_DISCOUNT}% فأكثر).
    2. منتج ذو قيمة من علامة تجارية معروفة (تجاهل الكابلات الرخيصة، الجرابات، أو المنتجات المستعملة Renewed).
    3. يفضل ما يناسب: ({USER_INTERESTS}) أو أي لقطة استثنائية.
    4. إذا لم تجد لقطات، أرجع [].

    أرجع JSON فقط بهذا الشكل:
    [{{"title": "الاسم", "price_info": "السعر والخصم", "reason": "سبب الاختيار في سطر", "url": "الرابط"}}]

    البيانات:
    {json.dumps(deals, ensure_ascii=False)}
    """
    try:
        response = client.models.generate_content(
            model="gemini-2.5-flash",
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
    raw_deals = scrape_todays_deals(max_deals=35)
    new_deals = [d for d in raw_deals if d["url"] not in sent_deals]

    if not new_deals:
        print("لا توجد عروض جديدة.")
        return

    best_deals = filter_best_deals_with_ai(new_deals)
    if not best_deals:
        print("لا توجد لقطات حقيقية هذه المرة.")
        return

    for deal in best_deals:
        msg = (
            f"🎯 <b>لقطة جديدة من Amazon.ae</b>\n\n"
            f"📦 <b>المنتج:</b> {deal.get('title')}\n"
            f"💰 <b>السعر والخصم:</b> {deal.get('price_info')}\n"
            f"🤖 <b>التقييم:</b> {deal.get('reason')}\n\n"
            f"🛒 <a href='{deal.get('url')}'>اضغط هنا للشراء</a>"
        )
        send_telegram_alert(msg)
        sent_deals.add(deal.get("url"))
        time.sleep(1)

    save_sent_deals(sent_deals)

if __name__ == "__main__":
    run_hunter()
