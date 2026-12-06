import os
import json
import time
import requests
from playwright.sync_api import sync_playwright
from google import genai
from google.genai import types

# ================= 1. الإعدادات =================
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"]
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
TELEGRAM_CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]

MIN_DISCOUNT = 30  # الحد الأدنى للخصم (%)
HISTORY_FILE = "sent_deals.json"

# الصفحات التي يتم مراقبتها
TARGET_PAGES = [
    {"source": "عروض اليوم (Deals)", "url": "https://www.amazon.ae/deals"},
    {"source": "أمازون ويرهاوس (Warehouse)", "url": "https://www.amazon.ae/s?i=warehouse-deals"}
]

client = genai.Client(api_key=GEMINI_API_KEY)

# ================= 2. إدارة منع التكرار =================
def load_sent_deals():
    if os.path.exists(HISTORY_FILE):
        with open(HISTORY_FILE, "r", encoding="utf-8") as f:
            return set(json.load(f))
    return set()

def save_sent_deals(sent_set):
    with open(HISTORY_FILE, "w", encoding="utf-8") as f:
        json.dump(list(sent_set), f, ensure_ascii=False, indent=2)

# ================= 3. مسح الصفحات =================
def scrape_all_pages(max_per_page=25):
    deals = []
    seen_urls = set()

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        context = browser.new_context(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
            locale="en-AE"
        )
        page = context.new_page()

        for target in TARGET_PAGES:
            print(f"جاري فحص: {target['source']}...")
            try:
                page.goto(target["url"], timeout=45000, wait_until="domcontentloaded")
                page.wait_for_timeout(4000)

                for _ in range(2):
                    page.mouse.wheel(0, 1500)
                    page.wait_for_timeout(1500)

                # يدعم بطاقات عروض اليوم + بطاقات البحث في Warehouse
                cards = page.locator('[data-testid="product-card"], [data-component-type="s-search-result"]').all()
                print(f"   تم العثور على {len(cards)} منتج.")

                for card in cards[:max_per_page]:
                    try:
                        link_el = card.locator('a[href*="/dp/"], a[href*="/deal/"]').first
                        href = link_el.get_attribute("href") if link_el.count() > 0 else None
                        if not href:
                            continue

                        url = href if href.startswith("http") else f"https://www.amazon.ae{href}"
                        clean_url = url.split("?")[0]

                        if clean_url in seen_urls:
                            continue
                        seen_urls.add(clean_url)

                        raw_text = card.inner_text().strip()
                        if raw_text:
                            deals.append({
                                "source": target["source"],
                                "url": clean_url,
                                "details": raw_text.replace("\n", " | ")
                            })
                    except Exception:
                        continue
            except Exception as e:
                print(f"[خطأ في {target['source']}]: {e}")

        browser.close()

    return deals

# ================= 4. اصطياد اللقطات عبر Gemini AI =================
def filter_best_deals_with_ai(deals):
    if not deals:
        return []

    prompt = f"""
    أنت خبير صيد عروض (Deal Hunter) محترف على أمازون الإمارات (Amazon.ae).
    أمامك قائمة خام من المنتجات من "عروض اليوم" و"أمازون ويرهاوس (Warehouse)".
    مهمتك هي اختيار "اللقطات الحقيقية" فقط من كافة الأقسام بدون استثناء:

    معايير الاختيار:
    1. خصم حقيقي كبير ({MIN_DISCOUNT}% فأكثر) أو سعر ممتاز جداً مقارنة بقيمة المنتج في السوق.
    2. منتج ذو قيمة من علامة تجارية معروفة أو مطلوبة (تجاهل تماماً الكابلات الرخيصة، الجرابات، أو المنتجات المجهولة).
    3. لمنتجات Warehouse، اختر فقط العروض ذات القيمة العالية والخصم القوي ووضّح في السبب أنها من Warehouse.
