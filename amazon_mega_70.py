#!/usr/bin/env python3
"""Evidence-first Amazon.ae deal monitor. pip install playwright requests; playwright install chromium.
Usage: python amazon_mega_sniper_v2.py --dry-run --debug
Live: TELEGRAM_TOKEN and TELEGRAM_CHAT_ID must be set. Optional DB_PATH, MAX_ITEMS.
"""
import argparse
import html
import logging
import os
import random
import re
import sqlite3
import statistics
import time
from dataclasses import dataclass
from pathlib import Path

import requests
from playwright.sync_api import sync_playwright

BASE = 'https://www.amazon.ae'
LOG = logging.getLogger('sniper')
DEPARTMENTS = ['electronics','computers','kitchen','appliances','fashion','beauty','grocery','toys','sports','tools','automotive','videogames','office-products','baby','hpc','pets']

@dataclass
class Deal:
    asin: str
    title: str
    price: float
    seller: str
    source: str
    url: str
    median: float = 0.0
    historical_drop: float = 0.0
    competitor_price: float = 0.0
    competitor_store: str = ''
    competitor_advantage: float = 0.0


def money(value):
    s = str(value or '').translate(str.maketrans('٠١٢٣٤٥٦٧٨٩٫٬','0123456789.,'))
    m = re.search(r'\d[\d,]*(?:\.\d+)?',s)
    if not m: return None
    n = float(m.group().replace(',',''))
    return n if 0 < n < 100000000 else None

class Store:
    def __init__(self,path,readonly=False):
        self.readonly=readonly
        self.conn=sqlite3.connect(f'file:{Path(path).resolve()}?mode=ro',uri=True) if readonly and Path(path).exists() else sqlite3.connect(':memory:' if readonly else path)
        self.conn.row_factory=sqlite3.Row
        if not readonly or not Path(path).exists():
            self.conn.executescript('''
            CREATE TABLE IF NOT EXISTS prices(asin TEXT,seller TEXT,condition TEXT,ts REAL,price REAL);
            CREATE INDEX IF NOT EXISTS ix_prices ON prices(asin,seller,condition,ts);
            CREATE TABLE IF NOT EXISTS alerts(asin TEXT,seller TEXT,condition TEXT,price REAL,ts REAL,PRIMARY KEY(asin,seller,condition));
            CREATE TABLE IF NOT EXISTS competitors(asin TEXT,store TEXT,url TEXT,price REAL,checked REAL,verified INTEGER DEFAULT 0);
            ''')
    def history(self,d,now):
        try:
            rows=self.conn.execute('SELECT ts,price FROM prices WHERE asin=? AND seller=? AND condition=? AND ts BETWEEN ? AND ? ORDER BY ts',
                (d.asin,d.seller,'New',now-365*86400,now-3600)).fetchall()
        except sqlite3.OperationalError: return None
        daily={int(r['ts']//86400):float(r['price']) for r in rows}
        if len(daily)<5 or max(daily)-min(daily)<7: return None
        return statistics.median(daily.values())
    def competitor(self,d,now):
        try:
            return self.conn.execute('SELECT store,url,price FROM competitors WHERE asin=? AND verified=1 AND checked>=? AND price>0 ORDER BY price LIMIT 1',
                (d.asin,now-86400)).fetchone()
        except sqlite3.OperationalError: return None
    def last_alert(self,d):
        try: return self.conn.execute('SELECT price FROM alerts WHERE asin=? AND seller=? AND condition=?',(d.asin,d.seller,'New')).fetchone()
        except sqlite3.OperationalError: return None
    def record(self,d,now):
        if not self.readonly:
            self.conn.execute('INSERT INTO prices VALUES(?,?,?,?,?)',(d.asin,d.seller,'New',now,d.price))
    def alert(self,d,now):
        if not self.readonly:
            self.conn.execute('INSERT INTO alerts VALUES(?,?,?,?,?) ON CONFLICT(asin,seller,condition) DO UPDATE SET price=excluded.price,ts=excluded.ts',(d.asin,d.seller,'New',d.price,now))
    def close(self):
        if not self.readonly: self.conn.commit()
        self.conn.close()

CARD_JS = '''() => [...document.querySelectorAll('[data-component-type="s-search-result"][data-asin]')].map(e=>({
 asin:e.getAttribute('data-asin'),title:e.querySelector('h2')?.innerText||'',
 price:e.querySelector('.a-price:not(.a-text-price) .a-offscreen')?.textContent||''
})).filter(x=>x.asin&&x.title&&x.price)'''
DETAIL_JS = '''() => {const t=s=>document.querySelector(s)?.textContent?.trim()||'';
 return {title:t('#productTitle'),seller:t('#sellerProfileTriggerId')||t('#merchantInfo'),
 price:t('#corePriceDisplay_desktop_feature_div .priceToPay .a-offscreen')||t('#corePrice_feature_div .priceToPay .a-offscreen')||t('#price_inside_buybox'),
 availability:t('#availability')||t('#outOfStock')};}'''

def blocked(page):
    return page.locator('#captchacharacters,form[action*="validateCaptcha"]').count()>0 or any(x in page.title().lower() for x in ['robot check','captcha','access denied'])

def discover(page,limit):
    found={}
    for dept in DEPARTMENTS:
        try:
            resp=page.goto(f'{BASE}/s?i={dept}',wait_until='domcontentloaded',timeout=30000)
            if (resp and resp.status>=400) or blocked(page):
                LOG.warning('Blocked department %s',dept);continue
            page.wait_for_selector('[data-component-type="s-search-result"]',timeout=12000)
            for _ in range(3):
                page.mouse.wheel(0,1500);page.wait_for_timeout(400)
            rows=page.evaluate(CARD_JS)
            for r in rows:
                asin=(r['asin'] or '').strip().upper()
                p=money(r['price'])
                if not re.fullmatch('[A-Z0-9]{10}',asin) or not p or p<20:continue
                if asin not in found or p<found[asin][1]:found[asin]=(r['title'],p,dept)
            LOG.info('%s: %d cards',dept,len(rows))
        except Exception as exc:LOG.warning('%s failed: %s',dept,str(exc)[:120])
        time.sleep(random.uniform(.5,1.1))
    # Round-robin across departments rather than selecting only high advertised discounts.
    by_dept={dept:[] for dept in DEPARTMENTS}
    for asin,(title,p,dept) in found.items():by_dept[dept].append((asin,title,p,dept))
    result=[]
    while len(result)<limit and any(by_dept.values()):
        for dept in DEPARTMENTS:
            if by_dept[dept] and len(result)<limit:result.append(by_dept[dept].pop(0))
    return result

def enrich(page,entry):
    asin,_,_,dept=entry
    url=f'{BASE}/dp/{asin}'
    try:
        resp=page.goto(url,wait_until='domcontentloaded',timeout=25000)
        if (resp and resp.status>=400) or blocked(page):return None
        info=page.evaluate(DETAIL_JS)
        p=money(info['price']);seller=info['seller'].strip();title=info['title'].strip()
        availability=info['availability'].lower()
        if not p or not seller or len(title)<8:return None
        if any(x in availability for x in ['out of stock','currently unavailable','غير متوفر','نفد المخزون']):return None
        return Deal(asin,title[:180],p,seller[:100],dept,url)
    except Exception as exc:
        LOG.debug('Enrichment failed %s: %s',asin,exc);return None

def qualify(d,store,now):
    median=store.history(d,now)
    if median and median>d.price:
        d.median=median;d.historical_drop=100*(1-d.price/median)
    comp=store.competitor(d,now)
    if comp:
        d.competitor_price=float(comp['price']);d.competitor_store=comp['store']
        d.competitor_advantage=100*(1-d.price/d.competitor_price)
    if d.historical_drop<35 and d.competitor_advantage<25:return False
    previous=store.last_alert(d)
    return not(previous and d.price>float(previous['price'])*.95)

def format_alert(d):
    lines=['🔥 <b>Evidence-backed Amazon.ae deal</b>',html.escape(d.title),
           f'💰 AED {d.price:,.2f}',f'🏪 Seller: {html.escape(d.seller)}']
    if d.median:lines.append(f'📉 Historical median AED {d.median:,.2f}; drop {d.historical_drop:.1f}%')
    if d.competitor_price:lines.append(f'⚖️ Verified competitor {html.escape(d.competitor_store)} AED {d.competitor_price:,.2f}; Amazon advantage {d.competitor_advantage:.1f}%')
    lines.append('⚠️ Price and availability can change. This is not a confirmed pricing error.')
    lines.append(f'<a href="{html.escape(d.url,quote=True)}">View product</a>')
    return '\n'.join(lines)

def telegram(text,dry):
    if dry:print('\n--- DRY RUN ---\n'+text+'\n');return True
    token=os.getenv('TELEGRAM_TOKEN','');chat=os.getenv('TELEGRAM_CHAT_ID','')
    if not token or not chat:raise SystemExit('Missing TELEGRAM_TOKEN or TELEGRAM_CHAT_ID')
    for attempt in range(3):
        try:
            resp=requests.post(f'https://api.telegram.org/bot{token}/sendMessage',data={'chat_id':chat,'text':text,'parse_mode':'HTML'},timeout=20)
            if resp.ok and resp.json().get('ok'):return True
            if resp.status_code==429:
                time.sleep(min(60,int(resp.json().get('parameters',{}).get('retry_after',5))));continue
            LOG.warning('Telegram HTTP %s',resp.status_code);return False
        except requests.RequestException:time.sleep(2**attempt)
    return False

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--dry-run',action='store_true');parser.add_argument('--debug',action='store_true')
    args=parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.debug else logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    limit=int(os.getenv('MAX_ITEMS','80'));max_alerts=int(os.getenv('MAX_ALERTS','5'))
    if limit<1 or max_alerts<1:raise SystemExit('MAX_ITEMS and MAX_ALERTS must be positive')
    store=Store(os.getenv('DB_PATH','deals_v2.db'),readonly=args.dry_run)
    try:
        with sync_playwright() as pw:
            browser=pw.chromium.launch(headless=os.getenv('HEADLESS','1')!='0')
            try:
                context=browser.new_context(locale='en-AE',timezone_id='Asia/Dubai')
                listing=context.new_page();detail=context.new_page()
                entries=discover(listing,limit);LOG.info('Checking %d ASINs',len(entries))
                accepted=[]
                for entry in entries:
                    d=enrich(detail,entry)
                    if not d:continue
                    now=time.time()
                    if qualify(d,store,now):accepted.append(d)
                    store.record(d,now)
                    time.sleep(random.uniform(.4,.9))
            finally:browser.close()
        accepted.sort(key=lambda d:max(d.historical_drop,d.competitor_advantage),reverse=True)
        count=0
        for d in accepted[:max_alerts]:
            if telegram(format_alert(d),args.dry_run):
                store.alert(d,time.time());count+=1
        LOG.info('Qualified %d, alerts %d',len(accepted),count)
    finally:store.close()

if __name__=='__main__':main()
