#!/usr/bin/env python3
"""
F&O Session Cumulative RSI Scanner  (Upstox -> Telegram)

What it does
------------
* Builds the list of all NSE F&O stocks from Upstox's instrument file.
* 15 seconds after every 5-minute candle close (9:20:15, 9:25:15 ... 15:30:15 IST;
  the 9:20:15 scan uses the candle that closed at 9:20) it fetches today's
  5-minute candles for every stock, computes RSI(14) (Wilder, same as
  TradingView ta.rsi) and the SESSION CUMULATIVE RSI:
        RSI > 50  -> +RSI is added
        RSI < 50  -> -RSI is added
        RSI = 50  -> nothing
  The total restarts from zero every trading day.
* Counts green candles (close > open), red candles (close < open) and the
  green/red ratio.
* Sends the top 10 positive and top 10 negative cumulative-RSI stocks to Telegram:
        Serial, Stock, Cumulative RSI, Green/Red ratio, % change vs prev close
* Works if started mid-day (e.g. 9:41): it pulls the whole day so far and
  recomputes everything from 9:15.

Install:   pip install requests
Run:       python fno_rsi_scanner.py
Python 3.9+ required.
"""

import gzip
import html
import json
import logging
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, time as dtime
from urllib.parse import quote
from zoneinfo import ZoneInfo

import requests

# =============================================================================
# CONFIG  -- fill in the three placeholders below
# =============================================================================
UPSTOX_ACCESS_TOKEN = "PASTE_UPSTOX_ACCESS_TOKEN_HERE"   # expires every day, see notes
TELEGRAM_BOT_TOKEN = "PASTE_TELEGRAM_BOT_TOKEN_HERE"
TELEGRAM_CHAT_ID = "PASTE_TELEGRAM_CHAT_ID_HERE"

# --- Website feed (Firebase). Leave these four as PASTE_... to switch the website upload OFF ---
FIREBASE_DB_URL = "PASTE_FIREBASE_DATABASE_URL_HERE"    # e.g. https://myproject-default-rtdb.asia-southeast1.firebasedatabase.app
FIREBASE_API_KEY = "PASTE_FIREBASE_WEB_API_KEY_HERE"
FIREBASE_EMAIL = "PASTE_FIREBASE_LOGIN_EMAIL_HERE"      # the user you create in Firebase > Authentication
FIREBASE_PASSWORD = "PASTE_FIREBASE_LOGIN_PASSWORD_HERE"

# --- Cloud mode (GitHub Actions) -------------------------------------------------------------
# On GitHub the secrets arrive as environment variables and override the lines above.
# On your own PC none of these exist, so nothing changes and the script behaves as before.
def _env(name, default):
    return os.environ.get(name) or default

UPSTOX_ACCESS_TOKEN = _env("UPSTOX_ACCESS_TOKEN", UPSTOX_ACCESS_TOKEN)
TELEGRAM_BOT_TOKEN = _env("TELEGRAM_BOT_TOKEN", TELEGRAM_BOT_TOKEN)
TELEGRAM_CHAT_ID = _env("TELEGRAM_CHAT_ID", TELEGRAM_CHAT_ID)
FIREBASE_DB_URL = _env("FIREBASE_DB_URL", FIREBASE_DB_URL)
FIREBASE_API_KEY = _env("FIREBASE_API_KEY", FIREBASE_API_KEY)
FIREBASE_EMAIL = _env("FIREBASE_EMAIL", FIREBASE_EMAIL)
FIREBASE_PASSWORD = _env("FIREBASE_PASSWORD", FIREBASE_PASSWORD)

STOP_AFTER = os.environ.get("STOP_AFTER", "")                         # "HH:MM" IST: exit once the next scan would be later than this. Empty = never stop.
TELEGRAM_ENABLED = os.environ.get("TELEGRAM_ENABLED", "0") == "1"     # set to "1" (or True) to re-enable Telegram alerts
SKIP_FIRST_TELEGRAM = os.environ.get("SKIP_FIRST_TELEGRAM") == "1"    # the start-up catch-up scan updates the website only
EXIT_IF_NO_DATA = os.environ.get("EXIT_IF_NO_DATA") == "1"            # exit after 3 scans in a row with no market data (holiday)

RSI_LENGTH = 14
TOP_N = 10

# Ratio = bigger candle count / smaller candle count. With True, a letter shows which colour is bigger:
# "2.5R" = red candles are 2.5x the green ones, "1.8G" = green candles are 1.8x the red ones.
# Set to False to show just the number.
RATIO_SHOW_SIDE = True

# How bars below RSI 50 are counted:
#   "mirror": above 50 adds +RSI, below 50 subtracts (100 - RSI). Symmetric: RSI 80 = +80, RSI 20 = -80.
#   "raw":    above 50 adds +RSI, below 50 subtracts RSI.  RSI 80 = +80 but RSI 20 = only -20,
#             so stocks hovering just under 50 rank as more negative than really weak stocks.
#   "distance": every candle adds (RSI - 50). RSI 20 = -30, RSI 45 = -5, RSI 80 = +30.
#             Weaker always means more negative, and a stock at RSI 11 beats one at RSI 41.
CUM_MODE = "raw"

# Set to a stock symbol (e.g. "RELIANCE") to print its candle-by-candle RSI table in the console
# every scan, for comparing with the Pine indicator. Leave "" to switch off.
DEBUG_SYMBOL = ""
CANDLE_MINUTES = 5

RUN_DELAY_SECONDS = 15        # scan 15s after each candle close: 9:20:15 (for the 9:20 candle), 9:25:15 ...
MAX_REQ_PER_SEC = 6           # keep well inside Upstox rate limits
WORKERS = 6                   # parallel requests (they are still rate limited)
WARMUP_CALENDAR_DAYS = 7      # 7 calendar days safely covers weekends/holidays for prev_close
WARMUP_MAX_CANDLES = 150      # ~2 trading days of 5-min closes (< 0.001 RSI difference vs 400)
RVOL_LOOKBACK_DAYS = 8        # trading days for first 45-min average volume baseline
RVOL_CALENDAR_DAYS = 18       # calendar days fetched once in morning to guarantee >= 8 trading days
RVOL_WINDOW_MINUTES = 45      # 09:15 to 10:00 IST
RVOL_MIN_RATIO = 4.0          # show RVOL only when >= 4x
STALE_RETRIES = 2             # re-fetch stocks whose latest candle is not there yet
STALE_RETRY_WAIT = 5          # seconds between those retries

MARKET_OPEN = dtime(9, 15)
FIRST_RUN = dtime(9, 20)      # first candle closes at 9:20
MARKET_CLOSE = dtime(15, 30)
OPEN_RANGE_MINUTES = 10       # first 10 minutes (09:15 to 09:25 IST)
ORB_FILTER_START = dtime(10, 0)  # from 10:00 candle onward, stocks must stay beyond first 10m range

IST = ZoneInfo("Asia/Kolkata")
BASE_V3 = "https://api.upstox.com/v3"
INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"

# Curated minor-sector / theme map covering all NSE F&O stocks
SECTOR_GROUPS = {
    "Adani Group": ["ADANIENSOL", "ADANIENT", "ADANIGREEN", "ADANIPORTS", "ADANIPOWER", "AMBUJACEM"],
    "Defence": ["BDL", "BEL", "COCHINSHIP", "DATAPATTNS", "HAL", "MAZDOCK", "SOLARINDS"],
    "Railways": ["IRFC", "RVNL"],
    "Infra": ["LT", "NBCC"],
    "Wires & Cables": ["APARINDS", "KEI", "POLYCAB"],
    "PSU Bank": ["BANKBARODA", "BANKINDIA", "CANBK", "INDIANB", "MAHABANK", "PNB", "SBIN", "UNIONBANK"],
    "Pvt Bank": ["AUBANK", "AXISBANK", "BANDHANBNK", "CUB", "FEDERALBNK", "HDFCBANK", "ICICIBANK", "IDFCFIRSTB", "INDUSINDBK", "KARURVYSYA", "KOTAKBANK", "RBLBANK", "UJJIVANSFB", "YESBANK"],
    "NBFC / Lending": ["ABCAPITAL", "BAJAJFINSV", "BAJFINANCE", "CHOLAFIN", "JIOFIN", "LICHSGFIN", "LTF", "MANAPPURAM", "MUTHOOTFIN", "PFC", "PNBHOUSING", "RECLTD", "SBICARD", "SHRIRAMFIN"],
    "Capital Mkts": ["360ONE", "ANANDRATHI", "ANGELONE", "BSE", "CAMS", "CDSL", "HDFCAMC", "KFINTECH", "MCX", "MOTILALOFS", "NAM-INDIA"],
    "Insurance": ["HDFCLIFE", "ICICIGI", "ICICILIFE", "LICI", "MFSL", "POLICYBZR", "SBILIFE"],
    "IT": ["COFORGE", "HCLTECH", "INFY", "KPITTECH", "LTM", "MPHASIS", "OFSS", "PERSISTENT", "SAGILITY", "TATAELXSI", "TCS", "TECHM", "WIPRO"],
    "EMS": ["AMBER", "DIXON", "KAYNES", "PGEL", "SYRMA"],
    "Renewables": ["INOXWIND", "PREMIERENE", "SUZLON", "WAAREEENER"],
    "Power": ["JSWENERGY", "NHPC", "NTPC", "POWERGRID", "TATAPOWER"],
    "Power Equip / Cap Goods": ["ABB", "BHEL", "CGPOWER", "CUMMINSIND", "ENRIN", "GVT&D", "POWERINDIA", "SIEMENS"],
    "Oil & Gas": ["BPCL", "GAIL", "HINDPETRO", "IOC", "OIL", "ONGC", "PETRONET", "RELIANCE"],
    "Metals & Mining": ["APLAPOLLO", "COALINDIA", "HINDALCO", "HINDZINC", "JINDALSTEL", "JSWSTEEL", "NATIONALUM", "NMDC", "SAIL", "TATASTEEL", "VEDL"],
    "Auto & EV": ["ASHOKLEY", "ATHERENERG", "BAJAJ-AUTO", "EICHERMOT", "FORCEMOT", "HEROMOTOCO", "HYUNDAI", "M&M", "MARUTI", "TMPV", "TVSMOTOR"],
    "Auto Anc": ["BHARATFORG", "BOSCHLTD", "MOTHERSON", "SONACOMS", "TIINDIA", "UNOMINDA"],
    "Pharma": ["ALKEM", "AUROPHARMA", "BIOCON", "CIPLA", "DIVISLAB", "DRREDDY", "GLENMARK", "LAURUSLABS", "LUPIN", "MANKIND", "SUNPHARMA", "TORNTPHARM", "ZYDUSLIFE"],
    "Healthcare": ["APOLLOHOSP", "FORTIS", "MAXHEALTH"],
    "FMCG": ["BRITANNIA", "COLPAL", "DABUR", "GODFRYPHLP", "GODREJCP", "HINDUNILVR", "ITC", "MARICO", "NESTLEIND", "PATANJALI", "RADICO", "TATACONSUM", "UNITDSPR", "VBL"],
    "Retail / Lifestyle": ["DMART", "JUBLFOOD", "KALYANKJIL", "PAGEIND", "TITAN", "TRENT", "VMM"],
    "Consumer Durables / Bldg": ["ASIANPAINT", "ASTRAL", "BLUESTARCO", "CROMPTON", "HAVELLS", "PIDILITIND", "SUPREMEIND", "VOLTAS"],
    "New-Age Tech": ["ETERNAL", "NAUKRI", "NYKAA", "PAYTM", "SWIGGY"],
    "Realty": ["DLF", "GODREJPROP", "LODHA", "OBEROIRLTY", "PHOENIXLTD", "PRESTIGE"],
    "Cement": ["GRASIM", "SHREECEM", "ULTRACEMCO"],
    "Chemicals": ["ACUTAAS", "COROMANDEL", "NAVINFLUOR", "PIIND", "SRF", "UPL"],
    "Telecom": ["BHARTIARTL", "IDEA", "INDUSTOWER"],
    "Ports / Logistics / Travel": ["CONCOR", "DELHIVERY", "GMRAIRPORT", "INDHOTEL", "INDIGO"],
}
SECTOR_MAP = {sym: sec for sec, syms in SECTOR_GROUPS.items() for sym in syms}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("scanner")


# =============================================================================
# Helpers: time
# =============================================================================
def now_ist():
    return datetime.now(IST)


def floor5(dt):
    return dt.replace(minute=dt.minute - dt.minute % CANDLE_MINUTES, second=0, microsecond=0)


def next_run_time(now):
    """Next 'candle close + delay' moment inside market hours (weekdays)."""
    b = floor5(now - timedelta(seconds=RUN_DELAY_SECONDS)) + timedelta(minutes=CANDLE_MINUTES)
    while not (b.weekday() < 5 and FIRST_RUN <= b.time() <= MARKET_CLOSE):
        b += timedelta(minutes=CANDLE_MINUTES)
    return b + timedelta(seconds=RUN_DELAY_SECONDS)


# =============================================================================
# Helpers: HTTP with rate limiting
# =============================================================================
class RateLimiter:
    def __init__(self, per_sec):
        self.interval = 1.0 / per_sec
        self.lock = threading.Lock()
        self.next_time = 0.0

    def wait(self):
        with self.lock:
            now = time.monotonic()
            if now < self.next_time:
                sleep_for = self.next_time - now
                self.next_time += self.interval
            else:
                sleep_for = 0.0
                self.next_time = now + self.interval
        if sleep_for > 0:
            time.sleep(sleep_for)


LIMITER = RateLimiter(MAX_REQ_PER_SEC)
AUTH_FAILED = threading.Event()


def api_get(url):
    """GET an Upstox endpoint. Returns parsed JSON or None on failure."""
    if AUTH_FAILED.is_set():
        return None
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {UPSTOX_ACCESS_TOKEN}",
    }
    for attempt in range(4):
        LIMITER.wait()
        try:
            r = requests.get(url, headers=headers, timeout=20)
        except requests.RequestException as e:
            log.warning("Request error (%s): %s", url.split("/")[-4:], e)
            time.sleep(1 + attempt)
            continue
        if r.status_code == 200:
            try:
                return r.json()
            except ValueError:
                return None
        if r.status_code == 401:
            AUTH_FAILED.set()
            return None
        if r.status_code == 429:
            time.sleep(2 * (attempt + 1))
            continue
        if 500 <= r.status_code < 600:
            time.sleep(1 + attempt)
            continue
        log.warning("HTTP %s for %s: %s", r.status_code, url, r.text[:150])
        return None
    return None


def parse_candles(payload):
    """Upstox candle: [timestamp, open, high, low, close, volume, oi], newest first."""
    try:
        raw = payload["data"]["candles"]
    except (TypeError, KeyError):
        return []
    out = []
    for c in raw:
        try:
            ts = datetime.fromisoformat(c[0]).astimezone(IST)
            vol = float(c[5]) if len(c) > 5 and c[5] is not None else 0.0
            out.append((ts, float(c[1]), float(c[2]), float(c[3]), float(c[4]), vol))
        except (ValueError, TypeError, IndexError):
            continue
    out.sort(key=lambda x: x[0])
    return out


def fetch_many(fn, keys, *args):
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        return dict(zip(keys, ex.map(lambda k: fn(k, *args), keys)))


# =============================================================================
# Upstox data fetchers
# =============================================================================
def load_fno_stocks():
    """Returns {equity_instrument_key: symbol} for every F&O stock."""
    log.info("Downloading Upstox instrument list ...")
    r = requests.get(INSTRUMENTS_URL, timeout=180)
    r.raise_for_status()
    data = json.loads(gzip.decompress(r.content))
    stocks = {}
    for ins in data:
        if (
            ins.get("segment") == "NSE_FO"
            and ins.get("instrument_type") == "FUT"
            and ins.get("underlying_type") == "EQUITY"
        ):
            key, sym = ins.get("underlying_key"), ins.get("underlying_symbol")
            if key and sym:
                stocks[key] = sym
    log.info("Found %d F&O stocks", len(stocks))
    return stocks


def fetch_intraday(key):
    """Today's 5-minute candles so far. None on failure."""
    url = f"{BASE_V3}/historical-candle/intraday/{quote(key, safe='')}/minutes/{CANDLE_MINUTES}"
    payload = api_get(url)
    return None if payload is None else parse_candles(payload)


def fetch_warmup(key, today):
    """Returns (warm_closes, avg_45m_vol) from previous days' 5-min candles. None on failure."""
    to_d = (today - timedelta(days=1)).isoformat()
    from_d = (today - timedelta(days=RVOL_CALENDAR_DAYS)).isoformat()
    url = f"{BASE_V3}/historical-candle/{quote(key, safe='')}/minutes/{CANDLE_MINUTES}/{to_d}/{from_d}"
    payload = api_get(url)
    if payload is None:
        return None
    candles = [c for c in parse_candles(payload) if c[0].date() < today]
    rvol_cutoff = (datetime.combine(today, MARKET_OPEN) + timedelta(minutes=RVOL_WINDOW_MINUTES)).time()
    vol_by_day = {}
    for c in candles:
        if MARKET_OPEN <= c[0].time() < rvol_cutoff:
            d = c[0].date()
            vol_by_day[d] = vol_by_day.get(d, 0.0) + c[5]
    recent_days = sorted(vol_by_day)[-RVOL_LOOKBACK_DAYS:]
    avg_45m_vol = (sum(vol_by_day[d] for d in recent_days) / len(recent_days)) if recent_days else None
    if avg_45m_vol is not None and avg_45m_vol <= 0:
        avg_45m_vol = None
    return [c[4] for c in candles][-WARMUP_MAX_CANDLES:], avg_45m_vol


def fetch_prev_closes_batch(keys, today):
    """Fetches previous trading day's close for up to 500 stocks per call via v3 OHLC."""
    out = {}
    key_set = set(keys)
    for i in range(0, len(keys), 500):
        chunk = keys[i:i + 500]
        url = f"{BASE_V3}/market-quote/ohlc?instrument_key={quote(','.join(chunk), safe=',')}&interval=1d"
        payload = api_get(url)
        data = (payload or {}).get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            continue
        for dict_key, item in data.items():
            if not isinstance(item, dict):
                continue
            tok = item.get("instrument_token") or dict_key
            if tok not in key_set:
                continue
            prev = item.get("prev_ohlc")
            if not isinstance(prev, dict):
                continue
            try:
                ts_ms = float(prev["ts"])
                close = float(prev["close"])
            except (KeyError, TypeError, ValueError):
                continue
            if close > 0 and datetime.fromtimestamp(ts_ms / 1000.0, IST).date() < today:
                out[tok] = close
    return out


def fetch_prev_close(key, today):
    """Fallback: previous trading day's closing price from daily candles. None on failure."""
    to_d = (today - timedelta(days=1)).isoformat()
    from_d = (today - timedelta(days=WARMUP_CALENDAR_DAYS)).isoformat()
    url = f"{BASE_V3}/historical-candle/{quote(key, safe='')}/days/1/{to_d}/{from_d}"
    payload = api_get(url)
    if payload is None:
        return None
    candles = [c for c in parse_candles(payload) if c[0].date() < today]
    return candles[-1][4] if candles else None


class DayCache:
    """Things that only need fetching once per trading day."""

    def __init__(self):
        self.date = None
        self.warm = {}          # key -> list of previous closes
        self.avg_vol_45m = {}   # key -> average first-45m volume over last RVOL_LOOKBACK_DAYS trading days
        self.prev_close = {}    # key -> float


CACHE = DayCache()


def ensure_daily_cache(stocks, today):
    if CACHE.date != today:
        CACHE.date, CACHE.warm, CACHE.avg_vol_45m, CACHE.prev_close = today, {}, {}, {}
    need_warm = [k for k in stocks if k not in CACHE.warm]
    need_prev = [k for k in stocks if k not in CACHE.prev_close]
    if need_warm:
        log.info("Fetching RSI warm-up & 8-day 45m volume history for %d stocks ...", len(need_warm))
        for k, v in fetch_many(fetch_warmup, need_warm, today).items():
            if v is not None:
                CACHE.warm[k], CACHE.avg_vol_45m[k] = v
    if need_prev:
        log.info("Fetching previous close in batch for %d stocks ...", len(need_prev))
        CACHE.prev_close.update(fetch_prev_closes_batch(need_prev, today))
        missing_prev = [k for k in need_prev if k not in CACHE.prev_close]
        if missing_prev:
            log.info("Falling back to daily candles for %d stocks without batch prev_close ...", len(missing_prev))
            for k, v in fetch_many(fetch_prev_close, missing_prev, today).items():
                if v is not None:
                    CACHE.prev_close[k] = v


# =============================================================================
# Indicator maths
# =============================================================================
def _rsi_from(avg_gain, avg_loss):
    # Same rule as Pine's ta.rsi
    if avg_loss == 0:
        return 100.0
    if avg_gain == 0:
        return 0.0
    return 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)


def wilder_rsi(closes, n):
    """RSI with Wilder smoothing (RMA), identical to TradingView. None until n+1 closes."""
    out = [None] * len(closes)
    if len(closes) <= n:
        return out
    gains, losses = [], []
    for i in range(1, n + 1):
        d = closes[i] - closes[i - 1]
        gains.append(max(d, 0.0))
        losses.append(max(-d, 0.0))
    ag, al = sum(gains) / n, sum(losses) / n
    out[n] = _rsi_from(ag, al)
    for i in range(n + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        ag = (ag * (n - 1) + max(d, 0.0)) / n
        al = (al * (n - 1) + max(-d, 0.0)) / n
        out[i] = _rsi_from(ag, al)
    return out


def signed_value(r):
    """What one candle adds to the running total, depending on CUM_MODE."""
    if CUM_MODE == "distance":
        return r - 50.0                       # RSI 20 -> -30, RSI 45 -> -5, RSI 80 -> +30
    if r > 50:
        return r
    if r < 50:
        if CUM_MODE == "mirror":
            return -(100.0 - r)               # RSI 20 -> -80, RSI 45 -> -55
        return -r                             # "raw": RSI 20 -> -20, RSI 45 -> -45
    return 0.0


def analyse(sym, today_candles, warm_closes, prev_close, avg_45m_vol, boundary):
    """Session cumulative RSI + green/red stats + first-45m RVOL using only COMPLETED candles."""
    done = [
        c for c in today_candles
        if c[0].date() == boundary.date()
        and c[0] + timedelta(minutes=CANDLE_MINUTES) <= boundary
    ]
    if not done:
        return None

    closes = list(warm_closes) + [c[4] for c in done]
    rsis = wilder_rsi(closes, RSI_LENGTH)[-len(done):]

    cum = 0.0
    for r in rsis:
        if r is None:           # not enough history -> treated as 0 (like nz() in Pine)
            continue
        cum += signed_value(r)

    valid = [r for r in rsis if r is not None]
    avg_rsi = sum(valid) / len(valid) if valid else 50.0    # used only to order the negative list

    green = sum(1 for c in done if c[4] > c[1])
    red = sum(1 for c in done if c[4] < c[1])
    last_close = done[-1][4]
    chg = (last_close / prev_close - 1.0) * 100.0 if prev_close else None

    open_dt = datetime.combine(boundary.date(), MARKET_OPEN, IST)
    rvol_end = open_dt + timedelta(minutes=RVOL_WINDOW_MINUTES)
    rvol = None
    if boundary >= rvol_end and avg_45m_vol and avg_45m_vol > 0:
        vol_45m = sum(c[5] for c in done if open_dt <= c[0] < rvol_end)
        ratio = vol_45m / avg_45m_vol
        if ratio >= RVOL_MIN_RATIO:
            rvol = int(ratio + 0.5)

    # From 10:00 onward, keep only stocks that stayed > first-10m high (pos) or < first-10m low (neg)
    filter_start = datetime.combine(boundary.date(), ORB_FILTER_START, IST)
    pos_ok = neg_ok = True
    if boundary >= filter_start:
        orb_end = open_dt + timedelta(minutes=OPEN_RANGE_MINUTES)
        f10 = [c for c in done if open_dt <= c[0] < orb_end]
        after = [c for c in done if c[0] + timedelta(minutes=CANDLE_MINUTES) >= filter_start]
        if f10 and after:
            f10_high = max(c[2] for c in f10)
            f10_low = min(c[3] for c in f10)
            pos_ok = all(c[4] > f10_high for c in after)
            neg_ok = all(c[4] < f10_low for c in after)
        else:
            pos_ok = neg_ok = False

    return {
        "symbol": sym,
        "cum_rsi": cum,
        "avg_rsi": avg_rsi,
        "green": green,
        "red": red,
        "chg": chg,
        "last_close": last_close,
        "rvol": rvol,
        "pos_ok": pos_ok,
        "neg_ok": neg_ok,
    }


# =============================================================================
# Telegram
# =============================================================================
def send_telegram(text):
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        r = requests.post(url, json=payload, timeout=20)
        if r.status_code != 200:
            log.error("Telegram error %s: %s", r.status_code, r.text[:200])
            return False
        return True
    except requests.RequestException as e:
        log.error("Telegram request failed: %s", e)
        return False


def debug_print(sym, today_candles, warm_closes, boundary):
    """Prints the candle-by-candle table for ONE stock so you can compare it with the Pine indicator."""
    done = [
        c for c in today_candles
        if c[0].date() == boundary.date()
        and c[0] + timedelta(minutes=CANDLE_MINUTES) <= boundary
    ]
    if not done:
        return
    closes = list(warm_closes) + [c[4] for c in done]
    rsis = wilder_rsi(closes, RSI_LENGTH)[-len(done):]
    cum = 0.0
    print(f"--- {sym}: {len(warm_closes)} warm-up candles, {len(done)} candles today (completed only) ---")
    for c, r in zip(done, rsis):
        s = 0.0 if r is None else signed_value(r)
        cum += s
        rtxt = "n/a" if r is None else f"{r:.2f}"
        print(f"{c[0].strftime('%H:%M')}  O={c[1]:.2f} C={c[4]:.2f}  RSI={rtxt:>6}  signed={s:+7.2f}  cum={cum:+8.2f}")
    print("--- compare with the Pine table value of the bar that opens at the LAST time above ---")


def fmt_ratio(green, red):
    """Bigger candle count / smaller candle count (always >= 1.0), one decimal.
    The letter after the number says which colour is the bigger one (G or R)."""
    if green == 0 and red == 0:
        return "-"
    big, small = max(green, red), min(green, red)
    side = "" if (green == red or not RATIO_SHOW_SIDE) else ("G" if green > red else "R")
    value = "inf" if small == 0 else f"{big / small:.1f}"
    return value + side


def fmt_rows(rows):
    lines = []
    for i, r in enumerate(rows, 1):
        chg = "n/a" if r["chg"] is None else f"{r['chg']:+.2f}%"
        sym = html.escape(r["symbol"].ljust(12))   # pad first, then escape (M&M -> M&amp;M)
        lines.append(
            f"{i:>2}. {sym} {r['cum_rsi']:>+8.1f} "
            f"{fmt_ratio(r['green'], r['red']):>5} {chg:>8}"
        )
    return "\n".join(lines) if lines else "  (none)"


def build_message(boundary, positives, negatives, scanned, breadth=None):
    head = f"{'No':>2}  {'Stock':<12} {'CumRSI':>8} {'Ratio':>5} {'Chg':>8}"
    breadth_line = ""
    if breadth:
        parts = [f"Adv: <b>{breadth['adv']}</b>", f"Dec: <b>{breadth['dec']}</b>"]
        if breadth["unch"]:
            parts.append(f"Unch: <b>{breadth['unch']}</b>")
        breadth_line = " | ".join(parts) + "\n"
    return (
        f"<b>F&amp;O Cumulative RSI - {boundary.strftime('%H:%M')}</b>  "
        f"({scanned} stocks)\n"
        f"{breadth_line}\n"
        f"<b>Top {TOP_N} Positive</b>\n<pre>{head}\n{fmt_rows(positives)}</pre>\n"
        f"<b>Top {TOP_N} Negative</b>\n<pre>{head}\n{fmt_rows(negatives)}</pre>"
    )


# =============================================================================
# Ranking helpers (used by Telegram and the website)
# =============================================================================
def compute_rows(stocks, intraday, boundary):
    rows = []
    for k, sym in stocks.items():
        candles = intraday.get(k)
        if not candles:
            continue
        res = analyse(sym, candles, CACHE.warm.get(k, []), CACHE.prev_close.get(k),
                      CACHE.avg_vol_45m.get(k), boundary)
        if res:
            rows.append(res)
    return rows


def compute_breadth(rows):
    """Counts advancing, declining, unchanged and missing-prev-close stocks."""
    adv = dec = unch = na = 0
    for r in rows:
        chg = r["chg"]
        if chg is None:
            na += 1
        elif chg > 0:
            adv += 1
        elif chg < 0:
            dec += 1
        else:
            unch += 1
    return {"adv": adv, "dec": dec, "unch": unch, "na": na}


def pick_lists(rows):
    positives = sorted(
        (r for r in rows if r["cum_rsi"] > 0 and r.get("pos_ok", True)),
        key=lambda r: -r["cum_rsi"],
    )[:TOP_N]
    # Negative list: among stocks with a negative cumulative RSI, the TOP_N with the LOWEST average
    # session RSI (the really weak ones), weakest first. The cumulative RSI shown is unchanged.
    negatives = sorted(
        (r for r in rows if r["cum_rsi"] < 0 and r.get("neg_ok", True)),
        key=lambda r: r["avg_rsi"],
    )[:TOP_N]
    return positives, negatives


# =============================================================================
# Firebase: feed for the website
# =============================================================================
FB_TOKEN = {"value": None, "expires": 0.0}
FB_STATE = {"published_date": None}


def firebase_enabled():
    return not any(v.startswith("PASTE_") for v in
                   (FIREBASE_DB_URL, FIREBASE_API_KEY, FIREBASE_EMAIL, FIREBASE_PASSWORD))


def firebase_token():
    """Signs in with the email/password and returns a short-lived ID token (cached ~55 min)."""
    if FB_TOKEN["value"] and time.time() < FB_TOKEN["expires"]:
        return FB_TOKEN["value"]
    url = f"https://identitytoolkit.googleapis.com/v1/accounts:signInWithPassword?key={FIREBASE_API_KEY}"
    try:
        r = requests.post(url, json={"email": FIREBASE_EMAIL, "password": FIREBASE_PASSWORD,
                                     "returnSecureToken": True}, timeout=20)
    except requests.RequestException as e:
        log.error("Firebase sign-in request failed: %s", e)
        return None
    if r.status_code != 200:
        log.error("Firebase sign-in failed (%s): %s  -> check FIREBASE_API_KEY / EMAIL / PASSWORD",
                  r.status_code, r.text[:200])
        return None
    j = r.json()
    FB_TOKEN["value"] = j["idToken"]
    FB_TOKEN["expires"] = time.time() + max(300, int(j.get("expiresIn", "3600")) - 300)
    return FB_TOKEN["value"]


def firebase_put(path, payload):
    for attempt in range(2):
        token = firebase_token()
        if not token:
            return False
        try:
            r = requests.put(f"{FIREBASE_DB_URL.rstrip('/')}/{path}.json",
                             params={"auth": token}, json=payload, timeout=30)
        except requests.RequestException as e:
            log.error("Firebase write failed: %s", e)
            return False
        if r.status_code == 200:
            return True
        if r.status_code in (401, 403) and attempt == 0:
            FB_TOKEN["value"] = None            # token may have expired: sign in again and retry once
            continue
        log.error("Firebase write failed (%s): %s  -> check the database URL and the Rules",
                  r.status_code, r.text[:200])
        return False
    return False


def _row_dict(i, r, include_sec=True):
    big, small = max(r["green"], r["red"]), min(r["green"], r["red"])
    rv = -1.0 if big == 0 else (9999.0 if small == 0 else round(big / small, 4))   # number used for sorting
    out = {"n": i, "s": r["symbol"], "c": round(r["cum_rsi"], 1),
           "rt": fmt_ratio(r["green"], r["red"]), "rv": rv}
    if r["chg"] is not None:
        out["p"] = round(r["chg"], 2)
    if include_sec:
        sec = SECTOR_MAP.get(r["symbol"])
        if sec:
            out["sec"] = sec
    if i <= 5 and r.get("rvol") is not None:
        out["rv45"] = r["rvol"]
    return out


def build_sectors_summary(rows):
    """Top 5 positive (highest avg CumRSI) and top 5 negative (weak -> weakest avg CumRSI) sectors."""
    by_sec = {}
    for r in rows:
        sec = SECTOR_MAP.get(r["symbol"])
        if sec:
            by_sec.setdefault(sec, []).append(r)

    pos_secs, neg_secs = [], []
    for sec, items in by_sec.items():
        avg_cum = sum(r["cum_rsi"] for r in items) / len(items)
        chgs = [r["chg"] for r in items if r["chg"] is not None]
        entry = {"name": sec, "avg": round(avg_cum, 1), "n": len(items), "items": items}
        if chgs:
            entry["chg"] = round(sum(chgs) / len(chgs), 2)
        if avg_cum > 0:
            pos_secs.append(entry)
        elif avg_cum < 0:
            neg_secs.append(entry)

    pos_top = sorted(pos_secs, key=lambda x: -x["avg"])[:5]
    neg_top = sorted(neg_secs, key=lambda x: -x["avg"])[-5:]   # weak -> weakest

    def pack(sec_list, is_pos):
        out = []
        for s in sec_list:
            key_fn = (lambda r: -r["cum_rsi"]) if is_pos else (lambda r: r["avg_rsi"])
            ranked = sorted(s["items"], key=key_fn)[:TOP_N]
            d = {"name": s["name"], "avg": s["avg"], "n": s["n"],
                 "rows": [_row_dict(i, r, include_sec=False) for i, r in enumerate(ranked, 1)]}
            if "chg" in s:
                d["chg"] = s["chg"]
            out.append(d)
        return out

    return {"pos": pack(pos_top, True), "neg": pack(neg_top, False)}


def snapshot_dict(boundary, positives, negatives, scanned, ts, breadth=None, sectors=None):
    out = {
        "date": boundary.strftime("%Y-%m-%d"),
        "t": boundary.strftime("%H:%M"),
        "ts": int(ts),
        "total": scanned,
        "pos": [_row_dict(i, r) for i, r in enumerate(positives, 1)],
        "neg": [_row_dict(i, r) for i, r in enumerate(negatives, 1)],
    }
    if breadth is not None:
        out.update(breadth)
    if sectors is not None:
        out["secs"] = sectors
    return out


def publish_to_firebase(stocks, intraday, boundary, open_dt, positives, negatives, scanned, breadth, sectors):
    if not firebase_enabled():
        return
    key_of = lambda b: b.strftime("%Y%m%d_%H%M")
    today = boundary.date()
    if FB_STATE["published_date"] != today:
        # First upload today (or the script was restarted): rebuild EVERY 5-min block since the open
        # and replace whatever the website had, so a late start still shows the whole day.
        snaps = {}
        b = open_dt + timedelta(minutes=CANDLE_MINUTES)
        while b < boundary:
            rows = compute_rows(stocks, intraday, b)
            if rows:
                pos, neg = pick_lists(rows)
                br = compute_breadth(rows)
                snaps[key_of(b)] = snapshot_dict(b, pos, neg, len(rows), b.timestamp() + RUN_DELAY_SECONDS, br)
            b += timedelta(minutes=CANDLE_MINUTES)
        snaps[key_of(boundary)] = snapshot_dict(boundary, positives, negatives, scanned, time.time(), breadth, sectors)
        ok = firebase_put("scans", snaps)
        if ok:
            FB_STATE["published_date"] = today
        log.info("Website: uploaded %d blocks for the day (%s)", len(snaps), "ok" if ok else "FAILED, will retry next scan")
    else:
        ok = firebase_put(f"scans/{key_of(boundary)}",
                          snapshot_dict(boundary, positives, negatives, scanned, time.time(), breadth, sectors))
        log.info("Website: block %s %s", boundary.strftime("%H:%M"), "uploaded" if ok else "FAILED")


# =============================================================================
# One scan cycle
# =============================================================================
def run_cycle(stocks, telegram=True):
    """Returns "ok", "nodata", "auth" or "early" (no completed candle yet)."""
    now = now_ist()
    boundary = floor5(now)
    close_dt = datetime.combine(boundary.date(), MARKET_CLOSE, IST)
    if boundary > close_dt:
        boundary = close_dt
    today = boundary.date()
    open_dt = datetime.combine(today, MARKET_OPEN, IST)
    expected_last = boundary - timedelta(minutes=CANDLE_MINUTES)   # start of newest completed candle
    if expected_last < open_dt:
        log.info("No completed candle yet.")
        return "early"

    ensure_daily_cache(stocks, today)
    if AUTH_FAILED.is_set():
        return "auth"

    keys = list(stocks)
    intraday = {}
    pending = keys
    for attempt in range(STALE_RETRIES + 1):
        fetched = fetch_many(fetch_intraday, pending)
        stale = []
        for k, candles in fetched.items():
            if candles is not None:
                intraday[k] = candles
            if candles is None or not any(c[0] == expected_last for c in candles):
                stale.append(k)
        if attempt == 0:
            with_data = sum(1 for v in intraday.values() if v)
            if with_data < 5:
                log.warning("No intraday data returned (market holiday or API issue?). Skipping.")
                return "nodata"
        if AUTH_FAILED.is_set() or not stale:
            break
        if attempt < STALE_RETRIES:
            log.info("%d stocks missing the %s candle, retrying in %ds",
                     len(stale), expected_last.strftime("%H:%M"), STALE_RETRY_WAIT)
            time.sleep(STALE_RETRY_WAIT)
        pending = stale
    if stale and not AUTH_FAILED.is_set():
        log.warning("%d stocks still missing the latest candle; using what is available.", len(stale))

    rows = compute_rows(stocks, intraday, boundary)
    if not rows:
        # e.g. a market holiday where the API returns an empty list or an older day's candles
        log.warning("No candles dated today for any stock (market holiday?). Skipping.")
        return "nodata"

    missing_warm = sum(1 for k in stocks if k not in CACHE.warm)
    if missing_warm:
        log.warning("%d stocks have NO warm-up history, so their RSI starts only after %d candles today "
                    "and the first %d candles count as 0 (Pine would count them). Their totals will differ.",
                    missing_warm, RSI_LENGTH, RSI_LENGTH)
    if DEBUG_SYMBOL:
        for k, sym in stocks.items():
            if sym == DEBUG_SYMBOL and intraday.get(k):
                debug_print(sym, intraday[k], CACHE.warm.get(k, []), boundary)

    positives, negatives = pick_lists(rows)
    breadth = compute_breadth(rows)

    if TELEGRAM_ENABLED and telegram:
        ok = send_telegram(build_message(boundary, positives, negatives, len(rows), breadth))
        tg_status = "sent" if ok else "FAILED"
    else:
        tg_status = "off" if not TELEGRAM_ENABLED else "skipped (start-up scan)"
    log.info("Cycle %s done: %d stocks scanned (Adv %d / Dec %d / Unch %d), Telegram %s",
             boundary.strftime("%H:%M"), len(rows), breadth["adv"], breadth["dec"], breadth["unch"], tg_status)

    try:
        sectors = build_sectors_summary(rows)
        publish_to_firebase(stocks, intraday, boundary, open_dt, positives, negatives, len(rows), breadth, sectors)
    except Exception:
        log.exception("Website upload failed")      # never let the website break the Telegram alerts
    return "ok"


# =============================================================================
# Main loop
# =============================================================================
def sleep_until(target):
    while True:
        remaining = (target - now_ist()).total_seconds()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 30))


def main():
    if UPSTOX_ACCESS_TOKEN.startswith("PASTE_"):
        print("Please fill UPSTOX_ACCESS_TOKEN at the top of the file.")
        sys.exit(1)
    if TELEGRAM_ENABLED and any(v.startswith("PASTE_") for v in (TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID)):
        print("Please fill TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID at the top of the file.")
        sys.exit(1)
    if not firebase_enabled():
        log.info("Firebase settings are not filled in -> website upload is OFF.")

    stocks, stocks_date = {}, None

    def refresh_stocks():
        nonlocal stocks, stocks_date
        today = now_ist().date()
        if stocks_date != today or not stocks:
            try:
                stocks = load_fno_stocks()
                stocks_date = today
            except Exception as e:      # keep old list if download fails
                log.error("Could not load instruments: %s", e)
                if not stocks:
                    raise

    empty_in_a_row = 0
    stop_dt = None
    if STOP_AFTER:
        hh, mm = STOP_AFTER.split(":")
        stop_dt = datetime.combine(now_ist().date(), dtime(int(hh), int(mm)), IST)

    def safe_cycle(telegram=True):
        nonlocal empty_in_a_row
        refresh_stocks()
        status = None
        try:
            status = run_cycle(stocks, telegram)
        except Exception:
            log.exception("Cycle failed")
        if AUTH_FAILED.is_set():
            if TELEGRAM_ENABLED:
                send_telegram("Upstox access token is invalid or expired. Generate a new token and restart the script.")
            log.error("Upstox auth failed (401). Exiting.")
            sys.exit(1)
        if status == "nodata":
            empty_in_a_row += 1
        elif status == "ok":
            empty_in_a_row = 0
        if EXIT_IF_NO_DATA and empty_in_a_row >= 3:
            log.info("No market data for 3 scans in a row (market holiday?). Exiting.")
            sys.exit(0)

    now = now_ist()
    if now.weekday() < 5 and now.time() >= FIRST_RUN:
        log.info("Started mid-session: running an immediate scan from the start of the day.")
        safe_cycle(telegram=not SKIP_FIRST_TELEGRAM)

    while True:
        target = next_run_time(now_ist())
        if stop_dt and target > stop_dt:
            log.info("Next scan (%s) is after STOP_AFTER %s. Finished.", target.strftime("%a %H:%M"), STOP_AFTER)
            return
        log.info("Next scan at %s", target.strftime("%a %d-%b %H:%M:%S"))
        sleep_until(target)
        safe_cycle()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Stopped.")
