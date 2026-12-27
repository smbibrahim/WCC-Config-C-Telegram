import logging
import hashlib
import json
import sqlite3
import os
import re
import threading
import time
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from contextlib import closing

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("wcc-relay")

# TradingView webhook acceptance is kept separate from Telegram delivery.
# Workers preserve entry -> close -> reverse-entry ordering within each symbol.
DB_PATH = "/tmp/wcc-config-c-v2.sqlite3"
WORKERS = 3
IDLE_POLL_SECONDS = 0.25
_database_ready = False

TICKER_RE = re.compile(r"^[A-Z0-9]{2,30}(?:[.][A-Z0-9]{1,5})?$")
EXCHANGE_INFO_TTL_SECONDS = 3600
_exchange_info_lock = threading.Lock()
_exchange_info_cache = {"expires_at": 0.0, "symbols": {}}

def normalize_symbol(ticker):
    return ticker.removesuffix(".P")


def cornix_symbol_from_ticker(ticker):
    """Convert a TradingView/Binance symbol such as BTCUSDT.P to BTC/USDT."""
    symbol = normalize_symbol(ticker)
    quote_assets = ("USDT", "USDC", "BUSD", "FDUSD", "TUSD", "BTC", "ETH", "BNB")
    for quote in sorted(quote_assets, key=len, reverse=True):
        if symbol.endswith(quote) and len(symbol) > len(quote):
            return f"{symbol[:-len(quote)]}/{quote}"
    raise ValueError("cannot resolve TradingView ticker to a Cornix base/quote symbol")

def get_binance_symbol_rules(ticker):
    symbol = normalize_symbol(ticker)
    now = time.monotonic()
    with _exchange_info_lock:
        if now >= _exchange_info_cache["expires_at"]:
            try:
                response = requests.get(
                    "https://fapi.binance.com/fapi/v1/exchangeInfo", timeout=5
                )
                response.raise_for_status()
                payload = response.json()
                symbols = {}
                for item in payload.get("symbols", []):
                    price_filter = next(
                        (f for f in item.get("filters", []) if f.get("filterType") == "PRICE_FILTER"),
                        None,
                    )
                    if price_filter and price_filter.get("tickSize"):
                        symbols[item["symbol"]] = {
                            "tick_size": Decimal(price_filter["tickSize"]),
                            "status": item.get("status"),
                        }
                _exchange_info_cache["symbols"] = symbols
                _exchange_info_cache["expires_at"] = now + EXCHANGE_INFO_TTL_SECONDS
            except (requests.RequestException, ValueError, KeyError, InvalidOperation) as exc:
                raise ValueError("could not retrieve Binance symbol price rules") from exc

        rules = _exchange_info_cache["symbols"].get(symbol)
        if rules is None:
            raise ValueError("ticker is not a listed Binance USD-M futures symbol")
        if rules["status"] != "TRADING":
            raise ValueError("Binance futures symbol is not currently trading")
        return rules

def price_to_tick(value, tick_size, rounding=ROUND_HALF_UP):
    value = Decimal(str(value))
    tick_size = Decimal(str(tick_size))
    if not value.is_finite() or value <= 0 or not tick_size.is_finite() or tick_size <= 0:
        raise ValueError("invalid price or tick size")
    ticks = (value / tick_size).to_integral_value(rounding=rounding)
    rounded_value = (ticks * tick_size).quantize(tick_size)
    if rounded_value <= 0:
        raise ValueError("price rounds to zero")
    return format(rounded_value, "f")

def decode(data, validate_only=False):
    ticker = data.get("ticker")
    if not isinstance(ticker, str) or not TICKER_RE.fullmatch(ticker):
        raise ValueError("invalid ticker")
    message = data.get("message")
    if not isinstance(message, str):
        raise ValueError("invalid message")

    kind = message.split("|", 1)[0]
    if kind in ("WCC_CLOSE_LONG", "WCC_CLOSE_SHORT"):
        parts = message.split("|", 1)
        if len(parts) != 2 or not parts[1].strip():
            raise ValueError("invalid close message")
        # Pine uses the Cornix placeholder /close {{SYMBOL}} for both
        # long and short exits. Resolve it from TradingView's webhook ticker;
        # only the final symbol-scoped Cornix command is forwarded to Telegram.
        command = parts[1].replace("~", chr(10)).strip()
        command_parts = command.split()
        if len(command_parts) != 2 or command_parts[0] != "/close":
            raise ValueError("invalid symbol-specific close command")

        requested_symbol = command_parts[1]
        expected_symbol = cornix_symbol_from_ticker(ticker)
        if requested_symbol != "{{SYMBOL}}" and requested_symbol.replace("/", "") != normalize_symbol(ticker):
            raise ValueError("close command symbol does not match TradingView ticker")
        return {"kind": kind, "text": f"/close {expected_symbol}"}

    if kind not in ("WCC_LONG", "WCC_SHORT"):
        raise ValueError("unsupported signal")

    try:
        _, take_profit_pct, stop_loss_pct, leverage, margin_mode, price_multiplier, template = message.split("|", 6)
        price = Decimal(str(data["price"])) * Decimal(price_multiplier)
        take_profit_pct = Decimal(take_profit_pct)
        stop_loss_pct = Decimal(stop_loss_pct)
        leverage_int = int(leverage)
    except (ValueError, TypeError, KeyError, InvalidOperation) as exc:
        raise ValueError("invalid entry parameters") from exc

    if (
        not price.is_finite() or price <= 0
        or not take_profit_pct.is_finite() or not 0 < take_profit_pct < 100
        or not stop_loss_pct.is_finite() or not 0 < stop_loss_pct < 100
        or not 1 <= leverage_int <= 20
        or margin_mode not in ("Isolated", "Cross")
    ):
        raise ValueError("invalid parameters")

    if validate_only:
        return {"kind": kind}
    direction = 1 if kind == "WCC_LONG" else -1
    rules = get_binance_symbol_rules(ticker)
    tick_size = rules["tick_size"]
    raw_tp = Decimal(str(price)) * (
        Decimal("1") + Decimal(str(direction)) * Decimal(str(take_profit_pct)) / Decimal("100")
    )
    raw_sl = Decimal(str(price)) * (
        Decimal("1") - Decimal(str(direction)) * Decimal(str(stop_loss_pct)) / Decimal("100")
    )
    values = {
        "entry": price_to_tick(price, tick_size, ROUND_HALF_UP),
        "tp": price_to_tick(raw_tp, tick_size, ROUND_CEILING if direction == 1 else ROUND_FLOOR),
        "sl": price_to_tick(raw_sl, tick_size, ROUND_FLOOR if direction == 1 else ROUND_CEILING),
        "leverage": str(leverage_int),
        "margin": margin_mode,
    }
    e,t,l = map(Decimal, (values["entry"], values["tp"], values["sl"]))
    if not (l < e < t if direction == 1 else t < e < l):
        raise ValueError("rounded targets do not bracket entry")
    template = template.replace("{{SYMBOL}}", cornix_symbol_from_ticker(ticker))
    for key, value in values.items():
        template = template.replace("{" + key + "}", value)
    return {"kind": kind, "text": template.replace("~", "\n")}


def connect():
    db = sqlite3.connect(DB_PATH, timeout=1.0, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=1000")
    db.execute("PRAGMA synchronous=FULL")
    return db

def init_db():
    global _database_ready
    _database_ready = False
    with closing(connect()) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("""CREATE TABLE IF NOT EXISTS events (
            seq INTEGER PRIMARY KEY, event_id TEXT UNIQUE NOT NULL,
            symbol TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued', received REAL NOT NULL,
            detail TEXT, telegram_id INTEGER)""")
        db.execute("CREATE INDEX IF NOT EXISTS event_order ON events(symbol, seq, status)")
        # A crash during an HTTP send cannot prove whether Telegram accepted it.
        # Never automatically replay an ambiguous send, or later signals for that pair.
        db.execute("UPDATE events SET status='uncertain', detail='Interrupted during processing; reconcile before replay' WHERE status='sending'")
    _database_ready = True

def event_key(data):
    fields = [data[k] for k in ("ticker", "time", "order_id", "message", "price")]
    if any(not isinstance(v, (str,int,Decimal)) for v in fields):
        raise ValueError("invalid event fields")
    # JSON numeric and string representations of the same fill must hash identically.
    price = Decimal(str(fields[4]))
    if not price.is_finite() or price <= 0:
        raise ValueError("invalid fill price")
    fields[4] = format(price.normalize(), "f")
    return hashlib.sha256(json.dumps(fields, separators=(",",":"), default=str).encode()).hexdigest()

def enqueue(data):
    kind = decode(data, validate_only=True)["kind"]
    key = event_key(data)
    with closing(connect()) as db:
        cur = db.execute("INSERT OR IGNORE INTO events(event_id,symbol,kind,payload,received) VALUES(?,?,?,?,?)",
            (key, normalize_symbol(data["ticker"]), kind, json.dumps(data, default=str), time.time()))
        return key, cur.rowcount == 1

def claim():
    with closing(connect()) as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""SELECT * FROM events a WHERE status='queued' AND NOT EXISTS
            (SELECT 1 FROM events b WHERE b.symbol=a.symbol AND b.seq<a.seq
            AND b.status IN ('queued','sending','failed','uncertain')) ORDER BY seq LIMIT 1""").fetchone()
        if row:
            db.execute("UPDATE events SET status='sending' WHERE seq=?", (row["seq"],))
        db.execute("COMMIT")
        return row

def finish(row, status, detail=None, message_id=None):
    with closing(connect()) as db:
        db.execute("UPDATE events SET status=?,detail=?,telegram_id=? WHERE seq=?",
                   (status,detail,message_id,row["seq"]))
    logger.info("event=%s symbol=%s kind=%s status=%s message_id=%s latency_ms=%.1f",
                row["event_id"][:16],row["symbol"],row["kind"],status,message_id,
                (time.time()-row["received"])*1000)

class DeliveryUncertain(Exception):
    pass

def telegram_send(text):
    payload = {"chat_id": os.environ["TELEGRAM_CHAT_ID"], "text": text}
    url = "https://api.telegram.org/bot" + os.environ["TELEGRAM_BOT_TOKEN"] + "/sendMessage"
    for attempt in range(3):
        try:
            response = requests.post(url, json=payload, timeout=5)
        except requests.RequestException:
            # Do not retry a possibly accepted send.
            raise DeliveryUncertain("Telegram transport outcome unknown") from None
        if response.status_code == 429:
            if attempt < 2:
                try:
                    delay = int(response.json().get("parameters",{}).get("retry_after",1))
                except (ValueError, TypeError):
                    delay = 1
                time.sleep(min(max(delay,1),60))
                continue
            raise ValueError("Telegram rate limit exhausted")
        if response.status_code >= 500:
            raise DeliveryUncertain("Telegram server outcome unknown")
        if response.status_code != 200:
            raise ValueError("Telegram rejected request")
        try:
            body = response.json()
            if body.get("ok") is not True:
                raise ValueError("Telegram rejected send")
            return int(body["result"]["message_id"])
        except (ValueError, TypeError, KeyError):
            raise DeliveryUncertain("Telegram acknowledgement invalid") from None

def process(row):
    try:
        data = json.loads(row["payload"])
        # Explicit reversal detection is informational only: no Cornix fill
        # acknowledgement is available, so do not invent a close command.
        prev = str(data.get("prev_market_position","")).lower()
        if (prev,row["kind"]) in (("long","WCC_SHORT"),("short","WCC_LONG")):
            logger.warning("explicit reversal event=%s; Cornix reversal must be configured and verified",row["event_id"][:16])
        decoded = decode(data)
    except Exception:
        finish(row,"failed","Invalid payload or symbol metadata")
        return
    try:
        message_id = telegram_send(decoded["text"])
        finish(row,"sent",message_id=message_id)
    except DeliveryUncertain:
        finish(row,"uncertain","Telegram outcome unknown; manual reconciliation required")
    except Exception:
        finish(row,"failed","Telegram delivery rejected or unavailable")

def worker():
    while True:
        try:
            row = claim()
            if row is None:
                time.sleep(IDLE_POLL_SECONDS)
            else:
                process(row)
        except Exception:
            logger.error("Queue worker error; will retry polling")
            time.sleep(1)

@app.get("/")
@app.get("/health")
def health():
    # Render's readiness probe must not contend with queue workers for SQLite.
    # Only mark ready after schema initialization has succeeded.
    if not _database_ready:
        return jsonify(ok=False), 503
    return jsonify(ok=True), 200

@app.get("/status")
def queue_status():
    # Separate diagnostics retain the queue counts; a database failure is explicit.
    if not _database_ready:
        return jsonify(ok=False, error="queue not initialized"), 503
    try:
        with closing(connect()) as db:
            counts = dict(db.execute("SELECT status,count(*) FROM events GROUP BY status").fetchall())
    except sqlite3.Error:
        logger.error("Queue diagnostics unavailable")
        return jsonify(ok=False, error="queue unavailable"), 503
    return jsonify(ok=True, queue_depth=counts.get("queued",0), sending=counts.get("sending",0),
                   failed=counts.get("failed",0), uncertain=counts.get("uncertain",0)), 200

@app.post("/webhook")
def webhook():
    try:
        data = json.loads(request.get_data(), parse_float=Decimal)
        if not isinstance(data,dict):
            raise ValueError("invalid payload")
        key, inserted = enqueue(data)
    except (ValueError, KeyError, TypeError, AttributeError, InvalidOperation):
        return jsonify(error="invalid payload"),400
    except sqlite3.Error:
        logger.error("Webhook queue unavailable")
        return jsonify(error="queue unavailable"),503
    logger.info("webhook event=%s ticker=%s duplicate=%s",key[:16],data["ticker"],not inserted)
    return (jsonify(ok=True,queued=True),202) if inserted else (jsonify(ok=True,duplicate=True),200)

if os.getenv("WCC_DISABLE_WORKERS") != "1":
    logger.info("WCC V2 using ephemeral SQLite; redeploys may clear queued alerts and duplicate history")
    init_db()
    for n in range(WORKERS):
        threading.Thread(target=worker,name=f"wcc-worker-{n}",daemon=True).start()
