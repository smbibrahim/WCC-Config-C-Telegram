import logging
import math
import os
import re
import threading
import time
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from queue import Queue

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("wcc-relay")

# TradingView webhook acceptance is kept separate from Telegram delivery.
# A single FIFO worker preserves entry -> close -> reverse-entry ordering.
delivery_queue = Queue()
state_lock = threading.Lock()
seen = {}
pending = set()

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
    return format(rounded_value, "f")

def decode(data):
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
        price = float(data["price"]) * float(price_multiplier)
        take_profit_pct = float(take_profit_pct)
        stop_loss_pct = float(stop_loss_pct)
        leverage_int = int(leverage)
    except (ValueError, TypeError, KeyError) as exc:
        raise ValueError("invalid entry parameters") from exc

    if (
        not math.isfinite(price) or price <= 0
        or not 0 < take_profit_pct < 100
        or not 0 < stop_loss_pct < 100
        or not 1 <= leverage_int <= 20
        or margin_mode not in ("Isolated", "Cross")
    ):
        raise ValueError("invalid parameters")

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
    for key, value in values.items():
        template = template.replace("{" + key + "}", value)
    return {"kind": kind, "text": template.replace("~", "\n")}

def telegram_send(text):
    payload = {"chat_id": os.environ["TELEGRAM_CHAT_ID"], "text": text}
    response = requests.post(
        "https://api.telegram.org/bot" + os.environ["TELEGRAM_BOT_TOKEN"] + "/sendMessage",
        json=payload,
        timeout=5,
    )
    response.raise_for_status()
    body = response.json()
    if not body.get("ok"):
        raise RuntimeError("Telegram rejected sendMessage")
    return body["result"]["message_id"]

def event_key(data):
    return (
        data["ticker"], data["time"], data["order_id"],
        data["message"], data["price"],
    )

def deliver_event(item):
    key = item["key"]
    symbol = normalize_symbol(item["data"]["ticker"])
    kind = item["decoded"]["kind"]
    try:
        # Retry transient Telegram/network failures without making TradingView
        # wait for Telegram's response.
        if kind in ("WCC_LONG", "WCC_SHORT"):
            for attempt in range(3):
                try:
                    telegram_send(item["decoded"]["text"])
                    break
                except (requests.RequestException, ValueError, KeyError, RuntimeError) as exc:
                    if attempt == 2:
                        raise
                    logger.warning("Telegram entry delivery attempt %s failed: %s", attempt + 1, exc)
                    time.sleep(0.5 * (2 ** attempt))
            direction = "LONG" if kind == "WCC_LONG" else "SHORT"
            logger.info("Entry delivered: %s %s", symbol, direction)

        else:
            # Symbol-scoped Cornix close; other pairs are unaffected.
            for attempt in range(3):
                try:
                    telegram_send(item["decoded"]["text"])
                    break
                except (requests.RequestException, ValueError, KeyError, RuntimeError) as exc:
                    if attempt == 2:
                        raise
                    logger.warning("Telegram close delivery attempt %s failed: %s", attempt + 1, exc)
                    time.sleep(0.5 * (2 ** attempt))
            logger.info("Symbol-specific close delivered: %s command=%s", symbol, item["decoded"]["text"])

        with state_lock:
            pending.discard(key)
            seen[key] = time.monotonic()

    except Exception:
        logger.exception("Webhook event delivery failed; event=%s kind=%s symbol=%s", key, kind, symbol)
        with state_lock:
            pending.discard(key)
        # TradingView has already received an HTTP acknowledgement. Keep a
        # failure log for operator action; do not silently broaden a close.

def delivery_worker():
    while True:
        item = delivery_queue.get()
        try:
            deliver_event(item)
        finally:
            delivery_queue.task_done()

_worker = threading.Thread(target=delivery_worker, name="telegram-delivery", daemon=True)
_worker.start()

@app.get("/health")
def health():
    return jsonify(ok=True, queue_depth=delivery_queue.qsize())

@app.post("/webhook")
def webhook():
    try:
        data = request.get_json(force=True)
        if not isinstance(data, dict):
            raise ValueError("invalid payload")
        decoded = decode(data)
        key = event_key(data)
    except (ValueError, KeyError, TypeError, AttributeError):
        return jsonify(error="invalid payload"), 400

    with state_lock:
        now = time.monotonic()
        for old_key in list(seen):
            if now - seen[old_key] > 86400:
                del seen[old_key]
        if key in seen or key in pending:
            return jsonify(ok=True, duplicate=True), 200
        pending.add(key)

    delivery_queue.put({"key": key, "data": data, "decoded": decoded})
    return jsonify(ok=True, queued=True), 202
