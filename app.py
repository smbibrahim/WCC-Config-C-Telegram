import logging
import math
import os
import re
import threading
import time
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from queue import Queue, Empty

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
# Telegram message IDs for the currently active signal, keyed by normalized
# Binance symbol and direction. This is deliberately fail-closed: if the
# mapping is unavailable, never fall back to /close SYMBOL (which is global
# for every active signal of that symbol in the Cornix channel).
active_signal_messages = {}

TICKER_RE = re.compile(r"^[A-Z0-9]{2,30}(?:\\.[A-Z0-9]{1,5})?$")
EXCHANGE_INFO_TTL_SECONDS = 3600
_exchange_info_lock = threading.Lock()
_exchange_info_cache = {"expires_at": 0.0, "symbols": {}}

def normalize_symbol(ticker):
    return ticker.removesuffix(".P")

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
    return format(ticks * tick_size, "f")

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
        # Keep the supplied close command as a payload for parsing, but the
        # worker sends /close as a reply to the exact original signal message.
        return {"kind": kind, "text": parts[1].replace("~", "\\n")}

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
    return {"kind": kind, "text": template.replace("~", "\\n")}

def telegram_send(text, reply_to_message_id=None):
    payload = {"chat_id": os.environ["TELEGRAM_CHAT_ID"], "text": text}
    if reply_to_message_id is not None:
        payload["reply_to_message_id"] = reply_to_message_id
        payload["allow_sending_without_reply"] = False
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
            message_id = None
            for attempt in range(3):
                try:
                    message_id = telegram_send(item["decoded"]["text"])
                    break
                except (requests.RequestException, ValueError, KeyError, RuntimeError) as exc:
                    if attempt == 2:
                        raise
                    logger.warning("Telegram entry delivery attempt %s failed: %s", attempt + 1, exc)
                    time.sleep(0.5 * (2 ** attempt))
            direction = "LONG" if kind == "WCC_LONG" else "SHORT"
            with state_lock:
                active_signal_messages[(symbol, direction)] = message_id
            logger.info("Entry delivered: %s %s telegram_message_id=%s", symbol, direction, message_id)

        else:
            direction = "LONG" if kind == "WCC_CLOSE_LONG" else "SHORT"
            map_key = (symbol, direction)
            with state_lock:
                reply_to = active_signal_messages.get(map_key)
            if reply_to is None:
                # Never use /close SYMBOL here: Cornix documents that as a
                # global close for every active signal of that symbol.
                raise RuntimeError(
                    "no stored Cornix signal message ID for %s %s; refusing unsafe global close" %
                    (symbol, direction)
                )

            close_message_id = None
            for attempt in range(3):
                try:
                    close_message_id = telegram_send("/close", reply_to_message_id=reply_to)
                    break
                except (requests.RequestException, ValueError, KeyError, RuntimeError) as exc:
                    if attempt == 2:
                        raise
                    logger.warning("Telegram close delivery attempt %s failed: %s", attempt + 1, exc)
                    time.sleep(0.5 * (2 ** attempt))
            with state_lock:
                active_signal_messages.pop(map_key, None)
            logger.info(
                "Specific Cornix signal close delivered: %s %s reply_to=%s close_message_id=%s",
                symbol, direction, reply_to, close_message_id,
            )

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
