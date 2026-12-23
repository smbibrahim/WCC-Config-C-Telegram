import math
import os
import re
import threading
import time
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
lock = threading.Lock()
seen = {}

# TradingView {{ticker}} commonly returns symbols such as ICPUSDT.P or BTCUSDT.
# Accept any valid chart ticker instead of restricting the relay to ICP.
TICKER_RE = re.compile(r"^[A-Z0-9]{2,30}(?:\.[A-Z0-9]{1,5})?$")

# Binance USDⓈ-M symbol filters are the source of truth for price increments.
# Cache exchangeInfo briefly to avoid an API request on every TradingView alert.
_exchange_info_lock = threading.Lock()
_exchange_info_cache = {"expires_at": 0.0, "symbols": {}}
EXCHANGE_INFO_TTL_SECONDS = 3600

# Cornix entry execution mode. MARKET tells Cornix to enter immediately;
# LIMIT preserves the tick-rounded TradingView entry price.
CORNIX_ENTRY_MODE = os.getenv("CORNIX_ENTRY_MODE", "MARKET").strip().upper()
if CORNIX_ENTRY_MODE not in ("MARKET", "LIMIT"):
    raise RuntimeError("CORNIX_ENTRY_MODE must be MARKET or LIMIT")


def get_binance_symbol_rules(ticker):
    symbol = ticker.removesuffix(".P")
    now = time.monotonic()
    with _exchange_info_lock:
        if now >= _exchange_info_cache["expires_at"]:
            try:
                response = requests.get(
                    "https://fapi.binance.com/fapi/v1/exchangeInfo", timeout=8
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


@app.get("/health")
def health():
    return jsonify(ok=True)


def decode(data):
    ticker = data.get("ticker")
    if not isinstance(ticker, str) or not TICKER_RE.fullmatch(ticker):
        raise ValueError("invalid ticker")

    message = data["message"]
    if not isinstance(message, str):
        raise ValueError("invalid message")

    kind = message.split("|", 1)[0]

    # Pine has already substituted {{SYMBOL}} with the chart's BASE/QUOTE pair.
    # Forward the resulting /close BASE/QUOTE command unchanged (apart from newlines).
    if kind in ("WCC_CLOSE_LONG", "WCC_CLOSE_SHORT"):
        parts = message.split("|", 1)
        if len(parts) != 2 or not parts[1]:
            raise ValueError("invalid close message")
        return parts[1].replace("~", "\n")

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
        not math.isfinite(price)
        or price <= 0
        or not 0 < take_profit_pct < 100
        or not 0 < stop_loss_pct < 100
        or not 1 <= leverage_int <= 20
        or margin_mode not in ("Isolated", "Cross")
    ):
        raise ValueError("invalid parameters")

    direction = 1 if kind == "WCC_LONG" else -1
    rules = get_binance_symbol_rules(ticker)
    tick_size = rules["tick_size"]

    # Entry: nearest valid tick. TP/SL: round outward so the configured
    # reward/risk levels are not accidentally made closer by formatting.
    raw_tp = Decimal(str(price)) * (
        Decimal("1") + Decimal(str(direction)) * Decimal(str(take_profit_pct)) / Decimal("100")
    )
    raw_sl = Decimal(str(price)) * (
        Decimal("1") - Decimal(str(direction)) * Decimal(str(stop_loss_pct)) / Decimal("100")
    )
    values = {
        "entry": "Market" if CORNIX_ENTRY_MODE == "MARKET" else price_to_tick(price, tick_size, ROUND_HALF_UP),
        "tp": price_to_tick(raw_tp, tick_size, ROUND_CEILING if direction == 1 else ROUND_FLOOR),
        "sl": price_to_tick(raw_sl, tick_size, ROUND_FLOOR if direction == 1 else ROUND_CEILING),
        "leverage": str(leverage_int),
        "margin": margin_mode,
    }

    for key, value in values.items():
        template = template.replace("{" + key + "}", value)

    return template.replace("~", "\n")


@app.post("/webhook")
def webhook():
    try:
        data = request.get_json(force=True)
        message = decode(data)
        key = (
            data["ticker"],
            data["time"],
            data["order_id"],
            data["message"],
            data["price"],
        )
    except (ValueError, KeyError, TypeError, AttributeError):
        return jsonify(error="invalid payload"), 400

    with lock:
        now = time.monotonic()
        for old_key in list(seen):
            if now - seen[old_key] > 86400:
                del seen[old_key]

        if key in seen:
            return jsonify(ok=True, duplicate=True)

        try:
            response = requests.post(
                "https://api.telegram.org/bot"
                + os.environ["TELEGRAM_BOT_TOKEN"]
                + "/sendMessage",
                json={"chat_id": os.environ["TELEGRAM_CHAT_ID"], "text": message},
                timeout=8,
            )
            if not response.ok or not response.json().get("ok"):
                return jsonify(error="telegram rejected"), 502
        except (requests.RequestException, ValueError, KeyError):
            return jsonify(error="telegram unavailable"), 502

        seen[key] = now

    return jsonify(ok=True)
