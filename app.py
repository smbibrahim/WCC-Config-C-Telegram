import math
import os
import re
import threading
import time

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
lock = threading.Lock()
seen = {}

# TradingView {{ticker}} commonly returns symbols such as ICPUSDT.P or BTCUSDT.
# Accept any valid chart ticker instead of restricting the relay to ICP.
TICKER_RE = re.compile(r"^[A-Z0-9]{2,30}(?:\.[A-Z0-9]{1,5})?$")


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
    values = {
        "entry": f"{price:.3f}",
        "tp": f"{price * (1 + direction * take_profit_pct / 100):.3f}",
        "sl": f"{price * (1 - direction * stop_loss_pct / 100):.3f}",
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
