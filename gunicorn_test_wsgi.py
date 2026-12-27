"""Test-only WSGI app. No real Binance or Telegram connections are permitted."""
import json
import os
import threading
import time
from decimal import Decimal
import app as relay

app = relay.app
output = os.environ["WCC_TEST_CAPTURE_FILE"]
lock = threading.Lock()

def deny_network(*args, **kwargs):
    raise AssertionError("external network is disabled for Gunicorn tests")

relay.requests.get = deny_network
relay._refresh_symbol_rules = lambda ticker: None
relay.requests.post = deny_network
relay.get_binance_symbol_rules = lambda ticker: {"tick_size": Decimal("0.0001"), "status": "TRADING"}

def fake_telegram_send(text):
    # Hold an entry briefly so the close is queued while entry is in flight.
    if not text.startswith("/close "):
        time.sleep(0.15)
    with lock:
        with open(output, "a", encoding="utf-8") as f:
            f.write(json.dumps({"pid": os.getpid(), "text": text}) + "\n")
        return int(time.monotonic_ns() % 1000000000)
relay.telegram_send = fake_telegram_send
