import logging
import hashlib
import json
from collections import Counter, deque
import os
import re
import queue
from email.utils import parsedate_to_datetime
import threading
import time
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("wcc-relay")

# TradingView webhook acceptance is kept separate from Telegram delivery.
# Workers preserve entry -> close -> reverse-entry ordering within each symbol.
WORKERS = 4  # three general workers plus one reserved for eligible closes
MAX_PENDING = 4096
MAX_HISTORY = 20000
DEDUP_TTL_SECONDS = 86400
app.config["MAX_CONTENT_LENGTH"] = 16384
_queue_lock = threading.Condition()
_events = {}
_pending_by_symbol = {}
_sent_history = deque()
_next_seq = 0
_queue_ready = True
_worker_start_lock = threading.Lock()
_worker_pid = None
_delivery_threads = []

class QueueCapacityError(Exception):
    pass

TICKER_RE = re.compile(r"^[A-Z0-9]{2,30}(?:[.][A-Z0-9]{1,5})?$")
EXCHANGE_INFO_TTL_SECONDS = 3600
MAX_METADATA_AGE_SECONDS = 86400
METADATA_COLD_WAIT_SECONDS = 5
RELAY_VERSION = "2.5"
_exchange_info_lock = threading.Lock()
_exchange_info_cache = {"expires_at": 0.0, "symbols": {}}
_metadata_thread = None
_metadata_ready = threading.Event()
_metadata_wake = threading.Event()
_failure_notices = queue.Queue(maxsize=256)
_notice_thread = None
_http_local = threading.local()
_latency_lock = threading.Lock()
_latency = {name: deque(maxlen=2048) for name in ("ingress", "entry_total", "close_total", "queue", "decode", "telegram")}

def record_latency(name, milliseconds):
    with _latency_lock:
        _latency[name].append(milliseconds)

def latency_snapshot():
    with _latency_lock:
        samples = {name: list(values) for name, values in _latency.items()}
    result = {}
    for name, values in samples.items():
        if not values:
            result[name] = {"count": 0}
            continue
        values.sort()
        n = len(values)
        result[name] = {"count": n, "avg_ms": round(sum(values)/n, 3),
                        "min_ms": round(values[0], 3), "max_ms": round(values[-1], 3),
                        "p95_ms": round(values[(95*n+99)//100-1], 3),
                        "p99_ms": round(values[(99*n+99)//100-1], 3)}
    return result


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

class MetadataUnavailable(ValueError):
    pass


def _retry_after_seconds(response, default):
    """Honor both seconds and HTTP-date Retry-After without retrying early."""
    try:
        raw = response.headers.get("Retry-After")
        if raw is None:
            return default
        try:
            seconds = float(raw)
        except (ValueError, TypeError):
            seconds = parsedate_to_datetime(raw).timestamp() - time.time()
        if not (0 <= seconds < float("inf")):
            return default
        return max(1, seconds)
    except (ValueError, TypeError, AttributeError, OverflowError):
        return default


def _usable_cache(cache=None):
    cache = _exchange_info_cache if cache is None else cache
    verified = cache.get("verified_at")
    return verified is not None and time.monotonic() - verified <= MAX_METADATA_AGE_SECONDS


def _cached_rules(ticker, cache):
    if not _usable_cache(cache):
        raise MetadataUnavailable("Binance metadata unavailable: no recent verified snapshot")
    rules = cache["symbols"].get(normalize_symbol(ticker))
    if rules is None:
        raise ValueError("ticker is not a listed Binance USD-M futures symbol")
    if rules["status"] != "TRADING":
        raise ValueError("Binance futures symbol is not currently trading")
    return rules


def _refresh_symbol_rules(ticker):
    with _exchange_info_lock:
        now = time.monotonic()
        cache = _exchange_info_cache
        if now >= cache["expires_at"] and now >= cache.get("retry_at", 0):
            failure = "unknown"
            for attempt in range(3):
                try:
                    response = requests.get(
                        "https://fapi.binance.com/fapi/v1/exchangeInfo", timeout=5
                    )
                    response.raise_for_status()
                    payload = response.json()
                    symbols = {}
                    for item in payload["symbols"]:
                        price_filter = next(
                            (f for f in item.get("filters", []) if f.get("filterType") == "PRICE_FILTER"),
                            None,
                        )
                        if price_filter and price_filter.get("tickSize"):
                            tick = Decimal(price_filter["tickSize"])
                            if tick.is_finite() and tick > 0:
                                symbols[item["symbol"]] = {"tick_size": tick, "status": item.get("status")}
                    if not symbols:
                        raise ValueError("empty exchange information")
                    fetched = time.monotonic()
                    cache.update(symbols=symbols, expires_at=fetched + EXCHANGE_INFO_TTL_SECONDS,
                                 verified_at=fetched, retry_at=0.0, last_error=None, failures=0)
                    _metadata_ready.set()
                    logger.info("Binance metadata ready symbols=%d", len(symbols))
                    break
                except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError, InvalidOperation) as exc:
                    error_response = getattr(exc, "response", None)
                    status = getattr(error_response, "status_code", None)
                    failure = type(exc).__name__ + (f" HTTP {status}" if status is not None else "")
                    logger.warning("Binance metadata refresh attempt=%s reason=%s", attempt+1, failure)
                    if status in (418, 429):
                        # Do not hammer an IP ban or rate limit. The old verified
                        # snapshot remains available during the cooldown.
                        delay = _retry_after_seconds(error_response, 120 if status == 418 else 30)
                        cache.update(retry_at=time.monotonic()+delay, last_error=failure,
                                     failures=cache.get("failures",0)+1)
                        logger.warning("Binance metadata cooldown seconds=%.0f", delay)
                        break
                    if attempt < 2:
                        time.sleep(0.25 * (attempt+1))
            else:
                failures = cache.get("failures",0)+1
                cache.update(retry_at=time.monotonic()+min(300, 10*2**min(failures-1,5)),
                             last_error=failure, failures=failures)
        if not _usable_cache(cache):
            _metadata_ready.clear()
            raise MetadataUnavailable("Binance metadata unavailable: " + (cache.get("last_error") or "no recent verified snapshot"))
        return _cached_rules(ticker, cache)


def metadata_worker():
    while True:
        try:
            _refresh_symbol_rules("BTCUSDT")
        except Exception as exc:
            logger.warning("Background Binance refresh unavailable reason=%s", type(exc).__name__)
        cache = _exchange_info_cache.copy()
        delay = max(1, max(cache["expires_at"], cache.get("retry_at",0)) - time.monotonic())
        _metadata_wake.wait(delay)
        _metadata_wake.clear()


def get_binance_symbol_rules(ticker):
    if _metadata_thread is None:
        return _refresh_symbol_rules(ticker)
    cache = _exchange_info_cache.copy()
    if not _usable_cache(cache):
        # Never keep a same-symbol exit behind a long Binance ban.
        if cache.get("retry_at",0) > time.monotonic():
            raise MetadataUnavailable("Binance metadata unavailable: " + (cache.get("last_error") or "refresh cooldown"))
        _metadata_wake.set()
        # A cold start gets a short chance to hydrate; closes need no metadata.
        _metadata_ready.wait(METADATA_COLD_WAIT_SECONDS)
        cache = _exchange_info_cache.copy()
    return _cached_rules(ticker, cache)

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


def _prune_sent(now):
    # Called only with the condition lock held; never evict unresolved signals.
    while _sent_history and now - _sent_history[0][0] >= DEDUP_TTL_SECONDS:
        _, key = _sent_history.popleft()
        _events.pop(key, None)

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
    global _next_seq
    kind = decode(data, validate_only=True)["kind"]
    key = event_key(data)
    symbol = normalize_symbol(data["ticker"])
    payload = json.dumps(data, default=str)
    with _queue_lock:
        _prune_sent(time.monotonic())
        if key in _events:
            return key, False
        pending_count = len(_events) - len(_sent_history)
        if pending_count >= MAX_PENDING or len(_events) >= MAX_HISTORY:
            raise QueueCapacityError("queue capacity reached")
        _next_seq += 1
        row = {"seq": _next_seq, "event_id": key, "symbol": symbol, "kind": kind,
               "payload": payload, "status": "queued", "received": time.monotonic(),
               "detail": None, "telegram_id": None}
        _events[key] = row
        _pending_by_symbol.setdefault(symbol, deque()).append(key)
        _queue_lock.notify_all()
        return key, True

def claim(wait=False, close_only=False):
    with _queue_lock:
        while True:
            # Only the oldest unresolved event per pair can be claimed.
            heads = (_events[q[0]] for q in _pending_by_symbol.values() if q)
            row = min((r for r in heads if r["status"] == "queued" and (not close_only or r["kind"].startswith("WCC_CLOSE"))),
                      key=lambda r: r["seq"], default=None)
            if row is not None:
                row["status"] = "sending"
                record_latency("queue", (time.monotonic()-row["received"])*1000)
                return dict(row)
            if not wait:
                return None
            _queue_lock.wait()

def finish(row, status, detail=None, message_id=None, release=False):
    if status not in ("sent", "failed", "uncertain"):
        raise ValueError("invalid delivery status")
    with _queue_lock:
        current = _events[row["event_id"]]
        if current["status"] != "sending":
            return
        current.update(status=status, detail=detail, telegram_id=message_id, released=(status == "sent" or release))
        current.pop("payload", None)
        if status == "sent" or release:
            q = _pending_by_symbol[current["symbol"]]
            q.popleft()
            if not q:
                del _pending_by_symbol[current["symbol"]]
            _sent_history.append((time.monotonic(), row["event_id"]))
        # Failed closes and ambiguous deliveries stay blocked. Definitively
        # unsent entries release the next signal, while retaining dedup history.
        _queue_lock.notify_all()
    if status == "sent":
        record_latency("close_total" if row["kind"].startswith("WCC_CLOSE") else "entry_total", (time.monotonic()-row["received"])*1000)
    log = logger.info if status == "sent" else logger.error
    log("event=%s symbol=%s kind=%s status=%s message_id=%s latency_ms=%.1f reason=%s",
                row["event_id"][:16], row["symbol"], row["kind"], status, message_id,
                (time.monotonic()-row["received"])*1000, detail or "-")
    if status != "sent":
        logger.error("delivery_action_required event=%s released=%s; verify actual position; do not replay blindly",
                     row["event_id"][:16], release)
        if _notice_thread is not None:
            try:
                _failure_notices.put_nowait((row["event_id"][:16], status, release))
            except queue.Full:
                logger.error("Admin notification queue full; see delivery logs")


class DeliveryRejected(ValueError):
    """Telegram explicitly confirmed that this request was not accepted."""


class DeliveryUncertain(Exception):
    pass

def telegram_session():
    if not hasattr(_http_local, "session"):
        _http_local.session = requests.Session()
    return _http_local.session

def telegram_send(text):
    payload = {"chat_id": os.environ["TELEGRAM_CHAT_ID"], "text": text}
    url = "https://api.telegram.org/bot" + os.environ["TELEGRAM_BOT_TOKEN"] + "/sendMessage"
    for attempt in range(3):
        try:
            response = telegram_session().post(url, json=payload, timeout=5)
        except requests.RequestException:
            # Do not retry a possibly accepted send.
            raise DeliveryUncertain("Telegram transport outcome unknown") from None
        if response.status_code == 429:
            try:
                body = response.json()
            except (ValueError, TypeError):
                raise DeliveryUncertain("Telegram rate-limit acknowledgement invalid") from None
            if not isinstance(body, dict) or body.get("ok") is not False:
                raise DeliveryUncertain("Telegram rate-limit outcome unknown")
            if attempt < 2:
                try:
                    delay = int(body.get("parameters",{}).get("retry_after",1))
                except (ValueError, TypeError, AttributeError):
                    delay = 1
                if delay > 10:
                    raise DeliveryRejected("Telegram rate limit exceeds delivery window")
                time.sleep(max(delay,1))
                continue
            raise DeliveryRejected("Telegram rate limit exhausted")
        if response.status_code >= 500:
            raise DeliveryUncertain("Telegram server outcome unknown")
        if response.status_code != 200:
            try:
                body = response.json()
            except (ValueError, TypeError):
                raise DeliveryUncertain("Telegram rejection acknowledgement invalid") from None
            if 400 <= response.status_code < 500 and isinstance(body, dict) and body.get("ok") is False:
                raise DeliveryRejected(f"Telegram rejected request HTTP {response.status_code}")
            raise DeliveryUncertain("Telegram response outcome unknown")
        try:
            body = response.json()
            if body.get("ok") is not True:
                raise ValueError("Telegram rejected send")
            return int(body["result"]["message_id"])
        except (ValueError, TypeError, KeyError):
            raise DeliveryUncertain("Telegram acknowledgement invalid") from None

def process(row):
    decode_start = time.monotonic()
    try:
        data = json.loads(row["payload"])
        # Explicit reversal detection is informational only: no Cornix fill
        # acknowledgement is available, so do not invent a close command.
        prev = str(data.get("prev_market_position","")).lower()
        if (prev,row["kind"]) in (("long","WCC_SHORT"),("short","WCC_LONG")):
            logger.warning("explicit reversal event=%s; Cornix reversal must be configured and verified",row["event_id"][:16])
        decoded = decode(data)
        record_latency("decode", (time.monotonic()-decode_start)*1000)
    except Exception as exc:
        # No Telegram request has occurred. Only rejected entries can be released;
        # ambiguous delivery or a failed close still requires reconciliation.
        reason = str(exc) if isinstance(exc, (ValueError, MetadataUnavailable)) else type(exc).__name__
        # Only internal validation errors are logged; do not log arbitrary payload text.
        allowed = ("Binance metadata unavailable:", "ticker is not a listed", "Binance futures symbol", "invalid price or tick size", "price rounds to zero", "rounded targets do not bracket entry", "invalid entry parameters", "invalid parameters", "cannot resolve TradingView ticker")
        if not reason.startswith(allowed):
            reason = type(exc).__name__
        finish(row,"failed",reason,release=row["kind"] in ("WCC_LONG","WCC_SHORT"))
        return
    try:
        send_start = time.monotonic()
        message_id = telegram_send(decoded["text"])
        record_latency("telegram", (time.monotonic()-send_start)*1000)
        finish(row,"sent",message_id=message_id)
    except DeliveryUncertain:
        finish(row,"uncertain","Telegram outcome unknown; manual reconciliation required")
    except DeliveryRejected as exc:
        finish(row, "failed", str(exc), release=row["kind"] in ("WCC_LONG","WCC_SHORT"))
    except Exception:
        finish(row,"uncertain","Telegram delivery outcome unknown; manual reconciliation required")

def worker(close_only=False):
    while True:
        row = claim(wait=True, close_only=close_only)
        try:
            process(row)
        except Exception:
            # Do not requeue: the network send may already have happened.
            logger.error("Unexpected delivery exception event=%s symbol=%s kind=%s",
                         row["event_id"][:16], row["symbol"], row["kind"])
            finish(row, "uncertain", "Unexpected worker exception; reconcile before replay")

def notice_worker(chat_id):
    while True:
        event_id, status, released = _failure_notices.get()
        try:
            url = "https://api.telegram.org/bot" + os.environ["TELEGRAM_BOT_TOKEN"] + "/sendMessage"
            response = telegram_session().post(url, json={
                "chat_id": chat_id,
                "text": f"WCC relay delivery incident {event_id}: {status}. Queue released: {released}. Review Render logs and reconcile actual positions."
            }, timeout=5)
            if response.status_code != 200 or response.json().get("ok") is not True:
                logger.error("Admin notification not acknowledged event=%s", event_id)
        except Exception:
            logger.error("Admin notification unavailable event=%s", event_id)
        finally:
            _failure_notices.task_done()


def start_delivery_workers():
    """Start only in the serving process, never while importing the module."""
    global _worker_pid, _metadata_thread, _notice_thread
    if not _queue_ready:
        return False
    # Unit tests explicitly opt out of delivery; no production env flag can
    # make a workerless process report healthy.
    if app.config.get("TESTING", False):
        return True
    pid = os.getpid()
    with _worker_start_lock:
        if _worker_pid is None:
            _worker_pid = pid
            _metadata_thread = threading.Thread(target=metadata_worker, name="wcc-metadata", daemon=True)
            _metadata_thread.start()
            for n in range(WORKERS):
                thread = threading.Thread(target=worker, args=(n == WORKERS-1,), name=f"wcc-worker-{n}", daemon=True)
                _delivery_threads.append(thread)
                thread.start()
            admin_chat = os.getenv("TELEGRAM_ALERT_CHAT_ID")
            if admin_chat and admin_chat != os.getenv("TELEGRAM_CHAT_ID"):
                _notice_thread = threading.Thread(target=notice_worker, args=(admin_chat,), name="wcc-admin-notices", daemon=True)
                _notice_thread.start()
            logger.info("WCC V2.5 delivery workers started pid=%d count=%d; restart clears queue and dedup history",
                        pid, len(_delivery_threads))
        # A pre-fork thread copied into a child is not an active worker.
        # Refuse readiness instead of accepting alerts into a dead queue.
        return (_worker_pid == pid and len(_delivery_threads) == WORKERS
                and all(t.is_alive() for t in _delivery_threads)
                and _metadata_thread is not None and _metadata_thread.is_alive())

@app.get("/")
@app.get("/health")
def health():
    if not start_delivery_workers():
        return jsonify(ok=False, error="delivery workers unavailable"), 503
    return jsonify(ok=True), 200

@app.get("/status")
def queue_status():
    if not start_delivery_workers():
        return jsonify(ok=False, error="delivery workers unavailable"), 503
    with _queue_lock:
        _prune_sent(time.monotonic())
        counts = Counter(row["status"] for row in _events.values())
        blocked = sum(1 for q in _pending_by_symbol.values()
                      if q and _events[q[0]]["status"] in ("failed", "uncertain"))
        released_failed = sum(1 for r in _events.values() if r["status"] == "failed" and r.get("released"))
        pending_age = max((time.monotonic()-r["received"] for r in _events.values()
                           if r["status"] in ("queued","sending")), default=0)
    cache = _exchange_info_cache.copy()
    return jsonify(ok=True, version=RELAY_VERSION, queue_depth=counts["queued"], sending=counts["sending"],
                   failed=counts["failed"], uncertain=counts["uncertain"],
                   sent=counts["sent"], blocked_pairs=blocked, released_failed=released_failed,
                   oldest_pending_seconds=round(pending_age,1), admin_notices_enabled=_notice_thread is not None,
                   delivery_workers=sum(t.is_alive() for t in _delivery_threads),
                   process_id=os.getpid(), latency_ms=latency_snapshot(),
                   metadata_symbols=len(cache["symbols"]),
                   metadata_age_seconds=round(time.monotonic()-cache["verified_at"], 1) if "verified_at" in cache else None,
                   metadata_retry_seconds=round(max(0,cache.get("retry_at",0)-time.monotonic()),1),
                   metadata_last_error=cache.get("last_error"), metadata_ready=_usable_cache(cache)), 200

def _log_rejection(data, reason):
    # Identify rejected alerts without logging user-controlled free-form text.
    ticker = data.get("ticker") if isinstance(data, dict) else None
    msg = data.get("message") if isinstance(data, dict) else None
    kind = msg.split("|", 1)[0] if isinstance(msg, str) else None
    if kind not in ("WCC_LONG", "WCC_SHORT", "WCC_CLOSE_LONG", "WCC_CLOSE_SHORT"):
        kind = "unknown"
    if not isinstance(ticker, str) or not TICKER_RE.fullmatch(ticker):
        ticker = "unknown"
    logger.warning("Webhook rejected ticker=%s kind=%s reason=%s", ticker, kind, reason)

@app.post("/webhook")
def webhook():
    ingress_start = time.monotonic()
    data = None
    try:
        data = json.loads(request.get_data(), parse_float=Decimal)
        if not isinstance(data,dict):
            raise ValueError("invalid payload")
        if not start_delivery_workers():
            _log_rejection(data, "delivery workers unavailable")
            return jsonify(error="delivery workers unavailable"),503
        key, inserted = enqueue(data)
    except (ValueError, KeyError, TypeError, AttributeError, InvalidOperation):
        _log_rejection(data, "invalid payload")
        return jsonify(error="invalid payload"),400
    except QueueCapacityError:
        _log_rejection(data, "queue capacity reached")
        return jsonify(error="queue capacity reached"),503
    logger.info("webhook event=%s ticker=%s kind=%s duplicate=%s",key[:16],data["ticker"],
                data["message"].split("|", 1)[0],not inserted)
    record_latency("ingress", (time.monotonic()-ingress_start)*1000)
    return (jsonify(ok=True,queued=True),202) if inserted else (jsonify(ok=True,duplicate=True),200)

# Worker initialization is handled by gunicorn.conf.py after fork, or by the first
# health/status/webhook request if a WSGI server does not load that configuration.

