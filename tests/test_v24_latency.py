import os
import time
import threading
import unittest
from collections import deque
from decimal import Decimal
from unittest.mock import Mock, patch

import app as relay


class LatencyTests(unittest.TestCase):
    def test_warm_metadata_never_calls_network(self):
        ready = threading.Event()
        ready.set()
        now = time.monotonic()
        cache = {"expires_at": now-1, "verified_at": now-3600,
                 "symbols": {"BEATUSDT": {"tick_size": Decimal("0.00001"), "status": "TRADING"}}}
        with patch.multiple(relay, _metadata_thread=Mock(), _metadata_ready=ready,
                            _exchange_info_cache=cache), patch.object(relay, "_refresh_symbol_rules", side_effect=AssertionError("network on delivery")):
            start = time.perf_counter()
            for _ in range(1000):
                self.assertEqual(relay.get_binance_symbol_rules("BEATUSDT.P")["tick_size"], Decimal("0.00001"))
            print("1000 warm metadata lookups ms:", (time.perf_counter()-start)*1000)
            cache["verified_at"] = now-86401
            with self.assertRaises(relay.MetadataUnavailable):
                relay.get_binance_symbol_rules("BEATUSDT.P")

    def test_reserved_close_preserves_pair_fifo(self):
        def event(ticker, kind, stamp):
            msg = kind+"|/close {{SYMBOL}}" if kind.startswith("WCC_CLOSE") else kind+"|50|30|10|Isolated|1|#{{SYMBOL}}"
            return dict(ticker=ticker,price="1",time=stamp,order_id=kind,message=msg)
        with patch.multiple(relay, _events={}, _pending_by_symbol={}, _sent_history=deque(), _next_seq=0):
            relay.enqueue(event("BEATUSDT.P","WCC_LONG","1"))
            relay.enqueue(event("BEATUSDT.P","WCC_CLOSE_LONG","2"))
            relay.enqueue(event("ICNTUSDT.P","WCC_CLOSE_SHORT","3"))
            self.assertEqual(relay.claim(close_only=True)["symbol"],"ICNTUSDT")
            self.assertIsNone(relay.claim(close_only=True))
            row=relay.claim()
            relay.finish(row,"sent",message_id=1)
            self.assertEqual(relay.claim(close_only=True)["symbol"],"BEATUSDT")

    def test_session_reuse_and_no_ambiguous_retry(self):
        session = Mock()
        response = Mock(status_code=200)
        response.json.return_value={"ok":True,"result":{"message_id":1}}
        session.post.return_value=response
        with patch.object(relay,"_http_local",threading.local()), patch.object(relay.requests,"Session",return_value=session) as factory, patch.dict(os.environ,{"TELEGRAM_BOT_TOKEN":"mock","TELEGRAM_CHAT_ID":"mock"}):
            relay.telegram_send("one")
            relay.telegram_send("two")
            factory.assert_called_once()
            self.assertEqual(session.post.call_count,2)
            session.post.side_effect=relay.requests.Timeout()
            with self.assertRaises(relay.DeliveryUncertain):
                relay.telegram_send("three")
            self.assertEqual(session.post.call_count,3)

    def test_latency_percentiles(self):
        with patch.object(relay,"_latency",{"queue":deque(maxlen=2048)}):
            for i in range(1,101):
                relay.record_latency("queue",i)
            result=relay.latency_snapshot()["queue"]
            self.assertEqual((result["count"],result["p95_ms"],result["p99_ms"],result["avg_ms"]),(100,95,99,50.5))
