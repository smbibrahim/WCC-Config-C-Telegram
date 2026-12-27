import unittest
from collections import deque
from decimal import Decimal
from unittest.mock import Mock, patch

import requests
import app as relay


class MetadataReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.cache = {"expires_at": 0.0, "symbols": {}}
        self.cache_patch = patch.object(relay, "_exchange_info_cache", self.cache)
        self.cache_patch.start()
        self.addCleanup(self.cache_patch.stop)
        self.sleep_patch = patch.object(relay.time, "sleep")
        self.sleep_patch.start()
        self.addCleanup(self.sleep_patch.stop)

    def response(self, status="TRADING"):
        response = Mock()
        response.json.return_value = {"symbols": [{"symbol": "BEATUSDT", "status": status,
            "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.0000100"}]}]}
        return response

    def test_retry_and_beat_precision(self):
        with patch.object(relay.requests, "get", side_effect=[requests.Timeout(), self.response()]) as get:
            rules = relay.get_binance_symbol_rules("BEATUSDT.P")
        self.assertEqual(get.call_count, 2)
        self.assertEqual(rules["tick_size"], Decimal("0.00001"))
        self.assertEqual(Decimal(relay.price_to_tick("0.123456", rules["tick_size"])), Decimal("0.12346"))

    def test_verified_cache_fallback(self):
        with patch.object(relay.requests, "get", return_value=self.response()):
            relay.get_binance_symbol_rules("BEATUSDT.P")
        self.cache["expires_at"] = 0
        with patch.object(relay.requests, "get", side_effect=requests.Timeout()):
            self.assertEqual(relay.get_binance_symbol_rules("BEATUSDT.P")["status"], "TRADING")

    def test_cold_outage_rejects_without_guessing_tick(self):
        with patch.object(relay.requests, "get", side_effect=requests.Timeout()):
            with self.assertRaises(relay.MetadataUnavailable):
                relay.get_binance_symbol_rules("BEATUSDT.P")

    def test_expired_cache_rejected(self):
        self.cache.update(verified_at=relay.time.monotonic()-86401,
                          symbols={"BEATUSDT": {"tick_size": Decimal("0.00001"), "status": "TRADING"}})
        with patch.object(relay.requests, "get", side_effect=requests.Timeout()):
            with self.assertRaises(relay.MetadataUnavailable):
                relay.get_binance_symbol_rules("BEATUSDT.P")

    def test_fresh_nontrading_status_not_overridden(self):
        with patch.object(relay.requests, "get", return_value=self.response("BREAK")):
            with self.assertRaisesRegex(ValueError, "not currently trading"):
                relay.get_binance_symbol_rules("BEATUSDT.P")

    def test_failed_entry_releases_close_but_uncertain_delivery_blocks(self):
        with patch.multiple(relay, _events={}, _pending_by_symbol={}, _sent_history=deque(), _next_seq=0):
            entry = {"ticker":"BEATUSDT.P","price":"0.12345","time":"2026-12-27T07:00:00Z",
                     "order_id":"entry","message":"WCC_LONG|50|30|10|Isolated|1|#{{SYMBOL}}~{entry}~{tp}~{sl}"}
            close = dict(entry, order_id="close", message="WCC_CLOSE_LONG|/close BEAT/USDT")
            key,_ = relay.enqueue(entry)
            relay.enqueue(close)
            with patch.object(relay, "get_binance_symbol_rules", side_effect=relay.MetadataUnavailable("Binance metadata unavailable: Timeout")), patch.object(relay,"telegram_send") as send:
                relay.process(relay.claim())
                send.assert_not_called()
            self.assertEqual(relay._events[key]["status"], "failed")
            with patch.object(relay,"telegram_send",return_value=123) as send:
                relay.process(relay.claim())
                send.assert_called_once_with("/close BEAT/USDT")
            self.assertIsNone(relay.claim())
            entry = dict(entry, order_id="entry2")
            close = dict(close, order_id="close2")
            relay.enqueue(entry)
            relay.enqueue(close)
            with patch.object(relay,"get_binance_symbol_rules",return_value={"tick_size":Decimal("0.00001"),"status":"TRADING"}), patch.object(relay,"telegram_send",side_effect=relay.DeliveryUncertain()):
                relay.process(relay.claim())
            self.assertIsNone(relay.claim())
