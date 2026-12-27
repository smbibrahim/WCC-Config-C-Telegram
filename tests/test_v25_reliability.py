import os
import threading
import time
import unittest
from collections import deque
from decimal import Decimal
from unittest.mock import Mock, patch

import requests
import app as relay

class ReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.cache = {"expires_at":0.0,"symbols":{}}
        self.patches = patch.multiple(relay, _exchange_info_cache=self.cache,
            _metadata_ready=threading.Event(), _metadata_wake=threading.Event(),
            _metadata_thread=None, _events={}, _pending_by_symbol={},
            _sent_history=deque(), _next_seq=0, _notice_thread=None)
        self.patches.start()
        self.addCleanup(self.patches.stop)

    def limited(self,status=418,retry_after="90"):
        response=requests.Response()
        response.status_code=status
        response.headers["Retry-After"]=retry_after
        response.url="https://fapi.binance.com/fapi/v1/exchangeInfo"
        return response

    def entry(self,ticker="BEATUSDT.P"):
        return {"ticker":ticker,"price":"0.12345","time":"2026-12-27T07:00:00Z",
                "order_id":"entry","message":"WCC_LONG|50|30|10|Isolated|1|#{{SYMBOL}}~{entry}~{tp}~{sl}~{leverage}"}

    def close(self,ticker="BEATUSDT.P"):
        return dict(self.entry(ticker),order_id="close",message="WCC_CLOSE_LONG|/close {{SYMBOL}}")

    def test_418_respects_retry_after_and_does_not_hammer(self):
        with patch.object(relay.requests,"get",return_value=self.limited()) as get:
            for _ in range(3):
                with self.assertRaises(relay.MetadataUnavailable):
                    relay.get_binance_symbol_rules("BEATUSDT.P")
            self.assertEqual(get.call_count,1)
            self.assertGreater(self.cache["retry_at"]-time.monotonic(),89)
            self.assertIn("418",self.cache["last_error"])

    def test_429_keeps_verified_tick_and_status(self):
        self.cache.update(verified_at=time.monotonic()-3600,symbols={
            "BEATUSDT":{"tick_size":Decimal("0.0000100"),"status":"TRADING"}})
        with patch.object(relay.requests,"get",return_value=self.limited(429,"60")) as get:
            for _ in range(2):
                self.assertEqual(relay.get_binance_symbol_rules("BEATUSDT.P")["tick_size"],Decimal("0.00001"))
            self.assertEqual(get.call_count,1)

    def test_recovery_after_cooldown(self):
        success=Mock()
        success.json.return_value={"symbols":[{"symbol":"BEATUSDT","status":"TRADING",
            "filters":[{"filterType":"PRICE_FILTER","tickSize":"0.0000100"}]}]}
        with patch.object(relay.requests,"get",side_effect=[self.limited(),success]) as get:
            with self.assertRaises(relay.MetadataUnavailable):
                relay.get_binance_symbol_rules("BEATUSDT.P")
            self.cache["retry_at"]=0
            self.assertEqual(relay.get_binance_symbol_rules("BEATUSDT.P")["tick_size"],Decimal("0.00001"))
            self.assertEqual(get.call_count,2)
            self.assertIsNone(self.cache["last_error"])

    def test_cold_ban_releases_same_pair_exit_without_wait(self):
        self.cache.update(retry_at=time.monotonic()+120,last_error="HTTPError HTTP 418")
        entry_key,_=relay.enqueue(self.entry())
        relay.enqueue(self.close())
        with patch.object(relay,"_metadata_thread",Mock()),patch.object(relay,"telegram_send",return_value=23) as send:
            start=time.monotonic()
            relay.process(relay.claim())
            self.assertLess(time.monotonic()-start,0.5)
            send.assert_not_called()
            relay.process(relay.claim(close_only=True))
            send.assert_called_once_with("/close BEAT/USDT")
        self.assertEqual(relay._events[entry_key]["status"],"failed")
        self.assertTrue(relay._events[entry_key]["released"])
        self.assertEqual(relay.enqueue(self.entry()),(entry_key,False))

    def test_definite_telegram_rejection_releases_entry_only(self):
        k,_=relay.enqueue(self.entry())
        relay.enqueue(self.close())
        with patch.object(relay,"get_binance_symbol_rules",return_value={"tick_size":Decimal("0.00001")}),patch.object(relay,"telegram_send",side_effect=[relay.DeliveryRejected("Telegram rejected request HTTP 400"),42]) as send:
            relay.process(relay.claim())
            relay.process(relay.claim(close_only=True))
            self.assertEqual(send.call_args_list[-1].args,("/close BEAT/USDT",))
        self.assertTrue(relay._events[k]["released"])
        close_key,_=relay.enqueue(self.close("ICNTUSDT.P"))
        with patch.object(relay,"telegram_send",side_effect=relay.DeliveryRejected("Telegram rejected request HTTP 400")):
            relay.process(relay.claim())
        self.assertFalse(relay._events[close_key]["released"])

    def test_telegram_explicit_vs_ambiguous_rejection(self):
        session=Mock()
        response=Mock(status_code=400)
        response.json.return_value={"ok":False,"error_code":400}
        session.post.return_value=response
        with patch.object(relay,"telegram_session",return_value=session),patch.dict(os.environ,{"TELEGRAM_BOT_TOKEN":"test","TELEGRAM_CHAT_ID":"test"}):
            with self.assertRaises(relay.DeliveryRejected):
                relay.telegram_send("test")
            response.json.side_effect=ValueError("non JSON")
            with self.assertRaises(relay.DeliveryUncertain):
                relay.telegram_send("test")
            session.post.side_effect=requests.Timeout()
            with self.assertRaises(relay.DeliveryUncertain):
                relay.telegram_send("test")
            self.assertEqual(session.post.call_count,3)

    def test_telegram_long_rate_limit_not_retried_early(self):
        session=Mock()
        response=Mock(status_code=429)
        response.json.return_value={"ok":False,"error_code":429,"parameters":{"retry_after":120}}
        session.post.return_value=response
        with patch.object(relay,"telegram_session",return_value=session),patch.dict(os.environ,{"TELEGRAM_BOT_TOKEN":"test","TELEGRAM_CHAT_ID":"test"}),patch.object(relay.time,"sleep") as sleep:
            with self.assertRaises(relay.DeliveryRejected):
                relay.telegram_send("test")
            sleep.assert_not_called()
            session.post.assert_called_once()

    def test_entry_close_one_millisecond_apart_retains_fifo_and_price(self):
        entry=self.entry()
        close=dict(self.close(),time="2026-12-27T07:00:00.001Z")
        relay.enqueue(entry)
        relay.enqueue(close)
        claimed=relay.claim()
        self.assertIsNone(relay.claim(close_only=True))
        with patch.object(relay,"get_binance_symbol_rules",return_value={"tick_size":Decimal("0.00001")}),patch.object(relay,"telegram_send",return_value=101) as send:
            relay.process(claimed)
            relay.process(relay.claim(close_only=True))
            self.assertEqual([c.args[0] for c in send.call_args_list],
                             ["#BEAT/USDT\n0.12345\n0.18518\n0.08641\n10","/close BEAT/USDT"])

if __name__=="__main__":
    unittest.main()
