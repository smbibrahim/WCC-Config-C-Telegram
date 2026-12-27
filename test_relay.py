import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
import types
import unittest
from decimal import Decimal
from unittest.mock import patch

# Core tests run entirely offline, even without web dependencies installed.
# Actual Flask HTTP integration is additionally tested when Flask is available.
try:
    import flask
    HAVE_FLASK=True
except ImportError:
    HAVE_FLASK=False
    class Flask:
        def __init__(self,*args): self.config={}; self.testing=False
        def get(self,*args): return lambda f:f
        def post(self,*args): return lambda f:f
    sys.modules["flask"]=types.SimpleNamespace(Flask=Flask,jsonify=lambda **k:k,request=None)
try:
    import requests
except ImportError:
    sys.modules["requests"]=types.SimpleNamespace(RequestException=Exception)
import app
app.app.config["TESTING"]=True

TEMPLATE="#{{SYMBOL}}~Exchanges: Binance Futures~Signal Type: Regular (Long)~Leverage: {margin} {leverage}x~~Entry: {entry}~~Take-Profit Targets:~1) {tp}~~Stop Targets:~1) {sl}"
def event(ticker="SOLUSDT.P",kind="WCC_LONG",stamp="1",price="100",lev=10,margin="Isolated",mult="1.0000"):
    msg=f"{kind}|50|30|{lev}|{margin}|{mult}|"+TEMPLATE.replace("(Long)","(Short)" if kind=="WCC_SHORT" else "(Long)")
    if kind.startswith("WCC_CLOSE"):
        msg=kind+"|/close {{SYMBOL}}"
    return dict(ticker=ticker,time=stamp,order_id=kind,price=price,message=msg)

class RelayTests(unittest.TestCase):
    def setUp(self):
        with app._queue_lock:
            app._events.clear()
            app._pending_by_symbol.clear()
            app._sent_history.clear()
            app._next_seq = 0
        self.rules=patch.object(app,"get_binance_symbol_rules",return_value={"tick_size":Decimal("0.00000001")})
        self.rules.start()
    def tearDown(self):
        self.rules.stop()
    def test_long(self):
        msg=app.decode(event())["text"]
        self.assertEqual(msg,TEMPLATE.replace("{{SYMBOL}}","SOL/USDT").replace("~","\n").format(margin="Isolated", leverage=10,entry="100.00000000",tp="150.00000000",sl="70.00000000"))
    def test_short_cross(self):
        msg=app.decode(event(kind="WCC_SHORT",lev=7,margin="Cross"))["text"]
        self.assertIn("Regular (Short)",msg)
        self.assertIn("Leverage: Cross 7x",msg)
        self.assertIn("1) 50.00000000",msg)
        self.assertIn("1) 130.00000000",msg)
    def test_micro_price(self):
        with patch.object(app,"get_binance_symbol_rules",return_value={"tick_size":Decimal("0.0000000001")}):
            msg=app.decode(event(price="0.0000123478",mult="1.0001"))["text"]
            self.assertIn("Entry: 0.0000123490",msg)
            self.assertNotIn("E-",msg)
    def test_tick_multiple(self):
        self.assertEqual(app.price_to_tick("1.026","0.05"),"1.05")
        self.assertEqual(app.price_to_tick("1.026","0.05",app.ROUND_FLOOR),"1.00")
    def test_close_both(self):
        for kind in ["WCC_CLOSE_LONG","WCC_CLOSE_SHORT"]:
            self.assertEqual(app.decode(event(kind=kind))["text"],"/close SOL/USDT")
    def test_wrong_close_symbol(self):
        e=event(kind="WCC_CLOSE_LONG");e["message"]="WCC_CLOSE_LONG|/close BTC/USDT"
        with self.assertRaises(ValueError):app.enqueue(e)
    def test_invalid_leverage(self):
        with self.assertRaises(ValueError):app.enqueue(event(lev=21))
    def test_ack_without_network(self):
        with patch.object(app,"get_binance_symbol_rules",side_effect=AssertionError("network on ingress")):
            self.assertTrue(app.enqueue(event())[1])
    def test_duplicate_numeric(self):
        key,inserted=app.enqueue(event())
        self.assertTrue(inserted)
        self.assertEqual(app.enqueue(event(price=100)),(key,False))
    def test_parallel_order(self):
        app.enqueue(event(stamp="1"))
        app.enqueue(event(kind="WCC_CLOSE_LONG",stamp="2"))
        app.enqueue(event(ticker="BTCUSDT.P"))
        a=app.claim();b=app.claim()
        self.assertEqual(a["symbol"],"SOLUSDT")
        self.assertEqual(b["symbol"],"BTCUSDT")
        self.assertIsNone(app.claim())
        app.finish(a,"sent",message_id=123)
        self.assertEqual(app.claim()["kind"],"WCC_CLOSE_LONG")
    def test_sending_blocks_pair(self):
        app.enqueue(event());app.claim()
        app.enqueue(event(kind="WCC_SHORT",stamp="2"))
        self.assertIsNone(app.claim())
    def test_telegram_ack(self):
        app.enqueue(event())
        with patch.object(app,"telegram_send",return_value=88) as send:
            app.process(app.claim())
            self.assertEqual(send.call_count,1)
        with app._queue_lock:
            row=next(iter(app._events.values()))
            self.assertEqual((row["status"],row["telegram_id"]),("sent",88))
    def test_uncertain_blocks_pair(self):
        app.enqueue(event())
        app.enqueue(event(kind="WCC_SHORT",stamp="2"))
        with patch.object(app,"telegram_send",side_effect=app.DeliveryUncertain()):
            app.process(app.claim())
        self.assertIsNone(app.claim())
    def test_readiness(self):
        with patch.object(app,"jsonify",side_effect=lambda **k:k):
            _, status = app.health()
            self.assertEqual(status,200)
    def test_readiness_before_init(self):
        with patch.object(app,"jsonify",side_effect=lambda **k:k), patch.object(app,"_queue_ready",False):
            _, status = app.health()
            self.assertEqual(status,503)
    def test_concurrent_duplicates(self):
        with ThreadPoolExecutor(max_workers=16) as pool:
            results=list(pool.map(lambda _:app.enqueue(event()),range(1000)))
        self.assertEqual(sum(inserted for _,inserted in results),1)
    def test_concurrent_ingress_distinct(self):
        with ThreadPoolExecutor(max_workers=16) as pool:
            results=list(pool.map(lambda i:app.enqueue(event(stamp=str(i))),range(1000)))
        self.assertEqual(sum(inserted for _,inserted in results),1000)
    def test_icnt_actual_close_and_retry(self):
        e=dict(ticker="ICNTUSDT.P",price="0.2295",time="2026-12-27T04:00:03Z",
               order_id="Basket Trail Short",message="WCC_CLOSE_SHORT|/close ICNT/USDT")
        key,inserted=app.enqueue(e)
        self.assertTrue(inserted)
        with patch.object(app,"telegram_send",return_value=1442) as send:
            app.process(app.claim())
            send.assert_called_once_with("/close ICNT/USDT")
        self.assertEqual(app.enqueue(e),(key,False))
    def test_close_after_entry_and_other_pair(self):
        app.enqueue(event(ticker="ICNTUSDT.P",kind="WCC_SHORT"))
        close=event(ticker="ICNTUSDT.P",kind="WCC_CLOSE_SHORT",stamp="2")
        close["message"]="WCC_CLOSE_SHORT|/close ICNT/USDT"
        app.enqueue(close)
        app.enqueue(event(ticker="BTCUSDT.P"))
        a,b=app.claim(),app.claim()
        self.assertEqual((a["symbol"],b["symbol"]),("ICNTUSDT","BTCUSDT"))
        self.assertIsNone(app.claim())
        app.finish(a,"sent",message_id=1)
        self.assertEqual(app.claim()["kind"],"WCC_CLOSE_SHORT")
    def test_capacity_and_duplicate(self):
        with patch.object(app,"MAX_PENDING",1):
            key,_=app.enqueue(event())
            self.assertEqual(app.enqueue(event()),(key,False))
            with self.assertRaises(app.QueueCapacityError):app.enqueue(event(stamp="2"))
    def test_expired_sent_history(self):
        key,_=app.enqueue(event())
        app.finish(app.claim(),"sent",message_id=1)
        with patch.object(app,"DEDUP_TTL_SECONDS",0):
            self.assertEqual(app.enqueue(event()),(key,True))
    def test_blocked_pair_keeps_other_pair_live(self):
        app.enqueue(event())
        app.finish(app.claim(),"uncertain")
        app.enqueue(event(kind="WCC_CLOSE_LONG",stamp="2"))
        app.enqueue(event(ticker="BTCUSDT.P"))
        self.assertEqual(app.claim()["symbol"],"BTCUSDT")
        with patch.object(app,"jsonify",side_effect=lambda **k:k):
            data,status=app.queue_status()
            self.assertEqual((status,data["blocked_pairs"],data["queue_depth"]),(200,1,1))
    def test_dead_workers_not_ready(self):
        from unittest.mock import Mock
        dead=Mock()
        dead.is_alive.return_value=False
        with patch.dict(app.app.config,{"TESTING":False}), patch.object(app,"_worker_pid",os.getpid()), \
             patch.object(app,"_delivery_threads",[dead]*app.WORKERS), patch.object(app,"jsonify",side_effect=lambda **k:k):
            _,status=app.health()
            self.assertEqual(status,503)
    def test_wrong_process_not_ready(self):
        from unittest.mock import Mock
        alive=Mock()
        alive.is_alive.return_value=True
        with patch.dict(app.app.config,{"TESTING":False}), patch.object(app,"_worker_pid",os.getpid()+1), \
             patch.object(app,"_delivery_threads",[alive]*app.WORKERS), patch.object(app,"jsonify",side_effect=lambda **k:k):
            _,status=app.health()
            self.assertEqual(status,503)
    def test_health_http_routes(self):
        if not HAVE_FLASK:self.skipTest("Flask unavailable")
        with app.app.test_client() as client:
            for path in ("/","/health"):
                self.assertEqual(client.get(path).status_code,200)
                self.assertEqual(client.head(path).status_code,200)
                self.assertEqual(client.get(path).json,{"ok":True})
            with patch.object(app,"_queue_ready",False):
                self.assertEqual(client.get("/health").status_code,503)
                self.assertEqual(client.get("/status").status_code,503)
    def test_http_route(self):
        if not HAVE_FLASK:self.skipTest("Flask unavailable")
        with app.app.test_client() as client:
            self.assertEqual(client.post("/webhook",json=event()).status_code,202)
            self.assertEqual(client.post("/webhook",json=event()).status_code,200)
            self.assertEqual(client.get("/status").json["queue_depth"],1)
            e=dict(ticker="ICNTUSDT.P",price="0.2295",time="2026-12-27T04:00:03Z",
                   order_id="Basket Trail Short",message="WCC_CLOSE_SHORT|/close ICNT/USDT")
            self.assertEqual(client.post("/webhook",json=e).status_code,202)
            self.assertEqual(client.post("/webhook",json=e).status_code,200)
            self.assertEqual(client.get("/status").json["queue_depth"],2)

if __name__=="__main__": unittest.main()
