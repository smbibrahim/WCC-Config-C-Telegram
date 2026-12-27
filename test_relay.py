import json
import os
import sys
import tempfile
import types
import unittest
from decimal import Decimal
from unittest.mock import patch

# Core tests run entirely offline, even without web dependencies installed.
# Actual Flask HTTP integration is additionally tested when Flask is available.
os.environ["WCC_DISABLE_WORKERS"]="1"
try:
    import flask
    HAVE_FLASK=True
except ImportError:
    HAVE_FLASK=False
    class Flask:
        def __init__(self,*args): pass
        def get(self,*args): return lambda f:f
        def post(self,*args): return lambda f:f
    sys.modules["flask"]=types.SimpleNamespace(Flask=Flask,jsonify=lambda **k:k,request=None)
try:
    import requests
except ImportError:
    sys.modules["requests"]=types.SimpleNamespace(RequestException=Exception)
import app

TEMPLATE="#{{SYMBOL}}~Exchanges: Binance Futures~Signal Type: Regular (Long)~Leverage: {margin} {leverage}x~~Entry: {entry}~~Take-Profit Targets:~1) {tp}~~Stop Targets:~1) {sl}"
def event(ticker="SOLUSDT.P",kind="WCC_LONG",stamp="1",price="100",lev=10,margin="Isolated",mult="1.0000"):
    msg=f"{kind}|50|30|{lev}|{margin}|{mult}|"+TEMPLATE.replace("(Long)","(Short)" if kind=="WCC_SHORT" else "(Long)")
    if kind.startswith("WCC_CLOSE"):
        msg=kind+"|/close {{SYMBOL}}"
    return dict(ticker=ticker,time=stamp,order_id=kind,price=price,message=msg)

class RelayTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        app.DB_PATH=os.path.join(self.tmp.name,"test.sqlite")
        app.init_db()
        self.rules=patch.object(app,"get_binance_symbol_rules",return_value={"tick_size":Decimal("0.00000001")})
        self.rules.start()
    def tearDown(self):
        self.rules.stop()
        self.tmp.cleanup()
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
    def test_duplicate_restart(self):
        key,inserted=app.enqueue(event())
        self.assertTrue(inserted)
        app.init_db()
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
    def test_restart_pending(self):
        app.enqueue(event())
        app.init_db()
        self.assertEqual(app.claim()["kind"],"WCC_LONG")
    def test_restart_ambiguous(self):
        app.enqueue(event());app.claim()
        app.enqueue(event(kind="WCC_SHORT",stamp="2"))
        app.init_db()
        self.assertIsNone(app.claim())
    def test_telegram_ack(self):
        app.enqueue(event())
        with patch.object(app,"telegram_send",return_value=88) as send:
            app.process(app.claim())
            self.assertEqual(send.call_count,1)
        with app.connect() as db:
            self.assertEqual(tuple(db.execute("SELECT status,telegram_id FROM events").fetchone()),("sent",88))
    def test_uncertain_blocks_pair(self):
        app.enqueue(event())
        app.enqueue(event(kind="WCC_SHORT",stamp="2"))
        with patch.object(app,"telegram_send",side_effect=app.DeliveryUncertain()):
            app.process(app.claim())
        self.assertIsNone(app.claim())
    def test_readiness_without_db_query(self):
        with patch.object(app,"jsonify",side_effect=lambda **k:k), patch.object(app,"connect",side_effect=AssertionError("health touched database")):
            _, status = app.health()
            self.assertEqual(status,200)
    def test_readiness_before_init(self):
        with patch.object(app,"jsonify",side_effect=lambda **k:k), patch.object(app,"_database_ready",False):
            _, status = app.health()
            self.assertEqual(status,503)
    def test_diagnostics_db_failure(self):
        with patch.object(app,"jsonify",side_effect=lambda **k:k), patch.object(app,"connect",side_effect=app.sqlite3.OperationalError("unavailable")):
            _, status = app.queue_status()
            self.assertEqual(status,503)
    def test_health_http_routes(self):
        if not HAVE_FLASK:self.skipTest("Flask unavailable")
        with app.app.test_client() as client:
            for path in ("/","/health"):
                self.assertEqual(client.get(path).status_code,200)
                self.assertEqual(client.head(path).status_code,200)
                self.assertEqual(client.get(path).json,{"ok":True})
            with patch.object(app,"_database_ready",False):
                self.assertEqual(client.get("/health").status_code,503)
                self.assertEqual(client.get("/status").status_code,503)
    def test_http_route(self):
        if not HAVE_FLASK:self.skipTest("Flask unavailable")
        with app.app.test_client() as client:
            self.assertEqual(client.post("/webhook",json=event()).status_code,202)
            self.assertEqual(client.post("/webhook",json=event()).status_code,200)
            self.assertEqual(client.get("/status").json["queue_depth"],1)

if __name__=="__main__": unittest.main()
