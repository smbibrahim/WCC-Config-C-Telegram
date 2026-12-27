import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import requests


class GunicornDeliveryTests(unittest.TestCase):
    def test_entry_and_close_in_serving_worker(self):
        for preload in (False, True):
            with self.subTest(preload=preload), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                log = root / "messages.jsonl"
                (root / "mock_wsgi.py").write_text(
                    "import app as relay\n"
                    "from decimal import Decimal\n"
                    "import json, os\n"
                    "relay._refresh_symbol_rules = lambda ticker: None\n"
                    "relay.get_binance_symbol_rules = lambda ticker: {'tick_size': Decimal('0.00001'), 'status':'TRADING'}\n"
                    "def send(text):\n"
                    "    with open(os.environ['MOCK_MESSAGES'], 'a') as f: f.write(json.dumps(text)+'\\n')\n"
                    "    return 123\n"
                    "relay.telegram_send = send\n"
                    "app = relay.app\n"
                )
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    port = sock.getsockname()[1]
                env = dict(os.environ, PYTHONPATH=str(root)+os.pathsep+os.getcwd(), MOCK_MESSAGES=str(log))
                cmd = [sys.executable, "-m", "gunicorn", "--workers", "1", "--threads", "4",
                       "--bind", f"127.0.0.1:{port}"]
                if preload:
                    cmd.append("--preload")
                cmd.append("mock_wsgi:app")
                with (root/"server.log").open("w+") as server_log:
                    proc = subprocess.Popen(cmd, env=env, stdout=server_log, stderr=server_log)
                    try:
                        url = f"http://127.0.0.1:{port}"
                        for _ in range(100):
                            try:
                                if requests.get(url+"/health",timeout=0.5).status_code == 200:
                                    break
                            except requests.RequestException:
                                pass
                            time.sleep(0.05)
                        else:
                            self.fail("Gunicorn failed readiness")
                        entry = {"ticker":"BEATUSDT.P","price":"0.12345","time":"2026-12-27T07:00:00Z",
                                 "order_id":"entry","message":"WCC_LONG|50|30|10|Isolated|1|#{{SYMBOL}}~{entry}"}
                        close = dict(entry,order_id="close",message="WCC_CLOSE_LONG|/close BEAT/USDT")
                        for event in (entry,close):
                            self.assertEqual(requests.post(url+"/webhook",json=event,timeout=2).status_code,202)
                        for _ in range(100):
                            if log.exists() and len(log.read_text().splitlines()) == 2:
                                break
                            time.sleep(0.05)
                        self.assertEqual([json.loads(x) for x in log.read_text().splitlines()],
                                         ["#BEAT/USDT\n0.12345","/close BEAT/USDT"])
                    finally:
                        proc.terminate()
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                            proc.wait()
