import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import URLError

ROOT = Path(__file__).resolve().parent

class GunicornIntegrationTests(unittest.TestCase):
    def run_relay(self, preload, use_config=True):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            capture = folder / "captured.jsonl"
            log = folder / "gunicorn.log"
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            base = "http://127.0.0.1:" + str(port)
            env = os.environ.copy()
            for key in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "GUNICORN_CMD_ARGS"):
                env.pop(key, None)
            env["WCC_TEST_CAPTURE_FILE"] = str(capture)
            command = [sys.executable, "-m", "gunicorn", "--workers", "1", "--threads", "4",
                       "--bind", "127.0.0.1:" + str(port)]
            if not use_config:
                empty = folder / "empty.py"
                empty.write_text("", encoding="utf-8")
                command += ["--config", str(empty)]
            if preload:
                command.append("--preload")
            command.append("gunicorn_test_wsgi:app")

            def http(path, data=None):
                body = None if data is None else json.dumps(data).encode()
                request = Request(base + path, data=body, headers={"Content-Type": "application/json"})
                with urlopen(request, timeout=2) as response:
                    return response.status, json.load(response)

            with log.open("w", encoding="utf-8") as logfile:
                proc = subprocess.Popen(command, cwd=ROOT, env=env, stdout=logfile, stderr=logfile)
                try:
                    deadline = time.monotonic() + 15
                    while time.monotonic() < deadline:
                        if proc.poll() is not None:
                            self.fail("Gunicorn exited: " + log.read_text())
                        try:
                            if http("/health") == (200, {"ok": True}):
                                break
                        except (URLError, TimeoutError):
                            time.sleep(.05)
                    else:
                        self.fail("Gunicorn readiness timed out: " + log.read_text())
                    _, initial = http("/status")
                    self.assertEqual(initial["delivery_workers"], 4)
                    self.assertNotEqual(initial["process_id"], proc.pid)
                    entry = {"ticker":"ICNTUSDT.P","price":"0.2274","time":"2026-12-27T06:00:09Z",
                             "order_id":"Basket Short","message":"WCC_SHORT|50|30|10|Isolated|1|#{{SYMBOL}}~Exchanges: Binance Futures~Signal Type: Regular (Short)~Leverage: {margin} {leverage}x~Entry: {entry}~Take-Profit Targets:~1) {tp}~Stop Targets:~1) {sl}"}
                    close = {"ticker":"ICNTUSDT.P","price":"0.2276","time":"2026-12-27T06:01:25Z",
                             "order_id":"Basket Trail Short","message":"WCC_CLOSE_SHORT|/close ICNT/USDT"}
                    self.assertEqual(http("/webhook", entry)[0],202)
                    self.assertEqual(http("/webhook", close)[0],202)
                    self.assertEqual(http("/webhook", close)[0],200)
                    deadline = time.monotonic()+10
                    while time.monotonic()<deadline:
                        _, status = http("/status")
                        if status["sent"] == 2:
                            break
                        time.sleep(.05)
                    else:
                        self.fail("Accepted alerts were not delivered: " + str(status) + "\n" + log.read_text())
                    rows=[json.loads(line) for line in capture.read_text().splitlines()]
                    self.assertEqual(len(rows),2)
                    self.assertIn("#ICNT/USDT", rows[0]["text"])
                    self.assertIn("Leverage: Isolated 10x",rows[0]["text"])
                    self.assertIn("Entry: 0.2274",rows[0]["text"])
                    self.assertEqual(rows[1]["text"],"/close ICNT/USDT")
                    self.assertEqual({r["pid"] for r in rows},{initial["process_id"]})
                    self.assertEqual(status["queue_depth"],0)
                    self.assertEqual(status["sending"],0)
                    self.assertEqual(status["failed"],0)
                    self.assertEqual(status["uncertain"],0)
                finally:
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()

    def test_render_command(self):
        self.run_relay(False)
    def test_preload(self):
        self.run_relay(True)
    def test_preload_without_config(self):
        self.run_relay(True, use_config=False)

if __name__ == "__main__":
    unittest.main()
