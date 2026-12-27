import unittest
from collections import deque
from decimal import Decimal
from unittest.mock import patch

import app as relay


class RelayDecodeTests(unittest.TestCase):
    def test_close_command_is_pair_scoped_and_preserved(self):
        decoded = relay.decode({
            "ticker": "BTCUSDT.P",
            "message": "WCC_CLOSE_LONG|/close BTC/USDT",
        })
        self.assertEqual(decoded, {
            "kind": "WCC_CLOSE_LONG",
            "text": "/close BTC/USDT",
        })

    def test_close_placeholder_resolves_for_long_exit(self):
        decoded = relay.decode({
            "ticker": "BTCUSDT.P",
            "message": "WCC_CLOSE_LONG|/close {{SYMBOL}}",
        })
        self.assertEqual(decoded, {
            "kind": "WCC_CLOSE_LONG",
            "text": "/close BTC/USDT",
        })

    def test_close_placeholder_resolves_for_short_exit(self):
        decoded = relay.decode({
            "ticker": "FARTCOINUSDT.P",
            "message": "WCC_CLOSE_SHORT|/close {{SYMBOL}}",
        })
        self.assertEqual(decoded, {
            "kind": "WCC_CLOSE_SHORT",
            "text": "/close FARTCOIN/USDT",
        })

    def test_close_command_cannot_target_another_pair(self):
        with self.assertRaisesRegex(ValueError, "does not match"):
            relay.decode({
                "ticker": "BTCUSDT.P",
                "message": "WCC_CLOSE_LONG|/close ETH/USDT",
            })

    def test_close_placeholder_rejects_unresolvable_ticker(self):
        with self.assertRaisesRegex(ValueError, "cannot resolve"):
            relay.decode({
                "ticker": "UNKNOWNPAIR",
                "message": "WCC_CLOSE_SHORT|/close {{SYMBOL}}",
            })

    def test_entry_prices_are_tick_aligned_and_tildes_become_real_lines(self):
        payload = {
            "ticker": "BTCUSDT.P",
            "price": "100",
            "message": (
                "WCC_LONG|50|30|10|Isolated|1|"
                "Pair: #BTC/USDT~Entry: {entry}~TP: {tp}~SL: {sl}~"
                "Leverage: {leverage}~Margin: {margin}"
            ),
        }
        rules = {"tick_size": Decimal("0.01"), "status": "TRADING"}
        with patch.object(relay, "get_binance_symbol_rules", return_value=rules):
            decoded = relay.decode(payload)

        self.assertEqual(decoded["kind"], "WCC_LONG")
        self.assertEqual(
            decoded["text"],
            "Pair: #BTC/USDT\nEntry: 100.00\nTP: 150.00\nSL: 70.00"
            "\nLeverage: 10\nMargin: Isolated",
        )
        self.assertNotIn("\\n", decoded["text"])

    def test_webhook_acknowledges_without_waiting_for_telegram(self):
        payload = {
            "ticker": "BTCUSDT.P",
            "price": "100",
            "time": "2026-12-24T00:00:00Z",
            "order_id": "close-test-1",
            "message": "WCC_CLOSE_LONG|/close BTC/USDT",
        }
        with patch.multiple(relay, _events={}, _pending_by_symbol={}, _sent_history=deque(), _next_seq=0), patch.object(relay, "start_delivery_workers", return_value=True), patch.object(relay, "telegram_send") as send:
            response = relay.app.test_client().post("/webhook", json=payload)
            self.assertEqual(response.status_code, 202)
            self.assertTrue(response.get_json()["queued"])
            duplicate = relay.app.test_client().post("/webhook", json=payload)
            self.assertEqual(duplicate.status_code, 200)
            self.assertTrue(duplicate.get_json()["duplicate"])
            row = relay.claim()
            self.assertEqual(row["kind"], "WCC_CLOSE_LONG")
            self.assertIsNone(relay.claim())
            send.assert_not_called()



if __name__ == "__main__":
    unittest.main()
