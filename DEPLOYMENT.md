# WCC Config C multi-pair relay

## TradingView alert

- Condition: the WCC strategy, **Order fills only**.
- Webhook URL: `https://<your-render-service>/webhook`
- Message:

```json
{"ticker":"{{ticker}}","price":"{{strategy.order.price}}","time":"{{timenow}}","order_id":"{{strategy.order.id}}","message":"{{strategy.order.alert_message}}"}
```

Keep `{{ticker}}` dynamic. Do not hardcode ICPUSDT or another pair in the alert JSON. The Pine script substitutes the chart's pair into its signal text, for example `#ICP/USDT` and `/close ICP/USDT`, or `#BTC/USDT` and `/close BTC/USDT`.

## Cornix First Entry as Market configuration

Keep the signal's `Entry` field numeric and tick-valid. Cornix uses that first entry target as the reference price for its **First Entry as Market** feature; do not send the literal text `Entry: Market`.

In the Cornix Signals Bot, set:
- **First Entry as Market:** Personal (enabled)
- **Maximum Price Cap:** choose a small tested cap (start with 0.20% for fast signals)
- **When to Activate:** Immediately for fast signals that can close before the original entry target is touched

This Cornix feature is not a true exchange market order. It progressively adjusts the first entry limit price within the configured range until filled or until the cap is reached. After the cap is reached, an unfilled order can remain open until filled or canceled.

The relay keeps the numeric entry rounded to the Binance symbol's `PRICE_FILTER.tickSize`. TP/SL are also rounded to valid ticks. The relay does not receive Cornix fill callbacks, so TP/SL remain calculated from TradingView's simulated order-fill price rather than Cornix's actual average fill. Verify that difference in Demo before live use.

## Multi-pair behaviour

The relay accepts valid TradingView chart tickers such as `ICPUSDT.P`, `BTCUSDT.P`, `ETHUSDT.P`, `SOLUSDT.P`, and their non-suffixed forms. It no longer has an ICP-only allowlist.

For entry messages (`WCC_LONG` / `WCC_SHORT`), the relay fills `{entry}`, `{tp}`, `{sl}`, `{leverage}`, and `{margin}` in the Pine-generated alert template. `{entry}`, `{tp}`, and `{sl}` remain numeric and are formatted to Binance's tick size for every listed pair. For exit messages (`WCC_CLOSE_LONG` / `WCC_CLOSE_SHORT`), it forwards the already-substituted `/close BASE/QUOTE` command.

## Required environment variables

- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`

## Operational notes

- The webhook endpoint is `/webhook`.
- The health endpoint is `/health`.
- Deduplication is in memory and resets when the service restarts.
- No webhook authentication is implemented in this version.
- Configure the Cornix bot to accept all required pairs and confirm its reversal behaviour.
- Set the Cornix order amount separately; the WCC alert payload does not transmit the Pine strategy's 10% equity sizing.
- Test every pair and both entry/exit directions in demo before enabling live execution.
- Create a separate TradingView alert for each chart symbol; the strategy code itself can be the same across charts.


## Alert delivery and verification

- Entry and symbol-scoped close alerts are validated, then placed on one FIFO in-memory queue. The webhook responds with HTTP 202 immediately; Telegram delivery runs asynchronously, with up to three attempts for transient failures.
- The relay converts the Pine template's `~` separators into actual line breaks. Entry, TP and SL values are rounded to the Binance symbol's tick size and formatted to that precision.
- The queue and duplicate-suppression state are in memory. A service restart can discard events that were accepted but not yet delivered, and the deduplication window resets after a restart. Check Render application logs for delivery failures.
- Before live trading, run a controlled demo entry and matching close for each pair. Confirm the Telegram text, Cornix order creation, pair-only close behaviour, and the actual Cornix fill versus the TradingView reference price.
