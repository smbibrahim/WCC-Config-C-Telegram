# WCC Config C multi-pair relay

## TradingView alert

- Condition: the WCC strategy, **Order fills only**.
- Webhook URL: `https://<your-render-service>/webhook`
- Message:

```json
{"ticker":"{{ticker}}","price":"{{strategy.order.price}}","time":"{{timenow}}","order_id":"{{strategy.order.id}}","message":"{{strategy.order.alert_message}}"}
```

Keep `{{ticker}}` dynamic. Do not hardcode ICPUSDT or another pair in the alert JSON. The Pine script substitutes the chart's pair into its signal text, for example `#ICP/USDT` and `/close ICP/USDT`, or `#BTC/USDT` and `/close BTC/USDT`.

## Cornix market-entry mode

The relay defaults to `CORNIX_ENTRY_MODE=MARKET`. In this mode, entry alerts render `Entry: Market` for Cornix; the relay still calculates tick-valid TP/SL prices from the TradingView order-fill price. Set `CORNIX_ENTRY_MODE=LIMIT` only if you intentionally want the rounded numeric entry price.

In Cornix, edit the Signals Bot and set **First Entry as Market** to **Personal** (enabled), rather than Off. Review and save the bot settings. This is a separate Cornix-side setting; changing the relay alone does not change the bot configuration.

**Important execution caveat:** Market entry means Cornix fills at the live market price, which can differ from TradingView's simulated fill. The numeric TP/SL levels in this relay remain calculated from TradingView's fill price, not Cornix's actual fill. Verify the difference in Demo before live use; this relay does not receive Cornix fill callbacks or reconcile positions.

## Multi-pair behaviour

The relay accepts valid TradingView chart tickers such as `ICPUSDT.P`, `BTCUSDT.P`, `ETHUSDT.P`, `SOLUSDT.P`, and their non-suffixed forms. It no longer has an ICP-only allowlist.

For entry messages (`WCC_LONG` / `WCC_SHORT`), the relay fills `{entry}`, `{tp}`, `{sl}`, `{leverage}`, and `{margin}` in the Pine-generated alert template. By default `{entry}` becomes `Market`; TP/SL remain Binance tick-size formatted. Set `CORNIX_ENTRY_MODE=LIMIT` to restore a numeric entry. For exit messages (`WCC_CLOSE_LONG` / `WCC_CLOSE_SHORT`), it forwards the already-substituted `/close BASE/QUOTE` command.

## Required environment variables

- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`
- `CORNIX_ENTRY_MODE` (optional; defaults to `MARKET`; allowed values: `MARKET`, `LIMIT`)

## Operational notes

- The webhook endpoint is `/webhook`.
- The health endpoint is `/health`.
- Deduplication is in memory and resets when the service restarts.
- No webhook authentication is implemented in this version.
- Configure the Cornix bot to accept all required pairs and confirm its reversal behaviour.
- Set the Cornix order amount separately; the WCC alert payload does not transmit the Pine strategy's 10% equity sizing.
- Test every pair and both entry/exit directions in demo before enabling live execution.
- Create a separate TradingView alert for each chart symbol; the strategy code itself can be the same across charts.
