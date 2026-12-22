# WCC Config C multi-pair relay

## TradingView alert

- Condition: the WCC strategy, **Order fills only**.
- Webhook URL: `https://<your-render-service>/webhook`
- Message:

```json
{"ticker":"{{ticker}}","price":"{{strategy.order.price}}","time":"{{timenow}}","order_id":"{{strategy.order.id}}","message":"{{strategy.order.alert_message}}"}
```

Keep `{{ticker}}` dynamic. Do not hardcode ICPUSDT or another pair in the alert JSON. The Pine script substitutes the chart's pair into its signal text, for example `#ICP/USDT` and `/close ICP/USDT`, or `#BTC/USDT` and `/close BTC/USDT`.

## Multi-pair behaviour

The relay accepts valid TradingView chart tickers such as `ICPUSDT.P`, `BTCUSDT.P`, `ETHUSDT.P`, `SOLUSDT.P`, and their non-suffixed forms. It no longer has an ICP-only allowlist.

For entry messages (`WCC_LONG` / `WCC_SHORT`), the relay fills `{entry}`, `{tp}`, `{sl}`, `{leverage}`, and `{margin}` in the Pine-generated alert template. For exit messages (`WCC_CLOSE_LONG` / `WCC_CLOSE_SHORT`), it forwards the already-substituted `/close BASE/QUOTE` command.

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
