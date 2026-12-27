# WCC Config C V2 — candidate (not production-approved)

Existing Pine, alert envelope, TP/SL price-move semantics, 1–20x leverage, margin mode, ticker-specific close, and endpoint retained. No webhook authentication added at user's request. This leaves the endpoint exposed and is a material risk.

## Deployment prerequisites
- Existing Render Config C has no disk. Attach a persistent disk at /var/data (may add cost and require a restart). Use one Gunicorn process, one Render instance, no PR preview sharing the live Telegram credentials. The application refuses to start on Render without the persistent mount.
- Run the GitHub Actions offline unit/HTTP suite with real Flask and requests installed.
- Test with a dedicated non-trading Telegram chat and Cornix demo account; do not send sample entry/exit commands to a live channel.
- Verify current positions and drain the existing in-memory queue before cutover.
- Confirm Cornix reversal behavior. Relay cannot verify Binance/Cornix position or close execution from Telegram message acceptance. Explicit reversal metadata is logged; no inferred close is sent automatically. Existing behavior is retained, not claimed fixed.
- External 30% SL at 10x is not liquidation protection. Existing values are retained.

## Queue semantics
SQLite WAL stores accepted payload and event keys before HTTP 202. A worker pool processes distinct symbols concurrently; earlier queued, sending, failed or uncertain events block later events for the same symbol. Known Telegram 429 responses retry up to 3 attempts. Ambiguous transport failures or 5xx responses are NOT automatically replayed, to avoid sending duplicate real signals. A response with Telegram message ID is logged and persisted. A successful Telegram send is not a Cornix or Binance fill confirmation.
Queued events recover after restart; interrupted sending events become uncertain. Operator must reconcile actual Telegram and Cornix records before editing failed/uncertain rows. Do not automatically replay stale entries. The database is not purged automatically. Monitor disk usage and health failed/uncertain counts.
Never run two processes on the same database. Cross-symbol ordering is not guaranteed; per-symbol ordering is by ingress order, not reordered by TradingView timestamps.

## Local validation
14 core tests passed with mocked exchange/Telegram. Actual Flask HTTP integration skipped locally because dependencies are unavailable. CI runs all 15 with requirements.txt installed. No live order alerts were sent.
