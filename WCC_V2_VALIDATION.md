# WCC Config C V2 — candidate (not production-approved)

Existing Pine, alert envelope, TP/SL price-move semantics, 1–20x leverage, margin mode, ticker-specific close, and endpoint retained. No webhook authentication added at user's request. This leaves the endpoint exposed and is a material risk.

## Deployment prerequisites
- User explicitly requested no persistent disk. SQLite is located at /tmp/wcc-config-c-v2.sqlite3. Queue and duplicate history are not durable across Render instance replacement or deployment. One Gunicorn process, one Render instance; avoid PR previews sharing live Telegram credentials.
- Run the GitHub Actions offline unit/HTTP suite with real Flask and requests installed.
- Test with a dedicated non-trading Telegram chat and Cornix demo account; do not send sample entry/exit commands to a live channel.
- Verify current positions and drain the existing in-memory queue before cutover.
- Confirm Cornix reversal behavior. Relay cannot verify Binance/Cornix position or close execution from Telegram message acceptance. Explicit reversal metadata is logged; no inferred close is sent automatically. Existing behavior is retained, not claimed fixed.
- External 30% SL at 10x is not liquidation protection. Existing values are retained.

## Queue semantics
SQLite WAL stores accepted payload and event keys before HTTP 202. A worker pool processes distinct symbols concurrently; earlier queued, sending, failed or uncertain events block later events for the same symbol. Known Telegram 429 responses retry up to 3 attempts. Ambiguous transport failures or 5xx responses are NOT automatically replayed, to avoid sending duplicate real signals. A response with Telegram message ID is logged and stored in the temporary database. A successful Telegram send is not a Cornix or Binance fill confirmation.
Queued events recover only if the same SQLite file remains available; interrupted sending events become uncertain. Render redeploys or instance replacement can erase queued alerts and deduplication history. Operator must reconcile actual Telegram and Cornix records before editing failed/uncertain rows. Do not automatically replay stale entries. The database is not purged automatically. Monitor disk usage and `/status` failed/uncertain counts.
Never run two processes on the same database. Cross-symbol ordering is not guaranteed; per-symbol ordering is by ingress order, not reordered by TradingView timestamps.

## Render readiness update
`GET /health`, `GET /`, and their HEAD equivalents return 200 after successful database initialization, without querying SQLite on each probe. Queue counters and database availability are exposed separately at `GET /status`; this endpoint returns 503 if the database is unavailable. Workers poll at 250 ms when idle, rather than 100 ms. Do not use the lightweight health check as proof of delivery to Telegram or Cornix.

## Validation
Run the core and Flask HTTP regression suite on Python 3.12 and 3.14 in GitHub Actions. The tests mock exchange and Telegram calls and must never send live alerts. Production delivery remains unverified until observed safely.
