# WCC Config C V2.2 — post-fork no-disk relay

Replaces the temporary SQLite database after production webhook 503 errors. Existing Pine, alert JSON, precise Decimal/tick-size price processing, TP/SL price-move semantics, 1–20x leverage, margin mode, symbol-specific close, and webhook URL retained. No webhook authentication added at user's request; this is a material security risk.

## Deployment
One Gunicorn HTTP worker process, one Render instance. Delivery threads start in post_worker_init (after fork); first request also initializes them idempotently if custom Gunicorn configuration omits the hook. Never launch delivery threads during app import. No persistent disk, database or SQLite file. Do not enable multiple processes or replicas sharing production Telegram credentials. Verify active positions and reconcile previously failed or pending signals before cutover; never automatically replay old close alerts.

## Queue
Thread-safe condition-variable queue, three workers, FIFO per symbol, parallel across distinct symbols. Ingress validates and accepts into memory before responding 202; delivery happens asynchronously. Duplicate event keys remain for 24 hours after successful delivery; unresolved events are not evicted. Restart, redeploy, crash, or rollback loses queued signals and all duplicate history. No durable delivery or exactly-once guarantee.

Queue limit: 4096 unresolved events, 20000 total retained keys, 16 KiB HTTP body. Capacity returns 503 with a ticker/signal-type reason; duplicate requests are still acknowledged. Known Telegram 429 responses retry; ambiguous transport failures or 5xx are not automatically retried. Failed or uncertain events block later same-symbol alerts to avoid unsafe reordering; reconcile actual positions immediately if observed. Other symbols proceed independently.

## Monitoring
GET /health and GET / (including HEAD) return readiness only if all three delivery threads are alive in the serving process. /webhook rejects new work with 503 if workers are unavailable. GET /status returns counts, including sent, delivery_workers, process_id, blocked_pairs, failed and uncertain. Telegram acknowledgement message_id is logged, not proof of exchange execution. Logs identify accepted, rejected, duplicate and delivered alert types, without logging credentials or raw payloads.

## Validation
GitHub Actions on Python 3.12 and 3.14; offline tests and real Gunicorn HTTP integration (default, preload, and preload without custom config) include concurrent ingress, duplicate detection, the reported ICNT close payload, per-pair ordering, failure isolation, queue limits and HTTP readiness. Mock Telegram and Binance only; never send test alerts to a live channel. Live trade delivery remains unverified until observed safely.
