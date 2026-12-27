"""Gunicorn loads this configuration in its master; start relay threads after fork."""
def post_worker_init(worker):
    from app import start_delivery_workers
    if not start_delivery_workers():
        raise RuntimeError("Telegram delivery workers failed to start")
