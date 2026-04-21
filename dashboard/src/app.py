"""
dashboard/src/app.py

Entry point for the Dash dashboard microservice.

Threading model:
  Main thread  — runs the Dash/Flask dev server (or gunicorn in production).
  Daemon thread — runs a confluent-kafka Consumer that polls `scored-transactions`
                  and appends ScoredTransaction objects to a bounded deque.

The daemon thread is marked daemon=True so it terminates automatically when
the main process exits — no explicit shutdown logic required.

State sharing:
  _window  — collections.deque(maxlen=N), the rolling transaction window.
  _lock    — threading.Lock protecting reads/writes to _window.
  Both are passed into register_callbacks() as closures to avoid module-level
  globals being imported across files.
"""

from __future__ import annotations

import collections
import logging
import threading

from confluent_kafka import Consumer, KafkaError

from shared.logger import configure_logging
from shared.schemas import ScoredTransaction

from .config import settings

configure_logging(settings.log_level)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Shared state — the rolling window that the callback reads from
# ---------------------------------------------------------------------------
_lock: threading.Lock = threading.Lock()
_window: collections.deque = collections.deque(maxlen=settings.dashboard_deque_maxlen)


# ---------------------------------------------------------------------------
# Background Kafka consumer thread
# ---------------------------------------------------------------------------

def _kafka_thread() -> None:
    """
    Continuously poll `scored-transactions` and append to _window.

    Runs as a daemon thread — no return, no shutdown needed.
    Auto-commit is enabled because this consumer is display-only;
    losing a few messages on crash is acceptable.
    """
    conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_consumer_group,
        "client.id": settings.kafka_client_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    }
    consumer = Consumer(conf)
    consumer.subscribe([settings.kafka_topic_scored])
    logger.info(
        "Dashboard Kafka thread started | brokers=%s topic=%s",
        settings.kafka_bootstrap_servers,
        settings.kafka_topic_scored,
    )

    while True:
        msg = consumer.poll(timeout=0.1)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                logger.error("Dashboard consumer error: %s", msg.error())
            continue

        try:
            tx = ScoredTransaction.from_kafka_bytes(msg.value())
            with _lock:
                _window.append(tx)
        except Exception as exc:
            logger.warning("Failed to parse scored transaction: %s", exc)


# ---------------------------------------------------------------------------
# Start the background thread before creating the Dash app so that data
# starts flowing as soon as the process boots.
# ---------------------------------------------------------------------------
_thread = threading.Thread(target=_kafka_thread, daemon=True, name="kafka-consumer")
_thread.start()

# ---------------------------------------------------------------------------
# Dash application
# ---------------------------------------------------------------------------
import dash  # noqa: E402

from .callbacks import register_callbacks  # noqa: E402
from .layout import layout                 # noqa: E402

app = dash.Dash(
    __name__,
    title="Anomaly Engine",
    update_title=None,      # suppress "Updating…" tab title on each interval
)

# Suppress callback exceptions so Dash doesn't complain about IDs that
# are dynamically injected by the interval before first render.
app.config.suppress_callback_exceptions = False

app.layout = layout

# Patch the interval to use the configured refresh rate
app.layout["interval"].interval = settings.dashboard_refresh_interval_ms

register_callbacks(app, _window, _lock)

# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    logger.info(
        "Dashboard starting | host=%s port=%d",
        settings.dashboard_host,
        settings.dashboard_port,
    )
    app.run(
        debug=False,
        host=settings.dashboard_host,
        port=settings.dashboard_port,
        use_reloader=False,   # reloader spawns a second process, breaking the daemon thread
    )
