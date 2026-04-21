"""
producer/src/main.py

Entry point for the producer microservice.

Responsibilities:
  1. Configure the root logger (stdout, Docker-friendly — no file handlers).
  2. Register SIGTERM / SIGINT handlers for graceful shutdown.
  3. Run the hot loop: generate → send → sleep to honour the target rate.
  4. Flush in-flight messages before exiting.

The hot loop uses `time.monotonic()` to account for processing time when
computing the sleep duration, so the actual throughput tracks
`producer_events_per_second` accurately even under mild CPU load.
"""

from __future__ import annotations

import logging
import signal
import sys
import time

from .config import settings
from .generators.financial import FinancialTransactionGenerator
from .producer import KafkaTransactionProducer

# ---------------------------------------------------------------------------
# Logging — one-time root logger setup; all module loggers inherit this.
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=settings.log_level.upper(),
    format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    stream=sys.stdout,
    force=True,   # override any handlers set before this module loads
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------
_running = True


def _handle_signal(signum: int, _frame) -> None:
    global _running
    logger.info("Signal %d received — initiating graceful shutdown…", signum)
    _running = False


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def main() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    generator = FinancialTransactionGenerator(
        anomaly_rate=settings.producer_anomaly_rate,
    )
    producer = KafkaTransactionProducer()

    # Pre-compute sleep interval from the desired rate.
    interval: float = 1.0 / settings.producer_events_per_second
    produced: int = 0

    logger.info(
        "Producer started | rate=%d events/s  anomaly_rate=%.1f%%  topic=%s",
        settings.producer_events_per_second,
        settings.producer_anomaly_rate * 100,
        settings.kafka_topic,
    )

    while _running:
        loop_start = time.monotonic()

        tx = generator.generate()
        producer.send(tx)
        produced += 1

        # Emit a heartbeat log every 500 events to avoid flooding stdout
        # while still confirming the loop is alive.
        if produced % 500 == 0:
            logger.info(
                "Heartbeat | produced=%d  last_amount=$%.2f  anomaly=%s",
                produced,
                tx.amount,
                tx.is_synthetic_anomaly,
            )

        # Sleep for the remainder of the target interval, accounting for
        # the time spent generating + producing.
        elapsed = time.monotonic() - loop_start
        sleep_for = interval - elapsed
        if sleep_for > 0:
            time.sleep(sleep_for)

    # Drain any messages still in librdkafka's internal queue.
    producer.flush()
    logger.info("Producer stopped cleanly | total_produced=%d", produced)


if __name__ == "__main__":
    main()
