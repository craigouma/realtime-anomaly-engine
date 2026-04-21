"""
consumer/src/main.py

Entry point for the consumer / ML inference microservice.
"""

from __future__ import annotations

import signal
import sys

from shared.logger import configure_logging

from .config import settings
from .consumer import AnomalyConsumer
from .detector.isolation_forest import IsolationForestDetector

configure_logging(settings.log_level)

import logging  # noqa: E402 — import after logging is configured

logger = logging.getLogger(__name__)

_running = True


def _handle_signal(signum: int, _frame) -> None:
    global _running
    logger.info("Signal %d received — shutting down consumer…", signum)
    _running = False


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    detector = IsolationForestDetector(
        warmup_samples=settings.model_warmup_samples,
        n_estimators=settings.model_n_estimators,
        contamination=settings.model_contamination,
        max_buffer_size=settings.model_max_buffer_size,
        retrain_interval=settings.model_retrain_interval,
    )

    consumer = AnomalyConsumer(detector=detector)

    logger.info(
        "Consumer started | warmup=%d n_estimators=%d contamination=%.3f",
        settings.model_warmup_samples,
        settings.model_n_estimators,
        settings.model_contamination,
    )

    try:
        while _running:
            consumer.poll_once()
    finally:
        # Runs on both clean shutdown (SIGTERM) and unexpected exceptions.
        consumer.close()
        logger.info("Consumer microservice exited.")
        sys.exit(0)


if __name__ == "__main__":
    main()
