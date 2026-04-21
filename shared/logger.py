"""
shared/logger.py

Centralised logging configuration for every microservice.

Rules enforced here:
  - Always write to stdout (not files) — Docker / Kubernetes collect stdout.
  - Use a single structured format so log aggregators (Loki, Datadog) can
    parse fields without custom pipelines.
  - Call `configure_logging()` exactly once, in each service's main.py.
    All subsequent `logging.getLogger(__name__)` calls inherit the config.
"""

from __future__ import annotations

import logging
import sys


_LOG_FORMAT = "%(asctime)s %(levelname)-8s %(name)s — %(message)s"
_DATE_FORMAT = "%Y-%m-%dT%H:%M:%S"


def configure_logging(level: str = "INFO") -> None:
    """
    Configure the root logger.  Safe to call multiple times — subsequent
    calls are no-ops so tests don't double-attach handlers.
    """
    root = logging.getLogger()
    if root.handlers:
        return   # already configured

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter(fmt=_LOG_FORMAT, datefmt=_DATE_FORMAT))

    root.addHandler(handler)
    root.setLevel(level.upper())

    # Silence overly chatty third-party loggers
    logging.getLogger("confluent_kafka").setLevel(logging.WARNING)
