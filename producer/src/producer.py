"""
producer/src/producer.py

Kafka I/O layer. Deliberately thin: it serialises the Pydantic model,
calls produce(), drains delivery callbacks, and handles the two most
common failure modes (broker timeout, internal queue overflow).

confluent-kafka is used over kafka-python because its C-extension
(librdkafka) saturates far higher throughputs and exposes the
delivery-report callback pattern, which gives per-message ACK visibility
without blocking the hot loop.
"""

from __future__ import annotations

import logging

from confluent_kafka import KafkaException, Producer

from shared.schemas import FinancialTransaction

from .config import settings

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Producer factory
# ---------------------------------------------------------------------------

def _build_producer() -> Producer:
    """Return a tuned confluent-kafka Producer instance."""
    conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": settings.kafka_client_id,

        # Wait for all in-sync replicas to acknowledge.
        # Safe even on a single broker (ISR = {leader}).
        "acks": "all",

        # Retry transient errors (leader election, network blip) automatically.
        "retries": 5,
        "retry.backoff.ms": 300,

        # Micro-batch: hold messages for up to 5 ms to coalesce into larger
        # network writes.  Keeps p99 latency acceptable while improving
        # throughput vs. linger.ms=0.
        "linger.ms": 5,
        "batch.size": 65_536,       # 64 KB per partition batch

        # lz4 is supported by librdkafka on all platforms without extra deps.
        "compression.type": "lz4",

        # Surface delivery errors immediately in logs rather than silently
        # dropping (default behaviour when no callback is registered).
        "enable.idempotence": True,
    }
    producer = Producer(conf)
    logger.info(
        "Kafka producer created | brokers=%s topic=%s",
        settings.kafka_bootstrap_servers,
        settings.kafka_topic,
    )
    return producer


# ---------------------------------------------------------------------------
# Delivery callback
# ---------------------------------------------------------------------------

def _delivery_report(err, msg) -> None:
    """
    Called by librdkafka's internal thread for every produced message.

    Keep this function fast — it runs on the poll thread, not the main loop.
    """
    if err:
        logger.error(
            "Delivery FAILED | topic=%s partition=%d error=%s",
            msg.topic(), msg.partition(), err,
        )
    else:
        logger.debug(
            "Delivered | topic=%s partition=%d offset=%d size=%d bytes",
            msg.topic(), msg.partition(), msg.offset(), len(msg.value()),
        )


# ---------------------------------------------------------------------------
# Public interface
# ---------------------------------------------------------------------------

class KafkaTransactionProducer:
    """
    Wraps a confluent-kafka Producer, exposing a simple `send()` / `flush()` API.

    Key design decisions:
    - Messages are keyed on `user_id` → Kafka routes all events for the same
      user to the same partition, preserving per-user ordering.
    - `poll(0)` is called after every produce() to drain the internal delivery
      report queue without blocking the hot loop.
    - BufferError (queue full) triggers a blocking flush then a single retry,
      rather than silently dropping the message.
    """

    def __init__(self) -> None:
        self._producer = _build_producer()
        self._topic = settings.kafka_topic

    def send(self, transaction: FinancialTransaction) -> None:
        """Publish one FinancialTransaction. Non-blocking under normal conditions."""
        payload = transaction.to_kafka_bytes()
        key = transaction.user_id.encode("utf-8")

        try:
            self._producer.produce(
                topic=self._topic,
                key=key,
                value=payload,
                on_delivery=_delivery_report,
            )
        except BufferError:
            # Internal librdkafka queue is full (producer is outpacing the broker).
            # Flush synchronously then retry once before propagating.
            logger.warning("Producer queue full — flushing before retry")
            self._producer.flush(timeout=5)
            self._producer.produce(
                topic=self._topic,
                key=key,
                value=payload,
                on_delivery=_delivery_report,
            )
        except KafkaException as exc:
            logger.error("produce() raised KafkaException: %s", exc)
            raise

        # Drain delivery-report callbacks without blocking.
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0) -> None:
        """Block until all in-flight messages are acknowledged or timeout expires."""
        remaining = self._producer.flush(timeout=timeout)
        if remaining:
            logger.warning(
                "%d message(s) not delivered within %.1f s", remaining, timeout
            )
        else:
            logger.info("All messages flushed successfully.")
