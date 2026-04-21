"""
consumer/src/consumer.py

Kafka I/O layer for the consumer microservice.

Responsibilities:
  1. Poll the `financial-transactions` topic continuously.
  2. Deserialise each message into a FinancialTransaction via the shared schema.
  3. Feed every transaction into the detector (update + score).
  4. When the detector flags an anomaly, publish the same transaction
     (with is_synthetic_anomaly as the ground-truth label) to the
     `anomalies` topic for downstream consumers (the dashboard).

Design notes:
  - Auto-commit is DISABLED.  We commit offsets manually after the
    detector has processed each message.  This prevents the consumer
    group from advancing past a message that crashed mid-processing.
  - A dedicated Producer is embedded in this class to publish anomaly
    events.  Using a single process for consume → score → produce keeps
    the critical path in one thread and avoids cross-process queues.
  - Deserialization errors (malformed JSON, schema mismatch) are caught
    per-message and logged, never crashing the poll loop.
"""

from __future__ import annotations

import logging
from typing import Callable

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from shared.schemas import FinancialTransaction, ScoredTransaction

from .config import settings

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Kafka client factories
# ---------------------------------------------------------------------------

def _build_consumer() -> Consumer:
    conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_consumer_group,
        "client.id": settings.kafka_client_id,
        "auto.offset.reset": "latest",     # only process new messages on first run
        "enable.auto.commit": False,        # manual commit after processing
        "fetch.min.bytes": 1,              # return immediately when data is available
        "max.poll.interval.ms": 300_000,   # 5 min — enough time for a model refit
    }
    c = Consumer(conf)
    c.subscribe([settings.kafka_topic])
    logger.info(
        "Kafka consumer subscribed | brokers=%s topic=%s group=%s",
        settings.kafka_bootstrap_servers,
        settings.kafka_topic,
        settings.kafka_consumer_group,
    )
    return c


def _build_anomaly_producer() -> Producer:
    conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": f"{settings.kafka_client_id}-anomaly-fwd",
        "acks": "all",
        "retries": 3,
        "linger.ms": 0,          # publish anomalies immediately — don't batch
        "compression.type": "lz4",
    }
    return Producer(conf)


def _build_scored_producer() -> Producer:
    conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": f"{settings.kafka_client_id}-scored-fwd",
        "acks": "1",             # leader ack only — throughput > durability for display data
        "retries": 2,
        "linger.ms": 5,          # small batch — 100 events/s * 5 ms = ~0.5 messages max
        "compression.type": "lz4",
    }
    return Producer(conf)


def _anomaly_delivery_report(err, msg) -> None:
    if err:
        logger.error(
            "Anomaly forward FAILED | topic=%s error=%s", msg.topic(), err
        )
    else:
        logger.debug(
            "Anomaly forwarded | topic=%s partition=%d offset=%d",
            msg.topic(), msg.partition(), msg.offset(),
        )


def _scored_delivery_report(err, msg) -> None:
    if err:
        logger.error(
            "Scored forward FAILED | topic=%s error=%s", msg.topic(), err
        )
    else:
        logger.debug(
            "Scored tx forwarded | topic=%s partition=%d offset=%d",
            msg.topic(), msg.partition(), msg.offset(),
        )


# ---------------------------------------------------------------------------
# Public interface
# ---------------------------------------------------------------------------

class AnomalyConsumer:
    """
    Wraps a Kafka Consumer + Producer pair into a simple `poll_once()` API.

    The caller (main.py) owns the loop and the shutdown flag so that
    SIGTERM handling stays in one place.

    Parameters
    ----------
    on_anomaly:
        Optional callback invoked with every flagged FinancialTransaction
        *after* it has been forwarded to the anomalies topic.
        Used by the dashboard bridge in a later phase.
    """

    def __init__(
        self,
        detector,                                   # BaseDetector — avoid circular import
        on_anomaly: Callable[[FinancialTransaction], None] | None = None,
    ) -> None:
        self._consumer = _build_consumer()
        self._anomaly_producer = _build_anomaly_producer()
        self._scored_producer = _build_scored_producer()
        self._detector = detector
        self._on_anomaly = on_anomaly
        self._poll_timeout = settings.consumer_poll_timeout_ms / 1_000  # → seconds

        self._total_consumed: int = 0
        self._total_anomalies: int = 0

    def poll_once(self) -> None:
        """
        Poll for one message, process it, and commit the offset.

        Returns immediately if no message is available within the timeout.
        """
        msg = self._consumer.poll(timeout=self._poll_timeout)

        if msg is None:
            return   # timeout — nothing available yet

        if msg.error():
            # PARTITION_EOF is informational, not an error.
            if msg.error().code() == KafkaError._PARTITION_EOF:
                logger.debug(
                    "Reached end of partition | topic=%s partition=%d offset=%d",
                    msg.topic(), msg.partition(), msg.offset(),
                )
            else:
                raise KafkaException(msg.error())
            return

        self._process(msg)

    def close(self) -> None:
        """Commit pending offsets and cleanly close both clients."""
        try:
            self._consumer.commit(asynchronous=False)
        except Exception:
            pass
        self._consumer.close()
        self._anomaly_producer.flush(timeout=5)
        self._scored_producer.flush(timeout=5)
        logger.info(
            "Consumer closed | total_consumed=%d total_anomalies=%d",
            self._total_consumed,
            self._total_anomalies,
        )

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _process(self, msg) -> None:
        """Deserialise → update detector → score → forward if anomaly → commit."""
        raw: bytes = msg.value()

        try:
            tx = FinancialTransaction.from_kafka_bytes(raw)
        except Exception as exc:
            logger.warning(
                "Skipping undeserializable message | offset=%d error=%s",
                msg.offset(), exc,
            )
            self._consumer.commit(message=msg, asynchronous=False)
            return

        self._total_consumed += 1

        # Always call update() — keeps the buffer and refit cadence correct
        # even during warmup when is_ready is False.
        self._detector.update(tx)

        if not self._detector.is_ready:
            if self._total_consumed % 100 == 0:
                logger.info(
                    "Warming up | buffered=%d needed=%d",
                    self._total_consumed,
                    settings.model_warmup_samples,
                )
            self._consumer.commit(message=msg, asynchronous=False)
            return

        # Obtain score first so ScoredTransaction can be built regardless of
        # whether the transaction is flagged. is_anomaly() is called second
        # because it owns the banner log and the detector's flagged counter.
        if_score = self._detector.score(tx)
        flagged = self._detector.is_anomaly(tx)

        # Publish every scored transaction to the dashboard topic.
        scored_tx = ScoredTransaction(
            **tx.model_dump(),
            if_score=if_score,
            predicted_anomaly=flagged,
        )
        self._publish_scored(scored_tx)

        if flagged:
            self._total_anomalies += 1
            self._forward_anomaly(tx)
            if self._on_anomaly:
                self._on_anomaly(tx)

        # Commit only after successful processing.
        self._consumer.commit(message=msg, asynchronous=False)

    def _forward_anomaly(self, tx: FinancialTransaction) -> None:
        """Publish the flagged transaction to the anomalies topic."""
        try:
            self._anomaly_producer.produce(
                topic=settings.kafka_topic_anomalies,
                key=tx.user_id.encode("utf-8"),
                value=tx.to_kafka_bytes(),
                on_delivery=_anomaly_delivery_report,
            )
            self._anomaly_producer.poll(0)
        except Exception as exc:
            logger.error("Failed to forward anomaly | tx_id=%s error=%s", tx.transaction_id, exc)

    def _publish_scored(self, scored_tx: ScoredTransaction) -> None:
        """Publish every scored transaction (normal + anomalous) to the dashboard topic."""
        try:
            self._scored_producer.produce(
                topic=settings.kafka_topic_scored,
                key=scored_tx.user_id.encode("utf-8"),
                value=scored_tx.to_kafka_bytes(),
                on_delivery=_scored_delivery_report,
            )
            self._scored_producer.poll(0)
        except Exception as exc:
            # A display-topic failure must never crash the main pipeline.
            logger.error("Failed to publish scored tx | tx_id=%s error=%s", scored_tx.transaction_id, exc)
