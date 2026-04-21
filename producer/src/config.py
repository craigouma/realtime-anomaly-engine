"""
producer/src/config.py

All runtime configuration is loaded from environment variables.
pydantic-settings validates types and provides defaults, eliminating
bare os.getenv() calls scattered through the codebase.

Dual-listener note
------------------
KAFKA_BOOTSTRAP_SERVERS defaults to "kafka:9092" (the INTERNAL Docker
listener).  When running the producer locally against a running Kafka
container, override via the shell or .env:

    KAFKA_BOOTSTRAP_SERVERS=localhost:9094 python -m producer.src.main
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class ProducerSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",          # ignore unrelated vars from a shared .env
    )

    # ---- Kafka ----
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic: str = "financial-transactions"
    kafka_client_id: str = "anomaly-engine-producer"

    # ---- Throughput ----
    producer_events_per_second: int = 100

    # ---- Data generation ----
    producer_anomaly_rate: float = 0.05

    # ---- Observability ----
    log_level: str = "INFO"


# Module-level singleton — import `settings` everywhere instead of
# constructing ProducerSettings() in multiple places.
settings = ProducerSettings()
