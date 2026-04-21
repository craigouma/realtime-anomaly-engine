"""
consumer/src/config.py

All runtime configuration loaded from environment variables via pydantic-settings.
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class ConsumerSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        protected_namespaces=(),   # allow model_* field names without warnings
    )

    # ---- Kafka ----
    # Default to INTERNAL listener; override to localhost:9094 for local runs.
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic: str = "financial-transactions"
    kafka_topic_anomalies: str = "anomalies"
    kafka_topic_scored: str = "scored-transactions"
    kafka_consumer_group: str = "anomaly-detector-group"
    kafka_client_id: str = "anomaly-engine-consumer"

    # How long poll() blocks waiting for messages (ms).
    # 100 ms gives ~sub-second latency while keeping CPU usage low.
    consumer_poll_timeout_ms: int = 100

    # ---- Model ----
    model_warmup_samples: int = 500
    model_n_estimators: int = 100
    # contamination should match producer_anomaly_rate
    model_contamination: float = 0.05
    model_max_buffer_size: int = 5_000
    model_retrain_interval: int = 500

    # ---- Observability ----
    log_level: str = "INFO"


settings = ConsumerSettings()
