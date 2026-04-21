"""
dashboard/src/config.py
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class DashboardSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        protected_namespaces=(),
    )

    # ---- Kafka ----
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic_scored: str = "scored-transactions"
    kafka_consumer_group: str = "dashboard-consumer-group"
    kafka_client_id: str = "anomaly-engine-dashboard"

    # ---- UI ----
    dashboard_host: str = "0.0.0.0"
    dashboard_port: int = 8050
    # Rolling window: keep the last N scored transactions in memory
    dashboard_deque_maxlen: int = 1000
    dashboard_refresh_interval_ms: int = 1000

    # ---- Observability ----
    log_level: str = "INFO"


settings = DashboardSettings()
