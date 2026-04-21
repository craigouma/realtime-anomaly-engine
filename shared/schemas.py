"""
shared/schemas.py

Canonical data contracts for the anomaly engine.
Both the producer (writes) and consumer (reads) import from here —
any schema change is enforced in one place.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from pydantic import BaseModel, Field


class GeoCoordinate(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0, description="Latitude in decimal degrees")
    lon: float = Field(..., ge=-180.0, le=180.0, description="Longitude in decimal degrees")


class FinancialTransaction(BaseModel):
    transaction_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="UUID v4 — unique per event",
    )
    user_id: str = Field(..., description="Synthetic user identifier")
    amount: float = Field(..., gt=0.0, description="Transaction amount in `currency`")
    currency: str = Field(default="USD", max_length=3, description="ISO 4217 currency code")
    timestamp: datetime = Field(..., description="UTC event time")
    location: GeoCoordinate = Field(..., description="Merchant / terminal geo-coordinate")
    merchant_category: str = Field(..., description="Merchant category code label")
    is_synthetic_anomaly: bool = Field(
        default=False,
        description="True when the event was intentionally injected as an anomaly. "
                    "Used for labelled evaluation; never set by production data.",
    )

    def to_kafka_bytes(self) -> bytes:
        """Serialise to UTF-8 JSON bytes ready for Kafka transport."""
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_kafka_bytes(cls, raw: bytes) -> "FinancialTransaction":
        """Deserialise from Kafka message value bytes."""
        return cls.model_validate_json(raw.decode("utf-8"))


class ScoredTransaction(FinancialTransaction):
    """
    A FinancialTransaction enriched with IsolationForest inference results.

    Published to the `scored-transactions` topic so every downstream
    consumer (dashboard, alerting, audit log) receives a self-contained
    record — no join against the original topic required.
    """

    if_score: float = Field(
        ...,
        description="Raw IsolationForest score_samples() output. "
                    "Negative values are more anomalous; positive are more normal.",
    )
    predicted_anomaly: bool = Field(
        ...,
        description="True when IsolationForest predict() returned -1.",
    )
