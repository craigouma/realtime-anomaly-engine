"""
producer/src/generators/financial.py

Generates synthetic financial transactions.

Normal events:
  - Amount drawn from a log-normal distribution (μ=3.8, σ=0.8) which
    centres around ~$45 with a realistic long tail, clamped to $1–$2,000.
  - Location sampled uniformly from the continental US bounding box.
  - Common retail / service merchant categories.

Anomalous events (injected at `anomaly_rate`):
  - Amount in the $10,000–$50,000 range — far outside the normal tail.
  - Location chosen from a curated set of international coordinates that
    are geographically inconsistent with a US-based user profile.
  - High-risk / suspicious merchant categories.
"""

from __future__ import annotations

import random
from datetime import datetime, timezone

from shared.schemas import FinancialTransaction, GeoCoordinate

from .base import BaseGenerator


# ---------------------------------------------------------------------------
# Static lookup tables
# ---------------------------------------------------------------------------

_NORMAL_CATEGORIES: list[str] = [
    "grocery",
    "restaurant",
    "gas_station",
    "retail_apparel",
    "pharmacy",
    "entertainment",
    "ride_share",
    "utilities",
    "online_subscription",
    "home_improvement",
]

_ANOMALY_CATEGORIES: list[str] = [
    "cryptocurrency_exchange",
    "international_wire_transfer",
    "offshore_gaming",
    "unclassified_foreign_merchant",
    "high_value_jewelry",
]

# Continental US bounding box (lat: 24.5–49.0, lon: -124.8 – -66.9)
_US_LAT: tuple[float, float] = (24.5, 49.0)
_US_LON: tuple[float, float] = (-124.8, -66.9)

# International locations considered high-risk for a US-centric user base.
# Using well-known city centroids (publicly available data).
_ANOMALY_LOCATIONS: list[GeoCoordinate] = [
    GeoCoordinate(lat=25.0478, lon=121.5319),   # Taipei
    GeoCoordinate(lat=55.7558, lon=37.6173),    # Moscow
    GeoCoordinate(lat=1.3521,  lon=103.8198),   # Singapore
    GeoCoordinate(lat=-33.8688, lon=151.2093),  # Sydney
    GeoCoordinate(lat=51.5074, lon=-0.1278),    # London
    GeoCoordinate(lat=48.8566, lon=2.3522),     # Paris
    GeoCoordinate(lat=35.6762, lon=139.6503),   # Tokyo
]

_ANOMALY_CURRENCIES: list[str] = ["USD", "EUR", "GBP", "CHF"]

# Pool of 200 synthetic user IDs — realistic cardinality for a demo dataset
_USER_IDS: list[str] = [f"user_{i:04d}" for i in range(1, 201)]


# ---------------------------------------------------------------------------
# Generator implementation
# ---------------------------------------------------------------------------

class FinancialTransactionGenerator(BaseGenerator):
    """
    Produces FinancialTransaction events mixing normal and anomalous records.

    Parameters
    ----------
    anomaly_rate:
        Probability (0.0–1.0) that any given call to `generate()` returns
        an injected anomaly.  Default matches the .env.example value of 5%.
    """

    def __init__(self, anomaly_rate: float = 0.05) -> None:
        if not 0.0 <= anomaly_rate <= 1.0:
            raise ValueError(f"anomaly_rate must be in [0, 1], got {anomaly_rate}")
        self._anomaly_rate = anomaly_rate

    # ------------------------------------------------------------------
    # BaseGenerator interface
    # ------------------------------------------------------------------

    @property
    def anomaly_rate(self) -> float:
        return self._anomaly_rate

    def generate(self) -> FinancialTransaction:
        if random.random() < self._anomaly_rate:
            return self._make_anomaly()
        return self._make_normal()

    # ------------------------------------------------------------------
    # Private factories
    # ------------------------------------------------------------------

    def _make_normal(self) -> FinancialTransaction:
        # Log-normal: most transactions cluster in the $10–$200 band with
        # occasional $500–$2,000 outliers that are still legitimate.
        amount = round(min(max(random.lognormvariate(mu=3.8, sigma=0.8), 1.0), 2_000.0), 2)

        return FinancialTransaction(
            user_id=random.choice(_USER_IDS),
            amount=amount,
            currency="USD",
            timestamp=datetime.now(tz=timezone.utc),
            location=GeoCoordinate(
                lat=round(random.uniform(*_US_LAT), 6),
                lon=round(random.uniform(*_US_LON), 6),
            ),
            merchant_category=random.choice(_NORMAL_CATEGORIES),
            is_synthetic_anomaly=False,
        )

    def _make_anomaly(self) -> FinancialTransaction:
        amount = round(random.uniform(10_000.0, 50_000.0), 2)

        return FinancialTransaction(
            user_id=random.choice(_USER_IDS),
            amount=amount,
            currency=random.choice(_ANOMALY_CURRENCIES),
            timestamp=datetime.now(tz=timezone.utc),
            location=random.choice(_ANOMALY_LOCATIONS),
            merchant_category=random.choice(_ANOMALY_CATEGORIES),
            is_synthetic_anomaly=True,
        )
