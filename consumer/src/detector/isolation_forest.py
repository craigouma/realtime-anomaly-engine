"""
consumer/src/detector/isolation_forest.py

Isolation Forest anomaly detector with a cold-start buffer.

Lifecycle
---------
  Phase 1 — Cold start (first `warmup_samples` messages):
    Every transaction is added to the buffer. No scoring yet.
    The model is fit once the buffer reaches `warmup_samples`.

  Phase 2 — Inference (all subsequent messages):
    Each transaction is scored against the current model.
    The model is periodically refit on the rolling buffer every
    `retrain_interval` messages to adapt to concept drift.

Feature engineering (2 dimensions)
------------------------------------
  [hour_of_day, amount]

  - `amount`       : the strongest anomaly signal — injected anomalies
                     are $10k–$50k vs. a normal distribution centred ~$45.
  - `hour_of_day`  : temporal context — a $40k wire at 3 AM is structurally
                     different from the same amount at 2 PM.

  Both features are passed through a StandardScaler that is fit on the
  warmup buffer and refit alongside the IsolationForest on each retrain.
  Although IsolationForest's split selection is scale-invariant, the
  contamination-based decision boundary is derived from the score
  distribution, which converges more reliably on standardised inputs.
"""

from __future__ import annotations

import logging
from collections import deque

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

from shared.schemas import FinancialTransaction

from .base import BaseDetector

logger = logging.getLogger(__name__)

# Width of the console banner printed on each detected anomaly.
_BANNER_WIDTH = 72


def _extract_raw_features(tx: FinancialTransaction) -> list[float]:
    """Return the unscaled 2-D feature vector for a transaction."""
    return [
        float(tx.timestamp.hour),   # hour of day in UTC (0–23)
        tx.amount,
    ]


class IsolationForestDetector(BaseDetector):
    """
    Cold-start Isolation Forest with a sliding-window retrain strategy.

    Parameters
    ----------
    warmup_samples    : messages to buffer before the first model fit.
    n_estimators      : trees in the forest.
    contamination     : expected anomaly fraction — should match producer_anomaly_rate.
    max_buffer_size   : FIFO cap on the rolling buffer (older data evicted).
    retrain_interval  : refit every N messages after cold-start completes.
    """

    def __init__(
        self,
        warmup_samples: int = 500,
        n_estimators: int = 100,
        contamination: float = 0.05,
        max_buffer_size: int = 5_000,
        retrain_interval: int = 500,
    ) -> None:
        self._warmup_samples = warmup_samples
        self._n_estimators = n_estimators
        self._contamination = contamination
        self._retrain_interval = retrain_interval

        # Rolling buffer of raw (unscaled) feature vectors.
        # maxlen enforces FIFO eviction — no manual trimming needed.
        self._buffer: deque[list[float]] = deque(maxlen=max_buffer_size)

        self._model: IsolationForest | None = None
        self._scaler: StandardScaler | None = None

        self._messages_since_last_fit: int = 0
        self._total_seen: int = 0
        self._total_flagged: int = 0

    # ------------------------------------------------------------------
    # BaseDetector interface
    # ------------------------------------------------------------------

    @property
    def is_ready(self) -> bool:
        return self._model is not None

    def update(self, transaction: FinancialTransaction) -> None:
        """Ingest one transaction and trigger a refit when thresholds are met."""
        self._buffer.append(_extract_raw_features(transaction))
        self._total_seen += 1
        self._messages_since_last_fit += 1

        if self._model is None and len(self._buffer) >= self._warmup_samples:
            self._fit()
            return

        if self._model is not None and self._messages_since_last_fit >= self._retrain_interval:
            self._fit()

    def score(self, transaction: FinancialTransaction) -> float:
        """
        Return the raw IsolationForest anomaly score for a transaction.

        Negative scores indicate anomalies; positive scores indicate normal.
        Raises RuntimeError if called before cold-start completes.
        """
        if not self.is_ready:
            raise RuntimeError(
                f"Detector not ready — buffered {len(self._buffer)} / {self._warmup_samples}"
            )
        X = self._scaler.transform([_extract_raw_features(transaction)])
        return float(self._model.score_samples(X)[0])

    def is_anomaly(self, transaction: FinancialTransaction) -> bool:
        """
        Return True when the model predicts -1 (anomaly) for this transaction.

        Emits a highly visible WARNING banner so anomalies are impossible to
        miss in stdout / any log aggregator.
        """
        if not self.is_ready:
            return False

        X = self._scaler.transform([_extract_raw_features(transaction)])
        prediction = int(self._model.predict(X)[0])   # 1 = normal, -1 = anomaly
        flagged = prediction == -1

        if flagged:
            self._total_flagged += 1
            raw_score = float(self._model.score_samples(X)[0])
            verdict = (
                "TRUE ANOMALY  [ground-truth confirmed]"
                if transaction.is_synthetic_anomaly
                else "FALSE POSITIVE [model flagged a normal transaction]"
            )
            sep = "!" * _BANNER_WIDTH
            banner = "\n".join([
                "",
                sep,
                "  ANOMALY DETECTED",
                sep,
                f"  TX ID      : {transaction.transaction_id}",
                f"  USER       : {transaction.user_id}",
                f"  AMOUNT     : ${transaction.amount:,.2f}",
                f"  CATEGORY   : {transaction.merchant_category}",
                f"  HOUR (UTC) : {transaction.timestamp.hour:02d}:00",
                f"  IF SCORE   : {raw_score:.6f}  (negative = more anomalous)",
                f"  VERDICT    : {verdict}",
                f"  STATS      : flagged {self._total_flagged} / {self._total_seen} total",
                sep,
            ])
            logger.warning(banner)

        return flagged

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _fit(self) -> None:
        """Fit both the StandardScaler and IsolationForest on the current buffer."""
        X_raw = np.array(list(self._buffer), dtype=np.float64)

        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X_raw)

        model = IsolationForest(
            n_estimators=self._n_estimators,
            contamination=self._contamination,
            random_state=42,
            n_jobs=-1,
        )
        model.fit(X_scaled)

        # Atomically swap — the old model stays active until both are ready.
        self._scaler = scaler
        self._model = model
        self._messages_since_last_fit = 0

        logger.info(
            "Model refit | samples=%d  features=[hour_of_day, amount]  "
            "n_estimators=%d  contamination=%.3f",
            len(X_raw),
            self._n_estimators,
            self._contamination,
        )
