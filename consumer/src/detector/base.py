"""
consumer/src/detector/base.py

Abstract interface for anomaly detectors.

Keeping the contract separate from the implementation means we can swap
Isolation Forest for a different algorithm (LOF, Autoencoder, etc.) without
touching the consumer pipeline — only the concrete class changes.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from shared.schemas import FinancialTransaction


class BaseDetector(ABC):

    @abstractmethod
    def update(self, transaction: FinancialTransaction) -> None:
        """
        Ingest one transaction into the detector's internal state.

        Called for every message regardless of whether the model is ready
        to score yet (e.g. during warmup buffer accumulation).
        """
        ...

    @abstractmethod
    def score(self, transaction: FinancialTransaction) -> float:
        """
        Return an anomaly score for `transaction`.

        Convention (consistent with scikit-learn):
          Negative scores → more anomalous.
          Positive scores → more normal.

        Raises RuntimeError if called before the detector is ready.
        """
        ...

    @abstractmethod
    def is_anomaly(self, transaction: FinancialTransaction) -> bool:
        """
        Return True if `transaction` should be flagged as an anomaly.

        This is the primary signal consumed by the pipeline.
        """
        ...

    @property
    @abstractmethod
    def is_ready(self) -> bool:
        """
        True once the detector has seen enough data to produce reliable scores.
        The consumer skips scoring (but still calls update()) until this is True.
        """
        ...
