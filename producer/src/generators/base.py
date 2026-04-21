"""
producer/src/generators/base.py

Abstract interface that every event generator must implement.
Enforces a consistent contract so the producer loop never needs
to know which data domain it is generating.
"""

from abc import ABC, abstractmethod

from shared.schemas import FinancialTransaction


class BaseGenerator(ABC):

    @abstractmethod
    def generate(self) -> FinancialTransaction:
        """Return a single event — normal or anomalous."""
        ...

    @property
    @abstractmethod
    def anomaly_rate(self) -> float:
        """Fraction of events that are injected anomalies (0.0 – 1.0)."""
        ...
