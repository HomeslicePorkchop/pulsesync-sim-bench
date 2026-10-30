"""Synthetic vital signs: a per-patient baseline with mean-reverting noise."""

from __future__ import annotations

import random
from dataclasses import dataclass

# Critical SpO2 readings sit well below the rules engine's example instant
# threshold (SpO2 < 90, pulsesync-backend #7), so one critical frame trips
# exactly one rule and the other vitals stay normal.
CRITICAL_SPO2_RANGE = (82.0, 86.0)


@dataclass(frozen=True)
class Vitals:
    heart_rate_bpm: float
    spo2_percent: float
    temperature_celsius: float


@dataclass
class _Signal:
    """An Ornstein-Uhlenbeck style signal that drifts around its baseline."""

    baseline: float
    noise: float
    low: float
    high: float
    value: float = 0.0

    def __post_init__(self) -> None:
        self.value = self.baseline

    def step(self, rng: random.Random, reversion: float = 0.2) -> float:
        self.value += reversion * (self.baseline - self.value) + rng.gauss(0.0, self.noise)
        self.value = min(self.high, max(self.low, self.value))
        return round(self.value, 1)


class VitalsModel:
    """Generates one patient's readings, one call to ``next()`` per frame."""

    def __init__(self, rng: random.Random) -> None:
        self._rng = rng
        # Clamps keep normal readings inside healthy adult resting ranges, so
        # only injected critical frames cross alert thresholds.
        self._hr = _Signal(baseline=rng.uniform(62.0, 88.0), noise=1.5, low=55.0, high=100.0)
        self._spo2 = _Signal(baseline=rng.uniform(96.0, 99.0), noise=0.3, low=94.0, high=100.0)
        self._temp = _Signal(baseline=rng.uniform(36.5, 37.1), noise=0.03, low=36.1, high=37.5)

    def next(self) -> Vitals:
        return Vitals(
            heart_rate_bpm=self._hr.step(self._rng),
            spo2_percent=self._spo2.step(self._rng),
            temperature_celsius=self._temp.step(self._rng),
        )

    def critical(self) -> Vitals:
        """A reading with critically low SpO2. The normal signals still advance."""
        normal = self.next()
        return Vitals(
            heart_rate_bpm=normal.heart_rate_bpm,
            spo2_percent=round(self._rng.uniform(*CRITICAL_SPO2_RANGE), 1),
            temperature_celsius=normal.temperature_celsius,
        )
