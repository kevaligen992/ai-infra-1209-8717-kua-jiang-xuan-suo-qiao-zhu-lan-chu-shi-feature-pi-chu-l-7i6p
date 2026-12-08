from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class WelfordInputError(ValueError):
    """Raised when non-finite numeric samples are passed into strict Welford updates."""


@dataclass(frozen=True)
class WelfordAccumulatorState:
    metric_name: str
    count: int
    mean: float
    m2: float
    min_val: float | None
    max_val: float | None
    variance: float
    std_dev: float
    zero_variance_guarded: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_name": self.metric_name,
            "count": self.count,
            "mean": round(self.mean, 8),
            "m2": round(self.m2, 10),
            "min_val": self.min_val,
            "max_val": self.max_val,
            "variance": round(self.variance, 10),
            "std_dev": round(self.std_dev, 8),
            "zero_variance_guarded": self.zero_variance_guarded,
        }


@dataclass(frozen=True)
class StandardizedMetric:
    metric_name: str
    raw_value: float
    z_score: float
    mean: float
    std_dev: float
    zero_variance_guarded: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_name": self.metric_name,
            "raw_value": round(self.raw_value, 6),
            "z_score": round(self.z_score, 8),
            "mean": round(self.mean, 6),
            "std_dev": round(self.std_dev, 6),
            "zero_variance_guarded": self.zero_variance_guarded,
        }


@dataclass
class WelfordFeatureSummary:
    sample_count: int
    channel_states: dict[str, WelfordAccumulatorState] = field(default_factory=dict)
    standardized_rows: list[dict[str, StandardizedMetric]] = field(default_factory=list)
    zero_variance_channels: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_count": self.sample_count,
            "zero_variance_channels": list(self.zero_variance_channels),
            "channel_states": {k: v.to_dict() for k, v in self.channel_states.items()},
            "standardized_rows": [
                {k: m.to_dict() for k, m in row.items()}
                for row in self.standardized_rows
            ],
        }
