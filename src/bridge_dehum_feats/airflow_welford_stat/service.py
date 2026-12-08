from __future__ import annotations

import math
from typing import Any, Iterable

from .contracts import (
    StandardizedMetric,
    WelfordAccumulatorState,
    WelfordFeatureSummary,
    WelfordInputError,
)


DEFAULT_MONITORED_CHANNELS: tuple[str, ...] = (
    "dewpoint_margin_c",
    "anhydrous_enthalpy_kj",
    "baffle_pressure_pa",
    "supply_airflow_m3h",
)


class WelfordRunningStat:
    """Single-pass Welford online mean/variance accumulator immune to large-offset cancellation."""

    def __init__(self, metric_name: str, variance_eps: float = 1e-12) -> None:
        self.metric_name = metric_name
        self.variance_eps = variance_eps
        self.count: int = 0
        self.mean: float = 0.0
        self.m2: float = 0.0
        self.min_val: float | None = None
        self.max_val: float | None = None

    def update(self, value: float) -> None:
        val = float(value)
        if not math.isfinite(val):
            raise WelfordInputError(f"Non-finite sample for {self.metric_name}: {value!r}")
        self.count += 1
        delta = val - self.mean
        self.mean += delta / self.count
        delta2 = val - self.mean
        self.m2 += delta * delta2
        if self.min_val is None or val < self.min_val:
            self.min_val = val
        if self.max_val is None or val > self.max_val:
            self.max_val = val

    def update_many(self, values: Iterable[float]) -> None:
        for val in values:
            self.update(val)

    def sample_variance(self, ddof: int = 1) -> float:
        if self.count <= ddof:
            return 0.0
        var = self.m2 / float(self.count - ddof)
        return max(0.0, var)

    def std_dev(self, ddof: int = 1) -> float:
        var = self.sample_variance(ddof=ddof)
        if var <= self.variance_eps:
            return 0.0
        return math.sqrt(var)

    def is_zero_variance(self, ddof: int = 1) -> bool:
        return self.count < 2 or self.sample_variance(ddof=ddof) <= self.variance_eps

    def standardize(self, value: float, ddof: int = 1) -> StandardizedMetric:
        val = float(value)
        if not math.isfinite(val):
            raise WelfordInputError(f"Non-finite value to standardize for {self.metric_name}: {value!r}")
        guarded = self.is_zero_variance(ddof=ddof)
        sd = self.std_dev(ddof=ddof)
        if guarded or sd <= 0.0:
            z = 0.0
        else:
            z = (val - self.mean) / sd
        return StandardizedMetric(
            metric_name=self.metric_name,
            raw_value=val,
            z_score=z,
            mean=self.mean,
            std_dev=sd,
            zero_variance_guarded=guarded,
        )

    def snapshot(self, ddof: int = 1) -> WelfordAccumulatorState:
        var = self.sample_variance(ddof=ddof)
        sd = self.std_dev(ddof=ddof)
        guarded = self.is_zero_variance(ddof=ddof)
        return WelfordAccumulatorState(
            metric_name=self.metric_name,
            count=self.count,
            mean=self.mean,
            m2=self.m2,
            min_val=self.min_val,
            max_val=self.max_val,
            variance=var,
            std_dev=sd,
            zero_variance_guarded=guarded,
        )


def merge_welford_stats(left: WelfordRunningStat, right: WelfordRunningStat) -> WelfordRunningStat:
    """Merge two Welford accumulators using Chan's numerically stable parallel formula."""
    if left.metric_name != right.metric_name:
        raise WelfordInputError(
            f"Cannot merge mismatched metrics: {left.metric_name} vs {right.metric_name}"
        )
    merged = WelfordRunningStat(
        metric_name=left.metric_name,
        variance_eps=max(left.variance_eps, right.variance_eps),
    )
    if left.count == 0 and right.count == 0:
        return merged
    if left.count == 0:
        merged.count = right.count
        merged.mean = right.mean
        merged.m2 = right.m2
        merged.min_val = right.min_val
        merged.max_val = right.max_val
        return merged
    if right.count == 0:
        merged.count = left.count
        merged.mean = left.mean
        merged.m2 = left.m2
        merged.min_val = left.min_val
        merged.max_val = left.max_val
        return merged

    total = left.count + right.count
    delta = right.mean - left.mean
    merged.count = total
    merged.mean = left.mean + delta * (right.count / float(total))
    merged.m2 = left.m2 + right.m2 + (delta * delta) * (left.count * right.count / float(total))
    merged.min_val = min(left.min_val, right.min_val) if left.min_val is not None and right.min_val is not None else (left.min_val or right.min_val)
    merged.max_val = max(left.max_val, right.max_val) if left.max_val is not None and right.max_val is not None else (left.max_val or right.max_val)
    return merged


class AirflowWelfordService:
    """Multi-channel Welford standardization service for bridge supply airflow & dewpoint metrics."""

    def __init__(
        self,
        channels: tuple[str, ...] = DEFAULT_MONITORED_CHANNELS,
        variance_eps: float = 1e-12,
    ) -> None:
        self.channels = channels
        self.variance_eps = variance_eps

    def fit_and_standardize(
        self,
        records: Iterable[dict[str, Any]],
        ddof: int = 1,
    ) -> WelfordFeatureSummary:
        rows = list(records)
        accumulators = {
            ch: WelfordRunningStat(metric_name=ch, variance_eps=self.variance_eps)
            for ch in self.channels
        }
        for row in rows:
            for ch in self.channels:
                if ch in row and row[ch] is not None:
                    accumulators[ch].update(float(row[ch]))

        standardized_rows: list[dict[str, StandardizedMetric]] = []
        for row in rows:
            std_row: dict[str, StandardizedMetric] = {}
            for ch in self.channels:
                if ch in row and row[ch] is not None:
                    std_row[ch] = accumulators[ch].standardize(float(row[ch]), ddof=ddof)
            standardized_rows.append(std_row)

        states = {ch: acc.snapshot(ddof=ddof) for ch, acc in accumulators.items()}
        zero_var_chs = sorted(ch for ch, st in states.items() if st.zero_variance_guarded)
        return WelfordFeatureSummary(
            sample_count=len(rows),
            channel_states=states,
            standardized_rows=standardized_rows,
            zero_variance_channels=zero_var_chs,
        )
