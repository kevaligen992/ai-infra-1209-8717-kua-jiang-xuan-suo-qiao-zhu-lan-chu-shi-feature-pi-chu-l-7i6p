from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


DRIFT_OK = "OK"
DRIFT_EMPTY_PREDICTIONS = "EMPTY_PREDICTIONS"
DRIFT_EMPTY_RELEVANT_SET = "EMPTY_RELEVANT_SET"
DRIFT_ALL_NEGATIVE_BUCKET = "ALL_NEGATIVE_BUCKET"


@dataclass(frozen=True)
class FeatureDriftMetric:
    feature_name: str
    baseline_count: int
    live_count: int
    psi: float
    ks_statistic: float
    severity: str
    status_codes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "baseline_count": self.baseline_count,
            "live_count": self.live_count,
            "psi": round(self.psi, 6),
            "ks_statistic": round(self.ks_statistic, 6),
            "severity": self.severity,
            "status_codes": list(self.status_codes),
        }


@dataclass(frozen=True)
class RankingBucketDiagnostics:
    prediction_count: int
    relevant_positive_count: int
    predicted_positive_count: int
    precision_at_k: float
    recall_at_k: float
    status_codes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "prediction_count": self.prediction_count,
            "relevant_positive_count": self.relevant_positive_count,
            "predicted_positive_count": self.predicted_positive_count,
            "precision_at_k": round(self.precision_at_k, 6),
            "recall_at_k": round(self.recall_at_k, 6),
            "status_codes": list(self.status_codes),
        }


@dataclass
class DriftEvaluationReport:
    baseline_count: int
    live_count: int
    tier_coverage: dict[str, float]
    ood_ratio: float
    feature_metrics: dict[str, FeatureDriftMetric] = field(default_factory=dict)
    ranking_diagnostics: RankingBucketDiagnostics | None = None
    status_codes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "baseline_count": self.baseline_count,
            "live_count": self.live_count,
            "tier_coverage": {k: round(v, 4) for k, v in self.tier_coverage.items()},
            "ood_ratio": round(self.ood_ratio, 4),
            "status_codes": list(self.status_codes),
            "feature_metrics": {k: v.to_dict() for k, v in self.feature_metrics.items()},
            "ranking_diagnostics": (
                self.ranking_diagnostics.to_dict() if self.ranking_diagnostics else None
            ),
        }
