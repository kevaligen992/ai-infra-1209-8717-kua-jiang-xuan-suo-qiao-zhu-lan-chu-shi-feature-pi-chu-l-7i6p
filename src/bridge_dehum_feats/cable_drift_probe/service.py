from __future__ import annotations

import math
from typing import Any, Iterable

from .contracts import (
    DRIFT_ALL_NEGATIVE_BUCKET,
    DRIFT_EMPTY_PREDICTIONS,
    DRIFT_EMPTY_RELEVANT_SET,
    DRIFT_OK,
    DriftEvaluationReport,
    FeatureDriftMetric,
    RankingBucketDiagnostics,
)

DEFAULT_BIN_EDGES: dict[str, tuple[float, ...]] = {
    "dewpoint_margin_c": (-10.0, 2.0, 6.0, 10.0, 14.0, 22.0, 40.0),
    "supply_airflow_m3h": (0.0, 800.0, 1300.0, 1700.0, 2100.0, 3000.0, 8000.0),
    "anhydrous_enthalpy_kj": (-20.0, 20.0, 45.0, 65.0, 85.0, 120.0, 200.0),
}


def _histogram_probs(values: list[float], edges: tuple[float, ...], eps: float = 1e-6) -> list[float]:
    num_bins = len(edges) + 1
    counts = [0] * num_bins
    for val in values:
        placed = False
        for idx, edge in enumerate(edges):
            if val < edge:
                counts[idx] += 1
                placed = True
                break
        if not placed:
            counts[-1] += 1
    denom = float(len(values)) + num_bins * eps
    return [(c + eps) / denom for c in counts]


def compute_smoothed_psi(
    baseline_values: Iterable[float],
    live_values: Iterable[float],
    edges: tuple[float, ...] = (-10.0, 2.0, 6.0, 10.0, 14.0, 22.0, 40.0),
    eps: float = 1e-6,
) -> float:
    """Compute Laplace-smoothed Population Stability Index without log(0) or div-by-zero."""
    base = [float(v) for v in baseline_values if math.isfinite(float(v))]
    live = [float(v) for v in live_values if math.isfinite(float(v))]
    if not base or not live:
        return 0.0
    p_dist = _histogram_probs(base, edges, eps=eps)
    q_dist = _histogram_probs(live, edges, eps=eps)
    psi = 0.0
    for p_val, q_val in zip(p_dist, q_dist):
        psi += (q_val - p_val) * math.log(q_val / p_val)
    return max(0.0, psi)


def compute_ks_statistic(baseline_values: Iterable[float], live_values: Iterable[float]) -> float:
    """Compute two-sample Kolmogorov-Smirnov supremum CDF difference."""
    base = sorted(float(v) for v in baseline_values if math.isfinite(float(v)))
    live = sorted(float(v) for v in live_values if math.isfinite(float(v)))
    if not base or not live:
        return 0.0
    n1, n2 = len(base), len(live)
    i, j = 0, 0
    max_diff = 0.0
    while i < n1 and j < n2:
        if base[i] < live[j]:
            val = base[i]
            while i < n1 and base[i] == val:
                i += 1
        elif live[j] < base[i]:
            val = live[j]
            while j < n2 and live[j] == val:
                j += 1
        else:
            val = base[i]
            while i < n1 and base[i] == val:
                i += 1
            while j < n2 and live[j] == val:
                j += 1
        cdf1 = i / float(n1)
        cdf2 = j / float(n2)
        max_diff = max(max_diff, abs(cdf1 - cdf2))
    return max_diff


def evaluate_ranking_buckets(
    predicted_scores: Iterable[float],
    relevant_labels: Iterable[int],
    score_threshold: float = 0.5,
    top_k: int = 5,
) -> RankingBucketDiagnostics:
    """Evaluate Precision@K and Recall@K with explicit empty/all-negative degenerate guards."""
    scores = [float(s) for s in predicted_scores]
    labels = [1 if int(y) > 0 else 0 for y in relevant_labels]
    codes: list[str] = []

    if not scores:
        codes.append(DRIFT_EMPTY_PREDICTIONS)
    if not labels or sum(labels) == 0:
        codes.append(DRIFT_EMPTY_RELEVANT_SET)
    if scores and all(s < score_threshold for s in scores):
        codes.append(DRIFT_ALL_NEGATIVE_BUCKET)
    elif labels and sum(labels) == 0 and scores:
        if DRIFT_ALL_NEGATIVE_BUCKET not in codes:
            codes.append(DRIFT_ALL_NEGATIVE_BUCKET)

    if not scores or not labels:
        return RankingBucketDiagnostics(
            prediction_count=len(scores),
            relevant_positive_count=sum(labels),
            predicted_positive_count=sum(1 for s in scores if s >= score_threshold),
            precision_at_k=0.0,
            recall_at_k=0.0,
            status_codes=codes or [DRIFT_EMPTY_PREDICTIONS],
        )

    paired = sorted(zip(scores, labels), key=lambda pair: pair[0], reverse=True)
    k = max(1, min(int(top_k), len(paired)))
    top_slice = paired[:k]
    tp_at_k = sum(lbl for _, lbl in top_slice)
    total_pos = sum(labels)
    pred_pos = sum(1 for s in scores if s >= score_threshold)
    precision_k = tp_at_k / float(k)
    recall_k = (tp_at_k / float(total_pos)) if total_pos > 0 else 0.0

    return RankingBucketDiagnostics(
        prediction_count=len(scores),
        relevant_positive_count=total_pos,
        predicted_positive_count=pred_pos,
        precision_at_k=precision_k,
        recall_at_k=recall_k,
        status_codes=codes or [DRIFT_OK],
    )


def _psi_severity(psi_val: float) -> str:
    if psi_val >= 0.25:
        return "CRITICAL_DRIFT"
    if psi_val >= 0.10:
        return "MODERATE_SHIFT"
    return "STABLE"


class CableDriftProbeService:
    """PSI / KS drift and outage fallback coverage evaluator for dehumidification streams."""

    def __init__(self, bin_edges: dict[str, tuple[float, ...]] | None = None) -> None:
        self.bin_edges = dict(bin_edges or DEFAULT_BIN_EDGES)

    def evaluate(
        self,
        baseline_frames: list[dict[str, Any]],
        live_frames: list[dict[str, Any]],
        score_threshold: float = 0.5,
        top_k: int = 5,
    ) -> DriftEvaluationReport:
        top_codes: list[str] = []
        if not live_frames:
            top_codes.append(DRIFT_EMPTY_PREDICTIONS)
        if not baseline_frames:
            top_codes.append(DRIFT_EMPTY_RELEVANT_SET)

        tier_counts: dict[str, int] = {
            "LIVE_SENSOR": 0,
            "ADJACENT_PEER_INTERP": 0,
            "TOWER_SEASONAL_BASELINE": 0,
        }
        ood_count = 0
        for row in live_frames:
            tier = str(row.get("fallback_tier", "LIVE_SENSOR"))
            tier_counts[tier] = tier_counts.get(tier, 0) + 1
            if bool(row.get("ood_flag", False)):
                ood_count += 1

        total_live = len(live_frames)
        tier_coverage = {
            tier: (cnt / float(total_live) if total_live > 0 else 0.0)
            for tier, cnt in tier_counts.items()
        }
        ood_ratio = (ood_count / float(total_live)) if total_live > 0 else 0.0

        feature_metrics: dict[str, FeatureDriftMetric] = {}
        for feat_name, edges in self.bin_edges.items():
            base_vals = [
                float(r[feat_name])
                for r in baseline_frames
                if feat_name in r and r[feat_name] is not None and math.isfinite(float(r[feat_name]))
            ]
            live_vals = [
                float(r[feat_name])
                for r in live_frames
                if feat_name in r and r[feat_name] is not None and math.isfinite(float(r[feat_name]))
            ]
            feat_codes: list[str] = []
            if not live_vals:
                feat_codes.append(DRIFT_EMPTY_PREDICTIONS)
            if not base_vals:
                feat_codes.append(DRIFT_EMPTY_RELEVANT_SET)
            psi_val = compute_smoothed_psi(base_vals, live_vals, edges=edges)
            ks_val = compute_ks_statistic(base_vals, live_vals)
            feature_metrics[feat_name] = FeatureDriftMetric(
                feature_name=feat_name,
                baseline_count=len(base_vals),
                live_count=len(live_vals),
                psi=psi_val,
                ks_statistic=ks_val,
                severity=_psi_severity(psi_val),
                status_codes=feat_codes or [DRIFT_OK],
            )

        scores = [
            float(r["risk_probability"])
            for r in live_frames
            if "risk_probability" in r and r["risk_probability"] is not None
        ]
        labels = [
            int(r["corrosion_label"])
            for r in live_frames
            if "corrosion_label" in r and r["corrosion_label"] is not None
        ]
        ranking_diag = evaluate_ranking_buckets(
            predicted_scores=scores,
            relevant_labels=labels,
            score_threshold=score_threshold,
            top_k=top_k,
        )
        for code in ranking_diag.status_codes:
            if code != DRIFT_OK and code not in top_codes:
                top_codes.append(code)

        return DriftEvaluationReport(
            baseline_count=len(baseline_frames),
            live_count=total_live,
            tier_coverage=tier_coverage,
            ood_ratio=ood_ratio,
            feature_metrics=feature_metrics,
            ranking_diagnostics=ranking_diag,
            status_codes=top_codes or [DRIFT_OK],
        )
