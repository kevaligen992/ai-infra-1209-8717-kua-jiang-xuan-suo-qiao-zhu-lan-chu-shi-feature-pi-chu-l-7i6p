import unittest

from bridge_dehum_feats.cable_drift_probe import (
    CableDriftProbeService,
    DRIFT_ALL_NEGATIVE_BUCKET,
    DRIFT_EMPTY_PREDICTIONS,
    DRIFT_EMPTY_RELEVANT_SET,
    compute_ks_statistic,
    compute_smoothed_psi,
    evaluate_ranking_buckets,
)


class TestCableDriftProbe(unittest.TestCase):
    def test_identical_distributions_yield_near_zero_psi_and_ks(self) -> None:
        vals = [8.5, 9.2, 10.1, 11.4, 12.0, 13.5]
        psi = compute_smoothed_psi(vals, vals)
        ks = compute_ks_statistic(vals, vals)
        self.assertAlmostEqual(psi, 0.0, places=9)
        self.assertAlmostEqual(ks, 0.0, places=9)

    def test_shifted_distribution_triggers_critical_drift_with_smoothed_empty_bins(self) -> None:
        base_vals = [10.0, 11.0, 12.0, 13.0, 12.5, 11.5]
        live_vals = [-8.0, -5.0, -3.0, -2.0, -4.0, -6.0]
        psi = compute_smoothed_psi(base_vals, live_vals)
        ks = compute_ks_statistic(base_vals, live_vals)
        self.assertGreater(psi, 0.25)
        self.assertAlmostEqual(ks, 1.0, places=6)

    def test_empty_predictions_emits_explicit_status_code(self) -> None:
        probe = CableDriftProbeService()
        report = probe.evaluate(
            baseline_frames=[
                {"dewpoint_margin_c": 10.0, "supply_airflow_m3h": 1800.0, "anhydrous_enthalpy_kj": 65.0}
            ],
            live_frames=[],
        )
        self.assertIn(DRIFT_EMPTY_PREDICTIONS, report.status_codes)
        self.assertEqual(report.ranking_diagnostics.precision_at_k, 0.0)

    def test_empty_relevant_set_emits_explicit_status_code(self) -> None:
        diag = evaluate_ranking_buckets(
            predicted_scores=[0.8, 0.6, 0.2],
            relevant_labels=[0, 0, 0],
        )
        self.assertIn(DRIFT_EMPTY_RELEVANT_SET, diag.status_codes)
        self.assertEqual(diag.recall_at_k, 0.0)

    def test_all_negative_bucket_emits_explicit_status_code(self) -> None:
        diag = evaluate_ranking_buckets(
            predicted_scores=[0.1, 0.2, 0.3],
            relevant_labels=[0, 1, 0],
            score_threshold=0.5,
        )
        self.assertIn(DRIFT_ALL_NEGATIVE_BUCKET, diag.status_codes)
        self.assertEqual(diag.predicted_positive_count, 0)

    def test_tier_coverage_and_ood_ratio_computed_accurately(self) -> None:
        probe = CableDriftProbeService()
        base = [
            {
                "dewpoint_margin_c": 10.0,
                "supply_airflow_m3h": 1800.0,
                "anhydrous_enthalpy_kj": 65.0,
            }
        ]
        live = [
            {
                "dewpoint_margin_c": 10.2,
                "supply_airflow_m3h": 1810.0,
                "anhydrous_enthalpy_kj": 66.0,
                "fallback_tier": "LIVE_SENSOR",
                "ood_flag": False,
                "risk_probability": 0.2,
                "corrosion_label": 0,
            },
            {
                "dewpoint_margin_c": 9.8,
                "supply_airflow_m3h": 1820.0,
                "anhydrous_enthalpy_kj": 67.0,
                "fallback_tier": "ADJACENT_PEER_INTERP",
                "ood_flag": False,
                "risk_probability": 0.7,
                "corrosion_label": 1,
            },
            {
                "dewpoint_margin_c": -20.0,
                "supply_airflow_m3h": 9200.0,
                "anhydrous_enthalpy_kj": 230.0,
                "fallback_tier": "TOWER_SEASONAL_BASELINE",
                "ood_flag": True,
                "risk_probability": 0.9,
                "corrosion_label": 1,
            },
            {
                "dewpoint_margin_c": 10.5,
                "supply_airflow_m3h": 1790.0,
                "anhydrous_enthalpy_kj": 64.0,
                "fallback_tier": "LIVE_SENSOR",
                "ood_flag": False,
                "risk_probability": 0.3,
                "corrosion_label": 0,
            },
        ]
        report = probe.evaluate(base, live, top_k=2)
        self.assertAlmostEqual(report.tier_coverage["LIVE_SENSOR"], 0.5)
        self.assertAlmostEqual(report.tier_coverage["ADJACENT_PEER_INTERP"], 0.25)
        self.assertAlmostEqual(report.tier_coverage["TOWER_SEASONAL_BASELINE"], 0.25)
        self.assertAlmostEqual(report.ood_ratio, 0.25)
        self.assertAlmostEqual(report.ranking_diagnostics.precision_at_k, 1.0)


if __name__ == "__main__":
    unittest.main()
