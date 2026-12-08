import math
import unittest

from bridge_dehum_feats.airflow_welford_stat import (
    AirflowWelfordService,
    WelfordInputError,
    WelfordRunningStat,
    merge_welford_stats,
)


class TestAirflowWelfordStat(unittest.TestCase):
    def test_avoids_catastrophic_cancellation_on_large_pressure_offset(self) -> None:
        # 1e5 Pa baseline with small 0.001 Pa variations where naive sum(x^2)/n - mean^2 loses precision
        samples = [100000.0 + delta for delta in (0.001, 0.003, 0.002, 0.004, 0.005, 0.002)]
        stat = WelfordRunningStat("baffle_pressure_pa")
        stat.update_many(samples)

        exact_mean = sum(samples) / len(samples)
        exact_var = sum((x - exact_mean) ** 2 for x in samples) / (len(samples) - 1)
        self.assertAlmostEqual(stat.mean, exact_mean, places=10)
        self.assertAlmostEqual(stat.sample_variance(), exact_var, places=12)
        self.assertFalse(stat.is_zero_variance())

    def test_zero_variance_guard_prevents_division_by_zero(self) -> None:
        stat = WelfordRunningStat("supply_airflow_m3h")
        stat.update_many([1800.0, 1800.0, 1800.0, 1800.0])
        self.assertTrue(stat.is_zero_variance())
        self.assertEqual(stat.std_dev(), 0.0)
        std_metric = stat.standardize(1800.0)
        self.assertEqual(std_metric.z_score, 0.0)
        self.assertTrue(std_metric.zero_variance_guarded)

    def test_single_sample_triggers_zero_variance_guard(self) -> None:
        stat = WelfordRunningStat("dewpoint_margin_c")
        stat.update(10.5)
        self.assertTrue(stat.is_zero_variance())
        std_metric = stat.standardize(10.5)
        self.assertEqual(std_metric.z_score, 0.0)
        self.assertTrue(std_metric.zero_variance_guarded)

    def test_rejects_non_finite_values(self) -> None:
        stat = WelfordRunningStat("dewpoint_margin_c")
        with self.assertRaises(WelfordInputError):
            stat.update(float("nan"))
        with self.assertRaises(WelfordInputError):
            stat.update(float("inf"))

    def test_parallel_merge_matches_single_pass_across_towers(self) -> None:
        north_vals = [1450.0, 1520.0, 1490.0, 1610.0]
        south_vals = [1820.0, 1790.0, 1880.0]
        north = WelfordRunningStat("supply_airflow_m3h")
        south = WelfordRunningStat("supply_airflow_m3h")
        north.update_many(north_vals)
        south.update_many(south_vals)

        merged = merge_welford_stats(north, south)
        combined = WelfordRunningStat("supply_airflow_m3h")
        combined.update_many(north_vals + south_vals)

        self.assertEqual(merged.count, combined.count)
        self.assertAlmostEqual(merged.mean, combined.mean, places=10)
        self.assertAlmostEqual(merged.sample_variance(), combined.sample_variance(), places=9)
        self.assertEqual(merged.min_val, 1450.0)
        self.assertEqual(merged.max_val, 1880.0)

    def test_multi_channel_service_standardizes_mixed_rows(self) -> None:
        svc = AirflowWelfordService()
        rows = [
            {
                "dewpoint_margin_c": 10.0,
                "anhydrous_enthalpy_kj": 60.0,
                "baffle_pressure_pa": 101000.0,
                "supply_airflow_m3h": 1800.0,
            },
            {
                "dewpoint_margin_c": 12.0,
                "anhydrous_enthalpy_kj": 64.0,
                "baffle_pressure_pa": 101000.0,
                "supply_airflow_m3h": 1900.0,
            },
        ]
        summary = svc.fit_and_standardize(rows)
        self.assertEqual(summary.sample_count, 2)
        self.assertIn("baffle_pressure_pa", summary.zero_variance_channels)
        self.assertNotIn("dewpoint_margin_c", summary.zero_variance_channels)
        z0 = summary.standardized_rows[0]["dewpoint_margin_c"].z_score
        z1 = summary.standardized_rows[1]["dewpoint_margin_c"].z_score
        self.assertTrue(math.isclose(z0 + z1, 0.0, abs_tol=1e-9))


if __name__ == "__main__":
    unittest.main()
