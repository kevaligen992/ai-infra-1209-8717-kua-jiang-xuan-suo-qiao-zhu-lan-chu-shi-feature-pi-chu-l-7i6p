from pathlib import Path
import unittest

from bridge_dehum_feats.hygro_outage_mux import (
    FallbackTier,
    HygroOutageMuxService,
)


CONFIG_PATH = Path(__file__).resolve().parents[1] / "configs" / "cable_span_baselines.json"


class TestHygroOutageMux(unittest.TestCase):
    def test_tier1_live_healthy_sensor_retains_live_provenance(self) -> None:
        mux = HygroOutageMuxService(config_path=CONFIG_PATH)
        out = mux.resolve_batch(
            [
                {
                    "frame_id": "F-LIVE",
                    "span_id": "MC-NORTH-S01",
                    "schema_version": "v2",
                    "sensor_status": "ONLINE",
                    "payload": {
                        "dewpoint_margin_c": 10.5,
                        "anhydrous_enthalpy_kj": 65.0,
                        "baffle_pressure_pa": 101050.0,
                        "supply_airflow_m3h": 1820.0,
                    },
                }
            ]
        )
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0].fallback_tier, FallbackTier.LIVE_SENSOR)
        self.assertEqual(out[0].provenance_source, "sensor:MC-NORTH-S01")
        self.assertFalse(out[0].ood_flag)

    def test_tier2_adjacent_peer_interpolation_on_disconnected_sensor(self) -> None:
        mux = HygroOutageMuxService(config_path=CONFIG_PATH)
        out = mux.resolve_batch(
            [
                {
                    "frame_id": "F-N01",
                    "span_id": "MC-NORTH-S01",
                    "schema_version": "v2",
                    "sensor_status": "ONLINE",
                    "payload": {
                        "dewpoint_margin_c": 11.0,
                        "anhydrous_enthalpy_kj": 64.0,
                        "baffle_pressure_pa": 101040.0,
                        "supply_airflow_m3h": 1800.0,
                    },
                },
                {
                    "frame_id": "F-N02-DISC",
                    "span_id": "MC-NORTH-S02",
                    "schema_version": "v2",
                    "sensor_status": "DISCONNECTED",
                    "payload": {
                        "dewpoint_margin_c": None,
                        "anhydrous_enthalpy_kj": None,
                        "baffle_pressure_pa": 101035.0,
                        "supply_airflow_m3h": 1815.0,
                    },
                },
                {
                    "frame_id": "F-NM1",
                    "span_id": "MC-NORTH-M01",
                    "schema_version": "v2",
                    "sensor_status": "ONLINE",
                    "payload": {
                        "dewpoint_margin_c": 9.0,
                        "anhydrous_enthalpy_kj": 70.0,
                        "baffle_pressure_pa": 101010.0,
                        "supply_airflow_m3h": 1900.0,
                    },
                },
            ]
        )
        broken = out[1]
        self.assertEqual(broken.fallback_tier, FallbackTier.ADJACENT_PEER_INTERP)
        self.assertEqual(set(broken.peer_span_ids), {"MC-NORTH-S01", "MC-NORTH-M01"})
        # Closer to S01 (dist 160m) than M01 (dist 340m), so margin should be > 10.0
        self.assertGreater(broken.resolved_payload["dewpoint_margin_c"], 10.0)
        self.assertLess(broken.resolved_payload["dewpoint_margin_c"], 11.0)
        # Healthy local airflow preserved
        self.assertEqual(broken.resolved_payload["supply_airflow_m3h"], 1815.0)

    def test_tier3_tower_seasonal_baseline_when_all_peers_offline(self) -> None:
        mux = HygroOutageMuxService(config_path=CONFIG_PATH)
        out = mux.resolve_batch(
            [
                {
                    "frame_id": "F-BLACKOUT",
                    "span_id": "MC-SOUTH-M01",
                    "schema_version": "v1",
                    "sensor_status": "OFFLINE",
                    "payload": {
                        "rh_pct": 145.0,
                        "cable_temp_c": -99.0,
                        "duct_flow_m3h": 1750.0,
                    },
                }
            ],
            season_bucket="WINTER_FOG",
        )
        item = out[0]
        self.assertEqual(item.fallback_tier, FallbackTier.TOWER_SEASONAL_BASELINE)
        self.assertEqual(item.provenance_source, "tower_baseline:PYLON-N:WINTER_FOG")
        self.assertEqual(item.resolved_payload["dewpoint_margin_c"], 10.9)
        self.assertIn("rh_pct_out_of_range=145.0", item.outage_reasons)

    def test_detects_non_finite_glitch_and_routes_to_fallback(self) -> None:
        mux = HygroOutageMuxService(config_path=CONFIG_PATH)
        out = mux.resolve_batch(
            [
                {
                    "frame_id": "F-NAN",
                    "span_id": "MC-NORTH-S03",
                    "schema_version": "v2",
                    "sensor_status": "ONLINE",
                    "payload": {
                        "dewpoint_margin_c": float("nan"),
                        "anhydrous_enthalpy_kj": 72.0,
                        "baffle_pressure_pa": 100990.0,
                        "supply_airflow_m3h": 1850.0,
                    },
                }
            ],
            season_bucket="SUMMER_PLUM",
        )
        self.assertEqual(out[0].fallback_tier, FallbackTier.TOWER_SEASONAL_BASELINE)
        self.assertIn("missing_or_nonfinite_dewpoint_margin_c", out[0].outage_reasons)

    def test_flags_extreme_ood_drift_on_live_sensor(self) -> None:
        mux = HygroOutageMuxService(config_path=CONFIG_PATH)
        out = mux.resolve_batch(
            [
                {
                    "frame_id": "F-OOD",
                    "span_id": "MC-SOUTH-M02",
                    "schema_version": "v2",
                    "sensor_status": "ONLINE",
                    "payload": {
                        "dewpoint_margin_c": -25.0,
                        "anhydrous_enthalpy_kj": 240.0,
                        "baffle_pressure_pa": 101000.0,
                        "supply_airflow_m3h": 9200.0,
                    },
                }
            ]
        )
        self.assertTrue(out[0].ood_flag)
        self.assertEqual(len(out[0].ood_reasons), 3)

    def test_config_hash_invalidation_updates_ood_bounds(self) -> None:
        mux = HygroOutageMuxService(config_path=CONFIG_PATH, initial_config_hash="h1")
        mux.invalidate_cache(
            "h2",
            reason="tighten_margin_bounds",
            updated_ood_bounds={
                "dewpoint_margin_c": [2.0, 20.0],
                "anhydrous_enthalpy_kj": [-25.0, 195.0],
                "baffle_pressure_pa": [95000.0, 107500.0],
                "supply_airflow_m3h": [50.0, 7500.0],
            },
        )
        out = mux.resolve_batch(
            [
                {
                    "frame_id": "F-MARGIN",
                    "span_id": "MC-NORTH-S01",
                    "schema_version": "v2",
                    "sensor_status": "ONLINE",
                    "payload": {
                        "dewpoint_margin_c": 24.0,
                        "anhydrous_enthalpy_kj": 60.0,
                        "baffle_pressure_pa": 101000.0,
                        "supply_airflow_m3h": 1800.0,
                    },
                }
            ]
        )
        self.assertEqual(out[0].config_hash, "h2")
        self.assertTrue(out[0].ood_flag)


if __name__ == "__main__":
    unittest.main()
