import unittest

from bridge_dehum_feats.dewpoint_schema_bridge import (
    DewpointSchemaBridgeService,
    SchemaBridgeError,
    SchemaDagCycleError,
    compute_dewpoint_and_enthalpy,
    invert_enthalpy_and_margin,
    resolve_transform_dag,
)


class TestDewpointSchemaBridge(unittest.TestCase):
    def test_v1_to_v2_thermodynamic_conversion(self) -> None:
        dew_c, margin_c, enthalpy_kj = compute_dewpoint_and_enthalpy(cable_temp_c=30.0, rh_pct=50.0)
        self.assertAlmostEqual(dew_c, 18.43, delta=0.15)
        self.assertAlmostEqual(margin_c, 30.0 - dew_c, places=6)
        self.assertGreater(enthalpy_kj, 55.0)
        self.assertLess(enthalpy_kj, 75.0)

    def test_v1_v2_v1_roundtrip_inversion_within_tolerance(self) -> None:
        for temp_c, rh in ((12.5, 45.0), (29.4, 52.0), (35.2, 68.0)):
            _, margin_c, enthalpy_kj = compute_dewpoint_and_enthalpy(temp_c, rh)
            rec_temp_c, rec_rh, _ = invert_enthalpy_and_margin(enthalpy_kj, margin_c)
            self.assertAlmostEqual(rec_temp_c, temp_c, delta=0.05)
            self.assertAlmostEqual(rec_rh, rh, delta=0.25)

    def test_adapt_frame_bridges_both_v1_and_v2_records(self) -> None:
        svc = DewpointSchemaBridgeService()
        v1_out = svc.adapt_frame(
            frame_id="F1",
            span_id="MC-NORTH-S01",
            source_schema="v1",
            payload={
                "rh_pct": 48.0,
                "cable_temp_c": 29.0,
                "ambient_temp_c": 27.5,
                "duct_flow_m3h": 1700.0,
            },
        )
        self.assertIn("dewpoint_margin_c", v1_out.bridged_fields)
        self.assertIn("anhydrous_enthalpy_kj", v1_out.bridged_fields)
        self.assertAlmostEqual(v1_out.supply_airflow_m3h, 1700.0)

        v2_out = svc.adapt_frame(
            frame_id="F2",
            span_id="MC-NORTH-S02",
            source_schema="v2",
            payload={
                "dewpoint_margin_c": v1_out.dewpoint_margin_c,
                "anhydrous_enthalpy_kj": v1_out.anhydrous_enthalpy_kj,
                "baffle_pressure_pa": v1_out.baffle_pressure_pa,
                "supply_airflow_m3h": 1700.0,
            },
        )
        self.assertAlmostEqual(v2_out.cable_temp_c, 29.0, delta=0.05)
        self.assertAlmostEqual(v2_out.rh_pct, 48.0, delta=0.25)

    def test_dag_topological_order_and_cycle_detection(self) -> None:
        order = resolve_transform_dag(
            {
                "rh_pct": [],
                "cable_temp_c": [],
                "dewpoint_margin_c": ["rh_pct", "cable_temp_c"],
            }
        )
        self.assertLess(order.index("rh_pct"), order.index("dewpoint_margin_c"))
        self.assertLess(order.index("cable_temp_c"), order.index("dewpoint_margin_c"))

        cyclic_dag = {
            "dewpoint_margin_c": ["anhydrous_enthalpy_kj"],
            "anhydrous_enthalpy_kj": ["cable_temp_c"],
            "cable_temp_c": ["dewpoint_margin_c"],
        }
        with self.assertRaises(SchemaDagCycleError) as ctx:
            resolve_transform_dag(cyclic_dag)
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 4)
        self.assertEqual(ctx.exception.cycle_path[0], ctx.exception.cycle_path[-1])

    def test_rejects_self_loop_and_invalid_physical_inputs(self) -> None:
        with self.assertRaises(SchemaDagCycleError):
            resolve_transform_dag({"dewpoint_margin_c": ["dewpoint_margin_c"]})
        with self.assertRaises(SchemaBridgeError):
            compute_dewpoint_and_enthalpy(cable_temp_c=25.0, rh_pct=120.0)

    def test_compiled_plan_cache_invalidates_on_config_hash_change(self) -> None:
        svc = DewpointSchemaBridgeService(initial_config_hash="hash-v1")
        plan_a = svc.compile_plan("dehum-v2-compat", 2, "v2")
        plan_b = svc.compile_plan("dehum-v2-compat", 2, "v2")
        self.assertIs(plan_a, plan_b)
        self.assertEqual(len(svc.cache_state().cached_plan_keys), 1)

        receipt = svc.invalidate_cache("hash-v2", reason="upgrade_test")
        self.assertEqual(receipt["cleared_plans"], 1)
        self.assertEqual(svc.cache_state().active_config_hash, "hash-v2")
        self.assertEqual(svc.cache_state().invalidation_count, 1)
        plan_c = svc.compile_plan("dehum-v2-compat", 2, "v2")
        self.assertEqual(plan_c.config_hash, "hash-v2")


if __name__ == "__main__":
    unittest.main()
