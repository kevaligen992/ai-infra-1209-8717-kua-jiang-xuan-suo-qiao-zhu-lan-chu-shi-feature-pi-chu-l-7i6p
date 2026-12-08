import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from bridge_dehum_feats.cli import run_cli
from bridge_dehum_feats.feature_router import BridgeFeatureRouter
from bridge_dehum_feats.server import create_server


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = PROJECT_ROOT / "sample_data"
CONFIG_DIR = PROJECT_ROOT / "configs"


class TestEndToEndPipeline(unittest.TestCase):
    def test_cli_demo_and_degraded_commands_succeed(self) -> None:
        code_demo, demo_out = run_cli(["demo"])
        self.assertEqual(code_demo, 0)
        self.assertEqual(demo_out["mode"], "demo")
        self.assertEqual(demo_out["assembly"]["guard_summary"]["accepted_count"], 4)
        self.assertTrue(demo_out["assembly"]["audit_verification"]["valid"])

        code_deg, deg_out = run_cli(["degraded"])
        self.assertEqual(code_deg, 0)
        self.assertEqual(deg_out["mode"], "degraded")
        tiers = [row["fallback_tier"] for row in deg_out["outage_assembly"]["assembled_frames"]]
        self.assertIn("ADJACENT_PEER_INTERP", tiers)
        self.assertIn("TOWER_SEASONAL_BASELINE", tiers)
        self.assertIn("EMPTY_PREDICTIONS", deg_out["empty_slice_probe"]["status_codes"])

    def test_cli_transform_contract_and_drift_commands(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "cli_vault.sqlite"
            audit_export = Path(tmp) / "exported_audit.json"

            code_tr, tr_out = run_cli(
                [
                    "--db-path",
                    str(db_path),
                    "transform",
                    "--input",
                    str(SAMPLE_DIR / "dirty_corrupted_telemetry.json"),
                    "--output",
                    str(audit_export),
                ]
            )
            self.assertEqual(code_tr, 0)
            self.assertEqual(tr_out["guard_summary"]["future_window_blocked_count"], 1)
            self.assertGreaterEqual(tr_out["guard_summary"]["leakage_blocked_count"], 3)
            self.assertTrue(audit_export.is_file())

            code_list, list_out = run_cli(["--db-path", str(db_path), "contract", "list"])
            self.assertEqual(code_list, 0)
            self.assertEqual(list_out["active_contract_id"], "dehum-v2-compat")

            code_up, up_out = run_cli(
                [
                    "--db-path",
                    str(db_path),
                    "contract",
                    "upgrade",
                    "--contract-id",
                    "dehum-v2-compat",
                    "--expected-version",
                    "2",
                    "--margin-max",
                    "32.0",
                ]
            )
            self.assertEqual(code_up, 0)
            self.assertEqual(up_out["contract"]["version"], 3)

            code_rb, rb_out = run_cli(
                [
                    "--db-path",
                    str(db_path),
                    "contract",
                    "rollback",
                    "--contract-id",
                    "dehum-v2-compat",
                    "--target-version",
                    "2",
                    "--expected-version",
                    "3",
                ]
            )
            self.assertEqual(code_rb, 0)
            self.assertEqual(rb_out["contract"]["version"], 4)

            code_dr, dr_out = run_cli(
                [
                    "drift",
                    "--baseline",
                    str(SAMPLE_DIR / "normal_cable_frames.json"),
                    "--live",
                    str(SAMPLE_DIR / "degraded_outage_frames.json"),
                ]
            )
            self.assertEqual(code_dr, 0)
            self.assertIn("dewpoint_margin_c", dr_out["feature_metrics"])

    def test_http_server_roundtrip_all_endpoints_and_invalidation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            router = BridgeFeatureRouter(
                db_path=Path(tmp) / "http_contracts.sqlite",
                config_dir=CONFIG_DIR,
                sample_dir=SAMPLE_DIR,
            )
            server = create_server("127.0.0.1", 0, router=router)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base_url = f"http://127.0.0.1:{port}"

                with urlopen(f"{base_url}/healthz", timeout=3) as resp:
                    health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")
                init_hash = health["active_config_hash"]

                with urlopen(f"{base_url}/routes", timeout=3) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(len(routes["routes"]), 8)

                normal_payload = json.loads((SAMPLE_DIR / "normal_cable_frames.json").read_text(encoding="utf-8"))
                req_asm = Request(
                    f"{base_url}/api/bridge/features/assemble",
                    data=json.dumps(normal_payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_asm, timeout=3) as resp:
                    asm_out = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(asm_out["active_contract"]["config_hash"], init_hash)
                self.assertEqual(len(asm_out["assembled_frames"]), 4)

                # Upgrade contract via HTTP and verify propagated config_hash across downstream modules
                upgrade_body = {
                    "contract_id": "dehum-v2-compat",
                    "expected_version": 2,
                    "spec_updates": {
                        "ood_bounds": {
                            "dewpoint_margin_c": [2.0, 20.0],
                            "anhydrous_enthalpy_kj": [-25.0, 195.0],
                            "baffle_pressure_pa": [95000.0, 107500.0],
                            "supply_airflow_m3h": [50.0, 7500.0],
                        }
                    },
                    "reason": "http_e2e_upgrade",
                }
                req_up = Request(
                    f"{base_url}/api/bridge/contracts/upgrade",
                    data=json.dumps(upgrade_body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_up, timeout=3) as resp:
                    up_out = json.loads(resp.read().decode("utf-8"))
                new_hash = up_out["contract"]["config_hash"]
                self.assertNotEqual(new_hash, init_hash)
                self.assertEqual(router.schema_bridge.cache_state().active_config_hash, new_hash)
                self.assertEqual(router.outage_mux.cache_state().active_config_hash, new_hash)
                self.assertEqual(router.audit_ledger.cache_state().active_config_hash, new_hash)

                # Rollback via HTTP
                rb_body = {
                    "contract_id": "dehum-v2-compat",
                    "target_version": 2,
                    "expected_version": 3,
                    "reason": "http_e2e_rollback",
                }
                req_rb = Request(
                    f"{base_url}/api/bridge/contracts/rollback",
                    data=json.dumps(rb_body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_rb, timeout=3) as resp:
                    rb_out = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(rb_out["contract"]["version"], 4)

                with urlopen(f"{base_url}/api/bridge/audit", timeout=3) as resp:
                    audit_out = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(audit_out["verification"]["valid"])

                outage_payload = json.loads((SAMPLE_DIR / "degraded_outage_frames.json").read_text(encoding="utf-8"))
                req_drift = Request(
                    f"{base_url}/api/bridge/drift",
                    data=json.dumps({"baseline": normal_payload, "live": outage_payload}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_drift, timeout=3) as resp:
                    drift_out = json.loads(resp.read().decode("utf-8"))
                self.assertGreater(drift_out["ood_ratio"], 0.0)
            finally:
                server.shutdown()
                server.server_close()

    def test_dirty_corrupted_telemetry_end_to_end_resilience(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            router = BridgeFeatureRouter(
                db_path=Path(tmp) / "dirty_e2e.sqlite",
                config_dir=CONFIG_DIR,
                sample_dir=SAMPLE_DIR,
            )
            dirty_payload = json.loads((SAMPLE_DIR / "dirty_corrupted_telemetry.json").read_text(encoding="utf-8"))
            out = router.assemble_frames(
                frames=dirty_payload["frames"],
                decision_cutoff_utc=dirty_payload["decision_cutoff_utc"],
                season_bucket=dirty_payload["season_bucket"],
            )
            self.assertEqual(out["guard_summary"]["accepted_count"], 2)
            self.assertEqual(out["guard_summary"]["rejected_count"], 1)
            self.assertEqual(out["guard_summary"]["future_window_blocked_count"], 1)
            self.assertGreaterEqual(out["guard_summary"]["leakage_blocked_count"], 3)
            self.assertEqual(out["assembled_frames"][0]["span_id"], "MC-NORTH-S01")
            self.assertTrue(out["audit_verification"]["valid"])

    def test_readonly_blocker_db_serves_assembly_but_returns_503_on_upgrade(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "blocker"
            blocker.write_text("cannot-mkdir-here", encoding="utf-8")
            router = BridgeFeatureRouter(
                db_path=blocker / "nested.sqlite",
                config_dir=CONFIG_DIR,
                sample_dir=SAMPLE_DIR,
            )
            self.assertEqual(router.db.storage_mode, "READ_ONLY_FALLBACK")
            server = create_server("127.0.0.1", 0, router=router)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base_url = f"http://127.0.0.1:{port}"
                with urlopen(f"{base_url}/healthz", timeout=3) as resp:
                    health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["storage_mode"], "READ_ONLY_FALLBACK")

                normal_payload = json.loads((SAMPLE_DIR / "normal_cable_frames.json").read_text(encoding="utf-8"))
                req_asm = Request(
                    f"{base_url}/api/bridge/features/assemble",
                    data=json.dumps(normal_payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_asm, timeout=3) as resp:
                    asm_out = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(len(asm_out["assembled_frames"]), 4)

                req_up = Request(
                    f"{base_url}/api/bridge/contracts/upgrade",
                    data=json.dumps({"contract_id": "dehum-v2-compat", "expected_version": 2}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(HTTPError) as ctx:
                    urlopen(req_up, timeout=3)
                self.assertEqual(ctx.exception.code, 503)
            finally:
                server.shutdown()
                server.server_close()

    def test_audit_chain_tracks_multi_stage_pipeline_transitions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            router = BridgeFeatureRouter(
                db_path=Path(tmp) / "lineage_e2e.sqlite",
                config_dir=CONFIG_DIR,
                sample_dir=SAMPLE_DIR,
            )
            normal_payload = json.loads((SAMPLE_DIR / "normal_cable_frames.json").read_text(encoding="utf-8"))
            outage_payload = json.loads((SAMPLE_DIR / "degraded_outage_frames.json").read_text(encoding="utf-8"))

            router.assemble_frames(normal_payload["frames"], normal_payload["decision_cutoff_utc"])
            router.contract_vault.upgrade_contract("dehum-v2-compat", expected_version=2, spec_updates={"notes": "stage2"})
            router.assemble_frames(outage_payload["frames"], outage_payload["decision_cutoff_utc"])

            ver = router.audit_ledger.verify_chain()
            self.assertTrue(ver.valid)
            entries = router.audit_ledger.recent_entries(50)
            event_types = [e.event_type for e in entries]
            self.assertIn("CONFIG_INVALIDATION", event_types)
            self.assertIn("FEATURE_ASSEMBLED", event_types)


if __name__ == "__main__":
    unittest.main()
