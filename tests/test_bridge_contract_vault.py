from pathlib import Path
import tempfile
import unittest

from bridge_dehum_feats.bridge_contract_vault import (
    BridgeContractVaultService,
    OptimisticLockConflictError,
)
from bridge_dehum_feats.bridge_wal_db import BridgeWalDatabase, WalStorageReadOnlyError
from bridge_dehum_feats.dehum_feat_audit import DehumFeatAuditService
from bridge_dehum_feats.dewpoint_schema_bridge import DewpointSchemaBridgeService
from bridge_dehum_feats.hygro_outage_mux import HygroOutageMuxService


SEED_CONFIG = Path(__file__).resolve().parents[1] / "configs" / "dehum_contract_registry.json"
BASELINES_CONFIG = Path(__file__).resolve().parents[1] / "configs" / "cable_span_baselines.json"


class TestBridgeContractVault(unittest.TestCase):
    def test_sqlite_wal_bootstrap_loads_seed_contracts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = BridgeWalDatabase(Path(tmp) / "contracts.sqlite")
            vault = BridgeContractVaultService(db=db, seed_config_path=SEED_CONFIG)
            self.assertEqual(db.storage_mode, "SQLITE_WAL")
            contracts = vault.list_contracts()
            self.assertEqual(len(contracts), 2)
            active = vault.get_active_contract()
            self.assertEqual(active.contract_id, "dehum-v2-compat")
            self.assertEqual(active.version, 2)

    def test_optimistic_lock_upgrade_increments_version_and_updates_hash(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = BridgeWalDatabase(Path(tmp) / "contracts.sqlite")
            vault = BridgeContractVaultService(db=db, seed_config_path=SEED_CONFIG)
            before = vault.get_active_contract()
            receipt = vault.upgrade_contract(
                contract_id="dehum-v2-compat",
                expected_version=before.version,
                spec_updates={"notes": "plum_rain_tightening"},
                reason="seasonal_shift",
            )
            self.assertEqual(receipt.contract.version, before.version + 1)
            self.assertNotEqual(receipt.contract.config_hash, before.config_hash)

    def test_stale_expected_version_raises_optimistic_lock_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = BridgeWalDatabase(Path(tmp) / "contracts.sqlite")
            vault = BridgeContractVaultService(db=db, seed_config_path=SEED_CONFIG)
            vault.upgrade_contract(
                contract_id="dehum-v2-compat",
                expected_version=2,
                spec_updates={"notes": "first_writer_wins"},
            )
            with self.assertRaises(OptimisticLockConflictError):
                vault.upgrade_contract(
                    contract_id="dehum-v2-compat",
                    expected_version=2,
                    spec_updates={"notes": "stale_writer"},
                )

    def test_rollback_restores_prior_spec_and_advances_monotonic_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = BridgeWalDatabase(Path(tmp) / "contracts.sqlite")
            vault = BridgeContractVaultService(db=db, seed_config_path=SEED_CONFIG)
            v2_orig = vault.get_contract("dehum-v2-compat")
            up = vault.upgrade_contract(
                contract_id="dehum-v2-compat",
                expected_version=2,
                spec_updates={
                    "ood_bounds": {
                        "dewpoint_margin_c": [0.0, 25.0],
                        "anhydrous_enthalpy_kj": [-25.0, 195.0],
                        "baffle_pressure_pa": [95000.0, 107500.0],
                        "supply_airflow_m3h": [50.0, 7500.0],
                    }
                },
            )
            rb = vault.rollback_contract(
                contract_id="dehum-v2-compat",
                target_version=2,
                expected_version=up.contract.version,
                reason="revert_ood_bounds",
            )
            self.assertEqual(rb.action, "ROLLBACK")
            self.assertEqual(rb.contract.version, up.contract.version + 1)
            self.assertEqual(
                rb.contract.spec["ood_bounds"]["dewpoint_margin_c"],
                v2_orig.spec["ood_bounds"]["dewpoint_margin_c"],
            )

    def test_blocker_file_triggers_readonly_fallback_without_crashing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "blocker"
            blocker.write_text("regular-file-blocking-dir", encoding="utf-8")
            db = BridgeWalDatabase(blocker / "nested.sqlite")
            self.assertTrue(db.read_only_fallback)
            self.assertEqual(db.storage_mode, "READ_ONLY_FALLBACK")

            vault = BridgeContractVaultService(db=db, seed_config_path=SEED_CONFIG)
            active = vault.get_active_contract()
            self.assertEqual(active.contract_id, "dehum-v2-compat")
            with self.assertRaises(WalStorageReadOnlyError):
                vault.upgrade_contract("dehum-v2-compat", expected_version=2, spec_updates={})

    def test_upgrade_broadcasts_config_hash_invalidation_to_three_modules(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = BridgeWalDatabase(Path(tmp) / "contracts.sqlite")
            bridge = DewpointSchemaBridgeService()
            mux = HygroOutageMuxService(config_path=BASELINES_CONFIG)
            audit = DehumFeatAuditService()
            vault = BridgeContractVaultService(
                db=db,
                seed_config_path=SEED_CONFIG,
                schema_bridge=bridge,
                outage_mux=mux,
                audit_ledger=audit,
            )
            bridge.compile_plan("dehum-v2-compat", 2, "v2")
            receipt = vault.upgrade_contract(
                contract_id="dehum-v2-compat",
                expected_version=2,
                spec_updates={
                    "ood_bounds": {
                        "dewpoint_margin_c": [-5.0, 30.0],
                        "anhydrous_enthalpy_kj": [-20.0, 180.0],
                        "baffle_pressure_pa": [96000.0, 106500.0],
                        "supply_airflow_m3h": [100.0, 7000.0],
                    }
                },
                reason="propagate_check",
            )
            new_hash = receipt.contract.config_hash
            self.assertEqual(len(receipt.propagated_modules), 3)
            self.assertEqual(bridge.cache_state().active_config_hash, new_hash)
            self.assertEqual(bridge.cache_state().cached_plan_keys, [])
            self.assertEqual(mux.cache_state().active_config_hash, new_hash)
            self.assertEqual(mux.cache_state().ood_bounds["dewpoint_margin_c"], (-5.0, 30.0))
            self.assertEqual(audit.cache_state().active_config_hash, new_hash)
            self.assertGreaterEqual(audit.cache_state().invalidation_count, 2)


if __name__ == "__main__":
    unittest.main()
