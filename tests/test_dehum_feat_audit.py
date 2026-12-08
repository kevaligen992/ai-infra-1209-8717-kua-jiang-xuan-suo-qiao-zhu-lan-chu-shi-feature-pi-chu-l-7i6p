from dataclasses import replace
import json
from pathlib import Path
import tempfile
import unittest

from bridge_dehum_feats.dehum_feat_audit import (
    AuditChainError,
    DehumFeatAuditService,
    atomic_write_json,
)


class TestDehumFeatAudit(unittest.TestCase):
    def test_sha256_hash_chain_links_consecutive_entries(self) -> None:
        ledger = DehumFeatAuditService(initial_config_hash="cfg-1")
        e1 = ledger.append_event("FEATURE_ASSEMBLED", "MC-NORTH-S01", "LIVE_SENSOR", {"margin": 10.2})
        e2 = ledger.append_event("FEATURE_ASSEMBLED", "MC-NORTH-S02", "ADJACENT_PEER_INTERP", {"margin": 9.8})
        self.assertEqual(e2.prev_hash, e1.entry_hash)
        ver = ledger.verify_chain()
        self.assertTrue(ver.valid)
        self.assertEqual(ver.total_entries, 2)
        self.assertEqual(ver.head_hash, e2.entry_hash)

    def test_verify_chain_detects_tampered_payload(self) -> None:
        ledger = DehumFeatAuditService()
        ledger.append_event("FEATURE_ASSEMBLED", "MC-NORTH-S01", "LIVE_SENSOR", {"margin": 10.2})
        ledger.append_event("FEATURE_ASSEMBLED", "MC-NORTH-S02", "LIVE_SENSOR", {"margin": 11.1})
        tampered = list(ledger.recent_entries(10))
        tampered[0] = replace(tampered[0], details={"margin": 99.9})
        ver = ledger.verify_chain(tampered)
        self.assertFalse(ver.valid)
        self.assertEqual(ver.broken_seq, 1)

    def test_verify_chain_detects_reordered_entries(self) -> None:
        ledger = DehumFeatAuditService()
        ledger.append_event("FEATURE_ASSEMBLED", "MC-NORTH-S01", "LIVE_SENSOR", {"a": 1})
        ledger.append_event("FEATURE_ASSEMBLED", "MC-NORTH-S02", "LIVE_SENSOR", {"b": 2})
        entries = ledger.recent_entries(10)
        ver = ledger.verify_chain([entries[1], entries[0]])
        self.assertFalse(ver.valid)
        self.assertEqual(ver.broken_seq, 2)

    def test_invalidate_cache_logs_config_invalidation_event(self) -> None:
        ledger = DehumFeatAuditService(initial_config_hash="cfg-alpha")
        receipt = ledger.invalidate_cache("cfg-beta", reason="contract_upgrade")
        self.assertEqual(receipt["active_config_hash"], "cfg-beta")
        self.assertEqual(ledger.cache_state().invalidation_count, 1)
        entries = ledger.recent_entries(5)
        self.assertEqual(entries[-1].event_type, "CONFIG_INVALIDATION")
        self.assertEqual(entries[-1].details["new_config_hash"], "cfg-beta")

    def test_atomic_export_snapshot_writes_valid_json_and_replaces_existing(self) -> None:
        ledger = DehumFeatAuditService(initial_config_hash="cfg-export")
        ledger.append_event("FEATURE_ASSEMBLED", "MC-SOUTH-M01", "TOWER_SEASONAL_BASELINE", {"ok": True})
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "sub" / "audit_snapshot.json"
            ledger.export_snapshot(dest)
            self.assertTrue(dest.is_file())
            parsed = json.loads(dest.read_text(encoding="utf-8"))
            self.assertTrue(parsed["verification"]["valid"])
            self.assertEqual(len(parsed["entries"]), 1)

            ledger.append_event("DRIFT_EVALUATED", "BRIDGE-GLOBAL", "EVALUATION", {"psi": 0.03})
            ledger.export_snapshot(dest)
            parsed2 = json.loads(dest.read_text(encoding="utf-8"))
            self.assertEqual(len(parsed2["entries"]), 2)

    def test_atomic_write_raises_on_unwritable_directory_blocker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "file_blocker"
            blocker.write_text("occupied", encoding="utf-8")
            with self.assertRaises(AuditChainError):
                atomic_write_json(blocker / "report.json", {"x": 1})


if __name__ == "__main__":
    unittest.main()
