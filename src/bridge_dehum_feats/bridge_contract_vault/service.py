from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import threading
from typing import Any

from bridge_dehum_feats.bridge_wal_db import BridgeWalDatabase, WalStorageReadOnlyError
from bridge_dehum_feats.dehum_feat_audit.service import DehumFeatAuditService
from bridge_dehum_feats.dewpoint_schema_bridge.service import DewpointSchemaBridgeService
from bridge_dehum_feats.hygro_outage_mux.service import HygroOutageMuxService

from .contracts import (
    ContractNotFoundError,
    ContractTransitionReceipt,
    DehumContractRecord,
    OptimisticLockConflictError,
)


DEFAULT_SEED_CONTRACTS: dict[str, Any] = {
    "active_contract_id": "dehum-v2-compat",
    "contracts": [
        {
            "contract_id": "dehum-v1-legacy",
            "version": 1,
            "schema_version": "v1",
            "required_fields": ["rh_pct", "cable_temp_c", "ambient_temp_c", "duct_flow_m3h"],
            "derived_fields": ["dewpoint_margin_c", "anhydrous_enthalpy_kj", "baffle_pressure_pa", "supply_airflow_m3h"],
            "transform_dag": {
                "rh_pct": [],
                "cable_temp_c": [],
                "ambient_temp_c": [],
                "duct_flow_m3h": [],
                "dewpoint_margin_c": ["rh_pct", "cable_temp_c"],
                "anhydrous_enthalpy_kj": ["rh_pct", "cable_temp_c"],
                "baffle_pressure_pa": ["cable_temp_c", "duct_flow_m3h"],
                "supply_airflow_m3h": ["duct_flow_m3h"],
            },
            "ood_bounds": {
                "dewpoint_margin_c": [-15.0, 45.0],
                "anhydrous_enthalpy_kj": [-30.0, 210.0],
                "baffle_pressure_pa": [94000.0, 108500.0],
                "supply_airflow_m3h": [0.0, 8000.0],
            },
            "psi_bin_edges": [-10.0, 2.0, 6.0, 10.0, 14.0, 22.0, 40.0],
            "fallback_policy": "THREE_TIER_MUX",
        },
        {
            "contract_id": "dehum-v2-compat",
            "version": 2,
            "schema_version": "v2",
            "required_fields": ["dewpoint_margin_c", "anhydrous_enthalpy_kj", "baffle_pressure_pa", "supply_airflow_m3h"],
            "derived_fields": ["rh_pct", "cable_temp_c"],
            "transform_dag": {
                "dewpoint_margin_c": [],
                "anhydrous_enthalpy_kj": [],
                "baffle_pressure_pa": [],
                "supply_airflow_m3h": [],
                "cable_temp_c": ["anhydrous_enthalpy_kj", "dewpoint_margin_c"],
                "rh_pct": ["dewpoint_margin_c", "cable_temp_c"],
            },
            "ood_bounds": {
                "dewpoint_margin_c": [-12.0, 42.0],
                "anhydrous_enthalpy_kj": [-25.0, 195.0],
                "baffle_pressure_pa": [95000.0, 107500.0],
                "supply_airflow_m3h": [50.0, 7500.0],
            },
            "psi_bin_edges": [-5.0, 3.0, 7.0, 11.0, 15.0, 20.0, 35.0],
            "fallback_policy": "THREE_TIER_MUX",
        },
    ],
}


def compute_contract_hash(contract_id: str, version: int, schema_version: str, spec: dict[str, Any]) -> str:
    canonical = json.dumps(
        {
            "contract_id": contract_id,
            "version": version,
            "schema_version": schema_version,
            "spec": spec,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class BridgeContractVaultService:
    """SQLite WAL optimistic-lock contract registry with config_hash downstream invalidation."""

    def __init__(
        self,
        db: BridgeWalDatabase,
        seed_config_path: str | Path | None = None,
        schema_bridge: DewpointSchemaBridgeService | None = None,
        outage_mux: HygroOutageMuxService | None = None,
        audit_ledger: DehumFeatAuditService | None = None,
    ) -> None:
        self.db = db
        self._lock = threading.RLock()
        self._schema_bridge = schema_bridge
        self._outage_mux = outage_mux
        self._audit_ledger = audit_ledger
        self._fallback_records: dict[str, DehumContractRecord] = {}
        self._fallback_history: list[dict[str, Any]] = []
        self._seed_data = self._load_seed(seed_config_path)
        self._bootstrap_contracts()

    def attach_subscribers(
        self,
        schema_bridge: DewpointSchemaBridgeService | None = None,
        outage_mux: HygroOutageMuxService | None = None,
        audit_ledger: DehumFeatAuditService | None = None,
    ) -> None:
        if schema_bridge is not None:
            self._schema_bridge = schema_bridge
        if outage_mux is not None:
            self._outage_mux = outage_mux
        if audit_ledger is not None:
            self._audit_ledger = audit_ledger

    def _load_seed(self, seed_config_path: str | Path | None) -> dict[str, Any]:
        if seed_config_path is not None and Path(seed_config_path).is_file():
            return json.loads(Path(seed_config_path).read_text(encoding="utf-8"))
        return dict(DEFAULT_SEED_CONTRACTS)

    def _bootstrap_contracts(self) -> None:
        active_id = str(self._seed_data.get("active_contract_id", "dehum-v2-compat"))
        raw_contracts = self._seed_data.get("contracts", [])
        now_iso = _utc_now()

        if self.db.read_only_fallback:
            for item in raw_contracts:
                cid = str(item["contract_id"])
                ver = int(item["version"])
                sver = str(item["schema_version"])
                chash = compute_contract_hash(cid, ver, sver, item)
                rec = DehumContractRecord(
                    contract_id=cid,
                    version=ver,
                    schema_version=sver,
                    config_hash=chash,
                    is_active=(cid == active_id),
                    updated_at_utc=now_iso,
                    spec=dict(item),
                )
                self._fallback_records[cid] = rec
            active = self.get_active_contract()
            self._propagate_invalidation(active, "bootstrap_readonly")
            return

        with self.db.begin_immediate() as conn:
            existing = conn.execute("SELECT COUNT(*) AS cnt FROM bridge_dehum_contracts").fetchone()[0]
            if existing == 0:
                for item in raw_contracts:
                    cid = str(item["contract_id"])
                    ver = int(item["version"])
                    sver = str(item["schema_version"])
                    spec_json = json.dumps(item, sort_keys=True, ensure_ascii=False)
                    chash = compute_contract_hash(cid, ver, sver, item)
                    is_active = 1 if cid == active_id else 0
                    conn.execute(
                        """
                        INSERT INTO bridge_dehum_contracts (
                            contract_id, version, schema_version, spec_json, config_hash, is_active, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (cid, ver, sver, spec_json, chash, is_active, now_iso),
                    )
                    conn.execute(
                        """
                        INSERT INTO bridge_contract_history (
                            contract_id, version, schema_version, spec_json, config_hash, action, recorded_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (cid, ver, sver, spec_json, chash, "BOOTSTRAP", now_iso),
                    )
        active = self.get_active_contract()
        self._propagate_invalidation(active, "bootstrap")

    def _row_to_record(self, row: dict[str, Any]) -> DehumContractRecord:
        return DehumContractRecord(
            contract_id=str(row["contract_id"]),
            version=int(row["version"]),
            schema_version=str(row["schema_version"]),
            config_hash=str(row["config_hash"]),
            is_active=bool(row["is_active"]),
            updated_at_utc=str(row["updated_at_utc"]),
            spec=json.loads(str(row["spec_json"])),
        )

    def _propagate_invalidation(self, contract: DehumContractRecord, reason: str) -> list[dict[str, Any]]:
        receipts: list[dict[str, Any]] = []
        ood_bounds = contract.spec.get("ood_bounds")
        if self._schema_bridge is not None:
            receipts.append(self._schema_bridge.invalidate_cache(contract.config_hash, reason=reason))
        if self._outage_mux is not None:
            receipts.append(
                self._outage_mux.invalidate_cache(
                    contract.config_hash,
                    reason=reason,
                    updated_ood_bounds=ood_bounds,
                )
            )
        if self._audit_ledger is not None:
            receipts.append(self._audit_ledger.invalidate_cache(contract.config_hash, reason=reason))
        return receipts

    def list_contracts(self) -> list[DehumContractRecord]:
        if self.db.read_only_fallback:
            return sorted(self._fallback_records.values(), key=lambda r: r.contract_id)
        rows = self.db.query_all(
            "SELECT * FROM bridge_dehum_contracts ORDER BY is_active DESC, contract_id ASC"
        )
        return [self._row_to_record(row) for row in rows]

    def get_contract(self, contract_id: str) -> DehumContractRecord:
        if self.db.read_only_fallback:
            if contract_id not in self._fallback_records:
                raise ContractNotFoundError(f"Contract {contract_id!r} not found")
            return self._fallback_records[contract_id]
        row = self.db.query_one(
            "SELECT * FROM bridge_dehum_contracts WHERE contract_id = ?",
            (contract_id,),
        )
        if row is None:
            raise ContractNotFoundError(f"Contract {contract_id!r} not found")
        return self._row_to_record(row)

    def get_active_contract(self) -> DehumContractRecord:
        if self.db.read_only_fallback:
            for rec in self._fallback_records.values():
                if rec.is_active:
                    return rec
            if self._fallback_records:
                return next(iter(self._fallback_records.values()))
            raise ContractNotFoundError("No contract records available in read-only fallback")
        row = self.db.query_one(
            "SELECT * FROM bridge_dehum_contracts WHERE is_active = 1 ORDER BY version DESC LIMIT 1"
        )
        if row is None:
            row = self.db.query_one("SELECT * FROM bridge_dehum_contracts ORDER BY version DESC LIMIT 1")
        if row is None:
            raise ContractNotFoundError("No contract records found in SQLite WAL")
        return self._row_to_record(row)

    def upgrade_contract(
        self,
        contract_id: str,
        expected_version: int,
        spec_updates: dict[str, Any] | None = None,
        schema_version: str | None = None,
        activate: bool = True,
        reason: str = "contract_upgrade",
    ) -> ContractTransitionReceipt:
        if self.db.read_only_fallback:
            raise WalStorageReadOnlyError(
                f"Cannot upgrade contract in READ_ONLY_FALLBACK mode ({self.db.fallback_reason})"
            )

        now_iso = _utc_now()
        with self.db.begin_immediate() as conn:
            row = conn.execute(
                "SELECT * FROM bridge_dehum_contracts WHERE contract_id = ?",
                (contract_id,),
            ).fetchone()
            if row is None:
                raise ContractNotFoundError(f"Contract {contract_id!r} not found")
            current_ver = int(row["version"])
            prev_hash = str(row["config_hash"])
            if current_ver != int(expected_version):
                raise OptimisticLockConflictError(
                    f"Optimistic lock mismatch for {contract_id}: expected version {expected_version}, found {current_ver}"
                )

            merged_spec = json.loads(str(row["spec_json"]))
            if spec_updates:
                merged_spec.update(spec_updates)
            new_ver = current_ver + 1
            new_schema = schema_version or str(merged_spec.get("schema_version") or row["schema_version"])
            merged_spec["version"] = new_ver
            merged_spec["schema_version"] = new_schema
            spec_json = json.dumps(merged_spec, sort_keys=True, ensure_ascii=False)
            new_hash = compute_contract_hash(contract_id, new_ver, new_schema, merged_spec)

            if activate:
                conn.execute("UPDATE bridge_dehum_contracts SET is_active = 0 WHERE contract_id != ?", (contract_id,))

            cursor = conn.execute(
                """
                UPDATE bridge_dehum_contracts
                SET version = ?, schema_version = ?, spec_json = ?, config_hash = ?, is_active = ?, updated_at_utc = ?
                WHERE contract_id = ? AND version = ?
                """,
                (new_ver, new_schema, spec_json, new_hash, 1 if activate else int(row["is_active"]), now_iso, contract_id, expected_version),
            )
            if cursor.rowcount != 1:
                raise OptimisticLockConflictError(
                    f"Concurrent update intercepted for {contract_id} at version {expected_version}"
                )
            conn.execute(
                """
                INSERT INTO bridge_contract_history (
                    contract_id, version, schema_version, spec_json, config_hash, action, recorded_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (contract_id, new_ver, new_schema, spec_json, new_hash, f"UPGRADE:{reason}", now_iso),
            )

        updated = self.get_contract(contract_id)
        propagated = self._propagate_invalidation(updated, f"upgrade:{reason}")
        return ContractTransitionReceipt(
            action="UPGRADE",
            contract=updated,
            previous_version=expected_version,
            previous_config_hash=prev_hash,
            storage_mode=self.db.storage_mode,
            propagated_modules=propagated,
        )

    def rollback_contract(
        self,
        contract_id: str,
        target_version: int,
        expected_version: int,
        reason: str = "contract_rollback",
    ) -> ContractTransitionReceipt:
        if self.db.read_only_fallback:
            raise WalStorageReadOnlyError(
                f"Cannot rollback contract in READ_ONLY_FALLBACK mode ({self.db.fallback_reason})"
            )

        now_iso = _utc_now()
        with self.db.begin_immediate() as conn:
            cur_row = conn.execute(
                "SELECT * FROM bridge_dehum_contracts WHERE contract_id = ?",
                (contract_id,),
            ).fetchone()
            if cur_row is None:
                raise ContractNotFoundError(f"Contract {contract_id!r} not found")
            current_ver = int(cur_row["version"])
            prev_hash = str(cur_row["config_hash"])
            if current_ver != int(expected_version):
                raise OptimisticLockConflictError(
                    f"Optimistic lock mismatch for {contract_id}: expected version {expected_version}, found {current_ver}"
                )

            hist_row = conn.execute(
                """
                SELECT * FROM bridge_contract_history
                WHERE contract_id = ? AND version = ?
                ORDER BY id DESC LIMIT 1
                """,
                (contract_id, int(target_version)),
            ).fetchone()
            if hist_row is None:
                raise ContractNotFoundError(
                    f"Historical version {target_version} not found for contract {contract_id!r}"
                )

            restored_spec = json.loads(str(hist_row["spec_json"]))
            new_ver = current_ver + 1
            restored_schema = str(hist_row["schema_version"])
            restored_spec["version"] = new_ver
            restored_spec["schema_version"] = restored_schema
            spec_json = json.dumps(restored_spec, sort_keys=True, ensure_ascii=False)
            new_hash = compute_contract_hash(contract_id, new_ver, restored_schema, restored_spec)

            conn.execute("UPDATE bridge_dehum_contracts SET is_active = 0 WHERE contract_id != ?", (contract_id,))
            cursor = conn.execute(
                """
                UPDATE bridge_dehum_contracts
                SET version = ?, schema_version = ?, spec_json = ?, config_hash = ?, is_active = 1, updated_at_utc = ?
                WHERE contract_id = ? AND version = ?
                """,
                (new_ver, restored_schema, spec_json, new_hash, now_iso, contract_id, expected_version),
            )
            if cursor.rowcount != 1:
                raise OptimisticLockConflictError(
                    f"Concurrent rollback intercepted for {contract_id} at version {expected_version}"
                )
            conn.execute(
                """
                INSERT INTO bridge_contract_history (
                    contract_id, version, schema_version, spec_json, config_hash, action, recorded_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (contract_id, new_ver, restored_schema, spec_json, new_hash, f"ROLLBACK_TO_V{target_version}:{reason}", now_iso),
            )

        updated = self.get_contract(contract_id)
        propagated = self._propagate_invalidation(updated, f"rollback_to_v{target_version}:{reason}")
        return ContractTransitionReceipt(
            action="ROLLBACK",
            contract=updated,
            previous_version=expected_version,
            previous_config_hash=prev_hash,
            storage_mode=self.db.storage_mode,
            propagated_modules=propagated,
        )
