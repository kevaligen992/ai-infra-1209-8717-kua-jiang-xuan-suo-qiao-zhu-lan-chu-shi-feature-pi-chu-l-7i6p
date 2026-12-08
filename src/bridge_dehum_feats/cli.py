from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile
from typing import Any

from .bridge_contract_vault.contracts import ContractNotFoundError, OptimisticLockConflictError
from .bridge_wal_db import WalStorageReadOnlyError
from .cable_recovery_guard.service import CableRecoveryGuardService
from .dehum_feat_audit.service import atomic_write_json
from .feature_router import BridgeFeatureRouter, resolve_default_paths


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bridge-dehum-feats",
        description="Suspension-bridge main-cable dehumidification feature compatibility & fallback CLI",
    )
    parser.add_argument("--db-path", help="Override SQLite WAL database path")
    parser.add_argument("--config-dir", help="Override config directory path")
    parser.add_argument("--sample-dir", help="Override sample_data directory path")

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("demo", help="Run standard dehumidification telemetry assembly demo")
    subparsers.add_parser("degraded", help="Run sensor outage fallback and dirty-data resilience demo")

    recovery_p = subparsers.add_parser(
        "recovery-demo",
        help="Run thunderstorm outage + power-cycle recovery consistency demo",
    )
    recovery_p.add_argument("--output", help="Optional path for atomic monitoring feature sheet export")

    verify_p = subparsers.add_parser(
        "sheet-verify",
        help="Verify an exported monitoring feature sheet (hash chain, resend, misalignment)",
    )
    verify_p.add_argument("--input", required=True, help="Path to exported monitoring feature sheet JSON")

    transform_p = subparsers.add_parser("transform", help="Assemble canonical features from a JSON payload file")
    transform_p.add_argument("--input", required=True, help="Path to input JSON telemetry bundle")
    transform_p.add_argument("--output", help="Optional path for atomic JSON output export")

    contract_p = subparsers.add_parser("contract", help="Manage dehumidification feature contracts")
    contract_sub = contract_p.add_subparsers(dest="contract_action", required=True)
    contract_sub.add_parser("list", help="List registered contracts")

    up_p = contract_sub.add_parser("upgrade", help="Upgrade contract with optimistic lock")
    up_p.add_argument("--contract-id", required=True)
    up_p.add_argument("--expected-version", type=int, required=True)
    up_p.add_argument("--schema-version", default=None)
    up_p.add_argument("--notes", default="cli_upgrade")
    up_p.add_argument("--margin-max", type=float, default=None)

    rb_p = contract_sub.add_parser("rollback", help="Rollback contract to a historical version")
    rb_p.add_argument("--contract-id", required=True)
    rb_p.add_argument("--target-version", type=int, required=True)
    rb_p.add_argument("--expected-version", type=int, required=True)
    rb_p.add_argument("--reason", default="cli_rollback")

    drift_p = subparsers.add_parser("drift", help="Evaluate PSI/KS drift between baseline and live frames")
    drift_p.add_argument("--baseline", required=True, help="Path to baseline JSON frames")
    drift_p.add_argument("--live", required=True, help="Path to live JSON frames")

    return parser


def _make_router(args: argparse.Namespace, ephemeral_db: bool = False) -> BridgeFeatureRouter:
    defaults = resolve_default_paths()
    db_path = args.db_path
    if db_path is None and ephemeral_db:
        tmp_dir = Path(tempfile.mkdtemp(prefix="bridge_dehum_cli_"))
        db_path = str(tmp_dir / "ephemeral_contracts.sqlite")
    return BridgeFeatureRouter(
        db_path=db_path or defaults["db_path"],
        config_dir=args.config_dir or defaults["config_dir"],
        sample_dir=args.sample_dir or defaults["sample_dir"],
    )


def run_cli(argv: list[str] | None = None) -> tuple[int, dict[str, Any]]:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        router = _make_router(args, ephemeral_db=True)
        return 0, router.run_demo()

    if args.command == "degraded":
        router = _make_router(args, ephemeral_db=True)
        return 0, router.run_degraded()

    if args.command == "recovery-demo":
        router = _make_router(args, ephemeral_db=args.db_path is None)
        result = router.run_recovery_demo()
        if args.output:
            exported = atomic_write_json(args.output, result["monitoring_sheet"])
            result["sheet_export_path"] = str(exported)
        return 0, result

    if args.command == "sheet-verify":
        verification = CableRecoveryGuardService.verify_sheet_file(args.input)
        return (0 if verification.valid else 2), verification.to_dict()

    if args.command == "transform":
        router = _make_router(args, ephemeral_db=args.db_path is None)
        payload = json.loads(Path(args.input).read_text(encoding="utf-8"))
        result = router.assemble_frames(
            frames=payload.get("frames", []),
            decision_cutoff_utc=str(payload.get("decision_cutoff_utc", "2026-07-18T12:00:00Z")),
            season_bucket=str(payload.get("season_bucket", "SUMMER_PLUM")),
        )
        if args.output:
            exported = router.audit_ledger.export_snapshot(args.output)
            result["audit_export_path"] = str(exported)
        return 0, result

    if args.command == "contract":
        router = _make_router(args, ephemeral_db=False)
        if args.contract_action == "list":
            contracts = [c.to_dict() for c in router.contract_vault.list_contracts()]
            active = router.contract_vault.get_active_contract()
            return 0, {
                "storage_mode": router.db.storage_mode,
                "active_contract_id": active.contract_id,
                "active_config_hash": active.config_hash,
                "contracts": contracts,
            }
        try:
            if args.contract_action == "upgrade":
                updates: dict[str, Any] = {"notes": args.notes}
                if args.margin_max is not None:
                    cur = router.contract_vault.get_contract(args.contract_id)
                    bounds = dict(cur.spec.get("ood_bounds", {}))
                    lo = float(bounds.get("dewpoint_margin_c", [-12.0, 42.0])[0])
                    bounds["dewpoint_margin_c"] = [lo, float(args.margin_max)]
                    updates["ood_bounds"] = bounds
                receipt = router.contract_vault.upgrade_contract(
                    contract_id=args.contract_id,
                    expected_version=args.expected_version,
                    spec_updates=updates,
                    schema_version=args.schema_version,
                    reason=args.notes,
                )
                return 0, receipt.to_dict()
            if args.contract_action == "rollback":
                receipt = router.contract_vault.rollback_contract(
                    contract_id=args.contract_id,
                    target_version=args.target_version,
                    expected_version=args.expected_version,
                    reason=args.reason,
                )
                return 0, receipt.to_dict()
        except (OptimisticLockConflictError, ContractNotFoundError, WalStorageReadOnlyError) as exc:
            return 2, {"error": type(exc).__name__, "message": str(exc)}

    if args.command == "drift":
        router = _make_router(args, ephemeral_db=True)
        base_payload = json.loads(Path(args.baseline).read_text(encoding="utf-8"))
        live_payload = json.loads(Path(args.live).read_text(encoding="utf-8"))
        return 0, router.evaluate_drift_from_payloads(base_payload, live_payload)

    return 1, {"error": "UnknownCommand", "message": f"Unsupported command: {args.command}"}


def main(argv: list[str] | None = None) -> int:
    code, payload = run_cli(argv)
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return code


if __name__ == "__main__":
    sys.exit(main())
