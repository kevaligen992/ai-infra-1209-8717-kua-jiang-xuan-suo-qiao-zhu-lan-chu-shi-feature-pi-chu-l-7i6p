from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from .airflow_welford_stat.service import AirflowWelfordService
from .bridge_contract_vault.service import BridgeContractVaultService
from .bridge_wal_db import BridgeWalDatabase
from .cable_drift_probe.service import CableDriftProbeService
from .cable_stream_guard.contracts import StreamGuardPolicy
from .cable_stream_guard.service import CableStreamGuardService
from .dehum_feat_audit.service import DehumFeatAuditService
from .dewpoint_schema_bridge.service import DewpointSchemaBridgeService
from .hygro_outage_mux.service import HygroOutageMuxService
from .pylon_batch_packer.contracts import SpanSequenceInput
from .pylon_batch_packer.service import PylonBatchPackerService


def resolve_default_paths() -> dict[str, Path]:
    pkg_dir = Path(__file__).resolve().parent
    repo_root = pkg_dir.parent.parent
    config_dir = Path(os.environ.get("BRIDGE_CONFIG_DIR", str(repo_root / "configs")))
    sample_dir = Path(os.environ.get("BRIDGE_SAMPLE_DIR", str(repo_root / "sample_data")))
    db_path = Path(
        os.environ.get(
            "BRIDGE_DB_PATH",
            str(repo_root / "data" / "bridge_dehum_contracts.sqlite"),
        )
    )
    return {
        "repo_root": repo_root,
        "config_dir": config_dir,
        "sample_dir": sample_dir,
        "db_path": db_path,
    }


class BridgeFeatureRouter:
    """End-to-end orchestrator coordinating bridge telemetry guard, schema bridge, fallback mux, stats, packer, vault, audit, and drift."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        config_dir: str | Path | None = None,
        sample_dir: str | Path | None = None,
        guard_policy: StreamGuardPolicy | None = None,
    ) -> None:
        defaults = resolve_default_paths()
        self.config_dir = Path(config_dir) if config_dir else defaults["config_dir"]
        self.sample_dir = Path(sample_dir) if sample_dir else defaults["sample_dir"]
        self.db_path = Path(db_path) if db_path else defaults["db_path"]

        baselines_path = self.config_dir / "cable_span_baselines.json"
        contracts_path = self.config_dir / "dehum_contract_registry.json"

        self.db = BridgeWalDatabase(self.db_path)
        self.stream_guard = CableStreamGuardService(policy=guard_policy)
        self.schema_bridge = DewpointSchemaBridgeService()
        self.welford_stat = AirflowWelfordService()
        self.outage_mux = HygroOutageMuxService(config_path=baselines_path)
        self.batch_packer = PylonBatchPackerService()
        self.audit_ledger = DehumFeatAuditService()
        self.contract_vault = BridgeContractVaultService(
            db=self.db,
            seed_config_path=contracts_path,
            schema_bridge=self.schema_bridge,
            outage_mux=self.outage_mux,
            audit_ledger=self.audit_ledger,
        )
        self.drift_probe = CableDriftProbeService()

    def health_status(self) -> dict[str, Any]:
        active = self.contract_vault.get_active_contract()
        verification = self.audit_ledger.verify_chain()
        return {
            "status": "ok",
            "service": "bridge_dehum_feats",
            "storage_mode": self.db.storage_mode,
            "fallback_reason": self.db.fallback_reason,
            "active_contract_id": active.contract_id,
            "active_version": active.version,
            "active_config_hash": active.config_hash,
            "audit_chain_valid": verification.valid,
            "audit_entries": verification.total_entries,
        }

    def assemble_frames(
        self,
        frames: list[dict[str, Any]],
        decision_cutoff_utc: str,
        season_bucket: str = "SUMMER_PLUM",
    ) -> dict[str, Any]:
        active_contract = self.contract_vault.get_active_contract()
        compiled_plan = self.schema_bridge.compile_plan(
            contract_id=active_contract.contract_id,
            version=active_contract.version,
            target_schema=active_contract.schema_version,
            transform_dag=active_contract.spec.get("transform_dag"),
            config_hash=active_contract.config_hash,
        )

        guard_report = self.stream_guard.guard_batch(frames, decision_cutoff_utc=decision_cutoff_utc)
        mux_inputs = [
            {
                "frame_id": gf.frame_id,
                "span_id": gf.span_id,
                "schema_version": gf.schema_version,
                "sensor_status": gf.sensor_status,
                "payload": gf.payload,
            }
            for gf in guard_report.accepted_frames
        ]
        muxed_frames = self.outage_mux.resolve_batch(mux_inputs, season_bucket=season_bucket)

        canonical_frames = []
        raw_stat_rows: list[dict[str, Any]] = []
        span_buckets: dict[str, dict[str, Any]] = {}

        for gf, mf in zip(guard_report.accepted_frames, muxed_frames):
            adapted = self.schema_bridge.adapt_frame(
                frame_id=mf.frame_id,
                span_id=mf.span_id,
                source_schema=mf.schema_version,
                payload=mf.resolved_payload,
                plan=compiled_plan,
            )
            feat_vec = [
                adapted.dewpoint_margin_c,
                adapted.anhydrous_enthalpy_kj,
                adapted.baffle_pressure_pa,
                adapted.supply_airflow_m3h,
            ]
            raw_logit = float(gf.payload.get("risk_logit", 0.0))
            corrosion_label = gf.payload.get("corrosion_label")

            bucket = span_buckets.setdefault(
                mf.span_id,
                {"timesteps": [], "logits": []},
            )
            bucket["timesteps"].append(feat_vec)
            bucket["logits"].append(raw_logit)

            raw_stat_rows.append(
                {
                    "frame_id": mf.frame_id,
                    "span_id": mf.span_id,
                    "dewpoint_margin_c": adapted.dewpoint_margin_c,
                    "anhydrous_enthalpy_kj": adapted.anhydrous_enthalpy_kj,
                    "baffle_pressure_pa": adapted.baffle_pressure_pa,
                    "supply_airflow_m3h": adapted.supply_airflow_m3h,
                }
            )
            canonical_frames.append((gf, mf, adapted, raw_logit, corrosion_label))

        welford_summary = self.welford_stat.fit_and_standardize(raw_stat_rows)
        seq_inputs = [
            SpanSequenceInput(
                span_id=span_id,
                timesteps=data["timesteps"],
                step_logits=data["logits"],
            )
            for span_id, data in span_buckets.items()
        ]
        pack_output = self.batch_packer.pack_and_score(seq_inputs)
        packed_by_span = {row.span_id: row for row in pack_output.rows}

        assembled_list: list[dict[str, Any]] = []
        for idx, (gf, mf, adapted, raw_logit, corrosion_label) in enumerate(canonical_frames):
            std_metrics = (
                welford_summary.standardized_rows[idx]
                if idx < len(welford_summary.standardized_rows)
                else {}
            )
            packed_row = packed_by_span.get(mf.span_id)
            assembled_row = {
                "frame_id": adapted.frame_id,
                "span_id": adapted.span_id,
                "source_schema": adapted.source_schema,
                "target_schema": adapted.target_schema,
                "config_hash": active_contract.config_hash,
                "fallback_tier": mf.fallback_tier.value,
                "provenance_source": mf.provenance_source,
                "confidence_weight": round(mf.confidence_weight, 4),
                "peer_span_ids": list(mf.peer_span_ids),
                "outage_reasons": list(mf.outage_reasons),
                "ood_flag": mf.ood_flag,
                "ood_reasons": list(mf.ood_reasons),
                "stripped_leak_fields": list(gf.stripped_leak_fields),
                "rh_pct": round(adapted.rh_pct, 6),
                "cable_temp_c": round(adapted.cable_temp_c, 6),
                "dewpoint_temp_c": round(adapted.dewpoint_temp_c, 6),
                "dewpoint_margin_c": round(adapted.dewpoint_margin_c, 6),
                "anhydrous_enthalpy_kj": round(adapted.anhydrous_enthalpy_kj, 6),
                "baffle_pressure_pa": round(adapted.baffle_pressure_pa, 4),
                "supply_airflow_m3h": round(adapted.supply_airflow_m3h, 4),
                "z_scores": {k: round(m.z_score, 6) for k, m in std_metrics.items()},
                "risk_probability": round(packed_row.risk_probability, 8) if packed_row else 0.5,
                "corrosion_label": corrosion_label,
            }
            assembled_list.append(assembled_row)
            self.audit_ledger.append_event(
                event_type="FEATURE_ASSEMBLED",
                span_id=adapted.span_id,
                fallback_tier=mf.fallback_tier.value,
                details={
                    "frame_id": adapted.frame_id,
                    "source_schema": adapted.source_schema,
                    "ood_flag": mf.ood_flag,
                    "stripped_leak_fields": gf.stripped_leak_fields,
                },
                config_hash=active_contract.config_hash,
            )

        verification = self.audit_ledger.verify_chain()
        return {
            "storage_mode": self.db.storage_mode,
            "active_contract": {
                "contract_id": active_contract.contract_id,
                "version": active_contract.version,
                "schema_version": active_contract.schema_version,
                "config_hash": active_contract.config_hash,
            },
            "guard_summary": {
                "accepted_count": len(guard_report.accepted_frames),
                "rejected_count": len(guard_report.rejected_frames),
                "leakage_blocked_count": guard_report.leakage_blocked_count,
                "future_window_blocked_count": guard_report.future_window_blocked_count,
                "sanitized_string_count": guard_report.sanitized_string_count,
                "rejected_frames": [r.to_dict() for r in guard_report.rejected_frames],
            },
            "assembled_frames": assembled_list,
            "welford_summary": welford_summary.to_dict(),
            "batch_pack": pack_output.to_dict(),
            "audit_verification": verification.to_dict(),
        }

    def evaluate_drift_from_payloads(
        self,
        baseline_payload: dict[str, Any],
        live_payload: dict[str, Any],
    ) -> dict[str, Any]:
        base_frames = baseline_payload.get("frames", [])
        live_frames = live_payload.get("frames", [])

        base_assembled = (
            self.assemble_frames(
                base_frames,
                decision_cutoff_utc=str(baseline_payload.get("decision_cutoff_utc", "2026-07-18T12:00:00Z")),
                season_bucket=str(baseline_payload.get("season_bucket", "SUMMER_PLUM")),
            )["assembled_frames"]
            if base_frames and "dewpoint_margin_c" not in base_frames[0]
            else base_frames
        )
        live_assembled = (
            self.assemble_frames(
                live_frames,
                decision_cutoff_utc=str(live_payload.get("decision_cutoff_utc", "2026-07-18T12:00:00Z")),
                season_bucket=str(live_payload.get("season_bucket", "SUMMER_PLUM")),
            )["assembled_frames"]
            if live_frames and "fallback_tier" not in live_frames[0]
            else live_frames
        )

        report = self.drift_probe.evaluate(base_assembled, live_assembled)
        self.audit_ledger.append_event(
            event_type="DRIFT_EVALUATED",
            span_id="BRIDGE-GLOBAL",
            fallback_tier="EVALUATION",
            details={
                "baseline_count": report.baseline_count,
                "live_count": report.live_count,
                "status_codes": report.status_codes,
                "ood_ratio": report.ood_ratio,
            },
        )
        return report.to_dict()

    def run_demo(self) -> dict[str, Any]:
        normal_path = self.sample_dir / "normal_cable_frames.json"
        payload = json.loads(normal_path.read_text(encoding="utf-8"))
        assembled = self.assemble_frames(
            frames=payload["frames"],
            decision_cutoff_utc=payload["decision_cutoff_utc"],
            season_bucket=payload.get("season_bucket", "SUMMER_PLUM"),
        )
        drift = self.drift_probe.evaluate(
            assembled["assembled_frames"],
            assembled["assembled_frames"],
        )
        return {
            "mode": "demo",
            "assembly": assembled,
            "self_drift_probe": drift.to_dict(),
        }

    def run_degraded(self) -> dict[str, Any]:
        normal_path = self.sample_dir / "normal_cable_frames.json"
        outage_path = self.sample_dir / "degraded_outage_frames.json"
        dirty_path = self.sample_dir / "dirty_corrupted_telemetry.json"

        normal_payload = json.loads(normal_path.read_text(encoding="utf-8"))
        outage_payload = json.loads(outage_path.read_text(encoding="utf-8"))
        dirty_payload = json.loads(dirty_path.read_text(encoding="utf-8"))

        base_out = self.assemble_frames(
            frames=normal_payload["frames"],
            decision_cutoff_utc=normal_payload["decision_cutoff_utc"],
            season_bucket=normal_payload.get("season_bucket", "SUMMER_PLUM"),
        )
        outage_out = self.assemble_frames(
            frames=outage_payload["frames"],
            decision_cutoff_utc=outage_payload["decision_cutoff_utc"],
            season_bucket=outage_payload.get("season_bucket", "SUMMER_PLUM"),
        )
        dirty_out = self.assemble_frames(
            frames=dirty_payload["frames"],
            decision_cutoff_utc=dirty_payload["decision_cutoff_utc"],
            season_bucket=dirty_payload.get("season_bucket", "SUMMER_PLUM"),
        )
        drift_out = self.drift_probe.evaluate(
            base_out["assembled_frames"],
            outage_out["assembled_frames"],
        )
        empty_drift = self.drift_probe.evaluate(
            base_out["assembled_frames"],
            [],
        )
        return {
            "mode": "degraded",
            "outage_assembly": outage_out,
            "dirty_telemetry_assembly": dirty_out,
            "outage_drift_probe": drift_out.to_dict(),
            "empty_slice_probe": empty_drift.to_dict(),
        }
