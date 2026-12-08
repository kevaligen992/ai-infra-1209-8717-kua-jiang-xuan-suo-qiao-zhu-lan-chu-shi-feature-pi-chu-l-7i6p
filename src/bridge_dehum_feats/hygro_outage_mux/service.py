from __future__ import annotations

import json
import math
from pathlib import Path
import threading
from typing import Any

from .contracts import (
    FallbackTier,
    HygroMuxCacheState,
    MuxedHygroFrame,
    OutageMuxError,
    SpanTopologyNode,
)

_BROKEN_STATUSES: frozenset[str] = frozenset(
    {"OFFLINE", "DISCONNECTED", "STALE", "NAN_GLITCH", "TIMEOUT", "FAULT"}
)

DEFAULT_OOD_BOUNDS: dict[str, tuple[float, float]] = {
    "dewpoint_margin_c": (-12.0, 42.0),
    "anhydrous_enthalpy_kj": (-25.0, 195.0),
    "baffle_pressure_pa": (95000.0, 107500.0),
    "supply_airflow_m3h": (50.0, 7500.0),
}

DEFAULT_TOPOLOGY: dict[str, SpanTopologyNode] = {
    "MC-NORTH-S01": SpanTopologyNode("MC-NORTH-S01", "MC-NORTH", "PYLON-N", 120.0, ("MC-NORTH-S02", "MC-NORTH-M01")),
    "MC-NORTH-S02": SpanTopologyNode("MC-NORTH-S02", "MC-NORTH", "PYLON-N", 280.0, ("MC-NORTH-S01", "MC-NORTH-M01")),
    "MC-NORTH-M01": SpanTopologyNode("MC-NORTH-M01", "MC-NORTH", "PYLON-N", 620.0, ("MC-NORTH-S02", "MC-NORTH-M02")),
    "MC-NORTH-M02": SpanTopologyNode("MC-NORTH-M02", "MC-NORTH", "PYLON-S", 1060.0, ("MC-NORTH-M01", "MC-NORTH-S03")),
    "MC-NORTH-S03": SpanTopologyNode("MC-NORTH-S03", "MC-NORTH", "PYLON-S", 1480.0, ("MC-NORTH-M02", "MC-SOUTH-S02")),
    "MC-SOUTH-S01": SpanTopologyNode("MC-SOUTH-S01", "MC-SOUTH", "PYLON-N", 120.0, ("MC-SOUTH-M01", "MC-NORTH-S01")),
    "MC-SOUTH-M01": SpanTopologyNode("MC-SOUTH-M01", "MC-SOUTH", "PYLON-N", 640.0, ("MC-SOUTH-S01", "MC-SOUTH-M02")),
    "MC-SOUTH-M02": SpanTopologyNode("MC-SOUTH-M02", "MC-SOUTH", "PYLON-S", 1120.0, ("MC-SOUTH-M01", "MC-SOUTH-S02")),
    "MC-SOUTH-S02": SpanTopologyNode("MC-SOUTH-S02", "MC-SOUTH", "PYLON-S", 1500.0, ("MC-SOUTH-M02", "MC-NORTH-S03")),
}

DEFAULT_SEASONAL_BASELINES: dict[str, dict[str, dict[str, float]]] = {
    "PYLON-N": {
        "SUMMER_PLUM": {
            "rh_pct": 56.5,
            "cable_temp_c": 31.0,
            "ambient_temp_c": 29.5,
            "dewpoint_margin_c": 9.8,
            "anhydrous_enthalpy_kj": 71.2,
            "baffle_pressure_pa": 100980.0,
            "supply_airflow_m3h": 1860.0,
        },
        "WINTER_FOG": {
            "rh_pct": 47.0,
            "cable_temp_c": 8.2,
            "ambient_temp_c": 6.4,
            "dewpoint_margin_c": 10.9,
            "anhydrous_enthalpy_kj": 16.4,
            "baffle_pressure_pa": 102340.0,
            "supply_airflow_m3h": 1350.0,
        },
    },
    "PYLON-S": {
        "SUMMER_PLUM": {
            "rh_pct": 58.0,
            "cable_temp_c": 31.4,
            "ambient_temp_c": 29.8,
            "dewpoint_margin_c": 9.3,
            "anhydrous_enthalpy_kj": 73.1,
            "baffle_pressure_pa": 100950.0,
            "supply_airflow_m3h": 1910.0,
        },
        "WINTER_FOG": {
            "rh_pct": 48.0,
            "cable_temp_c": 8.6,
            "ambient_temp_c": 6.8,
            "dewpoint_margin_c": 10.5,
            "anhydrous_enthalpy_kj": 17.1,
            "baffle_pressure_pa": 102310.0,
            "supply_airflow_m3h": 1380.0,
        },
    },
}


def load_span_baselines_config(config_path: str | Path) -> tuple[dict[str, SpanTopologyNode], dict[str, dict[str, dict[str, float]]]]:
    data = json.loads(Path(config_path).read_text(encoding="utf-8"))
    topology: dict[str, SpanTopologyNode] = {}
    for span_id, item in data.get("span_topology", {}).items():
        topology[span_id] = SpanTopologyNode(
            span_id=span_id,
            cable=str(item["cable"]),
            tower=str(item["tower"]),
            station_m=float(item["station_m"]),
            peers=tuple(item.get("peers", [])),
        )
    baselines = data.get("tower_seasonal_baselines", {})
    return topology, baselines


def _is_finite_number(val: Any) -> bool:
    if val is None or isinstance(val, bool):
        return False
    try:
        return math.isfinite(float(val))
    except (TypeError, ValueError):
        return False


def _assess_sensor_health(schema_version: str, sensor_status: str, payload: dict[str, Any]) -> list[str]:
    reasons: list[str] = []
    status = sensor_status.strip().upper()
    if status in _BROKEN_STATUSES:
        reasons.append(f"sensor_status={status}")
    ver = schema_version.strip().lower()
    if ver == "v1":
        rh = payload.get("rh_pct")
        tc = payload.get("cable_temp_c")
        if not _is_finite_number(rh):
            reasons.append("missing_or_nonfinite_rh_pct")
        elif not (0.0 < float(rh) <= 100.0):
            reasons.append(f"rh_pct_out_of_range={rh}")
        if not _is_finite_number(tc):
            reasons.append("missing_or_nonfinite_cable_temp_c")
        elif not (-50.0 <= float(tc) <= 85.0):
            reasons.append(f"cable_temp_c_out_of_range={tc}")
    else:
        dm = payload.get("dewpoint_margin_c")
        ent = payload.get("anhydrous_enthalpy_kj")
        if not _is_finite_number(dm):
            reasons.append("missing_or_nonfinite_dewpoint_margin_c")
        if not _is_finite_number(ent):
            reasons.append("missing_or_nonfinite_anhydrous_enthalpy_kj")
    return reasons


class HygroOutageMuxService:
    """Three-tier hygrometer outage fallback mux with provenance tracking and OOD detection."""

    def __init__(
        self,
        config_path: str | Path | None = None,
        initial_config_hash: str = "bootstrap-default",
        ood_bounds: dict[str, tuple[float, float]] | None = None,
    ) -> None:
        self._lock = threading.RLock()
        if config_path is not None and Path(config_path).is_file():
            topo, baselines = load_span_baselines_config(config_path)
            self._topology = topo
            self._baselines = baselines
        else:
            self._topology = dict(DEFAULT_TOPOLOGY)
            self._baselines = dict(DEFAULT_SEASONAL_BASELINES)
        self._active_config_hash = initial_config_hash
        self._ood_bounds = dict(ood_bounds or DEFAULT_OOD_BOUNDS)
        self._invalidation_count = 0
        self._last_reason = ""

    def invalidate_cache(
        self,
        new_config_hash: str,
        reason: str = "contract_update",
        updated_ood_bounds: dict[str, tuple[float, float] | list[float]] | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self._active_config_hash = new_config_hash
            self._invalidation_count += 1
            self._last_reason = reason
            if updated_ood_bounds:
                self._ood_bounds = {
                    k: (float(v[0]), float(v[1]))
                    for k, v in updated_ood_bounds.items()
                }
            return {
                "module": "hygro_outage_mux",
                "active_config_hash": self._active_config_hash,
                "invalidation_count": self._invalidation_count,
                "reason": reason,
            }

    def cache_state(self) -> HygroMuxCacheState:
        with self._lock:
            return HygroMuxCacheState(
                active_config_hash=self._active_config_hash,
                invalidation_count=self._invalidation_count,
                last_reason=self._last_reason,
                ood_bounds=dict(self._ood_bounds),
            )

    def _detect_ood(self, payload: dict[str, Any]) -> list[str]:
        with self._lock:
            bounds = dict(self._ood_bounds)
        reasons: list[str] = []
        for field_name, (lo, hi) in bounds.items():
            val = payload.get(field_name)
            if _is_finite_number(val):
                num = float(val)
                if num < lo or num > hi:
                    reasons.append(f"{field_name}={num} outside [{lo}, {hi}]")
        return reasons

    def _lookup_baseline(self, span_id: str, season_bucket: str) -> tuple[str, dict[str, float]]:
        node = self._topology.get(span_id)
        tower_id = node.tower if node else ("PYLON-N" if "NORTH" in span_id else "PYLON-S")
        tower_map = self._baselines.get(tower_id) or next(iter(self._baselines.values()), {})
        if not tower_map:
            raise OutageMuxError(f"No seasonal baseline found for tower {tower_id}")
        bucket = tower_map.get(season_bucket) or next(iter(tower_map.values()))
        return f"{tower_id}:{season_bucket}", dict(bucket)

    def resolve_batch(
        self,
        frames: list[dict[str, Any]],
        season_bucket: str = "SUMMER_PLUM",
    ) -> list[MuxedHygroFrame]:
        healthy_by_span: dict[str, dict[str, Any]] = {}
        health_issues: dict[str, list[str]] = {}

        for item in frames:
            span_id = str(item["span_id"])
            schema_ver = str(item.get("schema_version", "v2")).lower()
            status = str(item.get("sensor_status", "ONLINE"))
            payload = dict(item.get("payload", {}))
            issues = _assess_sensor_health(schema_ver, status, payload)
            health_issues[str(item.get("frame_id", span_id))] = issues
            if not issues:
                healthy_by_span[span_id] = {
                    "schema_version": schema_ver,
                    "payload": payload,
                }

        results: list[MuxedHygroFrame] = []
        active_hash = self._active_config_hash
        for item in frames:
            frame_id = str(item.get("frame_id", "UNKNOWN"))
            span_id = str(item["span_id"])
            schema_ver = str(item.get("schema_version", "v2")).lower()
            raw_payload = dict(item.get("payload", {}))
            issues = health_issues[frame_id]

            if not issues:
                ood_reasons = self._detect_ood(raw_payload)
                results.append(
                    MuxedHygroFrame(
                        frame_id=frame_id,
                        span_id=span_id,
                        schema_version=schema_ver,
                        config_hash=active_hash,
                        fallback_tier=FallbackTier.LIVE_SENSOR,
                        provenance_source=f"sensor:{span_id}",
                        confidence_weight=1.0,
                        peer_span_ids=[],
                        outage_reasons=[],
                        ood_flag=bool(ood_reasons),
                        ood_reasons=ood_reasons,
                        resolved_payload=raw_payload,
                    )
                )
                continue

            node = self._topology.get(span_id)
            candidate_peers: list[tuple[str, float, dict[str, Any]]] = []
            if node is not None:
                for peer_id in node.peers:
                    if peer_id in healthy_by_span:
                        peer_node = self._topology.get(peer_id)
                        dist = abs(node.station_m - peer_node.station_m) if peer_node else 250.0
                        weight = 1.0 / max(dist, 1.0)
                        candidate_peers.append((peer_id, weight, healthy_by_span[peer_id]))

            if candidate_peers:
                resolved = dict(raw_payload)
                peer_ids = [p[0] for p in candidate_peers]
                total_w = sum(p[1] for p in candidate_peers)
                # Interpolate numeric fields compatible with peer records
                numeric_keys = (
                    "rh_pct",
                    "cable_temp_c",
                    "ambient_temp_c",
                    "duct_flow_m3h",
                    "dewpoint_margin_c",
                    "anhydrous_enthalpy_kj",
                    "baffle_pressure_pa",
                    "supply_airflow_m3h",
                )
                target_schema = schema_ver
                all_peers_v2 = all(p[2]["schema_version"] == "v2" for p in candidate_peers)
                all_peers_v1 = all(p[2]["schema_version"] == "v1" for p in candidate_peers)
                if schema_ver == "v1" and not all_peers_v1 and all_peers_v2:
                    target_schema = "v2"
                elif schema_ver == "v2" and not all_peers_v2 and all_peers_v1:
                    target_schema = "v1"

                for key in numeric_keys:
                    weighted_vals = [
                        (w, float(peer_info["payload"][key]))
                        for _, w, peer_info in candidate_peers
                        if _is_finite_number(peer_info["payload"].get(key))
                    ]
                    if weighted_vals:
                        w_sum = sum(w for w, _ in weighted_vals)
                        val_interp = sum(w * v for w, v in weighted_vals) / w_sum
                        # Keep healthy flow/pressure readings if original frame had them valid
                        if key in {"baffle_pressure_pa", "supply_airflow_m3h", "duct_flow_m3h"} and _is_finite_number(raw_payload.get(key)):
                            resolved[key] = float(raw_payload[key])
                        else:
                            resolved[key] = round(val_interp, 6)

                ood_reasons = self._detect_ood(resolved)
                results.append(
                    MuxedHygroFrame(
                        frame_id=frame_id,
                        span_id=span_id,
                        schema_version=target_schema,
                        config_hash=active_hash,
                        fallback_tier=FallbackTier.ADJACENT_PEER_INTERP,
                        provenance_source=f"peer_interp:{'+'.join(peer_ids)}",
                        confidence_weight=0.82 if total_w > 0 else 0.7,
                        peer_span_ids=peer_ids,
                        outage_reasons=issues,
                        ood_flag=bool(ood_reasons),
                        ood_reasons=ood_reasons,
                        resolved_payload=resolved,
                    )
                )
                continue

            baseline_key, baseline_vals = self._lookup_baseline(span_id, season_bucket)
            resolved = dict(raw_payload)
            for key, bval in baseline_vals.items():
                if key in {"baffle_pressure_pa", "supply_airflow_m3h", "duct_flow_m3h"} and _is_finite_number(raw_payload.get(key)):
                    resolved[key] = float(raw_payload[key])
                else:
                    resolved[key] = bval
            ood_reasons = self._detect_ood(resolved)
            results.append(
                MuxedHygroFrame(
                    frame_id=frame_id,
                    span_id=span_id,
                    schema_version="v2",
                    config_hash=active_hash,
                    fallback_tier=FallbackTier.TOWER_SEASONAL_BASELINE,
                    provenance_source=f"tower_baseline:{baseline_key}",
                    confidence_weight=0.58,
                    peer_span_ids=[],
                    outage_reasons=issues,
                    ood_flag=bool(ood_reasons),
                    ood_reasons=ood_reasons,
                    resolved_payload=resolved,
                )
            )
        return results
