from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class SchemaBridgeError(ValueError):
    """Raised when a telemetry frame cannot be bridged between v1 and v2 contracts."""


class SchemaDagCycleError(ValueError):
    """Raised when feature transformation dependencies contain a directed cycle."""

    def __init__(self, cycle_path: list[str]) -> None:
        self.cycle_path = list(cycle_path)
        super().__init__(f"Cyclic feature transform dependency detected: {' -> '.join(cycle_path)}")


@dataclass(frozen=True)
class CompiledSchemaPlan:
    config_hash: str
    contract_id: str
    version: int
    target_schema: str
    execution_order: tuple[str, ...]
    transform_dag: dict[str, tuple[str, ...]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "config_hash": self.config_hash,
            "contract_id": self.contract_id,
            "version": self.version,
            "target_schema": self.target_schema,
            "execution_order": list(self.execution_order),
            "transform_dag": {k: list(v) for k, v in self.transform_dag.items()},
        }


@dataclass
class BridgeCacheState:
    active_config_hash: str = "bootstrap-default"
    invalidation_count: int = 0
    last_invalidation_reason: str = ""
    cached_plan_keys: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_config_hash": self.active_config_hash,
            "invalidation_count": self.invalidation_count,
            "last_invalidation_reason": self.last_invalidation_reason,
            "cached_plan_keys": list(self.cached_plan_keys),
        }


@dataclass
class CanonicalFeatureFrame:
    frame_id: str
    span_id: str
    source_schema: str
    target_schema: str
    config_hash: str
    rh_pct: float
    cable_temp_c: float
    ambient_temp_c: float
    dewpoint_temp_c: float
    dewpoint_margin_c: float
    anhydrous_enthalpy_kj: float
    baffle_pressure_pa: float
    supply_airflow_m3h: float
    bridged_fields: list[str] = field(default_factory=list)
    execution_order: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "span_id": self.span_id,
            "source_schema": self.source_schema,
            "target_schema": self.target_schema,
            "config_hash": self.config_hash,
            "rh_pct": round(self.rh_pct, 6),
            "cable_temp_c": round(self.cable_temp_c, 6),
            "ambient_temp_c": round(self.ambient_temp_c, 6),
            "dewpoint_temp_c": round(self.dewpoint_temp_c, 6),
            "dewpoint_margin_c": round(self.dewpoint_margin_c, 6),
            "anhydrous_enthalpy_kj": round(self.anhydrous_enthalpy_kj, 6),
            "baffle_pressure_pa": round(self.baffle_pressure_pa, 4),
            "supply_airflow_m3h": round(self.supply_airflow_m3h, 4),
            "bridged_fields": list(self.bridged_fields),
            "execution_order": list(self.execution_order),
        }
