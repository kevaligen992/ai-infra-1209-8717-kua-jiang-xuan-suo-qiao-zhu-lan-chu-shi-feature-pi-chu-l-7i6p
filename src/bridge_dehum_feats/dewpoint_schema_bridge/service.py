from __future__ import annotations

import math
import threading
from typing import Any

from .contracts import (
    BridgeCacheState,
    CanonicalFeatureFrame,
    CompiledSchemaPlan,
    SchemaBridgeError,
    SchemaDagCycleError,
)

_MAGNUS_A = 17.625
_MAGNUS_B = 243.04
_STD_PRESSURE_HPA = 1013.25


def _saturation_vapor_pressure_hpa(temp_c: float) -> float:
    return 6.112 * math.exp((_MAGNUS_A * temp_c) / (_MAGNUS_B + temp_c))


def compute_dewpoint_and_enthalpy(cable_temp_c: float, rh_pct: float) -> tuple[float, float, float]:
    """Compute dewpoint_temp_c, dewpoint_margin_c, and anhydrous_enthalpy_kj from T_c and RH%."""
    if not (math.isfinite(cable_temp_c) and math.isfinite(rh_pct)):
        raise SchemaBridgeError("Non-finite cable_temp_c or rh_pct")
    if rh_pct <= 0.0 or rh_pct > 100.0:
        raise SchemaBridgeError(f"rh_pct out of physical range (0, 100]: {rh_pct}")
    if cable_temp_c < -50.0 or cable_temp_c > 85.0:
        raise SchemaBridgeError(f"cable_temp_c out of physical range [-50, 85]: {cable_temp_c}")

    gamma = math.log(rh_pct / 100.0) + (_MAGNUS_A * cable_temp_c) / (_MAGNUS_B + cable_temp_c)
    denom = _MAGNUS_A - gamma
    if abs(denom) < 1e-9:
        raise SchemaBridgeError("Degenerate Magnus denominator encountered")
    dewpoint_temp_c = (_MAGNUS_B * gamma) / denom
    dewpoint_margin_c = cable_temp_c - dewpoint_temp_c

    es_hpa = _saturation_vapor_pressure_hpa(cable_temp_c)
    vapor_hpa = min((rh_pct / 100.0) * es_hpa, _STD_PRESSURE_HPA * 0.95)
    humidity_ratio = 0.62198 * vapor_hpa / (_STD_PRESSURE_HPA - vapor_hpa)
    enthalpy_kj = 1.006 * cable_temp_c + humidity_ratio * (2501.0 + 1.86 * cable_temp_c)
    return dewpoint_temp_c, dewpoint_margin_c, enthalpy_kj


def _enthalpy_at_temp_and_margin(cable_temp_c: float, dewpoint_margin_c: float) -> float:
    dewpoint_c = cable_temp_c - dewpoint_margin_c
    vapor_hpa = min(_saturation_vapor_pressure_hpa(dewpoint_c), _STD_PRESSURE_HPA * 0.95)
    humidity_ratio = 0.62198 * vapor_hpa / (_STD_PRESSURE_HPA - vapor_hpa)
    return 1.006 * cable_temp_c + humidity_ratio * (2501.0 + 1.86 * cable_temp_c)


def invert_enthalpy_and_margin(
    anhydrous_enthalpy_kj: float,
    dewpoint_margin_c: float,
) -> tuple[float, float, float]:
    """Invert (anhydrous_enthalpy_kj, dewpoint_margin_c) back to (cable_temp_c, rh_pct, dewpoint_temp_c)."""
    if not (math.isfinite(anhydrous_enthalpy_kj) and math.isfinite(dewpoint_margin_c)):
        raise SchemaBridgeError("Non-finite enthalpy or dewpoint_margin_c")

    low, high = -45.0, 85.0
    h_low = _enthalpy_at_temp_and_margin(low, dewpoint_margin_c)
    h_high = _enthalpy_at_temp_and_margin(high, dewpoint_margin_c)
    if anhydrous_enthalpy_kj < h_low - 5.0 or anhydrous_enthalpy_kj > h_high + 5.0:
        raise SchemaBridgeError(
            f"anhydrous_enthalpy_kj={anhydrous_enthalpy_kj} inconsistent with margin={dewpoint_margin_c}"
        )

    lo, hi = low, high
    for _ in range(64):
        mid = 0.5 * (lo + hi)
        if _enthalpy_at_temp_and_margin(mid, dewpoint_margin_c) < anhydrous_enthalpy_kj:
            lo = mid
        else:
            hi = mid
    cable_temp_c = 0.5 * (lo + hi)
    dewpoint_c = cable_temp_c - dewpoint_margin_c
    es_cable = _saturation_vapor_pressure_hpa(cable_temp_c)
    es_dew = _saturation_vapor_pressure_hpa(dewpoint_c)
    rh_pct = max(0.01, min(100.0, 100.0 * (es_dew / max(es_cable, 1e-9))))
    return cable_temp_c, rh_pct, dewpoint_c


def resolve_transform_dag(transform_dag: dict[str, list[str] | tuple[str, ...]]) -> tuple[str, ...]:
    """Validate acyclicity via 3-color DFS and return deterministic topological execution order."""
    if not transform_dag:
        return ()

    all_nodes = set(transform_dag.keys())
    for deps in transform_dag.values():
        all_nodes.update(deps)

    adj: dict[str, list[str]] = {node: sorted(transform_dag.get(node, ())) for node in sorted(all_nodes)}
    state: dict[str, int] = {}
    stack: list[str] = []
    order: list[str] = []

    def visit(node: str) -> None:
        mark = state.get(node, 0)
        if mark == 1:
            idx = stack.index(node)
            raise SchemaDagCycleError(stack[idx:] + [node])
        if mark == 2:
            return
        state[node] = 1
        stack.append(node)
        for dep in adj[node]:
            visit(dep)
        stack.pop()
        state[node] = 2
        order.append(node)

    for node in sorted(all_nodes):
        if state.get(node, 0) == 0:
            visit(node)
    return tuple(order)


DEFAULT_V2_DAG: dict[str, list[str]] = {
    "rh_pct": [],
    "cable_temp_c": [],
    "ambient_temp_c": [],
    "duct_flow_m3h": [],
    "dewpoint_margin_c": ["rh_pct", "cable_temp_c"],
    "anhydrous_enthalpy_kj": ["rh_pct", "cable_temp_c"],
    "baffle_pressure_pa": ["cable_temp_c", "duct_flow_m3h"],
    "supply_airflow_m3h": ["duct_flow_m3h"],
}


class DewpointSchemaBridgeService:
    """Bidirectional v1/v2 dehumidification feature schema adapter with DAG cycle check and config_hash cache."""

    def __init__(self, initial_config_hash: str = "bootstrap-default") -> None:
        self._lock = threading.RLock()
        self._active_config_hash = initial_config_hash
        self._plan_cache: dict[str, CompiledSchemaPlan] = {}
        self._invalidation_count = 0
        self._last_reason = ""

    def invalidate_cache(self, new_config_hash: str, reason: str = "contract_update") -> dict[str, Any]:
        with self._lock:
            cleared = len(self._plan_cache)
            self._plan_cache.clear()
            self._active_config_hash = new_config_hash
            self._invalidation_count += 1
            self._last_reason = reason
            return {
                "module": "dewpoint_schema_bridge",
                "cleared_plans": cleared,
                "active_config_hash": self._active_config_hash,
                "invalidation_count": self._invalidation_count,
                "reason": reason,
            }

    def cache_state(self) -> BridgeCacheState:
        with self._lock:
            return BridgeCacheState(
                active_config_hash=self._active_config_hash,
                invalidation_count=self._invalidation_count,
                last_invalidation_reason=self._last_reason,
                cached_plan_keys=sorted(self._plan_cache.keys()),
            )

    def compile_plan(
        self,
        contract_id: str,
        version: int,
        target_schema: str,
        transform_dag: dict[str, list[str] | tuple[str, ...]] | None = None,
        config_hash: str | None = None,
    ) -> CompiledSchemaPlan:
        active_hash = config_hash or self._active_config_hash
        cache_key = f"{active_hash}:{contract_id}:{version}:{target_schema}"
        with self._lock:
            if cache_key in self._plan_cache:
                return self._plan_cache[cache_key]
        dag = transform_dag if transform_dag is not None else DEFAULT_V2_DAG
        order = resolve_transform_dag(dag)
        frozen_dag = {k: tuple(v) for k, v in dag.items()}
        plan = CompiledSchemaPlan(
            config_hash=active_hash,
            contract_id=contract_id,
            version=version,
            target_schema=target_schema,
            execution_order=order,
            transform_dag=frozen_dag,
        )
        with self._lock:
            if active_hash == self._active_config_hash:
                self._plan_cache[cache_key] = plan
        return plan

    def adapt_frame(
        self,
        frame_id: str,
        span_id: str,
        source_schema: str,
        payload: dict[str, Any],
        plan: CompiledSchemaPlan | None = None,
    ) -> CanonicalFeatureFrame:
        compiled = plan or self.compile_plan(
            contract_id="dehum-v2-compat",
            version=2,
            target_schema="v2",
        )
        schema_tag = source_schema.strip().lower()
        bridged: list[str] = []

        if schema_tag == "v1":
            rh_pct = float(payload["rh_pct"])
            cable_temp_c = float(payload["cable_temp_c"])
            ambient_temp_c = float(payload.get("ambient_temp_c", cable_temp_c - 1.5))
            duct_flow = float(payload.get("duct_flow_m3h", payload.get("supply_airflow_m3h", 1450.0)))
            dewpoint_c, margin_c, enthalpy_kj = compute_dewpoint_and_enthalpy(cable_temp_c, rh_pct)
            baffle_pa = float(payload.get("baffle_pressure_pa", 101325.0 - 0.125 * duct_flow))
            airflow_m3h = float(payload.get("supply_airflow_m3h", duct_flow))
            for fname in ("dewpoint_margin_c", "anhydrous_enthalpy_kj", "baffle_pressure_pa", "supply_airflow_m3h"):
                if fname not in payload or payload.get(fname) is None:
                    bridged.append(fname)
        elif schema_tag == "v2":
            margin_c = float(payload["dewpoint_margin_c"])
            enthalpy_kj = float(payload["anhydrous_enthalpy_kj"])
            baffle_pa = float(payload["baffle_pressure_pa"])
            airflow_m3h = float(payload["supply_airflow_m3h"])
            calc_temp_c, calc_rh_pct, calc_dew_c = invert_enthalpy_and_margin(enthalpy_kj, margin_c)
            cable_temp_c = float(payload["cable_temp_c"]) if payload.get("cable_temp_c") is not None else calc_temp_c
            rh_pct = float(payload["rh_pct"]) if payload.get("rh_pct") is not None else calc_rh_pct
            dewpoint_c = cable_temp_c - margin_c if payload.get("cable_temp_c") is not None else calc_dew_c
            ambient_temp_c = float(payload.get("ambient_temp_c", cable_temp_c - 1.6))
            for fname in ("cable_temp_c", "rh_pct", "ambient_temp_c"):
                if fname not in payload or payload.get(fname) is None:
                    bridged.append(fname)
        else:
            raise SchemaBridgeError(f"Unsupported schema_version: {source_schema!r}")

        return CanonicalFeatureFrame(
            frame_id=frame_id,
            span_id=span_id,
            source_schema=schema_tag,
            target_schema=compiled.target_schema,
            config_hash=compiled.config_hash,
            rh_pct=rh_pct,
            cable_temp_c=cable_temp_c,
            ambient_temp_c=ambient_temp_c,
            dewpoint_temp_c=dewpoint_c,
            dewpoint_margin_c=margin_c,
            anhydrous_enthalpy_kj=enthalpy_kj,
            baffle_pressure_pa=baffle_pa,
            supply_airflow_m3h=airflow_m3h,
            bridged_fields=bridged,
            execution_order=list(compiled.execution_order),
        )
