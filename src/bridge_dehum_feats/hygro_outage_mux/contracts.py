from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class FallbackTier(str, Enum):
    LIVE_SENSOR = "LIVE_SENSOR"
    ADJACENT_PEER_INTERP = "ADJACENT_PEER_INTERP"
    TOWER_SEASONAL_BASELINE = "TOWER_SEASONAL_BASELINE"


class OutageMuxError(RuntimeError):
    """Raised when baseline topology cannot be resolved for a span outage."""


@dataclass(frozen=True)
class SpanTopologyNode:
    span_id: str
    cable: str
    tower: str
    station_m: float
    peers: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "span_id": self.span_id,
            "cable": self.cable,
            "tower": self.tower,
            "station_m": self.station_m,
            "peers": list(self.peers),
        }


@dataclass
class HygroMuxCacheState:
    active_config_hash: str = "bootstrap-default"
    invalidation_count: int = 0
    last_reason: str = ""
    ood_bounds: dict[str, tuple[float, float]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_config_hash": self.active_config_hash,
            "invalidation_count": self.invalidation_count,
            "last_reason": self.last_reason,
            "ood_bounds": {k: list(v) for k, v in self.ood_bounds.items()},
        }


@dataclass
class MuxedHygroFrame:
    frame_id: str
    span_id: str
    schema_version: str
    config_hash: str
    fallback_tier: FallbackTier
    provenance_source: str
    confidence_weight: float
    peer_span_ids: list[str] = field(default_factory=list)
    outage_reasons: list[str] = field(default_factory=list)
    ood_flag: bool = False
    ood_reasons: list[str] = field(default_factory=list)
    resolved_payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "span_id": self.span_id,
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "fallback_tier": self.fallback_tier.value,
            "provenance_source": self.provenance_source,
            "confidence_weight": round(self.confidence_weight, 4),
            "peer_span_ids": list(self.peer_span_ids),
            "outage_reasons": list(self.outage_reasons),
            "ood_flag": self.ood_flag,
            "ood_reasons": list(self.ood_reasons),
            "resolved_payload": dict(self.resolved_payload),
        }
