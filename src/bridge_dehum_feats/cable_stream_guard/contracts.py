from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


FUTURE_LEAK_PREFIXES: tuple[str, ...] = (
    "future_",
    "post_decision_",
    "post_action_",
    "next_window_",
    "target_7d_",
    "corrosion_future_",
)

FUTURE_LEAK_EXACT_KEYS: frozenset[str] = frozenset(
    {
        "corrosion_label_t_plus",
        "future_wire_loss_pct",
        "post_decision_supply_flow_m3h",
        "post_action_purge_kw",
        "inspect_rust_grade_7d",
        "downstream_breakage_flag",
        "post_maintenance_rh_pct",
    }
)


class TelemetryTimestampError(ValueError):
    """Raised when telemetry timestamps lack UTC/offset timezone or fail ISO-8601 parsing."""


class SpanIdentityError(ValueError):
    """Raised when a bridge cable span identifier does not match canonical topology."""


@dataclass(frozen=True)
class StreamGuardPolicy:
    strict_future_reject: bool = True
    reject_on_leak_field: bool = False
    strip_leaked_fields: bool = True
    max_clock_skew_sec: float = 0.0
    allowed_cable_prefixes: tuple[str, ...] = ("MC-NORTH-", "MC-SOUTH-")

    def to_dict(self) -> dict[str, Any]:
        return {
            "strict_future_reject": self.strict_future_reject,
            "reject_on_leak_field": self.reject_on_leak_field,
            "strip_leaked_fields": self.strip_leaked_fields,
            "max_clock_skew_sec": self.max_clock_skew_sec,
            "allowed_cable_prefixes": list(self.allowed_cable_prefixes),
        }


@dataclass
class GuardedTelemetryFrame:
    frame_id: str
    span_id: str
    schema_version: str
    observed_at_utc: str
    decision_cutoff_utc: str
    sensor_status: str
    payload: dict[str, Any]
    stripped_leak_fields: list[str] = field(default_factory=list)
    cleaning_notes: list[str] = field(default_factory=list)
    rejected: bool = False
    rejection_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "span_id": self.span_id,
            "schema_version": self.schema_version,
            "observed_at_utc": self.observed_at_utc,
            "decision_cutoff_utc": self.decision_cutoff_utc,
            "sensor_status": self.sensor_status,
            "payload": dict(self.payload),
            "stripped_leak_fields": list(self.stripped_leak_fields),
            "cleaning_notes": list(self.cleaning_notes),
            "rejected": self.rejected,
            "rejection_reason": self.rejection_reason,
        }


@dataclass
class StreamGuardReport:
    decision_cutoff_utc: str
    accepted_frames: list[GuardedTelemetryFrame] = field(default_factory=list)
    rejected_frames: list[GuardedTelemetryFrame] = field(default_factory=list)
    leakage_blocked_count: int = 0
    future_window_blocked_count: int = 0
    sanitized_string_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_cutoff_utc": self.decision_cutoff_utc,
            "accepted_count": len(self.accepted_frames),
            "rejected_count": len(self.rejected_frames),
            "leakage_blocked_count": self.leakage_blocked_count,
            "future_window_blocked_count": self.future_window_blocked_count,
            "sanitized_string_count": self.sanitized_string_count,
            "accepted_frames": [item.to_dict() for item in self.accepted_frames],
            "rejected_frames": [item.to_dict() for item in self.rejected_frames],
        }
