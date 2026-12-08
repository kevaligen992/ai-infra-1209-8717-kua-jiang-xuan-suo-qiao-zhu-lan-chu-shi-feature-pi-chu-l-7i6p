from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class StrandPhase(str, Enum):
    """Per-strand (单索股) stream continuity phase machine states."""

    ONLINE = "ONLINE"
    OUTAGE = "OUTAGE"
    RECONNECT_PENDING = "RECONNECT_PENDING"
    ISOLATED = "ISOLATED"


class BoundaryAction(str, Enum):
    """System-adjudicated fallback boundary actions for an outage strand."""

    LIVE_SENSOR = "LIVE_SENSOR"
    HOLD_LAST_AND_WAIT = "HOLD_LAST_AND_WAIT"
    PEER_INTERPOLATE = "PEER_INTERPOLATE"
    TOWER_BASELINE = "TOWER_BASELINE"
    QUARANTINED = "QUARANTINED"


class AlarmState(str, Enum):
    NORMAL = "NORMAL"
    ALARM = "ALARM"
    SUPPRESSED = "SUPPRESSED"


class RecoveryGuardError(RuntimeError):
    """Base error for the cable recovery guard subsystem."""


class CheckpointCorruptionError(RecoveryGuardError):
    """Raised when a persisted stream checkpoint fails structural validation."""


class SheetIntegrityError(RecoveryGuardError):
    """Raised when a monitoring feature sheet fails hash-chain verification."""


@dataclass(frozen=True)
class ContinuityPolicy:
    """Reconnect continuity-confirmation and strand-isolation thresholds."""

    confirm_frames: int = 3
    stability_tolerance_c: float = 0.8
    reconnect_jump_c: float = 2.5
    max_reorder: int = 8
    quarantine_bad_threshold: int = 3

    def to_dict(self) -> dict[str, Any]:
        return {
            "confirm_frames": self.confirm_frames,
            "stability_tolerance_c": self.stability_tolerance_c,
            "reconnect_jump_c": self.reconnect_jump_c,
            "max_reorder": self.max_reorder,
            "quarantine_bad_threshold": self.quarantine_bad_threshold,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ContinuityPolicy":
        return cls(
            confirm_frames=int(data.get("confirm_frames", 3)),
            stability_tolerance_c=float(data.get("stability_tolerance_c", 0.8)),
            reconnect_jump_c=float(data.get("reconnect_jump_c", 2.5)),
            max_reorder=int(data.get("max_reorder", 8)),
            quarantine_bad_threshold=int(data.get("quarantine_bad_threshold", 3)),
        )


@dataclass(frozen=True)
class BoundaryPolicy:
    """Fallback-boundary adjudication knobs (grace window, alarm gating, quorum)."""

    base_grace_sec: float = 120.0
    min_grace_sec: float = 15.0
    max_grace_sec: float = 300.0
    condensation_margin_c: float = 3.0
    windward_grace_factor: float = 0.5
    leeward_grace_factor: float = 0.75
    alarm_margin_c: float = 2.0
    bridge_alarm_quorum: int = 2

    def to_dict(self) -> dict[str, Any]:
        return {
            "base_grace_sec": self.base_grace_sec,
            "min_grace_sec": self.min_grace_sec,
            "max_grace_sec": self.max_grace_sec,
            "condensation_margin_c": self.condensation_margin_c,
            "windward_grace_factor": self.windward_grace_factor,
            "leeward_grace_factor": self.leeward_grace_factor,
            "alarm_margin_c": self.alarm_margin_c,
            "bridge_alarm_quorum": self.bridge_alarm_quorum,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "BoundaryPolicy":
        return cls(
            base_grace_sec=float(data.get("base_grace_sec", 120.0)),
            min_grace_sec=float(data.get("min_grace_sec", 15.0)),
            max_grace_sec=float(data.get("max_grace_sec", 300.0)),
            condensation_margin_c=float(data.get("condensation_margin_c", 3.0)),
            windward_grace_factor=float(data.get("windward_grace_factor", 0.5)),
            leeward_grace_factor=float(data.get("leeward_grace_factor", 0.75)),
            alarm_margin_c=float(data.get("alarm_margin_c", 2.0)),
            bridge_alarm_quorum=int(data.get("bridge_alarm_quorum", 2)),
        )


@dataclass(frozen=True)
class StrandTopology:
    span_id: str
    cable: str
    tower: str
    station_m: float
    peers: tuple[str, ...]
    windward: bool = False


@dataclass
class StrandState:
    """Mutable per-strand stream cursor; serialized into checkpoints."""

    span_id: str
    phase: StrandPhase = StrandPhase.ONLINE
    expected_seq: int = 1
    last_good_payload: dict[str, float] = field(default_factory=dict)
    outage_since_utc: str | None = None
    pending_margins: list[float] = field(default_factory=list)
    consecutive_bad: int = 0
    reorder_buffer: dict[int, dict[str, Any]] = field(default_factory=dict)
    data_gap_count: int = 0
    duplicate_count: int = 0
    isolated_frame_count: int = 0
    emitted_count: int = 0
    last_boundary: str = BoundaryAction.LIVE_SENSOR.value
    reconnect_jump_detected: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "span_id": self.span_id,
            "phase": self.phase.value,
            "expected_seq": self.expected_seq,
            "last_good_payload": dict(self.last_good_payload),
            "outage_since_utc": self.outage_since_utc,
            "pending_margins": list(self.pending_margins),
            "consecutive_bad": self.consecutive_bad,
            "reorder_buffer": {str(k): v for k, v in sorted(self.reorder_buffer.items())},
            "data_gap_count": self.data_gap_count,
            "duplicate_count": self.duplicate_count,
            "isolated_frame_count": self.isolated_frame_count,
            "emitted_count": self.emitted_count,
            "last_boundary": self.last_boundary,
            "reconnect_jump_detected": self.reconnect_jump_detected,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "StrandState":
        try:
            return cls(
                span_id=str(data["span_id"]),
                phase=StrandPhase(str(data["phase"])),
                expected_seq=int(data["expected_seq"]),
                last_good_payload={k: float(v) for k, v in dict(data.get("last_good_payload", {})).items()},
                outage_since_utc=data.get("outage_since_utc"),
                pending_margins=[float(v) for v in data.get("pending_margins", [])],
                consecutive_bad=int(data.get("consecutive_bad", 0)),
                reorder_buffer={int(k): dict(v) for k, v in dict(data.get("reorder_buffer", {})).items()},
                data_gap_count=int(data.get("data_gap_count", 0)),
                duplicate_count=int(data.get("duplicate_count", 0)),
                isolated_frame_count=int(data.get("isolated_frame_count", 0)),
                emitted_count=int(data.get("emitted_count", 0)),
                last_boundary=str(data.get("last_boundary", BoundaryAction.LIVE_SENSOR.value)),
                reconnect_jump_detected=bool(data.get("reconnect_jump_detected", False)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise CheckpointCorruptionError(f"Malformed strand state in checkpoint: {exc}") from exc


@dataclass(frozen=True)
class BoundaryDecision:
    """Deterministic fallback-boundary ruling emitted by the adjudicator."""

    span_id: str
    action: BoundaryAction
    outage_elapsed_sec: float
    grace_sec: float
    wait_deadline_utc: str
    rationale: tuple[str, ...]
    confidence_weight: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "span_id": self.span_id,
            "action": self.action.value,
            "outage_elapsed_sec": round(self.outage_elapsed_sec, 3),
            "grace_sec": round(self.grace_sec, 3),
            "wait_deadline_utc": self.wait_deadline_utc,
            "rationale": list(self.rationale),
            "confidence_weight": round(self.confidence_weight, 4),
        }


@dataclass(frozen=True)
class StreamCheckpoint:
    """Power-cycle recovery snapshot: strand cursors + Welford states + sheet head."""

    checkpoint_seq: int
    config_hash: str
    emitted_rows: int
    head_row_hash: str
    strands: dict[str, dict[str, Any]]
    welford: dict[str, dict[str, Any]]
    counters: dict[str, int]
    alarm_strands: dict[str, bool]

    def to_dict(self) -> dict[str, Any]:
        return {
            "checkpoint_seq": self.checkpoint_seq,
            "config_hash": self.config_hash,
            "emitted_rows": self.emitted_rows,
            "head_row_hash": self.head_row_hash,
            "strands": self.strands,
            "welford": self.welford,
            "counters": dict(self.counters),
            "alarm_strands": dict(self.alarm_strands),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "StreamCheckpoint":
        required = (
            "checkpoint_seq",
            "config_hash",
            "emitted_rows",
            "head_row_hash",
            "strands",
            "welford",
            "counters",
            "alarm_strands",
        )
        missing = [key for key in required if key not in data]
        if missing:
            raise CheckpointCorruptionError(f"Checkpoint missing fields: {missing}")
        if not isinstance(data["strands"], dict) or not isinstance(data["welford"], dict):
            raise CheckpointCorruptionError("Checkpoint strands/welford sections must be objects")
        return cls(
            checkpoint_seq=int(data["checkpoint_seq"]),
            config_hash=str(data["config_hash"]),
            emitted_rows=int(data["emitted_rows"]),
            head_row_hash=str(data["head_row_hash"]),
            strands=dict(data["strands"]),
            welford=dict(data["welford"]),
            counters={k: int(v) for k, v in dict(data["counters"]).items()},
            alarm_strands={k: bool(v) for k, v in dict(data["alarm_strands"]).items()},
        )


@dataclass
class RecoveryReport:
    """Verifiable recovery metrics: frame-exactness, dedupe, time & memory budget."""

    checkpoint_seq: int
    replayed_frames: int
    duplicates_suppressed: int
    tail_frames_processed: int
    rows_emitted: int
    data_gaps: int
    frame_exact_match: bool
    mismatch_detail: str
    recovery_elapsed_sec: float
    baseline_elapsed_sec: float
    recovery_peak_memory_bytes: int
    baseline_peak_memory_bytes: int
    within_time_baseline: bool
    within_memory_baseline: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "checkpoint_seq": self.checkpoint_seq,
            "replayed_frames": self.replayed_frames,
            "duplicates_suppressed": self.duplicates_suppressed,
            "tail_frames_processed": self.tail_frames_processed,
            "rows_emitted": self.rows_emitted,
            "data_gaps": self.data_gaps,
            "frame_exact_match": self.frame_exact_match,
            "mismatch_detail": self.mismatch_detail,
            "recovery_elapsed_sec": round(self.recovery_elapsed_sec, 6),
            "baseline_elapsed_sec": round(self.baseline_elapsed_sec, 6),
            "recovery_peak_memory_bytes": self.recovery_peak_memory_bytes,
            "baseline_peak_memory_bytes": self.baseline_peak_memory_bytes,
            "within_time_baseline": self.within_time_baseline,
            "within_memory_baseline": self.within_memory_baseline,
        }


@dataclass
class SheetVerification:
    valid: bool
    total_rows: int
    head_row_hash: str
    broken_row_seq: int | None = None
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "total_rows": self.total_rows,
            "head_row_hash": self.head_row_hash,
            "broken_row_seq": self.broken_row_seq,
            "reason": self.reason,
        }
