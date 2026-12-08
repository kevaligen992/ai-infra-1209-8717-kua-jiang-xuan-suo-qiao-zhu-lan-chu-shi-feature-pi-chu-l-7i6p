from __future__ import annotations

from datetime import timedelta
import hashlib
import json
import math
from pathlib import Path
from typing import Any, Iterable

from ..airflow_welford_stat.service import WelfordRunningStat
from ..cable_stream_guard.service import format_utc_timestamp, parse_utc_timestamp
from ..dehum_feat_audit.service import atomic_write_json
from ..dewpoint_schema_bridge.contracts import SchemaBridgeError
from ..dewpoint_schema_bridge.service import compute_dewpoint_and_enthalpy
from .contracts import (
    AlarmState,
    BoundaryAction,
    BoundaryDecision,
    BoundaryPolicy,
    CheckpointCorruptionError,
    ContinuityPolicy,
    RecoveryGuardError,
    SheetVerification,
    StrandPhase,
    StrandState,
    StrandTopology,
    StreamCheckpoint,
)

GENESIS_ROW_HASH = "0" * 64

_BROKEN_STATUSES: frozenset[str] = frozenset(
    {"OFFLINE", "DISCONNECTED", "STALE", "NAN_GLITCH", "TIMEOUT", "FAULT"}
)

MONITORED_CHANNELS: tuple[str, ...] = (
    "dewpoint_margin_c",
    "anhydrous_enthalpy_kj",
    "baffle_pressure_pa",
    "supply_airflow_m3h",
)

_MARGIN_RANGE: tuple[float, float] = (-15.0, 45.0)


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _is_finite_number(val: Any) -> bool:
    if val is None or isinstance(val, bool):
        return False
    try:
        return math.isfinite(float(val))
    except (TypeError, ValueError):
        return False


def compute_row_hash(prev_hash: str, row_body: dict[str, Any]) -> str:
    return hashlib.sha256(f"{prev_hash}|{_canonical_json(row_body)}".encode("utf-8")).hexdigest()


class CableRecoveryGuardService:
    """Deterministic per-strand stream guard for thunderstorm outages and pylon power-cycle recovery.

    Responsibilities:
      * Reconnect continuity confirmation (先确认连续再预警): alarm gating until K stable frames.
      * System-adjudicated fallback boundary (兜底边界裁定): bounded wait -> windward-aware peer
        interpolation -> tower seasonal baseline.
      * Power-cycle recovery (掉电续算): checkpoint/restore with (span_id, seq) dedupe cursors so the
        recomputed stream is frame-exact against the uninterrupted run — no resend, no misalignment.
      * Per-strand quarantine (单索股隔离): corrupt data isolates only the offending strand.
      * Verifiable monitoring feature sheet (可核对监测特征单): SHA-256 row hash chain + sheet digest.
    """

    def __init__(
        self,
        topology: dict[str, StrandTopology],
        tower_baselines: dict[str, dict[str, dict[str, float]]],
        season_bucket: str = "SUMMER_PLUM",
        continuity_policy: ContinuityPolicy | None = None,
        boundary_policy: BoundaryPolicy | None = None,
        config_hash: str = "recovery-guard-default",
    ) -> None:
        if not topology:
            raise RecoveryGuardError("Recovery guard requires a non-empty span topology")
        self._topology = dict(topology)
        self._baselines = tower_baselines
        self._season_bucket = season_bucket
        self._continuity_policy = continuity_policy or ContinuityPolicy()
        self._boundary_policy = boundary_policy or BoundaryPolicy()
        self._config_hash = config_hash
        self._strands: dict[str, StrandState] = {
            span_id: StrandState(span_id=span_id) for span_id in self._topology
        }
        self._welford: dict[str, WelfordRunningStat] = {
            ch: WelfordRunningStat(metric_name=ch) for ch in MONITORED_CHANNELS
        }
        self._rows: list[dict[str, Any]] = []
        self._emitted_rows = 0
        self._head_row_hash = GENESIS_ROW_HASH
        self._checkpoint_seq = 0
        self._alarm_strands: dict[str, bool] = {span_id: False for span_id in self._topology}
        self._bridge_alarm_ever_active = False
        self._counters: dict[str, int] = {
            "frames_ingested": 0,
            "frames_processed": 0,
            "duplicates_suppressed": 0,
            "data_gaps": 0,
            "isolated_frames": 0,
            "bridge_alarm_ever_active": 0,
        }

    # ------------------------------------------------------------------ introspection

    @property
    def counters(self) -> dict[str, int]:
        return dict(self._counters)

    @property
    def rows(self) -> list[dict[str, Any]]:
        return list(self._rows)

    @property
    def head_row_hash(self) -> str:
        return self._head_row_hash

    def strand_phase(self, span_id: str) -> StrandPhase:
        return self._strands[span_id].phase

    # ------------------------------------------------------------------ frame helpers

    def _extract_payload4(self, frame: dict[str, Any]) -> dict[str, float] | None:
        payload = frame.get("payload")
        if not isinstance(payload, dict):
            payload = frame
        schema_ver = str(frame.get("schema_version", "v2")).strip().lower()
        if schema_ver == "v1":
            rh = payload.get("rh_pct")
            tc = payload.get("cable_temp_c")
            if not (_is_finite_number(rh) and _is_finite_number(tc)):
                return None
            try:
                _, margin, enthalpy = compute_dewpoint_and_enthalpy(float(tc), float(rh))
            except (SchemaBridgeError, ValueError, TypeError, ArithmeticError):
                return None
        else:
            margin_val = payload.get("dewpoint_margin_c")
            if not _is_finite_number(margin_val):
                return None
            margin = float(margin_val)
            ent_val = payload.get("anhydrous_enthalpy_kj")
            enthalpy = float(ent_val) if _is_finite_number(ent_val) else None
        if not (_MARGIN_RANGE[0] <= margin <= _MARGIN_RANGE[1]):
            return None
        out: dict[str, float] = {"dewpoint_margin_c": margin}
        if enthalpy is not None and math.isfinite(enthalpy):
            out["anhydrous_enthalpy_kj"] = enthalpy
        for ch in ("baffle_pressure_pa", "supply_airflow_m3h"):
            val = payload.get(ch)
            if _is_finite_number(val):
                out[ch] = float(val)
        return out

    # ------------------------------------------------------------------ boundary adjudication

    def _healthy_peers(self, span_id: str) -> list[str]:
        topo = self._topology[span_id]
        candidates: list[tuple[float, str]] = []
        for peer_id in topo.peers:
            peer_state = self._strands.get(peer_id)
            peer_topo = self._topology.get(peer_id)
            if peer_state is None or peer_topo is None:
                continue
            if peer_state.phase != StrandPhase.ONLINE or not peer_state.last_good_payload:
                continue
            dist = abs(topo.station_m - peer_topo.station_m)
            candidates.append((dist, peer_id))
        candidates.sort()
        return [peer_id for _, peer_id in candidates]

    def _select_peers(self, span_id: str) -> tuple[list[str], list[str]]:
        peers = self._healthy_peers(span_id)
        rationale: list[str] = []
        if self._topology[span_id].windward:
            windward_peers = [p for p in peers if self._topology[p].windward]
            if windward_peers:
                rationale.append("windward_peer_preserved")
                return windward_peers, rationale
            if peers:
                rationale.append("no_windward_peer_available")
        return peers, rationale

    def adjudicate_boundary(self, span_id: str, now_utc: str) -> BoundaryDecision:
        """Deterministic fallback-boundary ruling: bounded wait, never blind tower mean, never deadlock."""
        if span_id not in self._topology:
            raise RecoveryGuardError(f"Unknown span_id for boundary adjudication: {span_id!r}")
        strand = self._strands[span_id]
        topo = self._topology[span_id]
        policy = self._boundary_policy
        now_dt = parse_utc_timestamp(now_utc)

        elapsed = 0.0
        if strand.outage_since_utc:
            elapsed = max(0.0, (now_dt - parse_utc_timestamp(strand.outage_since_utc)).total_seconds())

        grace = policy.base_grace_sec
        rationale: list[str] = []
        last_margin = strand.last_good_payload.get("dewpoint_margin_c")
        if last_margin is not None and last_margin <= policy.condensation_margin_c:
            factor = policy.windward_grace_factor if topo.windward else policy.leeward_grace_factor
            grace *= factor
            rationale.append(
                f"condensation_risk:last_margin={round(last_margin, 3)}<={policy.condensation_margin_c}"
            )
        if topo.windward:
            rationale.append("windward_span")
        grace = min(max(grace, policy.min_grace_sec), policy.max_grace_sec)
        rationale.append(f"grace_window:{round(grace, 1)}s")
        if strand.outage_since_utc:
            deadline = format_utc_timestamp(parse_utc_timestamp(strand.outage_since_utc) + timedelta(seconds=grace))
        else:
            deadline = format_utc_timestamp(now_dt)

        if elapsed < grace and strand.last_good_payload:
            rationale.append("within_grace_window")
            confidence = max(0.4, 1.0 - 0.5 * (elapsed / grace)) if grace > 0 else 0.4
            return BoundaryDecision(
                span_id=span_id,
                action=BoundaryAction.HOLD_LAST_AND_WAIT,
                outage_elapsed_sec=elapsed,
                grace_sec=grace,
                wait_deadline_utc=deadline,
                rationale=tuple(rationale),
                confidence_weight=confidence,
            )

        rationale.append("grace_window_exceeded" if strand.last_good_payload else "no_last_good_value")
        peers, peer_rationale = self._select_peers(span_id)
        rationale.extend(peer_rationale)
        if peers:
            rationale.append(f"peer_interp:{'+'.join(peers)}")
            return BoundaryDecision(
                span_id=span_id,
                action=BoundaryAction.PEER_INTERPOLATE,
                outage_elapsed_sec=elapsed,
                grace_sec=grace,
                wait_deadline_utc=deadline,
                rationale=tuple(rationale),
                confidence_weight=0.82,
            )
        rationale.append("no_healthy_peers")
        return BoundaryDecision(
            span_id=span_id,
            action=BoundaryAction.TOWER_BASELINE,
            outage_elapsed_sec=elapsed,
            grace_sec=grace,
            wait_deadline_utc=deadline,
            rationale=tuple(rationale),
            confidence_weight=0.58,
        )

    def _resolve_outage_payload(
        self, strand: StrandState, action: BoundaryAction
    ) -> tuple[dict[str, float], str]:
        span_id = strand.span_id
        if action == BoundaryAction.HOLD_LAST_AND_WAIT and strand.last_good_payload:
            return dict(strand.last_good_payload), f"hold_last:{span_id}"
        if action == BoundaryAction.PEER_INTERPOLATE:
            peers, _ = self._select_peers(span_id)
            if peers:
                topo = self._topology[span_id]
                weights: dict[str, float] = {}
                for peer_id in peers:
                    dist = abs(topo.station_m - self._topology[peer_id].station_m)
                    weights[peer_id] = 1.0 / max(dist, 1.0)
                resolved: dict[str, float] = {}
                for ch in MONITORED_CHANNELS:
                    weighted = [
                        (weights[p], self._strands[p].last_good_payload[ch])
                        for p in peers
                        if ch in self._strands[p].last_good_payload
                    ]
                    if weighted:
                        w_sum = sum(w for w, _ in weighted)
                        resolved[ch] = round(sum(w * v for w, v in weighted) / w_sum, 6)
                if "dewpoint_margin_c" in resolved:
                    return resolved, f"peer_interp:{'+'.join(peers)}"
        topo = self._topology[span_id]
        tower_map = self._baselines.get(topo.tower) or next(iter(self._baselines.values()), {})
        bucket = tower_map.get(self._season_bucket) or next(iter(tower_map.values()), {})
        resolved = {ch: float(bucket[ch]) for ch in MONITORED_CHANNELS if ch in bucket}
        return resolved, f"tower_baseline:{topo.tower}:{self._season_bucket}"

    # ------------------------------------------------------------------ row emission

    def _emit_row(
        self,
        strand: StrandState,
        frame: dict[str, Any],
        seq: int,
        ts_iso: str,
        payload4: dict[str, float],
        boundary: BoundaryAction,
        provenance: str,
        alarm: AlarmState,
        suppress_reason: str,
        confidence: float,
    ) -> dict[str, Any]:
        margin = payload4.get("dewpoint_margin_c")
        for ch in MONITORED_CHANNELS:
            val = payload4.get(ch)
            if val is not None and math.isfinite(val):
                self._welford[ch].update(val)
        z_margin: float | None = None
        if margin is not None:
            z_margin = self._welford["dewpoint_margin_c"].standardize(margin).z_score

        self._alarm_strands[strand.span_id] = alarm == AlarmState.ALARM
        confirmed = sum(1 for active in self._alarm_strands.values() if active)
        bridge_active = confirmed >= self._boundary_policy.bridge_alarm_quorum
        if bridge_active:
            self._bridge_alarm_ever_active = True
            self._counters["bridge_alarm_ever_active"] = 1

        self._emitted_rows += 1
        strand.emitted_count += 1
        strand.last_boundary = boundary.value
        row: dict[str, Any] = {
            "row_seq": self._emitted_rows,
            "frame_id": str(frame.get("frame_id", "")),
            "span_id": strand.span_id,
            "frame_seq": seq,
            "observed_at_utc": ts_iso,
            "strand_phase": strand.phase.value,
            "boundary_action": boundary.value,
            "provenance_source": provenance,
            "confidence_weight": round(confidence, 4),
            "dewpoint_margin_c": round(margin, 6) if margin is not None else None,
            "z_margin": round(z_margin, 6) if z_margin is not None else None,
            "alarm_state": alarm.value,
            "alarm_suppressed": alarm == AlarmState.SUPPRESSED,
            "suppress_reason": suppress_reason,
            "reconnect_jump_detected": strand.reconnect_jump_detected,
            "confirmed_alarm_strands": confirmed,
            "bridge_alarm_active": bridge_active,
        }
        row["row_hash"] = compute_row_hash(self._head_row_hash, row)
        self._head_row_hash = row["row_hash"]
        self._rows.append(row)
        return row

    # ------------------------------------------------------------------ phase machine

    def _process_frame(self, strand: StrandState, frame: dict[str, Any], seq: int) -> dict[str, Any] | None:
        self._counters["frames_processed"] += 1
        ts_iso = format_utc_timestamp(parse_utc_timestamp(frame.get("observed_at_utc")))
        status = str(frame.get("sensor_status", "ONLINE")).strip().upper()

        if status in _BROKEN_STATUSES:
            if strand.phase != StrandPhase.OUTAGE:
                strand.phase = StrandPhase.OUTAGE
                strand.outage_since_utc = ts_iso
                strand.pending_margins = []
            decision = self.adjudicate_boundary(strand.span_id, ts_iso)
            resolved, provenance = self._resolve_outage_payload(strand, decision.action)
            return self._emit_row(
                strand=strand,
                frame=frame,
                seq=seq,
                ts_iso=ts_iso,
                payload4=resolved,
                boundary=decision.action,
                provenance=provenance,
                alarm=AlarmState.SUPPRESSED,
                suppress_reason="OUTAGE_FALLBACK",
                confidence=decision.confidence_weight,
            )

        payload4 = self._extract_payload4(frame)
        if payload4 is None:
            strand.consecutive_bad += 1
            strand.isolated_frame_count += 1
            self._counters["isolated_frames"] += 1
            if strand.consecutive_bad >= self._continuity_policy.quarantine_bad_threshold:
                if strand.phase != StrandPhase.ISOLATED:
                    strand.phase = StrandPhase.ISOLATED
                self._alarm_strands[strand.span_id] = False
            return None

        if strand.phase in (StrandPhase.OUTAGE, StrandPhase.ISOLATED):
            strand.phase = StrandPhase.RECONNECT_PENDING
            strand.pending_margins = []
            last_margin = strand.last_good_payload.get("dewpoint_margin_c")
            if last_margin is not None and abs(payload4["dewpoint_margin_c"] - last_margin) > (
                self._continuity_policy.reconnect_jump_c
            ):
                strand.reconnect_jump_detected = True

        if strand.phase == StrandPhase.RECONNECT_PENDING:
            margin = payload4["dewpoint_margin_c"]
            if strand.pending_margins and abs(margin - strand.pending_margins[-1]) > (
                self._continuity_policy.stability_tolerance_c
            ):
                strand.pending_margins = [margin]
            else:
                strand.pending_margins.append(margin)
            if len(strand.pending_margins) >= self._continuity_policy.confirm_frames:
                strand.phase = StrandPhase.ONLINE
                strand.outage_since_utc = None
                strand.last_good_payload = dict(payload4)
                strand.reconnect_jump_detected = False
        else:
            strand.last_good_payload = dict(payload4)
        strand.consecutive_bad = 0

        margin = payload4["dewpoint_margin_c"]
        if margin <= self._boundary_policy.alarm_margin_c:
            if strand.phase == StrandPhase.ONLINE:
                alarm, reason = AlarmState.ALARM, ""
            else:
                alarm, reason = AlarmState.SUPPRESSED, "PENDING_CONFIRMATION"
        else:
            alarm, reason = AlarmState.NORMAL, ""
        return self._emit_row(
            strand=strand,
            frame=frame,
            seq=seq,
            ts_iso=ts_iso,
            payload4=payload4,
            boundary=BoundaryAction.LIVE_SENSOR,
            provenance=f"sensor:{strand.span_id}",
            alarm=alarm,
            suppress_reason=reason,
            confidence=1.0,
        )

    # ------------------------------------------------------------------ ingestion & ordering

    def ingest(self, frame: dict[str, Any]) -> list[dict[str, Any]]:
        self._counters["frames_ingested"] += 1
        span_id = str(frame.get("span_id", ""))
        if span_id not in self._topology:
            raise RecoveryGuardError(f"Unknown span_id rejected by recovery guard: {span_id!r}")
        try:
            seq = int(frame["seq"])
        except (KeyError, TypeError, ValueError) as exc:
            raise RecoveryGuardError(f"Frame missing monotonic seq: {frame.get('frame_id')!r}") from exc
        strand = self._strands[span_id]

        if seq < strand.expected_seq:
            strand.duplicate_count += 1
            self._counters["duplicates_suppressed"] += 1
            return []

        strand.reorder_buffer[seq] = frame
        rows: list[dict[str, Any]] = []
        while len(strand.reorder_buffer) > self._continuity_policy.max_reorder:
            row = self._force_lowest_buffered(strand)
            if row is not None:
                rows.append(row)
        rows.extend(self._drain_contiguous(strand))
        return rows

    def _force_lowest_buffered(self, strand: StrandState) -> dict[str, Any] | None:
        lowest = min(strand.reorder_buffer)
        gap = lowest - strand.expected_seq
        if gap > 0:
            strand.data_gap_count += gap
            self._counters["data_gaps"] += gap
            strand.expected_seq = lowest
        frame = strand.reorder_buffer.pop(lowest)
        row = self._process_frame(strand, frame, lowest)
        strand.expected_seq += 1
        return row

    def _drain_contiguous(self, strand: StrandState) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        while strand.expected_seq in strand.reorder_buffer:
            frame = strand.reorder_buffer.pop(strand.expected_seq)
            row = self._process_frame(strand, frame, strand.expected_seq)
            strand.expected_seq += 1
            if row is not None:
                rows.append(row)
        return rows

    def flush(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for span_id in sorted(self._strands):
            strand = self._strands[span_id]
            while strand.reorder_buffer:
                row = self._force_lowest_buffered(strand)
                if row is not None:
                    rows.append(row)
        return rows

    def ingest_stream(self, frames: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for frame in frames:
            rows.extend(self.ingest(frame))
        rows.extend(self.flush())
        return rows

    # ------------------------------------------------------------------ checkpoint & restore

    def take_checkpoint(self) -> StreamCheckpoint:
        self._checkpoint_seq += 1
        return StreamCheckpoint(
            checkpoint_seq=self._checkpoint_seq,
            config_hash=self._config_hash,
            emitted_rows=self._emitted_rows,
            head_row_hash=self._head_row_hash,
            strands={sid: st.to_dict() for sid, st in sorted(self._strands.items())},
            welford={
                ch: {
                    "count": acc.count,
                    "mean": acc.mean,
                    "m2": acc.m2,
                    "min_val": acc.min_val,
                    "max_val": acc.max_val,
                }
                for ch, acc in sorted(self._welford.items())
            },
            counters=dict(self._counters),
            alarm_strands=dict(self._alarm_strands),
        )

    def restore_checkpoint(self, checkpoint: StreamCheckpoint) -> None:
        if checkpoint.config_hash != self._config_hash:
            raise CheckpointCorruptionError(
                f"Checkpoint config_hash {checkpoint.config_hash!r} does not match active "
                f"{self._config_hash!r}; cannot guarantee frame-exact recovery"
            )
        self._strands = {
            sid: StrandState.from_dict(data) for sid, data in checkpoint.strands.items()
        }
        for sid in self._topology:
            self._strands.setdefault(sid, StrandState(span_id=sid))
        welford: dict[str, WelfordRunningStat] = {}
        for ch in MONITORED_CHANNELS:
            acc = WelfordRunningStat(metric_name=ch)
            state = checkpoint.welford.get(ch)
            if state is not None:
                acc.count = int(state["count"])
                acc.mean = float(state["mean"])
                acc.m2 = float(state["m2"])
                acc.min_val = state["min_val"]
                acc.max_val = state["max_val"]
            welford[ch] = acc
        self._welford = welford
        self._emitted_rows = checkpoint.emitted_rows
        self._head_row_hash = checkpoint.head_row_hash
        self._counters = dict(checkpoint.counters)
        self._alarm_strands = dict(checkpoint.alarm_strands)
        for sid in self._topology:
            self._alarm_strands.setdefault(sid, False)
        self._checkpoint_seq = checkpoint.checkpoint_seq
        self._rows = []
        self._bridge_alarm_ever_active = bool(self._counters.get("bridge_alarm_ever_active", 0))

    def export_checkpoint(self, target_path: str | Path) -> Path:
        checkpoint = self.take_checkpoint()
        payload = checkpoint.to_dict()
        payload["checkpoint_digest"] = hashlib.sha256(
            _canonical_json(payload).encode("utf-8")
        ).hexdigest()
        return atomic_write_json(target_path, payload)

    # ------------------------------------------------------------------ monitoring feature sheet

    def build_sheet(
        self,
        prior_rows: list[dict[str, Any]] | None = None,
        sheet_id: str | None = None,
    ) -> dict[str, Any]:
        rows = list(prior_rows or []) + list(self._rows)
        generated_at = max((str(r["observed_at_utc"]) for r in rows), default="")
        alarm_rows = sum(1 for r in rows if r.get("alarm_state") == AlarmState.ALARM.value)
        suppressed_rows = sum(1 for r in rows if r.get("alarm_state") == AlarmState.SUPPRESSED.value)
        strand_summary = {
            sid: {
                "phase": st.phase.value,
                "emitted_count": st.emitted_count,
                "data_gap_count": st.data_gap_count,
                "isolated_frame_count": st.isolated_frame_count,
                "last_boundary": st.last_boundary,
                "reconnect_jump_detected": st.reconnect_jump_detected,
            }
            for sid, st in sorted(self._strands.items())
        }
        isolated_strands = sorted(
            sid for sid, st in self._strands.items() if st.isolated_frame_count > 0
        )
        policies = {
            "continuity_policy": self._continuity_policy.to_dict(),
            "boundary_policy": self._boundary_policy.to_dict(),
        }
        resolved_sheet_id = sheet_id or f"DEHUM-SHEET-{self._head_row_hash[:12].upper()}"
        digest_body = {
            "sheet_type": "bridge_dehum_monitoring_feature_sheet",
            "sheet_id": resolved_sheet_id,
            "config_hash": self._config_hash,
            "season_bucket": self._season_bucket,
            "generated_at_utc": generated_at,
            "policies": policies,
            "strand_summary": strand_summary,
            "total_rows": len(rows),
            "alarm_rows": alarm_rows,
            "suppressed_rows": suppressed_rows,
            "isolated_strands": isolated_strands,
            "bridge_alarm_ever_active": self._bridge_alarm_ever_active,
            "head_row_hash": self._head_row_hash,
        }
        sheet_digest = hashlib.sha256(_canonical_json(digest_body).encode("utf-8")).hexdigest()
        return {
            "sheet_type": digest_body["sheet_type"],
            "sheet_id": resolved_sheet_id,
            "config_hash": self._config_hash,
            "season_bucket": self._season_bucket,
            "generated_at_utc": generated_at,
            "policies": policies,
            "rows": rows,
            "strand_summary": strand_summary,
            "footer": {
                "total_rows": len(rows),
                "alarm_rows": alarm_rows,
                "suppressed_rows": suppressed_rows,
                "isolated_strands": isolated_strands,
                "bridge_alarm_ever_active": self._bridge_alarm_ever_active,
                "head_row_hash": self._head_row_hash,
                "sheet_digest": sheet_digest,
            },
        }

    def export_sheet(
        self,
        target_path: str | Path,
        prior_rows: list[dict[str, Any]] | None = None,
        sheet_id: str | None = None,
    ) -> Path:
        return atomic_write_json(target_path, self.build_sheet(prior_rows=prior_rows, sheet_id=sheet_id))

    @staticmethod
    def verify_sheet(payload: dict[str, Any]) -> SheetVerification:
        rows = payload.get("rows")
        if not isinstance(rows, list):
            return SheetVerification(False, 0, GENESIS_ROW_HASH, reason="sheet rows missing or not a list")
        prev_hash = GENESIS_ROW_HASH
        last_seq_by_span: dict[str, int] = {}
        for expected_seq, row in enumerate(rows, start=1):
            if not isinstance(row, dict):
                return SheetVerification(False, len(rows), prev_hash, broken_row_seq=expected_seq, reason="row is not an object")
            if row.get("row_seq") != expected_seq:
                return SheetVerification(
                    False, len(rows), prev_hash,
                    broken_row_seq=expected_seq,
                    reason=f"row_seq misalignment: expected {expected_seq}, got {row.get('row_seq')}",
                )
            body = {k: v for k, v in row.items() if k != "row_hash"}
            recomputed = compute_row_hash(prev_hash, body)
            if recomputed != row.get("row_hash"):
                return SheetVerification(
                    False, len(rows), prev_hash,
                    broken_row_seq=expected_seq,
                    reason="row_hash mismatch: tamper, resend or reorder detected",
                )
            span_id = str(row.get("span_id", ""))
            frame_seq = row.get("frame_seq")
            last_frame_seq = last_seq_by_span.get(span_id)
            if last_frame_seq is not None and isinstance(frame_seq, int) and frame_seq <= last_frame_seq:
                return SheetVerification(
                    False, len(rows), prev_hash,
                    broken_row_seq=expected_seq,
                    reason=f"frame_seq misalignment/resend on {span_id}: {frame_seq} after {last_frame_seq}",
                )
            if isinstance(frame_seq, int):
                last_seq_by_span[span_id] = frame_seq
            prev_hash = str(row["row_hash"])

        footer = payload.get("footer", {})
        if footer.get("head_row_hash") != prev_hash:
            return SheetVerification(False, len(rows), prev_hash, reason="footer head_row_hash mismatch")
        alarm_rows = sum(1 for r in rows if r.get("alarm_state") == AlarmState.ALARM.value)
        suppressed_rows = sum(1 for r in rows if r.get("alarm_state") == AlarmState.SUPPRESSED.value)
        if footer.get("total_rows") != len(rows):
            return SheetVerification(False, len(rows), prev_hash, reason="footer total_rows mismatch")
        if footer.get("alarm_rows") != alarm_rows:
            return SheetVerification(False, len(rows), prev_hash, reason="footer alarm_rows mismatch")
        if footer.get("suppressed_rows") != suppressed_rows:
            return SheetVerification(False, len(rows), prev_hash, reason="footer suppressed_rows mismatch")

        digest_body = {
            "sheet_type": payload.get("sheet_type"),
            "sheet_id": payload.get("sheet_id"),
            "config_hash": payload.get("config_hash"),
            "season_bucket": payload.get("season_bucket"),
            "generated_at_utc": payload.get("generated_at_utc"),
            "policies": payload.get("policies"),
            "strand_summary": payload.get("strand_summary"),
            "total_rows": footer.get("total_rows"),
            "alarm_rows": footer.get("alarm_rows"),
            "suppressed_rows": footer.get("suppressed_rows"),
            "isolated_strands": footer.get("isolated_strands"),
            "bridge_alarm_ever_active": footer.get("bridge_alarm_ever_active"),
            "head_row_hash": footer.get("head_row_hash"),
        }
        recomputed_digest = hashlib.sha256(_canonical_json(digest_body).encode("utf-8")).hexdigest()
        if recomputed_digest != footer.get("sheet_digest"):
            return SheetVerification(False, len(rows), prev_hash, reason="sheet_digest mismatch")
        return SheetVerification(True, len(rows), prev_hash)

    @staticmethod
    def verify_sheet_file(path: str | Path) -> SheetVerification:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        return CableRecoveryGuardService.verify_sheet(payload)
