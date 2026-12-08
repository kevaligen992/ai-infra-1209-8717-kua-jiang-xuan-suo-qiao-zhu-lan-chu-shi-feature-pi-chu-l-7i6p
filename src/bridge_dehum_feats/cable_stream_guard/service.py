from __future__ import annotations

from datetime import datetime, timezone
import re
import unicodedata
from typing import Any, Iterable

from .contracts import (
    FUTURE_LEAK_EXACT_KEYS,
    FUTURE_LEAK_PREFIXES,
    GuardedTelemetryFrame,
    SpanIdentityError,
    StreamGuardPolicy,
    StreamGuardReport,
    TelemetryTimestampError,
)

_ZERO_WIDTH_RE = re.compile(r"[\ufeff\u200b-\u200f\u202a-\u202e\u2060\ufe0e\ufe0f]")
_SPAN_ID_RE = re.compile(r"^MC-(NORTH|SOUTH)-(S|M)\d{2}$")
_DASH_MAP = str.maketrans({"\u2212": "-", "\u2013": "-", "\u2014": "-", "\uff0d": "-"})


def _is_emoji_or_symbol_noise(ch: str) -> bool:
    code = ord(ch)
    if 0x1F000 <= code <= 0x1FAFF:
        return True
    if 0x2600 <= code <= 0x27BF:
        return True
    cat = unicodedata.category(ch)
    return cat == "So" and code > 127


def clean_telemetry_text(raw: Any) -> tuple[str, bool]:
    """Normalize NFKC text and strip BOM, zero-width marks, and symbol/emoji noise."""
    if raw is None:
        return "", False
    original = str(raw)
    step = original.replace("\ufeff", "")
    step = _ZERO_WIDTH_RE.sub("", step)
    step = unicodedata.normalize("NFKC", step).translate(_DASH_MAP)
    filtered = "".join(ch for ch in step if not _is_emoji_or_symbol_noise(ch))
    cleaned = " ".join(filtered.strip().split())
    return cleaned, (cleaned != original)


def parse_utc_timestamp(ts_value: Any) -> datetime:
    """Parse an ISO-8601 timestamp string and enforce explicit timezone presence."""
    cleaned, _ = clean_telemetry_text(ts_value)
    if not cleaned:
        raise TelemetryTimestampError("Empty timestamp string")
    if cleaned.endswith("Z") or cleaned.endswith("z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise TelemetryTimestampError(f"Invalid ISO-8601 timestamp: {ts_value!r}") from exc
    if parsed.tzinfo is None:
        raise TelemetryTimestampError(f"Naive timestamp without UTC offset is rejected: {ts_value!r}")
    return parsed.astimezone(timezone.utc)


def format_utc_timestamp(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_span_id(raw_span_id: Any, allowed_prefixes: tuple[str, ...] = ("MC-NORTH-", "MC-SOUTH-")) -> tuple[str, bool]:
    cleaned, modified = clean_telemetry_text(raw_span_id)
    upper_id = cleaned.upper()
    if upper_id != cleaned:
        modified = True
    if not _SPAN_ID_RE.match(upper_id):
        raise SpanIdentityError(f"Invalid suspension-bridge span_id: {raw_span_id!r}")
    if allowed_prefixes and not upper_id.startswith(allowed_prefixes):
        raise SpanIdentityError(f"Span_id {upper_id!r} outside allowed main cables {allowed_prefixes}")
    return upper_id, modified


def is_leaked_future_key(field_name: str) -> bool:
    lowered = field_name.strip().lower()
    if lowered in FUTURE_LEAK_EXACT_KEYS:
        return True
    return any(lowered.startswith(prefix) for prefix in FUTURE_LEAK_PREFIXES)


class CableStreamGuardService:
    """Point-in-time feature stream guard for main-cable dehumidification telemetry."""

    def __init__(self, policy: StreamGuardPolicy | None = None) -> None:
        self.policy = policy or StreamGuardPolicy()

    def inspect_frame(
        self,
        raw_frame: dict[str, Any],
        decision_cutoff_utc: str,
    ) -> tuple[GuardedTelemetryFrame, dict[str, int]]:
        stats = {"sanitized": 0, "leaked": 0, "future_blocked": 0}
        cutoff_dt = parse_utc_timestamp(decision_cutoff_utc)
        cutoff_iso = format_utc_timestamp(cutoff_dt)

        frame_id, fid_mod = clean_telemetry_text(raw_frame.get("frame_id", "UNKNOWN-FRAME"))
        if fid_mod:
            stats["sanitized"] += 1

        notes: list[str] = []
        if fid_mod:
            notes.append("normalized_frame_id")

        try:
            span_id, span_mod = normalize_span_id(
                raw_frame.get("span_id", ""),
                self.policy.allowed_cable_prefixes,
            )
            if span_mod:
                stats["sanitized"] += 1
                notes.append("normalized_span_id")
        except SpanIdentityError as exc:
            rejected = GuardedTelemetryFrame(
                frame_id=frame_id or "UNKNOWN-FRAME",
                span_id=str(raw_frame.get("span_id", "")),
                schema_version=str(raw_frame.get("schema_version", "v1")),
                observed_at_utc=str(raw_frame.get("observed_at_utc", "")),
                decision_cutoff_utc=cutoff_iso,
                sensor_status="INVALID_SPAN",
                payload={},
                cleaning_notes=notes,
                rejected=True,
                rejection_reason=str(exc),
            )
            return rejected, stats

        try:
            obs_dt = parse_utc_timestamp(raw_frame.get("observed_at_utc"))
            obs_iso = format_utc_timestamp(obs_dt)
        except TelemetryTimestampError as exc:
            rejected = GuardedTelemetryFrame(
                frame_id=frame_id,
                span_id=span_id,
                schema_version=str(raw_frame.get("schema_version", "v1")),
                observed_at_utc=str(raw_frame.get("observed_at_utc", "")),
                decision_cutoff_utc=cutoff_iso,
                sensor_status="INVALID_TIMESTAMP",
                payload={},
                cleaning_notes=notes,
                rejected=True,
                rejection_reason=str(exc),
            )
            return rejected, stats

        delta_sec = (obs_dt - cutoff_dt).total_seconds()
        if delta_sec > self.policy.max_clock_skew_sec and self.policy.strict_future_reject:
            stats["future_blocked"] += 1
            rejected = GuardedTelemetryFrame(
                frame_id=frame_id,
                span_id=span_id,
                schema_version=str(raw_frame.get("schema_version", "v1")),
                observed_at_utc=obs_iso,
                decision_cutoff_utc=cutoff_iso,
                sensor_status="FUTURE_WINDOW_LEAK",
                payload={},
                cleaning_notes=notes,
                rejected=True,
                rejection_reason=(
                    f"observed_at_utc {obs_iso} exceeds decision_cutoff_utc {cutoff_iso} "
                    f"by {delta_sec:.1f}s"
                ),
            )
            return rejected, stats

        schema_ver, sv_mod = clean_telemetry_text(raw_frame.get("schema_version", "v1"))
        schema_ver = schema_ver.lower() or "v1"
        if sv_mod:
            stats["sanitized"] += 1

        sensor_status, st_mod = clean_telemetry_text(raw_frame.get("sensor_status", "ONLINE"))
        sensor_status = sensor_status.upper() or "ONLINE"
        if st_mod:
            stats["sanitized"] += 1

        sanitized_payload: dict[str, Any] = {}
        stripped_keys: list[str] = []
        for raw_key, value in raw_frame.items():
            clean_key, key_mod = clean_telemetry_text(raw_key)
            if key_mod:
                stats["sanitized"] += 1
            if clean_key in {"frame_id", "span_id", "schema_version", "observed_at_utc", "sensor_status"}:
                continue
            if is_leaked_future_key(clean_key):
                stripped_keys.append(clean_key)
                stats["leaked"] += 1
                continue
            if isinstance(value, str):
                clean_val, val_mod = clean_telemetry_text(value)
                if val_mod:
                    stats["sanitized"] += 1
                sanitized_payload[clean_key] = clean_val
            else:
                sanitized_payload[clean_key] = value

        if stripped_keys:
            notes.append(f"stripped_future_fields:{','.join(sorted(stripped_keys))}")

        if stripped_keys and self.policy.reject_on_leak_field:
            rejected = GuardedTelemetryFrame(
                frame_id=frame_id,
                span_id=span_id,
                schema_version=schema_ver,
                observed_at_utc=obs_iso,
                decision_cutoff_utc=cutoff_iso,
                sensor_status="LEAK_FIELD_REJECTED",
                payload={},
                stripped_leak_fields=sorted(stripped_keys),
                cleaning_notes=notes,
                rejected=True,
                rejection_reason=f"Detected prohibited future fields: {sorted(stripped_keys)}",
            )
            return rejected, stats

        accepted = GuardedTelemetryFrame(
            frame_id=frame_id,
            span_id=span_id,
            schema_version=schema_ver,
            observed_at_utc=obs_iso,
            decision_cutoff_utc=cutoff_iso,
            sensor_status=sensor_status,
            payload=sanitized_payload,
            stripped_leak_fields=sorted(stripped_keys),
            cleaning_notes=notes,
            rejected=False,
            rejection_reason="",
        )
        return accepted, stats

    def guard_batch(
        self,
        raw_frames: Iterable[dict[str, Any]],
        decision_cutoff_utc: str,
    ) -> StreamGuardReport:
        cutoff_dt = parse_utc_timestamp(decision_cutoff_utc)
        report = StreamGuardReport(decision_cutoff_utc=format_utc_timestamp(cutoff_dt))
        for raw_frame in raw_frames:
            frame, stats = self.inspect_frame(raw_frame, decision_cutoff_utc)
            report.sanitized_string_count += stats["sanitized"]
            report.leakage_blocked_count += stats["leaked"]
            report.future_window_blocked_count += stats["future_blocked"]
            if frame.rejected:
                report.rejected_frames.append(frame)
            else:
                report.accepted_frames.append(frame)
        return report
