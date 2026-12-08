from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
from typing import Any

from .contracts import (
    AuditChainError,
    AuditChainVerification,
    AuditEntry,
    AuditLedgerCacheState,
    GENESIS_HASH,
)


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compute_entry_hash(
    seq: int,
    recorded_at_utc: str,
    event_type: str,
    config_hash: str,
    span_id: str,
    fallback_tier: str,
    payload_digest: str,
    details: dict[str, Any],
    prev_hash: str,
) -> str:
    body = _canonical_json(
        {
            "seq": seq,
            "recorded_at_utc": recorded_at_utc,
            "event_type": event_type,
            "config_hash": config_hash,
            "span_id": span_id,
            "fallback_tier": fallback_tier,
            "payload_digest": payload_digest,
            "details": details,
            "prev_hash": prev_hash,
        }
    )
    return hashlib.sha256(f"{prev_hash}|{body}".encode("utf-8")).hexdigest()


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Write JSON atomically via same-directory temp file, fsync, and os.replace."""
    dest = Path(target_path).resolve()
    tmp_path: Path | None = None
    try:
        dest.parent.mkdir(parents=True, exist_ok=True)
        serialized = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(dest.parent),
            prefix=f".{dest.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except OSError as exc:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise AuditChainError(f"Atomic JSON export failed for {dest}: {exc}") from exc
    return dest


class DehumFeatAuditService:
    """Tamper-evident SHA-256 hash-chain ledger for dehumidification feature lineage."""

    def __init__(self, initial_config_hash: str = "bootstrap-default") -> None:
        self._lock = threading.RLock()
        self._active_config_hash = initial_config_hash
        self._invalidation_count = 0
        self._last_reason = ""
        self._entries: list[AuditEntry] = []

    def invalidate_cache(self, new_config_hash: str, reason: str = "contract_update") -> dict[str, Any]:
        with self._lock:
            prev_hash = self._active_config_hash
            self._active_config_hash = new_config_hash
            self._invalidation_count += 1
            self._last_reason = reason
            entry = self.append_event(
                event_type="CONFIG_INVALIDATION",
                span_id="BRIDGE-GLOBAL",
                fallback_tier="CONTROL_PLANE",
                details={
                    "previous_config_hash": prev_hash,
                    "new_config_hash": new_config_hash,
                    "reason": reason,
                    "invalidation_count": self._invalidation_count,
                },
            )
            return {
                "module": "dehum_feat_audit",
                "active_config_hash": self._active_config_hash,
                "invalidation_count": self._invalidation_count,
                "audit_seq": entry.seq,
                "reason": reason,
            }

    def cache_state(self) -> AuditLedgerCacheState:
        with self._lock:
            return AuditLedgerCacheState(
                active_config_hash=self._active_config_hash,
                invalidation_count=self._invalidation_count,
                last_reason=self._last_reason,
                entry_count=len(self._entries),
            )

    def append_event(
        self,
        event_type: str,
        span_id: str,
        fallback_tier: str,
        details: dict[str, Any],
        recorded_at_utc: str | None = None,
        config_hash: str | None = None,
    ) -> AuditEntry:
        with self._lock:
            seq = len(self._entries) + 1
            prev_hash = self._entries[-1].entry_hash if self._entries else GENESIS_HASH
            ts = recorded_at_utc or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            active_hash = config_hash or self._active_config_hash
            payload_digest = hashlib.sha256(_canonical_json(details).encode("utf-8")).hexdigest()
            entry_hash = compute_entry_hash(
                seq=seq,
                recorded_at_utc=ts,
                event_type=event_type,
                config_hash=active_hash,
                span_id=span_id,
                fallback_tier=fallback_tier,
                payload_digest=payload_digest,
                details=details,
                prev_hash=prev_hash,
            )
            entry = AuditEntry(
                seq=seq,
                recorded_at_utc=ts,
                event_type=event_type,
                config_hash=active_hash,
                span_id=span_id,
                fallback_tier=fallback_tier,
                payload_digest=payload_digest,
                details=dict(details),
                prev_hash=prev_hash,
                entry_hash=entry_hash,
            )
            self._entries.append(entry)
            return entry

    def verify_chain(self, entries: list[AuditEntry] | None = None) -> AuditChainVerification:
        with self._lock:
            chain = list(entries) if entries is not None else list(self._entries)
        if not chain:
            return AuditChainVerification(valid=True, total_entries=0, head_hash=GENESIS_HASH)

        expected_prev = GENESIS_HASH
        for expected_seq, item in enumerate(chain, start=1):
            if item.seq != expected_seq:
                return AuditChainVerification(
                    valid=False,
                    total_entries=len(chain),
                    head_hash=chain[-1].entry_hash,
                    broken_seq=item.seq,
                    reason=f"Sequence gap or reorder at seq={item.seq}, expected={expected_seq}",
                )
            if item.prev_hash != expected_prev:
                return AuditChainVerification(
                    valid=False,
                    total_entries=len(chain),
                    head_hash=chain[-1].entry_hash,
                    broken_seq=item.seq,
                    reason=f"prev_hash mismatch at seq={item.seq}",
                )
            recomputed_digest = hashlib.sha256(_canonical_json(item.details).encode("utf-8")).hexdigest()
            if recomputed_digest != item.payload_digest:
                return AuditChainVerification(
                    valid=False,
                    total_entries=len(chain),
                    head_hash=chain[-1].entry_hash,
                    broken_seq=item.seq,
                    reason=f"payload_digest mismatch at seq={item.seq}",
                )
            recomputed_hash = compute_entry_hash(
                seq=item.seq,
                recorded_at_utc=item.recorded_at_utc,
                event_type=item.event_type,
                config_hash=item.config_hash,
                span_id=item.span_id,
                fallback_tier=item.fallback_tier,
                payload_digest=item.payload_digest,
                details=item.details,
                prev_hash=item.prev_hash,
            )
            if recomputed_hash != item.entry_hash:
                return AuditChainVerification(
                    valid=False,
                    total_entries=len(chain),
                    head_hash=chain[-1].entry_hash,
                    broken_seq=item.seq,
                    reason=f"entry_hash tamper detected at seq={item.seq}",
                )
            expected_prev = item.entry_hash

        return AuditChainVerification(
            valid=True,
            total_entries=len(chain),
            head_hash=chain[-1].entry_hash,
        )

    def recent_entries(self, limit: int = 50) -> list[AuditEntry]:
        with self._lock:
            if limit <= 0:
                return []
            return list(self._entries[-limit:])

    def export_snapshot(self, target_path: str | Path) -> Path:
        with self._lock:
            verification = self.verify_chain()
            payload = {
                "active_config_hash": self._active_config_hash,
                "invalidation_count": self._invalidation_count,
                "verification": verification.to_dict(),
                "entries": [entry.to_dict() for entry in self._entries],
            }
        return atomic_write_json(target_path, payload)
