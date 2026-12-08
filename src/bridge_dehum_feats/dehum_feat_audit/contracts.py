from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


GENESIS_HASH = "0" * 64


class AuditChainError(RuntimeError):
    """Raised when hash-chain verification or atomic audit export fails."""


@dataclass(frozen=True)
class AuditEntry:
    seq: int
    recorded_at_utc: str
    event_type: str
    config_hash: str
    span_id: str
    fallback_tier: str
    payload_digest: str
    details: dict[str, Any]
    prev_hash: str
    entry_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "recorded_at_utc": self.recorded_at_utc,
            "event_type": self.event_type,
            "config_hash": self.config_hash,
            "span_id": self.span_id,
            "fallback_tier": self.fallback_tier,
            "payload_digest": self.payload_digest,
            "details": dict(self.details),
            "prev_hash": self.prev_hash,
            "entry_hash": self.entry_hash,
        }


@dataclass(frozen=True)
class AuditChainVerification:
    valid: bool
    total_entries: int
    head_hash: str
    broken_seq: int | None = None
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "total_entries": self.total_entries,
            "head_hash": self.head_hash,
            "broken_seq": self.broken_seq,
            "reason": self.reason,
        }


@dataclass
class AuditLedgerCacheState:
    active_config_hash: str = "bootstrap-default"
    invalidation_count: int = 0
    last_reason: str = ""
    entry_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_config_hash": self.active_config_hash,
            "invalidation_count": self.invalidation_count,
            "last_reason": self.last_reason,
            "entry_count": self.entry_count,
        }
