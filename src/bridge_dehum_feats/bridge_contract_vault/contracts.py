from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class OptimisticLockConflictError(RuntimeError):
    """Raised when BEGIN IMMEDIATE contract update sees a stale version number."""


class ContractNotFoundError(KeyError):
    """Raised when a requested contract_id or historical version is missing."""


@dataclass(frozen=True)
class DehumContractRecord:
    contract_id: str
    version: int
    schema_version: str
    config_hash: str
    is_active: bool
    updated_at_utc: str
    spec: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "contract_id": self.contract_id,
            "version": self.version,
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "is_active": self.is_active,
            "updated_at_utc": self.updated_at_utc,
            "spec": dict(self.spec),
        }


@dataclass(frozen=True)
class ContractTransitionReceipt:
    action: str
    contract: DehumContractRecord
    previous_version: int
    previous_config_hash: str
    storage_mode: str
    propagated_modules: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "previous_version": self.previous_version,
            "previous_config_hash": self.previous_config_hash,
            "storage_mode": self.storage_mode,
            "contract": self.contract.to_dict(),
            "propagated_modules": list(self.propagated_modules),
        }
