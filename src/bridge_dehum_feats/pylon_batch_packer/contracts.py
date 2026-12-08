from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class BatchPackError(ValueError):
    """Raised when sequence batch inputs have mismatched feature dimensions or empty payloads."""


@dataclass(frozen=True)
class SpanSequenceInput:
    span_id: str
    timesteps: list[list[float]]
    step_logits: list[float]
    weights: list[float] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "span_id": self.span_id,
            "timesteps": [list(row) for row in self.timesteps],
            "step_logits": list(self.step_logits),
            "weights": list(self.weights) if self.weights is not None else None,
        }


@dataclass(frozen=True)
class PackedSpanRow:
    span_id: str
    valid_length: int
    padded_length: int
    mask: list[int]
    padded_tensor: list[list[float]]
    pooled_features: list[float]
    masked_logit: float
    risk_probability: float
    clamped_extreme_logits: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "span_id": self.span_id,
            "valid_length": self.valid_length,
            "padded_length": self.padded_length,
            "mask": list(self.mask),
            "padded_tensor": [[round(v, 8) for v in row] for row in self.padded_tensor],
            "pooled_features": [round(v, 8) for v in self.pooled_features],
            "masked_logit": round(self.masked_logit, 8),
            "risk_probability": round(self.risk_probability, 10),
            "clamped_extreme_logits": self.clamped_extreme_logits,
        }


@dataclass
class BatchPackOutput:
    batch_size: int
    max_seq_len: int
    feature_dim: int
    rows: list[PackedSpanRow] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_size": self.batch_size,
            "max_seq_len": self.max_seq_len,
            "feature_dim": self.feature_dim,
            "rows": [row.to_dict() for row in self.rows],
        }
