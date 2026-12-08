from __future__ import annotations

import math
from typing import Iterable

from .contracts import (
    BatchPackError,
    BatchPackOutput,
    PackedSpanRow,
    SpanSequenceInput,
)

_LOGIT_CLAMP_LIMIT = 40.0


def stable_sigmoid(logit: float) -> tuple[float, bool]:
    """Compute numerically stable sigmoid with extreme logit clamping to avoid overflow."""
    val = float(logit)
    if not math.isfinite(val):
        raise BatchPackError(f"Non-finite logit encountered: {logit!r}")
    clamped = False
    if val > _LOGIT_CLAMP_LIMIT:
        val = _LOGIT_CLAMP_LIMIT
        clamped = True
    elif val < -_LOGIT_CLAMP_LIMIT:
        val = -_LOGIT_CLAMP_LIMIT
        clamped = True

    if val >= 0.0:
        z = math.exp(-val)
        return 1.0 / (1.0 + z), clamped
    z = math.exp(val)
    return z / (1.0 + z), clamped


def _masked_softmax_weights(logits: list[float], mask: list[int]) -> list[float]:
    valid_indices = [idx for idx, m in enumerate(mask) if m == 1]
    if not valid_indices:
        return [0.0] * len(mask)
    max_val = max(logits[idx] for idx in valid_indices)
    exps = [0.0] * len(mask)
    denom = 0.0
    for idx in valid_indices:
        w = math.exp(max(-60.0, min(0.0, logits[idx] - max_val)))
        exps[idx] = w
        denom += w
    if denom <= 0.0:
        uniform = 1.0 / float(len(valid_indices))
        for idx in valid_indices:
            exps[idx] = uniform
        return exps
    for idx in valid_indices:
        exps[idx] /= denom
    return exps


class PylonBatchPackerService:
    """Dynamic padding & mask-invariant sequence packer for bridge pylon span batches."""

    def __init__(self, pad_value: float = 0.0) -> None:
        self.pad_value = float(pad_value)

    def pack_and_score(
        self,
        sequences: Iterable[SpanSequenceInput],
        min_pad_len: int = 1,
    ) -> BatchPackOutput:
        seq_list = list(sequences)
        if not seq_list:
            return BatchPackOutput(batch_size=0, max_seq_len=0, feature_dim=0, rows=[])

        feature_dim = 0
        max_len = max(1, int(min_pad_len))
        for seq in seq_list:
            if not seq.timesteps:
                raise BatchPackError(f"Span sequence {seq.span_id} has zero timesteps")
            if len(seq.timesteps) != len(seq.step_logits):
                raise BatchPackError(
                    f"Span sequence {seq.span_id} timestep/logit length mismatch: "
                    f"{len(seq.timesteps)} vs {len(seq.step_logits)}"
                )
            if seq.weights is not None and len(seq.weights) != len(seq.timesteps):
                raise BatchPackError(f"Span sequence {seq.span_id} weight length mismatch")
            max_len = max(max_len, len(seq.timesteps))
            for step in seq.timesteps:
                if not step:
                    raise BatchPackError(f"Span sequence {seq.span_id} contains empty feature vector")
                if feature_dim == 0:
                    feature_dim = len(step)
                elif len(step) != feature_dim:
                    raise BatchPackError(
                        f"Inconsistent feature_dim in {seq.span_id}: expected {feature_dim}, got {len(step)}"
                    )
                for val in step:
                    if not math.isfinite(float(val)):
                        raise BatchPackError(f"Non-finite feature value in {seq.span_id}: {val!r}")

        packed_rows: list[PackedSpanRow] = []
        pad_vec = [self.pad_value] * feature_dim
        for seq in seq_list:
            valid_len = len(seq.timesteps)
            pad_len = max_len - valid_len
            mask = [1] * valid_len + [0] * pad_len
            padded_tensor = [[float(v) for v in row] for row in seq.timesteps] + [
                list(pad_vec) for _ in range(pad_len)
            ]

            padded_logits = [0.0] * max_len
            clamped_count = 0
            for idx, raw_logit in enumerate(seq.step_logits):
                val = float(raw_logit)
                if not math.isfinite(val):
                    raise BatchPackError(f"Non-finite logit in {seq.span_id}: {raw_logit!r}")
                if val > _LOGIT_CLAMP_LIMIT:
                    val = _LOGIT_CLAMP_LIMIT
                    clamped_count += 1
                elif val < -_LOGIT_CLAMP_LIMIT:
                    val = -_LOGIT_CLAMP_LIMIT
                    clamped_count += 1
                padded_logits[idx] = val

            # Masked pooling operates strictly on mask==1 positions so padding never leaks into sums or denominators
            pooled = [0.0] * feature_dim
            valid_denom = float(sum(mask))
            for t_idx in range(max_len):
                if mask[t_idx] == 0:
                    continue
                row = padded_tensor[t_idx]
                for d_idx in range(feature_dim):
                    pooled[d_idx] += row[d_idx]
            for d_idx in range(feature_dim):
                pooled[d_idx] /= valid_denom

            if seq.weights is not None:
                padded_weights = [float(w) for w in seq.weights] + [0.0] * pad_len
                w_sum = sum(padded_weights[i] for i in range(max_len) if mask[i] == 1)
                if w_sum <= 0.0:
                    attn = _masked_softmax_weights(padded_logits, mask)
                else:
                    attn = [
                        (padded_weights[i] / w_sum) if mask[i] == 1 else 0.0
                        for i in range(max_len)
                    ]
            else:
                attn = _masked_softmax_weights(padded_logits, mask)

            masked_logit = sum(attn[i] * padded_logits[i] for i in range(max_len) if mask[i] == 1)
            prob, _ = stable_sigmoid(masked_logit)
            packed_rows.append(
                PackedSpanRow(
                    span_id=seq.span_id,
                    valid_length=valid_len,
                    padded_length=max_len,
                    mask=mask,
                    padded_tensor=padded_tensor,
                    pooled_features=pooled,
                    masked_logit=masked_logit,
                    risk_probability=prob,
                    clamped_extreme_logits=clamped_count,
                )
            )
        return BatchPackOutput(
            batch_size=len(packed_rows),
            max_seq_len=max_len,
            feature_dim=feature_dim,
            rows=packed_rows,
        )


def verify_batch_invariance(
    packer: PylonBatchPackerService,
    sequences: list[SpanSequenceInput],
    tolerance: float = 1e-12,
) -> tuple[bool, float]:
    """Compare batch=1 isolated inference against batch=N padded inference for every span."""
    if not sequences:
        return True, 0.0
    batch_out = packer.pack_and_score(sequences)
    max_diff = 0.0
    for idx, seq in enumerate(sequences):
        single_out = packer.pack_and_score([seq])
        row_b1 = single_out.rows[0]
        row_bn = batch_out.rows[idx]
        diff_prob = abs(row_b1.risk_probability - row_bn.risk_probability)
        diff_logit = abs(row_b1.masked_logit - row_bn.masked_logit)
        diff_feat = max(
            abs(a - b) for a, b in zip(row_b1.pooled_features, row_bn.pooled_features)
        )
        max_diff = max(max_diff, diff_prob, diff_logit, diff_feat)
    return max_diff <= tolerance, max_diff
