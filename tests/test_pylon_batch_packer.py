import math
import unittest

from bridge_dehum_feats.pylon_batch_packer import (
    BatchPackError,
    PylonBatchPackerService,
    SpanSequenceInput,
    stable_sigmoid,
    verify_batch_invariance,
)


class TestPylonBatchPacker(unittest.TestCase):
    def test_batch_one_vs_batch_n_invariance_within_tolerance(self) -> None:
        packer = PylonBatchPackerService(pad_value=9999.0)
        seq_short = SpanSequenceInput(
            span_id="MC-NORTH-S01",
            timesteps=[[10.2, 62.0, 101100.0, 1750.0]],
            step_logits=[-0.8],
        )
        seq_long = SpanSequenceInput(
            span_id="MC-SOUTH-M01",
            timesteps=[
                [8.5, 70.0, 100950.0, 1900.0],
                [9.1, 68.0, 101000.0, 1880.0],
                [9.4, 67.0, 101010.0, 1860.0],
                [9.8, 66.0, 101020.0, 1840.0],
            ],
            step_logits=[0.4, 0.7, 0.2, -0.1],
        )
        invariant, max_diff = verify_batch_invariance(packer, [seq_short, seq_long], tolerance=1e-12)
        self.assertTrue(invariant)
        self.assertLessEqual(max_diff, 1e-12)

    def test_padding_mask_strictly_zeros_tail_positions(self) -> None:
        packer = PylonBatchPackerService(pad_value=0.0)
        out = packer.pack_and_score(
            [
                SpanSequenceInput("MC-NORTH-S01", [[10.0, 50.0]], [0.0]),
                SpanSequenceInput("MC-NORTH-S02", [[12.0, 52.0], [14.0, 54.0], [16.0, 56.0]], [0.1, 0.2, 0.3]),
            ]
        )
        self.assertEqual(out.max_seq_len, 3)
        self.assertEqual(out.rows[0].mask, [1, 0, 0])
        self.assertEqual(out.rows[0].padded_tensor[1], [0.0, 0.0])
        self.assertEqual(out.rows[0].pooled_features, [10.0, 50.0])

    def test_extreme_logits_do_not_overflow_sigmoid(self) -> None:
        prob_pos, clamped_pos = stable_sigmoid(500.0)
        prob_neg, clamped_neg = stable_sigmoid(-500.0)
        self.assertTrue(clamped_pos)
        self.assertTrue(clamped_neg)
        self.assertTrue(math.isfinite(prob_pos))
        self.assertTrue(math.isfinite(prob_neg))
        self.assertGreater(prob_pos, 0.999999)
        self.assertLess(prob_neg, 1e-6)

        packer = PylonBatchPackerService()
        out = packer.pack_and_score(
            [SpanSequenceInput("MC-SOUTH-S02", [[5.0, 80.0], [6.0, 78.0]], [500.0, -500.0])]
        )
        self.assertEqual(out.rows[0].clamped_extreme_logits, 2)
        self.assertTrue(math.isfinite(out.rows[0].risk_probability))

    def test_explicit_step_weights_override_softmax_pooling(self) -> None:
        packer = PylonBatchPackerService()
        out = packer.pack_and_score(
            [
                SpanSequenceInput(
                    span_id="MC-NORTH-M01",
                    timesteps=[[10.0], [12.0]],
                    step_logits=[1.0, 3.0],
                    weights=[0.75, 0.25],
                )
            ]
        )
        self.assertAlmostEqual(out.rows[0].masked_logit, 1.5, places=8)

    def test_rejects_mismatched_feature_dimensions_or_nonfinite(self) -> None:
        packer = PylonBatchPackerService()
        with self.assertRaises(BatchPackError):
            packer.pack_and_score(
                [
                    SpanSequenceInput("MC-NORTH-S01", [[1.0, 2.0]], [0.0]),
                    SpanSequenceInput("MC-NORTH-S02", [[1.0]], [0.0]),
                ]
            )
        with self.assertRaises(BatchPackError):
            packer.pack_and_score([SpanSequenceInput("MC-NORTH-S01", [[float("nan"), 2.0]], [0.0])])

    def test_empty_sequence_batch_returns_zero_shape(self) -> None:
        packer = PylonBatchPackerService()
        out = packer.pack_and_score([])
        self.assertEqual(out.batch_size, 0)
        self.assertEqual(out.max_seq_len, 0)
        self.assertEqual(out.rows, [])


if __name__ == "__main__":
    unittest.main()
