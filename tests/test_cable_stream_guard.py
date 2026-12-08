import unittest

from bridge_dehum_feats.cable_stream_guard import (
    CableStreamGuardService,
    SpanIdentityError,
    StreamGuardPolicy,
    TelemetryTimestampError,
    clean_telemetry_text,
    normalize_span_id,
    parse_utc_timestamp,
)


class TestCableStreamGuard(unittest.TestCase):
    def test_strips_future_corrosion_and_post_decision_leak_fields(self) -> None:
        guard = CableStreamGuardService()
        raw = {
            "frame_id": "FRM-001",
            "span_id": "MC-NORTH-S01",
            "schema_version": "v1",
            "observed_at_utc": "2026-07-18T07:55:00Z",
            "sensor_status": "ONLINE",
            "rh_pct": 50.0,
            "cable_temp_c": 28.0,
            "corrosion_label_t_plus": 2,
            "future_wire_loss_pct": 3.5,
            "post_decision_supply_flow_m3h": 2100.0,
            "post_action_purge_kw": 12.4,
        }
        frame, stats = guard.inspect_frame(raw, "2026-07-18T08:00:00Z")
        self.assertFalse(frame.rejected)
        self.assertEqual(stats["leaked"], 4)
        self.assertEqual(
            frame.stripped_leak_fields,
            [
                "corrosion_label_t_plus",
                "future_wire_loss_pct",
                "post_action_purge_kw",
                "post_decision_supply_flow_m3h",
            ],
        )
        self.assertNotIn("corrosion_label_t_plus", frame.payload)
        self.assertIn("rh_pct", frame.payload)

    def test_rejects_future_observation_beyond_decision_cutoff(self) -> None:
        guard = CableStreamGuardService()
        raw = {
            "frame_id": "FRM-FUTURE",
            "span_id": "MC-NORTH-S02",
            "schema_version": "v2",
            "observed_at_utc": "2026-07-18T08:05:00Z",
            "dewpoint_margin_c": 9.5,
        }
        frame, stats = guard.inspect_frame(raw, "2026-07-18T08:00:00Z")
        self.assertTrue(frame.rejected)
        self.assertEqual(frame.sensor_status, "FUTURE_WINDOW_LEAK")
        self.assertEqual(stats["future_blocked"], 1)

    def test_rejects_naive_timestamp_without_timezone(self) -> None:
        with self.assertRaises(TelemetryTimestampError):
            parse_utc_timestamp("2026-07-18T07:55:00")
        guard = CableStreamGuardService()
        frame, _ = guard.inspect_frame(
            {
                "frame_id": "FRM-NAIVE",
                "span_id": "MC-NORTH-S01",
                "observed_at_utc": "2026-07-18T07:55:00",
            },
            "2026-07-18T08:00:00Z",
        )
        self.assertTrue(frame.rejected)
        self.assertEqual(frame.sensor_status, "INVALID_TIMESTAMP")

    def test_cleans_bom_zero_width_fullwidth_and_emoji_telemetry(self) -> None:
        cleaned_id, modified = clean_telemetry_text("\ufeffFRM-\u200bN01-301🔧")
        self.assertTrue(modified)
        self.assertEqual(cleaned_id, "FRM-N01-301")

        span_id, span_mod = normalize_span_id("\uff2d\uff23\uff0d\uff2e\uff2f\uff32\uff34\uff28\uff0d\uff33\uff10\uff11⚠️")
        self.assertTrue(span_mod)
        self.assertEqual(span_id, "MC-NORTH-S01")

    def test_rejects_unknown_cable_span_identity(self) -> None:
        with self.assertRaises(SpanIdentityError):
            normalize_span_id("UNKNOWN-SPAN-99")
        guard = CableStreamGuardService()
        frame, _ = guard.inspect_frame(
            {
                "frame_id": "FRM-BADSPAN",
                "span_id": "MC-EAST-S99",
                "observed_at_utc": "2026-07-18T07:55:00Z",
            },
            "2026-07-18T08:00:00Z",
        )
        self.assertTrue(frame.rejected)
        self.assertEqual(frame.sensor_status, "INVALID_SPAN")

    def test_strict_policy_rejects_frame_carrying_leak_keys(self) -> None:
        guard = CableStreamGuardService(policy=StreamGuardPolicy(reject_on_leak_field=True))
        frame, _ = guard.inspect_frame(
            {
                "frame_id": "FRM-STRICT",
                "span_id": "MC-SOUTH-M01",
                "observed_at_utc": "2026-07-18T07:55:00+00:00",
                "future_wire_loss_pct": 1.2,
            },
            "2026-07-18T08:00:00Z",
        )
        self.assertTrue(frame.rejected)
        self.assertEqual(frame.sensor_status, "LEAK_FIELD_REJECTED")
        self.assertEqual(frame.stripped_leak_fields, ["future_wire_loss_pct"])


if __name__ == "__main__":
    unittest.main()
