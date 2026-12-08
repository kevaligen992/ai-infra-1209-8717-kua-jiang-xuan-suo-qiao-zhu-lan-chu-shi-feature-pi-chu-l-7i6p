import json
import math
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

from bridge_dehum_feats.cable_recovery_guard import (
    AlarmState,
    BoundaryAction,
    BoundaryPolicy,
    CableRecoveryGuardService,
    CheckpointCorruptionError,
    ContinuityPolicy,
    StrandPhase,
    StrandTopology,
    StreamCheckpoint,
)
from bridge_dehum_feats.cli import run_cli
from bridge_dehum_feats.feature_router import BridgeFeatureRouter
from bridge_dehum_feats.server import create_server

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = PROJECT_ROOT / "sample_data"
CONFIG_DIR = PROJECT_ROOT / "configs"

TOWER_BASELINES = {
    "PYLON-N": {
        "SUMMER_PLUM": {
            "dewpoint_margin_c": 9.8,
            "anhydrous_enthalpy_kj": 71.2,
            "baffle_pressure_pa": 100980.0,
            "supply_airflow_m3h": 1860.0,
        }
    },
    "PYLON-S": {
        "SUMMER_PLUM": {
            "dewpoint_margin_c": 9.3,
            "anhydrous_enthalpy_kj": 73.1,
            "baffle_pressure_pa": 100950.0,
            "supply_airflow_m3h": 1910.0,
        }
    },
}


def make_topology(windward: frozenset[str] = frozenset()) -> dict[str, StrandTopology]:
    specs = {
        "MC-NORTH-S01": ("MC-NORTH", "PYLON-N", 120.0, ("MC-NORTH-S02", "MC-NORTH-M01")),
        "MC-NORTH-S02": ("MC-NORTH", "PYLON-N", 280.0, ("MC-NORTH-S01", "MC-NORTH-M01")),
        "MC-NORTH-M01": ("MC-NORTH", "PYLON-N", 620.0, ("MC-NORTH-S02", "MC-NORTH-M02")),
        "MC-SOUTH-M01": ("MC-SOUTH", "PYLON-N", 640.0, ("MC-SOUTH-M02",)),
        "MC-SOUTH-M02": ("MC-SOUTH", "PYLON-S", 1120.0, ("MC-SOUTH-M01",)),
    }
    return {
        span_id: StrandTopology(
            span_id=span_id,
            cable=cable,
            tower=tower,
            station_m=station,
            peers=peers,
            windward=span_id in windward,
        )
        for span_id, (cable, tower, station, peers) in specs.items()
    }


def make_guard(
    windward: frozenset[str] = frozenset(),
    continuity: ContinuityPolicy | None = None,
    boundary: BoundaryPolicy | None = None,
    config_hash: str = "test-config-hash",
) -> CableRecoveryGuardService:
    return CableRecoveryGuardService(
        topology=make_topology(windward),
        tower_baselines=TOWER_BASELINES,
        season_bucket="SUMMER_PLUM",
        continuity_policy=continuity or ContinuityPolicy(),
        boundary_policy=boundary or BoundaryPolicy(),
        config_hash=config_hash,
    )


def make_frame(
    span_id: str,
    seq: int,
    minute: int,
    status: str = "ONLINE",
    margin=9.5,
    second: int = 0,
    **extra,
):
    frame = {
        "frame_id": f"F-{span_id}-{seq:04d}",
        "span_id": span_id,
        "seq": seq,
        "schema_version": "v2",
        "observed_at_utc": f"2026-07-18T09:{minute:02d}:{second:02d}Z",
        "sensor_status": status,
        "dewpoint_margin_c": margin,
        "anhydrous_enthalpy_kj": 70.0,
        "baffle_pressure_pa": 101000.0,
        "supply_airflow_m3h": 1800.0,
    }
    frame.update(extra)
    return frame


class TestReconnectContinuityConfirmation(unittest.TestCase):
    """重连首帧跃变闭锁：先确认连续再预警。"""

    def test_reconnect_first_frame_jump_suppressed_until_continuity_confirmed(self) -> None:
        guard = make_guard()
        frames = [
            make_frame("MC-NORTH-S01", 1, 0, margin=9.0),
            make_frame("MC-NORTH-S01", 2, 1, margin=9.1),
            make_frame("MC-NORTH-S01", 3, 2, status="DISCONNECTED", margin=None),
            # Reconnect first-frame jump: margin plunges below the corrosion alarm threshold
            make_frame("MC-NORTH-S01", 4, 3, margin=-5.0),
            make_frame("MC-NORTH-S01", 5, 4, margin=8.7),
            make_frame("MC-NORTH-S01", 6, 5, margin=8.8),
            make_frame("MC-NORTH-S01", 7, 6, margin=8.9),
            # Continuity confirmed: a genuine low margin must now alarm
            make_frame("MC-NORTH-S01", 8, 7, margin=1.5),
        ]
        rows = guard.ingest_stream(frames)
        self.assertEqual(len(rows), 8)  # outage frame also emits (fallback row)

        jump_row = next(r for r in rows if r["frame_seq"] == 4)
        self.assertEqual(jump_row["strand_phase"], StrandPhase.RECONNECT_PENDING.value)
        self.assertEqual(jump_row["alarm_state"], AlarmState.SUPPRESSED.value)
        self.assertEqual(jump_row["suppress_reason"], "PENDING_CONFIRMATION")
        self.assertTrue(jump_row["alarm_suppressed"])
        self.assertTrue(jump_row["reconnect_jump_detected"])
        self.assertLessEqual(jump_row["dewpoint_margin_c"], 2.0)  # would have alarmed ungated

        pending_rows = [r for r in rows if r["strand_phase"] == StrandPhase.RECONNECT_PENDING.value]
        self.assertTrue(pending_rows)
        self.assertFalse(any(r["alarm_state"] == AlarmState.ALARM.value for r in pending_rows))

        confirm_row = next(r for r in rows if r["frame_seq"] == 7)
        self.assertEqual(confirm_row["strand_phase"], StrandPhase.ONLINE.value)
        self.assertFalse(confirm_row["reconnect_jump_detected"])

        alarm_row = next(r for r in rows if r["frame_seq"] == 8)
        self.assertEqual(alarm_row["alarm_state"], AlarmState.ALARM.value)
        self.assertEqual(alarm_row["confirmed_alarm_strands"], 1)
        # Quorum is 2 confirmed strands: no bridge-wide corrosion alarm may fire
        self.assertFalse(any(r["bridge_alarm_active"] for r in rows))
        sheet = guard.build_sheet()
        self.assertFalse(sheet["footer"]["bridge_alarm_ever_active"])

    def test_unstable_reconnect_frames_restart_confirmation_window(self) -> None:
        guard = make_guard()
        frames = [
            make_frame("MC-NORTH-S01", 1, 0, margin=9.0),
            make_frame("MC-NORTH-S01", 2, 1, status="TIMEOUT", margin=None),
            make_frame("MC-NORTH-S01", 3, 2, margin=8.8),
            make_frame("MC-NORTH-S01", 4, 3, margin=8.9),
            # Jitter beyond stability tolerance restarts the confirmation window
            make_frame("MC-NORTH-S01", 5, 4, margin=4.0),
            make_frame("MC-NORTH-S01", 6, 5, margin=4.1),
            make_frame("MC-NORTH-S01", 7, 6, margin=4.2),
        ]
        rows = guard.ingest_stream(frames)
        phase_by_seq = {r["frame_seq"]: r["strand_phase"] for r in rows}
        self.assertEqual(phase_by_seq[4], StrandPhase.RECONNECT_PENDING.value)
        self.assertEqual(phase_by_seq[5], StrandPhase.RECONNECT_PENDING.value)
        self.assertEqual(phase_by_seq[6], StrandPhase.RECONNECT_PENDING.value)
        self.assertEqual(phase_by_seq[7], StrandPhase.ONLINE.value)


class TestFallbackBoundaryAdjudication(unittest.TestCase):
    """断连兜底边界由系统裁定：有界等待、迎风保真、不死等。"""

    def test_windward_condensation_risk_shortens_grace_then_peer_interp(self) -> None:
        guard = make_guard(windward=frozenset({"MC-NORTH-S01", "MC-NORTH-M01"}))
        frames = [
            make_frame("MC-NORTH-M01", 1, 0, margin=1.9),   # windward peer, real condensation
            make_frame("MC-NORTH-S01", 1, 0, margin=2.5),   # last good margin already risky
            make_frame("MC-NORTH-S01", 2, 0, status="DISCONNECTED", margin=None, second=30),
            make_frame("MC-NORTH-S01", 3, 1, status="DISCONNECTED", margin=None, second=40),
        ]
        rows = guard.ingest_stream(frames)
        outage_rows = [r for r in rows if r["span_id"] == "MC-NORTH-S01" and r["boundary_action"] != "LIVE_SENSOR"]
        self.assertEqual(len(outage_rows), 2)

        hold_row = outage_rows[0]
        self.assertEqual(hold_row["boundary_action"], BoundaryAction.HOLD_LAST_AND_WAIT.value)
        self.assertEqual(hold_row["dewpoint_margin_c"], 2.5)  # last good held within grace
        self.assertEqual(hold_row["provenance_source"], "hold_last:MC-NORTH-S01")

        peer_row = outage_rows[1]
        # grace = 120s * 0.5 (windward condensation factor) = 60s; elapsed 70s -> escalate
        self.assertEqual(peer_row["boundary_action"], BoundaryAction.PEER_INTERPOLATE.value)
        self.assertEqual(peer_row["provenance_source"], "peer_interp:MC-NORTH-M01")
        # Windward peer value preserved, not flattened toward the tower mean (9.8)
        self.assertAlmostEqual(peer_row["dewpoint_margin_c"], 1.9, places=6)

    def test_adjudication_rationale_and_bounded_wait(self) -> None:
        boundary = BoundaryPolicy(base_grace_sec=10000.0, max_grace_sec=300.0)
        guard = make_guard(
            windward=frozenset({"MC-NORTH-S01"}),
            boundary=boundary,
        )
        guard.ingest_stream(
            [
                make_frame("MC-NORTH-S01", 1, 0, margin=2.0),
                make_frame("MC-NORTH-S01", 2, 1, status="OFFLINE", margin=None),
            ]
        )
        decision = guard.adjudicate_boundary("MC-NORTH-S01", "2026-07-18T09:02:00Z")
        # base grace 10000s must be clamped to max_grace_sec: the system never waits forever
        self.assertEqual(decision.grace_sec, 300.0)
        self.assertIn("condensation_risk:last_margin=2.0<=3.0", decision.rationale)
        self.assertIn("windward_span", decision.rationale)
        self.assertEqual(decision.wait_deadline_utc, "2026-07-18T09:06:00Z")
        self.assertEqual(decision.action, BoundaryAction.HOLD_LAST_AND_WAIT)
        self.assertLess(decision.confidence_weight, 1.0)

    def test_tower_baseline_only_when_no_healthy_peers(self) -> None:
        guard = make_guard()
        frames = [
            # All peers of MC-SOUTH-M01 (only MC-SOUTH-M02) are out too
            make_frame("MC-SOUTH-M02", 1, 0, status="DISCONNECTED", margin=None),
            make_frame("MC-SOUTH-M01", 1, 0, margin=9.0),
            make_frame("MC-SOUTH-M01", 2, 1, status="DISCONNECTED", margin=None),
            make_frame("MC-SOUTH-M01", 3, 4, status="DISCONNECTED", margin=None),
        ]
        rows = guard.ingest_stream(frames)
        m01_outage = [r for r in rows if r["span_id"] == "MC-SOUTH-M01" and r["boundary_action"] != "LIVE_SENSOR"]
        self.assertEqual(m01_outage[0]["boundary_action"], BoundaryAction.HOLD_LAST_AND_WAIT.value)
        # grace exceeded (180s > 120s) and no healthy peers -> tower seasonal baseline
        self.assertEqual(m01_outage[-1]["boundary_action"], BoundaryAction.TOWER_BASELINE.value)
        self.assertEqual(m01_outage[-1]["provenance_source"], "tower_baseline:PYLON-N:SUMMER_PLUM")
        self.assertAlmostEqual(m01_outage[-1]["dewpoint_margin_c"], 9.8, places=6)


class TestPowerCycleRecoveryConsistency(unittest.TestCase):
    """掉电重启续算：逐帧一致、不重发、不错位。"""

    def _build_stream(self) -> list[dict]:
        frames: list[dict] = []
        for seq in range(1, 13):
            frames.append(make_frame("MC-NORTH-S01", seq, seq, margin=9.0 + 0.05 * seq))
            frames.append(make_frame("MC-NORTH-M01", seq, seq, margin=8.5 + 0.04 * seq))
        # thunderstorm outage + reconnect jump on S02
        for seq in range(1, 5):
            frames.append(make_frame("MC-NORTH-S02", seq, seq, margin=10.0))
        frames.append(make_frame("MC-NORTH-S02", 5, 5, status="DISCONNECTED", margin=None))
        frames.append(make_frame("MC-NORTH-S02", 6, 6, status="DISCONNECTED", margin=None))
        frames.append(make_frame("MC-NORTH-S02", 7, 7, margin=-3.0))  # reconnect jump
        for seq in range(8, 13):
            frames.append(make_frame("MC-NORTH-S02", seq, seq, margin=9.8 + 0.02 * seq))
        # strand with a permanent data gap (seq 7 lost during outage)
        for seq in (1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12):
            frames.append(make_frame("MC-SOUTH-M01", seq, seq, margin=10.2))
        frames.sort(key=lambda f: (f["observed_at_utc"], f["span_id"]))
        # exercise the reorder buffer: swap arrival of two consecutive S01 frames
        idx = next(i for i, f in enumerate(frames) if f["span_id"] == "MC-NORTH-S01" and f["seq"] == 8)
        frames[idx], frames[idx + 1] = frames[idx + 1], frames[idx]
        return frames

    def test_recovery_frame_exact_no_resend_no_misalignment(self) -> None:
        frames = self._build_stream()
        split = int(len(frames) * 0.6)

        continuous = make_guard()
        continuous.ingest_stream(frames)
        sheet_continuous = continuous.build_sheet()

        crashed = make_guard()
        for frame in frames[:split]:
            crashed.ingest(frame)
        checkpoint = crashed.take_checkpoint()
        pre_crash_rows = crashed.rows

        recovered = make_guard()
        recovered.restore_checkpoint(checkpoint)
        recovered.ingest_stream(frames)
        sheet_recovered = recovered.build_sheet(prior_rows=pre_crash_rows)

        self.assertEqual(sheet_recovered, sheet_continuous)

        counters = recovered.counters
        self.assertEqual(
            counters["duplicates_suppressed"] + counters["frames_processed"] - checkpoint.counters["frames_processed"],
            len(frames),
        )
        self.assertGreater(counters["duplicates_suppressed"], 0)
        self.assertEqual(counters["data_gaps"], 1)  # the lost seq 7 on MC-SOUTH-M01

        seen: set[tuple[str, int]] = set()
        last_by_span: dict[str, int] = {}
        for row in sheet_recovered["rows"]:
            key = (row["span_id"], row["frame_seq"])
            self.assertNotIn(key, seen, "duplicate emission (resend) detected")
            seen.add(key)
            last = last_by_span.get(row["span_id"])
            if last is not None:
                self.assertGreater(row["frame_seq"], last, "frame_seq misalignment detected")
            last_by_span[row["span_id"]] = row["frame_seq"]

        verification = CableRecoveryGuardService.verify_sheet(sheet_recovered)
        self.assertTrue(verification.valid, verification.reason)

    def test_checkpoint_json_roundtrip_preserves_frame_exactness(self) -> None:
        frames = self._build_stream()
        split = int(len(frames) * 0.5)

        continuous = make_guard()
        continuous.ingest_stream(frames)
        sheet_continuous = continuous.build_sheet()

        crashed = make_guard()
        for frame in frames[:split]:
            crashed.ingest(frame)
        pre_crash_rows = crashed.rows

        with tempfile.TemporaryDirectory() as tmp:
            ckpt_path = Path(tmp) / "checkpoint.json"
            crashed.export_checkpoint(ckpt_path)
            persisted = json.loads(ckpt_path.read_text(encoding="utf-8"))
            self.assertIn("checkpoint_digest", persisted)
            checkpoint = StreamCheckpoint.from_dict(persisted)

        recovered = make_guard()
        recovered.restore_checkpoint(checkpoint)
        recovered.ingest_stream(frames)
        sheet_recovered = recovered.build_sheet(prior_rows=pre_crash_rows)
        self.assertEqual(sheet_recovered, sheet_continuous)

    def test_restore_rejects_config_hash_mismatch_and_corruption(self) -> None:
        guard = make_guard()
        guard.ingest_stream([make_frame("MC-NORTH-S01", 1, 0, margin=9.0)])
        checkpoint = guard.take_checkpoint()

        other = make_guard(config_hash="different-config-hash")
        with self.assertRaises(CheckpointCorruptionError):
            other.restore_checkpoint(checkpoint)

        with self.assertRaises(CheckpointCorruptionError):
            StreamCheckpoint.from_dict({"checkpoint_seq": 1})


class TestRecoveryPerformanceBudget(unittest.TestCase):
    """续算总耗时不得越过原单趟基线，峰值内存不增长。"""

    def test_recovery_time_and_peak_memory_within_single_pass_baseline(self) -> None:
        frames: list[dict] = []
        for seq in range(1, 801):
            for span in ("MC-NORTH-S01", "MC-NORTH-M01"):
                margin = 9.0 + math.sin(seq * 0.05) * 1.5
                frames.append(make_frame(span, seq, seq % 60, margin=round(margin, 4), second=seq % 60))

        with tempfile.TemporaryDirectory() as tmp:
            router = BridgeFeatureRouter(
                db_path=Path(tmp) / "perf.sqlite",
                config_dir=CONFIG_DIR,
                sample_dir=SAMPLE_DIR,
            )
            result = router.run_recovery_check(frames, checkpoint_index=int(len(frames) * 0.6))
        report = result["recovery_report"]

        self.assertTrue(report["frame_exact_match"], report["mismatch_detail"])
        self.assertEqual(report["duplicates_suppressed"] + report["tail_frames_processed"], len(frames))
        # Structural guarantee: only the post-checkpoint tail is fully recomputed
        self.assertLess(report["tail_frames_processed"], len(frames))
        # Budget flags are computed strictly (<=) by the engine
        self.assertTrue(report["within_time_baseline"], report)
        self.assertTrue(report["within_memory_baseline"], report)
        # Explicit margins for robustness documentation
        self.assertLessEqual(report["recovery_elapsed_sec"], report["baseline_elapsed_sec"] * 1.2)
        self.assertLessEqual(
            report["recovery_peak_memory_bytes"], report["baseline_peak_memory_bytes"] * 1.05
        )


class TestSingleStrandIsolation(unittest.TestCase):
    """单索股坏数据只隔离该股。"""

    def test_bad_data_isolates_only_the_offending_strand(self) -> None:
        bad_span = "MC-SOUTH-M01"
        good_span = "MC-NORTH-S02"
        frames: list[dict] = []
        for seq in range(1, 10):
            frames.append(make_frame(good_span, seq, seq, margin=10.0 + 0.1 * seq))
        frames.append(make_frame(bad_span, 1, 1, margin=10.1))
        frames.append(make_frame(bad_span, 2, 2, margin=10.0))
        frames.append(make_frame(bad_span, 3, 3, margin=999.0))     # out-of-range corruption
        frames.append(make_frame(bad_span, 4, 4, margin=None))      # non-finite corruption
        frames.append(make_frame(bad_span, 5, 5, margin="NaN"))     # string corruption
        frames.append(make_frame(bad_span, 6, 6, margin=10.2))
        frames.append(make_frame(bad_span, 7, 7, margin=10.1))
        frames.append(make_frame(bad_span, 8, 8, margin=10.2))
        frames.append(make_frame(bad_span, 9, 9, margin=10.3))
        frames.sort(key=lambda f: (f["observed_at_utc"], f["span_id"]))

        guard = make_guard()
        rows = guard.ingest_stream(frames)

        self.assertEqual(guard.counters["isolated_frames"], 3)
        bad_rows = [r for r in rows if r["span_id"] == bad_span]
        self.assertEqual([r["frame_seq"] for r in bad_rows], [1, 2, 6, 7, 8, 9])
        # strand re-enters only through reconnect confirmation
        self.assertEqual(bad_rows[2]["strand_phase"], StrandPhase.RECONNECT_PENDING.value)
        self.assertEqual(bad_rows[-1]["strand_phase"], StrandPhase.ONLINE.value)

        sheet = guard.build_sheet()
        self.assertEqual(sheet["footer"]["isolated_strands"], [bad_span])
        self.assertEqual(sheet["strand_summary"][bad_span]["isolated_frame_count"], 3)
        self.assertEqual(sheet["strand_summary"][good_span]["isolated_frame_count"], 0)

        # The good strand's monitoring features are bit-identical to a run where the
        # corrupt frames never existed (surviving bad-span frames renumbered contiguously
        # so arrival-order processing is preserved)
        clean_frames: list[dict] = []
        renumber = {1: 1, 2: 2, 6: 3, 7: 4, 8: 5, 9: 6}
        for f in frames:
            if f["span_id"] == good_span:
                clean_frames.append(dict(f))
            elif f["seq"] in renumber:
                clone = dict(f)
                clone["seq"] = renumber[f["seq"]]
                clean_frames.append(clone)
        clean_frames.sort(key=lambda f: (f["observed_at_utc"], f["span_id"]))
        guard_clean = make_guard()
        clean_rows = guard_clean.ingest_stream(clean_frames)
        good_rows_dirty = [r for r in rows if r["span_id"] == good_span]
        good_rows_clean = [r for r in clean_rows if r["span_id"] == good_span]
        content_fields = (
            "frame_id", "span_id", "frame_seq", "observed_at_utc", "strand_phase",
            "boundary_action", "provenance_source", "dewpoint_margin_c", "z_margin",
            "alarm_state", "alarm_suppressed", "suppress_reason",
        )
        strip = lambda rs: [{k: r[k] for k in content_fields} for r in rs]
        self.assertEqual(strip(good_rows_dirty), strip(good_rows_clean))


class TestFeatureSheetIntegrity(unittest.TestCase):
    """可核对的监测特征单：防篡改、防重发、防错位。"""

    def _build_sheet(self) -> dict:
        guard = make_guard()
        frames = [
            make_frame("MC-NORTH-S01", seq, seq, margin=9.0 + 0.1 * seq) for seq in range(1, 8)
        ] + [
            make_frame("MC-NORTH-M01", seq, seq, margin=8.5 + 0.1 * seq) for seq in range(1, 8)
        ]
        frames.sort(key=lambda f: (f["observed_at_utc"], f["span_id"]))
        guard.ingest_stream(frames)
        return guard.build_sheet()

    def test_sheet_verifies_and_export_roundtrip(self) -> None:
        sheet = self._build_sheet()
        verification = CableRecoveryGuardService.verify_sheet(sheet)
        self.assertTrue(verification.valid, verification.reason)
        self.assertEqual(verification.total_rows, 14)

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sheet.json"
            guard = make_guard()
            guard.ingest_stream([make_frame("MC-NORTH-S01", 1, 0, margin=9.0)])
            guard.export_sheet(path)
            self.assertTrue(path.is_file())
            self.assertTrue(CableRecoveryGuardService.verify_sheet_file(path).valid)

    def test_tampered_row_value_breaks_chain(self) -> None:
        sheet = self._build_sheet()
        sheet["rows"][2]["dewpoint_margin_c"] = -99.0
        verification = CableRecoveryGuardService.verify_sheet(sheet)
        self.assertFalse(verification.valid)
        self.assertEqual(verification.broken_row_seq, 3)

    def test_resent_duplicate_row_detected(self) -> None:
        sheet = self._build_sheet()
        sheet["rows"].insert(2, dict(sheet["rows"][1]))
        verification = CableRecoveryGuardService.verify_sheet(sheet)
        self.assertFalse(verification.valid)
        self.assertIn("misalignment", verification.reason)

    def test_reordered_rows_detected(self) -> None:
        sheet = self._build_sheet()
        rows = sheet["rows"]
        rows[3], rows[4] = rows[4], rows[3]
        verification = CableRecoveryGuardService.verify_sheet(sheet)
        self.assertFalse(verification.valid)

    def test_summary_tamper_breaks_sheet_digest(self) -> None:
        sheet = self._build_sheet()
        sheet["strand_summary"]["MC-NORTH-S01"]["emitted_count"] = 999
        verification = CableRecoveryGuardService.verify_sheet(sheet)
        self.assertFalse(verification.valid)
        self.assertEqual(verification.reason, "sheet_digest mismatch")


class TestRecoveryCliAndHttp(unittest.TestCase):
    """端到端：CLI 演示、特征单导出核验与 HTTP 恢复报告。"""

    def test_recovery_demo_cli_and_sheet_verify(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sheet_path = Path(tmp) / "monitoring_sheet.json"
            code, out = run_cli(["recovery-demo", "--output", str(sheet_path)])
            self.assertEqual(code, 0)
            self.assertEqual(out["mode"], "recovery_demo")
            report = out["recovery_report"]
            self.assertTrue(report["frame_exact_match"], report["mismatch_detail"])
            self.assertTrue(report["within_time_baseline"])
            self.assertTrue(report["within_memory_baseline"])
            self.assertGreater(report["duplicates_suppressed"], 0)
            self.assertTrue(out["sheet_verification"]["valid"])
            self.assertTrue(sheet_path.is_file())

            code_ok, verify_ok = run_cli(["sheet-verify", "--input", str(sheet_path)])
            self.assertEqual(code_ok, 0)
            self.assertTrue(verify_ok["valid"])

            tampered = json.loads(sheet_path.read_text(encoding="utf-8"))
            tampered["rows"][0]["dewpoint_margin_c"] = -50.0
            sheet_path.write_text(json.dumps(tampered, ensure_ascii=False), encoding="utf-8")
            code_bad, verify_bad = run_cli(["sheet-verify", "--input", str(sheet_path)])
            self.assertEqual(code_bad, 2)
            self.assertFalse(verify_bad["valid"])

    def test_http_recovery_report_endpoint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            router = BridgeFeatureRouter(
                db_path=Path(tmp) / "http_recovery.sqlite",
                config_dir=CONFIG_DIR,
                sample_dir=SAMPLE_DIR,
            )
            server = create_server("127.0.0.1", 0, router=router)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base_url = f"http://127.0.0.1:{port}"
                with urlopen(f"{base_url}/routes", timeout=3) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                paths = [r["path"] for r in routes["routes"]]
                self.assertIn("/api/bridge/recovery/report", paths)

                payload = json.loads(
                    (SAMPLE_DIR / "thunderstorm_reconnect_frames.json").read_text(encoding="utf-8")
                )
                req = Request(
                    f"{base_url}/api/bridge/recovery/report",
                    data=json.dumps({"frames": payload["frames"], "season_bucket": "SUMMER_PLUM"}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req, timeout=5) as resp:
                    out = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(out["recovery_report"]["frame_exact_match"])
                self.assertTrue(out["sheet_verification"]["valid"])
                footer = out["monitoring_sheet"]["footer"]
                self.assertEqual(footer["alarm_rows"], 2)  # real condensation on MC-NORTH-M01
                self.assertFalse(footer["bridge_alarm_ever_active"])  # reconnect jump suppressed
                self.assertEqual(footer["isolated_strands"], ["MC-SOUTH-M01"])
            finally:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
