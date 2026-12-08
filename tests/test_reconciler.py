"""Tests for the offline BMC sensor threshold/recovery state machine.

Run with:
    python -m unittest discover -v

The required scenarios are covered by:
    TestShortTimeOverheat   - 短时过热只降频、不关机
    TestStaleRecovery       - 旧恢复事件 / 乱序到达不能清掉新告警
    TestUnitInconsistency   - 华氏/摄氏与不兼容单位
    TestSensorConflict      - 多传感器冲突与缺失传感器
"""

import json
import os
import random
import tempfile
import unittest

from bmc_reconciler import (
    ActionKind,
    Health,
    PolicyConfig,
    Reconciler,
    UnitError,
    convert_value,
)
from bmc_reconciler.__main__ import main
from bmc_reconciler.engine import SensorTracker, ThresholdRegistry
from bmc_reconciler.io import run_file
from bmc_reconciler.models import AlarmEvent
from bmc_reconciler.timeutil import parse_time


# ---------------------------------------------------------------------------
# Event builders (dicts mirror the JSON input format)
# ---------------------------------------------------------------------------

def threshold(sensor="cpu_temp", version="v1", effective_at=0,
              warning=80.0, critical=90.0, unit="C"):
    return {
        "type": "threshold",
        "sensor": sensor,
        "version": version,
        "effective_at": effective_at,
        "warning": warning,
        "critical": critical,
        "unit": unit,
    }


def reading(sensor, ts, value, unit="C", quality="good"):
    return {
        "type": "reading",
        "sensor": sensor,
        "ts": ts,
        "value": value,
        "unit": unit,
        "quality": quality,
    }


def alarm(sensor, ts, severity, alarm_id=None):
    event = {"type": "alarm", "sensor": sensor, "ts": ts, "severity": severity}
    if alarm_id is not None:
        event["alarm_id"] = alarm_id
    return event


def run_machine(events, **config_kwargs):
    config_values = {
        "slice_seconds": 1.0,
        "critical_dwell_seconds": 5.0,
        "stale_after_seconds": 20.0,
    }
    config_values.update(config_kwargs)
    config = PolicyConfig(**config_values)
    return Reconciler(config).run(events)


def slice_starting_at(result, seconds):
    target = parse_time(seconds)
    for slice_result in result.slices:
        if slice_result.start == target:
            return slice_result
    starts = [item.start.isoformat() for item in result.slices]
    raise AssertionError("no slice starting at %s; starts=%s" % (target.isoformat(), starts))


def shuffle_events(events, seed):
    shuffled = list(events)
    random.Random(seed).shuffle(shuffled)
    return shuffled


# ---------------------------------------------------------------------------
# Unit conversion foundation
# ---------------------------------------------------------------------------

class TestUnitConversion(unittest.TestCase):
    def test_temperature_conversions(self):
        self.assertAlmostEqual(convert_value(212, "F", "C"), 100.0, places=9)
        self.assertAlmostEqual(convert_value(32, "F", "C"), 0.0, places=9)
        self.assertAlmostEqual(convert_value(0, "C", "F"), 32.0, places=9)
        self.assertAlmostEqual(convert_value(273.15, "K", "C"), 0.0, places=9)
        self.assertAlmostEqual(convert_value(90, "C", "F"), 194.0, places=9)

    def test_unknown_and_incompatible_units_raise(self):
        with self.assertRaises(UnitError):
            convert_value(100, "rpm", "C")
        with self.assertRaises(UnitError):
            convert_value(10, "bar", "C")
        with self.assertRaises(UnitError):
            convert_value(50, "C", "rpm")


# ---------------------------------------------------------------------------
# Required scenario 1: short-time overheating
# ---------------------------------------------------------------------------

class TestShortTimeOverheat(unittest.TestCase):
    """A 2-second critical spike must throttle but never shut down."""

    def setUp(self):
        self.events = [
            threshold("cpu_temp", "v1", 0, warning=80, critical=90, unit="C"),
            reading("cpu_temp", 0, 40.0),
            reading("cpu_temp", 1, 95.0),   # critical spike begins
            reading("cpu_temp", 2, 96.0),
            reading("cpu_temp", 3, 70.0),   # fast recovery
        ]
        self.result = run_machine(self.events, critical_dwell_seconds=5.0)

    def test_short_spike_never_triggers_shutdown(self):
        self.assertFalse(
            any(action.kind == ActionKind.SHUTDOWN for action in self.result.actions),
            "short overheat must not emit a shutdown step",
        )
        self.assertFalse(
            any(slice_result.required_action == ActionKind.SHUTDOWN
                for slice_result in self.result.slices),
            "no slice may require SHUTDOWN for a short spike",
        )
        self.assertFalse(self.result.summary.shutdown_triggered)

    def test_throttle_is_triggered_and_released(self):
        triggers = [
            action for action in self.result.actions
            if action.kind == ActionKind.THROTTLE and action.phase == "trigger"
        ]
        releases = [
            action for action in self.result.actions
            if action.kind == ActionKind.THROTTLE and action.phase == "release"
        ]
        self.assertEqual(len(triggers), 1)
        self.assertEqual(triggers[0].at, parse_time(1))
        self.assertEqual(triggers[0].sensor, "cpu_temp")
        self.assertEqual(len(releases), 1)
        self.assertEqual(releases[0].at, parse_time(3))

    def test_slice_health_tracks_spike_and_recovery(self):
        self.assertEqual(slice_starting_at(self.result, 0).health, Health.OK)
        critical_slice = slice_starting_at(self.result, 1)
        self.assertEqual(critical_slice.health, Health.CRITICAL)
        self.assertEqual(critical_slice.sensors["cpu_temp"].reason, "above_critical")
        recovery_slice = slice_starting_at(self.result, 3)
        self.assertEqual(recovery_slice.health, Health.OK)
        self.assertEqual(self.result.summary.final_health, Health.OK)

    def test_arrival_order_does_not_change_result(self):
        canonical = self.result.to_dict()
        for seed in range(6):
            shuffled_result = run_machine(
                shuffle_events(self.events, seed),
                critical_dwell_seconds=5.0,
            )
            self.assertEqual(shuffled_result.to_dict(), canonical)


class TestSustainedCriticalEscalatesToShutdown(unittest.TestCase):
    """The dwell window gates SHUTDOWN; the step latches after recovery."""

    def test_critical_past_dwell_triggers_latched_shutdown(self):
        events = [
            threshold("cpu_temp", "v1", 0, 80, 90, "C"),
            reading("cpu_temp", 0, 40.0),
            *[reading("cpu_temp", t, 95.0) for t in range(1, 7)],
            reading("cpu_temp", 7, 40.0),
        ]
        result = run_machine(events, slice_seconds=1.0, critical_dwell_seconds=5.0)

        shutdowns = [
            action for action in result.actions if action.kind == ActionKind.SHUTDOWN
        ]
        self.assertEqual(len(shutdowns), 1)
        self.assertEqual(shutdowns[0].phase, "trigger")
        self.assertEqual(shutdowns[0].at, parse_time(5))
        self.assertEqual(shutdowns[0].sensor, "cpu_temp")

        throttles = [
            action for action in result.actions
            if action.kind == ActionKind.THROTTLE and action.phase == "trigger"
        ]
        self.assertEqual(len(throttles), 1)
        self.assertEqual(throttles[0].at, parse_time(1))
        self.assertFalse(result.summary.throttle_released)

        self.assertTrue(slice_starting_at(result, 5).sustained_critical)
        # Sensor readings recover at t=7 ...
        last_slice = result.slices[-1]
        self.assertEqual(last_slice.health, Health.OK)
        # ... but the shutdown step is latched for the offline decision log.
        self.assertEqual(last_slice.required_action, ActionKind.SHUTDOWN)
        self.assertTrue(result.summary.shutdown_triggered)


# ---------------------------------------------------------------------------
# Required scenario 2: stale / old recovery events and reordering
# ---------------------------------------------------------------------------

class TestStaleRecovery(unittest.TestCase):
    """An old recovery arriving last must not clear a newer critical."""

    def setUp(self):
        # Input list order is the unstable arrival order: the t=30 critical
        # arrives first, the old t=10 critical and the t=20 recovery for
        # the previous episode arrive later (recovery arrives last).
        self.events = [
            alarm("cpu_temp", 30, "critical", "ep-2"),
            alarm("cpu_temp", 10, "critical", "ep-1"),
            alarm("cpu_temp", 20, "recovery", "ep-1"),
            threshold("cpu_temp", "v1", 0, 80, 90, "C"),
        ]
        self.config = dict(
            slice_seconds=5.0,
            critical_dwell_seconds=100.0,
            stale_after_seconds=1000.0,
        )
        self.result = Reconciler(PolicyConfig(**self.config)).run(self.events)

    def test_event_time_reconstruction_keeps_new_episode_critical(self):
        # Episode ep-1: critical at t=10, recovered at t=20.
        self.assertEqual(
            slice_starting_at(self.result, 10).sensors["cpu_temp"].health,
            Health.CRITICAL,
        )
        self.assertEqual(
            slice_starting_at(self.result, 20).sensors["cpu_temp"].health,
            Health.OK,
        )
        # Episode ep-2 starts at t=30 and the late old recovery (t=20) is
        # older than it, so it must not clear the new critical state.
        latest = slice_starting_at(self.result, 30)
        self.assertEqual(latest.sensors["cpu_temp"].health, Health.CRITICAL)
        self.assertEqual(latest.health, Health.CRITICAL)
        self.assertTrue(
            all(
                slice_result.sensors["cpu_temp"].health == Health.CRITICAL
                for slice_result in self.result.slices
                if slice_result.start >= parse_time(30)
            )
        )

    def test_action_edges_follow_episode_boundaries(self):
        edges = [
            (action.kind, action.phase, action.at)
            for action in self.result.actions
        ]
        self.assertIn((ActionKind.THROTTLE, "trigger", parse_time(10)), edges)
        self.assertIn((ActionKind.THROTTLE, "release", parse_time(20)), edges)
        self.assertIn((ActionKind.THROTTLE, "trigger", parse_time(30)), edges)
        self.assertFalse(self.result.summary.shutdown_triggered)

    def test_shuffled_arrival_is_canonical(self):
        canonical = self.result.to_dict()
        for seed in range(8):
            shuffled = Reconciler(PolicyConfig(**self.config)).run(
                shuffle_events(self.events, seed)
            )
            self.assertEqual(shuffled.to_dict(), canonical,
                             "permutation seed %d changed the result" % seed)

    def test_tracker_guard_rejects_recovery_older_than_onset(self):
        """Direct guard for streaming/late application of recovery events."""
        notes = []
        tracker = SensorTracker("cpu_temp", ThresholdRegistry([]), notes)
        tracker.apply_alarm(AlarmEvent("cpu_temp", parse_time(10), "critical", "ep-1"))
        tracker.apply_alarm(AlarmEvent("cpu_temp", parse_time(20), "recovery", "ep-1"))
        tracker.apply_alarm(AlarmEvent("cpu_temp", parse_time(30), "critical", "ep-2"))
        # Delayed duplicate recovery stamped for the old episode but with a
        # timestamp before the current episode onset.
        tracker.apply_alarm(AlarmEvent("cpu_temp", parse_time(15), "recovery", "ep-1-old"))

        self.assertEqual(tracker.alarm, Health.CRITICAL)
        self.assertEqual(tracker.ignored_stale_recoveries, 1)
        self.assertTrue(
            any(note.kind == "stale_recovery_ignored" for note in notes),
            "a stale recovery note must be recorded",
        )


# ---------------------------------------------------------------------------
# Required scenario 3: unit inconsistency
# ---------------------------------------------------------------------------

class TestUnitInconsistency(unittest.TestCase):
    def test_fahrenheit_readings_are_converted_before_thresholds(self):
        events = [
            threshold("cpu_temp", "v1", 0, 80, 90, "C"),
            threshold("ambient", "v1", 0, 150, 170, "F"),
            reading("cpu_temp", 1, 200.0, unit="F"),   # ~93.33 C -> critical
            reading("cpu_temp", 2, 176.0, unit="F"),   # exactly 80 C -> warning
            reading("cpu_temp", 3, 100.0, unit="rpm"),  # incompatible dimension
            reading("ambient", 1, 90.0, unit="C"),      # 194 F -> critical
        ]
        result = run_machine(events, slice_seconds=1.0, stale_after_seconds=1000.0)

        hot_slice = slice_starting_at(result, 1)
        cpu_hot = hot_slice.sensors["cpu_temp"]
        self.assertEqual(cpu_hot.health, Health.CRITICAL)
        self.assertEqual(cpu_hot.reason, "above_critical")
        self.assertEqual(cpu_hot.detail["version"], "v1")
        self.assertAlmostEqual(cpu_hot.detail["converted_value"],
                               93.3333333333, places=5)

        boundary = slice_starting_at(result, 2).sensors["cpu_temp"]
        self.assertEqual(boundary.health, Health.WARNING)
        self.assertEqual(boundary.reason, "above_warning")

        mismatch = slice_starting_at(result, 3).sensors["cpu_temp"]
        self.assertEqual(mismatch.health, Health.UNKNOWN)
        self.assertEqual(mismatch.reason, "unit_mismatch")
        self.assertEqual(result.summary.unit_issues, 1)
        self.assertTrue(any(note.kind == "unit_mismatch" for note in result.notes))

        ambient = slice_starting_at(result, 1).sensors["ambient"]
        self.assertEqual(ambient.health, Health.CRITICAL)
        self.assertAlmostEqual(ambient.detail["converted_value"], 194.0, places=6)


# ---------------------------------------------------------------------------
# Required scenario 4: multiple sensor conflicts + missing sensors
# ---------------------------------------------------------------------------

class TestSensorConflict(unittest.TestCase):
    def setUp(self):
        self.events = [
            threshold("cpu_temp", "v1", 0, 80, 90, "C"),
            threshold("inlet_temp", "v1", 0, 55, 70, "C"),
            threshold("psu_temp", "v1", 0, 60, 75, "C"),  # never reports
            reading("cpu_temp", 0, 40.0),
            reading("inlet_temp", 0, 25.0),
            reading("cpu_temp", 1, 95.0),                  # critical
            reading("inlet_temp", 1, 25.0),
            reading("cpu_temp", 2, 95.0),                  # critical
            reading("inlet_temp", 2, 60.0),                # warning
            reading("cpu_temp", 3, 40.0),
            reading("inlet_temp", 3, 25.0),
        ]
        self.result = run_machine(
            self.events, slice_seconds=1.0,
            critical_dwell_seconds=100.0, stale_after_seconds=1000.0,
        )

    def test_critical_outranks_warning_and_unknown(self):
        conflict = slice_starting_at(self.result, 2)
        self.assertEqual(conflict.health, Health.CRITICAL)
        self.assertEqual(conflict.critical_sensors, ["cpu_temp"])
        self.assertEqual(conflict.warning_sensors, ["inlet_temp"])
        self.assertEqual(conflict.unknown_sensors, ["psu_temp"])
        self.assertEqual(conflict.required_action, ActionKind.THROTTLE)

    def test_missing_sensor_keeps_aggregate_uncertain_after_recovery(self):
        recovered = slice_starting_at(self.result, 3)
        self.assertEqual(recovered.sensors["cpu_temp"].health, Health.OK)
        self.assertEqual(recovered.sensors["inlet_temp"].health, Health.OK)
        self.assertEqual(recovered.sensors["psu_temp"].health, Health.UNKNOWN)
        # Missing is not normal: aggregate must stay UNKNOWN ...
        self.assertEqual(recovered.health, Health.UNKNOWN)
        # ... and the conservative policy keeps a throttle step active.
        self.assertEqual(recovered.required_action, ActionKind.THROTTLE)

    def test_single_throttle_episode_for_mixed_conflict(self):
        triggers = [
            action for action in self.result.actions
            if action.kind == ActionKind.THROTTLE and action.phase == "trigger"
        ]
        releases = [
            action for action in self.result.actions
            if action.kind == ActionKind.THROTTLE and action.phase == "release"
        ]
        self.assertEqual(len(triggers), 1)
        self.assertEqual(triggers[0].at, parse_time(0))  # psu missing from start
        self.assertEqual(releases, [])
        self.assertFalse(self.result.summary.shutdown_triggered)
        self.assertEqual(self.result.summary.missing_sensor_slices, 4)


class TestMissingSensorIsUncertain(unittest.TestCase):
    def test_threshold_defined_sensor_without_samples_is_unknown(self):
        events = [threshold("fan_rpm", "v1", 0, 100.0, 200.0, "rpm")]
        result = Reconciler(PolicyConfig(slice_seconds=5.0)).run(events)

        self.assertEqual(len(result.slices), 1)
        snapshot = result.slices[0].sensors["fan_rpm"]
        self.assertEqual(snapshot.health, Health.UNKNOWN)
        self.assertEqual(snapshot.reason, "no_reading")
        self.assertEqual(result.slices[0].health, Health.UNKNOWN)
        self.assertEqual(result.slices[0].required_action, ActionKind.THROTTLE)
        self.assertTrue(result.summary.final_health == Health.UNKNOWN)

    def test_stale_sample_becomes_unknown(self):
        events = [
            threshold("cpu_temp", "v1", 0, 80, 90, "C"),
            reading("cpu_temp", 0, 40.0),
        ]
        result = run_machine(
            events, slice_seconds=1.0, stale_after_seconds=2.0,
        )
        # Grid covers t=0..1 (one slice); the single reading is fresh enough.
        self.assertEqual(result.slices[0].sensors["cpu_temp"].health, Health.OK)

        events_long = events + [reading("cpu_temp", 20, 40.0)]
        result_long = run_machine(
            events_long, slice_seconds=5.0, stale_after_seconds=3.0,
        )
        stale_slice = slice_starting_at(result_long, 5)
        self.assertEqual(stale_slice.sensors["cpu_temp"].health, Health.UNKNOWN)
        self.assertEqual(stale_slice.sensors["cpu_temp"].reason, "stale_sample")


# ---------------------------------------------------------------------------
# Threshold versioning must not apply retroactively
# ---------------------------------------------------------------------------

class TestThresholdVersioning(unittest.TestCase):
    def test_update_applies_only_to_later_samples(self):
        events = [
            threshold("cpu_temp", "v1", 0, 80.0, 90.0, "C"),
            threshold("cpu_temp", "v2", 10, 90.0, 100.0, "C"),
            reading("cpu_temp", 5, 95.0),   # judged under v1 -> critical
            reading("cpu_temp", 15, 95.0),  # judged under v2 -> warning
        ]
        result = run_machine(
            events, slice_seconds=5.0,
            critical_dwell_seconds=100.0, stale_after_seconds=1000.0,
        )

        old_sample = slice_starting_at(result, 5).sensors["cpu_temp"]
        self.assertEqual(old_sample.detail["version"], "v1")
        self.assertEqual(old_sample.health, Health.CRITICAL)

        new_sample = slice_starting_at(result, 15).sensors["cpu_temp"]
        self.assertEqual(new_sample.detail["version"], "v2")
        self.assertEqual(new_sample.health, Health.WARNING)

    def test_versioned_result_is_shuffle_invariant(self):
        events = [
            threshold("cpu_temp", "v1", 0, 80.0, 90.0, "C"),
            threshold("cpu_temp", "v2", 10, 90.0, 100.0, "C"),
            reading("cpu_temp", 5, 95.0),
            reading("cpu_temp", 15, 95.0),
            alarm("cpu_temp", 12, "warning"),
        ]
        config = dict(slice_seconds=5.0, critical_dwell_seconds=100.0,
                      stale_after_seconds=1000.0)
        canonical = Reconciler(PolicyConfig(**config)).run(events).to_dict()
        for seed in range(5):
            shuffled = Reconciler(PolicyConfig(**config)).run(
                shuffle_events(events, seed)
            ).to_dict()
            self.assertEqual(shuffled, canonical)


# ---------------------------------------------------------------------------
# CLI / file IO and README contract
# ---------------------------------------------------------------------------

class TestCliAndFiles(unittest.TestCase):
    def test_cli_json_end_to_end(self):
        payload = {
            "config": {
                "slice_seconds": 1.0,
                "critical_dwell_seconds": 5.0,
            },
            "events": [
                threshold("cpu_temp", "v1", 0, 80, 90),
                reading("cpu_temp", 0, 40.0),
                reading("cpu_temp", 1, 95.0),
                reading("cpu_temp", 2, 70.0),
            ],
        }
        with tempfile.TemporaryDirectory() as tmp:
            input_path = os.path.join(tmp, "events.json")
            output_path = os.path.join(tmp, "result.json")
            with open(input_path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle)
            return_code = main(["--input", input_path, "--output", output_path])
            self.assertEqual(return_code, 0)
            with open(output_path, encoding="utf-8") as handle:
                data = json.load(handle)
            self.assertEqual(data["summary"]["slice_count"], 3)
            self.assertTrue(
                any(action["kind"] == "THROTTLE" and action["phase"] == "trigger"
                    for action in data["actions"])
            )
            self.assertFalse(data["summary"]["shutdown_triggered"])

    def test_jsonl_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "events.jsonl")
            lines = [
                json.dumps(threshold("cpu_temp", "v1", 0, 80, 90)),
                json.dumps(reading("cpu_temp", 1, 95)),
            ]
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("\n".join(lines) + "\n")
            result = run_file(path, {"slice_seconds": 1.0,
                                      "critical_dwell_seconds": 5.0})
            self.assertEqual(result.slices[0].sensors["cpu_temp"].health,
                             Health.CRITICAL)


class TestReadmeContract(unittest.TestCase):
    def test_readme_documents_priority_and_uncertainty(self):
        readme_path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), os.pardir, "README.md",
        )
        with open(readme_path, encoding="utf-8") as handle:
            text = handle.read()
        for token in [
            "UNKNOWN",
            "优先级",
            "不确定",
            "恢复",
            "单位",
            "阈值版本",
            "python -m unittest",
            "3.8",
        ]:
            self.assertIn(token, text, "README is missing required content: %r" % token)


if __name__ == "__main__":
    unittest.main(verbosity=2)
