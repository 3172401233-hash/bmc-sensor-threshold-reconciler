"""Tests for the rack-level cross-BMC reconciliation engine.

Covers the acceptance-critical properties from the task brief:

* multiple BMCs / sensor classes fuse into one node view;
* a missing CPU sensor is masked neither by UNKNOWN folding nor by the
  absence of a direct reading -- redundant BMC alarms and correlated
  memory/power evidence still trigger protection;
* a short synchronized common-mode spike produces zero throttles while a
  sustained common event coalesces into one budgeted rack message;
* unknown sensors stay UNKNOWN (never OK);
* explicit/auto clock-skew handling;
* critical -> action latency stays within 2 s;
* input permutation does not change the canonical result;
* the replay CLI works end to end.
"""

import json
import os
import random
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from bmc_reconciler.__main__ import main as cli_main
from bmc_reconciler.rack import (
    RackConfig,
    RackGuard,
    canonical_sensor,
    parse_raw_event,
    replay,
)
from bmc_reconciler.models import Health
from bmc_reconciler.timeutil import format_time


T0 = datetime(2026, 12, 9, 0, 0, 0, tzinfo=timezone.utc)


def iso(seconds):
    return format_time(T0 + timedelta(seconds=float(seconds)))


def threshold(node="node-7", bmc=None, sensor="cpu_temp", cls="cpu",
              warning=80.0, critical=90.0, unit="C", effective=0.0,
              rack="rack-0", version="v1"):
    return {
        "type": "threshold", "rack_id": rack, "node_id": node,
        "bmc_id": bmc or "bmc-%s" % node, "sensor": sensor,
        "sensor_class": cls, "version": version,
        "effective_at": iso(effective), "warning": warning,
        "critical": critical, "unit": unit,
    }


def reading(node, sensor, value, at, cls=None, unit="C", quality="good",
            bmc=None, rack="rack-0", channel=None):
    event = {
        "type": "reading", "rack_id": rack, "node_id": node,
        "bmc_id": bmc or "bmc-%s" % node, "sensor": sensor,
        "ts": iso(at), "value": value, "unit": unit, "quality": quality,
    }
    if cls:
        event["sensor_class"] = cls
    if channel:
        event["channel"] = channel
    return event


def alarm(node, severity, at, alarm_id, bmc=None, sensor="cpu_temp",
          cls="cpu", rack="rack-0"):
    return {
        "type": "alarm", "rack_id": rack, "node_id": node,
        "bmc_id": bmc or "bmc-%s" % node, "sensor": sensor,
        "sensor_class": cls, "ts": iso(at), "severity": severity,
        "alarm_id": alarm_id,
    }


def trigger_messages(report, kind="THROTTLE"):
    return [m for m in report.messages
            if m.phase == "trigger" and m.kind == kind]


def rel_at(message):
    return (message.at - T0).total_seconds()


def masked_incident_events(node="node-7", with_redundant_alarm=False):
    """A real sustained overheat whose primary CPU sensor goes blind."""
    events = [
        threshold(node, sensor="cpu_temp", cls="cpu", warning=80, critical=90),
        threshold(node, sensor="mem_temp", cls="memory", warning=75, critical=85),
        threshold(node, sensor="psu_temp", cls="power", warning=60, critical=75),
    ]
    for at in (0, 5, 10, 15, 19):
        events.append(reading(node, "cpu_temp", 45.0, at, cls="cpu"))
        events.append(reading(node, "mem_temp", 40.0, at, cls="memory"))
        events.append(reading(node, "psu_temp", 40.0, at, cls="power"))
    for at in range(20, 40):
        if at <= 34:
            events.append(reading(node, "cpu_temp", None, at, cls="cpu",
                                  quality="missing"))
        else:
            events.append(reading(node, "cpu_temp", 46.0, at, cls="cpu"))
        if at >= 35:
            mem_value, psu_value = 42.0, 42.0
        else:
            mem_value = 86.0 if at == 20 else 88.0
            psu_value = 63.0 if at == 20 else 78.0
        events.append(reading(node, "mem_temp", mem_value, at, cls="memory"))
        events.append(reading(node, "psu_temp", psu_value, at, cls="power"))
    if with_redundant_alarm:
        events.append(alarm(node, "critical", 20, "rmc-%s-crit" % node,
                            bmc="bmc-rmc"))
        events.append(alarm(node, "recovery", 38, "rmc-%s-crit" % node,
                            bmc="bmc-rmc"))
    return events


class TestSensorCanonicalization(unittest.TestCase):
    def test_names_and_topology(self):
        name, cls, embedded = canonical_sensor("node7.cpu_temp")
        self.assertEqual(name, "cpu_temp")
        self.assertEqual(cls, "cpu")
        self.assertEqual(embedded, "node-7")

        name, cls, embedded = canonical_sensor("CPU Temp")
        self.assertEqual(name, "cpu_temp")
        self.assertEqual(cls, "cpu")
        self.assertIsNone(embedded)

        name, cls, _ = canonical_sensor("DIMM Temperature")
        self.assertEqual(name, "mem_temp")
        self.assertEqual(cls, "memory")

        name, cls, _ = canonical_sensor("PSU Power", explicit_class="power")
        self.assertEqual(name, "psu_power")
        self.assertEqual(cls, "power")

    def test_explicit_topology_fields_win(self):
        event = parse_raw_event(
            {"type": "reading", "rack_id": "r1", "node_id": "n9",
             "bmc_id": "bmc9", "sensor": "cpu_temp", "ts": iso(1),
             "value": 40}, 0)
        self.assertEqual(event.sensor_key, "r1|n9|cpu_temp")
        self.assertEqual(event.bmc_id, "bmc9")


class TestMaskedOverheatFusion(unittest.TestCase):
    CONFIG = RackConfig(clock_sync="none", shutdown_dwell_seconds=30.0,
                        release_confirm_seconds=2.0)

    def test_correlated_peers_detect_masked_cpu(self):
        report = replay(masked_incident_events(with_redundant_alarm=False),
                        config=self.CONFIG)
        throttles = trigger_messages(report)
        self.assertEqual(len(throttles), 1,
                         "masked real overheat must produce one throttle")
        message = throttles[0]
        self.assertEqual(message.targets, ["node-7"])
        self.assertAlmostEqual(rel_at(message), 20.0, delta=0.01)
        self.assertIsNotNone(message.latency_seconds)
        self.assertLessEqual(message.latency_seconds, 2.0)
        self.assertIn("correlation", message.reason)
        self.assertEqual(trigger_messages(report, "SHUTDOWN"), [])
        releases = [m for m in report.messages if m.phase == "release"]
        self.assertEqual(len(releases), 1)
        self.assertEqual(releases[0].targets, ["node-7"])

    def test_redundant_bmc_alarm_covers_missing_primary(self):
        report = replay(masked_incident_events(with_redundant_alarm=True),
                        config=self.CONFIG)
        throttles = trigger_messages(report)
        self.assertEqual(len(throttles), 1)
        message = throttles[0]
        self.assertEqual(message.targets, ["node-7"])
        channels = {ev.get("channel") for ev in message.evidence}
        self.assertIn("bmc-rmc", channels)
        # The fused CPU logical sensor is CRITICAL thanks to the RMC channel,
        # so the missing primary reading never hides the episode.
        node = next(n for n in report.to_dict()["nodes"]
                    if n["node_id"] == "node-7")
        self.assertIn("cpu_temp", node["sensor_health"])

    def test_missing_sensor_view_is_unknown_not_ok(self):
        guard = RackGuard(RackConfig(clock_sync="none"))
        events = masked_incident_events(with_redundant_alarm=False)
        cutoff = T0 + timedelta(seconds=20)
        for index, raw in enumerate(events):
            parsed_event = parse_raw_event(raw, index, {})
            if parsed_event.true_at > cutoff:
                break
            guard.ingest_parsed(parsed_event, evaluate=False)
        guard.evaluate(cutoff)
        node = guard.nodes["rack-0|node-7"]
        cpu_key = "rack-0|node-7|cpu_temp"
        view = node.sensors[cpu_key].evaluate(
            T0 + timedelta(seconds=20), 8.0)
        self.assertEqual(view.health.value, "UNKNOWN")
        self.assertIn(view.reason, ("reading_missing", "quality_missing"))
        assessment = node.assessment
        self.assertEqual(assessment["level"].value, "CRITICAL")
        self.assertTrue(assessment["inferred_masked"])
        self.assertTrue(assessment["strong"])


class TestUnknownSensorPolicy(unittest.TestCase):
    def _events(self):
        return [
            threshold("node-0", sensor="cpu_temp"),
            reading("node-0", "cpu_temp", None, 0, quality="missing"),
            reading("node-0", "cpu_temp", None, 1, quality="missing"),
        ]

    def test_unknown_is_first_class_and_watch_default_no_action(self):
        report = replay(self._events(), config=RackConfig(clock_sync="none"))
        node = report.to_dict()["nodes"][0]
        self.assertEqual(node["health"], "UNKNOWN")
        self.assertEqual(trigger_messages(report), [])

    def test_unknown_action_throttle_is_conservative_option(self):
        report = replay(self._events(),
                        config=RackConfig(clock_sync="none",
                                          unknown_action="throttle"))
        throttles = trigger_messages(report)
        self.assertEqual(len(throttles), 1)
        self.assertEqual(throttles[0].targets, ["node-0"])


class TestCommonModeCorrelation(unittest.TestCase):
    NODES = ["node-%d" % i for i in range(6)]

    def _spike_events(self, duration_start=10, duration_end=14):
        events = [threshold(node) for node in self.NODES]
        events.append(threshold("rack", bmc="bmc-rack", sensor="inlet_temp",
                                cls="inlet", warning=35, critical=45))
        for at in range(0, duration_end + 2):
            inlet = 27.0
            if duration_start <= at <= duration_end:
                inlet = 46.0 if at in (duration_start + 1, duration_end - 1) \
                    else 40.0
            events.append(reading("rack", "inlet_temp", inlet, at, cls="inlet",
                                   bmc="bmc-rack", rack="rack-0"))
            for node in self.NODES:
                if duration_start <= at <= duration_end:
                    # Marginal, synchronized, short critical touch.
                    cpu_value = {duration_start: 90.5,
                                 duration_start + 1: 92.0,
                                 duration_start + 2: 92.5,
                                 duration_end - 1: 92.0,
                                 duration_end: 88.0}.get(at, 91.0)
                else:
                    cpu_value = 45.0
                events.append(reading(node, "cpu_temp", cpu_value, at,
                                      cls="cpu"))
                events.append(reading(node, "mem_temp",
                                      82.0 if duration_start <= at <= duration_end
                                      else 40.0, at, cls="memory"))
        return events

    def test_short_common_spike_emits_zero_protection(self):
        report = replay(self._spike_events(),
                        config=RackConfig(clock_sync="none",
                                          common_hold_seconds=6.0))
        self.assertEqual(trigger_messages(report), [],
                         "short synchronized spike must not throttle any node")
        self.assertEqual(trigger_messages(report, "SHUTDOWN"), [])
        kinds = {note["kind"] for note in report.notes}
        self.assertIn("rack_common_transient_watch", kinds)
        self.assertIn("common_transient_cancelled", kinds)
        self.assertGreaterEqual(report.budget_report()["cancelled_common_holds"],
                                len(self.NODES))
        watch = next(note for note in report.notes
                     if note["kind"] == "rack_common_transient_watch")
        self.assertGreaterEqual(len(watch["detail"]["participants"]),
                                len(self.NODES))

    def test_sustained_common_event_coalesces_into_one_rack_message(self):
        events = self._spike_events(duration_start=10, duration_end=22)
        report = replay(events, config=RackConfig(clock_sync="none",
                                                  common_hold_seconds=4.0,
                                                  critical_confirm_seconds=1.0))
        throttles = trigger_messages(report)
        rack_messages = [m for m in throttles if m.scope == "rack"]
        self.assertEqual(len(rack_messages), 1,
                         "fan-out must coalesce to a single rack control message")
        self.assertEqual(sorted(rack_messages[0].targets), sorted(self.NODES))
        self.assertGreaterEqual(report.budget_report()["coalesced_groups"], 1)
        # No per-node duplicate storms.
        node_scoped = [m for m in throttles if m.scope == "node"]
        self.assertEqual(node_scoped, [])


class TestControlBudgetGovernor(unittest.TestCase):
    def test_quota_pressure_merges_instead_of_dropping(self):
        guard = RackGuard(RackConfig(clock_sync="none",
                                     control_max_messages_per_window=1,
                                     control_window_seconds=1.0))
        now = T0 + timedelta(seconds=100)
        window = guard.governor._window_index(now)
        guard.governor.window_counts[window] = 1
        requests = [
            {"rack_id": "rack-0", "node_id": "node-%d" % i,
             "kind": "THROTTLE", "reason": "r%d" % i, "evidence": [],
             "latency_seconds": 0.0}
            for i in range(8)
        ]
        messages = guard.governor.plan(now, "rack-0", requests, [])
        self.assertLessEqual(len(messages), 1)
        self.assertEqual(messages[0].scope, "rack")
        self.assertEqual(len(messages[0].targets), 8)
        self.assertEqual(guard.governor.budget_merges, 1)

    def test_state_is_bounded_per_entity(self):
        report = replay(masked_incident_events(),
                        config=RackConfig(clock_sync="none"))
        budget = report.budget_report()
        self.assertLess(budget["retained_state_records"], 5000)
        self.assertEqual(budget["tracked_nodes"], 1)
        self.assertEqual(budget["tracked_sensors"], 3)


class TestCriticalLatency(unittest.TestCase):
    def test_single_sensor_sustained_critical_acts_within_2s(self):
        events = [threshold("node-0")]
        for at, value in [(0, 40.0), (1, 95.0), (2, 96.0), (3, 96.0),
                          (4, 45.0)]:
            events.append(reading("node-0", "cpu_temp", value, at, cls="cpu"))
        report = replay(events, config=RackConfig(clock_sync="none",
                                                  critical_confirm_seconds=1.0,
                                                  release_confirm_seconds=1.0))
        throttles = trigger_messages(report)
        self.assertEqual(len(throttles), 1)
        self.assertLessEqual(throttles[0].latency_seconds, 2.0)
        # First critical sample at t=1; confirmation/action at the next bucket
        # lands at t=2 -- reaction latency <= 2 s.
        self.assertLessEqual(rel_at(throttles[0]) - 1.0, 2.0)


class TestClockSkew(unittest.TestCase):
    def test_explicit_offsets_align_action_times(self):
        # BMC clock is 10 s fast: reported stamp = true + 10.
        offset = 10.0
        events = [
            threshold("node-0", bmc="bmc-node-0", effective=0),
            reading("node-0", "cpu_temp", 45.0, 0, cls="cpu",
                    bmc="bmc-node-0"),
        ]
        # Critical at true t=5 stamped on the skewed clock.
        events.append({
            "type": "reading", "rack_id": "rack-0", "node_id": "node-0",
            "bmc_id": "bmc-node-0", "sensor": "cpu_temp", "sensor_class": "cpu",
            "ts": iso(5 + offset), "value": 96.0, "unit": "C",
            "quality": "good",
        })
        events.append({
            "type": "reading", "rack_id": "rack-0", "node_id": "node-0",
            "bmc_id": "bmc-node-0", "sensor": "cpu_temp", "sensor_class": "cpu",
            "ts": iso(6 + offset), "value": 97.0, "unit": "C",
            "quality": "good",
        })
        config = RackConfig(clock_sync="explicit",
                            clock_offsets={"bmc-node-0": offset},
                            critical_confirm_seconds=1.0)
        report = replay(events, config=config)
        throttles = trigger_messages(report)
        self.assertEqual(len(throttles), 1)
        self.assertAlmostEqual(rel_at(throttles[0]), 6.0, delta=0.05)

    def test_auto_alignment_recovers_synchronized_cluster(self):
        events = []
        offsets = {"bmc-n1": 7.0, "bmc-n2": -6.0, "bmc-n3": 2.0,
                   "bmc-n4": -1.0}
        for node, bmc in [("node-1", "bmc-n1"), ("node-2", "bmc-n2"),
                          ("node-3", "bmc-n3"), ("node-4", "bmc-n4")]:
            events.append(threshold(node, bmc=bmc))
        # Synchronized marginal spike at true t=40 across four skewed BMCs.
        for at in range(38, 46):
            for node, bmc in [("node-1", "bmc-n1"), ("node-2", "bmc-n2"),
                              ("node-3", "bmc-n3"), ("node-4", "bmc-n4")]:
                value = 92.0 if 40 <= at <= 43 else 45.0
                events.append({
                    "type": "reading", "rack_id": "rack-0", "node_id": node,
                    "bmc_id": bmc, "sensor": "cpu_temp", "sensor_class": "cpu",
                    "ts": iso(at + offsets[bmc]), "value": value, "unit": "C",
                    "quality": "good",
                })
        report = replay(events, config=RackConfig(clock_sync="auto",
                                                  common_hold_seconds=6.0))
        self.assertEqual(trigger_messages(report), [])
        clock = report.to_dict()["clock"]
        # Relative skew among the four BMCs is recovered tightly.
        estimated = clock["offsets"]
        errors = [estimated[b] - offsets[b] for b in offsets if b in estimated]
        bias = sorted(errors)[len(errors) // 2]
        relative_mae = sum(abs(e - bias) for e in errors) / len(errors)
        self.assertLess(relative_mae, 1.0)


class TestShuffleInvariance(unittest.TestCase):
    def test_permutation_canonical(self):
        events = masked_incident_events(with_redundant_alarm=True)
        events += TestCommonModeCorrelation()._spike_events()
        config = RackConfig(clock_sync="none")
        canonical = replay(events, config=config).to_dict()
        for seed in range(4):
            shuffled = list(events)
            random.Random(100 + seed).shuffle(shuffled)
            result = replay(shuffled, config=RackConfig(clock_sync="none")).to_dict()
            self.assertEqual(result["actions"], canonical["actions"],
                             "action stream differs for permutation seed %d" % seed)
            self.assertEqual(result["summary"], canonical["summary"])
            self.assertEqual(result["budget"], canonical["budget"])


class TestRackCli(unittest.TestCase):
    def test_replay_subcommand_writes_json(self):
        payload = {"config": {"clock_sync": "none"},
                   "events": masked_incident_events()}
        with tempfile.TemporaryDirectory() as tmp:
            input_path = os.path.join(tmp, "rack.json")
            output_path = os.path.join(tmp, "rack_result.json")
            with open(input_path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle)
            return_code = cli_main(["replay", "--input", input_path,
                                     "--output", output_path])
            self.assertEqual(return_code, 0)
            with open(output_path, encoding="utf-8") as handle:
                data = json.load(handle)
            self.assertEqual(data["schema"], "bmc-rack-reconciler/2")
            self.assertTrue(any(a["kind"] == "THROTTLE" and
                                a["phase"] == "trigger" for a in data["actions"]))

    def test_default_input_routes_rich_stream_to_rack_engine(self):
        payload = {"events": masked_incident_events()}
        with tempfile.TemporaryDirectory() as tmp:
            input_path = os.path.join(tmp, "rich.json")
            with open(input_path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle)
            # No subcommand and no --output: rich schema is auto-routed to
            # the rack engine and prints JSON to stdout (smoke test only).
            return_code = cli_main(["--input", input_path])
            self.assertEqual(return_code, 0)


class TestShippedExampleArtifact(unittest.TestCase):
    def test_rack_example_replays_to_intended_outcome(self):
        example_path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), os.pardir,
            "examples", "rack_events.json")
        with open(example_path, encoding="utf-8") as handle:
            payload = json.load(handle)
        report = replay(payload["events"], config=RackConfig.from_dict(
            payload.get("config") or {}))
        summary = report.to_dict()["summary"]
        # node-1 masked overheat + node-2 sustained event each trigger and
        # release once; the node-2..5 common spike is fully cancelled.
        self.assertEqual(summary["throttle_triggers"], 2)
        self.assertEqual(summary["shutdown_triggers"], 0)
        self.assertEqual(summary["releases"], 2)
        self.assertEqual(summary["common_transient_cancellations"], 4)
        self.assertEqual(trigger_messages(report, "SHUTDOWN"), [])
        watch = [n for n in report.notes
                 if n["kind"] == "rack_common_transient_watch"]
        self.assertEqual(len(watch), 1)


class TestLateRecoveryStreamingGuard(unittest.TestCase):
    """A stale recovery arriving after a newer critical must not clear it."""

    def test_delayed_old_recovery_is_rejected(self):
        guard = RackGuard(RackConfig(clock_sync="none"))
        new_critical = {
            "type": "alarm", "rack_id": "rack-0", "node_id": "node-0",
            "bmc_id": "bmc-node-0", "sensor": "cpu_temp", "sensor_class": "cpu",
            "ts": iso(30), "severity": "critical", "alarm_id": "ep-2",
        }
        old_recovery = {
            "type": "alarm", "rack_id": "rack-0", "node_id": "node-0",
            "bmc_id": "bmc-node-0", "sensor": "cpu_temp", "sensor_class": "cpu",
            # Event time older than the active ep-2 onset, delivered late.
            "ts": iso(15), "severity": "recovery", "alarm_id": "ep-1-old",
        }
        first_messages = guard.ingest(new_critical)
        second_messages = guard.ingest(old_recovery)

        self.assertEqual(len(first_messages), 1)
        self.assertEqual(first_messages[0].kind, "THROTTLE")
        self.assertEqual(rel_at(first_messages[0]), 30.0)
        self.assertEqual(second_messages, [])
        self.assertTrue(
            any(note["kind"] == "stale_recovery_ignored" for note in guard.notes))
        sensor = guard.nodes["rack-0|node-0"].sensors["rack-0|node-0|cpu_temp"]
        self.assertEqual(sensor.alarms["bmc-node-0"]["health"], Health.CRITICAL)
        self.assertEqual(sensor.stale_recoveries, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
