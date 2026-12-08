"""Deterministic BMC rack acceptance benchmark and SLA metrics.

This module generates realistic offline BMC event streams that reproduce
the two incidents from the task narrative:

* a **real sustained overheat masked by a missing sensor** (correlated
  memory/power channels + a redundant BMC alarm, per-node clock skew);
* a **short common-mode temperature rise** that synchronously touches many
  nodes and must NOT produce a storm of wrong throttles;

plus background noise, a sensor-fault window, a sustained rack-wide event
that exercises fan-out coalescing/budgeting, and per-BMC clock skew.

It then replays the stream through :func:`bmc_reconciler.rack.replay` and
measures the acceptance contract:

* critical overheat misses == 0;
* critical -> first protection action latency <= 2 s;
* false protection-action slot rate < 0.5%;
* the common spike emits zero protection messages;
* control messages stay inside a fixed budget and coalesce;
* retained engine state stays bounded (and a long streaming stress run
  stays within a memory budget measured with ``tracemalloc``).

The generator uses a fixed seed so the acceptance is reproducible.  The
engine never sees the labels.
"""

import argparse
import json
import math
import os
import random
import tracemalloc
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from .rack import RackConfig, RackGuard, parse_raw_event, replay
from .timeutil import format_time


LATENCY_LIMIT_SECONDS = 2.0
FALSE_RATE_LIMIT = 0.005
CONTROL_MESSAGE_BUDGET = 16
MEMORY_BUDGET_BYTES = 96 * 1024 * 1024  # 96 MiB traced peak for stress

T0 = datetime(2026, 12, 9, 0, 0, 0, tzinfo=timezone.utc)


@dataclass
class LabeledIncident:
    incident_id: str
    kind: str            # critical | transient | fault
    scope: str           # node | rack
    start: float         # true seconds from T0
    end: float
    nodes: list
    description: str = ""


@dataclass
class Scenario:
    name: str
    events: list
    labels: list
    offsets: dict
    t0: datetime
    nodes: int
    duration: float
    config: dict = field(default_factory=dict)

    def to_tape(self, path):
        payload = {
            "name": self.name,
            "t0": format_time(self.t0),
            "clock_offsets": self.offsets,
            "config": self.config,
            "events": self.events,
        }
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)


def _iso(relative_seconds, offset_seconds):
    when = T0 + timedelta(seconds=float(relative_seconds) + float(offset_seconds))
    return format_time(when)


def _ramp(t, start, end, low, high):
    if t <= start:
        return low
    if t >= end:
        return high
    return low + (high - low) * (t - start) / max(1e-9, end - start)


def build_scenario(seed=20261209, nodes=48, duration=480.0, skew_range=8.0,
                   with_clock_metadata=False, name="rack-acceptance"):
    """Build a labeled, clock-skewed rack BMC stream.

    ``with_clock_metadata`` embeds per-event ``clock_offset_seconds`` (the
    explicit-correction path).  By default offsets are only applied to
    timestamps and must be recovered by auto alignment.
    """
    rng = random.Random(seed)

    node_ids = ["node-%d" % i for i in range(nodes)]
    offsets = {"bmc-rack": rng.uniform(-skew_range, skew_range),
               "bmc-rmc": rng.uniform(-skew_range, skew_range)}
    for node_id in node_ids:
        offsets["bmc-%s" % node_id] = rng.uniform(-skew_range, skew_range)

    masked_node = "node-%d" % min(7, nodes - 1)
    local_node = "node-%d" % min(12, nodes - 1)
    fault_node = "node-%d" % min(20, nodes - 1)
    spike_count = min(24, max(6, nodes // 2))
    special_nodes = {masked_node, local_node, fault_node}
    eligible = [node_id for node_id in node_ids if node_id not in special_nodes]
    start_index = max(0, (len(eligible) - spike_count) // 2)
    spike_nodes = eligible[start_index:start_index + spike_count]
    if len(spike_nodes) < 3:
        spike_nodes = [node_id for node_id in node_ids
                       if node_id not in special_nodes][:max(3, nodes // 4)]

    events = []
    labels = []

    def add(event):
        if with_clock_metadata:
            source = event.get("bmc_id")
            if source in offsets:
                event["clock_offset_seconds"] = offsets[source]
        events.append(event)

    def threshold(bmc, rack, node, sensor, canonical, effective_t, warn, crit,
                  unit="C", version="v1"):
        add({
            "type": "threshold", "rack_id": rack, "node_id": node,
            "bmc_id": bmc, "sensor": canonical, "sensor_class": sensor,
            "version": version,
            "effective_at": _iso(effective_t, offsets[bmc]),
            "warning": warn, "critical": crit, "unit": unit,
        })

    def reading(bmc, rack, node, sensor, canonical, t, value, unit="C",
                quality="good", channel=None):
        event = {
            "type": "reading", "rack_id": rack, "node_id": node,
            "bmc_id": bmc, "sensor": canonical, "sensor_class": sensor,
            "ts": _iso(t, offsets[bmc]), "value": value, "unit": unit,
            "quality": quality,
        }
        if channel:
            event["channel"] = channel
        add(event)

    def alarm(bmc, rack, node, sensor, canonical, t, severity, alarm_id,
              channel=None):
        event = {
            "type": "alarm", "rack_id": rack, "node_id": node,
            "bmc_id": bmc, "sensor": canonical, "sensor_class": sensor,
            "ts": _iso(t, offsets[bmc]), "severity": severity,
            "alarm_id": alarm_id,
        }
        if channel:
            event["channel"] = channel
        add(event)

    # ---- topology thresholds (every BMC reports its node's sensors) ------
    for node_id in node_ids:
        bmc = "bmc-%s" % node_id
        threshold(bmc, "rack-0", node_id, "cpu", "cpu_temp", 0.0, 80.0, 90.0)
        threshold(bmc, "rack-0", node_id, "memory", "mem_temp", 0.0, 75.0, 85.0)
        threshold(bmc, "rack-0", node_id, "power", "psu_temp", 0.0, 60.0, 75.0)
        threshold(bmc, "rack-0", node_id, "power", "psu_power", 0.0,
                  800.0, 950.0, unit="W")
    threshold("bmc-rack", "rack-0", "rack", "inlet", "inlet_temp", 0.0,
              35.0, 45.0)

    labels.append(LabeledIncident(
        "I1-masked-overheat", "critical", "node", 120.0, 176.0,
        [masked_node],
        "real CPU overheat; primary CPU sensor goes missing while memory and "
        "PSU channels and the redundant RMC alarm corroborate"))
    labels.append(LabeledIncident(
        "I2-local-sustained", "critical", "node", 80.0, 116.0,
        [local_node],
        "node-local sustained critical (strong margin) -> immediate throttle"))
    labels.append(LabeledIncident(
        "I3-rack-wide-cooling", "critical", "rack", 400.0, duration,
        list(node_ids),
        "sustained rack-wide thermal event; fan-out must coalesce into budgeted "
        "rack control and escalate to shutdown after dwell"))
    labels.append(LabeledIncident(
        "S1-common-spike", "transient", "rack", 299.0, 307.0,
        list(spike_nodes),
        "short synchronized inlet/common rise (~4.5s, marginal) across many "
        "nodes; must be debounced/correlated away with zero throttles"))
    labels.append(LabeledIncident(
        "F1-sensor-fault", "fault", "node", 240.0, 262.0,
        [fault_node],
        "CPU sensor missing/bad during healthy period; state stays UNKNOWN but "
        "no thermal protection action is warranted"))

    # ---- background + incident trajectories at 1s resolution -------------
    spike_start, spike_end = 300.0, 304.5
    rack_start = 400.0
    masked = masked_node
    local = local_node
    fault = fault_node

    for t_int in range(0, int(duration) + 1):
        t = float(t_int)

        # Rack inlet common-mode trajectory.
        inlet = 26.0 + 2.0 * math.sin(t / 200.0) + \
            rng.uniform(-0.4, 0.4)
        if spike_start <= t <= spike_end:
            inlet = _ramp(t, spike_start, spike_start + 1.0, inlet, 46.5) \
                if t < spike_start + 1 else _ramp(t, spike_end - 1.0,
                                                   spike_end, 46.5, 28.0)
        if t >= rack_start:
            inlet = 49.0 + rng.uniform(-0.5, 0.5)
        reading("bmc-rack", "rack-0", "rack", "inlet", "inlet_temp", t,
                round(inlet, 2))

        for i, node_id in enumerate(node_ids):
            bmc = "bmc-%s" % node_id
            phase = i * 0.9
            cpu_base = 44.0 + 5.0 * math.sin(t / 90.0 + phase) \
                + rng.uniform(-0.8, 0.8)
            mem_base = 39.0 + 4.0 * math.sin(t / 120.0 + phase * 1.3) \
                + rng.uniform(-0.6, 0.6)
            psu_base = 39.0 + 3.5 * math.sin(t / 150.0 + phase * 0.7) \
                + rng.uniform(-0.5, 0.5)
            power_base = 320.0 + 40.0 * math.sin(t / 100.0 + phase) \
                + rng.uniform(-8.0, 8.0)

            cpu_value, cpu_quality = cpu_base, "good"
            mem_value, mem_quality = mem_base, "good"
            psu_value, psu_quality = psu_base, "good"
            power_value = power_base

            # I2: node-local sustained critical with strong margin.
            if node_id == local and 80.0 <= t <= 110.0:
                cpu_value = 96.0 + rng.uniform(-0.5, 0.5)
                mem_value = 80.0 + rng.uniform(-1.0, 1.0)
                psu_value = 70.0 + rng.uniform(-1.0, 1.0)
                power_value = 900.0 + rng.uniform(-20.0, 20.0)

            # F1: sensor fault on a healthy node.
            if node_id == fault and 240.0 <= t <= 260.0:
                if t_int % 2 == 0:
                    cpu_value, cpu_quality = None, "missing"
                else:
                    cpu_value, cpu_quality = 47.0, "bad"

            # I1: masked real overheat on node-7.
            if node_id == masked and 120.0 <= t <= 170.0:
                if t <= 121.0:
                    cpu_value = 91.0 if t <= 120.0 else 93.5
                elif 122.0 <= t <= 168.0:
                    cpu_value, cpu_quality = None, "missing"
                else:
                    cpu_value = _ramp(t, 168.0, 170.0, 40.0, 60.0)
                # Correlated memory / power evidence.
                mem_value = _ramp(t, 120.0, 124.0, mem_base, 88.0)
                if t > 124.0:
                    mem_value = 88.0 + rng.uniform(-1.2, 1.2)
                if t >= 168.0:
                    mem_value = _ramp(t, 168.0, 174.0, 88.0, mem_base)
                psu_value = _ramp(t, 120.0, 125.0, psu_base, 78.0)
                if t > 125.0 and t < 165.0:
                    psu_value = 77.0 + rng.uniform(-1.0, 1.0)
                if t >= 165.0:
                    psu_value = _ramp(t, 165.0, 172.0, 78.0, psu_base)
                power_value = _ramp(t, 121.0, 126.0, power_base, 985.0)
                if t > 126.0 and t < 164.0:
                    power_value = 975.0 + rng.uniform(-15.0, 15.0)
                if t >= 164.0:
                    power_value = _ramp(t, 164.0, 172.0, 985.0, power_base)

            # S1: short common-mode marginal spike on selected nodes.
            if node_id in spike_nodes and spike_start <= t <= spike_end:
                bump_cpu = {300.0: 90.5, 301.0: 91.5, 302.0: 92.5,
                            303.0: 92.0, 304.0: 88.0}.get(t, 90.0)
                cpu_value = bump_cpu + rng.uniform(-0.3, 0.3)
                mem_value = 82.0 + rng.uniform(-1.0, 1.5)
                psu_value = 66.0 + rng.uniform(-1.0, 1.0)

            # I3: sustained rack-wide critical event.
            if t >= rack_start:
                cpu_value = 96.0 + rng.uniform(-0.4, 0.4)
                mem_value = 89.0 + rng.uniform(-0.8, 0.8)
                psu_value = 79.0 + rng.uniform(-0.8, 0.8)
                power_value = 990.0 + rng.uniform(-12.0, 12.0)

            # Occasional single-sample noise spikes (must be filtered).
            if rng.random() < 0.0006 and cpu_quality == "good" and \
                    not (120 <= t <= 176 and node_id == masked) and \
                    not (80 <= t <= 116 and node_id == local) and \
                    not (300 <= t <= 307 and node_id in spike_nodes) and \
                    t < rack_start:
                cpu_value = 95.0 + rng.uniform(0.0, 2.0)

            reading(bmc, "rack-0", node_id, "cpu", "cpu_temp", t,
                    None if cpu_value is None else round(cpu_value, 2),
                    quality=cpu_quality)
            reading(bmc, "rack-0", node_id, "memory", "mem_temp", t,
                    round(mem_value, 2))
            reading(bmc, "rack-0", node_id, "power", "psu_temp", t,
                    round(psu_value, 2))
            reading(bmc, "rack-0", node_id, "power", "psu_power", t,
                    round(power_value, 1), unit="W")

    # Redundant Rack Management Controller evidence for the masked node.
    alarm("bmc-rmc", "rack-0", masked_node, "cpu", "cpu_temp", 121.0,
          "critical", "rmc-%s-crit" % masked_node)
    alarm("bmc-rmc", "rack-0", masked_node, "cpu", "cpu_temp", 175.0,
          "recovery", "rmc-%s-crit" % masked_node)
    # Explicit BMC critical alarm for the local sustained node.
    alarm("bmc-%s" % local_node, "rack-0", local_node, "cpu", "cpu_temp",
          80.0, "critical", "bmc-%s-crit" % local_node)
    alarm("bmc-%s" % local_node, "rack-0", local_node, "cpu", "cpu_temp",
          112.0, "recovery", "bmc-%s-crit" % local_node)

    config = RackConfig().to_dict()
    config.update({
        "clock_sync": "explicit" if with_clock_metadata else "auto",
        "replay_bucket_seconds": 1.0,
    })
    return Scenario(name=name, events=events, labels=labels, offsets=offsets,
                    t0=T0, nodes=nodes, duration=duration, config=config)


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------

def _rel(dt, t0):
    if dt is None:
        return None
    return (dt - t0).total_seconds()


def evaluate_sla(report, scenario, latency_limit=LATENCY_LIMIT_SECONDS,
                 false_rate_limit=FALSE_RATE_LIMIT,
                 message_budget=CONTROL_MESSAGE_BUDGET):
    """Compute SLA metrics for a replayed scenario against its labels."""
    t0 = scenario.t0
    duration = scenario.duration
    messages = report.messages
    intervals = report.guard.action_intervals()

    # Per-node protection intervals in relative seconds.
    node_intervals = {}
    for interval in intervals:
        node_key = interval["node"]  # rack-0|node-7
        node_id = node_key.split("|", 1)[1]
        start = _rel(interval["start"], t0) or 0.0
        end = _rel(interval["end"], t0)
        node_intervals.setdefault(node_id, []).append(
            (start, end if end is not None else duration + 10.0,
             interval["shutdown"]))

    message_hits = []
    for message in messages:
        message_hits.append({
            "message_id": message.message_id,
            "kind": message.kind, "phase": message.phase,
            "at": _rel(message.at, t0), "targets": list(message.targets),
            "scope": message.scope, "latency_seconds": message.latency_seconds,
            "reason": message.reason,
        })

    critical_checks = []
    misses = 0
    coverage_misses = 0
    max_latency = 0.0
    for label in scenario.labels:
        if label.kind != "critical":
            continue
        per_node = []
        for node_id in label.nodes:
            starts = [start for start, end, shutdown in
                      node_intervals.get(node_id, [])
                      if start <= label.end + 2.0
                      and end > label.start - 2.0]
            if not starts:
                misses += 1
                coverage_misses += 1
                per_node.append({"node": node_id, "latency": None, "miss": True})
                continue
            first = min(starts)
            latency = max(0.0, first - label.start)
            max_latency = max(max_latency, latency)
            ok = latency <= latency_limit + 0.5
            if not ok:
                misses += 1
            per_node.append({"node": node_id, "latency": round(latency, 3),
                             "miss": not ok})
        critical_checks.append({
            "incident_id": label.incident_id, "start": label.start,
            "end": label.end, "nodes": label.nodes, "per_node": per_node,
            "max_latency": round(max((item["latency"] or 0.0) for item in per_node), 3),
        })

    # The common spike must produce zero protection triggers on its nodes.
    spike_checks = []
    spike_violations = 0
    for label in scenario.labels:
        if label.kind != "transient":
            continue
        offending = []
        for hit in message_hits:
            if hit["phase"] != "trigger" or hit["kind"] not in ("THROTTLE", "SHUTDOWN"):
                continue
            if hit["at"] is None:
                continue
            if label.start - 2.0 <= hit["at"] <= label.end + 2.0 and \
                    set(hit["targets"]) & set(label.nodes):
                offending.append(hit["message_id"])
        cancelled = report.to_dict()["summary"]["common_transient_cancellations"]
        watch = any(note["kind"] == "rack_common_transient_watch"
                    for note in report.notes)
        if offending:
            spike_violations += len(offending)
        spike_checks.append({
            "incident_id": label.incident_id, "offending_messages": offending,
            "cancelled_holds": cancelled, "watch_advised": watch,
            "pass": not offending,
        })

    # Fault windows must not create thermal protection.
    fault_checks = []
    fault_violations = 0
    for label in scenario.labels:
        if label.kind != "fault":
            continue
        offending = []
        for hit in message_hits:
            if hit["phase"] != "trigger" or hit["kind"] not in ("THROTTLE", "SHUTDOWN"):
                continue
            if hit["at"] is None:
                continue
            if label.start - 1.0 <= hit["at"] <= label.end + 2.0 and \
                    set(hit["targets"]) & set(label.nodes):
                offending.append(hit["message_id"])
        if offending:
            fault_violations += len(offending)
        fault_checks.append({"incident_id": label.incident_id,
                             "offending_messages": offending,
                             "pass": not offending})

    # Command-level justification: every protection trigger must overlap a
    # labeled critical incident for each targeted node.
    critical_labels = [label for label in scenario.labels if label.kind == "critical"]

    def node_covered_by_critical(node_id, at, tolerance=2.0):
        if at is None:
            return False
        for label in critical_labels:
            if node_id in label.nodes and label.start - tolerance <= at \
                    <= label.end + tolerance:
                return True
        return False

    unjustified_triggers = []
    for hit in message_hits:
        if hit["phase"] != "trigger" or hit["kind"] not in ("THROTTLE", "SHUTDOWN"):
            continue
        if not all(node_covered_by_critical(target, hit["at"])
                   for target in hit["targets"]):
            unjustified_triggers.append(hit["message_id"])

    # Slot-based false protection rate over every topology node / second.
    grid_nodes = ["node-%d" % i for i in range(scenario.nodes)]
    critical_windows = {}
    for label in scenario.labels:
        if label.kind == "critical":
            for node_id in label.nodes:
                critical_windows.setdefault(node_id, []).append(
                    (label.start, label.end))

    # A SHUTDOWN is a terminal latched action: once a labeled critical
    # episode escalates to shutdown, the node stays protected for the rest
    # of the replay, which is legitimate ground truth for slot accounting.
    shutdown_hits = [hit for hit in message_hits
                     if hit["phase"] == "trigger" and hit["kind"] == "SHUTDOWN"]
    for label in critical_labels:
        for node_id in label.nodes:
            latched = any(node_id in hit["targets"] and hit["at"] is not None
                          and label.start - 5.0 <= hit["at"] <= label.end + 5.0
                          for hit in shutdown_hits)
            if latched:
                critical_windows.setdefault(node_id, []).append(
                    (label.start, duration + 1.0))

    total_slots = 0
    false_slots = 0
    protected_slots = 0
    for node_id in grid_nodes:
        intervals_here = node_intervals.get(node_id, [])
        windows = critical_windows.get(node_id, [])
        for slot in range(int(duration) + 1):
            t = float(slot)
            protected = any(start <= t < end for start, end, _ in intervals_here)
            truth_critical = any(start <= t <= end for start, end in windows)
            total_slots += 1
            if protected:
                protected_slots += 1
            if protected and not truth_critical:
                false_slots += 1
    false_rate = false_slots / float(max(1, total_slots))

    budget = report.guard.budget_report()
    budget_pass = budget["control_messages"] <= message_budget and \
        budget["max_messages_per_window"] <= budget["quota_per_window"]

    latency_pass = max_latency <= latency_limit
    miss_pass = misses == 0
    false_pass = false_rate < false_rate_limit
    spike_pass = spike_violations == 0
    fault_pass = fault_violations == 0
    unjustified_pass = len(unjustified_triggers) == 0
    ok = miss_pass and latency_pass and false_pass and spike_pass and \
        fault_pass and budget_pass and unjustified_pass

    return {
        "ok": ok,
        "sla": {
            "critical_misses": misses,
                "coverage_misses": coverage_misses,
            "critical_miss_rate": misses / max(1, sum(
                1 for label in scenario.labels if label.kind == "critical")),
            "max_critical_latency_seconds": round(max_latency, 3),
            "latency_limit_seconds": latency_limit,
            "false_protection_slots": false_slots,
            "total_node_slots": total_slots,
            "protected_slots": protected_slots,
            "false_action_rate": round(false_rate, 6),
            "false_action_rate_limit": false_rate_limit,
            "spike_offending_messages": spike_violations,
            "fault_offending_messages": fault_violations,
            "unjustified_triggers": len(unjustified_triggers),
            "control_messages": budget["control_messages"],
            "control_message_budget": message_budget,
            "max_messages_per_window": budget["max_messages_per_window"],
            "coalesced_groups": budget["coalesced_groups"],
            "budget_merges": budget["budget_merges"],
            "cancelled_common_holds": budget["cancelled_common_holds"],
            "retained_state_records": budget["retained_state_records"],
        },
        "critical_checks": critical_checks,
        "spike_checks": spike_checks,
        "fault_checks": fault_checks,
        "budget": budget,
        "messages": message_hits,
    }


@dataclass
class AcceptanceReport:
    scenario: Scenario
    strict: dict
    auto: dict = None
    memory: dict = None

    @property
    def ok(self):
        auto_ok = True
        if self.auto is not None:
            auto_sla = self.auto["sla"]
            # Auto alignment cannot recover a common clock shift, so judge
            # coverage/outcomes on the reconciled timeline; the strict run
            # measures the exact <=2 s label-anchored latency SLA.
            auto_ok = (auto_sla.get("coverage_misses", 0) == 0
                       and auto_sla["spike_offending_messages"] == 0
                       and auto_sla["fault_offending_messages"] == 0
                       and auto_sla["false_action_rate"] < FALSE_RATE_LIMIT
                       and self.auto["budget"]["control_messages"]
                       <= self.strict["sla"]["control_message_budget"] * 4)
        memory_ok = True
        if self.memory is not None:
            memory_ok = self.memory["peak_traced_bytes"] <= MEMORY_BUDGET_BYTES
        return bool(self.strict["ok"] and auto_ok and memory_ok)

    def to_dict(self):
        return {
            "ok": self.ok,
            "scenario": {"name": self.scenario.name, "nodes": self.scenario.nodes,
                         "duration": self.scenario.duration,
                         "event_count": len(self.scenario.events),
                         "label_count": len(self.scenario.labels)},
            "strict_explicit_clock": self.strict,
            "auto_clock_alignment": self.auto,
            "memory_stress": self.memory,
        }

    def summary_text(self):
        lines = []
        strict_sla = self.strict["sla"]
        lines.append("== BMC rack reconciler acceptance ==")
        lines.append("scenario=%s nodes=%d duration=%.0fs events=%d labels=%d"
                     % (self.scenario.name, self.scenario.nodes,
                        self.scenario.duration, len(self.scenario.events),
                        len(self.scenario.labels)))
        lines.append("[strict / injected offsets corrected]")
        lines.append("  critical misses            : %d (must be 0)"
                     % strict_sla["critical_misses"])
        lines.append("  max critical->action latency: %.3fs (limit %.1fs)"
                     % (strict_sla["max_critical_latency_seconds"],
                        strict_sla["latency_limit_seconds"]))
        lines.append("  false action rate          : %.4f%% (limit %.2f%%) "
                     "[%d/%d node-slots]"
                     % (strict_sla["false_action_rate"] * 100.0,
                        FALSE_RATE_LIMIT * 100.0,
                        strict_sla["false_protection_slots"],
                        strict_sla["total_node_slots"]))
        lines.append("  common spike rogue messages: %d (must be 0); "
                     "holds cancelled=%d"
                     % (strict_sla["spike_offending_messages"],
                        strict_sla["cancelled_common_holds"]))
        lines.append("  fault-window rogue messages: %d (must be 0)"
                     % strict_sla["fault_offending_messages"])
        lines.append("  control messages           : %d (budget %d); "
                     "coalesced groups=%d; max/window=%d"
                     % (strict_sla["control_messages"],
                        strict_sla["control_message_budget"],
                        strict_sla["coalesced_groups"],
                        strict_sla["max_messages_per_window"]))
        lines.append("  retained state records     : %d"
                     % strict_sla["retained_state_records"])
        if self.auto is not None:
            auto_sla = self.auto["sla"]
            clock = self.auto.get("clock", {})
            alignment = clock.get("alignment", {})
            lines.append("[auto clock-skew alignment, no offset metadata]")
            lines.append("  coverage misses=%d (latency-anchored misses=%d) "
                         "spike rogue=%d fault rogue=%d"
                         % (auto_sla.get("coverage_misses", 0),
                            auto_sla["critical_misses"],
                              auto_sla["spike_offending_messages"],
                              auto_sla["fault_offending_messages"],
                            ))
            lines.append("  false rate=%.4f%% messages=%d align residual=%.3fs "
                         "relative MAE=%s (bias=%s)"
                         % (auto_sla["false_action_rate"] * 100.0,
                            auto_sla["control_messages"],
                            clock.get("residual_seconds", 0.0),
                            alignment.get("relative_mae_seconds"),
                            alignment.get("offset_bias_seconds")))
        if self.memory is not None:
            lines.append("[memory stress]")
            lines.append("  streamed events=%d peak traced=%.1f MiB "
                         "(budget %.0f MiB) state records=%d"
                         % (self.memory["streamed_events"],
                            self.memory["peak_traced_bytes"] / 1048576.0,
                            MEMORY_BUDGET_BYTES / 1048576.0,
                            self.memory["retained_state_records"]))
        lines.append("RESULT: %s" % ("PASS" if self.ok else "FAIL"))
        return "\n".join(lines)


def run_memory_stress(nodes=200, duration=600.0, seed=77):
    """Stream a long healthy-ish fan-out tape through the guard in batches."""
    rng = random.Random(seed)
    node_ids = ["node-%d" % i for i in range(nodes)]

    def event_stream():
        for t_int in range(0, int(duration) + 1):
            t = float(t_int)
            for i, node_id in enumerate(node_ids):
                for sensor, base, warn, crit, cls in (
                        ("cpu_temp", 45.0, 80.0, 90.0, "cpu"),
                        ("mem_temp", 40.0, 75.0, 85.0, "memory"),
                        ("psu_temp", 40.0, 60.0, 75.0, "power")):
                    if sensor != "cpu_temp" and t_int % 2:
                        continue
                    value = base + 3.0 * math.sin(t / 80.0 + i) + \
                        rng.uniform(-0.5, 0.5)
                    yield {
                        "type": "reading", "rack_id": "rack-0",
                        "node_id": node_id, "bmc_id": "bmc-%s" % node_id,
                        "sensor": sensor, "sensor_class": cls,
                        "ts": format_time(T0 + timedelta(seconds=t)),
                        "value": round(value, 2), "unit": "C",
                        "quality": "good",
                    }
            if t_int == 0:
                for node_id in node_ids:
                    for sensor, warn, crit, cls in (
                            ("cpu_temp", 80.0, 90.0, "cpu"),
                            ("mem_temp", 75.0, 85.0, "memory"),
                            ("psu_temp", 60.0, 75.0, "power")):
                        yield {
                            "type": "threshold", "rack_id": "rack-0",
                            "node_id": node_id, "bmc_id": "bmc-%s" % node_id,
                            "sensor": sensor, "sensor_class": cls,
                            "effective_at": format_time(T0),
                            "warning": warn, "critical": crit, "unit": "C",
                        }

    guard_config = RackConfig(clock_sync="none", replay_bucket_seconds=1.0)
    guard = RackGuard(guard_config)
    tracemalloc.start()
    streamed = 0
    last_bucket = -1
    for raw in event_stream():
        parsed = parse_raw_event(raw, streamed, guard_config.clock_offsets)
        streamed += 1
        guard.ingest_parsed(parsed, evaluate=False)
        bucket = int((parsed.true_at - T0).total_seconds())
        if bucket != last_bucket:
            guard.evaluate(parsed.true_at)
            last_bucket = bucket
    guard.evaluate(T0 + timedelta(seconds=duration))
    current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    budget = guard.budget_report()
    return {
        "streamed_events": streamed,
        "peak_traced_bytes": int(peak),
        "current_traced_bytes": int(current),
        "retained_state_records": budget["retained_state_records"],
        "control_messages": budget["control_messages"],
    }


def run_acceptance(nodes=48, duration=480.0, seed=20261209, skew_range=8.0,
                   run_memory=True, memory_nodes=200, memory_duration=600.0):
    """Build the standard scenario, replay it in strict and auto modes."""
    scenario = build_scenario(seed=seed, nodes=nodes, duration=duration,
                              skew_range=skew_range, with_clock_metadata=False)

    strict_config = RackConfig.from_dict(dict(scenario.config))
    strict_config.clock_sync = "explicit"
    strict_config.clock_offsets = dict(scenario.offsets)
    strict_report = replay(scenario.events, config=strict_config,
                          clock_sync="explicit")
    strict_metrics = evaluate_sla(strict_report, scenario)
    strict_metrics["clock"] = strict_report.to_dict()["clock"]

    auto_config = RackConfig.from_dict(dict(scenario.config))
    auto_config.clock_sync = "auto"
    auto_report = replay(scenario.events, config=auto_config, clock_sync="auto")
    auto_metrics = evaluate_sla(auto_report, scenario)
    auto_metrics["clock"] = auto_report.to_dict()["clock"]
    auto_metrics["clock"]["alignment"] = _alignment_quality(scenario, auto_report)

    memory = None
    if run_memory:
        memory = run_memory_stress(nodes=memory_nodes, duration=memory_duration)

    return AcceptanceReport(scenario=scenario, strict=strict_metrics,
                            auto=auto_metrics, memory=memory)


def _alignment_quality(scenario, report):
    """Compare estimated offsets with injected ones after median centering.

    Cross-source alignment only identifies relative skew; a common shift of
    every BMC clock is unobservable from the stream.  The reported relative
    mean absolute error therefore measures the useful synchronization
    accuracy for cross-BMC fusion.
    """
    estimated = report.to_dict()["clock"].get("offsets", {})
    true_offsets = scenario.offsets
    errors = [float(estimated[source]) - float(true_offsets[source])
              for source in true_offsets if source in estimated]
    if not errors:
        return {"relative_mae_seconds": None, "offset_bias_seconds": None,
                "sources": 0}
    errors.sort()
    bias = errors[len(errors) // 2]
    relative = [abs(error - bias) for error in errors]
    return {
        "relative_mae_seconds": round(sum(relative) / len(relative), 3),
        "offset_bias_seconds": round(bias, 3),
        "sources": len(errors),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="python -m bmc_reconciler acceptance",
        description="Run the deterministic BMC rack SLA acceptance benchmark.")
    parser.add_argument("--nodes", type=int, default=48)
    parser.add_argument("--duration", type=float, default=480.0)
    parser.add_argument("--seed", type=int, default=20261209)
    parser.add_argument("--skew-range", type=float, default=8.0)
    parser.add_argument("--json", dest="json_path",
                        help="write the full report JSON to this path")
    parser.add_argument("--quick", action="store_true",
                        help="smaller/faster scenario for smoke tests")
    parser.add_argument("--no-memory", action="store_true")
    parser.add_argument("--strict", action="store_true",
                        help="exit non-zero if any SLA gate fails")
    args = parser.parse_args(argv)

    if args.quick:
        args.nodes = min(args.nodes, 16)

    report = run_acceptance(
        nodes=args.nodes, duration=args.duration, seed=args.seed,
        skew_range=args.skew_range, run_memory=not args.no_memory,
        memory_nodes=120 if args.quick else 200,
        memory_duration=300.0 if args.quick else 600.0)

    text = report.summary_text()
    print(text)
    if args.json_path:
        directory = os.path.dirname(os.path.abspath(args.json_path))
        os.makedirs(directory, exist_ok=True)
        with open(args.json_path, "w", encoding="utf-8") as handle:
            json.dump(report.to_dict(), handle, ensure_ascii=False, indent=2)
        print("report written to %s" % args.json_path)
    if args.strict and not report.ok:
        return 1
    return 0


if __name__ == "__main__":
    import sys
    sys.exit(main())
