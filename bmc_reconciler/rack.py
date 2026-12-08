"""Rack-level cross-BMC evidence fusion and protection coordinator.

While :mod:`bmc_reconciler.engine` models a single sensor's threshold and
recovery ordering, this module solves the rack-wide problem described by
the task:

* several BMCs report CPU / memory / power / inlet sensors for one rack,
  each with its own clock (static skew);
* a missing sensor must never be folded into ``OK`` -- correlated peer
  channels and redundant BMCs still carry evidence;
* a short common-mode thermal rise must not produce a storm of per-node
  throttles (rack correlation gate + confirmation dwell + coalescing);
* a real critical episode is acted on immediately through the strong
  evidence path (critical -> action well under 2 s);
* control output is edge-triggered, coalesced and rate/budget bounded,
  and all retained state is bounded per entity (no event-history growth).

The offline :func:`replay` path reconstructs event time after clock
alignment and is invariant to input permutation.  :class:`RackGuard` can
also be fed events one at a time via :meth:`RackGuard.ingest` for a
streaming deployment.
"""

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Dict, List, Optional, Tuple

from .clock import estimate_offsets, event_offset
from .models import HEALTH_PRIORITY, Health, to_jsonable
from .timeutil import format_time, parse_time
from .units import UnitError, convert_value, normalize_unit


# ---------------------------------------------------------------------------
# Sensor identity / topology canonicalisation
# ---------------------------------------------------------------------------

_CANONICAL_NAMES = {
    "cpu_temp": "cpu_temp", "cputemp": "cpu_temp",
    "cpu_temperature": "cpu_temp", "cpu_temps": "cpu_temp",
    "cpu": "cpu_temp", "core_temp": "cpu_temp", "core_temperature": "cpu_temp",
    "cpu_core_temp": "cpu_temp",
    "mem_temp": "mem_temp", "memory_temp": "mem_temp",
    "memory_temperature": "mem_temp", "mem_temperature": "mem_temp",
    "dimm_temp": "mem_temp", "dimm_temperature": "mem_temp",
    "dimm": "mem_temp", "mem": "mem_temp", "memory": "mem_temp",
    "memory_module_temp": "mem_temp",
    "psu_temp": "psu_temp", "power_supply_temp": "psu_temp",
    "psu_temperature": "psu_temp", "power_supply_temperature": "psu_temp",
    "psu": "psu_temp", "power_supply": "psu_temp",
    "psu_power": "psu_power", "psu_watt": "psu_power", "psu_watts": "psu_power",
    "power_watts": "psu_power", "power_consumption": "psu_power",
    "power": "psu_power", "psu_power_w": "psu_power",
    "inlet_temp": "inlet_temp", "intake_temp": "inlet_temp",
    "inlet_temperature": "inlet_temp", "inlet": "inlet_temp",
    "air_inlet_temp": "inlet_temp", "air_inlet": "inlet_temp",
    "front_inlet_temp": "inlet_temp",
    "outlet_temp": "outlet_temp", "exhaust_temp": "outlet_temp",
    "outlet_temperature": "outlet_temp", "outlet": "outlet_temp",
    "exhaust": "outlet_temp",
    "ambient_temp": "ambient_temp", "ambient_temperature": "ambient_temp",
    "ambient": "ambient_temp", "room_temp": "ambient_temp",
    "room_temperature": "ambient_temp",
    "board_temp": "board_temp", "mainboard_temp": "board_temp",
    "motherboard_temp": "board_temp", "board_temperature": "board_temp",
    "gpu_temp": "gpu_temp", "gpu_temperature": "gpu_temp",
    "fan_rpm": "fan_rpm", "fan_speed": "fan_rpm", "fan": "fan_rpm",
    "fan_speed_rpm": "fan_rpm",
}

_SENSOR_CLASS = {
    "cpu_temp": "cpu", "gpu_temp": "gpu", "mem_temp": "memory",
    "board_temp": "board", "psu_temp": "power", "psu_power": "power",
    "inlet_temp": "inlet", "outlet_temp": "outlet",
    "ambient_temp": "ambient", "fan_rpm": "fan",
}

_THERMAL_CLASSES = {"cpu", "gpu", "memory", "board", "power"}
_RACK_COMMON_CLASSES = {"inlet", "outlet", "ambient"}

_BAD_QUALITY = {
    "missing", "bad", "invalid", "stale", "uncertain", "fault", "error",
    "unavailable", "no_data", "nodata", "failed",
}
_WARNING_SEVERITIES = {"warning", "warn", "w"}
_CRITICAL_SEVERITIES = {"critical", "crit", "fatal", "cr"}
_RECOVERY_SEVERITIES = {
    "recovery", "recover", "recovered", "clear", "cleared", "ok",
    "normal", "healthy", "deassert", "deasserted",
}

_KIND_RANK = {"threshold": 0, "reading": 1, "alarm": 2}


def _slug(text):
    if text is None:
        return ""
    out = []
    for char in str(text).strip().lower():
        if char.isalnum():
            out.append(char)
        else:
            out.append("_")
    slug = "".join(out)
    while "__" in slug:
        slug = slug.replace("__", "_")
    return slug.strip("_")


def _extract_node_from_name(name):
    """Pull a node id out of names like ``node7.cpu_temp`` / ``host-3-cpu``."""
    import re
    text = str(name)
    patterns = [
        r"(?:node|host|server|chassis|blade)[_\-\s]*0*(\d+)",
        r"(?:^|[^a-z])n0*(\d+)[._\-/]",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if match:
            return "node-%d" % int(match.group(1))
    return None


def canonical_sensor(raw_name, explicit_class=None):
    """Return ``(canonical_name, sensor_class, embedded_node)``."""
    embedded_node = _extract_node_from_name(raw_name)
    slug = _slug(raw_name)
    canonical = _CANONICAL_NAMES.get(slug)
    if canonical is None:
        # Strip a leading node/rack token and try again.
        tokens = [token for token in slug.split("_") if token]
        for cut in range(len(tokens)):
            tail = "_".join(tokens[cut + 1:])
            if tail in _CANONICAL_NAMES:
                canonical = _CANONICAL_NAMES[tail]
                break
        if canonical is None:
            canonical = slug or "sensor"
    sensor_class = str(explicit_class or "").strip().lower()
    if not sensor_class:
        sensor_class = _SENSOR_CLASS.get(canonical, "other")
    else:
        class_aliases = {
            "cpu": "cpu", "gpu": "gpu",
            "mem": "memory", "memory": "memory", "dimm": "memory",
            "memorymodule": "memory", "dimmtemperature": "memory",
            "psu": "power", "power": "power", "powersupply": "power",
            "psutemperature": "power", "psupower": "power",
            "inlet": "inlet", "intake": "inlet", "intaketemp": "inlet",
            "outlet": "outlet", "exhaust": "outlet",
            "ambient": "ambient", "room": "ambient", "roomtemp": "ambient",
            "fan": "fan", "rpm": "fan", "fanspeed": "fan",
            "board": "board", "mainboard": "board", "motherboard": "board",
        }
        sensor_class = class_aliases.get(_slug(sensor_class), sensor_class)
    return canonical, sensor_class, embedded_node


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass
class RackConfig:
    """Tunables for fusion, debounce, correlation and budgets."""

    stale_after_seconds: float = 8.0
    critical_confirm_seconds: float = 1.0
    warning_confirm_seconds: float = 3.0
    release_confirm_seconds: float = 3.0
    severe_margin_c: float = 5.0
    unknown_action: str = "watch"  # watch | throttle | none
    shutdown_dwell_seconds: float = 15.0
    correlation_window_seconds: float = 12.0
    common_min_nodes: int = 4
    common_ratio: float = 0.25
    onset_spread_seconds: float = 6.0
    common_hold_seconds: float = 6.0
    common_require_inlet: bool = False
    coalesce_min_nodes: int = 2
    control_max_messages_per_window: int = 32
    control_window_seconds: float = 1.0
    history_per_node: int = 32
    action_log_limit: int = 200000
    clock_sync: str = "auto"  # auto | explicit | none
    clock_cluster_gap_seconds: float = 20.0
    clock_offsets: Dict[str, float] = field(default_factory=dict)
    expected_nodes: Optional[int] = None
    latency_budget_seconds: float = 2.0
    # Offline replay evaluates same-bucket events together so a fan-out burst
    # whose corrected timestamps scatter by clock residual still coalesces
    # into budgeted rack messages.  Streaming ingest evaluates per event.
    replay_bucket_seconds: float = 1.0

    @classmethod
    def from_dict(cls, data):
        data = data or {}
        known = {field.name for field in cls.__dataclass_fields__.values()}
        kwargs = {key: value for key, value in data.items() if key in known}
        if "clock_offsets" in kwargs and kwargs["clock_offsets"] is not None:
            kwargs["clock_offsets"] = {
                str(key): float(value) for key, value in kwargs["clock_offsets"].items()
            }
        config = cls(**kwargs)
        if config.unknown_action not in ("watch", "throttle", "none"):
            raise ValueError("unknown_action must be watch/throttle/none, got %r"
                             % config.unknown_action)
        for name in ("stale_after_seconds", "critical_confirm_seconds",
                     "warning_confirm_seconds", "release_confirm_seconds",
                     "shutdown_dwell_seconds", "correlation_window_seconds",
                     "common_hold_seconds", "control_window_seconds"):
            if float(getattr(config, name)) < 0:
                raise ValueError("%s must be non-negative" % name)
        return config

    def to_dict(self):
        return {key: value for key, value in self.__dict__.items()}


# ---------------------------------------------------------------------------
# Parsed event
# ---------------------------------------------------------------------------

@dataclass
class ParsedEvent:
    index: int
    kind: str  # threshold | reading | alarm
    raw: Dict[str, Any]
    rack_id: str
    node_id: str
    bmc_id: str
    channel: str
    sensor_key: str
    sensor_name: str
    sensor_class: str
    reported_at: Any
    true_at: Any = None
    clock_offset: float = 0.0
    seq: Optional[int] = None
    # payload
    value: Optional[float] = None
    unit: Optional[str] = "C"
    quality: str = "good"
    severity: Optional[str] = None
    alarm_id: Optional[str] = None
    version: Optional[str] = None
    effective_at: Any = None
    warning: Optional[float] = None
    critical: Optional[float] = None
    severe: Optional[float] = None


def _first_present(raw, names, default=None):
    for name in names:
        if name in raw and raw[name] is not None:
            return raw[name]
    return default


def parse_raw_event(raw, index=0, config_offsets=None):
    """Parse one raw dict into a :class:`ParsedEvent` (times still reported)."""
    if not isinstance(raw, dict):
        raise TypeError("event must be a dict, got %s" % type(raw).__name__)

    event_type = str(raw.get("type") or raw.get("event_type") or "reading").strip().lower()
    if event_type in ("threshold", "threshold_version", "threshold_update", "limits"):
        kind = "threshold"
    elif event_type in ("reading", "sample", "measurement", "metric", "telemetry"):
        kind = "reading"
    elif event_type in ("alarm", "notification", "event", "alert", "trap"):
        kind = "alarm"
    else:
        raise ValueError("unknown event type %r" % event_type)

    raw_sensor = str(_first_present(raw, ("sensor", "sensor_id", "sensor_name",
                                          "name", "metric", "point"), "sensor"))
    canonical_name, sensor_class, embedded_node = canonical_sensor(
        raw_sensor, raw.get("sensor_class") or raw.get("class"))

    rack_id = str(_first_present(raw, ("rack_id", "rack", "rack_name", "cabinet"),
                                 "rack-0"))
    node_id = _first_present(raw, ("node_id", "node", "node_name", "host",
                                   "host_id", "hostname", "server_id"))
    if node_id is None:
        node_id = embedded_node or "node-0"
    node_id = str(node_id)
    if embedded_node and node_id == "node-0":
        node_id = embedded_node

    bmc_id = str(_first_present(raw, ("bmc_id", "bmc", "bmc_name", "controller",
                                      "controller_id", "source", "reporter"),
                                "%s/%s/bmc" % (rack_id, node_id)))
    channel = str(raw.get("channel") or raw.get("channel_id") or bmc_id)
    sensor_key = "%s|%s|%s" % (rack_id, node_id, canonical_name)

    time_value = _first_present(raw, ("ts", "time", "timestamp", "event_time",
                                      "occurred_at", "observed_at"))
    if kind == "threshold" and time_value is None:
        time_value = raw.get("effective_at", 0)
    reported_at = parse_time(time_value if time_value is not None else 0)

    seq = raw.get("seq", raw.get("sequence", raw.get("event_seq")))
    try:
        seq = int(seq) if seq is not None else None
    except (TypeError, ValueError):
        seq = None

    parsed = ParsedEvent(
        index=index, kind=kind, raw=raw, rack_id=rack_id, node_id=node_id,
        bmc_id=bmc_id, channel=channel, sensor_key=sensor_key,
        sensor_name=canonical_name, sensor_class=sensor_class,
        reported_at=reported_at, seq=seq,
    )
    parsed.clock_offset = float(event_offset(raw, bmc_id, config_offsets))
    parsed.true_at = reported_at - timedelta(seconds=parsed.clock_offset)

    if kind == "threshold":
        unit = normalize_unit(raw.get("unit", "C"))
        parsed.unit = unit
        parsed.version = str(raw.get("version") or raw.get("threshold_version")
                             or "v%d" % index)
        effective = raw.get("effective_at")
        if effective is None:
            effective = raw.get("effective_time", time_value if time_value is not None else 0)
        parsed.effective_at = parse_time(effective)
        parsed.warning = float(raw["warning"])
        parsed.critical = float(raw["critical"])
        if raw.get("severe") is not None:
            parsed.severe = float(raw["severe"])
    elif kind == "reading":
        value = raw.get("value", raw.get("reading", raw.get("v")))
        parsed.value = None if value is None else float(value)
        parsed.unit = raw.get("unit", "C")
        parsed.quality = str(raw.get("quality", "good")).strip().lower()
    else:
        severity = str(_first_present(raw, ("severity", "level", "kind", "state"),
                                      "")).strip().lower()
        if not severity:
            raise ValueError("alarm event for %s is missing severity" % sensor_key)
        parsed.severity = severity
        parsed.alarm_id = raw.get("alarm_id") or raw.get("alarm") or raw.get("id")
        if parsed.alarm_id is not None:
            parsed.alarm_id = str(parsed.alarm_id)
    return parsed


# ---------------------------------------------------------------------------
# Versioned threshold book
# ---------------------------------------------------------------------------

class VersionBook:
    """Time-effective threshold versions keyed by logical sensor key."""

    def __init__(self):
        self._versions = {}  # type: Dict[str, List[ParsedEvent]]

    def add(self, event):
        self._versions.setdefault(event.sensor_key, []).append(event)
        self._versions[event.sensor_key].sort(
            key=lambda item: (item.effective_at, item.index))

    def version_at(self, sensor_key, at):
        chosen = None
        for version in self._versions.get(sensor_key, []):
            if version.effective_at <= at:
                chosen = version
            else:
                break
        return chosen

    def keys(self):
        return set(self._versions.keys())


# ---------------------------------------------------------------------------
# Per-sensor fused state
# ---------------------------------------------------------------------------

@dataclass
class SensorView:
    key: str
    health: Health
    reason: str
    source: str
    evidence: List[Dict[str, Any]] = field(default_factory=list)
    detail: Dict[str, Any] = field(default_factory=dict)


class SensorState:
    def __init__(self, event):
        self.key = event.sensor_key
        self.rack_id = event.rack_id
        self.node_id = event.node_id
        self.name = event.sensor_name
        self.sensor_class = event.sensor_class
        self.measurements = {}  # channel -> dict vote
        self.alarms = {}        # channel -> dict alarm state
        self.last_event_at = None
        self.unit_issues = 0
        self.stale_recoveries = 0

    def apply_reading(self, event, book, notes):
        self.last_event_at = event.true_at
        quality = event.quality or "good"
        channel = event.channel

        if event.value is None or quality in _BAD_QUALITY:
            self.measurements[channel] = {
                "health": Health.UNKNOWN, "reason": "quality_%s" % quality
                if event.value is not None else "reading_missing",
                "at": event.true_at,
                "detail": {"raw_value": event.value, "raw_unit": event.unit,
                           "quality": quality, "channel": channel},
            }
            return

        version = book.version_at(self.key, event.true_at)
        if version is None:
            self.measurements[channel] = {
                "health": Health.UNKNOWN, "reason": "no_threshold_version",
                "at": event.true_at,
                "detail": {"raw_value": event.value, "raw_unit": event.unit,
                           "channel": channel},
            }
            notes.append(self._note("no_threshold_version", event,
                                    "sensor %s has no effective threshold at %s"
                                    % (self.name, format_time(event.true_at))))
            return

        source_unit = event.unit or version.unit
        try:
            converted = convert_value(event.value, source_unit, version.unit)
        except UnitError as exc:
            self.unit_issues += 1
            self.measurements[channel] = {
                "health": Health.UNKNOWN, "reason": "unit_mismatch",
                "at": event.true_at,
                "detail": {"raw_value": event.value, "raw_unit": source_unit,
                           "threshold_unit": version.unit,
                           "version": version.version, "error": str(exc),
                           "channel": channel},
            }
            notes.append(self._note("unit_mismatch", event, str(exc), {
                "raw_value": event.value, "raw_unit": source_unit,
                "threshold_unit": version.unit, "version": version.version}))
            return

        detail = {
            "raw_value": event.value, "raw_unit": source_unit,
            "converted_value": round(converted, 6), "threshold_unit": version.unit,
            "version": version.version, "warning": version.warning,
            "critical": version.critical, "channel": channel,
        }
        if converted >= version.critical:
            health, reason = Health.CRITICAL, "above_critical"
        elif converted >= version.warning:
            health, reason = Health.WARNING, "above_warning"
        else:
            health, reason = Health.OK, "within_limits"
        detail["margin_above_critical"] = round(converted - version.critical, 6)
        self.measurements[channel] = {
            "health": health, "reason": reason, "at": event.true_at, "detail": detail,
        }

    def apply_alarm(self, event, notes):
        self.last_event_at = event.true_at
        severity = (event.severity or "").strip().lower()
        channel = event.channel
        state = self.alarms.setdefault(channel, {
            "health": None, "onset": None, "alarm_id": None, "reason": None})

        if severity in _WARNING_SEVERITIES:
            state["health"] = Health.WARNING
            state["reason"] = "bmc_alarm:warning"
            state["alarm_id"] = event.alarm_id
            if state["onset"] is None or event.true_at < state["onset"]:
                state["onset"] = event.true_at
            return
        if severity in _CRITICAL_SEVERITIES:
            state["health"] = Health.CRITICAL
            state["reason"] = "bmc_alarm:critical"
            state["alarm_id"] = event.alarm_id
            if state["onset"] is None:
                state["onset"] = event.true_at
            else:
                state["onset"] = min(state["onset"], event.true_at)
            return
        if severity in _RECOVERY_SEVERITIES:
            if state["health"] not in (Health.WARNING, Health.CRITICAL) or \
                    state["onset"] is None:
                notes.append(self._note("recovery_without_alarm", event,
                                        "recovery for %s channel %s has no active "
                                        "alarm episode" % (self.name, channel),
                                        {"alarm_id": event.alarm_id}))
                return
            if event.true_at < state["onset"]:
                self.stale_recoveries += 1
                notes.append(self._note(
                    "stale_recovery_ignored", event,
                    "recovery at %s is older than active episode onset %s; kept "
                    "current alarm" % (format_time(event.true_at),
                                       format_time(state["onset"])),
                    {"recovery_id": event.alarm_id,
                     "active_alarm_id": state["alarm_id"],
                     "onset": format_time(state["onset"])}))
                return
            state["health"] = Health.OK
            state["reason"] = "recovered"
            state["onset"] = None
            state["alarm_id"] = event.alarm_id
            return
        notes.append(self._note("unknown_alarm_severity", event,
                                "unknown alarm severity %r" % event.severity))

    def _note(self, kind, event, message, detail=None):
        return {
            "kind": kind, "at": event.true_at, "rack_id": self.rack_id,
            "node_id": self.node_id, "sensor": self.name,
            "bmc_id": event.bmc_id, "message": message, "detail": detail or {},
        }

    def evaluate(self, now, stale_after_seconds):
        votes = []  # (health, source, reason, evidence)
        evidence = []

        for channel, vote in sorted(self.measurements.items()):
            health = vote["health"]
            reason = vote["reason"]
            if health != Health.UNKNOWN and vote.get("at") is not None:
                age = (now - vote["at"]).total_seconds()
                if age > float(stale_after_seconds):
                    health = Health.UNKNOWN
                    reason = "stale_sample"
                    vote = dict(vote)
                    vote["detail"] = dict(vote.get("detail") or {})
                    vote["detail"]["sample_age_seconds"] = round(age, 3)
                    vote["detail"]["last_known_health"] = \
                        self.measurements[channel]["health"].value
            votes.append((health, "measurement", reason, channel))
            if health in (Health.CRITICAL, Health.WARNING):
                evidence.append({
                    "channel": channel, "type": "reading",
                    "at": vote["at"], "health": health.value,
                    "reason": reason, "detail": vote.get("detail", {}),
                })

        for channel, alarm in sorted(self.alarms.items()):
            if alarm["health"] is None:
                continue
            votes.append((alarm["health"], "alarm", alarm["reason"], channel))
            if alarm["health"] in (Health.CRITICAL, Health.WARNING):
                evidence.append({
                    "channel": channel, "type": "alarm",
                    "at": alarm["onset"], "health": alarm["health"].value,
                    "reason": alarm["reason"], "alarm_id": alarm["alarm_id"],
                })

        if not votes:
            return SensorView(self.key, Health.UNKNOWN, "no_data", "none", [],
                              {"sensor": self.name})

        health, source, reason, channel = max(
            votes, key=lambda item: (HEALTH_PRIORITY[item[0]], item[1] == "alarm"))
        detail = {
            "sensor": self.name, "sensor_class": self.sensor_class,
            "votes": [{"channel": ch, "health": h.value, "source": src,
                       "reason": rsn} for h, src, rsn, ch in votes],
            "unit_issues": self.unit_issues,
            "stale_recoveries": self.stale_recoveries,
        }
        return SensorView(self.key, health, reason, source, evidence, detail)


# ---------------------------------------------------------------------------
# Node state
# ---------------------------------------------------------------------------

class NodeState:
    def __init__(self, rack_id, node_id, config):
        self.rack_id = rack_id
        self.node_id = node_id
        self.config = config
        self.sensors = {}  # sensor_key -> SensorState
        self.level = Health.UNKNOWN
        self.prev_level = Health.UNKNOWN
        self.crit_since = None
        self.warn_since = None
        self.release_since = None
        self.episode_onset = None
        self.episode_seq = 0
        self.emitted_tier = 0  # 0 none, 1 throttle, 2 shutdown latched
        self.shutdown_latched = False
        self.held = False
        self.hold_since = None
        self.history = []  # bounded (at, level)
        self.assessment = None

    def sensor(self, event):
        state = self.sensors.get(event.sensor_key)
        if state is None:
            state = SensorState(event)
            self.sensors[event.sensor_key] = state
        return state

    def record_history(self, now):
        self.history.append((now, self.level.value))
        if len(self.history) > self.config.history_per_node:
            del self.history[:len(self.history) - self.config.history_per_node]


# ---------------------------------------------------------------------------
# Rack correlation / common-mode detector
# ---------------------------------------------------------------------------

@dataclass
class RackPattern:
    rack_id: str
    common: bool
    participants: List[str]
    spread_seconds: float
    inlet_level: Optional[str]
    reason: str


class RackCoordinator:
    def __init__(self, rack_id, config):
        self.rack_id = rack_id
        self.config = config
        self.onset_records = []  # (at, node_id, level, strong) bounded by TTL
        self.pattern = None
        self.watch_advised = False
        self.cancelled_holds = 0
        self.watch_note_emitted = False

    def classify(self, now, nodes, rack_common_views):
        cfg = self.config
        window = timedelta(seconds=float(cfg.correlation_window_seconds))
        self.onset_records = [
            record for record in self.onset_records
            if now - record[0] <= window
        ]

        # Register current elevated tiers using each node's tier-since time.
        for node in nodes.values():
            assessment = node.assessment
            if assessment is None:
                continue
            level = assessment["level"]
            since = node.crit_since if level == Health.CRITICAL else (
                node.warn_since if level == Health.WARNING else None)
            if level in (Health.CRITICAL, Health.WARNING) and since is not None:
                key = (node.node_id, since)
                if not any(rec[1] == key[0] and rec[0] == since
                           for rec in self.onset_records):
                    self.onset_records.append(
                        (since, node.node_id, level.value, assessment["strong"]))

        elevated_nodes = {
            node.node_id: node for node in nodes.values()
            if node.assessment is not None
            and node.assessment["level"] in (Health.CRITICAL, Health.WARNING)
        }
        onset_by_node = {}
        for at, node_id, level, strong in self.onset_records:
            if node_id in elevated_nodes:
                onset_by_node.setdefault(node_id, []).append(at)

        inlet_level = Health.OK
        for view in rack_common_views:
            if view.health == Health.CRITICAL:
                inlet_level = Health.CRITICAL
            elif view.health == Health.WARNING and inlet_level != Health.CRITICAL:
                inlet_level = Health.WARNING
            elif view.health == Health.UNKNOWN and inlet_level == Health.OK:
                inlet_level = Health.UNKNOWN

        participants = sorted(onset_by_node.keys())
        spread = 0.0
        common = False
        reason = "insufficient_correlated_nodes"

        if len(participants) >= int(cfg.common_min_nodes):
            onset_times = sorted(
                min(onset_by_node[node_id]) for node_id in participants)
            # Largest tight cluster within onset_spread_seconds.
            best_cluster = []
            left = 0
            for right in range(len(onset_times)):
                while (onset_times[right] - onset_times[left]).total_seconds() \
                        > float(cfg.onset_spread_seconds):
                    left += 1
                cluster = onset_times[left:right + 1]
                if len(cluster) > len(best_cluster):
                    best_cluster = cluster
            cluster_set_times = set(best_cluster)
            cluster_nodes = [
                node_id for node_id in participants
                if min(onset_by_node[node_id]) in cluster_set_times
            ]
            spread = (best_cluster[-1] - best_cluster[0]).total_seconds() \
                if len(best_cluster) > 1 else 0.0
            known_count = max(len(nodes), int(cfg.expected_nodes or 0),
                              int(cfg.common_min_nodes))
            ratio = len(cluster_nodes) / float(known_count)
            inlet_ok = (inlet_level in (Health.WARNING, Health.CRITICAL))
            ratio_ok = ratio >= float(cfg.common_ratio) or \
                len(cluster_nodes) >= int(cfg.common_min_nodes) * 2
            inlet_gate = inlet_ok if cfg.common_require_inlet else True
            if len(cluster_nodes) >= int(cfg.common_min_nodes) and \
                    spread <= float(cfg.onset_spread_seconds) and ratio_ok and inlet_gate:
                common = True
                participants = sorted(cluster_nodes)
                reason = ("%d nodes onset within %.1fs (spread %.1fs), "
                          "inlet=%s" % (len(participants),
                                        cfg.onset_spread_seconds, spread,
                                        inlet_level.value))
            else:
                reason = ("cluster size=%d spread=%.1fs ratio=%.2f inlet=%s"
                          % (len(cluster_nodes), spread, ratio, inlet_level.value))

        pattern = RackPattern(
            rack_id=self.rack_id, common=common, participants=participants,
            spread_seconds=round(spread, 3),
            inlet_level=inlet_level.value, reason=reason)
        self.pattern = pattern
        if not common:
            # A new common episode may emit its watch note again.
            self.watch_note_emitted = False
        return pattern


# ---------------------------------------------------------------------------
# Control message + budget governor
# ---------------------------------------------------------------------------

@dataclass
class ControlMessage:
    message_id: int
    kind: str
    phase: str
    at: Any
    rack_id: str
    scope: str
    targets: List[str]
    reason: str
    evidence: List[Dict[str, Any]] = field(default_factory=list)
    latency_seconds: Optional[float] = None
    detail: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self):
        data = {
            "message_id": self.message_id, "kind": self.kind, "phase": self.phase,
            "at": format_time(self.at) if hasattr(self.at, "isoformat") else self.at,
            "rack_id": self.rack_id, "scope": self.scope, "targets": self.targets,
            "reason": self.reason, "evidence": self.evidence,
            "latency_seconds": self.latency_seconds, "detail": self.detail,
        }
        return to_jsonable(data)


class ControlGovernor:
    """Coalesces fan-out edges and enforces a fixed per-window budget."""

    def __init__(self, config, guard):
        self.config = config
        self.guard = guard
        self.window_counts = {}
        self.budget_merges = 0
        self.coalesced_groups = 0

    def _window_index(self, now):
        return int(float(now.timestamp() if hasattr(now, "timestamp") else now)
                    // max(1e-6, float(self.config.control_window_seconds)))

    def plan(self, now, rack_id, triggers, releases):
        """Turn per-node edge requests into budgeted ControlMessages."""
        messages = []
        messages.extend(self._group_edges(now, rack_id, triggers, "trigger"))
        messages.extend(self._group_edges(now, rack_id, releases, "release"))

        window = self._window_index(now)
        used = self.window_counts.get(window, 0)
        quota = int(self.config.control_max_messages_per_window)
        if used + len(messages) > quota and messages:
            # Budget pressure: merge all same-phase messages of this tick
            # into a single rack batch instead of dropping safety edges.
            merged = {}
            for message in messages:
                key = (message.kind, message.phase)
                bucket = merged.setdefault(key, [])
                bucket.append(message)
            messages = []
            for (kind, phase), bucket in sorted(merged.items()):
                targets = []
                evidence = []
                latency = None
                for message in bucket:
                    for target in message.targets:
                        if target not in targets:
                            targets.append(target)
                    evidence.extend(message.evidence)
                    if message.latency_seconds is not None:
                        latency = max(latency or 0.0, message.latency_seconds)
                self.budget_merges += 1
                messages.append(self._make(
                    now, rack_id, kind, phase, targets,
                    "budget-coalesced %s for %d targets" % (kind, len(targets)),
                    evidence, latency, {"budget_merge": True,
                                          "merged_messages": len(bucket)}))
        for message in messages:
            self.window_counts[window] = self.window_counts.get(window, 0) + 1
        return messages

    def _group_edges(self, now, rack_id, requests, phase):
        if not requests:
            return []
        groups = {}
        order = []
        for req in requests:
            key = (req["kind"], phase)
            if key not in groups:
                groups[key] = []
                order.append(key)
            groups[key].append(req)
        messages = []
        for key in order:
            kind, _ = key
            bucket = sorted(groups[key], key=lambda req: req["node_id"])
            if len(bucket) >= int(self.config.coalesce_min_nodes):
                targets = [req["node_id"] for req in bucket]
                evidence = []
                latency = None
                for req in bucket:
                    evidence.extend(req.get("evidence", []))
                    if req.get("latency_seconds") is not None:
                        latency = max(latency or 0.0, req["latency_seconds"])
                self.coalesced_groups += 1
                messages.append(self._make(
                    now, rack_id, kind, phase, targets,
                    "rack-coalesced %s across %d nodes: %s"
                    % (kind, len(targets), ",".join(targets)),
                    evidence, latency,
                    {"coalesced": True, "node_count": len(targets),
                     "reasons": {req["node_id"]: req["reason"] for req in bucket}}))
            else:
                for req in bucket:
                    messages.append(self._make(
                        now, rack_id, kind, phase, [req["node_id"]],
                        req["reason"], req.get("evidence", []),
                        req.get("latency_seconds"),
                        {"node_reason": req["reason"]}))
        return messages

    def _make(self, now, rack_id, kind, phase, targets, reason, evidence,
              latency, detail):
        self.guard._msg_seq += 1
        return ControlMessage(
            message_id=self.guard._msg_seq, kind=kind, phase=phase, at=now,
            rack_id=rack_id, scope="rack" if len(targets) > 1 else "node",
            targets=targets, reason=reason, evidence=evidence,
            latency_seconds=round(latency, 3) if latency is not None else None,
            detail=detail)


# ---------------------------------------------------------------------------
# Rack guard / replay entry point
# ---------------------------------------------------------------------------

class RackGuard:
    """Streaming/offline rack reconciliation engine."""

    def __init__(self, config=None):
        self.config = config if isinstance(config, RackConfig) else RackConfig.from_dict(config)
        self.book = VersionBook()
        self.nodes = {}   # "rack|node" -> NodeState
        self.coordinators = {}  # rack_id -> RackCoordinator
        self.messages = []  # type: List[ControlMessage]
        self.notes = []     # type: List[Dict[str, Any]]
        self._msg_seq = 0
        self.governor = ControlGovernor(self.config, self)
        self.clock_offsets = dict(self.config.clock_offsets)
        self.clock_residual = 0.0
        self.clock_sync_used = self.config.clock_sync
        self.events_seen = 0
        self._last_now = None

    # -- topology helpers --------------------------------------------------

    def _node(self, event):
        key = "%s|%s" % (event.rack_id, event.node_id)
        node = self.nodes.get(key)
        if node is None:
            node = NodeState(event.rack_id, event.node_id, self.config)
            self.nodes[key] = node
        coord = self.coordinators.get(event.rack_id)
        if coord is None:
            coord = RackCoordinator(event.rack_id, self.config)
            self.coordinators[event.rack_id] = coord
        return node

    # -- ingestion ----------------------------------------------------------

    def ingest(self, raw):
        """Apply one raw event using explicit/config clock correction.

        Returns the list of :class:`ControlMessage` emitted by the resulting
        evaluation tick (usually empty for pure state updates).
        """
        parsed = parse_raw_event(raw, self.events_seen, self.config.clock_offsets)
        self.events_seen += 1
        if parsed.kind == "threshold" and parsed.effective_at is not None:
            parsed.effective_at = parsed.effective_at - timedelta(
                seconds=parsed.clock_offset)
        return self.ingest_parsed(parsed)

    def ingest_parsed(self, event, evaluate=True):
        self._apply(event)
        if evaluate:
            return self.evaluate(event.true_at)
        return []

    def _apply(self, event):
        if event.kind == "threshold":
            self.book.add(event)
            return
        node = self._node(event)
        sensor = node.sensor(event)
        if event.kind == "reading":
            sensor.apply_reading(event, self.book, self.notes)
        else:
            sensor.apply_alarm(event, self.notes)

    def tick(self, now):
        """Advance time without an event (deadline/stale evaluation)."""
        return self.evaluate(now)

    # -- evaluation ---------------------------------------------------------

    def evaluate(self, now):
        self._last_now = now
        cfg = self.config
        new_messages = []

        for node_key in sorted(self.nodes.keys()):
            node = self.nodes[node_key]
            views = {key: sensor.evaluate(now, cfg.stale_after_seconds)
                     for key, sensor in sorted(node.sensors.items())}
            node.prev_level = node.level
            assessment = self._assess_node(node, views, now)
            node.assessment = assessment
            node.record_history(now)

        for rack_id in sorted(self.coordinators.keys()):
            coord = self.coordinators[rack_id]
            rack_nodes = {key.split("|", 1)[1]: node
                          for key, node in self.nodes.items()
                          if node.rack_id == rack_id}
            common_views = []
            for node in rack_nodes.values():
                for sensor in node.sensors.values():
                    if sensor.sensor_class in _RACK_COMMON_CLASSES:
                        common_views.append(sensor.evaluate(
                            now, cfg.stale_after_seconds))
            pattern = coord.classify(now, rack_nodes, common_views)
            if pattern.common and not coord.watch_note_emitted:
                coord.watch_note_emitted = True
                self.notes.append({
                    "kind": "rack_common_transient_watch", "at": now,
                    "rack_id": rack_id, "node_id": None, "sensor": None,
                    "bmc_id": None,
                    "message": "common-mode thermal rise across %d nodes; "
                               "per-node throttle requests are correlated and "
                               "held for debounce" % len(pattern.participants),
                    "detail": {"participants": pattern.participants,
                               "spread_seconds": pattern.spread_seconds,
                               "inlet_level": pattern.inlet_level,
                               "pattern_reason": pattern.reason},
                })

        triggers = []  # type: List[Dict[str, Any]]
        releases = []  # type: List[Dict[str, Any]]

        for node_key in sorted(self.nodes.keys()):
            node = self.nodes[node_key]
            rack_id = node.rack_id
            pattern = self.coordinators[rack_id].pattern
            assessment = node.assessment
            level = assessment["level"]

            if level == Health.CRITICAL:
                if node.crit_since is None:
                    node.crit_since = now
                if node.episode_onset is None:
                    node.episode_onset = now
                    node.episode_seq += 1
            elif level == Health.WARNING:
                node.crit_since = None
                if node.warn_since is None:
                    node.warn_since = now
            elif level == Health.UNKNOWN:
                pass  # keep critical timer across blindness
            else:
                node.crit_since = None
                node.warn_since = None
                # A transient episode that never produced an emitted action
                # must not leak its onset into a later coalesced latency
                # measurement.  Active/latched protection keeps its episode
                # until the release path (or shutdown latch) closes it.
                if node.emitted_tier == 0 and not node.shutdown_latched:
                    node.episode_onset = None

            # Reconcile a deferred common-mode hold before deciding anew:
            # if the node has cooled, the transient request is dead and we
            # cancel it without emitting any protection action.
            if node.held and node.emitted_tier == 0 and \
                    level not in (Health.CRITICAL, Health.WARNING):
                node.held = False
                node.hold_since = None
                self.coordinators[rack_id].cancelled_holds += 1
                self.notes.append({
                    "kind": "common_transient_cancelled", "at": now,
                    "rack_id": rack_id, "node_id": node.node_id,
                    "sensor": None, "bmc_id": None,
                    "message": "short common-mode rise on %s ended before the "
                               "debounce hold; no protection action emitted"
                               % node.node_id,
                    "detail": {"node_id": node.node_id},
                })
                continue

            desired_tier = self._desired_tier(node, assessment, now)

            # Release an active throttle only after confirmed OK dwell.
            if node.emitted_tier == 1 and not node.shutdown_latched:
                if level == Health.OK:
                    if node.release_since is None:
                        node.release_since = now
                    if (now - node.release_since).total_seconds() >= \
                            float(cfg.release_confirm_seconds):
                        releases.append(self._release_req(node, now))
                        node.release_since = None
                else:
                    node.release_since = None

            if node.shutdown_latched:
                continue

            if desired_tier == 2 and node.emitted_tier < 2:
                if node.emitted_tier == 0:
                    triggers.append(self._throttle_req(node, now, assessment,
                                                        prefix="pre-shutdown "))
                triggers.append(self._shutdown_req(node, now, assessment))
                node.shutdown_latched = True
                node.emitted_tier = 2
                node.held = False
                node.hold_since = None
                continue

            if desired_tier == 1 and node.emitted_tier == 0:
                pattern_common = bool(pattern and pattern.common)
                if pattern_common and not assessment["strong"]:
                    # Weak, correlated, rack-wide excursion: hold the
                    # per-node request so a short common spike never turns
                    # into a storm of wrong throttles.  Strong evidence
                    # bypasses this gate via the else branch below.
                    if not node.held:
                        node.held = True
                        node.hold_since = now
                    held_for = (now - node.hold_since).total_seconds()
                    if held_for < float(cfg.common_hold_seconds):
                        continue
                    # Hold window elapsed: promote into a coalesced rack batch.
                    node.held = False
                    node.hold_since = None
                    triggers.append(self._throttle_req(
                        node, now, assessment,
                        prefix="common-mode sustained %.1fs; " % held_for))
                else:
                    if node.held:
                        # Pattern dissolved while still hot, or strong
                        # evidence overrode the common hold: act now.
                        node.held = False
                        node.hold_since = None
                    triggers.append(self._throttle_req(node, now, assessment))

        # Group per rack so a fan-out burst becomes one rack control message.
        for rack_id in sorted(self.coordinators.keys()):
            rack_triggers = [req for req in triggers if req["rack_id"] == rack_id]
            rack_releases = [req for req in releases if req["rack_id"] == rack_id]
            if not rack_triggers and not rack_releases:
                continue
            emitted = self.governor.plan(now, rack_id, rack_triggers, rack_releases)
            for message in emitted:
                self.messages.append(message)
                if len(self.messages) > self.config.action_log_limit:
                    del self.messages[:len(self.messages) - self.config.action_log_limit]
                    if not any(n["kind"] == "action_log_truncated" for n in self.notes):
                        self.notes.append({
                            "kind": "action_log_truncated", "at": now,
                            "rack_id": rack_id, "node_id": None, "sensor": None,
                            "bmc_id": None,
                            "message": "action log exceeded limit; oldest edges dropped",
                            "detail": {"limit": self.config.action_log_limit}})
                for target in message.targets:
                    target_node = self.nodes.get("%s|%s" % (rack_id, target))
                    if target_node is None:
                        continue
                    if message.phase == "trigger" and message.kind == "THROTTLE":
                        target_node.emitted_tier = max(target_node.emitted_tier, 1)
                    elif message.phase == "trigger" and message.kind == "SHUTDOWN":
                        target_node.emitted_tier = 2
                        target_node.shutdown_latched = True
                    elif message.phase == "release":
                        target_node.emitted_tier = 0
                        target_node.shutdown_latched = False
                        target_node.crit_since = None
                        target_node.warn_since = None
                        target_node.release_since = None
                        target_node.episode_onset = None
                        target_node.held = False
                        target_node.hold_since = None
                new_messages.append(message)

        return new_messages

    # -- assessment helpers -------------------------------------------------

    def _assess_node(self, node, views, now):
        cfg = self.config
        thermal_views = [
            view for key, view in views.items()
            if node.sensors[key].sensor_class in _THERMAL_CLASSES
        ]
        if thermal_views:
            level = max((view.health for view in thermal_views),
                        key=lambda h: HEALTH_PRIORITY[h], default=Health.UNKNOWN)
        else:
            # A node that only reports rack-common infrastructure sensors
            # (inlet/ambient) feeds the correlation pattern but is not a
            # protection target itself.
            level = Health.OK

        critical_views = [v for v in thermal_views if v.health == Health.CRITICAL]
        warning_views = [v for v in thermal_views if v.health == Health.WARNING]
        cpu_views = [v for key, v in views.items()
                     if node.sensors[key].sensor_class in ("cpu", "gpu")]
        cpu_unknown = any(v.health == Health.UNKNOWN for v in cpu_views) and bool(cpu_views)

        alarm_critical = any(
            ev.get("type") == "alarm" and ev.get("health") == Health.CRITICAL
            for view in critical_views for ev in view.evidence)
        severe_reading = any(
            ev.get("type") == "reading"
            and (ev.get("detail") or {}).get("margin_above_critical", 0.0)
            >= float(cfg.severe_margin_c)
            for view in critical_views for ev in view.evidence)

        cpu_critical_direct = any(
            view.health == Health.CRITICAL for key, view in views.items()
            if node.sensors[key].sensor_class in ("cpu", "gpu"))
        # The CPU/GPU path is blind (UNKNOWN) while the node still reaches
        # CRITICAL through correlated memory/power channels: a real heat
        # episode masked by the missing sensor must not be hidden.
        inferred_masked = bool(
            level == Health.CRITICAL and cpu_unknown and not cpu_critical_direct)

        strong = False
        if level == Health.CRITICAL:
            strong = (
                alarm_critical
                or len(critical_views) >= 2
                or (inferred_masked and len(critical_views) >= 1
                    and len(warning_views) >= 1)
                or (inferred_masked and len(critical_views) >= 2)
            )

        evidence = []
        for view in critical_views + warning_views:
            evidence.extend(view.evidence)

        return {
            "level": level,
            "strong": bool(strong),
            "inferred_masked": bool(inferred_masked),
            "critical_sensors": [v.key.split("|")[-1] for v in critical_views],
            "warning_sensors": [v.key.split("|")[-1] for v in warning_views],
            "unknown_sensors": [
                key.split("|")[-1] for key, v in views.items()
                if v.health == Health.UNKNOWN],
            "cpu_unknown": cpu_unknown,
            "evidence": evidence,
            "views": {key: view.health.value for key, view in views.items()},
        }

    def _desired_tier(self, node, assessment, now):
        cfg = self.config
        level = assessment["level"]
        if level == Health.CRITICAL:
            confirmed = assessment["strong"]
            if not confirmed and node.crit_since is not None:
                confirmed = (now - node.crit_since).total_seconds() \
                    >= float(cfg.critical_confirm_seconds)
            if not confirmed:
                return 0
            if node.crit_since is not None and \
                    (now - node.crit_since).total_seconds() >= float(
                        cfg.shutdown_dwell_seconds):
                return 2
            return 1
        if level == Health.WARNING:
            if node.warn_since is not None and \
                    (now - node.warn_since).total_seconds() \
                    >= float(cfg.warning_confirm_seconds):
                return 1
            return 0
        if level == Health.UNKNOWN and cfg.unknown_action == "throttle":
            return 1
        return 0

    def _latency(self, node, now):
        if node.episode_onset is None:
            return 0.0
        return round(max(0.0, (now - node.episode_onset).total_seconds()), 3)

    def _throttle_req(self, node, now, assessment, prefix=""):
        drivers = ",".join(assessment["critical_sensors"] or
                           assessment["warning_sensors"] or
                           assessment["unknown_sensors"] or ["thermal"])
        return {
            "rack_id": node.rack_id, "node_id": node.node_id, "kind": "THROTTLE",
            "reason": prefix + ("%s thermal protection for %s (level=%s%s): %s"
                               % (node.node_id, drivers,
                                  assessment["level"].value,
                                  ", inferred-from-correlation"
                                  if assessment["inferred_masked"] else "",
                                  drivers)),
            "evidence": assessment["evidence"][:12],
            "latency_seconds": self._latency(node, now),
        }

    def _shutdown_req(self, node, now, assessment):
        return {
            "rack_id": node.rack_id, "node_id": node.node_id, "kind": "SHUTDOWN",
            "reason": "shutdown latch: %s CRITICAL sustained >= %.0fs on %s"
                      % (node.node_id, self.config.shutdown_dwell_seconds,
                         ",".join(assessment["critical_sensors"]) or "thermal"),
            "evidence": assessment["evidence"][:12],
            "latency_seconds": self._latency(node, now),
        }

    def _release_req(self, node, now):
        return {
            "rack_id": node.rack_id, "node_id": node.node_id, "kind": "THROTTLE",
            "reason": "%s temperature returned to normal for %.1fs; releasing "
                      "throttle" % (node.node_id, self.config.release_confirm_seconds),
            "evidence": [], "latency_seconds": None,
        }

    # -- reporting ----------------------------------------------------------

    def action_intervals(self):
        """Expand rack-batch messages into per-node active intervals."""
        active = {}  # node_key -> {"throttle": at|None, "shutdown": bool}
        intervals = []
        for message in self.messages:
            for target in message.targets:
                node_key = "%s|%s" % (message.rack_id, target)
                state = active.setdefault(node_key, {"throttle": None,
                                                    "shutdown": False})
                if message.phase == "trigger" and message.kind == "THROTTLE":
                    if state["throttle"] is None:
                        state["throttle"] = message.at
                elif message.phase == "trigger" and message.kind == "SHUTDOWN":
                    state["shutdown"] = True
                    if state["throttle"] is None:
                        state["throttle"] = message.at
                elif message.phase == "release":
                    if state["throttle"] is not None and not state["shutdown"]:
                        intervals.append({
                            "node": node_key, "start": state["throttle"],
                            "end": message.at, "shutdown": False})
                    state["throttle"] = None
        for node_key, state in active.items():
            if state["throttle"] is not None:
                intervals.append({"node": node_key, "start": state["throttle"],
                                  "end": None, "shutdown": state["shutdown"]})
        return intervals

    def budget_report(self):
        window_counts = self.governor.window_counts
        max_per_window = max(window_counts.values()) if window_counts else 0
        state_records = 0
        for node in self.nodes.values():
            state_records += 1 + len(node.sensors) + len(node.history)
            for sensor in node.sensors.values():
                state_records += len(sensor.measurements) + len(sensor.alarms)
        for coord in self.coordinators.values():
            state_records += len(coord.onset_records)
        return {
            "control_messages": len(self.messages),
            "max_messages_per_window": max_per_window,
            "quota_per_window": int(self.config.control_max_messages_per_window),
            "coalesced_groups": self.governor.coalesced_groups,
            "budget_merges": self.governor.budget_merges,
            "cancelled_common_holds": sum(c.cancelled_holds
                                           for c in self.coordinators.values()),
            "retained_state_records": state_records,
            "tracked_nodes": len(self.nodes),
            "tracked_sensors": sum(len(n.sensors) for n in self.nodes.values()),
        }

    def report(self, clock_info=None):
        return ReplayReport(self, clock_info or {})


# ---------------------------------------------------------------------------
# Offline replay
# ---------------------------------------------------------------------------

def extract_milestones(parsed_events, book, episode_gap_seconds=3.0):
    """Cross-source thermal *episode onset* milestones for clock alignment.

    Dense critical samples inside one long episode would let a single
    chatty source dominate cluster medians, so per source we keep only the
    first critical time of each critical run (gap > episode_gap splits
    episodes).  Each synchronous incident then contributes one onset per
    participating BMC.
    """
    reading_critical = {}
    alarm_critical = {}
    for event in parsed_events:
        if event.kind == "alarm" and (event.severity or "").lower() in \
                _CRITICAL_SEVERITIES:
            alarm_critical.setdefault(event.bmc_id, []).append(event.reported_at)
        elif event.kind == "reading" and event.value is not None and \
                event.quality not in _BAD_QUALITY:
            version = book.version_at(event.sensor_key, event.reported_at)
            if version is None:
                continue
            try:
                converted = convert_value(
                    event.value, event.unit or version.unit, version.unit)
            except UnitError:
                continue
            if converted >= version.critical:
                reading_critical.setdefault(event.bmc_id, []).append(
                    event.reported_at)

    milestones = []
    # Explicit BMC critical alarms are authoritative onsets even when the
    # matching reading stream is sparse or missing.
    for source_id, times in alarm_critical.items():
        milestones.append((source_id, sorted(times)[0]))

    # Reading-derived episodes need at least two critical samples; a lone
    # critical sample is sensor noise and must not corrupt clock alignment.
    gap = timedelta(seconds=float(episode_gap_seconds))
    for source_id, times in reading_critical.items():
        runs = []
        run = []
        previous = None
        for when in sorted(set(times)):
            if previous is None or when - previous > gap:
                if run:
                    runs.append(run)
                run = [when]
            else:
                run.append(when)
            previous = when
        if run:
            runs.append(run)
        for run in runs:
            if len(run) >= 2:
                milestones.append((source_id, run[0]))
    return milestones


def replay(events, config=None, clock_sync=None):
    """Replay an iterable of raw event dicts through the rack engine.

    Returns a :class:`ReplayReport`.  Events are clock-corrected (auto
    skew estimation unless configured otherwise), stably sorted by
    corrected event time and evaluated in same-time batches so the result
    is independent of the input ordering.
    """
    config = config if isinstance(config, RackConfig) else RackConfig.from_dict(config)
    if clock_sync is not None:
        config.clock_sync = clock_sync

    raw_events = list(events)
    parsed = [parse_raw_event(raw, index, config.clock_offsets)
              for index, raw in enumerate(raw_events)]

    book = VersionBook()
    for event in parsed:
        if event.kind == "threshold":
            book.add(event)

    estimated = {}
    residual = 0.0
    if config.clock_sync == "auto":
        milestones = extract_milestones(parsed, book)
        estimated, residual = estimate_offsets(
            milestones, cluster_gap_seconds=float(config.clock_cluster_gap_seconds))

    explicit_clock_fields = (
        "clock_offset_seconds", "skew_seconds",
        "clock_correction_seconds", "bmc_clock_offset_seconds",
    )
    final_offsets = {}
    for event in parsed:
        if config.clock_sync == "none":
            offset = 0.0
        elif any(event.raw.get(name) is not None for name in explicit_clock_fields):
            # Per-event metadata already resolved with config precedence in
            # parse_raw_event(); it is authoritative.
            offset = float(event.clock_offset)
        elif event.bmc_id in config.clock_offsets:
            offset = float(config.clock_offsets[event.bmc_id])
        elif config.clock_sync == "auto" and event.bmc_id in estimated:
            offset = float(estimated[event.bmc_id])
        else:
            offset = 0.0
        event.clock_offset = offset
        event.true_at = event.reported_at - timedelta(seconds=offset)
        if event.kind == "threshold" and event.effective_at is not None:
            event.effective_at = event.effective_at - timedelta(seconds=offset)
        final_offsets[event.bmc_id] = offset
    offsets = dict(sorted(final_offsets.items()))

    def batch_key(event):
        return (_KIND_RANK.get(event.kind, 9), event.rack_id, event.node_id,
                event.sensor_key, event.channel, event.alarm_id or "",
                event.seq if event.seq is not None else -1, event.index)

    ordered = sorted(parsed, key=lambda event: (event.true_at, batch_key(event)))

    guard = RackGuard(config)
    guard.events_seen = len(parsed)
    guard.clock_offsets = offsets
    guard.clock_residual = residual
    guard.clock_sync_used = config.clock_sync

    pos = 0
    bucket_seconds = max(1e-6, float(config.replay_bucket_seconds))
    t_min = ordered[0].true_at if ordered else None
    while pos < len(ordered):
        batch = []
        if t_min is None:
            break
        first_bucket = int((ordered[pos].true_at - t_min).total_seconds()
                           // bucket_seconds)
        while pos < len(ordered):
            bucket_index = int((ordered[pos].true_at - t_min).total_seconds()
                               // bucket_seconds)
            if bucket_index != first_bucket:
                break
            batch.append(ordered[pos])
            pos += 1
        batch.sort(key=batch_key)
        for event in batch:
            guard.ingest_parsed(event, evaluate=False)
        # Watermark = latest corrected event time in the bucket.
        guard.evaluate(max(event.true_at for event in batch))

    return ReplayReport(guard, {
        "mode": config.clock_sync,
        "offsets": offsets,
        "residual_seconds": round(residual, 4),
    })


class ReplayReport:
    """JSON-friendly result of a rack replay."""

    def __init__(self, guard, clock_info):
        self.guard = guard
        self.clock_info = clock_info
        self.messages = guard.messages
        self.notes = guard.notes

    def budget_report(self):
        return self.guard.budget_report()

    def to_dict(self):
        guard = self.guard
        node_summaries = []
        for key in sorted(guard.nodes.keys()):
            node = guard.nodes[key]
            assessment = node.assessment or {}
            node_summaries.append({
                "rack_id": node.rack_id, "node_id": node.node_id,
                "health": (assessment["level"].value
                           if isinstance(assessment.get("level"), Health)
                           else assessment.get("level", Health.UNKNOWN.value)),
                "strong": assessment.get("strong", False),
                "inferred_masked": assessment.get("inferred_masked", False),
                "emitted_tier": node.emitted_tier,
                "shutdown_latched": node.shutdown_latched,
                "held": node.held,
                "critical_sensors": assessment.get("critical_sensors", []),
                "warning_sensors": assessment.get("warning_sensors", []),
                "unknown_sensors": assessment.get("unknown_sensors", []),
                "sensor_health": {
                    key.split("|")[-1]: value
                    for key, value in assessment.get("views", {}).items()},
            })
        pattern_summaries = {}
        for rack_id, coord in sorted(guard.coordinators.items()):
            pattern = coord.pattern
            pattern_summaries[rack_id] = None if pattern is None else {
                "common_mode": pattern.common,
                "participants": pattern.participants,
                "spread_seconds": pattern.spread_seconds,
                "inlet_level": pattern.inlet_level,
                "reason": pattern.reason,
            }
        triggers = [m for m in self.messages if m.phase == "trigger"]
        return {
            "schema": "bmc-rack-reconciler/2",
            "clock": self.clock_info,
            "config": guard.config.to_dict(),
            "actions": [message.to_dict() for message in self.messages],
            "control_messages": [message.to_dict() for message in self.messages],
            "notes": [to_jsonable(note) for note in self.notes],
            "nodes": node_summaries,
            "rack_patterns": pattern_summaries,
            "intervals": [
                {"node": interval["node"],
                 "start": format_time(interval["start"])
                 if hasattr(interval["start"], "isoformat") else interval["start"],
                 "end": format_time(interval["end"])
                 if interval["end"] and hasattr(interval["end"], "isoformat")
                 else interval["end"],
                 "shutdown": interval["shutdown"]}
                for interval in guard.action_intervals()
            ],
            "budget": guard.budget_report(),
            "summary": {
                "events_seen": guard.events_seen,
                "nodes": len(guard.nodes),
                "sensors": sum(len(node.sensors) for node in guard.nodes.values()),
                "control_messages": len(self.messages),
                "trigger_messages": len(triggers),
                "throttle_triggers": sum(1 for m in triggers if m.kind == "THROTTLE"),
                "shutdown_triggers": sum(1 for m in triggers if m.kind == "SHUTDOWN"),
                "releases": sum(1 for m in self.messages if m.phase == "release"),
                "common_transient_cancellations": sum(
                    c.cancelled_holds for c in guard.coordinators.values()),
                "stale_recoveries": sum(
                    sensor.stale_recoveries
                    for node in guard.nodes.values() for sensor in node.sensors.values()),
                "unit_issues": sum(
                    sensor.unit_issues
                    for node in guard.nodes.values() for sensor in node.sensors.values()),
            },
        }

    def to_json(self, indent=2):
        import json
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)


def reconcile_events(events, config=None, **config_kwargs):
    """Convenience entry point: reconcile raw BMC events into a report.

    ``config`` may be a :class:`RackConfig` or a mapping; remaining keyword
    arguments are used as :class:`RackConfig` fields when no config is given.
    """
    if config is None and config_kwargs:
        config = RackConfig.from_dict(config_kwargs)
    return replay(events, config=config)
