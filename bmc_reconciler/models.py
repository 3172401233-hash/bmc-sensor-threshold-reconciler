"""Domain models, policy configuration and dict/event coercion."""

import json
from dataclasses import asdict, dataclass, field, is_dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from .timeutil import format_time, parse_time
from .units import UnitError, normalize_unit


class Health(str, Enum):
    """Per-sensor / aggregate health state.

    ``UNKNOWN`` is a first-class state: a missing, stale or un-convertible
    sensor must never be silently treated as ``OK``.
    """

    OK = "OK"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"
    UNKNOWN = "UNKNOWN"


# Reported aggregation priority (larger wins).  Alarm levels outrank
# uncertainty, which in turn outranks a confirmed healthy reading.
HEALTH_PRIORITY = {
    Health.OK: 0,
    Health.UNKNOWN: 1,
    Health.WARNING: 2,
    Health.CRITICAL: 3,
}


class ActionKind(str, Enum):
    """Device action steps emitted by the state machine."""

    NONE = "NONE"
    THROTTLE = "THROTTLE"   # 降频 (frequency throttling, step 1)
    SHUTDOWN = "SHUTDOWN"   # 关机 (power-off, step 2)


@dataclass
class PolicyConfig:
    """Tuning knobs for slicing, debounce and uncertain-state policy."""

    slice_seconds: float = 5.0
    critical_dwell_seconds: float = 15.0
    stale_after_seconds: Optional[float] = None
    # What to do when the aggregate health is UNKNOWN: conservative
    # throttling ("throttle") or no action ("none").  The reported health
    # stays UNKNOWN either way.
    unknown_action: str = "throttle"

    def stale_after(self):
        if self.stale_after_seconds is None:
            return 2.0 * float(self.slice_seconds)
        return float(self.stale_after_seconds)


@dataclass
class ThresholdVersion:
    """A versioned threshold set, effective from ``effective_at`` (inclusive)."""

    sensor: str
    version: str
    effective_at: datetime
    warning: float
    critical: float
    unit: str = "C"
    source_index: int = 0


@dataclass
class Reading:
    """A sampled sensor value.  ``value=None`` marks a missing sample."""

    sensor: str
    ts: datetime
    value: Optional[float]
    unit: Optional[str] = "C"
    quality: str = "good"
    source_index: int = 0


@dataclass
class AlarmEvent:
    """An explicit BMC alarm/recovery notification."""

    sensor: str
    ts: datetime
    severity: str  # warning | critical | recovery (plus aliases)
    alarm_id: Optional[str] = None
    source: str = "bmc"
    source_index: int = 0


@dataclass
class SensorSnapshot:
    """Resolved state of one sensor inside one time slice."""

    sensor: str
    health: Health
    reason: str
    source: str = "measurement"  # measurement | alarm | reconciled
    detail: Dict[str, Any] = field(default_factory=dict)


@dataclass
class DeviceAction:
    """An edge-triggered device step (trigger/release) in event time."""

    kind: ActionKind
    phase: str  # "trigger" | "release"
    at: datetime
    sensor: Optional[str]
    reason: str
    slice_index: int
    detail: Dict[str, Any] = field(default_factory=dict)


@dataclass
class Note:
    """Auditable reconciliation note (stale recovery, unit issue, ...)."""

    kind: str
    sensor: Optional[str]
    at: Optional[datetime]
    message: str
    detail: Dict[str, Any] = field(default_factory=dict)


@dataclass
class SliceResult:
    """Health and required action for one half-open time slice."""

    index: int
    start: datetime
    end: datetime
    health: Health
    required_action: ActionKind
    sustained_critical: bool
    sensors: Dict[str, SensorSnapshot]
    critical_sensors: List[str]
    warning_sensors: List[str]
    unknown_sensors: List[str]
    reasons: List[str]


@dataclass
class RunSummary:
    event_count: int
    slice_count: int
    final_health: Health
    throttle_triggered: bool
    throttle_released: bool
    shutdown_triggered: bool
    ignored_stale_recoveries: int
    unit_issues: int
    missing_sensor_slices: int


@dataclass
class RunResult:
    slices: List[SliceResult]
    actions: List[DeviceAction]
    notes: List[Note]
    summary: RunSummary
    threshold_versions: Dict[str, List[Dict[str, Any]]]
    config: Dict[str, Any]

    def to_dict(self):
        """JSON-friendly plain representation (enums -> values, times -> ISO)."""
        return to_jsonable(asdict(self))

    def to_json(self, indent=2):
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)


def to_jsonable(obj):
    """Recursively convert dataclasses/enums/datetimes to JSON-native data."""
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, datetime):
        return format_time(obj)
    if is_dataclass(obj):
        return {key: to_jsonable(value) for key, value in asdict(obj).items()}
    if isinstance(obj, dict):
        return {str(key): to_jsonable(value) for key, value in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_jsonable(value) for value in obj]
    return obj


def coerce_event(raw, index=0):
    """Convert a dict (or model instance) into ``(kind, model)``.

    ``kind`` is one of ``"threshold"``, ``"reading"``, ``"alarm"``.
    The ``index`` is the arrival position in the input list and is used as
    a deterministic tie-breaker for events sharing an event timestamp.
    """
    if isinstance(raw, ThresholdVersion):
        return "threshold", raw
    if isinstance(raw, Reading):
        return "reading", raw
    if isinstance(raw, AlarmEvent):
        return "alarm", raw
    if not isinstance(raw, dict):
        raise TypeError("event must be a dict or model instance, got %s" % type(raw).__name__)

    event_type = str(raw.get("type") or raw.get("event_type") or "reading").strip().lower()
    sensor = str(raw["sensor"])

    if event_type in ("threshold", "threshold_version", "threshold_update"):
        try:
            unit = normalize_unit(raw.get("unit", "C"))
        except UnitError as exc:
            raise ValueError("threshold for %s has unsupported unit %r"
                             % (sensor, raw.get("unit"))) from exc
        version = raw.get("version")
        if version is None:
            version = "v%d" % index
        return "threshold", ThresholdVersion(
            sensor=sensor,
            version=str(version),
            effective_at=parse_time(raw.get("effective_at", raw.get("ts", 0))),
            warning=float(raw["warning"]),
            critical=float(raw["critical"]),
            unit=unit,
            source_index=index,
        )

    if event_type in ("reading", "sample", "measurement"):
        value = raw.get("value")
        if value is not None:
            value = float(value)
        return "reading", Reading(
            sensor=sensor,
            ts=parse_time(raw.get("ts", raw.get("time", 0))),
            value=value,
            unit=raw.get("unit", "C"),
            quality=str(raw.get("quality", "good")),
            source_index=index,
        )

    if event_type in ("alarm", "notification", "event"):
        severity = str(raw.get("severity") or raw.get("kind") or raw.get("level") or "").strip().lower()
        if not severity:
            raise ValueError("alarm event for %s is missing severity" % sensor)
        return "alarm", AlarmEvent(
            sensor=sensor,
            ts=parse_time(raw.get("ts", raw.get("time", 0))),
            severity=severity,
            alarm_id=raw.get("alarm_id") or raw.get("id"),
            source=str(raw.get("source", "bmc")),
            source_index=index,
        )

    raise ValueError("unknown event type %r for sensor %s" % (event_type, sensor))
