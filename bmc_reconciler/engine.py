"""Offline event-time state machine.

The engine consumes an unordered (possibly out-of-order) event list, sorts
observations by their *event time* (the input list order only breaks ties),
replays them into fixed half-open time slices and resolves every sensor to
one of OK / WARNING / CRITICAL / UNKNOWN.  System-level policy turns the
per-slice aggregate into edge-triggered THROTTLE / SHUTDOWN steps.

Key guarantees:

* A missing/stale/un-convertible sensor is UNKNOWN, never OK.
* A threshold version is selected by the *sample time* of each reading, so
  a threshold update never re-judges earlier historical events.
* A recovery event only clears an active alarm episode when its timestamp is
  not older than that episode's onset; stale recoveries are recorded.
* Critical conditions must persist for ``critical_dwell_seconds`` before a
  SHUTDOWN step is emitted (short spikes only produce THROTTLE).
"""

import math
from dataclasses import asdict
from datetime import timedelta

from .models import (
    ActionKind,
    DeviceAction,
    Health,
    Note,
    PolicyConfig,
    Reading,
    RunResult,
    RunSummary,
    SliceResult,
    SensorSnapshot,
    HEALTH_PRIORITY,
    coerce_event,
)
from .units import UnitError, convert_value

_BAD_QUALITY = {
    "missing", "bad", "invalid", "stale", "uncertain", "fault", "error",
}
_WARNING_SEVERITIES = {"warning", "warn"}
_CRITICAL_SEVERITIES = {"critical", "crit", "fatal"}
_RECOVERY_SEVERITIES = {
    "recovery", "recover", "recovered", "clear", "cleared", "ok", "normal",
}


class ThresholdRegistry:
    """Versioned threshold sets with time-effective lookup."""

    def __init__(self, versions):
        self._by_sensor = {}  # type: Dict[str, List[ThresholdVersion]]
        for version in versions:
            self._by_sensor.setdefault(version.sensor, []).append(version)
        for sensor, items in self._by_sensor.items():
            items.sort(key=lambda item: (item.effective_at, item.source_index))

    def sensors(self):
        # type: () -> Set[str]
        return set(self._by_sensor.keys())

    def versions_for(self, sensor):
        # type: (str) -> List[ThresholdVersion]
        return list(self._by_sensor.get(sensor, []))

    def version_at(self, sensor, at):
        """Latest version effective at ``at`` (inclusive), or ``None``."""
        items = self._by_sensor.get(sensor)
        if not items:
            return None
        chosen = None
        for version in items:
            if version.effective_at <= at:
                chosen = version
            else:
                break
        return chosen


class SensorTracker:
    """Per-sensor reconciliation of the measurement and alarm channels."""

    def __init__(self, sensor, registry, notes):
        self.sensor = sensor
        self.registry = registry
        self.notes = notes  # type: List[Note]

        # Measurement channel.  None means no reading has ever been seen;
        # once a reading arrives the vote is OK/WARNING/CRITICAL/UNKNOWN.
        self.measurement = None  # type: Optional[Health]
        self.measurement_reason = "no_reading"
        self.measure_detail = {}
        self.last_reading_ts = None

        # Explicit BMC alarm channel.  None means no alarm event has been
        # seen yet; an accepted recovery moves the channel to OK.
        self.alarm = None  # type: Optional[Health]
        self.alarm_reason = "no_alarm_events"
        self.alarm_onset = None
        self.active_alarm_id = None

        # Debounce state for the current CRITICAL run.  UNKNOWN keeps the
        # timer (a missing sensor after a critical must not erase it);
        # OK/WARNING reset it.
        self.critical_since = None

        self.ignored_stale_recoveries = 0
        self.unit_issues = 0

    def _add_note(self, kind, at, message, detail=None):
        self.notes.append(Note(
            kind=kind, sensor=self.sensor, at=at, message=message,
            detail=detail or {},
        ))

    def apply_reading(self, reading):
        self.last_reading_ts = reading.ts
        quality = str(reading.quality or "good").strip().lower()

        if reading.value is None:
            self.measurement = Health.UNKNOWN
            self.measurement_reason = "reading_missing"
            self.measure_detail = {
                "raw_value": None, "raw_unit": reading.unit, "quality": quality,
            }
            return
        if quality in _BAD_QUALITY:
            self.measurement = Health.UNKNOWN
            self.measurement_reason = "quality_%s" % quality
            self.measure_detail = {
                "raw_value": reading.value, "raw_unit": reading.unit,
                "quality": quality,
            }
            return

        version = self.registry.version_at(self.sensor, reading.ts)
        if version is None:
            self.measurement = Health.UNKNOWN
            self.measurement_reason = "no_threshold_version"
            self.measure_detail = {
                "raw_value": reading.value, "raw_unit": reading.unit,
            }
            self._add_note(
                "no_threshold_version", reading.ts,
                "sensor %s has no threshold version effective at the sample "
                "time %s" % (self.sensor, reading.ts.isoformat()),
            )
            return

        source_unit = reading.unit or version.unit
        try:
            converted = convert_value(reading.value, source_unit, version.unit)
        except UnitError as exc:
            self.unit_issues += 1
            self.measurement = Health.UNKNOWN
            self.measurement_reason = "unit_mismatch"
            self.measure_detail = {
                "raw_value": reading.value,
                "raw_unit": source_unit,
                "threshold_unit": version.unit,
                "version": version.version,
                "error": str(exc),
            }
            self._add_note("unit_mismatch", reading.ts, str(exc), {
                "raw_value": reading.value,
                "raw_unit": source_unit,
                "threshold_unit": version.unit,
                "version": version.version,
            })
            return

        self.measure_detail = {
            "raw_value": reading.value,
            "raw_unit": source_unit,
            "converted_value": converted,
            "threshold_unit": version.unit,
            "version": version.version,
            "warning": version.warning,
            "critical": version.critical,
        }
        if converted >= version.critical:
            self.measurement = Health.CRITICAL
            self.measurement_reason = "above_critical"
        elif converted >= version.warning:
            self.measurement = Health.WARNING
            self.measurement_reason = "above_warning"
        else:
            self.measurement = Health.OK
            self.measurement_reason = "within_limits"

    def apply_alarm(self, alarm):
        severity = str(alarm.severity or "").strip().lower()

        if severity in _WARNING_SEVERITIES:
            self.alarm = Health.WARNING
            self.alarm_reason = "bmc_alarm:warning"
            self.active_alarm_id = alarm.alarm_id
            if self.alarm_onset is None or alarm.ts < self.alarm_onset:
                self.alarm_onset = alarm.ts
            return

        if severity in _CRITICAL_SEVERITIES:
            self.alarm = Health.CRITICAL
            self.alarm_reason = "bmc_alarm:critical"
            self.active_alarm_id = alarm.alarm_id
            if self.alarm_onset is None:
                self.alarm_onset = alarm.ts
            else:
                self.alarm_onset = min(self.alarm_onset, alarm.ts)
            return

        if severity in _RECOVERY_SEVERITIES:
            if self.alarm not in (Health.WARNING, Health.CRITICAL) or self.alarm_onset is None:
                self._add_note(
                    "recovery_without_alarm", alarm.ts,
                    "recovery for %s has no active alarm episode; no state "
                    "change" % self.sensor,
                    {"alarm_id": alarm.alarm_id},
                )
                return
            if alarm.ts < self.alarm_onset:
                # A recovery stamped before the episode it would close is a
                # stale/duplicate event (typical of reordered arrival).
                self.ignored_stale_recoveries += 1
                self._add_note(
                    "stale_recovery_ignored", alarm.ts,
                    "recovery at %s is older than the active alarm onset %s; "
                    "not clearing the current alarm"
                    % (alarm.ts.isoformat(), self.alarm_onset.isoformat()),
                    {
                        "recovery_id": alarm.alarm_id,
                        "active_alarm_id": self.active_alarm_id,
                        "alarm_onset": self.alarm_onset,
                    },
                )
                return
            self.alarm = Health.OK
            self.alarm_reason = "recovered"
            self.alarm_onset = None
            self.active_alarm_id = alarm.alarm_id
            return

        self._add_note(
            "unknown_alarm_severity", alarm.ts,
            "unknown alarm severity %r for %s" % (alarm.severity, self.sensor),
        )

    def evaluate(self, slice_start, slice_end, stale_after_seconds):
        """Resolve the snapshot for the slice ending at ``slice_end``."""
        detail = {
            "measurement_health": self.measurement.value if self.measurement is not None else None,
            "alarm_health": self.alarm.value if self.alarm is not None else None,
        }
        detail.update(self.measure_detail)

        # Measurement vote: a channel with no readings at all is absent (not
        # a vote); unusable or stale data is an explicit UNKNOWN vote.
        measurement_vote = self.measurement
        measurement_reason = self.measurement_reason
        if self.last_reading_ts is None:
            measurement_vote = None
            measurement_reason = "no_reading"
        elif self.measurement == Health.UNKNOWN:
            measurement_vote = Health.UNKNOWN
        else:
            age = slice_end - self.last_reading_ts
            if age > timedelta(seconds=float(stale_after_seconds)):
                detail["last_known_health"] = self.measurement.value
                detail["sample_age_seconds"] = age.total_seconds()
                measurement_vote = Health.UNKNOWN
                measurement_reason = "stale_sample"

        candidates = []
        if measurement_vote is not None:
            candidates.append((measurement_vote, "measurement", measurement_reason))
        if self.alarm is not None:
            candidates.append((self.alarm, "alarm", self.alarm_reason))

        if not candidates:
            effective = Health.UNKNOWN
            source = "none"
            final_reason = measurement_reason
        else:
            effective, source, final_reason = max(
                candidates, key=lambda item: HEALTH_PRIORITY[item[0]]
            )
            if measurement_vote is not None and self.alarm is not None \
                    and measurement_vote == self.alarm:
                source = "reconciled"

        if effective == Health.CRITICAL:
            if self.critical_since is None:
                self.critical_since = slice_start
        elif effective in (Health.OK, Health.WARNING):
            self.critical_since = None

        return SensorSnapshot(
            sensor=self.sensor,
            health=effective,
            reason=final_reason,
            source=source,
            detail=detail,
        )


class Reconciler:
    """Offline state machine entry point."""

    def __init__(self, config=None, **kwargs):
        self.config = config if config is not None else PolicyConfig(**kwargs)
        if not isinstance(self.config, PolicyConfig):
            raise TypeError("config must be a PolicyConfig instance")

    def run(self, events):
        raw_events = list(events)
        parsed = [coerce_event(raw, index) for index, raw in enumerate(raw_events)]
        thresholds = [obj for kind, obj in parsed if kind == "threshold"]
        observations = [obj for kind, obj in parsed if kind != "threshold"]

        registry = ThresholdRegistry(thresholds)
        notes = []  # type: List[Note]
        sensor_ids = sorted(
            registry.sensors() | {event.sensor for event in observations}
        )
        trackers = {sid: SensorTracker(sid, registry, notes) for sid in sensor_ids}

        # Slices are driven by observation (reading/alarm) event times.
        # Threshold effective times only provide the timeline fallback when
        # threshold definitions exist but no observations were supplied.
        timeline = [event.ts for event in observations]
        if not timeline and thresholds:
            timeline = [version.effective_at for version in thresholds]

        slices = []  # type: List[SliceResult]
        actions = []  # type: List[DeviceAction]

        if not timeline:
            notes.append(Note(
                kind="empty_input", sensor=None, at=None,
                message="no threshold or observation events supplied",
            ))
        else:
            step = timedelta(seconds=float(self.config.slice_seconds))
            if step.total_seconds() <= 0:
                raise ValueError("slice_seconds must be a positive number")
            dwell = timedelta(seconds=float(self.config.critical_dwell_seconds))
            stale_after = self.config.stale_after()

            t_min = min(timeline)
            t_max = max(timeline)
            # +1 guarantees the final timestamp is inside a half-open slice
            # (an event exactly on the last boundary is still covered).
            slice_count = int(math.floor((t_max - t_min) / step)) + 1
            ordered = sorted(
                observations, key=lambda event: (event.ts, event.source_index)
            )
            pos = 0
            throttle_active = False
            shutdown_latched = False

            for index in range(slice_count):
                start = t_min + index * step
                end = start + step

                # Replay every event whose event time falls in [start, end).
                while pos < len(ordered) and ordered[pos].ts < end:
                    event = ordered[pos]
                    pos += 1
                    tracker = trackers[event.sensor]
                    if isinstance(event, Reading):
                        tracker.apply_reading(event)
                    else:
                        tracker.apply_alarm(event)

                snapshots = {
                    sid: trackers[sid].evaluate(start, end, stale_after)
                    for sid in sensor_ids
                }
                health = max(
                    (snapshots[sid].health for sid in sensor_ids),
                    key=lambda level: HEALTH_PRIORITY[level],
                    default=Health.UNKNOWN,
                )
                critical_sensors = [
                    sid for sid in sensor_ids if snapshots[sid].health == Health.CRITICAL
                ]
                warning_sensors = [
                    sid for sid in sensor_ids if snapshots[sid].health == Health.WARNING
                ]
                unknown_sensors = [
                    sid for sid in sensor_ids if snapshots[sid].health == Health.UNKNOWN
                ]
                sustained = [
                    sid for sid in critical_sensors
                    if trackers[sid].critical_since is not None
                    and end - trackers[sid].critical_since >= dwell
                ]

                if shutdown_latched or sustained:
                    desired = ActionKind.SHUTDOWN
                elif health in (Health.WARNING, Health.CRITICAL):
                    desired = ActionKind.THROTTLE
                elif health == Health.UNKNOWN and self.config.unknown_action == "throttle":
                    desired = ActionKind.THROTTLE
                else:
                    desired = ActionKind.NONE

                driver = sustained[0] if sustained else (
                    critical_sensors[0] if critical_sensors else (
                        warning_sensors[0] if warning_sensors else (
                            unknown_sensors[0] if unknown_sensors else None
                        )
                    )
                )

                if desired == ActionKind.SHUTDOWN:
                    if not throttle_active:
                        actions.append(DeviceAction(
                            kind=ActionKind.THROTTLE,
                            phase="trigger",
                            at=start,
                            sensor=driver,
                            reason="降频步骤：进入关机前先执行降频",
                            slice_index=index,
                            detail={
                                "step": 1,
                                "critical_sensors": critical_sensors,
                                "unknown_sensors": unknown_sensors,
                            },
                        ))
                        throttle_active = True
                    if not shutdown_latched:
                        shutdown_driver = sustained[0] if sustained else driver
                        actions.append(DeviceAction(
                            kind=ActionKind.SHUTDOWN,
                            phase="trigger",
                            at=start,
                            sensor=shutdown_driver,
                            reason="关机步骤：%s 临界状态持续达到 %.1f 秒去抖窗口"
                                   % (shutdown_driver, self.config.critical_dwell_seconds),
                            slice_index=index,
                            detail={
                                "step": 2,
                                "dwell_seconds": self.config.critical_dwell_seconds,
                                "critical_sensors": critical_sensors,
                            },
                        ))
                        shutdown_latched = True

                elif desired == ActionKind.THROTTLE:
                    if not throttle_active:
                        if critical_sensors:
                            why = "临界状态未达关机持续窗口，先降频抑制温升：%s" \
                                  % ",".join(critical_sensors)
                        elif warning_sensors:
                            why = "警告状态触发降频：%s" % ",".join(warning_sensors)
                        else:
                            why = "状态不确定（缺失/过期/单位异常），保守降频：%s" \
                                  % ",".join(unknown_sensors)
                        actions.append(DeviceAction(
                            kind=ActionKind.THROTTLE,
                            phase="trigger",
                            at=start,
                            sensor=driver,
                            reason=why,
                            slice_index=index,
                            detail={
                                "step": 1,
                                "critical_sensors": critical_sensors,
                                "warning_sensors": warning_sensors,
                                "unknown_sensors": unknown_sensors,
                            },
                        ))
                        throttle_active = True

                else:
                    if throttle_active and not shutdown_latched:
                        actions.append(DeviceAction(
                            kind=ActionKind.THROTTLE,
                            phase="release",
                            at=start,
                            sensor=None,
                            reason="全部传感器恢复正常范围，解除降频",
                            slice_index=index,
                            detail={"step": 1},
                        ))
                        throttle_active = False

                required_action = ActionKind.SHUTDOWN if shutdown_latched else desired
                reasons = [
                    "%s=%s/%s" % (sid, snapshots[sid].health.value, snapshots[sid].reason)
                    for sid in sensor_ids
                    if snapshots[sid].health != Health.OK
                ]
                slices.append(SliceResult(
                    index=index,
                    start=start,
                    end=end,
                    health=health,
                    required_action=required_action,
                    sustained_critical=bool(sustained),
                    sensors=snapshots,
                    critical_sensors=critical_sensors,
                    warning_sensors=warning_sensors,
                    unknown_sensors=unknown_sensors,
                    reasons=reasons,
                ))

        summary = RunSummary(
            event_count=len(raw_events),
            slice_count=len(slices),
            final_health=slices[-1].health if slices else Health.UNKNOWN,
            throttle_triggered=any(
                action.kind == ActionKind.THROTTLE and action.phase == "trigger"
                for action in actions
            ),
            throttle_released=any(
                action.kind == ActionKind.THROTTLE and action.phase == "release"
                for action in actions
            ),
            shutdown_triggered=any(
                action.kind == ActionKind.SHUTDOWN and action.phase == "trigger"
                for action in actions
            ),
            ignored_stale_recoveries=sum(
                tracker.ignored_stale_recoveries for tracker in trackers.values()
            ),
            unit_issues=sum(tracker.unit_issues for tracker in trackers.values()),
            missing_sensor_slices=sum(1 for slice_result in slices
                                       if slice_result.unknown_sensors),
        )
        threshold_map = {
            sid: [
                {
                    "sensor": version.sensor,
                    "version": version.version,
                    "effective_at": version.effective_at,
                    "warning": version.warning,
                    "critical": version.critical,
                    "unit": version.unit,
                }
                for version in registry.versions_for(sid)
            ]
            for sid in sorted(registry.sensors())
        }
        return RunResult(
            slices=slices,
            actions=actions,
            notes=notes,
            summary=summary,
            threshold_versions=threshold_map,
            config=asdict(self.config),
        )


def run_events(events, **config_kwargs):
    """Convenience function: ``run_events(events, slice_seconds=1)``."""
    return Reconciler(PolicyConfig(**config_kwargs)).run(events)
