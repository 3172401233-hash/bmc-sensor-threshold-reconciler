"""BMC sensor threshold / recovery reconciliation for a rack.

Two layers are provided, both standard-library only:

* :class:`bmc_reconciler.engine.Reconciler` -- the original offline
  per-sensor threshold/recovery slice state machine (legacy API, covered
  by ``tests/test_reconciler.py``).
* :class:`bmc_reconciler.rack.RackGuard` / :func:`bmc_reconciler.rack.replay`
  -- the rack-level cross-BMC fusion engine with clock-skew alignment,
  missing-sensor correlation, common-mode transient suppression, the
  critical->action latency path and budgeted/coalesced control output.
* :mod:`bmc_reconciler.acceptance` -- deterministic replay scenarios and
  SLA metrics (zero critical misses, false-action rate, <=2 s latency,
  control/memory budgets).
"""

from .engine import Reconciler, SensorTracker, ThresholdRegistry, run_events
from .models import (
    ActionKind,
    AlarmEvent,
    DeviceAction,
    Health,
    PolicyConfig,
    Reading,
    RunResult,
    SliceResult,
    ThresholdVersion,
    coerce_event,
)
from .units import UnitError, convert_value, normalize_unit
from .clock import estimate_offsets, event_offset, correct_time
from .rack import (
    ControlGovernor,
    ControlMessage,
    RackConfig,
    RackCoordinator,
    RackGuard,
    RackPattern,
    ReplayReport,
    VersionBook,
    canonical_sensor,
    parse_raw_event,
    replay,
    reconcile_events,
)

try:  # acceptance harness (stdlib only, but keep import lightweight)
    from .acceptance import (
        AcceptanceReport,
        Scenario,
        build_scenario,
        run_acceptance,
    )
except Exception:  # pragma: no cover - defensive; acceptance ships with package
    AcceptanceReport = None
    Scenario = None
    build_scenario = None
    run_acceptance = None

__version__ = "2.0.0"

__all__ = [
    "Reconciler",
    "SensorTracker",
    "ThresholdRegistry",
    "run_events",
    "Health",
    "ActionKind",
    "PolicyConfig",
    "ThresholdVersion",
    "Reading",
    "AlarmEvent",
    "SliceResult",
    "DeviceAction",
    "RunResult",
    "coerce_event",
    "convert_value",
    "normalize_unit",
    "UnitError",
    "__version__",
    "RackGuard",
    "RackConfig",
    "RackCoordinator",
    "RackPattern",
    "ControlMessage",
    "ControlGovernor",
    "ReplayReport",
    "VersionBook",
    "canonical_sensor",
    "parse_raw_event",
    "replay",
    "reconcile_events",
    "estimate_offsets",
    "event_offset",
    "correct_time",
    "run_acceptance",
    "build_scenario",
    "Scenario",
    "AcceptanceReport",
]
