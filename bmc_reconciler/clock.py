"""Per-BMC clock skew handling for offline event replay.

Every BMC stamps events with its own wall clock.  Nodes in a rack are
not synchronised, so the same physical onset can appear at different
reported times.  This module (a) applies explicitly supplied clock
corrections and (b) estimates static per-source offsets from correlated
thermal milestones when no metadata is available.

Convention used throughout:

* ``offset`` is the amount by which the BMC clock is *fast* relative to
  the reference (true) timeline: ``reported = true + offset``.
* The corrected time is therefore ``true_estimate = reported - offset``.
* Event fields ``clock_offset_seconds`` / ``skew_seconds`` and config
  ``clock_offsets`` use this same "BMC fast" convention.
* ``clock_correction_seconds`` uses the opposite sign: it is added to
  the reported time (``true = reported + correction``).

Only the Python standard library is used.
"""

from datetime import timedelta
from statistics import median

from .timeutil import parse_time


class ClockError(ValueError):
    """Raised when clock metadata is malformed."""


def _as_float(value, name):
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ClockError("clock field %r is not numeric: %r" % (name, value)) from exc


def event_offset(event, source_id, config_offsets=None):
    """Return the "BMC fast" offset (seconds) for one raw event.

    Explicit per-event metadata wins over the per-source config map.
    Returns ``0.0`` when no correction is supplied.
    """
    config_offsets = config_offsets or {}
    offset = config_offsets.get(source_id, 0.0)
    offset = _as_float(offset, "clock_offsets[%r]" % source_id) or 0.0

    if event is not None:
        if event.get("clock_offset_seconds") is not None:
            offset = _as_float(event.get("clock_offset_seconds"),
                               "clock_offset_seconds")
        elif event.get("skew_seconds") is not None:
            offset = _as_float(event.get("skew_seconds"), "skew_seconds")
        elif event.get("clock_correction_seconds") is not None:
            correction = _as_float(event.get("clock_correction_seconds"),
                                   "clock_correction_seconds")
            offset = -correction
        elif event.get("bmc_clock_offset_seconds") is not None:
            offset = _as_float(event.get("bmc_clock_offset_seconds"),
                               "bmc_clock_offset_seconds")
    return float(offset)


def correct_time(reported, offset_seconds):
    """Subtract a "BMC fast" offset from a parsed timestamp."""
    return reported - timedelta(seconds=float(offset_seconds))


def estimate_offsets(milestones, cluster_gap_seconds=20.0,
                     min_sources=2, max_clusters=None):
    """Estimate per-source static offsets from correlated onset milestones.

    ``milestones`` is an iterable of ``(source_id, reported_datetime)``
    pairs marking the start of shared thermal episodes (critical alarm or
    a transition into a critical/high state).

    Single-linkage clustering is fragile when sparse noisy milestones
    bridge episodes, so this uses a robust *consensus window*: slide a
    window of width ``cluster_gap_seconds`` over the sorted milestones
    and pick the window containing the most distinct sources (a rack-wide
    synchronous event is the strongest clock anchor).  Within a chosen
    window each source's earliest onset votes for its offset relative to
    the median onset.  Sources covered by a consensus are removed and the
    search repeats for the remaining sources so smaller correlated
    episodes (e.g. a redundant BMC pair) are also aligned.

    Returns ``(offsets, residual_seconds)`` where ``offsets`` maps source
    id -> "BMC fast" seconds and ``residual_seconds`` is the median
    absolute onset deviation inside the primary consensus (a skew
    spread/uncertainty bound).  The common-mode shift of all clocks is
    unobservable from the stream and is intentionally left relative to
    the consensus median.
    """
    points = []
    for source_id, when in milestones:
        if source_id is None or when is None:
            continue
        when_dt = parse_time(when) if not hasattr(when, "year") else when
        points.append((str(source_id), when_dt))
    points.sort(key=lambda item: item[1])

    if not points:
        return {}, 0.0

    width = timedelta(seconds=float(cluster_gap_seconds))
    offsets = {}
    assigned = set()
    residual = 0.0
    primary = True

    for _ in range(max_clusters or 16):
        best_window = None
        best_unassigned = 0
        for index, (_, start_when) in enumerate(points):
            window = [(source_id, when)
                      for source_id, when in points[index:]
                      if when - start_when <= width]
            window_sources = {source_id for source_id, _ in window}
            if len(window_sources) < min_sources:
                continue
            unassigned = len(window_sources - assigned)
            if unassigned > best_unassigned:
                best_unassigned = unassigned
                best_window = window
        if best_window is None or best_unassigned == 0:
            break

        representative_by_source = {}
        for source_id, when in best_window:
            representative_by_source.setdefault(source_id, []).append(when)
        representative = {
            source_id: sorted(values)[len(values) // 2]
            for source_id, values in representative_by_source.items()
        }
        times = sorted(representative.values())
        reference = times[len(times) // 2]
        deviations = []
        for source_id, when in representative.items():
            vote = (when - reference).total_seconds()
            if source_id not in offsets:
                offsets[source_id] = float(vote)
                assigned.add(source_id)
            deviations.append(abs((when - reference).total_seconds() - vote))
        if primary:
            residual = float(median(deviations)) if deviations else 0.0
            primary = False

    return offsets, residual


def align_events(raw_events, source_of=None, milestones=None,
                 config_offsets=None, cluster_gap_seconds=20.0,
                 clock_sync="auto"):
    """Attach corrected timestamps to raw event dicts.

    Returns ``(enriched, offsets, residual)`` where ``enriched`` is a list
    of dicts with keys ``index/raw/source/offset/reported_at/true_at``.
    ``clock_sync`` is one of ``"explicit"`` (config/event offsets only),
    ``"auto"`` (estimate remaining sources from ``milestones``) or
    ``"none"`` (no correction).
    """
    enriched = []
    for index, raw in enumerate(raw_events):
        source_id = source_of(raw, index) if source_of else str(
            raw.get("bmc_id") or raw.get("source") or raw.get("bmc") or "bmc-0")
        offset = event_offset(raw, source_id, config_offsets)
        enriched.append({
            "index": index,
            "raw": raw,
            "source": source_id,
            "offset": offset,
        })

    estimated = {}
    residual = 0.0
    if clock_sync == "auto" and milestones:
        estimated, residual = estimate_offsets(
            list(milestones), cluster_gap_seconds=cluster_gap_seconds)

    final_offsets = {}
    for item in enriched:
        source_id = item["source"]
        if clock_sync == "none":
            offset = 0.0
        elif item["offset"] != 0.0 or source_id in (config_offsets or {}):
            offset = item["offset"]
        elif source_id in estimated:
            offset = estimated[source_id]
        else:
            offset = 0.0
        item["offset"] = float(offset)
        final_offsets[source_id] = offset

    for item in enriched:
        raw = item["raw"]
        time_field = raw.get("ts", raw.get("time", raw.get("timestamp",
                              raw.get("event_time", raw.get("effective_at", 0)))))
        reported_at = parse_time(time_field)
        item["reported_at"] = reported_at
        item["true_at"] = correct_time(reported_at, item["offset"])

    return enriched, final_offsets, residual
