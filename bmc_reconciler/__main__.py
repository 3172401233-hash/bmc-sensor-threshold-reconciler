"""Command line entry point for the BMC rack reconciler.

Invocations:

* ``python -m bmc_reconciler --input events.json [--output result.json]``
    Legacy per-sensor slice state machine (unchanged contract).
* ``python -m bmc_reconciler replay --input stream.json [--output out.json]
   [--clock-sync auto|explicit|none] [--config config.json]``
    Rack-level cross-BMC fusion replay (the acceptance path).
* ``python -m bmc_reconciler acceptance [--nodes 48] [--seed 20261209]
   [--duration 480] [--json report.json] [--strict]``
    Run the built-in deterministic SLA acceptance benchmark.
"""

import argparse
import json
import sys

from .io import run_file, write_json


def _build_legacy_parser():
    parser = argparse.ArgumentParser(
        prog="python -m bmc_reconciler",
        description="Offline BMC sensor threshold/recovery state machine.",
    )
    parser.add_argument("--input", "-i", required=True,
                        help="path to a JSON or JSONL event file")
    parser.add_argument("--output", "-o",
                        help="path to write the JSON result (default: stdout)")
    parser.add_argument("--slice-seconds", type=float, default=None)
    parser.add_argument("--critical-dwell-seconds", type=float, default=None)
    parser.add_argument("--stale-after-seconds", type=float, default=None)
    parser.add_argument("--unknown-action", choices=["throttle", "none"],
                        default=None)
    return parser


def _run_legacy(argv):
    args = _build_legacy_parser().parse_args(argv)
    if _looks_like_rack_stream(args.input):
        return _run_replay(["--input", args.input] +
                           (["--output", args.output] if args.output else []))
    overrides = {
        "slice_seconds": args.slice_seconds,
        "critical_dwell_seconds": args.critical_dwell_seconds,
        "stale_after_seconds": args.stale_after_seconds,
        "unknown_action": args.unknown_action,
    }
    result = run_file(args.input, overrides)
    if args.output:
        write_json(args.output, result.to_dict())
        print("result written to %s" % args.output, file=sys.stderr)
    else:
        sys.stdout.write(result.to_json(indent=2) + "\n")
    summary = result.summary
    print(
        "legacy slices=%d final_health=%s throttle=%s shutdown=%s "
        "stale_recoveries=%d unit_issues=%d notes=%d"
        % (summary.slice_count, summary.final_health.value,
           summary.throttle_triggered, summary.shutdown_triggered,
           summary.ignored_stale_recoveries, summary.unit_issues,
           len(result.notes)),
        file=sys.stderr,
    )
    return 0


def _looks_like_rack_stream(path):
    """Detect the rich multi-BMC rack schema vs the legacy flat schema."""
    try:
        with open(path, "r", encoding="utf-8") as handle:
            text = handle.read()
    except OSError:
        return False
    markers = ("bmc_id", "node_id", "rack_id", "clock_offset", "skew_seconds",
               '"bmc"', '"host"', "clock_sync", "common_min_nodes",
               "control_max_messages")
    if any(marker in text for marker in markers):
        return True
    if str(path).lower().endswith(".jsonl"):
        for line in text.splitlines():
            if line.strip() and ('"node"' in line or '"bmc"' in line):
                return True
    return False


def _load_rack_input(path):
    from .rack import RackConfig
    with open(path, "r", encoding="utf-8") as handle:
        text = handle.read()
    if str(path).lower().endswith(".jsonl"):
        events = [json.loads(line) for line in text.splitlines() if line.strip()]
        config_dict = {}
    else:
        data = json.loads(text)
        if isinstance(data, list):
            events = data
            config_dict = {}
        elif isinstance(data, dict):
            events = data.get("events") or data.get("records") or []
            config_dict = data.get("config") or {}
        else:
            raise ValueError("unsupported input document: expected list or object")
    return config_dict, events


def _run_replay(argv):
    parser = argparse.ArgumentParser(
        prog="python -m bmc_reconciler replay",
        description="Rack-level cross-BMC event replay and fusion.",
    )
    parser.add_argument("--input", "-i", required=True)
    parser.add_argument("--output", "-o")
    parser.add_argument("--config", "-c",
                        help="optional RackConfig JSON file (merged over input config)")
    parser.add_argument("--clock-sync", choices=["auto", "explicit", "none"],
                        default=None)
    args = parser.parse_args(argv)

    from .rack import RackConfig, replay

    config_dict, events = _load_rack_input(args.input)
    if args.config:
        with open(args.config, "r", encoding="utf-8") as handle:
            file_config = json.load(handle)
        merged = dict(config_dict)
        merged.update(file_config)
        config_dict = merged
    config = RackConfig.from_dict(config_dict)
    report = replay(events, config=config, clock_sync=args.clock_sync)
    payload = report.to_dict()
    if args.output:
        write_json(args.output, payload)
        print("rack result written to %s" % args.output, file=sys.stderr)
    else:
        sys.stdout.write(report.to_json(indent=2) + "\n")
    summary = payload["summary"]
    budget = payload["budget"]
    metrics = dict(summary)
    metrics.update(budget)
    print(
        "rack replay: events=%(events_seen)d nodes=%(nodes)d sensors=%(sensors)d "
        "control_messages=%(control_messages)d throttle=%(throttle_triggers)d "
        "shutdown=%(shutdown_triggers)d cancelled_spikes=%(common_transient_cancellations)d "
        "coalesced_groups=%(coalesced_groups)d state_records=%(retained_state_records)d"
        % metrics,
        file=sys.stderr,
    )
    return 0


def _run_acceptance(argv):
    from .acceptance import main as acceptance_main
    return acceptance_main(argv)


def main(argv=None):
    """CLI entry point.

    ``argv`` is the argument list excluding the program name.  A leading
    ``replay`` / ``acceptance`` token selects the rack-level subcommands;
    everything else uses the legacy ``--input`` contract.
    """
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "replay":
        return _run_replay(argv[1:])
    if argv and argv[0] == "acceptance":
        return _run_acceptance(argv[1:])
    return _run_legacy(argv)


if __name__ == "__main__":
    sys.exit(main())
