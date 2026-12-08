"""Loading offline event files (JSON / JSONL) and persisting results."""

import json
import os

from .engine import Reconciler
from .models import PolicyConfig


def load_input(path):
    """Return ``(config_dict, events)`` from a ``.json`` or ``.jsonl`` file.

    JSON documents may be either a bare event list or an object with
    ``config`` and ``events`` keys.
    """
    with open(path, "r", encoding="utf-8") as handle:
        text = handle.read()

    if str(path).lower().endswith(".jsonl"):
        records = [
            json.loads(line) for line in text.splitlines() if line.strip()
        ]
        return {}, records

    data = json.loads(text)
    if isinstance(data, list):
        return {}, data
    if isinstance(data, dict):
        config = data.get("config") or {}
        events = data.get("events") or data.get("records") or []
        if not isinstance(config, dict):
            raise ValueError("the 'config' field must be a JSON object")
        if not isinstance(events, list):
            raise ValueError("the 'events' field must be a JSON list")
        return config, events
    raise ValueError("unsupported input document: expected a list or an object")


def build_config(config_dict=None, overrides=None):
    merged = dict(config_dict or {})
    if overrides:
        merged.update({
            key: value for key, value in overrides.items() if value is not None
        })
    return PolicyConfig(**merged)


def run_file(path, overrides=None):
    config_dict, events = load_input(path)
    return Reconciler(build_config(config_dict, overrides)).run(events)


def write_json(path, payload):
    directory = os.path.dirname(os.path.abspath(path))
    if directory and not os.path.isdir(directory):
        os.makedirs(directory, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
