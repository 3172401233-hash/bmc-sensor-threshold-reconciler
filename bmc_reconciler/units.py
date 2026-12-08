"""Unit normalization and conversion for BMC sensor readings.

Temperature units (C/F/K) use offset conversions; other linear units use
plain factors.  Unknown units or dimension-incompatible conversions raise
:class:`UnitError` so the caller can mark the reading as uncertain instead
of silently comparing raw numbers with mismatched units.
"""


class UnitError(ValueError):
    """Raised when a unit is unknown or cannot be converted to the target."""


_CANONICAL_ALIASES = {
    "c": "C",
    "celsius": "C",
    "degc": "C",
    "degreesc": "C",
    "\u00b0c": "C",
    "f": "F",
    "fahrenheit": "F",
    "degf": "F",
    "degreesf": "F",
    "\u00b0f": "F",
    "k": "K",
    "kelvin": "K",
    "%": "%",
    "percent": "%",
    "pct": "%",
    "rpm": "rpm",
    "r/min": "rpm",
    "rmp": "rpm",
    "revolutions_per_minute": "rpm",
    "w": "W",
    "watt": "W",
    "watts": "W",
    "wattage": "W",
    "kw": "kW",
    "kilowatt": "kW",
    "kilowatts": "kW",
}

_TEMPERATURE_UNITS = ("C", "F", "K")
_LINEAR_FACTOR_TO_BASE = {"%": 1.0, "rpm": 1.0, "W": 1.0, "kW": 1000.0}
_UNIT_DIMENSION = {"%": "ratio", "rpm": "rotation_speed",
                   "W": "power", "kW": "power"}


def normalize_unit(unit):
    # type: (object) -> str
    """Return the canonical unit name, or raise :class:`UnitError`."""
    if unit is None:
        raise UnitError("unit is required")
    text = str(unit).strip()
    if not text:
        raise UnitError("unit is empty")
    if text in _TEMPERATURE_UNITS or text in _LINEAR_FACTOR_TO_BASE:
        return text
    canonical = _CANONICAL_ALIASES.get(text.lower())
    if canonical is None:
        raise UnitError("unknown unit: %r" % (unit,))
    return canonical


def is_temperature_unit(unit):
    return normalize_unit(unit) in _TEMPERATURE_UNITS


def _to_celsius(value, unit):
    number = float(value)
    if unit == "C":
        return number
    if unit == "F":
        return (number - 32.0) * 5.0 / 9.0
    if unit == "K":
        return number - 273.15
    raise UnitError("not a temperature unit: %r" % (unit,))


def _from_celsius(value_celsius, unit):
    number = float(value_celsius)
    if unit == "C":
        return number
    if unit == "F":
        return number * 9.0 / 5.0 + 32.0
    if unit == "K":
        return number + 273.15
    raise UnitError("not a temperature unit: %r" % (unit,))


def convert_value(value, from_unit, to_unit):
    # type: (float, object, object) -> float
    """Convert ``value`` from ``from_unit`` to ``to_unit``.

    Raises :class:`UnitError` for unknown units or incompatible dimensions.
    """
    source = normalize_unit(from_unit)
    target = normalize_unit(to_unit)
    if source == target:
        return float(value)
    if source in _TEMPERATURE_UNITS and target in _TEMPERATURE_UNITS:
        return _from_celsius(_to_celsius(value, source), target)
    if source in _TEMPERATURE_UNITS or target in _TEMPERATURE_UNITS:
        raise UnitError("incompatible unit dimensions: %s (temperature) -> %s" % (source, target))
    source_dimension = _UNIT_DIMENSION.get(source)
    target_dimension = _UNIT_DIMENSION.get(target)
    if source_dimension is None or target_dimension is None:
        raise UnitError("unknown unit conversion: %s -> %s" % (source, target))
    if source_dimension != target_dimension:
        raise UnitError("incompatible unit dimensions: %s (%s) -> %s (%s)"
                        % (source, source_dimension, target, target_dimension))
    base_value = float(value) * _LINEAR_FACTOR_TO_BASE[source]
    return base_value / _LINEAR_FACTOR_TO_BASE[target]
