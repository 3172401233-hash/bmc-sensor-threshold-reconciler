"""Time parsing/formatting helpers (Python 3.8+, standard library only).

Every timestamp is normalized to timezone-aware UTC so that event-time
ordering and duration arithmetic are independent of the input timezone.
"""

from datetime import datetime, timezone
from typing import Union

TimestampLike = Union[datetime, int, float, str]


def parse_time(value):
    # type: (TimestampLike) -> datetime
    """Parse an ISO-8601 string, POSIX epoch seconds or a datetime.

    Naive ISO strings are interpreted as UTC.  A trailing ``Z`` is
    accepted (Python 3.8's ``fromisoformat`` does not understand it).
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, bool):
        raise ValueError("boolean is not a valid timestamp: %r" % (value,))
    elif isinstance(value, (int, float)):
        parsed = datetime.fromtimestamp(float(value), tz=timezone.utc)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("empty timestamp")
        if text[-1] in ("Z", "z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ValueError("could not parse timestamp %r" % (value,)) from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        raise ValueError("unsupported timestamp type %r" % (type(value),))
    return parsed.astimezone(timezone.utc)


def format_time(value):
    # type: (datetime) -> str
    """Render a datetime as an ISO-8601 UTC string with a ``Z`` suffix."""
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
