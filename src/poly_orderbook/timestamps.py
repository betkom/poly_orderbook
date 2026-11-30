"""UTC conversion at input/display boundaries without rounding nanosecond cursors."""

import re
from datetime import UTC, datetime


def parse_timestamp(value: str) -> int:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("use an ISO 8601 timestamp with timezone") from exc
    if parsed.tzinfo is None:
        raise ValueError("timestamp requires an explicit timezone, e.g. Z")
    fraction = re.search(r"[T ]\d{2}:\d{2}:\d{2}[.,](\d+)", value)
    digits = fraction[1] if fraction else ""
    if len(digits) > 9:
        raise ValueError("timestamp supports at most nine fractional digits")
    nanoseconds = int(digits.ljust(9, "0")) if digits else 0
    delta = parsed.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return (
        (delta.days * 86400 + delta.seconds) * 1_000_000_000
        + delta.microseconds * 1000
        + nanoseconds % 1000
    )


def format_timestamp(ns: int) -> str:
    seconds, fraction = divmod(ns, 1_000_000_000)
    moment = datetime.fromtimestamp(seconds, UTC)
    return f"{moment:%Y-%m-%dT%H:%M:%S}.{fraction:09d}Z"
