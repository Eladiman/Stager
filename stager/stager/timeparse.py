"""Timestamps in habitat messages.

`timestamp` is authoritative and must carry its UTC offset (producers send Israel local time,
e.g. 2026-12-15T16:39:25.685997+02:00), so every moment is exact without guessing a zone.
`captured_at` is informational: parsed defensively and never fails a message.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone, tzinfo

# 2026-11-19T13:13:37:1337 -> 2026-11-19T13:13:37.1337 (colon before the fraction)
COLON_FRACTION = re.compile(r"^(?P<seconds>.+T\d{2}:\d{2}:\d{2}):(?P<fraction>\d+)(?P<offset>.*)$")


def parse_event_time(text: str) -> datetime:
    """Parse the message `timestamp`, keeping the offset it was sent with.

    Raises ValueError if it is not ISO 8601 or has no UTC offset.
    """
    moment = datetime.fromisoformat(text)
    if moment.utcoffset() is None:
        raise ValueError(f"timestamp has no UTC offset: {text!r}")
    return moment


def parse_captured_at(text: str | None, default_offset: tzinfo) -> datetime | None:
    """Parse `captured_at` to UTC; None if missing or unreadable.

    Accepts the colon-before-fraction variant. Without an offset it is read in the
    timestamp's offset (`default_offset`), since both come from the same source.
    """
    if not text:
        return None
    match = COLON_FRACTION.match(text)
    if match:
        text = f"{match['seconds']}.{match['fraction']}{match['offset']}"
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        return None
    if moment.utcoffset() is None:
        moment = moment.replace(tzinfo=default_offset)
    return moment.astimezone(timezone.utc)
