"""Where a message stands relative to the last one processed for its habitat.

Pure: the caller reads the habitat's last state (under its row lock) and acts on the verdict.
The rule is timestamp first, counter second, so a producer restart (counter reset) is tolerated.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum


class Verdict(Enum):
    FIRST = "first"            # no message processed for this habitat yet
    IN_ORDER = "in_order"      # newer than the last one
    CLOCK_BACK = "clock_back"  # not newer, but the very next counter: the clock moved back (DST / NTP)
    DUPLICATE = "duplicate"    # the same message again (Kafka redelivery)
    LATE = "late"              # older than the last one: time series only

    @property
    def moves_state(self) -> bool:
        """Whether this message may change intervals and becomes the habitat's last message."""
        return self in (Verdict.FIRST, Verdict.IN_ORDER, Verdict.CLOCK_BACK)


@dataclass(frozen=True)
class LastSeen:
    """The last message processed for a habitat (a `current_habitat_state` row)."""

    counter: int
    ts: datetime


@dataclass(frozen=True)
class Position:
    verdict: Verdict
    lost: int = 0                        # messages skipped: the counter jumped by more than 1
    counter_reset: bool = False          # time moved forward but the counter did not: producer restart
    silent_for: timedelta | None = None  # the gap since the last message, when longer than the stale limit


def classify(last: LastSeen | None, counter: int, ts: datetime, stale_after: timedelta) -> Position:
    if last is None:
        return Position(Verdict.FIRST)
    if ts == last.ts and counter == last.counter:
        return Position(Verdict.DUPLICATE)
    if ts > last.ts:
        gap = ts - last.ts
        return Position(
            Verdict.IN_ORDER,
            lost=max(counter - last.counter - 1, 0),
            counter_reset=counter <= last.counter,
            silent_for=gap if gap > stale_after else None,
        )
    if counter == last.counter + 1:
        return Position(Verdict.CLOCK_BACK)
    return Position(Verdict.LATE)
