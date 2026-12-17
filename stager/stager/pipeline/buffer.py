"""Per-habitat reorder buffer: hold messages briefly so each habitat's messages are written in order.

One priority queue (a heap on timestamp, then counter) per habitat; the habitat's worker pulls from it
when it is free. The top message may go unless the ordering rule says it is newer than the last one
taken *and* messages are missing before it; then it waits until the oldest held message has waited
the hold window. While the worker is busy nothing leaves the heap, so a late predecessor can still
slot in ahead.

Pure: no clock and no timers. The caller passes `now` (monotonic seconds) and asks `wake_at` when
to try again.
"""
from __future__ import annotations

import heapq
import itertools
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from stager.domain import LastSeen, Verdict, classify

NO_STALE_LIMIT = timedelta.max  # the buffer only orders; staleness is the repository's business


@dataclass(order=True)
class _Held[T]:
    ts: datetime
    counter: int
    seq: int                                   # arrival order: breaks ties, so items are never compared
    arrived: float = field(compare=False)
    item: T = field(compare=False)


@dataclass
class _Lane[T]:
    last: LastSeen | None                      # the last message taken for this habitat
    held: list[_Held[T]] = field(default_factory=list)  # a heap: held[0] is the smallest


class ReorderBuffer[T]:
    def __init__(self, hold_seconds: float) -> None:
        self._hold = hold_seconds
        self._lanes: dict[str, _Lane[T]] = {}
        self._seq = itertools.count()

    def knows(self, habitat_id: str) -> bool:
        return habitat_id in self._lanes

    def seed(self, habitat_id: str, last: LastSeen | None) -> None:
        """Start a habitat's lane from the last message already written (None: a new habitat)."""
        self._lanes.setdefault(habitat_id, _Lane(last))

    def push(self, habitat_id: str, counter: int, ts: datetime, item: T, now: float) -> None:
        lane = self._lanes.setdefault(habitat_id, _Lane(None))
        heapq.heappush(lane.held, _Held(ts, counter, next(self._seq), now, item))

    def take(self, habitat_id: str, now: float) -> T | None:
        """The habitat's next message if it may go now, else None (ask again at `wake_at`)."""
        lane = self._lanes.get(habitat_id)
        if lane is None or not lane.held or self._waiting(lane, now):
            return None
        top = heapq.heappop(lane.held)
        if classify(lane.last, top.counter, top.ts, NO_STALE_LIMIT).verdict.moves_state:
            lane.last = LastSeen(top.counter, top.ts)
        return top.item

    def wake_at(self, habitat_id: str) -> float | None:
        """When a waiting habitat's top message may go anyway; None if it is not waiting."""
        lane = self._lanes.get(habitat_id)
        if lane is None or not lane.held or not self._hole_before_top(lane):
            return None
        return self._oldest_arrival(lane) + self._hold

    def pending(self, habitat_id: str) -> int:
        lane = self._lanes.get(habitat_id)
        return len(lane.held) if lane else 0

    def forget(self, habitat_id: str) -> list[T]:
        """Drop a habitat's lane (its partition moved away); returns what was still held."""
        lane = self._lanes.pop(habitat_id, None)
        return [held.item for held in sorted(lane.held)] if lane else []

    def _waiting(self, lane: _Lane[T], now: float) -> bool:
        return self._hole_before_top(lane) and now < self._oldest_arrival(lane) + self._hold

    @staticmethod
    def _hole_before_top(lane: _Lane[T]) -> bool:
        top = lane.held[0]
        position = classify(lane.last, top.counter, top.ts, NO_STALE_LIMIT)
        return position.verdict is Verdict.IN_ORDER and position.lost > 0

    @staticmethod
    def _oldest_arrival(lane: _Lane[T]) -> float:
        return min(held.arrived for held in lane.held)
