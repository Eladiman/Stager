"""The processor: one message in; each habitat written in order; offsets done after the commit.

`submit` is the only way in (the Kafka consumer calls it in step 6; tests call it directly):
    track the offset → parse (invalid: dead letter, done) → seed the habitat's lane once
    → push into the reorder buffer → wake the habitat's worker.

One worker (an asyncio task) per habitat pulls from the buffer and writes one message at a time,
so a habitat is written in order and habitats run in parallel. An error that fails the whole
message (the database is unreachable) is retried, same message, with a growing pause: nothing is
skipped, so nothing is written out of order. A part failure is not an error here: the repository
already rolled that part back alone and reported it.

Backpressure: the processor never refuses a message; it tells the consumer when to pause a partition
(a habitat on it is stuck, or MAX_IN_FLIGHT messages are unfinished) and when it may resume (nothing
stuck and at most half that in flight). The waiting messages stay in Kafka, not in memory.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from typing import Protocol

from stager.domain import LastSeen, OpenState, Snapshot
from stager.messaging import OffsetTracker
from stager.parsing import InvalidMessage, parse_message
from stager.persistence import IngestResult
from stager.pipeline.buffer import ReorderBuffer
from stager.pipeline.cache import OpenStateCache

logger = logging.getLogger(__name__)

Key = bytes | str | None
Value = bytes | str
DeadLetter = Callable[[int, int, Key, Value, str], Awaitable[None]]  # partition, offset, key, value, reason


class Store(Protocol):
    """What the processor needs from the database; the Repository provides it."""

    async def ingest(self, snapshot: Snapshot, cached: OpenState | None) -> IngestResult: ...

    async def last_seen(self, habitat_id: str) -> LastSeen | None: ...


@dataclass(frozen=True)
class Retry:
    """Pauses between attempts of a failed write: first, doubled each time, up to limit."""

    first: float = 0.5
    limit: float = 30.0

    def pause(self, attempt: int) -> float:
        return min(self.first * 2**attempt, self.limit)


@dataclass(frozen=True)
class _Item:
    partition: int
    offset: int
    snapshot: Snapshot


class Processor:
    def __init__(
        self,
        store: Store,
        *,
        hold_seconds: float,
        max_in_flight: int,
        dead_letter: DeadLetter,
        retry: Retry = Retry(),
    ) -> None:
        self._store = store
        self._dead_letter = dead_letter
        self._retry = retry
        self._max_in_flight = max_in_flight
        self._buffer = ReorderBuffer[_Item](hold_seconds)
        self._cache = OpenStateCache()
        self._offsets = OffsetTracker()
        self._seeding = asyncio.Lock()
        self._wake: dict[str, asyncio.Event] = {}
        self._workers: dict[str, asyncio.Task[None]] = {}
        self._stuck: set[str] = set()
        self._crashed: set[str] = set()
        self._releasing: set[str] = set()  # habitats whose worker should stop after its current write
        self._partition_of: dict[str, int] = {}  # habitat -> the partition its messages come from

    # ------------------------------------------------------------------------- the way in

    async def submit(self, partition: int, offset: int, key: Key, value: Value) -> None:
        self._offsets.track(partition, offset)
        try:
            snapshot = parse_message(key, value)
        except InvalidMessage as invalid:
            await self._dead_letter(partition, offset, key, value, invalid.reason)
            self._offsets.done(partition, offset)
            return
        habitat_id = snapshot.habitat_id
        await self._seed(habitat_id)
        self._partition_of[habitat_id] = partition
        self._buffer.push(
            habitat_id, snapshot.counter, snapshot.recorded_ts, _Item(partition, offset, snapshot), time.monotonic()
        )
        self._worker(habitat_id).set()

    # ------------------------------------------------------------------------- for the consumer (step 6)

    def committable(self, partition: int) -> int | None:
        return self._offsets.committable(partition)

    def unfinished(self, partition: int) -> int:
        return self._offsets.unfinished(partition)

    @property
    def stuck(self) -> frozenset[str]:
        """Habitats whose current write keeps failing (the database is unreachable)."""
        return frozenset(self._stuck)

    @property
    def crashed(self) -> frozenset[str]:
        """Habitats whose worker stopped on a bug: nothing writes them until the pod restarts."""
        return frozenset(self._crashed)

    def should_pause(self, partition: int, sharing: int) -> bool:
        """Stop reading this partition: one of its habitats cannot be written, or too much is in flight."""
        return self._has_stuck(partition) or self.unfinished(partition) >= self._share(sharing)

    def may_resume(self, partition: int, sharing: int) -> bool:
        """Read a paused partition again: nothing on it is stuck, and the backlog is down to half."""
        return not self._has_stuck(partition) and self.unfinished(partition) <= self._share(sharing) // 2

    def _share(self, sharing: int) -> int:
        """One partition's part of MAX_IN_FLIGHT, so a stuck one cannot use up the room of the others."""
        return max(1, self._max_in_flight // sharing)

    async def release(self, partitions: Collection[int], grace: float) -> dict[int, int]:
        """Hand partitions to another pod: let each of their habitats finish the write in progress (up to
        `grace` seconds; then it is cancelled and rolls back), drop what they still hold, and return the
        offsets to commit for those partitions. Held messages were never committed, so the new owner
        reads them again."""
        partitions = set(partitions)
        habitats = [habitat for habitat, partition in self._partition_of.items() if partition in partitions]
        await self._stop_workers(habitats, grace)
        final = {p: offset for p in partitions if (offset := self._offsets.committable(p)) is not None}
        for habitat in habitats:
            self._forget(habitat)
        for partition in partitions:
            self._offsets.forget(partition)
        return final

    async def close(self, grace: float = 0.0) -> None:
        """Stop every worker: writes in progress may finish within `grace`, then are cancelled.
        A write cut off mid-transaction rolls back; its offset was never done."""
        habitats = list(self._workers)
        await self._stop_workers(habitats, grace)
        for habitat in habitats:
            self._forget(habitat)

    # ------------------------------------------------------------------------- internals

    async def _seed(self, habitat_id: str) -> None:
        """Start the habitat's lane from the database, once. A failed read is only a lost hint:
        the lane starts empty, and the order guard in the repository still decides."""
        if self._buffer.knows(habitat_id):
            return
        async with self._seeding:
            if self._buffer.knows(habitat_id):
                return
            try:
                last = await self._store.last_seen(habitat_id)
            except Exception:
                logger.warning(
                    "%s: could not read its last message; starting without it", habitat_id,
                    exc_info=True, extra={"habitat_id": habitat_id},
                )
                last = None
            self._buffer.seed(habitat_id, last)

    def _worker(self, habitat_id: str) -> asyncio.Event:
        """The habitat's wake-up event, starting its worker on first use."""
        if habitat_id not in self._workers:
            self._wake[habitat_id] = asyncio.Event()
            task = asyncio.create_task(self._run(habitat_id), name=f"writer {habitat_id}")
            self._workers[habitat_id] = task
            task.add_done_callback(lambda done: self._report_crash(habitat_id, done))
        return self._wake[habitat_id]

    def _report_crash(self, habitat_id: str, task: asyncio.Task[None]) -> None:
        if task.cancelled() or task.exception() is None:
            return
        logger.critical(
            "worker %s stopped", task.get_name(), exc_info=task.exception(), extra={"habitat_id": habitat_id}
        )
        if self._workers.get(habitat_id) is task:  # not already released to another pod
            self._crashed.add(habitat_id)

    async def _run(self, habitat_id: str) -> None:
        wake = self._wake[habitat_id]
        while habitat_id not in self._releasing:
            item = self._buffer.take(habitat_id, time.monotonic())
            if item is None:
                await self._sleep(habitat_id, wake)
            else:
                await self._write(habitat_id, item)

    async def _sleep(self, habitat_id: str, wake: asyncio.Event) -> None:
        """Until a message arrives for this habitat, or its gap's deadline passes."""
        wake.clear()
        deadline = self._buffer.wake_at(habitat_id)
        timeout = None if deadline is None else max(0.0, deadline - time.monotonic())
        try:
            await asyncio.wait_for(wake.wait(), timeout)
        except TimeoutError:
            pass

    async def _write(self, habitat_id: str, item: _Item) -> None:
        attempt = 0
        while True:
            try:
                result = await self._store.ingest(item.snapshot, self._cache.get(habitat_id))
                break
            except Exception:
                pause = self._retry.pause(attempt)
                logger.error(
                    "%s #%d: write failed, retrying in %.1f s", habitat_id, item.snapshot.counter, pause,
                    exc_info=True, extra={"habitat_id": habitat_id, "counter": item.snapshot.counter},
                )
                self._stuck.add(habitat_id)
                attempt += 1
                await asyncio.sleep(pause)
        self._stuck.discard(habitat_id)
        self._cache.record(habitat_id, result)
        self._offsets.done(item.partition, item.offset)

    async def _stop_workers(self, habitats: list[str], grace: float) -> None:
        """Ask the workers to stop after their current write; cancel any still running after `grace`."""
        tasks = [self._workers[habitat] for habitat in habitats if habitat in self._workers]
        for habitat in habitats:
            self._releasing.add(habitat)
            if habitat in self._wake:
                self._wake[habitat].set()  # a sleeping worker wakes up and sees it should stop
        if tasks:
            _, running = await asyncio.wait(tasks, timeout=grace)
            for task in running:
                task.cancel()
            await asyncio.gather(*running, return_exceptions=True)

    def _forget(self, habitat_id: str) -> None:
        self._buffer.forget(habitat_id)
        self._cache.forget(habitat_id)
        self._partition_of.pop(habitat_id, None)
        self._stuck.discard(habitat_id)
        self._crashed.discard(habitat_id)
        self._releasing.discard(habitat_id)
        self._wake.pop(habitat_id, None)
        self._workers.pop(habitat_id, None)

    def _has_stuck(self, partition: int) -> bool:
        return any(self._partition_of.get(habitat) == partition for habitat in self._stuck)
