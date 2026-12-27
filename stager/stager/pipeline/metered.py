"""Measures the store and the dead letters from the outside (the Decorator pattern).

The processor and the watchdog use a MeteredStore exactly like the store inside it, so neither they
nor the repository know about metrics.
"""
from __future__ import annotations

import time
from typing import Protocol

from stager.domain import LastSeen, OpenState, Snapshot
from stager.monitoring import UNKNOWN_HABITAT, Metrics
from stager.persistence import IngestResult
from stager.pipeline.processor import DeadLetter, Key, Store, Value
from stager.pipeline.watchdog import SilenceStore


class FullStore(Store, SilenceStore, Protocol):
    """Everything the pipeline needs from the database."""


class MeteredStore:
    def __init__(self, store: FullStore, metrics: Metrics) -> None:
        self._store = store
        self._metrics = metrics

    async def ingest(self, snapshot: Snapshot, cached: OpenState | None) -> IngestResult:
        started = time.perf_counter()
        try:
            result = await self._store.ingest(snapshot, cached)
        except Exception:
            self._metrics.write_errors.inc()
            raise
        self._metrics.write_seconds.observe(time.perf_counter() - started)
        self._count(snapshot, result)
        return result

    async def last_seen(self, habitat_id: str) -> LastSeen | None:
        return await self._store.last_seen(habitat_id)

    async def close_silent(self) -> tuple[str, ...]:
        closed = await self._store.close_silent()
        for habitat_id in closed:
            self._metrics.stale_closes.labels(habitat_id).inc()
        return closed

    def _count(self, snapshot: Snapshot, result: IngestResult) -> None:
        metrics, position = self._metrics, result.position
        outcome = "events_failed" if position is None else position.verdict.value
        metrics.messages.labels(snapshot.habitat_id, outcome).inc()
        metrics.interval_changes.inc(result.changes)
        for failure in result.failures:
            metrics.part_failures.labels(failure.part).inc()
        if result.retracted:
            metrics.retractions.inc()
        if position is None:
            return
        metrics.lost_messages.inc(position.lost)
        if position.verdict.moves_state:  # late and duplicate messages would distort both
            sent = snapshot.recorded_ts.timestamp()
            metrics.last_message.labels(snapshot.habitat_id).set(sent)
            metrics.delay_seconds.observe(max(0.0, time.time() - sent))


def metered_dead_letter(send: DeadLetter, metrics: Metrics) -> DeadLetter:
    async def send_and_count(partition: int, offset: int, key: Key, value: Value, reason: str) -> None:
        await send(partition, offset, key, value, reason)
        metrics.messages.labels(UNKNOWN_HABITAT, "invalid").inc()

    return send_and_count
