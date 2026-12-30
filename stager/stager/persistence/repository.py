"""Write one parsed message to the database: one transaction, a savepoint per part.

Parts, in order:
    events                          lock the habitat's state row, classify the message, diff its state
                                    against what is open, write the event tables and the state row
    latest                          overwrite the habitat's last message; skipped when this one is late or a
                                    duplicate, or when the events part failed
    habitat, crafts, tethers, raw   the time series (raw only when enabled)

A part that fails on its data (a data or constraint error) is rolled back alone and reported; the
others commit. Any other error (a lost connection, a deadlock) fails the whole message: nothing
commits, and the caller retries it. A failed events part heals on the habitat's next message,
because every message carries the habitat's full state.

`close_silent` is the other writer: it closes the intervals of habitats that stopped sending. When the
next message shows the habitat was never silent, only delayed, `ingest` reopens them (retraction).
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Any, TypeVar

import asyncpg

from stager.domain import (
    NOTHING_OPEN,
    Change,
    Close,
    Entity,
    EventState,
    LastSeen,
    Open,
    OpenState,
    Position,
    Snapshot,
    Verdict,
    classify,
    diff_state,
)
from stager.domain.diff import ONLY
from stager.persistence.entities import ENTITIES
from stager.persistence.timeseries import RAW, TIME_SERIES, Series

logger = logging.getLogger(__name__)

PART_ERRORS = (asyncpg.DataError, asyncpg.IntegrityConstraintViolationError)  # this message's data
PING_TIMEOUT = 2.0  # seconds
T = TypeVar("T")

CREATE_STATE_ROW = """
    INSERT INTO current_habitat_state (habitat_id, last_seen_ts) VALUES ($1, to_timestamp(0))
    ON CONFLICT (habitat_id) DO NOTHING"""
READ_STATE_ROW = """
    SELECT last_counter, last_seen_ts, state_version FROM current_habitat_state
    WHERE habitat_id = $1"""
LOCK_STATE_ROW = """
    SELECT last_counter, last_seen_ts, state_version, is_stale FROM current_habitat_state
    WHERE habitat_id = $1 FOR UPDATE"""
ADVANCE_STATE_ROW = """
    UPDATE current_habitat_state
    SET last_counter = $2, last_seen_ts = $3, state_version = state_version + 1,
        is_stale = FALSE, updated_at = NOW()
    WHERE habitat_id = $1
    RETURNING state_version"""
TOUCH_STATE_ROW = "UPDATE current_habitat_state SET updated_at = NOW() WHERE habitat_id = $1"
WRITE_LATEST = """
    INSERT INTO latest_snapshots (habitat_id, recorded_ts, counter, raw_payload) VALUES ($1, $2, $3, $4)
    ON CONFLICT (habitat_id) DO UPDATE
    SET recorded_ts = EXCLUDED.recorded_ts, counter = EXCLUDED.counter,
        raw_payload = EXCLUDED.raw_payload, updated_at = NOW()"""

SWEEP_LOCK_KEY = 0x5354_4147_4552_5357  # "STAGERSW"
# Silent: the last message is old AND nothing was written recently. The second condition leaves
# habitats alone while a backlog of old messages is still being read.
LOCK_SILENT_HABITATS = """
    SELECT habitat_id, last_seen_ts FROM current_habitat_state
    WHERE NOT is_stale
      AND last_seen_ts < NOW() - $1::interval
      AND updated_at   < NOW() - $1::interval
    ORDER BY habitat_id
    FOR UPDATE SKIP LOCKED"""
MARK_STALE = """
    UPDATE current_habitat_state
    SET is_stale = TRUE, state_version = state_version + 1, updated_at = NOW()
    WHERE habitat_id = $1"""


@dataclass(frozen=True)
class PartFailure:
    part: str
    error: str


@dataclass(frozen=True)
class IngestResult:
    position: Position | None      # None when the events part failed
    open_state: OpenState | None   # what to cache now; None: keep the cached state
    changes: int                   # interval rows closed or opened
    failures: tuple[PartFailure, ...]
    retracted: bool = False        # a stale close was undone: the habitat was only delayed

    @property
    def events_failed(self) -> bool:
        return any(failure.part == "events" for failure in self.failures)


@dataclass(frozen=True)
class _Events:
    position: Position
    open_state: OpenState | None
    changes: int
    retracted: bool = False


class Repository:
    def __init__(self, pool: asyncpg.Pool, *, stale_after: timedelta, raw_snapshots: bool = True) -> None:
        self._pool = pool
        self._stale_after = stale_after
        self._series = TIME_SERIES if raw_snapshots else tuple(s for s in TIME_SERIES if s is not RAW)

    async def ingest(self, snapshot: Snapshot, cached: OpenState | None) -> IngestResult:
        failures: list[PartFailure] = []
        async with self._pool.acquire() as connection, connection.transaction():
            events = await _savepoint(connection, "events", failures, self._events, connection, snapshot, cached)
            if events is None:  # rolled back, but the habitat is alive: `close_silent` must not close it
                await connection.execute(TOUCH_STATE_ROW, snapshot.habitat_id)
            elif events.position.verdict.moves_state:  # the habitat's row is locked: no newer one can slip in
                await _savepoint(connection, "latest", failures, _write_latest, connection, snapshot)
            for series in self._series:
                await _savepoint(connection, series.name, failures, _write_series, connection, series, snapshot)
        result = IngestResult(
            position=events.position if events else None,
            open_state=events.open_state if events else None,
            changes=events.changes if events else 0,
            failures=tuple(failures),
            retracted=events.retracted if events else False,
        )
        _log(snapshot, result)
        return result

    async def last_seen(self, habitat_id: str) -> LastSeen | None:
        """The last message that moved the habitat's state (None: none yet), to seed the reorder buffer.

        Read without a lock: the buffer only uses it to decide whether to wait for a gap; the order
        guard inside `ingest` still decides under the lock.
        """
        async with self._pool.acquire() as connection:
            return _last_seen(await connection.fetchrow(READ_STATE_ROW, habitat_id))

    async def ping(self) -> None:
        """Raise unless the database answers quickly."""
        async with asyncio.timeout(PING_TIMEOUT):
            await self._pool.fetchval("SELECT 1")

    async def close_silent(self) -> tuple[str, ...]:
        """Close the open intervals of every habitat that went silent, and return those habitats.

        Any pod may call this at any time: one sweeps, the others return at once. A habitat being
        written right now is skipped.
        """
        async with self._pool.acquire() as connection, connection.transaction():
            if not await connection.fetchval("SELECT pg_try_advisory_xact_lock($1)", SWEEP_LOCK_KEY):
                return ()
            silent = await connection.fetch(LOCK_SILENT_HABITATS, self._stale_after)
            for row in silent:
                await _close_all_as_stale(connection, row["habitat_id"], row["last_seen_ts"])
                await connection.execute(MARK_STALE, row["habitat_id"])
        for row in silent:
            logger.warning(
                "%s: silent since %s, open intervals closed as stale", row["habitat_id"], row["last_seen_ts"],
                extra={"habitat_id": row["habitat_id"]},
            )
        return tuple(row["habitat_id"] for row in silent)

    async def _events(
        self, connection: asyncpg.Connection, snapshot: Snapshot, cached: OpenState | None
    ) -> _Events:
        await connection.execute(CREATE_STATE_ROW, snapshot.habitat_id)
        row = await connection.fetchrow(LOCK_STATE_ROW, snapshot.habitat_id)
        last = _last_seen(row)
        position = classify(last, snapshot.counter, snapshot.recorded_ts, self._stale_after)
        if not position.verdict.moves_state:
            return _Events(position, None, 0)

        # Closed as stale, but this message follows the last one within the limit: it was only delayed.
        retracted = row["is_stale"] and last is not None and not position.silent_for
        if retracted:
            await _reopen_stale(connection, snapshot.habitat_id, last.ts)

        if cached is not None and cached.version == row["state_version"]:
            open_state = cached.state
        else:
            open_state = await load_open_state(connection, snapshot.habitat_id)
        if position.silent_for and last is not None and _anything_open(open_state):
            await _close_all_as_stale(connection, snapshot.habitat_id, last.ts)
            open_state = NOTHING_OPEN

        changes = diff_state(open_state, snapshot.state)
        await _apply(connection, snapshot, changes)
        version = await connection.fetchval(
            ADVANCE_STATE_ROW, snapshot.habitat_id, snapshot.counter, snapshot.recorded_ts
        )
        return _Events(position, OpenState(version, snapshot.state), len(changes), retracted)


async def load_open_state(connection: asyncpg.Connection, habitat_id: str) -> EventState:
    """The habitat's open intervals (ended_ts IS NULL), as the EventState the diff compares with."""
    open_by_entity: dict[Entity, dict[Any, Any]] = {}
    for entity, spec in ENTITIES.items():
        rows = await connection.fetch(spec.load_sql, habitat_id)
        open_by_entity[entity] = dict(spec.from_row(row) for row in rows)
    return EventState(
        campaign=open_by_entity[Entity.CAMPAIGN].get(ONLY),
        interest_center=open_by_entity[Entity.INTEREST_CENTER].get(ONLY),
        active_band=open_by_entity[Entity.ACTIVE_BAND].get(ONLY),
        landmarks=MappingProxyType(open_by_entity[Entity.LANDMARK]),
    )


def _last_seen(row: asyncpg.Record | None) -> LastSeen | None:
    """A state row as the ordering rule sees it: version 0 means no message has moved it yet."""
    if row is None or not row["state_version"]:
        return None
    return LastSeen(row["last_counter"], row["last_seen_ts"])


async def _savepoint(
    connection: asyncpg.Connection,
    part: str,
    failures: list[PartFailure],
    write: Callable[..., Awaitable[T]],
    *args: Any,
) -> T | None:
    """Run one part in a savepoint: on a data error only this part is rolled back and recorded."""
    try:
        async with connection.transaction():
            return await write(*args)
    except PART_ERRORS as error:
        failures.append(PartFailure(part, f"{type(error).__name__}: {error}"))
        return None


async def _apply(connection: asyncpg.Connection, snapshot: Snapshot, changes: tuple[Change, ...]) -> None:
    for change in changes:
        spec = ENTITIES[change.entity]
        match change:
            case Close(key=key):
                await connection.execute(
                    spec.close_sql, *spec.close_args(snapshot.habitat_id, key, snapshot.recorded_ts)
                )
            case Open(key=key, value=value):
                await connection.execute(
                    spec.open_sql, *spec.open_args(snapshot.habitat_id, key, value, snapshot.recorded_ts)
                )


async def _close_all_as_stale(connection: asyncpg.Connection, habitat_id: str, ended: datetime) -> None:
    for spec in ENTITIES.values():
        await connection.execute(spec.close_all_as_stale_sql, habitat_id, ended)


async def _reopen_stale(connection: asyncpg.Connection, habitat_id: str, ended: datetime) -> None:
    for spec in ENTITIES.values():
        await connection.execute(spec.reopen_stale_sql, habitat_id, ended)


async def _write_latest(connection: asyncpg.Connection, snapshot: Snapshot) -> None:
    await connection.execute(
        WRITE_LATEST, snapshot.habitat_id, snapshot.recorded_ts, snapshot.counter, snapshot.raw_json
    )


async def _write_series(connection: asyncpg.Connection, series: Series, snapshot: Snapshot) -> None:
    rows = series.args(snapshot)
    if rows:
        await connection.executemany(series.insert_sql, rows)


def _anything_open(state: EventState) -> bool:
    return bool(state.campaign or state.interest_center or state.active_band or state.landmarks)


def _log(snapshot: Snapshot, result: IngestResult) -> None:
    message = f"{snapshot.habitat_id} #{snapshot.counter}"
    about = {"habitat_id": snapshot.habitat_id, "counter": snapshot.counter}  # searchable fields
    for failure in result.failures:
        logger.error(
            "%s: part %s rolled back: %s", message, failure.part, failure.error, extra=about | {"part": failure.part}
        )
    position = result.position
    if position is None:
        return
    if position.verdict is Verdict.LATE:
        logger.warning("%s: late, time series only", message, extra=about)
    elif position.verdict in (Verdict.DUPLICATE, Verdict.CLOCK_BACK):
        logger.info("%s: %s", message, position.verdict.value, extra=about)
    if result.retracted:
        logger.info("%s: was only delayed, intervals closed as stale are open again", message, extra=about)
    if position.lost:
        logger.warning("%s: %d message(s) lost before it", message, position.lost, extra=about | {"lost": position.lost})
    if position.counter_reset:
        logger.warning("%s: counter reset (producer restart)", message, extra=about)
    if position.silent_for:
        logger.warning(
            "%s: silent for %s before it", message, position.silent_for,
            extra=about | {"silent_seconds": position.silent_for.total_seconds()},
        )
