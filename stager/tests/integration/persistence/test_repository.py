"""Repository tests on a real TimescaleDB: exactly which rows one message writes.

Messages are the real fixture with a chosen counter and time (seconds after the fixture's timestamp).
`Station` plays the future caller: repository plus the real OpenStateCache, the way the pipeline will.
"""
import asyncio
import copy
import json
from datetime import datetime, timedelta, timezone

import asyncpg
import pytest

from stager.domain import LastSeen, Verdict
from stager.parsing import parse_message
from stager.persistence import IngestResult, Repository
from stager.persistence.migrator import migrate
from stager.persistence.repository import SWEEP_LOCK_KEY
from stager.pipeline import OpenStateCache
from tests.integration.database import IN_SCHEMA, SCHEMA

WHALES = 1414962377  # landmark ids in the fixture message
DOLPHINS = 301197155
OPEN = 4  # what the first message opens: campaign, interest center, active band and dolphins
EVENT_TABLES = ("campaign_events", "interest_center_events", "active_band_events", "landmark_events")
SERIES_TABLES = ("habitat_telemetry", "craft_telemetry", "tether_telemetry", "root_snapshots")
T0 = datetime(2026, 12, 15, 14, 55, 44, 439773, tzinfo=timezone.utc)  # the fixture's timestamp, in UTC


def at(t: float) -> datetime:
    return T0 + timedelta(seconds=t)


class Station:
    """Sends messages for one habitat through the repository and a pod's cache, as the pipeline will."""

    def __init__(self, repository: Repository, base: dict) -> None:
        self.repository = repository
        self.base = base
        self.cache = OpenStateCache()

    def message(self, counter: int, t: float) -> dict:
        message = copy.deepcopy(self.base)
        message["counter"] = counter
        message["timestamp"] = at(t).astimezone(timezone(timedelta(hours=2))).isoformat()
        return message

    async def send(self, message: dict) -> IngestResult:
        snapshot = parse_message(message["target_habitat"], json.dumps(message))
        result = await self.repository.ingest(snapshot, self.cache.get(snapshot.habitat_id))
        self.cache.record(snapshot.habitat_id, result)
        return result

    async def ping(self, counter: int, t: float) -> IngestResult:
        return await self.send(self.message(counter, t))


@pytest.fixture
def habitat_message(habitat_message):
    """The real message (no active landmark), with one landmark active: dolphins."""
    return set_landmark(habitat_message, DOLPHINS, 1)


@pytest.fixture
async def pool(database_url):
    await migrate(database_url, SCHEMA)
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, **IN_SCHEMA)
    yield pool
    await pool.close()


@pytest.fixture
def repository(pool):
    return Repository(pool, stale_after=timedelta(seconds=30))


@pytest.fixture
def station(repository, habitat_message):
    return Station(repository, habitat_message)


async def counts(connection, tables) -> dict[str, int]:
    return {table: await connection.fetchval(f"SELECT count(*) FROM {table}") for table in tables}


async def open_rows(connection) -> int:
    return sum([
        await connection.fetchval(f"SELECT count(*) FROM {table} WHERE ended_ts IS NULL") for table in EVENT_TABLES
    ])


async def stale_rows_ended_at(connection, ended: datetime) -> int:
    return sum([
        await connection.fetchval(f"SELECT count(*) FROM {table} WHERE is_stale AND ended_ts = $1", ended)
        for table in EVENT_TABLES
    ])


async def all_event_rows(connection) -> int:
    return sum((await counts(connection, EVENT_TABLES)).values())


async def state_row(connection):
    return await connection.fetchrow("SELECT last_counter, last_seen_ts, state_version FROM current_habitat_state")


async def whales_rows(connection):
    return await connection.fetch(
        "SELECT started_ts, ended_ts FROM landmark_events WHERE landmark_id = $1 ORDER BY started_ts",
        WHALES,
    )


def set_landmark(message: dict, landmark_id: int, engaged: int) -> dict:
    next(lm for lm in message["data"]["landmarks"] if lm["id"] == landmark_id)["engaged"] = engaged
    return message


def set_whales(message: dict, engaged: int) -> dict:
    return set_landmark(message, WHALES, engaged)


# ----------------------------------------------------------------------------- normal flow


async def test_first_message_writes_everything(station, connection):
    result = await station.ping(9, 0)

    assert (result.position.verdict, result.changes, result.failures) == (Verdict.FIRST, OPEN, ())
    assert await open_rows(connection) == OPEN
    assert await counts(connection, SERIES_TABLES) == {
        "habitat_telemetry": 1, "craft_telemetry": 1, "tether_telemetry": 2, "root_snapshots": 1,
    }
    state = await state_row(connection)
    assert (state["last_counter"], state["last_seen_ts"], state["state_version"]) == (9, T0, 1)


async def test_unchanged_message_writes_no_event_rows(station, connection):
    await station.ping(9, 0)
    result = await station.ping(10, 5)

    assert (result.position.verdict, result.changes) == (Verdict.IN_ORDER, 0)
    assert await all_event_rows(connection) == OPEN
    assert await counts(connection, SERIES_TABLES) == {
        "habitat_telemetry": 2, "craft_telemetry": 2, "tether_telemetry": 4, "root_snapshots": 2,
    }
    assert (await state_row(connection))["state_version"] == 2


async def test_landmark_is_stored_only_while_active(station, connection):
    await station.ping(9, 0)
    opened = await station.send(set_whales(station.message(10, 5), 1))
    await station.send(set_whales(station.message(11, 10), 1))
    closed = await station.ping(12, 15)

    assert (opened.changes, closed.changes) == (1, 1)
    assert [tuple(row) for row in await whales_rows(connection)] == [(at(5), at(15))]
    stored = await connection.fetch("SELECT DISTINCT landmark_id FROM landmark_events")
    assert {row["landmark_id"] for row in stored} == {WHALES, DOLPHINS}  # the other four were never active


async def test_active_band_history(station, connection):
    async def use(counter: int, t: float, band: int | None) -> int:
        message = station.message(counter, t)
        message["data"]["active_band"] = band
        return (await station.send(message)).changes

    changes = [await use(9, 0, 1), await use(10, 5, 2), await use(11, 10, 77), await use(12, 15, None), await use(13, 20, 1)]

    assert changes == [OPEN, 2, 2, 1, 1]
    rows = await connection.fetch("SELECT band_id, band_name, started_ts, ended_ts FROM active_band_events ORDER BY started_ts")
    assert [tuple(row) for row in rows] == [
        (1, "noam", T0, at(5)), (2, "elad", at(5), at(10)), (77, None, at(10), at(15)), (1, "noam", at(20), None),
    ]


# ----------------------------------------------------------------------------- the last message


async def latest(connection) -> list[tuple]:
    rows = await connection.fetch("SELECT habitat_id, counter, recorded_ts, raw_payload FROM latest_snapshots ORDER BY 1")
    return [(row["habitat_id"], row["counter"], row["recorded_ts"], json.loads(row["raw_payload"])) for row in rows]


async def test_latest_is_overwritten_per_habitat(station, connection):
    other = {**station.message(9, 0), "target_habitat": "habitat_02"}
    await station.send(other)
    await station.ping(9, 0)
    newest = station.message(10, 5)
    await station.send(newest)

    assert await latest(connection) == [("habitat_01", 10, at(5), newest), ("habitat_02", 9, T0, other)]


@pytest.mark.parametrize(("counter", "t"), [(10, 5), (8, -5)], ids=["duplicate", "late"])
async def test_old_message_does_not_overwrite_the_latest(station, connection, counter, t):
    await station.ping(9, 0)
    newest = station.message(10, 5)
    await station.send(newest)

    old = {**station.message(counter, t), "status": "old"}
    await station.send(old)

    assert await latest(connection) == [("habitat_01", 10, at(5), newest)]


async def test_failed_latest_part_keeps_the_others(station, connection):
    await connection.execute("ALTER TABLE latest_snapshots ADD CONSTRAINT test_reject CHECK (counter < 0)")

    result = await station.ping(9, 0)

    assert [failure.part for failure in result.failures] == ["latest"]
    assert await open_rows(connection) == OPEN
    assert (await counts(connection, SERIES_TABLES))["habitat_telemetry"] == 1


# ----------------------------------------------------------------------------- ordering


async def test_duplicate_writes_nothing_new(station, connection):
    await station.ping(9, 0)
    result = await station.ping(9, 0)

    assert (result.position.verdict, result.changes) == (Verdict.DUPLICATE, 0)
    assert await all_event_rows(connection) == OPEN
    assert (await counts(connection, ("habitat_telemetry",)))["habitat_telemetry"] == 1
    assert (await state_row(connection))["state_version"] == 1


async def test_late_message_writes_time_series_only(station, connection):
    await station.ping(9, 0)
    await station.ping(10, 5)
    result = await station.send(set_whales(station.message(8, -5), 1))

    assert (result.position.verdict, result.changes) == (Verdict.LATE, 0)
    assert await all_event_rows(connection) == OPEN  # its whales change is not applied
    assert await connection.fetchval("SELECT count(*) FROM habitat_telemetry WHERE recorded_ts = $1", at(-5)) == 1
    state = await state_row(connection)
    assert (state["last_counter"], state["last_seen_ts"]) == (10, at(5))


async def test_silence_closes_open_intervals_as_stale_and_reopens(station, connection):
    await station.ping(9, 0)
    result = await station.ping(10, 66)

    assert result.position.silent_for == timedelta(seconds=66)
    assert await stale_rows_ended_at(connection, T0) == OPEN  # closed at the last message before the silence
    assert await open_rows(connection) == OPEN
    assert await connection.fetchval(
        "SELECT min(started_ts) FROM landmark_events WHERE ended_ts IS NULL"
    ) == at(66)


async def test_log_lines_carry_searchable_fields(station, caplog):
    await station.ping(9, 0)
    await station.ping(12, 66)  # 10 and 11 are missing, after a silence
    await station.ping(8, -5)   # late

    fields = [
        {name: value for name, value in vars(record).items() if name in ("habitat_id", "counter", "lost", "silent_seconds")}
        for record in caplog.records if record.name == "stager.persistence.repository"
    ]
    assert fields == [
        {"habitat_id": "habitat_01", "counter": 12, "lost": 2},
        {"habitat_id": "habitat_01", "counter": 12, "silent_seconds": 66.0},
        {"habitat_id": "habitat_01", "counter": 8},
    ]


# ----------------------------------------------------------------------------- silent habitats
# The fixture's messages are days old, so `last_seen_ts` always looks silent here; `updated_at` decides.


async def nothing_written_for(connection, seconds: float) -> None:
    """Move every habitat's last write back in time, instead of waiting."""
    await connection.execute(
        "UPDATE current_habitat_state SET updated_at = NOW() - $1::interval", timedelta(seconds=seconds)
    )


async def test_silent_habitat_is_closed_at_its_last_message(station, repository, connection):
    await station.ping(9, 0)
    await station.ping(10, 5)
    await nothing_written_for(connection, 31)

    assert await repository.close_silent() == (station.base["target_habitat"],)

    assert await open_rows(connection) == 0
    assert await stale_rows_ended_at(connection, at(5)) == OPEN
    state = await connection.fetchrow("SELECT * FROM current_habitat_state")
    assert (state["is_stale"], state["state_version"], state["last_seen_ts"]) == (True, 3, at(5))


async def test_habitat_still_catching_up_is_not_closed(station, repository, connection):
    await station.ping(9, 0)  # an old message, written just now

    assert await repository.close_silent() == ()
    assert await open_rows(connection) == OPEN


async def test_second_sweep_changes_nothing(station, repository, connection):
    await station.ping(9, 0)
    await nothing_written_for(connection, 31)
    await repository.close_silent()
    await nothing_written_for(connection, 31)

    assert await repository.close_silent() == ()
    assert (await state_row(connection))["state_version"] == 2


async def test_only_one_pod_sweeps_at_a_time(station, repository, connection):
    await station.ping(9, 0)
    await nothing_written_for(connection, 31)

    async with connection.transaction():  # another pod is sweeping
        await connection.execute("SELECT pg_advisory_xact_lock($1)", SWEEP_LOCK_KEY)
        assert await repository.close_silent() == ()
    assert await open_rows(connection) == OPEN

    assert len(await repository.close_silent()) == 1  # its lock ended with its transaction


async def test_habitat_being_written_is_skipped(station, repository, connection):
    busy = station.base["target_habitat"]
    await station.ping(9, 0)
    await station.send({**station.message(9, 0), "target_habitat": "habitat_silent"})
    await nothing_written_for(connection, 31)

    async with connection.transaction():  # a worker holds the busy habitat's row
        await connection.execute("SELECT 1 FROM current_habitat_state WHERE habitat_id = $1 FOR UPDATE", busy)
        closed = await asyncio.wait_for(repository.close_silent(), timeout=5)  # skips it, does not wait

    assert closed == ("habitat_silent",)
    assert await open_rows(connection) == OPEN  # the busy habitat's


# ----------------------------------------------------------------------------- retraction


@pytest.fixture
async def closed_station(station, repository, connection):
    """A habitat whose last message is #9 at 0 s, closed as stale by the watchdog's sweep."""
    await station.ping(9, 0)
    await nothing_written_for(connection, 31)
    await repository.close_silent()
    assert await open_rows(connection) == 0
    return station


async def test_delayed_message_reopens_the_same_rows(closed_station, connection):
    result = await closed_station.ping(10, 5)

    assert (result.retracted, result.changes) == (True, 0)
    assert await open_rows(connection) == await all_event_rows(connection) == OPEN
    assert await stale_rows_ended_at(connection, T0) == 0
    assert await connection.fetchval("SELECT is_stale FROM current_habitat_state") is False


async def test_delayed_message_with_a_change_adds_only_the_change(closed_station, connection):
    result = await closed_station.send(set_whales(closed_station.message(10, 5), 1))

    assert (result.retracted, result.changes) == (True, 1)
    assert [tuple(row) for row in await whales_rows(connection)] == [(at(5), None)]
    assert (await open_rows(connection), await all_event_rows(connection)) == (OPEN + 1, OPEN + 1)


async def test_real_silence_keeps_the_stale_close(closed_station, connection):
    result = await closed_station.ping(10, 66)

    assert (result.retracted, result.changes) == (False, OPEN)
    assert await stale_rows_ended_at(connection, T0) == OPEN
    assert await open_rows(connection) == OPEN


async def test_delayed_burst_with_a_real_hole(closed_station, connection):
    await closed_station.ping(10, 5)
    await closed_station.ping(11, 10)
    result = await closed_station.ping(12, 50)

    assert result.position.silent_for == timedelta(seconds=40)
    assert await stale_rows_ended_at(connection, at(10)) == OPEN
    assert (await open_rows(connection), await all_event_rows(connection)) == (OPEN, 2 * OPEN)


@pytest.mark.parametrize(("counter", "t"), [(9, 0), (8, -5)], ids=["duplicate", "late"])
async def test_old_messages_reopen_nothing(closed_station, connection, counter, t):
    result = await closed_station.ping(counter, t)

    assert not result.retracted
    assert await open_rows(connection) == 0


async def test_row_closed_by_a_change_stays_closed(station, repository, connection):
    await station.send(set_whales(station.message(9, 0), 1))
    await station.ping(10, 5)                                  # whales really ended at 5 s
    await nothing_written_for(connection, 31)
    await repository.close_silent()                            # everything open also ends at 5 s

    await station.ping(11, 10)

    assert [tuple(row) for row in await whales_rows(connection)] == [(T0, at(5))]
    assert await open_rows(connection) == OPEN


# ----------------------------------------------------------------------------- cache


async def test_outdated_cache_is_reloaded(repository, habitat_message, connection):
    pod_a = Station(repository, habitat_message)
    pod_b = Station(repository, habitat_message)  # another pod wrote this habitat in between
    await pod_a.ping(9, 0)
    await pod_b.send(set_whales(pod_b.message(10, 5), 1))

    result = await pod_a.send(set_whales(pod_a.message(11, 10), 1))

    assert result.changes == 0  # pod A's cache (no whales) was outdated; the database had them open
    assert len(await whales_rows(connection)) == 1


async def test_empty_cache_after_restart_is_loaded(repository, habitat_message, connection):
    await Station(repository, habitat_message).ping(9, 0)
    restarted = Station(repository, habitat_message)

    result = await restarted.ping(10, 5)

    assert result.changes == 0
    assert await all_event_rows(connection) == OPEN


# ----------------------------------------------------------------------------- ping


async def test_ping_answers_while_the_database_does(repository, pool):
    await repository.ping()
    await pool.close()
    with pytest.raises(asyncpg.InterfaceError):
        await repository.ping()


# ----------------------------------------------------------------------------- savepoints

REJECT_WHALES = f"ALTER TABLE landmark_events ADD CONSTRAINT test_reject CHECK (landmark_id <> {WHALES})"


async def test_failed_time_series_part_keeps_the_others(station, connection):
    await connection.execute("ALTER TABLE craft_telemetry ADD CONSTRAINT test_reject CHECK (hull_id < 0)")

    result = await station.ping(9, 0)

    assert [failure.part for failure in result.failures] == ["crafts"]
    assert "CheckViolationError" in result.failures[0].error
    assert await counts(connection, SERIES_TABLES) == {
        "habitat_telemetry": 1, "craft_telemetry": 0, "tether_telemetry": 2, "root_snapshots": 1,
    }
    assert await open_rows(connection) == OPEN


async def test_failed_events_part_heals_on_the_next_message(station, connection):
    await station.ping(9, 0)
    await connection.execute(REJECT_WHALES)

    failed = await station.send(set_whales(station.message(10, 5), 1))

    assert failed.events_failed and failed.position is None
    assert (await counts(connection, ("habitat_telemetry",)))["habitat_telemetry"] == 2  # time series kept
    assert (await state_row(connection))["last_counter"] == 9  # the events part left no trace

    await connection.execute("ALTER TABLE landmark_events DROP CONSTRAINT test_reject")
    healed = await station.send(set_whales(station.message(11, 10), 1))

    assert healed.failures == ()
    assert [tuple(row) for row in await whales_rows(connection)] == [(at(10), None)]


async def test_habitat_whose_events_part_fails_is_not_silent(station, repository, connection):
    await station.ping(9, 0)
    await nothing_written_for(connection, 31)
    await connection.execute(REJECT_WHALES)

    failed = await station.send(set_whales(station.message(10, 5), 1))

    assert failed.events_failed
    assert await repository.close_silent() == ()  # it is still sending
    assert await open_rows(connection) == OPEN
    state = await state_row(connection)  # but its message does not count as applied
    assert (state["last_counter"], state["last_seen_ts"], state["state_version"]) == (9, T0, 1)


async def test_raw_snapshots_can_be_turned_off(pool, habitat_message, connection):
    station = Station(Repository(pool, stale_after=timedelta(seconds=30), raw_snapshots=False), habitat_message)

    await station.ping(9, 0)

    assert (await counts(connection, ("root_snapshots",)))["root_snapshots"] == 0


# ----------------------------------------------------------------------------- buffer seed


async def test_last_seen_of_a_new_habitat_is_none(repository):
    assert await repository.last_seen("habitat_09") is None


async def test_last_seen_is_the_newest_message_written(station, repository):
    await station.ping(9, 0)
    await station.ping(10, 5)
    await station.ping(8, -5)  # late: does not move the state row
    assert await repository.last_seen(station.base["target_habitat"]) == LastSeen(10, at(5))
