"""Processor tests against a real database: messages are submitted as the Kafka consumer will.

Message #n of a habitat is sent at T0 + 5n seconds, from partition 0 (habitat_01) or 1 (habitat_02),
at offset n. `Spy` wraps the real repository: it records what was written, in order, and can fail
its first writes to stage a database outage.
"""
import asyncio
import copy
import json
import time
from datetime import datetime, timedelta, timezone

import asyncpg
import pytest

from stager.domain import Verdict
from stager.persistence import IngestResult, Repository
from stager.persistence.migrator import migrate
from stager.pipeline import Processor, Retry
from tests.integration.database import IN_SCHEMA, SCHEMA

T0 = datetime(2026, 12, 15, 14, 55, 44, tzinfo=timezone.utc)
ISRAEL = timezone(timedelta(hours=2))
PARTITION = {"habitat_01": 0, "habitat_02": 1}
FAST_RETRY = Retry(first=0.05, limit=0.05)


class Spy:
    """The real repository, recording each written (habitat, counter, verdict); fails its first `fail` writes,
    and can take `delay` seconds per write so that a write is in progress at a known moment."""

    def __init__(self, repository: Repository, fail: int = 0, delay: float = 0.0) -> None:
        self.repository = repository
        self.fail = fail
        self.delay = delay
        self.started = 0
        self.written: list[tuple[str, int, Verdict]] = []

    async def ingest(self, snapshot, cached) -> IngestResult:
        self.started += 1
        await asyncio.sleep(self.delay)
        if self.fail:
            self.fail -= 1
            raise ConnectionError("database unreachable")
        result = await self.repository.ingest(snapshot, cached)
        self.written.append((snapshot.habitat_id, snapshot.counter, result.position.verdict))
        return result

    async def last_seen(self, habitat_id):
        return await self.repository.last_seen(habitat_id)

    def counters(self, habitat_id: str = "habitat_01") -> list[int]:
        return [counter for habitat, counter, _ in self.written if habitat == habitat_id]


class DeadLetters:
    def __init__(self) -> None:
        self.received: list[tuple[int, int, object, str]] = []

    async def __call__(self, partition: int, offset: int, key, value, reason: str) -> None:
        self.received.append((partition, offset, key, reason))


@pytest.fixture
async def repository(database_url):
    await migrate(database_url, SCHEMA)
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=4, **IN_SCHEMA)
    yield Repository(pool, stale_after=timedelta(seconds=30))
    await pool.close()


@pytest.fixture
def dead_letters() -> DeadLetters:
    return DeadLetters()


@pytest.fixture
async def make(dead_letters):
    """Build processors (short hold, fast retries); all are closed after the test."""
    made: list[Processor] = []

    def build(store, *, hold: float = 0.2, max_in_flight: int = 1000) -> Processor:
        processor = Processor(
            store, hold_seconds=hold, max_in_flight=max_in_flight, dead_letter=dead_letters, retry=FAST_RETRY
        )
        made.append(processor)
        return processor

    yield build
    for processor in made:
        await processor.close()


@pytest.fixture
def send(habitat_message):
    """submit message #counter of a habitat, at offset counter of its partition."""

    async def send(processor: Processor, counter: int, habitat: str = "habitat_01") -> None:
        message = copy.deepcopy(habitat_message)
        message["target_habitat"] = habitat
        message["counter"] = counter
        message["timestamp"] = (T0 + timedelta(seconds=5 * counter)).astimezone(ISRAEL).isoformat()
        await processor.submit(PARTITION[habitat], counter, habitat, json.dumps(message))

    return send


async def eventually(condition, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.01)


def settled(processor: Processor, *partitions: int):
    return lambda: all(processor.unfinished(partition) == 0 for partition in partitions or (0,))


# ----------------------------------------------------------------------------- order


async def test_out_of_order_arrival_is_written_in_order(repository, make, send):
    spy = Spy(repository)
    processor = make(spy)

    for counter in (10, 12, 11):
        await send(processor, counter)
    await eventually(settled(processor))

    assert spy.written == [
        ("habitat_01", 10, Verdict.FIRST), ("habitat_01", 11, Verdict.IN_ORDER), ("habitat_01", 12, Verdict.IN_ORDER),
    ]


async def test_gap_never_filled_is_written_after_the_hold(repository, make, send):
    spy = Spy(repository)
    processor = make(spy)

    await send(processor, 10)
    await eventually(lambda: spy.counters() == [10])
    await send(processor, 12)
    await asyncio.sleep(0.1)
    assert spy.counters() == [10]  # #12 still waits for #11

    await eventually(settled(processor))
    assert spy.counters() == [10, 12]
    assert (await repository.last_seen("habitat_01")).counter == 12


async def test_held_message_is_not_committable_until_written(repository, make, send):
    spy = Spy(repository)
    processor = make(spy)

    await send(processor, 10)
    await eventually(lambda: spy.counters() == [10])
    await send(processor, 12)
    assert processor.committable(0) == 12  # offset 10 done, 12 still held

    await eventually(settled(processor))
    assert processor.committable(0) == 13


async def test_habitats_are_written_in_parallel(repository, make, send):
    spy = Spy(repository)
    processor = make(spy)

    for counter in (10, 11):
        await send(processor, counter)
        await send(processor, counter + 30, habitat="habitat_02")
    await eventually(settled(processor, 0, 1))

    assert (spy.counters("habitat_01"), spy.counters("habitat_02")) == ([10, 11], [40, 41])
    assert (processor.committable(0), processor.committable(1)) == (12, 42)


async def test_restarted_processor_continues_from_the_database(repository, make, send):
    first = make(Spy(repository))
    await send(first, 10)
    await eventually(settled(first))
    await first.close()

    spy = Spy(repository)
    second = make(spy, hold=1.0)
    await send(second, 11)
    await eventually(lambda: spy.counters() == [11], timeout=0.5)  # next in line: no wait
    await send(second, 13)
    await asyncio.sleep(0.2)
    assert spy.counters() == [11]  # #13 waits for #12


# ----------------------------------------------------------------------------- invalid messages


async def test_invalid_message_is_dead_lettered_and_done(repository, make, dead_letters):
    spy = Spy(repository)
    processor = make(spy)

    await processor.submit(0, 7, "habitat_01", b"not json")

    assert [received[:3] for received in dead_letters.received] == [(0, 7, "habitat_01")]
    assert (processor.committable(0), spy.written) == (8, [])


# ----------------------------------------------------------------------------- database outage and backpressure


async def test_database_outage_is_retried_without_skipping(repository, make, send):
    spy = Spy(repository, fail=3)
    processor = make(spy)

    await send(processor, 10)
    await send(processor, 11)
    await eventually(lambda: "habitat_01" in processor.stuck)
    assert (processor.should_pause(0, 1), processor.should_pause(1, 1)) == (True, False)

    await eventually(settled(processor))
    assert spy.counters() == [10, 11]
    assert processor.stuck == frozenset()
    assert (processor.should_pause(0, 1), processor.may_resume(0, 1)) == (False, True)


async def test_in_flight_limit_pauses_and_resumes_at_half(repository, make, send):
    spy = Spy(repository)
    processor = make(spy, hold=10.0, max_in_flight=4)
    await send(processor, 10)
    await eventually(settled(processor))

    for counter in (12, 13, 14):  # #11 is missing, so they are held
        await send(processor, counter)
    assert (processor.should_pause(0, 1), processor.may_resume(0, 1)) == (False, False)  # 3: above half, below the limit

    assert processor.should_pause(0, 2)  # shared with another partition, the limit is 2 each

    await send(processor, 15)
    assert processor.should_pause(0, 1)

    await send(processor, 11)
    await eventually(settled(processor))
    assert (processor.should_pause(0, 1), processor.may_resume(0, 1)) == (False, True)
    assert spy.counters() == [10, 11, 12, 13, 14, 15]


# ----------------------------------------------------------------------------- lifecycle


async def test_close_stops_workers_and_a_later_message_starts_one_again(repository, make, send):
    spy = Spy(repository)
    processor = make(spy)
    await send(processor, 10)
    await eventually(settled(processor))

    await processor.close()
    await send(processor, 11)
    await eventually(settled(processor))

    assert spy.counters() == [10, 11]


# ----------------------------------------------------------------------------- release (partitions moved away)


async def test_release_finishes_the_write_in_progress(repository, make, send):
    spy = Spy(repository, delay=0.3)
    processor = make(spy)
    await send(processor, 10)
    await eventually(lambda: spy.started == 1)

    assert await processor.release([0], grace=5.0) == {0: 11}
    assert spy.counters() == [10]


async def test_release_drops_held_messages_and_leaves_them_to_kafka(repository, make, send):
    spy = Spy(repository)
    processor = make(spy, hold=10.0)
    await send(processor, 10)
    await eventually(settled(processor))
    await send(processor, 12)  # waits for #11

    assert await processor.release([0], grace=5.0) == {0: 12}
    assert spy.counters() == [10]
    assert (processor.unfinished(0), processor.committable(0)) == (0, None)


async def test_release_leaves_other_partitions_running(repository, make, send):
    spy = Spy(repository)
    processor = make(spy)
    await send(processor, 10)
    await send(processor, 40, habitat="habitat_02")
    await eventually(settled(processor, 0, 1))

    await processor.release([0], grace=5.0)
    await send(processor, 41, habitat="habitat_02")
    await eventually(settled(processor, 1))

    assert spy.counters("habitat_02") == [40, 41]


async def test_release_cancels_a_stuck_write_after_the_grace(repository, make, send):
    spy = Spy(repository, fail=10**6)
    processor = make(spy)
    await send(processor, 10)
    await eventually(lambda: "habitat_01" in processor.stuck)

    started = time.monotonic()
    assert await processor.release([0], grace=0.2) == {0: 10}
    assert time.monotonic() - started < 1.0
    assert spy.written == [] and processor.stuck == frozenset()


async def test_released_partition_can_come_back(repository, make, send):
    spy = Spy(repository)
    processor = make(spy, hold=10.0)
    await send(processor, 10)
    await eventually(settled(processor))
    await processor.release([0], grace=5.0)

    await send(processor, 12)  # seeded again from the database (#10): waits for #11
    await asyncio.sleep(0.1)
    assert spy.counters() == [10]
    await send(processor, 11)
    await eventually(settled(processor))
    assert spy.counters() == [10, 11, 12]


async def test_close_lets_the_write_in_progress_finish(repository, make, send):
    spy = Spy(repository, delay=0.3)
    processor = make(spy)
    await send(processor, 10)
    await eventually(lambda: spy.started == 1)

    await processor.close(grace=5.0)
    assert spy.counters() == [10]
