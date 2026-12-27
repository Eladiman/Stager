"""MeteredStore tests: what each result adds to the numbers, and that nothing else changes."""
import copy
import json
from datetime import datetime, timedelta, timezone

import pytest

from stager.domain import Position, Verdict
from stager.monitoring import Metrics
from stager.parsing import parse_message
from stager.persistence import IngestResult, PartFailure
from stager.pipeline import MeteredStore, metered_dead_letter


class FakeStore:
    """Answers every call with `answer`, or raises it."""

    def __init__(self, answer) -> None:
        self.answer = answer
        self.calls: list[tuple] = []

    async def _reply(self, *call):
        self.calls.append(call)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    async def ingest(self, snapshot, cached):
        return await self._reply(snapshot, cached)

    async def last_seen(self, habitat_id):
        return await self._reply(habitat_id)

    async def close_silent(self):
        return await self._reply()


def result(verdict: Verdict | None, *, lost: int = 0, **fields) -> IngestResult:
    position = None if verdict is None else Position(verdict, lost=lost)
    return IngestResult(position, None, **{"changes": 0, "failures": (), **fields})


@pytest.fixture
def snapshot(habitat_message):
    def snapshot(habitat: str = "habitat_01", age: float = 0):
        message = copy.deepcopy(habitat_message)
        message["target_habitat"] = habitat
        message["timestamp"] = (datetime.now(timezone.utc) - timedelta(seconds=age)).isoformat()
        return parse_message(habitat, json.dumps(message))

    return snapshot


@pytest.fixture
def metrics() -> Metrics:
    return Metrics()


def value(metrics: Metrics, name: str, **labels) -> float | None:
    return metrics.registry.get_sample_value(name, labels)


async def test_store_is_used_unchanged(metrics, snapshot):
    answer = result(Verdict.IN_ORDER)
    store = FakeStore(answer)
    message, cached = snapshot(), object()

    assert await MeteredStore(store, metrics).ingest(message, cached) is answer
    assert await MeteredStore(store, metrics).last_seen("habitat_01") is answer
    assert store.calls == [(message, cached), ("habitat_01",)]


async def test_message_that_moves_the_state(metrics, snapshot):
    message = snapshot(age=60)
    store = FakeStore(result(Verdict.IN_ORDER, lost=2, changes=3, retracted=True))

    await MeteredStore(store, metrics).ingest(message, None)

    assert value(metrics, "stager_messages_total", habitat_id="habitat_01", result="in_order") == 1
    assert value(metrics, "stager_lost_messages_total") == 2
    assert value(metrics, "stager_interval_changes_total") == 3
    assert value(metrics, "stager_retractions_total") == 1
    assert value(metrics, "stager_write_seconds_count") == 1
    assert 60 <= value(metrics, "stager_delay_seconds_sum") < 65
    last = value(metrics, "stager_last_message_timestamp_seconds", habitat_id="habitat_01")
    assert last == message.recorded_ts.timestamp()


@pytest.mark.parametrize("verdict", [Verdict.LATE, Verdict.DUPLICATE])
async def test_old_message_is_counted_but_does_not_distort_the_delay(metrics, snapshot, verdict):
    await MeteredStore(FakeStore(result(verdict)), metrics).ingest(snapshot(age=600), None)

    assert value(metrics, "stager_messages_total", habitat_id="habitat_01", result=verdict.value) == 1
    assert value(metrics, "stager_delay_seconds_count") == 0
    assert value(metrics, "stager_last_message_timestamp_seconds", habitat_id="habitat_01") is None


async def test_habitats_are_counted_separately(metrics, snapshot):
    store = MeteredStore(FakeStore(result(Verdict.IN_ORDER)), metrics)
    await store.ingest(snapshot("habitat_01"), None)
    await store.ingest(snapshot("habitat_02"), None)
    await store.ingest(snapshot("habitat_02"), None)

    counted = [value(metrics, "stager_messages_total", habitat_id=h, result="in_order")
               for h in ("habitat_01", "habitat_02")]
    assert counted == [1, 2]


async def test_failed_parts(metrics, snapshot):
    failures = (PartFailure("events", "…"), PartFailure("crafts", "…"))

    await MeteredStore(FakeStore(result(None, failures=failures)), metrics).ingest(snapshot(), None)

    assert value(metrics, "stager_messages_total", habitat_id="habitat_01", result="events_failed") == 1
    assert [value(metrics, "stager_part_failures_total", part=part) for part in ("events", "crafts")] == [1, 1]


async def test_failed_write_is_counted_and_still_raised(metrics, snapshot):
    with pytest.raises(ConnectionError):
        await MeteredStore(FakeStore(ConnectionError("down")), metrics).ingest(snapshot(), None)

    assert value(metrics, "stager_write_errors_total") == 1
    assert value(metrics, "stager_write_seconds_count") == 0


async def test_stale_closes_per_habitat(metrics):
    closed = await MeteredStore(FakeStore(("habitat_03", "habitat_05")), metrics).close_silent()

    assert closed == ("habitat_03", "habitat_05")
    assert value(metrics, "stager_stale_closes_total", habitat_id="habitat_03") == 1


async def test_invalid_message_is_sent_and_counted_without_its_habitat(metrics):
    sent = []

    async def send(*letter) -> None:
        sent.append(letter)

    await metered_dead_letter(send, metrics)(0, 7, "habitat_01", "{", "not JSON")

    assert sent == [(0, 7, "habitat_01", "{", "not JSON")]
    assert value(metrics, "stager_messages_total", habitat_id="unknown", result="invalid") == 1
