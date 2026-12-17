"""The consumer against real Kafka and a real database: produce → consume → buffer → write → commit.

Each test has its own database, topic (4 partitions), dead-letter topic and consumer group.
habitat_0N is produced to partition N-1; message #n of a habitat is stamped T0 + 5n seconds.
"""
import asyncio
import copy
import json
import time
import uuid
from datetime import datetime, timedelta, timezone

import asyncpg
import pytest
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from stager.messaging import DeadLetterProducer, TelemetryConsumer
from stager.persistence import Repository
from stager.persistence.migrator import migrate
from stager.pipeline import Processor

T0 = datetime(2026, 12, 15, 14, 55, 44, tzinfo=timezone.utc)
ISRAEL = timezone(timedelta(hours=2))
HABITATS = ("habitat_01", "habitat_02", "habitat_03", "habitat_04")
WHALES = 1414962377  # a landmark id in the fixture message
TIMEOUT = 30.0


def partition_of(habitat: str) -> int:
    return int(habitat[-2:]) - 1


class Stager:
    """One stager pod: the real repository, processor, dead-letter producer and consumer."""

    def __init__(self, pool: asyncpg.Pool, bootstrap: str, topics: tuple[str, str], group: str) -> None:
        topic, dlq = topics
        self.group = group
        self.dead_letter = DeadLetterProducer(bootstrap, dlq, source_topic=topic)
        self.processor = Processor(
            Repository(pool, stale_after=timedelta(seconds=30)),
            hold_seconds=0.2, max_in_flight=1000, dead_letter=self.dead_letter.send,
        )
        self.consumer = TelemetryConsumer(
            self.processor, bootstrap_servers=bootstrap, topic=topic, group_id=group,
            commit_interval=0.2, release_grace=5.0, client_id=f"stager-test-{uuid.uuid4().hex[:4]}",
        )
        self.task = asyncio.create_task(self.consumer.run())

    async def stop(self) -> None:
        self.consumer.stop()
        await self.task
        await self.processor.close(grace=5.0)
        await self.dead_letter.close()


@pytest.fixture
async def pool(database_url):
    await migrate(database_url)
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=10)
    yield pool
    await pool.close()


@pytest.fixture
async def start(pool, kafka_bootstrap, topics):
    """Start stager pods (default: one shared group per test); all are stopped after the test."""
    group = f"stager-test-{uuid.uuid4().hex[:8]}"
    started: list[Stager] = []

    def start(group_id: str = group) -> Stager:
        started.append(Stager(pool, kafka_bootstrap, topics, group_id))
        return started[-1]

    yield start
    for stager in reversed(started):
        if not stager.task.done():
            await stager.stop()


@pytest.fixture
def produce(kafka_bootstrap, topics, habitat_message):
    """Produce message #counter of each habitat (or raw bytes) to its partition, and wait for the acks."""
    producer = Producer({"bootstrap.servers": kafka_bootstrap, "acks": "all"})

    async def produce(counters, habitats=HABITATS, *, engaged: int = 0, raw: bytes | None = None) -> None:
        for counter in counters:
            for habitat in habitats:
                producer.produce(topics[0], key=habitat.encode(), partition=partition_of(habitat),
                                 value=raw if raw is not None else body(habitat_message, habitat, counter, engaged))
        assert await asyncio.to_thread(producer.flush, 30) == 0

    return produce


def body(base: dict, habitat: str, counter: int, engaged: int) -> bytes:
    message = copy.deepcopy(base)
    message["target_habitat"] = habitat
    message["counter"] = counter
    message["timestamp"] = (T0 + timedelta(seconds=5 * counter)).astimezone(ISRAEL).isoformat()
    next(lm for lm in message["data"]["landmarks"] if lm["id"] == WHALES)["engaged"] = engaged
    return json.dumps(message).encode()


async def eventually(check, timeout: float = TIMEOUT):
    """Wait until the async `check()` returns something truthy; return it."""
    deadline = time.monotonic() + timeout
    while not (result := await check()):
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.1)
    return result


async def count(pool, table: str) -> int:
    return await pool.fetchval(f"SELECT count(*) FROM {table}")


async def committed(bootstrap: str, group: str, topic: str) -> dict[int, int]:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    request = [ConsumerGroupTopicPartitions(group, [TopicPartition(topic, p) for p in range(len(HABITATS))])]
    result = await asyncio.to_thread(admin.list_consumer_group_offsets(request)[group].result, 30)
    return {tp.partition: tp.offset for tp in result.topic_partitions if tp.offset >= 0}


async def table_counts(pool) -> dict[str, int]:
    tables = ("habitat_telemetry", "craft_telemetry", "tether_telemetry", "root_snapshots", "campaign_events",
              "interest_center_events", "available_band_events", "landmark_events")
    return {table: await count(pool, table) for table in tables}


def read_dead_letters(bootstrap: str, dlq: str, expected: int) -> list:
    """Read the dead-letter topic directly (assigned, no group membership)."""
    reader = Consumer({"bootstrap.servers": bootstrap, "group.id": f"dlq-reader-{uuid.uuid4().hex[:6]}",
                       "enable.auto.commit": False})
    reader.assign([TopicPartition(dlq, 0, 0)])
    messages, deadline = [], time.monotonic() + TIMEOUT
    while len(messages) < expected and time.monotonic() < deadline:
        message = reader.poll(0.5)
        if message is not None and message.error() is None:
            messages.append(message)
    reader.close()
    return messages


# ----------------------------------------------------------------------------- the whole chain


async def test_messages_reach_the_database_and_are_committed(start, produce, pool, kafka_bootstrap, topics):
    stager = start()
    await produce([1, 2, 3])

    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), 12))
    offsets = await eventually(lambda: _committed_to_end(kafka_bootstrap, stager, topics[0], 3))
    assert offsets == {0: 3, 1: 3, 2: 3, 3: 3}


async def test_invalid_message_goes_to_the_dead_letter_topic(start, produce, pool, kafka_bootstrap, topics):
    start()
    await produce([1], ["habitat_01"])
    await produce([0], ["habitat_01"], raw=b"not json")
    await produce([2], ["habitat_01"])

    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), 2))  # the partition is not blocked
    (dead,) = await asyncio.to_thread(read_dead_letters, kafka_bootstrap, topics[1], 1)
    headers = dict(dead.headers())
    assert (dead.key(), dead.value()) == (b"habitat_01", b"not json")
    assert (headers["dlq.topic"], headers["dlq.partition"], headers["dlq.offset"]) == (topics[0].encode(), b"0", b"1")
    assert headers["dlq.reason"]


async def test_reading_everything_again_changes_nothing(start, produce, pool, kafka_bootstrap, topics):
    await produce([1], ["habitat_01", "habitat_02"])
    await produce([2], ["habitat_01", "habitat_02"], engaged=1)  # an interval change: events are written
    await produce([3], ["habitat_01", "habitat_02"], engaged=1)
    first = start()
    await eventually(lambda: _committed_to_end(kafka_bootstrap, first, topics[0], 3, partitions=(0, 1)))
    before = await table_counts(pool)
    await first.stop()

    again = start(group_id=f"stager-again-{uuid.uuid4().hex[:8]}")  # a new group re-reads from the start
    await eventually(lambda: _committed_to_end(kafka_bootstrap, again, topics[0], 3, partitions=(0, 1)))

    assert await table_counts(pool) == before
    whales = await pool.fetchval("SELECT count(*) FROM landmark_events WHERE landmark_id = $1", WHALES)
    assert whales == 4  # per habitat: engaged 0 closed at #2, engaged 1 open: the change recorded once


# ----------------------------------------------------------------------------- two pods in one group


async def test_two_consumers_share_the_partitions_and_hand_over(start, produce, pool):
    every = frozenset(range(len(HABITATS)))
    first = start()
    await eventually(lambda: _owns(first, every))

    second = start()
    await eventually(lambda: _split(first, second, every))
    await produce([1, 2, 3])
    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), 12))

    await second.stop()
    await eventually(lambda: _owns(first, every))
    await produce([4])
    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), 16))

    open_campaigns = await pool.fetch(
        "SELECT habitat_id, count(*) AS n FROM campaign_events WHERE ended_ts IS NULL GROUP BY habitat_id"
    )
    assert sorted((row["habitat_id"], row["n"]) for row in open_campaigns) == [(h, 1) for h in HABITATS]


# ----------------------------------------------------------------------------- async checks for `eventually`


async def _equals(value, expected) -> bool:
    return await value == expected


async def _committed_to_end(bootstrap, stager: Stager, topic: str, end: int, partitions=range(len(HABITATS))):
    offsets = await committed(bootstrap, stager.group, topic)
    return offsets if all(offsets.get(p) == end for p in partitions) else None


async def _owns(stager: Stager, partitions: frozenset[int]) -> bool:
    return stager.consumer.owned == partitions


async def _split(first: Stager, second: Stager, every: frozenset[int]) -> bool:
    a, b = first.consumer.owned, second.consumer.owned
    return bool(a) and bool(b) and not (a & b) and (a | b) == every
