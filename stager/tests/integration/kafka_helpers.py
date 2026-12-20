"""Helpers for the tests that run against real Kafka (the fixtures are in conftest.py).

habitat_0N is produced to partition N-1; message #n of a habitat is stamped T0 + 5n seconds.
"""
from __future__ import annotations

import asyncio
import copy
import json
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient

T0 = datetime(2026, 12, 15, 14, 55, 44, tzinfo=timezone.utc)
ISRAEL = timezone(timedelta(hours=2))
HABITATS = ("habitat_01", "habitat_02", "habitat_03", "habitat_04")
WHALES = 1414962377  # a landmark id in the fixture message
TIMEOUT = 30.0


def partition_of(habitat: str) -> int:
    return int(habitat[-2:]) - 1


def body(base: dict, habitat: str, counter: int, engaged: int = 0) -> bytes:
    """Message #counter of `habitat`, made from the fixture message; `engaged` sets the whales landmark."""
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


async def committed(bootstrap: str, group: str, topic: str, partitions: int = len(HABITATS)) -> dict[int, int]:
    """The group's committed offsets for the topic (partitions without a commit are left out)."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    request = [ConsumerGroupTopicPartitions(group, [TopicPartition(topic, p) for p in range(partitions)])]
    result = await asyncio.to_thread(admin.list_consumer_group_offsets(request)[group].result, 30)
    return {tp.partition: tp.offset for tp in result.topic_partitions if tp.offset >= 0}


async def count(pool, table: str) -> int:
    return await pool.fetchval(f"SELECT count(*) FROM {table}")
