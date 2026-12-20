"""The whole pod: `run()` with test settings against a real database and Kafka, stopped by its event."""
import asyncio
import time
import uuid

import asyncpg
import pytest

from stager.app import run
from stager.config import Settings
from stager.persistence.migrator import migrate
from tests.integration.kafka_helpers import HABITATS, committed, count, eventually


@pytest.fixture
async def settings(database_url, kafka_bootstrap, topics) -> Settings:
    await migrate(database_url)
    return Settings(
        database_url=database_url,
        kafka_bootstrap_servers=kafka_bootstrap,
        kafka_topic=topics[0],
        kafka_dlq_topic=topics[1],
        kafka_group_id=f"stager-app-{uuid.uuid4().hex[:8]}",
        reorder_hold_seconds=0.2,
        commit_interval_seconds=0.2,
        shutdown_grace_seconds=5.0,
    )


@pytest.fixture
async def pool(database_url):
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)
    yield pool
    await pool.close()


async def test_run_writes_until_stopped_and_commits_on_the_way_out(settings, produce, pool):
    stop = asyncio.Event()
    pod = asyncio.create_task(run(settings, stop))
    await produce([1, 2, 3])
    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), 3 * len(HABITATS)))

    stop.set()
    started = time.monotonic()
    await asyncio.wait_for(pod, timeout=20)
    assert time.monotonic() - started < 10

    offsets = await committed(settings.kafka_bootstrap_servers, settings.kafka_group_id, settings.kafka_topic)
    assert offsets == {p: 3 for p in range(len(HABITATS))}


async def test_run_follows_the_settings(settings, produce, pool):
    stop = asyncio.Event()
    pod = asyncio.create_task(run(settings.model_copy(update={"enable_raw_snapshots": False}), stop))
    await produce([1])
    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), len(HABITATS)))
    stop.set()
    await asyncio.wait_for(pod, timeout=20)

    assert await count(pool, "root_snapshots") == 0


async def _equals(value, expected) -> bool:
    return await value == expected
