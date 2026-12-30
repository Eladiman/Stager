"""The whole pod: `run()` with test settings against a real database and Kafka, stopped by its event."""
import asyncio
import socket
import time
import uuid
from datetime import timedelta

import aiohttp
import asyncpg
import pytest

from stager.app import run
from stager.config import Input, KafkaCluster, KafkaInput, KafkaOutput, Output, OutputTopics, Settings
from stager.persistence.migrator import migrate
from tests.integration.database import IN_SCHEMA, SCHEMA
from tests.integration.kafka_helpers import HABITATS, T0, committed, count, eventually


@pytest.fixture
async def settings(database_url, kafka_bootstrap, topics) -> Settings:
    await migrate(database_url, SCHEMA)
    return Settings(
        database_url=database_url,
        database_schema=SCHEMA,
        kafka=KafkaCluster(bootstrap_servers=[kafka_bootstrap]),
        input=Input(kafka=KafkaInput(
            topics=[topics[0]], group_id=f"stager-app-{uuid.uuid4().hex[:8]}", commit_interval_seconds=0.2
        )),
        output=Output(kafka=KafkaOutput(topics=OutputTopics(dead_letter=topics[1]))),
        reorder_hold_seconds=0.2,
        shutdown_grace_seconds=5.0,
        health_port=0,
    )


@pytest.fixture
async def pool(database_url):
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, **IN_SCHEMA)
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

    source = settings.input.kafka
    assert await count(pool, "latest_snapshots") == len(HABITATS)
    assert await count(pool, "root_snapshots") == 0  # the history is off by default
    offsets = await committed(settings.kafka.bootstrap_servers[0], source.group_id, source.topics[0])
    assert offsets == {p: 3 for p in range(len(HABITATS))}


async def test_run_follows_the_settings(settings, produce, pool):
    stop = asyncio.Event()
    pod = asyncio.create_task(run(settings.model_copy(update={"enable_raw_snapshots": True}), stop))
    await produce([1])
    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), len(HABITATS)))
    stop.set()
    await asyncio.wait_for(pod, timeout=20)

    assert await count(pool, "root_snapshots") == len(HABITATS)


async def test_silent_habitats_are_closed_without_a_new_message(settings, produce, pool):
    stop = asyncio.Event()
    quick = {"stale_after_seconds": 1, "watchdog_interval_seconds": 0.2}
    pod = asyncio.create_task(run(settings.model_copy(update=quick), stop))
    await produce([1], engaged=1)  # one message per habitat, then nothing more
    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), len(HABITATS)))
    await eventually(lambda: _equals(
        pool.fetchval("SELECT count(*) FROM current_habitat_state WHERE is_stale"), len(HABITATS)
    ))
    stop.set()
    await asyncio.wait_for(pod, timeout=20)

    for table in ("campaign_events", "interest_center_events", "active_band_events", "landmark_events"):
        rows = await pool.fetch(f"SELECT DISTINCT ended_ts, is_stale FROM {table}")
        assert [tuple(row) for row in rows] == [(T0 + timedelta(seconds=5), True)], table
    assert await count(pool, "habitat_telemetry") == len(HABITATS)


def free_port() -> int:
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        return free.getsockname()[1]


async def test_pod_serves_its_metrics(settings, produce, pool):
    port = free_port()
    stop = asyncio.Event()
    pod = asyncio.create_task(run(settings.model_copy(update={"health_port": port}), stop))
    await produce([1, 2])
    await eventually(lambda: _equals(count(pool, "habitat_telemetry"), 2 * len(HABITATS)))

    async with aiohttp.ClientSession(f"http://127.0.0.1:{port}") as session, session.get("/metrics") as response:
        lines = (await response.text()).splitlines()
    stop.set()
    await asyncio.wait_for(pod, timeout=20)

    for habitat in HABITATS:
        assert f'stager_messages_total{{habitat_id="{habitat}",result="first"}} 1.0' in lines
        assert f'stager_messages_total{{habitat_id="{habitat}",result="in_order"}} 1.0' in lines
    assert "stager_write_seconds_count 8.0" in lines
    assert "stager_owned_partitions 4.0" in lines


async def test_pod_serves_its_health_until_it_stops(settings):
    port = free_port()
    stop = asyncio.Event()
    pod = asyncio.create_task(run(settings.model_copy(update={"health_port": port}), stop))

    async with aiohttp.ClientSession(f"http://127.0.0.1:{port}") as session:
        await eventually(lambda: _answers_ok(session, "/readyz"))
        assert await _answers_ok(session, "/healthz")
        stop.set()
        await asyncio.wait_for(pod, timeout=20)
        assert not await _answers_ok(session, "/healthz")


async def _answers_ok(session: aiohttp.ClientSession, path: str) -> bool:
    try:
        async with session.get(path) as response:
            return response.status == 200
    except aiohttp.ClientConnectionError:
        return False


async def _equals(value, expected) -> bool:
    return await value == expected
