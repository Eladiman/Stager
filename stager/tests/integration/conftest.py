"""Integration fixtures.

Database: each test gets its own empty database on the TimescaleDB server named by
STAGER_TEST_DATABASE_URL, dropped afterwards.
Kafka: tests that ask for `topics` get a fresh topic (and its dead-letter topic) on the broker named by
STAGER_TEST_KAFKA_BOOTSTRAP, deleted afterwards; without that variable they are skipped."""
from __future__ import annotations

import asyncio
import os
import uuid
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from tests.integration.database import IN_SCHEMA
from tests.integration.kafka_helpers import HABITATS, body, partition_of

TEST_DATABASE_URL = os.environ.get("STAGER_TEST_DATABASE_URL")
TEST_KAFKA_BOOTSTRAP = os.environ.get("STAGER_TEST_KAFKA_BOOTSTRAP")
TEST_PARTITIONS = 4


def with_database(url: str, database: str) -> str:
    return urlunsplit(urlsplit(url)._replace(path=f"/{database}"))


@pytest.fixture
async def database_url():
    """URL of a fresh, empty database; dropped after the test."""
    name = f"stager_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(TEST_DATABASE_URL)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        yield with_database(TEST_DATABASE_URL, name)
    finally:
        await drop_database(admin, name)
        await admin.close()


async def drop_database(admin: asyncpg.Connection, name: str, attempts: int = 20) -> None:
    """Drop a test database. TimescaleDB's background job worker may still be connected to it for
    a moment, which makes even DROP ... WITH (FORCE) fail; it disconnects on its own, so retry."""
    for attempt in range(attempts):
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
            return
        except asyncpg.ObjectInUseError:
            if attempt == attempts - 1:
                raise
            await asyncio.sleep(0.25)


@pytest.fixture
async def connection(database_url):
    connection = await asyncpg.connect(database_url, **IN_SCHEMA)
    try:
        yield connection
    finally:
        await connection.close()


@pytest.fixture
def kafka_bootstrap() -> str:
    if not TEST_KAFKA_BOOTSTRAP:
        pytest.skip("set STAGER_TEST_KAFKA_BOOTSTRAP to run Kafka tests")
    return TEST_KAFKA_BOOTSTRAP


@pytest.fixture
async def topics(kafka_bootstrap):
    """A fresh telemetry topic (TEST_PARTITIONS partitions) and its dead-letter topic; deleted after the test."""
    name = f"stager.test.{uuid.uuid4().hex[:12]}"
    pair = (name, f"{name}.dlq")
    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})
    created = admin.create_topics([NewTopic(pair[0], TEST_PARTITIONS, 1), NewTopic(pair[1], 1, 1)])
    for future in created.values():
        await asyncio.to_thread(future.result, 30)
    try:
        yield pair
    finally:
        for future in admin.delete_topics(list(pair)).values():
            await asyncio.to_thread(future.result, 30)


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
