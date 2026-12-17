"""Database fixtures: each test gets its own empty database on the TimescaleDB server
named by STAGER_TEST_DATABASE_URL, dropped afterwards."""
from __future__ import annotations

import asyncio
import os
import uuid
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

TEST_DATABASE_URL = os.environ.get("STAGER_TEST_DATABASE_URL")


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
    connection = await asyncpg.connect(database_url)
    try:
        yield connection
    finally:
        await connection.close()
