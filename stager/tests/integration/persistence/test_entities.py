"""The registry against the real schema: every table and column exists, and values come back equal."""
from datetime import datetime, timezone

import pytest

from stager.domain import Entity
from stager.persistence.entities import ENTITIES
from stager.persistence.migrator import migrate
from tests.integration.database import SCHEMA

OPENED = datetime(2026, 12, 15, 14, 55, 44, tzinfo=timezone.utc)
CLOSED = datetime(2026, 12, 15, 14, 55, 49, tzinfo=timezone.utc)


@pytest.mark.parametrize("entity", list(Entity))
async def test_open_load_close(entity, entity_samples, database_url, connection):
    await migrate(database_url, SCHEMA)
    spec = ENTITIES[entity]
    key, value = entity_samples[entity]

    await connection.execute(spec.open_sql, *spec.open_args("habitat_01", key, value, OPENED))
    rows = await connection.fetch(spec.load_sql, "habitat_01")
    assert [spec.from_row(row) for row in rows] == [(key, value)]

    await connection.execute(spec.close_sql, *spec.close_args("habitat_01", key, CLOSED))
    assert await connection.fetch(spec.load_sql, "habitat_01") == []
    row = await connection.fetchrow(f"SELECT started_ts, ended_ts, is_stale FROM {spec.table}")
    assert (row["started_ts"], row["ended_ts"], row["is_stale"]) == (OPENED, CLOSED, False)


async def test_close_all_as_stale_ends_every_open_row(entity_samples, database_url, connection):
    await migrate(database_url, SCHEMA)
    for entity, spec in ENTITIES.items():
        key, value = entity_samples[entity]
        await connection.execute(spec.open_sql, *spec.open_args("habitat_01", key, value, OPENED))
        await connection.execute(spec.open_sql, *spec.open_args("habitat_02", key, value, OPENED))

    for spec in ENTITIES.values():
        await connection.execute(spec.close_all_as_stale_sql, "habitat_01", CLOSED)

    for spec in ENTITIES.values():
        assert await connection.fetch(spec.load_sql, "habitat_01") == []
        assert len(await connection.fetch(spec.load_sql, "habitat_02")) == 1  # other habitats untouched
        row = await connection.fetchrow(
            f"SELECT ended_ts, is_stale FROM {spec.table} WHERE habitat_id = 'habitat_01'"
        )
        assert (row["ended_ts"], row["is_stale"]) == (CLOSED, True)
