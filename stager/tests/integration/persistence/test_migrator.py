import asyncio
from datetime import datetime, timezone

import asyncpg
import pytest

from stager.persistence.migrator import MIGRATIONS_DIR, discover, migrate

EVENT_TABLES = {"campaign_events", "interest_center_events", "available_band_events", "landmark_events"}
HYPERTABLES = {"craft_telemetry", "tether_telemetry", "habitat_telemetry", "root_snapshots"}
T0 = datetime(2026, 11, 19, 11, 13, 29, tzinfo=timezone.utc)


async def test_creates_schema(database_url, connection):
    applied = await migrate(database_url)

    assert applied == [m.name for m in discover(MIGRATIONS_DIR)]
    tables = {
        row["tablename"]
        for row in await connection.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    }
    assert EVENT_TABLES | HYPERTABLES | {"current_habitat_state", "schema_migrations"} <= tables
    assert "tether_events" not in tables


async def test_hypertables_use_7_day_chunks_and_compression(database_url, connection):
    await migrate(database_url)

    rows = await connection.fetch(
        """
        SELECT d.hypertable_name, d.time_interval, h.compression_enabled
        FROM timescaledb_information.dimensions d
        JOIN timescaledb_information.hypertables h USING (hypertable_schema, hypertable_name)
        """
    )
    assert {row["hypertable_name"] for row in rows} == HYPERTABLES
    for row in rows:
        assert row["time_interval"].days == 7, row["hypertable_name"]
        assert row["compression_enabled"], row["hypertable_name"]

    policies = await connection.fetch(
        "SELECT hypertable_name, config FROM timescaledb_information.jobs "
        "WHERE proc_name = 'policy_compression'"
    )
    assert {row["hypertable_name"] for row in policies} == HYPERTABLES


async def test_state_table_has_version_and_stale_columns(database_url, connection):
    await migrate(database_url)

    await connection.execute(
        "INSERT INTO current_habitat_state (habitat_id, last_seen_ts) VALUES ('habitat_01', $1)", T0
    )
    row = await connection.fetchrow("SELECT state_version, is_stale FROM current_habitat_state")
    assert (row["state_version"], row["is_stale"]) == (0, False)


async def test_band_ids_are_bigint(database_url, connection):
    await migrate(database_url)

    types = dict(await connection.fetch(
        "SELECT table_name || '.' || column_name, data_type FROM information_schema.columns "
        "WHERE (table_name, column_name) IN "
        "(('available_band_events', 'band_id'), ('habitat_telemetry', 'active_band'))"
    ))
    assert types == {"available_band_events.band_id": "bigint", "habitat_telemetry.active_band": "bigint"}


async def test_running_again_applies_nothing(database_url, connection):
    await migrate(database_url)

    assert await migrate(database_url) == []
    assert await connection.fetchval("SELECT count(*) FROM schema_migrations") == len(discover(MIGRATIONS_DIR))


async def test_concurrent_runs_apply_each_migration_once(database_url, connection):
    results = await asyncio.gather(*(migrate(database_url) for _ in range(3)))

    applied = [name for result in results for name in result]
    assert sorted(applied) == sorted(m.name for m in discover(MIGRATIONS_DIR))


async def test_second_open_interval_for_same_key_is_rejected(database_url, connection):
    await migrate(database_url)
    insert = (
        "INSERT INTO landmark_events (habitat_id, landmark_id, landmark_name, engaged, started_ts, ended_ts) "
        "VALUES ('habitat_01', 7, 'sharks', $1, $2, $3)"
    )
    await connection.execute(insert, 0, T0, T0)  # closed rows may repeat
    await connection.execute(insert, 0, T0, T0)
    await connection.execute(insert, 1, T0, None)  # one open row is fine

    with pytest.raises(asyncpg.UniqueViolationError):
        await connection.execute(insert, 0, T0, None)


async def test_one_open_campaign_per_habitat(database_url, connection):
    await migrate(database_url)
    insert = (
        "INSERT INTO campaign_events (habitat_id, campaign_id, campaign_name, start_epoch, started_ts) "
        "VALUES ($1, $2, 'mission_atlantic_sea', 1794818791950, $3)"
    )
    await connection.execute(insert, "habitat_01", 2214, T0)
    await connection.execute(insert, "habitat_02", 2214, T0)  # hand-off target is another habitat

    with pytest.raises(asyncpg.UniqueViolationError):
        await connection.execute(insert, "habitat_01", 2215, T0)
