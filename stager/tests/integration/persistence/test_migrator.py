import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone

import asyncpg
import pytest
from alembic import command
from alembic.script import ScriptDirectory

from stager.persistence.migrator import ALEMBIC_INI, alembic_config, migrate

EVENT_TABLES = {"campaign_events", "interest_center_events", "available_band_events", "landmark_events"}
HYPERTABLES = {"craft_telemetry", "tether_telemetry", "habitat_telemetry", "root_snapshots"}
T0 = datetime(2026, 11, 19, 11, 13, 29, tzinfo=timezone.utc)
HEAD = ScriptDirectory.from_config(alembic_config("postgresql://unused")).get_current_head()
COLUMNS = """
    SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns
    WHERE table_schema = 'public' ORDER BY 1, 2"""
INDEXES = "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY 1"


async def version(connection) -> str | None:
    return await connection.fetchval("SELECT version_num FROM alembic_version")


async def downgrade(database_url: str, target: str) -> None:
    await asyncio.to_thread(command.downgrade, alembic_config(database_url), target)


async def test_creates_schema(database_url, connection):
    await migrate(database_url)

    assert await version(connection) == HEAD
    tables = {
        row["tablename"]
        for row in await connection.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    }
    assert EVENT_TABLES | HYPERTABLES | {"current_habitat_state", "alembic_version"} <= tables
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


async def test_running_again_changes_nothing(database_url, connection):
    await migrate(database_url)
    columns = await connection.fetch(COLUMNS)

    await migrate(database_url)

    assert await version(connection) == HEAD
    assert await connection.fetch(COLUMNS) == columns


async def test_concurrent_runs_wait_for_each_other(database_url, connection):
    """Separate processes, like two pipelines: without the lock, the second CREATE TABLE would fail."""
    runs = [
        await asyncio.create_subprocess_exec(
            sys.executable, "-m", "alembic", "upgrade", "head",
            cwd=ALEMBIC_INI.parent, env={**os.environ, "DATABASE_URL": database_url},
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
        )
        for _ in range(3)
    ]
    logs = [(await run.communicate())[1].decode() for run in runs]

    assert [run.returncode for run in runs] == [0, 0, 0], logs
    assert sum("Running upgrade  -> 001" in log for log in logs) == 1
    assert await version(connection) == HEAD


async def test_undoing_and_applying_again_gives_the_same_schema_and_keeps_rows(database_url, connection):
    await migrate(database_url)
    columns, indexes = await connection.fetch(COLUMNS), await connection.fetch(INDEXES)
    await connection.execute(
        "INSERT INTO habitat_telemetry (recorded_ts, habitat_id, active_band) VALUES ($1, 'habitat_01', 1)",
        T0 - timedelta(days=30),
    )
    await connection.execute("SELECT compress_chunk(chunk) FROM show_chunks('habitat_telemetry') AS chunk")

    await downgrade(database_url, "001")
    assert await version(connection) == "001"
    assert await connection.fetch(COLUMNS) != columns
    await migrate(database_url)

    assert await connection.fetch(COLUMNS) == columns
    assert await connection.fetch(INDEXES) == indexes
    assert await connection.fetchval("SELECT count(*) FROM habitat_telemetry") == 1


async def test_the_first_migration_cannot_be_undone(database_url, connection):
    await migrate(database_url)

    with pytest.raises(NotImplementedError, match="delete all data"):
        await downgrade(database_url, "base")

    assert await version(connection) == "001"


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
