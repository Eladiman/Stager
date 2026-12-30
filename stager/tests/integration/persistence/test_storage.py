from datetime import datetime, timedelta, timezone

import asyncpg

from stager.persistence.connection import server_settings
from stager.persistence.migrator import migrate
from stager.persistence.storage import HYPERTABLES, PRUNE_PROCEDURE, apply_storage_policies
from tests.integration.database import SCHEMA

WEEK = timedelta(days=7)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


async def retention_policies(connection) -> dict[str, str]:
    rows = await connection.fetch(
        "SELECT hypertable_name, config ->> 'drop_after' AS drop_after "
        "FROM timescaledb_information.jobs WHERE proc_name = 'policy_retention'"
    )
    return {row["hypertable_name"]: row["drop_after"] for row in rows}


async def prune_jobs(connection) -> list:
    return await connection.fetch(
        "SELECT job_id, config FROM timescaledb_information.jobs WHERE proc_name = $1", PRUNE_PROCEDURE
    )


async def chunk_intervals(connection) -> dict[str, timedelta]:
    rows = await connection.fetch(
        "SELECT hypertable_name, time_interval FROM timescaledb_information.dimensions"
    )
    return {row["hypertable_name"]: row["time_interval"] for row in rows}


async def test_keep_forever_adds_no_retention(database_url, connection):
    await migrate(database_url, SCHEMA)
    await apply_storage_policies(connection, WEEK, retention=None)

    assert await retention_policies(connection) == {}
    assert await prune_jobs(connection) == []
    assert set((await chunk_intervals(connection)).values()) == {WEEK}


async def test_retention_drops_hypertables_and_prunes_event_tables(database_url, connection):
    await migrate(database_url, SCHEMA)
    await apply_storage_policies(connection, HOUR, retention=DAY)

    assert set(await retention_policies(connection)) == set(HYPERTABLES)
    schedules = await connection.fetch(
        "SELECT schedule_interval FROM timescaledb_information.jobs"
        " WHERE proc_name IN ('policy_retention', $1)", PRUNE_PROCEDURE
    )
    assert {row["schedule_interval"] for row in schedules} == {HOUR}
    assert set((await chunk_intervals(connection)).values()) == {HOUR}
    assert len(await prune_jobs(connection)) == 1


async def test_applying_again_replaces_policies(database_url, connection):
    await migrate(database_url, SCHEMA)
    await apply_storage_policies(connection, HOUR, retention=DAY)
    await apply_storage_policies(connection, HOUR, retention=DAY)
    assert len(await prune_jobs(connection)) == 1
    assert len(await retention_policies(connection)) == len(HYPERTABLES)

    await apply_storage_policies(connection, WEEK, retention=None)
    assert await retention_policies(connection) == {}
    assert await prune_jobs(connection) == []


async def test_prune_deletes_only_old_closed_intervals(database_url, connection):
    await migrate(database_url, SCHEMA)
    now = datetime.now(timezone.utc)
    insert = (
        "INSERT INTO landmark_events (habitat_id, landmark_id, landmark_name, started_ts, ended_ts) "
        "VALUES ('habitat_01', $1, 'sharks', $2, $3)"
    )
    await connection.execute(insert, 1, now - 3 * DAY, now - 2 * DAY)  # old, closed -> deleted
    await connection.execute(insert, 2, now - 3 * DAY, now - HOUR)  # recently closed -> kept
    await connection.execute(insert, 3, now - 3 * DAY, None)  # open, however old -> kept

    await connection.execute(f"CALL {PRUNE_PROCEDURE}(0, '{{\"retention\": \"1 day\"}}')")

    remaining = await connection.fetch("SELECT landmark_id FROM landmark_events ORDER BY landmark_id")
    assert [row["landmark_id"] for row in remaining] == [2, 3]


async def test_scheduled_job_finds_the_tables_without_our_search_path(database_url, connection):
    """TimescaleDB runs the job in a session of its own, with the database's default search path."""
    await migrate(database_url, SCHEMA)
    await apply_storage_policies(connection, HOUR, retention=DAY)
    now = datetime.now(timezone.utc)
    await connection.execute(
        "INSERT INTO landmark_events (habitat_id, landmark_id, landmark_name, started_ts, ended_ts) "
        "VALUES ('habitat_01', 1, 'sharks', $1, $2)", now - 3 * DAY, now - 2 * DAY
    )
    await connection.execute(
        "INSERT INTO active_band_events (habitat_id, band_id, started_ts, ended_ts) "
        "VALUES ('habitat_01', 1, $1, $2)", now - 3 * DAY, now - 2 * DAY
    )
    [job] = await prune_jobs(connection)

    server = await asyncpg.connect(database_url)
    await server.execute(f"CALL run_job({job['job_id']})")
    await server.close()

    for table in ("landmark_events", "active_band_events"):
        assert await connection.fetchval(f"SELECT count(*) FROM {table}") == 0


async def test_another_schema_keeps_its_cleanup_job(database_url, connection):
    other = await asyncpg.connect(database_url, server_settings=server_settings("stager_other"))
    for schema, session in ((SCHEMA, connection), ("stager_other", other)):
        await migrate(database_url, schema)
        await apply_storage_policies(session, HOUR, retention=DAY)
    await other.close()

    await apply_storage_policies(connection, WEEK, retention=None)  # ours: keep forever

    jobs = await connection.fetch(
        "SELECT proc_schema FROM timescaledb_information.jobs WHERE proc_name = $1", PRUNE_PROCEDURE
    )
    assert [job["proc_schema"] for job in jobs] == ["stager_other"]
