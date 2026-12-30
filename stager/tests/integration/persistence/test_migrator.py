import asyncio
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
from alembic import command
from alembic.script import ScriptDirectory

from stager.persistence.migrator import ALEMBIC_INI, alembic_config, migrate
from tests.integration.database import SCHEMA

EVENT_TABLES = {"campaign_events", "interest_center_events", "active_band_events", "landmark_events"}
HYPERTABLES = {"craft_telemetry", "tether_telemetry", "habitat_telemetry", "root_snapshots"}
T0 = datetime(2026, 11, 19, 11, 13, 29, tzinfo=timezone.utc)
HEAD = ScriptDirectory.from_config(alembic_config("postgresql://unused", SCHEMA)).get_current_head()
COLUMNS = f"""
    SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns
    WHERE table_schema = '{SCHEMA}' ORDER BY 1, 2"""
INDEXES = f"SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = '{SCHEMA}' ORDER BY 1"


async def version(connection) -> str | None:
    return await connection.fetchval("SELECT version_num FROM alembic_version")


async def downgrade(database_url: str, target: str) -> None:
    await asyncio.to_thread(command.downgrade, alembic_config(database_url, SCHEMA), target)


async def test_creates_schema(database_url, connection):
    await migrate(database_url, SCHEMA)

    assert await version(connection) == HEAD
    tables = {
        row["tablename"]
        for row in await connection.fetch("SELECT tablename FROM pg_tables WHERE schemaname = $1", SCHEMA)
    }
    assert EVENT_TABLES | HYPERTABLES | {"current_habitat_state", "latest_snapshots", "alembic_version"} <= tables
    assert not {"tether_events", "available_band_events"} & tables


async def test_hypertables_use_7_day_chunks_and_compression(database_url, connection):
    await migrate(database_url, SCHEMA)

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
    await migrate(database_url, SCHEMA)

    await connection.execute(
        "INSERT INTO current_habitat_state (habitat_id, last_seen_ts) VALUES ('habitat_01', $1)", T0
    )
    row = await connection.fetchrow("SELECT state_version, is_stale FROM current_habitat_state")
    assert (row["state_version"], row["is_stale"]) == (0, False)


async def test_band_ids_are_bigint(database_url, connection):
    await migrate(database_url, SCHEMA)

    types = dict(await connection.fetch(
        "SELECT table_name || '.' || column_name, data_type FROM information_schema.columns "
        "WHERE (table_name, column_name) IN "
        "(('active_band_events', 'band_id'), ('habitat_telemetry', 'active_band'))"
    ))
    assert types == {"active_band_events.band_id": "bigint", "habitat_telemetry.active_band": "bigint"}


async def test_only_active_landmarks_survive_007(database_url, connection):
    await asyncio.to_thread(command.upgrade, alembic_config(database_url, SCHEMA), "006")
    for landmark_id, engaged, ended in ((1, 0, None), (2, 0, T0), (3, 1, T0), (4, 1, None)):
        await connection.execute(
            "INSERT INTO landmark_events (habitat_id, landmark_id, landmark_name, engaged, started_ts, ended_ts) "
            "VALUES ('habitat_01', $1, 'sharks', $2, $3, $4)", landmark_id, engaged, T0, ended
        )

    await migrate(database_url, SCHEMA)

    rows = await connection.fetch("SELECT landmark_id, ended_ts FROM landmark_events ORDER BY 1")
    assert [tuple(row) for row in rows] == [(3, T0), (4, None)]


async def test_running_again_changes_nothing(database_url, connection):
    await migrate(database_url, SCHEMA)
    columns = await connection.fetch(COLUMNS)

    await migrate(database_url, SCHEMA)

    assert await version(connection) == HEAD
    assert await connection.fetch(COLUMNS) == columns


async def test_concurrent_runs_wait_for_each_other(database_url, connection):
    """Separate processes, like two pipelines: without the lock, the second CREATE TABLE would fail."""
    runs = [
        await asyncio.create_subprocess_exec(
            sys.executable, "-m", "alembic", "upgrade", "head",
            cwd=ALEMBIC_INI.parent, env={**os.environ, "DATABASE_URL": database_url, "DATABASE_SCHEMA": SCHEMA},
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
        )
        for _ in range(3)
    ]
    logs = [(await run.communicate())[1].decode() for run in runs]

    assert [run.returncode for run in runs] == [0, 0, 0], logs
    assert sum("Running upgrade  -> 001" in log for log in logs) == 1
    assert await version(connection) == HEAD


async def test_undoing_and_applying_again_gives_the_same_schema_and_keeps_rows(database_url, connection):
    await migrate(database_url, SCHEMA)
    columns, indexes = await connection.fetch(COLUMNS), await connection.fetch(INDEXES)
    await connection.execute(
        "INSERT INTO habitat_telemetry (recorded_ts, habitat_id, active_band) VALUES ($1, 'habitat_01', 1)",
        T0 - timedelta(days=30),
    )
    await connection.execute("SELECT compress_chunk(chunk) FROM show_chunks('habitat_telemetry') AS chunk")

    await downgrade(database_url, "001")
    assert await version(connection) == "001"
    assert await connection.fetch(COLUMNS) != columns
    await migrate(database_url, SCHEMA)

    assert await connection.fetch(COLUMNS) == columns
    assert await connection.fetch(INDEXES) == indexes
    assert await connection.fetchval("SELECT count(*) FROM habitat_telemetry") == 1


async def test_the_first_migration_cannot_be_undone(database_url, connection):
    await migrate(database_url, SCHEMA)

    with pytest.raises(NotImplementedError, match="delete all data"):
        await downgrade(database_url, "base")

    assert await version(connection) == "001"


async def test_second_open_interval_for_same_key_is_rejected(database_url, connection):
    await migrate(database_url, SCHEMA)
    insert = (
        "INSERT INTO landmark_events (habitat_id, landmark_id, landmark_name, started_ts, ended_ts) "
        "VALUES ('habitat_01', 7, 'sharks', $1, $2)"
    )
    await connection.execute(insert, T0, T0)  # closed rows may repeat
    await connection.execute(insert, T0, T0)
    await connection.execute(insert, T0, None)  # one open row is fine

    with pytest.raises(asyncpg.UniqueViolationError):
        await connection.execute(insert, T0, None)


async def test_one_open_campaign_per_habitat(database_url, connection):
    await migrate(database_url, SCHEMA)
    insert = (
        "INSERT INTO campaign_events (habitat_id, campaign_id, campaign_name, start_epoch, started_ts) "
        "VALUES ($1, $2, 'mission_atlantic_sea', 1794818791950, $3)"
    )
    await connection.execute(insert, "habitat_01", 2214, T0)
    await connection.execute(insert, "habitat_02", 2214, T0)  # hand-off target is another habitat

    with pytest.raises(asyncpg.UniqueViolationError):
        await connection.execute(insert, "habitat_01", 2215, T0)


@pytest.fixture
async def limited_user():
    """A login without special rights; dropped after the test's database (so ask for it first)."""
    name = f"stager_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(os.environ["STAGER_TEST_DATABASE_URL"])
    await admin.execute(f"CREATE ROLE {name} LOGIN PASSWORD 'test'")
    yield name
    await admin.execute(f"DROP ROLE {name}")
    await admin.close()


async def test_database_shared_with_other_teams(limited_user, database_url, connection):
    """An administrator made our schema; our user may not create any, and public holds other teams' tables."""
    await connection.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
    await connection.execute(f"CREATE SCHEMA {SCHEMA} AUTHORIZATION {limited_user}")
    await connection.execute("CREATE TABLE public.alembic_version (version_num TEXT)")
    await connection.execute("INSERT INTO public.alembic_version VALUES ('their_version')")
    await connection.execute("CREATE TABLE public.campaign_events (theirs INT)")
    await connection.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO PUBLIC")
    parts = urlsplit(database_url)
    ours = urlunsplit(parts._replace(netloc=f"{limited_user}:test@{parts.hostname}:{parts.port or 5432}"))

    await migrate(ours, SCHEMA)
    await migrate(ours, SCHEMA)  # and again

    assert await connection.fetchval(f"SELECT version_num FROM {SCHEMA}.alembic_version") == HEAD
    assert await connection.fetchval("SELECT version_num FROM public.alembic_version") == "their_version"
    in_public = await connection.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1")
    assert [row["tablename"] for row in in_public] == ["alembic_version", "campaign_events"]


async def test_two_schemas_do_not_touch_each_other(database_url, connection):
    await migrate(database_url, SCHEMA)
    await migrate(database_url, "stager_other")
    await downgrade(database_url, "001")

    assert await version(connection) == "001"
    assert await connection.fetchval("SELECT version_num FROM stager_other.alembic_version") == HEAD
