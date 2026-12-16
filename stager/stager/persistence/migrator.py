"""Schema migrations: apply each `migrations/NNN_name.sql` file once, in order.

Every file runs in its own transaction together with its row in `schema_migrations`, so a
failed file leaves no trace and is retried on the next run. A session advisory lock makes
concurrent runs (several pods or Jobs starting together) wait for each other instead of
applying the same file twice.
"""
from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass
from pathlib import Path

import asyncpg

logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"  # stager/persistence/ → project root
MIGRATION_LOCK_KEY = 0x5354_4147_4552_4D47  # "STAGERMG"
FILE_NAME = re.compile(r"^(?P<version>\d{3})_[a-z0-9_]+\.sql$")

CREATE_HISTORY_TABLE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version     TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
"""


@dataclass(frozen=True)
class Migration:
    version: str
    name: str
    sql: str


def discover(directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    """Read migration files sorted by version; reject badly named or duplicate versions."""
    migrations: dict[str, Migration] = {}
    for path in sorted(directory.glob("*.sql")):
        match = FILE_NAME.match(path.name)
        if match is None:
            raise ValueError(f"Migration file must be named like 001_initial.sql: {path.name}")
        version = match["version"]
        if version in migrations:
            raise ValueError(f"Duplicate migration version {version}: {path.name}")
        migrations[version] = Migration(version, path.name, path.read_text(encoding="utf-8"))
    return list(migrations.values())


async def apply_pending(connection: asyncpg.Connection, migrations: list[Migration]) -> list[str]:
    """Apply migrations not yet recorded; returns the names of the files applied now."""
    await connection.execute("SELECT pg_advisory_lock($1)", MIGRATION_LOCK_KEY)
    try:
        await connection.execute(CREATE_HISTORY_TABLE)
        applied = {row["version"] for row in await connection.fetch("SELECT version FROM schema_migrations")}
        newly_applied = []
        for migration in migrations:
            if migration.version in applied:
                continue
            async with connection.transaction():
                await connection.execute(migration.sql)
                await connection.execute(
                    "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)",
                    migration.version,
                    migration.name,
                )
            logger.info("applied %s", migration.name)
            newly_applied.append(migration.name)
        return newly_applied
    finally:
        await connection.execute("SELECT pg_advisory_unlock($1)", MIGRATION_LOCK_KEY)


async def connect_with_retry(
    database_url: str, attempts: int = 15, delay_seconds: float = 2.0
) -> asyncpg.Connection:
    for attempt in range(1, attempts + 1):
        try:
            return await asyncpg.connect(database_url)
        except (OSError, asyncpg.CannotConnectNowError) as error:
            if attempt == attempts:
                raise
            logger.warning("database not reachable (%s), retry %d/%d", error, attempt, attempts)
            await asyncio.sleep(delay_seconds)
    raise AssertionError("unreachable")


async def migrate(database_url: str, directory: Path = MIGRATIONS_DIR) -> list[str]:
    migrations = discover(directory)
    connection = await connect_with_retry(database_url)
    try:
        newly_applied = await apply_pending(connection, migrations)
    finally:
        await connection.close()
    logger.info(
        "schema up to date (%d migrations, %d applied now)", len(migrations), len(newly_applied)
    )
    return newly_applied
